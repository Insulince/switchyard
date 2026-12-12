package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// currentConfigVersion is the config format this switchyard reads and writes.
//
// The number exists so the NEXT format change can be recognised by a field
// rather than by guessing from key names, which is what converting the
// pre-1.0 format below has to do. A file without it was written before 1.0;
// a file with a larger number was written by a newer switchyard and is
// refused rather than half-understood.
const currentConfigVersion = 1

// configConversion records what turning a pre-1.0 config into the current
// format did, for the log and for the dashboard's one-time notice. An
// operator who never opens the dashboard still reads it in the log.
type configConversion struct {
	Changes []string `json:"changes"`
	// Backup is where the original was kept, as a path beside the config.
	// Empty when none was written, in which case Problem says why.
	Backup string `json:"backup,omitempty"`
	// Written is whether the converted config is on disk. When it is not,
	// switchyard runs on the converted copy in memory and the file keeps the
	// old format until someone saves.
	Written bool   `json:"written"`
	Problem string `json:"problem,omitempty"`

	original []byte // the file exactly as it was, for the backup
}

// readConfig is loadConfig that also reports a conversion, when the file was
// in the pre-1.0 format. It converts in memory only; persistConversion is what
// writes, and only the boot path calls it -- a GET of the config must never
// rewrite the file.
func readConfig(path string) (config, *configConversion, error) {
	var c config
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		c.applyDefaults()
		return c, nil, nil
	}
	if err != nil {
		return c, nil, fmt.Errorf("reading config: %w", err)
	}
	c, conv, err := parseConfigDoc(b)
	if err != nil {
		return c, nil, fmt.Errorf("parsing config: %w", err)
	}
	c.applyDefaults()
	if err := c.validate(); err != nil {
		if conv != nil {
			return c, nil, fmt.Errorf("converted from the pre-1.0 format, but the result is not valid: %w", err)
		}
		return c, nil, err
	}
	return c, conv, nil
}

// parseConfigDoc decides which format a document is in and decodes it.
//
// Every release before 1.0 (v0.1.0 to v0.4.0) wrote one format, so there is
// exactly one thing to convert from -- plus the unversioned shape of the 1.0
// format itself, written by pre-release builds, which needs only the version
// stamped. Both are decoded as strictly as the current format: a typo is
// still refused, with the decoder's own error, and a file that mixes the old
// keys with the new is refused as ambiguous rather than guessed at.
func parseConfigDoc(b []byte) (config, *configConversion, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(b, &top); err != nil {
		// Not an object at all. The strict decoder says why in its own words.
		c, err := decodeConfig(bytes.NewReader(b))
		if err == nil {
			err = fmt.Errorf("config is not a JSON object")
		}
		return c, nil, err
	}
	if _, versioned := top["configVersion"]; versioned {
		c, err := decodeConfig(bytes.NewReader(b))
		if err != nil {
			return c, nil, err
		}
		switch {
		case c.ConfigVersion == currentConfigVersion:
			return c, nil, nil
		case c.ConfigVersion > currentConfigVersion:
			return c, nil, fmt.Errorf("configVersion %d was written by a newer switchyard; this one reads %d",
				c.ConfigVersion, currentConfigVersion)
		default:
			return c, nil, fmt.Errorf("configVersion %d is not a version switchyard has used; this one reads %d",
				c.ConfigVersion, currentConfigVersion)
		}
	}

	old, cur := preV1Keys(top)
	conv := &configConversion{original: append([]byte(nil), b...)}
	var c config
	var err error
	switch {
	case len(old) > 0 && len(cur) > 0:
		return c, nil, fmt.Errorf("config mixes keys from before 1.0 (%s) with keys from 1.0 (%s); "+
			"it is neither format, so switchyard will not guess which you meant",
			strings.Join(old, ", "), strings.Join(cur, ", "))
	case len(old) > 0:
		c, err = convertV0(b, conv)
	default:
		c, err = decodeConfig(bytes.NewReader(b))
	}
	if err != nil {
		return c, nil, err
	}

	// Before 1.0 there was one protocol, so an unstated one is SV1 -- not a
	// guess, but the only thing this config can ever have run as. (The
	// pre-release 1.0 builds already required it, so this only ever fills
	// in a file from v0.x.)
	var pools, rigs int
	for i := range c.Pools {
		if c.Pools[i].Protocol == "" {
			c.Pools[i].Protocol = "sv1"
			pools++
		}
	}
	for i := range c.Rigs {
		if c.Rigs[i].Protocol == "" {
			c.Rigs[i].Protocol = "sv1"
			rigs++
		}
	}
	if pools+rigs > 0 {
		conv.Changes = append(conv.Changes, fmt.Sprintf(
			`protocol "sv1" set on %s and %s (before 1.0, SV1 was the only protocol)`,
			plural(pools, "pool"), plural(rigs, "rig")))
	}
	c.ConfigVersion = currentConfigVersion
	conv.Changes = append(conv.Changes, fmt.Sprintf("configVersion %d added", currentConfigVersion))
	return c, conv, nil
}

// legacyConfig is the format every release from v0.1.0 to v0.4.0 wrote.
// Decoded strictly, like the current one, so a typo in an old file is still a
// typo. Pools are unchanged apart from protocol, which preV1Keys has already
// made sure is absent.
type legacyConfig struct {
	StatusListen       string       `json:"statusListen"`
	Pools              []poolConfig `json:"pools"`
	Rigs               []legacyRig  `json:"rigs"`
	MinDwellSeconds    int          `json:"minDwellSeconds"`
	MaxDwellSeconds    int          `json:"maxDwellSeconds"`
	VersionRollingMask string       `json:"versionRollingMask"`
	PollSeconds        float64      `json:"pollSeconds"`
	GatewayPollSeconds int          `json:"gatewayPollSeconds"`
	DialTimeoutSeconds int          `json:"dialTimeoutSeconds"`
}

type legacyRig struct {
	Listen string `json:"listen"`
}

// convertV0 maps a v0.x document onto the current format, refusing the two
// settings that have no faithful equivalent rather than dropping them.
func convertV0(b []byte, conv *configConversion) (config, error) {
	var old legacyConfig
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&old); err != nil {
		return config{}, fmt.Errorf("pre-1.0 config: %w", err)
	}

	// Version rolling was removed because it could not be made safe (see
	// CLAUDE.md). The default was empty and converts silently. A set mask
	// means someone deliberately ran a fleet that rolls versions; dropping it
	// would start every one of those rigs submitting shares the gateway
	// rejects, so the operator has to make that change knowingly.
	if m := strings.TrimSpace(old.VersionRollingMask); m != "" {
		return config{}, fmt.Errorf("pre-1.0 config sets versionRollingMask %q, and 1.0 no longer supports version rolling: "+
			"it could only work if every rig used it, and a rig that does not then has every share rejected. "+
			"Turn version rolling off on the rigs, delete versionRollingMask from the file, and start switchyard again", m)
	}

	c := config{
		Pools:                old.Pools,
		MinDwellSeconds:      old.MinDwellSeconds,
		MaxDwellSeconds:      old.MaxDwellSeconds,
		DashboardPollSeconds: old.PollSeconds,
		GatewayPollSeconds:   old.GatewayPollSeconds,
		DialTimeoutSeconds:   old.DialTimeoutSeconds,
	}
	if old.PollSeconds != 0 {
		conv.Changes = append(conv.Changes, "pollSeconds renamed dashboardPollSeconds")
	}

	if old.StatusListen != "" {
		host, port, err := splitListen(old.StatusListen)
		if err != nil {
			return config{}, fmt.Errorf("pre-1.0 config: statusListen: %w", err)
		}
		c.DashboardPort = port
		change := fmt.Sprintf("statusListen %q became dashboardPort %d", old.StatusListen, port)
		if !anyHost(host) {
			// A specific address was a deliberate choice -- most often
			// loopback, to keep the unauthenticated dashboard off the LAN
			// -- and dashboardHost is exactly that setting.
			c.DashboardHost = host
			change += fmt.Sprintf(" and dashboardHost %q", host)
		}
		conv.Changes = append(conv.Changes, change)
	}

	var moved []string
	for i, r := range old.Rigs {
		host, port, err := splitListen(r.Listen)
		if err != nil {
			return config{}, fmt.Errorf("pre-1.0 config: rig %d listen: %w", i+1, err)
		}
		// 1.0 rigs always listen on every address. A rig bound to one
		// address was bound there on purpose, and converting it would
		// quietly open that port to the whole network.
		if !anyHost(host) {
			return config{}, fmt.Errorf("pre-1.0 config: rig %d listens on %q, only on %s, but 1.0 rigs always listen on every address. "+
				"Converting it would open port %d to the whole network, so switchyard leaves that to you: "+
				"change it to \":%d\" if that is fine, or firewall the port, then start switchyard again",
				i+1, r.Listen, host, port, port)
		}
		c.Rigs = append(c.Rigs, rigConfig{Port: port})
		moved = append(moved, fmt.Sprintf("%q to %d", r.Listen, port))
	}
	if len(moved) > 0 {
		conv.Changes = append(conv.Changes, "rig listen addresses became ports: "+strings.Join(moved, ", "))
	}
	return c, nil
}

// splitListen parses a v0.x listen address, ":7160" or "0.0.0.0:23401".
func splitListen(addr string) (host string, port int, err error) {
	host, p, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, fmt.Errorf("%q is not host:port", addr)
	}
	port, err = strconv.Atoi(p)
	if err != nil || port < 1 || port > 65535 {
		return "", 0, fmt.Errorf("%q has no usable port", addr)
	}
	return host, port, nil
}

// anyHost reports whether a listen host means "every address", which is what
// 1.0 always binds.
func anyHost(h string) bool { return h == "" || h == "0.0.0.0" || h == "::" }

// preV1Keys lists the keys in an unversioned document that only the v0.x
// format used, and those only the 1.0 format uses. Pools are the same in both
// apart from the SV2 fields, so they only ever count as new.
func preV1Keys(top map[string]json.RawMessage) (old, cur []string) {
	seen := map[string]bool{}
	note := func(list *[]string, k string) {
		if !seen[k] {
			seen[k] = true
			*list = append(*list, k)
		}
	}
	for _, k := range []string{"statusListen", "pollSeconds", "versionRollingMask"} {
		if _, ok := top[k]; ok {
			note(&old, k)
		}
	}
	for _, k := range []string{"dashboardPort", "dashboardHost", "dashboardPollSeconds"} {
		if _, ok := top[k]; ok {
			note(&cur, k)
		}
	}
	for _, list := range []struct {
		key      string
		old, cur []string
	}{
		{"rigs", []string{"listen"}, []string{"port", "protocol", "authoritySecret"}},
		{"pools", nil, []string{"protocol", "authorityKey"}},
	} {
		var items []map[string]json.RawMessage
		if json.Unmarshal(top[list.key], &items) != nil {
			continue // not an array of objects; the strict decode will say so
		}
		for _, it := range items {
			for _, k := range list.old {
				if _, ok := it[k]; ok {
					note(&old, list.key+"[]."+k)
				}
			}
			for _, k := range list.cur {
				if _, ok := it[k]; ok {
					note(&cur, list.key+"[]."+k)
				}
			}
		}
	}
	sort.Strings(old)
	sort.Strings(cur)
	return old, cur
}

func plural(n int, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

// persistConversion writes a converted config over the original, keeping the
// original beside it first. Nothing is overwritten unless the backup was
// written; when it cannot be, the file is left exactly as it was and
// switchyard runs on the converted copy in memory, saying so.
//
// A config mounted into a container as a single file has its backup land in
// the container's own filesystem, gone when the container is recreated. That
// is accepted: the people running switchyard that way can keep their own
// copy, and the log lists every change made either way.
func persistConversion(path string, c config, conv *configConversion, now time.Time) {
	backup := fmt.Sprintf("%s.pre-v1-%s.bak", path, now.UTC().Format("20060102T150405Z"))
	if err := writeNew(backup, conv.original); err != nil {
		conv.Problem = "could not write a backup beside it: " + err.Error()
		return
	}
	conv.Backup = backup
	if err := saveConfig(path, c); err != nil {
		conv.Problem = "the backup was written, but the converted config could not be: " + err.Error()
		return
	}
	conv.Written = true
}

// writeNew creates a file that must not already exist and flushes it, for a
// backup that must never overwrite an earlier one.
func writeNew(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	return f.Close()
}

// logConversion reports a conversion in the process log, which is the record
// for anyone who never opens the dashboard.
func logConversion(logf func(string, ...any), path string, conv *configConversion) {
	logf("config: %s predates switchyard 1.0; converted it to the 1.0 format:", path)
	for _, ch := range conv.Changes {
		logf("config:   %s", ch)
	}
	if conv.Written {
		logf("config: original kept as %s; the converted config is saved", conv.Backup)
		return
	}
	if conv.Backup != "" {
		logf("config: WARNING: %s. The original is kept as %s; switchyard is running on the "+
			"converted copy in memory.", conv.Problem, conv.Backup)
		return
	}
	logf("config: WARNING: %s. The file is unchanged and still in the old format; "+
		"switchyard is running on the converted copy in memory. Keep a copy of the file, "+
		"then use Configure > Save and apply to write the new format.", conv.Problem)
}
