package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// v040Example is config.example.json exactly as v0.4.0 shipped it: the shape
// every pre-1.0 install is in.
const v040Example = `{
  "statusListen": ":7160",
  "minDwellSeconds": 60,
  "maxDwellSeconds": 900,
  "pollSeconds": 2,
  "gatewayPollSeconds": 30,
  "dialTimeoutSeconds": 10,

  "pools": [
    { "name": "RIPTIDE",      "host": "127.0.0.1", "port": 23336, "statusPort": 7154 },
    { "name": "OmegaPool",    "host": "127.0.0.1", "port": 23337, "statusPort": 7155 },
    { "name": "Lazarus Pool", "host": "127.0.0.1", "port": 23338, "statusPort": 7156 }
  ],

  "rigs": [
    { "listen": "0.0.0.0:23401" },
    { "listen": "0.0.0.0:23402" }
  ]
}`

func writeTemp(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestV040ConfigConverts(t *testing.T) {
	c, conv, err := readConfig(writeTemp(t, v040Example))
	if err != nil {
		t.Fatalf("v0.4.0 example did not convert: %v", err)
	}
	if conv == nil {
		t.Fatal("no conversion reported for a pre-1.0 file")
	}
	if c.ConfigVersion != 1 || c.DashboardPort != 7160 || c.DashboardHost != "" || c.DashboardPollSeconds != 2 {
		t.Errorf("top level: version %d port %d host %q poll %g", c.ConfigVersion, c.DashboardPort, c.DashboardHost, c.DashboardPollSeconds)
	}
	if len(c.Rigs) != 2 || c.Rigs[0].Port != 23401 || c.Rigs[1].Port != 23402 {
		t.Errorf("rigs = %+v", c.Rigs)
	}
	for _, r := range c.Rigs {
		if r.Protocol != "sv1" {
			t.Errorf("rig %d protocol %q, want sv1", r.Port, r.Protocol)
		}
	}
	for _, p := range c.Pools {
		if p.Protocol != "sv1" || p.AuthorityKey != "" {
			t.Errorf("pool %s protocol %q key %q, want plain sv1", p.Name, p.Protocol, p.AuthorityKey)
		}
	}
	if c.Pools[1].Name != "OmegaPool" || c.Pools[1].StatusPort != 7155 {
		t.Errorf("pool carried over wrong: %+v", c.Pools[1])
	}
	all := strings.Join(conv.Changes, "\n")
	for _, want := range []string{
		`statusListen ":7160" became dashboardPort 7160`,
		"pollSeconds renamed dashboardPollSeconds",
		`"0.0.0.0:23401" to 23401`,
		`protocol "sv1" set on 3 pools and 2 rigs`,
		"configVersion 1 added",
	} {
		if !strings.Contains(all, want) {
			t.Errorf("changes do not mention %q:\n%s", want, all)
		}
	}
}

func TestConversionCarriesSoloAndShares(t *testing.T) {
	body := `{"statusListen":":7160","pools":[
		{"name":"A","host":"h","port":1,"statusPort":2,"share":75},
		{"host":"h","port":3,"statusPort":4,"solo":true,"share":25}],
		"rigs":[{"listen":":23401"}]}`
	c, _, err := readConfig(writeTemp(t, body))
	if err != nil {
		t.Fatal(err)
	}
	if !c.Pools[1].Solo || c.Pools[0].Share == nil || *c.Pools[0].Share != 75 {
		t.Errorf("solo/share lost: %+v / %+v", c.Pools[0], c.Pools[1])
	}
}

func TestConversionKeepsALoopbackDashboard(t *testing.T) {
	body := `{"statusListen":"127.0.0.1:8080","pools":[{"name":"A","host":"h","port":1,"statusPort":2}],"rigs":[]}`
	c, conv, err := readConfig(writeTemp(t, body))
	if err != nil {
		t.Fatal(err)
	}
	if c.DashboardPort != 8080 || c.DashboardHost != "127.0.0.1" {
		t.Errorf("dashboard %q:%d, want 127.0.0.1:8080", c.DashboardHost, c.DashboardPort)
	}
	if !strings.Contains(strings.Join(conv.Changes, "\n"), `dashboardHost "127.0.0.1"`) {
		t.Errorf("the host change is not reported: %v", conv.Changes)
	}
}

// The two settings with no faithful 1.0 equivalent are refused with the
// reason, not dropped.
func TestConversionRefusesWhatItCannotCarry(t *testing.T) {
	cases := map[string]struct{ body, want string }{
		"rig bound to one address": {
			`{"pools":[{"name":"A","host":"h","port":1,"statusPort":2}],"rigs":[{"listen":"127.0.0.1:23401"}]}`,
			"every address",
		},
		"version rolling set": {
			`{"versionRollingMask":"1fffe000","pools":[{"name":"A","host":"h","port":1,"statusPort":2}],"rigs":[{"listen":":23401"}]}`,
			"no longer supports version rolling",
		},
		"old and new keys mixed": {
			`{"statusListen":":7160","dashboardPort":7160,"pools":[],"rigs":[]}`,
			"mixes keys",
		},
		"a typo in an old file": {
			`{"statusListen":":7160","pollSecons":2,"pools":[],"rigs":[]}`,
			"pollSecons",
		},
		"a newer format": {
			`{"configVersion":2,"pools":[],"rigs":[]}`,
			"newer switchyard",
		},
	}
	for name, c := range cases {
		p := writeTemp(t, c.body)
		_, _, err := readConfig(p)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want an error mentioning %q", name, err, c.want)
		}
		if got, _ := os.ReadFile(p); string(got) != c.body {
			t.Errorf("%s: a refused file was modified", name)
		}
	}
}

func TestEmptyVersionRollingMaskConvertsSilently(t *testing.T) {
	body := `{"versionRollingMask":"","pools":[{"name":"A","host":"h","port":1,"statusPort":2}],"rigs":[{"listen":":23401"}]}`
	_, conv, err := readConfig(writeTemp(t, body))
	if err != nil {
		t.Fatalf("the default empty mask was refused: %v", err)
	}
	if strings.Contains(strings.Join(conv.Changes, "\n"), "versionRolling") {
		t.Errorf("an empty mask should not be worth a line: %v", conv.Changes)
	}
}

// A file in the 1.0 shape from a pre-release build only needs the version.
func TestUnversionedCurrentShapeIsStamped(t *testing.T) {
	body := `{"dashboardPort":7160,"pools":[{"name":"A","host":"h","port":1,"statusPort":2,"protocol":"sv1"}],
		"rigs":[{"port":23401,"protocol":"sv1"}]}`
	c, conv, err := readConfig(writeTemp(t, body))
	if err != nil {
		t.Fatal(err)
	}
	if c.ConfigVersion != 1 || len(conv.Changes) != 1 || conv.Changes[0] != "configVersion 1 added" {
		t.Errorf("version %d changes %v, want only the version stamped", c.ConfigVersion, conv.Changes)
	}
}

func TestCurrentConfigIsNotConverted(t *testing.T) {
	body := `{"configVersion":1,"dashboardPort":7160,"pools":[{"name":"A","host":"h","port":1,"statusPort":2,"protocol":"sv1"}],
		"rigs":[{"port":23401,"protocol":"sv1"}]}`
	_, conv, err := readConfig(writeTemp(t, body))
	if err != nil || conv != nil {
		t.Errorf("a current file: conv %v, err %v; want neither", conv, err)
	}
}

// Writing it back: the original is kept byte for byte, the converted file
// reads back as current, and the next boot has nothing to do.
func TestPersistConversionKeepsTheOriginal(t *testing.T) {
	p := writeTemp(t, v040Example)
	c, conv, err := readConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 24, 22, 15, 0, 0, time.UTC)
	persistConversion(p, c, conv, now)
	if !conv.Written || conv.Problem != "" {
		t.Fatalf("not written: %q", conv.Problem)
	}
	if want := p + ".pre-v1-20261124T221500Z.bak"; conv.Backup != want {
		t.Errorf("backup at %s, want %s", conv.Backup, want)
	}
	kept, _ := os.ReadFile(conv.Backup)
	if !bytes.Equal(kept, []byte(v040Example)) {
		t.Error("the backup is not the original, byte for byte")
	}
	written, _ := os.ReadFile(p)
	if !bytes.Contains(written, []byte(`"configVersion": 1`)) {
		t.Errorf("converted file has no configVersion:\n%s", written)
	}
	c2, conv2, err := readConfig(p)
	if err != nil || conv2 != nil {
		t.Fatalf("second boot: conv %v err %v; want a current file", conv2, err)
	}
	if c2.DashboardPort != 7160 || len(c2.Rigs) != 2 {
		t.Errorf("reloaded config differs: %+v", c2)
	}

	// A second conversion in the same second must not overwrite the first
	// backup; it leaves the file alone instead.
	p2 := writeTemp(t, v040Example)
	c3, conv3, _ := readConfig(p2)
	if err := os.WriteFile(p2+".pre-v1-20261124T221500Z.bak", []byte("earlier"), 0o600); err != nil {
		t.Fatal(err)
	}
	persistConversion(p2, c3, conv3, now)
	if conv3.Written || conv3.Problem == "" {
		t.Error("a conversion overwrote an existing backup")
	}
	if got, _ := os.ReadFile(p2); string(got) != v040Example {
		t.Error("the original was modified without a backup of its own")
	}
}

// The editor's save stamps the version on a config built in memory, and a
// version this switchyard does not write is refused.
func TestValidateChecksTheVersion(t *testing.T) {
	c := config{}
	c.applyDefaults()
	if c.ConfigVersion != currentConfigVersion {
		t.Errorf("applyDefaults stamped %d", c.ConfigVersion)
	}
	c.ConfigVersion = 2
	if err := c.validate(); err == nil {
		t.Error("validate accepted configVersion 2")
	}
}

// The example shipped in the repository is what people copy, so it must be the
// current format exactly -- not one switchyard quietly converts on every boot.
func TestExampleConfigIsCurrent(t *testing.T) {
	_, conv, err := readConfig("config.example.json")
	if err != nil || conv != nil {
		t.Errorf("config.example.json: conv %v, err %v; want a current, valid file", conv, err)
	}
}
