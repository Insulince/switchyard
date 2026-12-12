package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net"
	"strconv"
	"sync"
	"time"
)

// maxLine bounds one stratum line. mining.notify carries the full merkle
// branch and both coinbase halves, so it is the largest thing on the wire by
// a wide margin -- but it is still nowhere near this. The generous ceiling is
// purely so a malformed peer cannot make us allocate without bound.
const maxLine = 4 << 20

// upstreamIdleTimeout is how long we tolerate silence from a gateway before
// assuming the socket is dead and reconnecting.
//
// A DATUM gateway pushes work continuously whether or not anything is
// hashing against it, so real silence means the socket is gone. Note this is
// OUR timer against the gateway on localhost; it is unrelated to the
// gateway's own unimplemented-keepalive reconnect against its Prime.
const upstreamIdleTimeout = 5 * time.Minute

// pendingSubmit remembers who asked, so a gateway's reply can be routed back
// to the right rig with the id that rig used. Upstream ids are ours; rigs
// have their own numbering and we must not leak one into the other.
//
// Exactly one of sess / resCh is set. sess is an SV1 downstream, answered by a
// stratum line with downID; resCh is a canonical (SV2) downstream, answered by a
// value on the channel. Either way the accounting is identical.
type pendingSubmit struct {
	sess   *rigSession
	downID json.RawMessage
	resCh  chan sv2SubmitResult
	// diff is what this share is worth if accepted: the difficulty of the
	// job it was mined on. See jobDiff.
	diff uint64
}

// jobDiffMemory is how many recent jobs keep their difficulty. A share for a
// job older than this is stale and would be rejected anyway; one that is
// somehow accepted falls back to the current difficulty.
const jobDiffMemory = 64

// upstream is one persistent stratum session from switchyard to one gateway,
// on behalf of one rig. There is a full mesh: every rig holds an open session
// to every gateway, all the time.
//
// That mesh is the entire trick. A DATUM gateway keeps its vardiff state in
// T_DATUM_MINER_DATA hanging off the stratum client object, so it lives and
// dies with the TCP connection and is NOT keyed by worker name. If we dialled
// a gateway only while a rig was pointed at it, every rotation would reset
// that gateway's difficulty to the floor and force it to re-climb. By holding
// all sessions open permanently, only the rig-facing connection cycles: each
// gateway's per-rig difficulty merely sags toward the pool-supplied floor
// while idle (bounded by override_vardiff_min) and recovers when work returns.
type upstream struct {
	pool    poolConfig
	rig     rigConfig
	rigIdx  int
	poolIdx int
	co      *coordinator

	// user and pass are whatever the MINER authorised with, learned when it
	// first connects and then presented upstream unchanged. Empty until then,
	// which is why session() waits rather than dialling immediately.
	user string
	pass string

	mu              sync.Mutex
	w               *connWriter
	conn            net.Conn
	connectedAt     time.Time
	ready           bool
	extranonce1     string
	extranonce2Size int
	configureResult json.RawMessage
	lastDiff        []byte
	lastNotify      []byte
	// sessions is every SV1 miner currently bound here, each with the
	// one-byte extranonce2 prefix that is its private slice of this
	// upstream's nonce space -- or noPrefix, when the gateway left no byte to
	// spare.
	//
	// A port is a VIRTUAL rig. Whatever hardware is behind it -- one ASIC,
	// or fifty rented machines -- is one entity to switchyard: one gateway
	// session, one difficulty, one line in every table. The gateway hands
	// this session an extranonce1 and an 8-byte extranonce2; switchyard
	// keeps the first byte of extranonce2 for itself and gives each miner
	// extranonce1+prefix with a 7-byte extranonce2 (slots.go). This is what
	// every stratum proxy does; it is what the gateway itself does to the
	// miners behind it.
	sessions map[*rigSession]int
	nextID   uint64
	pending  map[uint64]pendingSubmit

	// diff is the difficulty the gateway has set on this session.
	diff uint64
	// jobDiff is the difficulty in force when each recent job was sent.
	//
	// A share is worth its JOB's difficulty, not the latest set_difficulty:
	// a new difficulty applies to jobs sent after it, and work already in
	// flight was done at the old one. DATUM credits shares exactly this way
	// (stratum_job_diffs). Crediting at the latest value instead turned a
	// solo gateway's vardiff ramp -- it starts a rig at 1 and reached 268M
	// within a minute -- into 4.3 million TH/s from a single rig.
	jobDiff  map[string]uint64
	jobOrder []string

	// Share accounting: the status counters, the fairness band's dwell chunks
	// and the "right now" rate ring. Shared with *sv2Link; see linkstats.go.
	linkStats

	// --- canonical (SV2) downstream support: the SV2-rig -> SV1-pool cell ---
	//
	// canons is every SV2 miner bound here, with its slot in the same
	// extranonce space as sessions: the SV1 work this link receives is
	// synthesised into an sv2Work and pushed to each. The job maps bridge the
	// gateway's opaque SV1 job strings to the uint32 ids an SV2 channel uses,
	// so a share names the exact job it was mined on.
	canons        map[canonDownstream]int
	lastNotifyRaw json.RawMessage // params of the most recent notify, for synthesis
	canonJobFwd   map[string]uint32
	canonJobRev   map[uint32]string
	canonJobOrder []uint32
	canonNextJob  uint32
}

// canonChannelID is the channel id switchyard presents to an SV2 rig bound to an
// SV1 pool. The value is arbitrary -- each SV2 miner has its own connection, and
// channel ids are per connection -- but it must be stable for the session, so a
// constant is exactly right.
const canonChannelID uint32 = 1

func newUpstream(co *coordinator, rigIdx, poolIdx int, rig rigConfig, pool poolConfig) *upstream {
	return &upstream{
		pool:        pool,
		rig:         rig,
		rigIdx:      rigIdx,
		poolIdx:     poolIdx,
		co:          co,
		pending:     map[uint64]pendingSubmit{},
		jobDiff:     map[string]uint64{},
		sessions:    map[*rigSession]int{},
		canons:      map[canonDownstream]int{},
		canonJobFwd: map[string]uint32{},
		canonJobRev: map[uint32]string{},
	}
}

// sessionsLocked snapshots the bound sessions. Caller holds u.mu; the copy is
// so the caller can drop the lock before touching a session, since a
// session's own goroutine calls back into detach as it unwinds.
func (u *upstream) sessionsLocked() []*rigSession {
	out := make([]*rigSession, 0, len(u.sessions))
	for s := range u.sessions {
		out = append(out, s)
	}
	return out
}

// canonsLocked snapshots the bound SV2 miners, for the same reason.
func (u *upstream) canonsLocked() []canonDownstream {
	out := make([]canonDownstream, 0, len(u.canons))
	for d := range u.canons {
		out = append(out, d)
	}
	return out
}

// heldLocked lists the slot of every miner bound here, of either protocol:
// they share one extranonce space. Caller holds u.mu.
func (u *upstream) heldLocked() []int {
	held := make([]int, 0, len(u.sessions)+len(u.canons))
	for _, p := range u.sessions {
		held = append(held, p)
	}
	for _, p := range u.canons {
		held = append(held, p)
	}
	return held
}

// dropForReauth closes this upstream's socket so its run loop reconnects and
// re-authorises.
//
// Stratum has no way to change the authorised user on a live session, so when
// a miner turns up under a different name the only correct response is a fresh
// handshake. Closing the connection is how that is requested: the read loop
// errors, session() returns, and the retry picks up the new credentials.
func (u *upstream) dropForReauth() {
	u.mu.Lock()
	conn := u.conn
	u.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (u *upstream) logf(format string, args ...any) {
	log.Printf("[%s->%s] "+format, append([]any{u.co.rigLabel(u.rigIdx), u.pool.displayName()}, args...)...)
}

// run keeps one gateway session alive forever, reconnecting with backoff.
func (u *upstream) run(ctx context.Context) {
	backoff := time.Second
	for ctx.Err() == nil {
		if err := u.session(ctx); err != nil && ctx.Err() == nil {
			u.logf("session ended: %v (retry in %s)", err, backoff)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
		// A session that survived long enough to be useful earns a fresh
		// fast retry; only genuinely flapping gateways get backed off.
		if u.sessionWasHealthy() {
			backoff = time.Second
		}
	}
}

func (u *upstream) sessionWasHealthy() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.lastNotify != nil
}

func (u *upstream) session(ctx context.Context) error {
	// Nothing is dialled until the rig has said who it is. Connecting first
	// and authorising later is not an option in stratum -- the username is
	// part of the handshake -- and inventing one is precisely what this
	// design exists to stop doing.
	user, pass, ok := u.co.creds[u.rigIdx].waitKnown(ctx)
	if !ok {
		return nil
	}
	u.mu.Lock()
	u.user, u.pass = user, pass
	u.mu.Unlock()

	d := net.Dialer{Timeout: u.co.cfg.dialTimeout()}
	conn, err := d.DialContext(ctx, "tcp", u.pool.stratumAddr())
	if err != nil {
		return fmt.Errorf("dial %s: %w", u.pool.stratumAddr(), err)
	}
	defer conn.Close()
	// readLoop blocks on the socket, not on ctx. Without this a cancelled
	// generation (a config reload) leaves its gateway sessions alive: they
	// keep receiving notifies and keep rotating a coordinator nothing is
	// attached to any more, in parallel with the live one.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	u.mu.Lock()
	u.conn, u.w = conn, newConnWriter(conn)
	u.connectedAt = time.Now()
	u.ready = false
	u.lastNotify, u.lastDiff = nil, nil
	// Job ids belong to the connection that issued them.
	u.jobDiff, u.jobOrder = map[string]uint64{}, nil
	u.mu.Unlock()

	defer func() {
		u.mu.Lock()
		u.ready = false
		u.conn, u.connectedAt = nil, time.Time{}
		if u.w != nil {
			u.w.close()
		}
		bound := u.sessionsLocked()
		canons := u.canonsLocked()
		u.mu.Unlock()
		// A rig bound to a gateway we just lost is holding a dead route.
		// Drop it so it reconnects and gets rebound to a live gateway.
		for _, s := range bound {
			s.close()
		}
		for _, d := range canons {
			d.stop()
		}
	}()

	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 64<<10), maxLine)

	if err := u.handshake(sc, conn); err != nil {
		return fmt.Errorf("handshake: %w", err)
	}

	u.mu.Lock()
	u.ready = true
	en1 := u.extranonce1
	u.mu.Unlock()
	u.logf("ready as %s (extranonce1=%s)", u.user, en1)
	// A rig that bound to a fallback while this session was still coming up
	// belongs here; see gatewayReady.
	if u.co != nil {
		u.co.gatewayReady(u.rigIdx, u.poolIdx)
	}

	return u.readLoop(sc, conn)
}

// handshake performs mining.configure (optional), mining.subscribe and
// mining.authorize in that order. The order is fixed by the protocol:
// configure is only legal before subscribe, which is exactly why we
// negotiate version rolling here on the rig's behalf rather than passing the
// rig's own request through later.
func (u *upstream) handshake(sc *bufio.Scanner, conn net.Conn) error {
	_ = conn.SetDeadline(time.Now().Add(u.co.cfg.dialTimeout()))
	defer func() { _ = conn.SetDeadline(time.Time{}) }()

	// No mining.configure / version-rolling negotiation. switchyard never
	// negotiates version rolling upstream: the gateway treats the extension as a
	// contract in both directions (datum_stratum.c:1255), so once negotiated it
	// REQUIRES params[5] on every submit -- and a rig that never asked for it
	// sends five params and has every share rejected as bad-version. There is no
	// safe way to enable it unless every rig uses it, so the option does not
	// exist. configureResult therefore stays nil, and the downstream configure
	// reply reflects that (no version rolling offered).

	if err := u.w.writeLine([]byte(`{"id":2,"method":"mining.subscribe","params":["switchyard/1.0"]}`)); err != nil {
		return err
	}
	resp, err := u.readUntilResponse(sc, "2")
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	if err := u.applySubscribe(resp.Result); err != nil {
		return err
	}

	auth := fmt.Sprintf(`{"id":3,"method":"mining.authorize","params":[%q,%q]}`, u.user, u.pass)
	if err := u.w.writeLine([]byte(auth)); err != nil {
		return err
	}
	resp, err = u.readUntilResponse(sc, "3")
	if err != nil {
		return fmt.Errorf("authorize: %w", err)
	}
	var ok bool
	if err := json.Unmarshal(resp.Result, &ok); err != nil || !ok {
		return fmt.Errorf("authorize rejected for %q: result=%s error=%s", u.user, resp.Result, resp.Error)
	}
	return nil
}

// applySubscribe records the extranonce1 and extranonce2 size this gateway
// assigned us. These are per-session values baked into the coinbase, so they
// are the reason a rig cannot be silently swung between gateways: a share
// mined under one gateway's extranonce1 is simply a different share and
// cannot be re-addressed to another.
func (u *upstream) applySubscribe(result json.RawMessage) error {
	var arr []json.RawMessage
	if err := json.Unmarshal(result, &arr); err != nil {
		return fmt.Errorf("decoding subscribe result: %w", err)
	}
	if len(arr) < 3 {
		return fmt.Errorf("subscribe result has %d fields, want 3", len(arr))
	}
	var en1 string
	if err := json.Unmarshal(arr[1], &en1); err != nil {
		return fmt.Errorf("decoding extranonce1: %w", err)
	}
	var en2 int
	if err := json.Unmarshal(arr[2], &en2); err != nil {
		return fmt.Errorf("decoding extranonce2_size: %w", err)
	}
	u.mu.Lock()
	u.extranonce1, u.extranonce2Size = en1, en2
	u.mu.Unlock()
	return nil
}

// readUntilResponse consumes lines until the response to id arrives,
// dispatching any notifications that overtake it. Gateways routinely push a
// job before answering a subscribe, so this cannot assume ordering.
func (u *upstream) readUntilResponse(sc *bufio.Scanner, id string) (*message, error) {
	for sc.Scan() {
		// COPY. bufio.Scanner hands back a slice into a buffer it reuses on
		// the very next Scan, and handleNotification retains what it is given
		// for the lifetime of the session. Aliasing here meant lastNotify and
		// lastDiff silently mutated into whatever line arrived afterwards --
		// a share rejection, half a job -- and rigs were primed with that.
		line := append([]byte(nil), sc.Bytes()...)
		if len(line) == 0 {
			continue
		}
		var m message
		if err := json.Unmarshal(line, &m); err != nil {
			continue
		}
		if m.isNotification() {
			u.handleNotification(&m, line)
			continue
		}
		if string(m.ID) == id {
			return &m, nil
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("connection closed awaiting response %s", id)
}

func (u *upstream) readLoop(sc *bufio.Scanner, conn net.Conn) error {
	for {
		_ = conn.SetReadDeadline(time.Now().Add(upstreamIdleTimeout))
		if !sc.Scan() {
			if err := sc.Err(); err != nil {
				return err
			}
			return fmt.Errorf("gateway closed the connection")
		}
		line := append([]byte(nil), sc.Bytes()...)
		if len(line) == 0 {
			continue
		}
		var m message
		if err := json.Unmarshal(line, &m); err != nil {
			u.logf("undecodable line dropped: %s", truncate(line, 160))
			continue
		}
		if m.isNotification() {
			u.handleNotification(&m, line)
			continue
		}
		u.routeResponse(&m)
	}
}

func (u *upstream) handleNotification(m *message, line []byte) {
	switch m.Method {
	case "mining.notify":
		// params[1] is prevhash. A change means the network moved on, which
		// is our rotation clock -- and it costs nothing to observe, because
		// every gateway already pushes a fresh job on every block. No
		// blocknotify wiring and no node restart required to get it.
		if ph, ok := paramStringAt(m.Params, 1); ok {
			u.co.noteBlock(ph)
		}
		u.mu.Lock()
		if job, ok := paramStringAt(m.Params, 0); ok {
			u.noteJobLocked(job)
		}
		// Copied again rather than trusted: this is retained until the next
		// job arrives, and every caller getting the ownership right is a
		// weaker guarantee than not needing them to.
		u.lastNotify = append([]byte(nil), line...)
		u.lastNotifyRaw = append(json.RawMessage(nil), m.Params...)
		bound := u.sessionsLocked()
		canons, canonWork := u.canonPushLocked()
		u.mu.Unlock()
		for _, s := range bound {
			s.push(line)
		}
		for _, d := range canons {
			d.pushWork(canonWork)
		}

	case "mining.set_difficulty":
		// Difficulty is REBUILT from the parsed number rather than replayed
		// from the wire. A rig that receives a malformed set_difficulty does
		// not complain -- it just keeps working at its default of 1 and
		// floods the gateway with shares four thousand times too easy. Since
		// nothing downstream can detect the mistake, nothing we cannot parse
		// is allowed to become a difficulty in the first place.
		f, ok := paramNumberAt(m.Params, 0)
		if !ok || !(f > 0) || math.IsInf(f, 0) {
			u.logf("ignoring unparseable set_difficulty: %s", truncate(line, 120))
			return
		}
		// Forward the exact value the gateway chose; the rig's target must
		// match the gateway's or shares are rejected. Accounting keeps whole
		// units -- 1023.984375 credits as 1024, which is what a human reads
		// on the card and is within a fifteen-thousandth of the truth.
		line = []byte(fmt.Sprintf(`{"id":null,"method":"mining.set_difficulty","params":[%s]}`,
			strconv.FormatFloat(f, 'f', -1, 64)))
		d := uint64(math.Round(f))
		if d == 0 {
			d = 1
		}

		u.mu.Lock()
		changed := u.diff != d
		u.lastDiff = line
		u.diff = d
		bound := u.sessionsLocked()
		// A difficulty change is a new target for an SV2 downstream; re-push the
		// current work carrying it.
		canons, canonWork := u.canonPushLocked()
		u.mu.Unlock()
		// Difficulty is the one push worth logging: it is rare, and a rig
		// working at a difficulty the gateway is not expecting is invisible
		// from every other vantage point until the reject counter explodes.
		if changed {
			u.logf("difficulty now %s", truncate(line, 120))
		}
		for _, s := range bound {
			s.push(line)
		}
		for _, d := range canons {
			d.pushWork(canonWork)
		}

	case "mining.set_extranonce":
		// The gateway reassigned our extranonce1 mid-session. Any rig bound
		// to us is now mining a coinbase we no longer own, so drop it and
		// let it re-subscribe against the new value rather than forwarding
		// an extension its firmware may not implement.
		if en1, ok := paramStringAt(m.Params, 0); ok {
			u.mu.Lock()
			u.extranonce1 = en1
			if en2, ok := paramsAt(m.Params, 1); ok {
				var n int
				if json.Unmarshal(en2, &n) == nil {
					u.extranonce2Size = n
				}
			}
			bound := u.sessionsLocked()
			canons := u.canonsLocked()
			u.mu.Unlock()
			u.logf("extranonce reassigned to %s; rebinding rig", en1)
			for _, s := range bound {
				s.close()
			}
			for _, d := range canons {
				d.stop()
			}
		}

	default:
		// mining.ping and friends. Nothing downstream needs them.
	}
}

func (u *upstream) routeResponse(m *message) {
	var id uint64
	if err := json.Unmarshal(m.ID, &id); err != nil {
		return
	}
	u.mu.Lock()
	p, ok := u.pending[id]
	delete(u.pending, id)
	accepted := false
	if ok {
		// A share is accepted only on a literal true. Anything else -- false,
		// null, an error object -- is a rejection, and lumping them together
		// is right here: the status view answers "is this rig working", and
		// every non-true answer means it is not.
		if string(m.Result) == "true" {
			accepted = true
			u.noteAcceptedLocked(time.Now(), p.diff)
		} else {
			u.rejected++
		}
		u.lastShare = time.Now()
	}
	u.mu.Unlock()
	// Outside the lock, and a single atomic load when no dashboard is
	// watching: this is the path every accepted share takes back to the
	// miner, and an animation must not be able to slow it.
	if accepted && u.co != nil {
		u.co.feed.publish(shareEvent{Kind: "gw", Rig: u.rigIdx, Pool: u.poolIdx, N: 1})
	}
	if !ok {
		return
	}
	// The gateway's reason, which the counter above throws away. A reject rate
	// is only actionable once you know which kind it is -- stale (the rig was
	// slow onto a new block), low difficulty (it hashed against an old target),
	// a bad job id or a bad version -- and the pool's own answer is the only
	// place that says. Rejects are a small fraction of shares, so one line each
	// costs nothing, and a rig rejected wholesale floods the log exactly when
	// someone needs to see it.
	if !accepted {
		u.logf("share rejected at difficulty %d: %s", p.diff, rejectReason(m))
	}
	// A canonical (SV2) downstream is answered on its channel, not with a
	// stratum line. Accounting above is identical either way.
	if p.resCh != nil {
		code := ""
		if !accepted {
			code = "rejected"
			if len(m.Error) > 0 && string(m.Error) != "null" {
				code = string(m.Error)
			}
		}
		p.resCh <- sv2SubmitResult{OK: accepted, Code: code}
		return
	}
	res := m.Result
	if len(res) == 0 {
		res = json.RawMessage("null")
	}
	errField := m.Error
	if len(errField) == 0 {
		errField = json.RawMessage("null")
	}
	p.sess.send([]byte(fmt.Sprintf(`{"id":%s,"result":%s,"error":%s}`, rawID(p.downID), res, errField)))
}

// rejectReason renders a gateway's answer to a rejected mining.submit. DATUM
// answers with an error array ([code, "message", traceback]); anything else is
// shown raw rather than guessed at.
func rejectReason(m *message) string {
	if len(m.Error) > 0 && string(m.Error) != "null" {
		var arr []json.RawMessage
		if json.Unmarshal(m.Error, &arr) == nil && len(arr) >= 2 {
			var msg string
			if json.Unmarshal(arr[1], &msg) == nil && msg != "" {
				return fmt.Sprintf("%s (code %s)", msg, string(arr[0]))
			}
		}
		return string(m.Error)
	}
	if len(m.Result) == 0 {
		return "result missing, no error given"
	}
	return "result " + string(m.Result) + ", no error given"
}

// noteJobLocked records the difficulty a job was sent at, keeping the most
// recent jobDiffMemory. Caller holds u.mu.
func (u *upstream) noteJobLocked(job string) {
	if _, seen := u.jobDiff[job]; !seen {
		u.jobOrder = append(u.jobOrder, job)
		if len(u.jobOrder) > jobDiffMemory {
			delete(u.jobDiff, u.jobOrder[0])
			u.jobOrder = u.jobOrder[1:]
		}
	}
	u.jobDiff[job] = u.diff
}

// submit forwards a rig's share to this gateway under our own id, rewriting
// the worker name to the one our session authorised with.
func (u *upstream) submit(sess *rigSession, downID json.RawMessage, params json.RawMessage) error {
	fixed, err := replaceParam0(params, u.user)
	if err != nil {
		return fmt.Errorf("rewriting worker name: %w", err)
	}
	u.mu.Lock()
	if !u.ready || u.w == nil {
		u.mu.Unlock()
		return fmt.Errorf("gateway %s not ready", u.pool.displayName())
	}
	// Put the prefix back. The miner rolled its 7 bytes; the gateway
	// expects the 8 it handed out, and the leading byte is the one that
	// says which miner this was.
	if prefix, ok := u.sessions[sess]; ok && prefix != noPrefix {
		en2, _ := paramStringAt(params, 2)
		fixed, err = replaceParamAt(fixed, 2, fmt.Sprintf("%02x", prefix)+en2)
		if err != nil {
			u.mu.Unlock()
			return fmt.Errorf("rewriting extranonce2: %w", err)
		}
	}
	u.nextID++
	u.submitted++
	id := u.nextID + 100 // stay clear of the handshake ids
	jobID, _ := paramStringAt(params, 1)
	worth, known := u.jobDiff[jobID]
	if !known {
		worth = u.diff
	}
	u.pending[id] = pendingSubmit{sess: sess, downID: downID, diff: worth}
	w := u.w
	u.mu.Unlock()

	return w.writeLine([]byte(fmt.Sprintf(`{"id":%d,"method":"mining.submit","params":%s}`, id, fixed)))
}

// attach binds a rig session to this gateway and primes it with the current
// difficulty and job, so the rig starts hashing immediately rather than
// waiting for the next push.
func (u *upstream) attach(sess *rigSession) (en1 string, en2 int, configure json.RawMessage, ok bool) {
	u.mu.Lock()
	if !u.ready {
		u.mu.Unlock()
		return "", 0, nil, false
	}
	// An SV1 miner states no minimum: it rolls whatever it is told.
	prefix, err := slotFor(u.extranonce2Size, 0, u.heldLocked())
	if err != nil {
		u.mu.Unlock()
		u.logf("refusing another miner: %v", err)
		return "", 0, nil, false
	}
	if len(u.sessions)+len(u.canons) == 0 {
		// Only on the FIRST miner: a second one joining a live port is adding
		// to a measurement, not starting one.
		u.startVisitLocked(time.Now())
	}
	u.sessions[sess] = prefix
	en1, en2, configure = u.extranonce1, u.extranonce2Size, u.configureResult
	if prefix != noPrefix {
		en1 += fmt.Sprintf("%02x", prefix)
		en2 -= prefixBytes
	}
	u.mu.Unlock()
	return en1, en2, configure, true
}

// There is deliberately NO reconnect eviction. "Same worker name from the
// same address" was tried and displaced the wrong miner: behind Docker's
// published port every external miner arrives from the bridge address, and
// rented hashrate routinely shares one worker name. A stale session -- a
// miner that vanished without closing its socket -- is reaped by TCP
// keepalive within a couple of minutes and by the next rotation regardless;
// until then it shows as one more miner on the port, and holds one of 256
// slots. That is cheaper than ever closing a live miner by mistake.

// minerCount is how many miners are bound to this upstream right now.
func (u *upstream) minerCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.sessions) + len(u.canons)
}

// primeSession sends the current difficulty and job to a freshly bound rig.
//
// The difficulty MUST go first. A gateway only pushes mining.set_difficulty
// when the value changes, so a rig that misses it never hears the value again
// -- and a gateway pinned at a fixed vardiff_min never changes it at all.
func (u *upstream) primeSession(sess *rigSession) {
	u.mu.Lock()
	diff, notify := u.lastDiff, u.lastNotify
	u.mu.Unlock()
	if diff != nil {
		sess.send(diff)
		sess.logf("primed with %s", truncate(diff, 120))
	} else {
		sess.logf("WARNING: gateway %s never announced a difficulty; rig will default to 1", u.pool.displayName())
	}
	if notify != nil {
		sess.send(notify)
	}
}

func (u *upstream) detach(sess *rigSession) {
	u.mu.Lock()
	delete(u.sessions, sess)
	if len(u.sessions)+len(u.canons) == 0 {
		u.boundAt = time.Time{}
	}
	// Shares still in flight for a session that just went away have nowhere
	// to land; drop their bookkeeping rather than leaking the map.
	for id, p := range u.pending {
		if p.sess == sess {
			delete(u.pending, id)
		}
	}
	u.mu.Unlock()
}

// grantedConfigure is the mining.configure result this upstream session
// actually negotiated, or nil if it negotiated none. A rig must never be told
// it has an extension the upstream does not hold.
func (u *upstream) grantedConfigure() json.RawMessage {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.configureResult
}

func (u *upstream) isReady() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.ready
}

// --- canonical (SV2) downstream: the SV2-rig -> SV1-pool translate cell ---

// canonPushLocked returns the bound SV2 downstreams and the work to push them,
// or nothing when none is bound or there is no translatable work. One snapshot
// serves them all: pushWork never sends the extranonce prefix, which is the only
// field that differs between miners and went out once, on channel open. Caller
// holds u.mu; the push happens after the lock is dropped.
func (u *upstream) canonPushLocked() ([]canonDownstream, sv2Work) {
	if len(u.canons) == 0 {
		return nil, sv2Work{}
	}
	w, ok := u.synthCanonWorkLocked()
	if !ok {
		return nil, sv2Work{}
	}
	return u.canonsLocked(), w
}

// synthCanonWorkLocked builds an sv2Work from this SV1 session's current state:
// commitment and header fields from the last notify, the extranonce prefix from
// the subscribe, the target from the current difficulty. Caller holds u.mu. ok is
// false when there is no translatable XBT job yet. The header byte orders and the
// difficulty->target relation here are per spec but confirmed on the live run
// against a gateway, not by the leaf-equivalence proof.
func (u *upstream) synthCanonWorkLocked() (sv2Work, bool) {
	if u.lastNotifyRaw == nil || !u.ready {
		return sv2Work{}, false
	}
	en1, err := hex.DecodeString(u.extranonce1)
	if err != nil {
		return sv2Work{}, false
	}
	sv1Job, j, err := sv1NotifyToJob(u.lastNotifyRaw, en1, u.extranonce2Size)
	if err != nil {
		return sv2Work{}, false // not XBT work this can translate
	}
	diff := u.diff
	if diff == 0 {
		diff = 1
	}
	return sv2Work{
		ChannelID:        canonChannelID,
		ExtranoncePrefix: en1,
		JobID:            u.canonJobIDLocked(sv1Job),
		Commitment:       j.Commitment,
		PrevHash:         j.PrevHash,
		Ntime:            j.Ntime,
		Nbits:            j.Nbits,
		Target:           difficultyToTarget(diff),
		Clean:            j.Clean,
		Ready:            true,
	}, true
}

// canonJobIDLocked maps a gateway SV1 job string to a stable uint32 an SV2
// channel can carry, assigning a new id (and evicting the oldest) on first sight,
// so a share names the exact job it was mined on. Caller holds u.mu.
func (u *upstream) canonJobIDLocked(sv1Job string) uint32 {
	if id, ok := u.canonJobFwd[sv1Job]; ok {
		return id
	}
	u.canonNextJob++
	id := u.canonNextJob
	u.canonJobFwd[sv1Job] = id
	u.canonJobRev[id] = sv1Job
	u.canonJobOrder = append(u.canonJobOrder, id)
	if len(u.canonJobOrder) > jobDiffMemory {
		old := u.canonJobOrder[0]
		u.canonJobOrder = u.canonJobOrder[1:]
		delete(u.canonJobFwd, u.canonJobRev[old])
		delete(u.canonJobRev, old)
	}
	return id
}

// attachCanon binds an SV2 rig session to this SV1 pool and returns the current
// work for its channel-open, carrying the miner's own extranonce slice. need is
// the device's min_extranonce_size. Mirror of sv2Link.attachCanon so the
// coordinator cannot tell them apart.
func (u *upstream) attachCanon(d canonDownstream, need int) (canonBind, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if !u.ready {
		return canonBind{}, errLinkNotReady
	}
	w, ok := u.synthCanonWorkLocked()
	if !ok {
		return canonBind{}, errLinkNotReady
	}
	slot, err := slotFor(u.extranonce2Size, need, u.heldLocked())
	if err != nil {
		u.logf("refusing an SV2 miner: %v", err)
		return canonBind{}, err
	}
	if len(u.sessions)+len(u.canons) == 0 {
		u.startVisitLocked(time.Now())
	}
	u.canons[d] = slot
	b := canonBind{work: w, whole: slot == noPrefix}
	b.work.ExtranoncePrefix, b.size = slotPrefix(w.ExtranoncePrefix, u.extranonce2Size, slot)
	return b, nil
}

func (u *upstream) detachCanon(d canonDownstream) {
	u.mu.Lock()
	delete(u.canons, d)
	if len(u.sessions)+len(u.canons) == 0 {
		u.boundAt = time.Time{}
	}
	u.mu.Unlock()
}

// submitCanon translates an SV2 rig's share into an SV1 mining.submit under this
// session's own authorised identity and returns a channel for the gateway's
// verdict. The reply is routed back through routeResponse like any other submit.
func (u *upstream) submitCanon(d canonDownstream, jobID uint32, nonce, ntime uint64, extranonce []byte) (<-chan sv2SubmitResult, error) {
	u.mu.Lock()
	slot, bound := u.canons[d]
	if !bound {
		u.mu.Unlock()
		return nil, fmt.Errorf("miner is not bound to %s", u.pool.displayName())
	}
	en2, err := slotExtranonce(extranonce, u.extranonce2Size, slot)
	if err != nil {
		u.mu.Unlock()
		return nil, err
	}
	sv1Job, ok := u.canonJobRev[jobID]
	if !ok {
		u.mu.Unlock()
		return nil, fmt.Errorf("sv2 submit names unknown job id %d", jobID)
	}
	if !u.ready || u.w == nil {
		u.mu.Unlock()
		return nil, fmt.Errorf("gateway %s not ready", u.pool.displayName())
	}
	worth, known := u.jobDiff[sv1Job]
	if !known {
		worth = u.diff
	}
	u.nextID++
	u.submitted++
	id := u.nextID + 100
	resCh := make(chan sv2SubmitResult, 1)
	u.pending[id] = pendingSubmit{resCh: resCh, diff: worth}
	w := u.w
	user := u.user
	u.mu.Unlock()

	params, err := shareToSV1SubmitParams(user, sv1Job, canonShare{Nonce: nonce, Ntime: ntime, Extranonce: en2})
	if err != nil {
		u.failPending(id, err.Error())
		return resCh, nil
	}
	if err := w.writeLine([]byte(fmt.Sprintf(`{"id":%d,"method":"mining.submit","params":%s}`, id, params))); err != nil {
		u.failPending(id, err.Error())
	}
	return resCh, nil
}

// failPending resolves and removes one pending submit with a failure, for a
// canonical submit's local errors (the gateway never saw an id we never sent).
func (u *upstream) failPending(id uint64, code string) {
	u.mu.Lock()
	p, ok := u.pending[id]
	delete(u.pending, id)
	u.mu.Unlock()
	if ok && p.resCh != nil {
		p.resCh <- sv2SubmitResult{OK: false, Code: code}
	}
}

// displayName is this link's pool label. It exists so callers reach the name
// through the poolLink surface rather than through u.pool, which the interface
// does not expose.
func (u *upstream) displayName() string {
	return u.pool.displayName()
}

// connInfo snapshots this link's outbound socket under u.mu, for outbound().
// Taking the lock here, inside the type that owns the socket, is what lets the
// interface hide the mutex and the net.Conn that outbound() used to read
// directly.
func (u *upstream) connInfo() linkConn {
	u.mu.Lock()
	defer u.mu.Unlock()
	c := linkConn{since: u.connectedAt}
	if u.conn != nil {
		c.connected = true
		if ra := u.conn.RemoteAddr(); ra != nil {
			c.resolved = ra.String()
		}
		if la := u.conn.LocalAddr(); la != nil {
			c.local = la.String()
		}
	}
	return c
}

// *upstream is the SV1 poolLink. The assertion keeps the two in step: a method
// that drifts from the interface fails to build here rather than at a call site.
var _ poolLink = (*upstream)(nil)

// statsAt snapshots everything the dashboard needs from one upstream under a
// single lock, so the numbers it renders are mutually consistent. The windowed
// rate needs a clock, which is why this takes one rather than being a field.
func (u *upstream) statsAt(now time.Time) upstreamStats {
	u.mu.Lock()
	defer u.mu.Unlock()
	st := upstreamStats{ready: u.ready, diff: u.diff}
	// Bound: an SV1 miner on this link, or an SV2 rig through the canonical sink.
	u.fillLocked(&st, now, len(u.sessions)+len(u.canons) > 0)
	return st
}

// sealDwell closes the current dwell chunk and starts a new one; see
// linkStats.sealLocked.
func (u *upstream) sealDwell() {
	u.mu.Lock()
	u.sealLocked()
	u.mu.Unlock()
}

// resetStats zeroes everything the dashboard measures, leaving the live
// session -- extranonce, difficulty, the socket itself -- untouched.
// Rebalancing hardware should not cost a reconnect.
func (u *upstream) resetStats() {
	u.mu.Lock()
	u.resetLocked()
	u.mu.Unlock()
}

type upstreamStats struct {
	ready     bool
	diff      uint64
	submitted uint64
	accepted  uint64
	rejected  uint64
	work      uint64
	chunkSq   float64
	nowThs    float64
	lastShare time.Time
}

// thsFromWork converts summed share difficulty into terahashes per second.
//
// One difficulty-1 share is 2^32 expected hashes, so total hashes is
// work * 2^32 and the rate is that over the elapsed wall time. Note the
// denominator is the WHOLE elapsed time, not the time this rig spent on this
// pool -- a pool carrying a 0.5 TH/s rig for a third of the time really did
// receive 0.17 TH/s on average, and that average is the thing being compared
// against the pool's target.
func thsFromWork(work uint64, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	return float64(work) * 4294967296.0 / elapsed.Seconds() / 1e12
}

func truncate(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "..."
}
