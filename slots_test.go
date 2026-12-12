package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"

	"github.com/Insulince/switchyard/sv2/mining"
	"github.com/Insulince/switchyard/sv2/noise"
)

// The slot rule, case by case. need is what an SV2 device asks to roll; an SV1
// miner asks for nothing (0).
func TestSlotFor(t *testing.T) {
	cases := []struct {
		name    string
		size    int
		need    int
		held    []int
		want    int
		refused string // substring of the refusal, "" for a grant
	}{
		{"first SV1 miner gets byte 0", 8, 0, nil, 0, ""},
		{"next miner gets the lowest free byte", 8, 0, []int{0, 2}, 1, ""},
		{"a device content with 7 shares", 8, 7, []int{0}, 1, ""},
		{"a device asking for 8 takes the whole space when alone", 8, 8, nil, noPrefix, ""},
		{"a device asking for 8 cannot join anyone", 8, 8, []int{0}, 0, "asked to roll at least 8"},
		{"nobody joins a miner holding the whole space", 8, 0, []int{noPrefix}, 0, "holds the whole 8-byte"},
		{"a one-byte gateway gives its lone miner everything", 1, 0, nil, noPrefix, ""},
		{"a one-byte gateway has nothing to split", 1, 0, []int{noPrefix}, 0, "holds the whole"},
		{"256 miners fill the port", 8, 0, seq(256), 0, "all 256"},
	}
	for _, c := range cases {
		got, err := slotFor(c.size, c.need, c.held)
		switch {
		case c.refused == "" && err != nil:
			t.Errorf("%s: refused: %v", c.name, err)
		case c.refused == "" && got != c.want:
			t.Errorf("%s: slot %d, want %d", c.name, got, c.want)
		case c.refused != "" && (err == nil || !strings.Contains(err.Error(), c.refused)):
			t.Errorf("%s: got slot %d / err %v, want a refusal mentioning %q", c.name, got, err, c.refused)
		}
	}
}

func seq(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

// The whole reason slicing is safe: what the miner hashes (its prefix, then its
// roll) and what the gateway rebuilds (its prefix, then the extranonce
// switchyard forwards) are the same bytes. Moving the slot byte from one side of
// the split to the other changes nothing that reaches the coinbase.
func TestSlotBytesReachTheCoinbaseUnchanged(t *testing.T) {
	gwPrefix := []byte{0xb1, 0x0c, 0xf0, 0x0d}
	roll := []byte{1, 2, 3, 4, 5, 6, 7}
	for _, slot := range []int{0, 1, 0x7f, 0xff} {
		minerPrefix, size := slotPrefix(gwPrefix, 8, slot)
		if size != 7 {
			t.Fatalf("slot %d: miner rolls %d bytes, want 7", slot, size)
		}
		forwarded, err := slotExtranonce(roll, 8, slot)
		if err != nil {
			t.Fatal(err)
		}
		minerSees := append(append([]byte(nil), minerPrefix...), roll...)
		gatewaySees := append(append([]byte(nil), gwPrefix...), forwarded...)
		if !bytes.Equal(minerSees, gatewaySees) || len(forwarded) != 8 {
			t.Errorf("slot %d: miner hashed %x, gateway rebuilds %x", slot, minerSees, gatewaySees)
		}
	}
	if _, err := slotExtranonce(make([]byte, 8), 8, 3); err == nil {
		t.Error("a sliced miner's 8-byte roll was forwarded; it was granted 7")
	}
	if got, err := slotExtranonce(roll[:7], 7, noPrefix); err != nil || !bytes.Equal(got, roll[:7]) {
		t.Errorf("a whole-space roll was altered: %x, %v", got, err)
	}
}

// pipeGateway gives an sv2Link a live sv2Upstream over an in-memory pipe, after
// a real Noise handshake, and returns the gateway's end so a test reads exactly
// the frames switchyard sends upstream.
func pipeGateway(t *testing.T, l *sv2Link) func() mining.SubmitSharesExtended {
	t.Helper()
	gwConn, ourConn := net.Pipe()
	t.Cleanup(func() { _ = gwConn.Close(); _ = ourConn.Close() })
	auth, _ := btcec.NewPrivateKey()
	static, _ := btcec.NewPrivateKey()

	type result struct {
		tr  *noise.Transport
		err error
	}
	resp := make(chan result, 1)
	go func() {
		tr, err := sv2AcceptResponder(gwConn, auth, static, time.Hour, 5*time.Second)
		resp <- result{tr, err}
	}()
	ini, act1, err := noise.NewInitiator(auth.PubKey())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ourConn.Write(act1[:]); err != nil {
		t.Fatal(err)
	}
	act2 := make([]byte, sv2Act2Size)
	if _, err := io.ReadFull(ourConn, act2); err != nil {
		t.Fatal(err)
	}
	ours, err := ini.ProcessAct2(act2, uint32(time.Now().Unix()))
	if err != nil {
		t.Fatal(err)
	}
	r := <-resp
	if r.err != nil {
		t.Fatal(r.err)
	}

	u := newSv2Upstream("pipe", auth.PubKey(), "worker", 1)
	u.conn, u.tr, u.open = ourConn, ours, true
	u.work.ChannelID = 1
	l.mu.Lock()
	l.up = u
	l.mu.Unlock()

	// net.Pipe is unbuffered, so the read has to be waiting before the write;
	// each call arms one read and returns a func that collects it.
	return func() mining.SubmitSharesExtended {
		t.Helper()
		f, err := r.tr.ReadFrame(gwConn)
		if err != nil {
			t.Fatalf("gateway read: %v", err)
		}
		s, err := mining.ParseSubmitSharesExtended(f)
		if err != nil {
			t.Fatalf("gateway parse: %v", err)
		}
		return s
	}
}

// expectSubmit runs submit while the gateway end reads, and returns what the
// gateway received.
func expectSubmit(t *testing.T, read func() mining.SubmitSharesExtended, submit func() error) mining.SubmitSharesExtended {
	t.Helper()
	got := make(chan mining.SubmitSharesExtended, 1)
	go func() { got <- read() }()
	if err := submit(); err != nil {
		t.Fatalf("submit: %v", err)
	}
	select {
	case s := <-got:
		return s
	case <-time.After(2 * time.Second):
		t.Fatal("the gateway never received the share")
		return mining.SubmitSharesExtended{}
	}
}

// Several SV2 miners on one port, on an SV2 gateway: each gets the channel
// prefix plus its own byte and rolls 7, and every share reaches the gateway
// as the 8 bytes it checks, led by the byte that says whose it was. This is a
// port being a virtual rig, on SV2 end to end.
func TestSv2MinersShareAnSv2Port(t *testing.T) {
	co := newCoordinator(mixedProtoConfig(t))
	l := co.ups[0][1].(*sv2Link)
	l.ingest(readyWork())
	read := pipeGateway(t, l)

	a, b := &fakeCanonSink{}, &fakeCanonSink{}
	ba, err := l.attachCanon(a, 7)
	if err != nil {
		t.Fatalf("first miner refused: %v", err)
	}
	bb, err := l.attachCanon(b, 0)
	if err != nil {
		t.Fatalf("second miner refused: %v", err)
	}
	if hexString(ba.work.ExtranoncePrefix) != "b10cf00d00" || hexString(bb.work.ExtranoncePrefix) != "b10cf00d01" {
		t.Errorf("prefixes %x / %x, want b10cf00d00 / b10cf00d01", ba.work.ExtranoncePrefix, bb.work.ExtranoncePrefix)
	}
	if ba.size != 7 || bb.size != 7 || ba.whole || bb.whole {
		t.Errorf("sizes %d/%d whole %v/%v, want 7/7 sliced", ba.size, bb.size, ba.whole, bb.whole)
	}
	// A device that needs all 8 bytes cannot be given a slice of a shared port.
	if _, err := l.attachCanon(&fakeCanonSink{}, 8); err == nil {
		t.Error("a device asking for 8 bytes joined a shared port")
	}

	roll := []byte{0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7}
	s := expectSubmit(t, read, func() error {
		_, err := l.submitCanon(b, 0x2a, 0x0102, 0, roll)
		return err
	})
	if want := append([]byte{0x01}, roll...); !bytes.Equal(s.Extranonce, want) {
		t.Errorf("gateway received extranonce %x, want %x", s.Extranonce, want)
	}
	if _, err := l.submitCanon(b, 0x2a, 0x0102, 0, append(roll, 0)); err == nil {
		t.Error("an 8-byte roll from a miner granted 7 was forwarded")
	}

	// Both miners hear every job.
	w := readyWork()
	w.JobID = 0x77
	l.ingest(w)
	for i, sink := range []*fakeCanonSink{a, b} {
		if j := sink.jobs(); len(j) == 0 || j[len(j)-1] != 0x77 {
			t.Errorf("miner %d did not receive the new job: %x", i, j)
		}
	}
}

// An SV1 miner on an SV2 gateway port is sliced the same way, and its share is
// rebuilt to the gateway's 8 bytes.
func TestSv1MinerOnSv2PortSubmitsTheFullExtranonce(t *testing.T) {
	co := newCoordinator(mixedProtoConfig(t))
	l := co.ups[0][1].(*sv2Link)
	l.ingest(readyWork())
	read := pipeGateway(t, l)

	_, _, _, _ = l.attach(&rigSession{co: co, rigIdx: 0})
	sess := &rigSession{co: co, rigIdx: 0, done: make(chan struct{})}
	defer close(sess.done)
	en1, en2, _, ok := l.attach(sess)
	if !ok || en1 != "b10cf00d01" || en2 != 7 {
		t.Fatalf("attach: ok=%v en1=%s en2=%d", ok, en1, en2)
	}
	params := json.RawMessage(`["w","0000002a","b1b2b3b4b5b6b7","0000000000000000","0000000000000001"]`)
	s := expectSubmit(t, read, func() error { return l.submit(sess, json.RawMessage(`7`), params) })
	if got := hexString(s.Extranonce); got != "01b1b2b3b4b5b6b7" {
		t.Errorf("gateway received extranonce %s, want 01b1b2b3b4b5b6b7", got)
	}
}

// Several SV2 miners on one port, on an SV1 gateway: the same slicing, carried
// out on the SV1 session's extranonce2, so the gateway sees an ordinary
// mining.submit whose extranonce2 starts with the miner's byte.
func TestSv2MinersShareAnSv1Port(t *testing.T) {
	u := primeSV1Upstream(t, 1024)
	a, b := &fakeCanonSink{}, &fakeCanonSink{}
	if _, err := u.attachCanon(a, 7); err != nil {
		t.Fatal(err)
	}
	bb, err := u.attachCanon(b, 7)
	if err != nil {
		t.Fatalf("second SV2 miner refused: %v", err)
	}
	if hexString(bb.work.ExtranoncePrefix) != "b10cf00d01" || bb.size != 7 {
		t.Errorf("second miner got %x / %d, want b10cf00d01 / 7", bb.work.ExtranoncePrefix, bb.size)
	}
	if u.minerCount() != 2 {
		t.Errorf("minerCount = %d, want 2", u.minerCount())
	}

	gw, ours := net.Pipe()
	defer gw.Close()
	defer ours.Close()
	u.w = newConnWriter(ours)
	lines := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(gw)
		if sc.Scan() {
			lines <- sc.Text()
		}
	}()
	roll := []byte{0xc1, 0xc2, 0xc3, 0xc4, 0xc5, 0xc6, 0xc7}
	if _, err := u.submitCanon(b, bb.work.JobID, 5, 0, roll); err != nil {
		t.Fatalf("submitCanon: %v", err)
	}
	select {
	case line := <-lines:
		var m struct {
			Params json.RawMessage `json:"params"`
		}
		_ = json.Unmarshal([]byte(line), &m)
		_, share, err := sv1SubmitToShare(m.Params)
		if err != nil {
			t.Fatal(err)
		}
		if got := hexString(share.Extranonce); got != "01c1c2c3c4c5c6c7" {
			t.Errorf("extranonce2 = %s, want 01c1c2c3c4c5c6c7", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no submit reached the gateway")
	}
}

// A miner holding the whole extranonce has the port to itself until it leaves;
// then the port is shareable again.
func TestWholeExtranonceHolderFreesThePortOnLeaving(t *testing.T) {
	co := newCoordinator(mixedProtoConfig(t))
	l := co.ups[0][1].(*sv2Link)
	l.ingest(readyWork())

	solo := &fakeCanonSink{}
	b, err := l.attachCanon(solo, 8)
	if err != nil || !b.whole || hexString(b.work.ExtranoncePrefix) != "b10cf00d" || b.size != 8 {
		t.Fatalf("lone 8-byte device: %+v, %v; want the whole channel", b, err)
	}
	if _, err := l.attachCanon(&fakeCanonSink{}, 0); err == nil {
		t.Error("a second SV2 miner joined a port held whole")
	}
	l.detachCanon(solo)
	if _, err := l.attachCanon(&fakeCanonSink{}, 7); err != nil {
		t.Errorf("port still refused after the whole-space holder left: %v", err)
	}
}
