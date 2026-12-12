package main

import "time"

// linkStats is the share accounting every poolLink keeps, whatever protocol it
// speaks: the counters the status view reads, the fairness band's variance
// term and the "right now" rate ring. *upstream (SV1) and *sv2Link (SV2) both
// embed it, so an SV2 pool row is measured exactly as an SV1 one is -- the two
// used to carry a line-for-line copy each, kept in step by hand.
//
// It has no lock of its own. Every method ending in Locked, and every field,
// belongs to the embedding link's mutex: the counters move in the same
// critical section as the link's session state, so a status snapshot never
// sees a share counted against a session it does not yet show.
//
// The counters are per (rig, pool) because that is the pairing an operator
// reasons about: "how is this rig doing on this pool". They are cumulative
// since process start and deliberately not persisted -- a restart reshuffles
// the placement anyway, so carrying old totals across one would describe an
// arrangement that no longer exists.
type linkStats struct {
	submitted uint64
	accepted  uint64
	rejected  uint64
	lastShare time.Time

	// acceptedWork is the summed difficulty of accepted shares, which is the
	// only honest basis for a hashrate here. Counting shares alone would not
	// do: difficulty differs per gateway (1024, 2048, 4096) and changes over
	// a session, so one share on lazarus is worth four on iohzrd. Difficulty
	// is what actually measures hashes done.
	acceptedWork uint64

	// dwellBase is acceptedWork as it stood when the current dwell began, and
	// chunkSq accumulates the squared size of every dwell that has since
	// closed. Together they are the variance term for the fairness band.
	//
	// The unit here is the whole point, and getting it wrong is what made the
	// band absurdly tight. A SHARE is not the thing that gets assigned to a
	// pool: every share a rig produces during one dwell goes to the SAME
	// pool, by construction. The independently assigned unit is the dwell
	// chunk -- one rig's output over one dwell -- so the variance term is
	// sum over chunks of c^2, not sum over shares of d^2. With a few thousand
	// shares spread across a couple of hundred chunks that is a band several
	// times wider, and the narrow one was reporting ordinary scheduling as a
	// three-sigma scandal.
	//
	// Squared work rather than a chunk count, for the same reason difficulty
	// rather than share count is used above: chunks are not equal in size. A
	// dwell that ran nine minutes carries far more work than one cut short by
	// a fast block, and it moves the total correspondingly further.
	dwellBase uint64
	chunkSq   float64

	// buckets is a ring of fixed-width time slices holding recently accepted
	// work, used for the "right now" rate. A cumulative average cannot answer
	// "what is this link carrying at this moment", and that is the number a
	// flow diagram is claiming to show.
	buckets     [rateBuckets]uint64
	bucketAt    int
	bucketStart time.Time

	// boundAt is when the current rig session attached, and it is what makes
	// the "right now" rate honest across a rotation. Without it the window
	// keeps reporting work from a previous visit, so a pool that has just gone
	// dark reads as still receiving hashrate for several more minutes -- the
	// exact claim a flow diagram must not make.
	boundAt time.Time
}

// noteAcceptedLocked credits one accepted share worth d.
func (s *linkStats) noteAcceptedLocked(now time.Time, d uint64) {
	s.accepted++
	s.acceptedWork += d
	s.addRecentLocked(now, d)
}

// startVisitLocked begins measuring a new visit: a miner has just bound to a
// link that had none. Work from the last time a rig sat here is not evidence
// about what is flowing now, so the rate ring starts from empty.
func (s *linkStats) startVisitLocked(now time.Time) {
	s.boundAt = now
	s.buckets = [rateBuckets]uint64{}
	s.bucketAt, s.bucketStart = 0, time.Time{}
}

// fillLocked copies the accounting into a status snapshot. bound says whether
// a miner is attached right now: a link with nobody on it is carrying exactly
// nothing, which is reported as zero rather than estimated.
func (s *linkStats) fillLocked(st *upstreamStats, now time.Time, bound bool) {
	st.submitted, st.accepted, st.rejected = s.submitted, s.accepted, s.rejected
	st.work = s.acceptedWork
	// The dwell in progress counts too, at whatever size it has reached.
	// Adding it here rather than mutating state keeps a read a read: the band
	// grows smoothly through a dwell instead of stepping at each rotation.
	st.chunkSq = s.chunkSq + sq(s.acceptedWork-s.dwellBase)
	st.lastShare = s.lastShare
	if bound {
		st.nowThs = s.recentThsLocked(now)
	}
}

// sealLocked closes the current dwell chunk and starts a new one. It runs on
// every rotation, for every link -- including the ones that were idle, whose
// chunk is zero and contributes nothing.
func (s *linkStats) sealLocked() {
	s.chunkSq += sq(s.acceptedWork - s.dwellBase)
	s.dwellBase = s.acceptedWork
}

// resetLocked zeroes everything the dashboard measures. The link's live
// session -- extranonce, difficulty, the socket itself -- is the caller's and
// is untouched: rebalancing hardware should not cost a reconnect.
func (s *linkStats) resetLocked() {
	s.submitted, s.accepted, s.rejected = 0, 0, 0
	s.acceptedWork, s.chunkSq, s.dwellBase = 0, 0, 0
	s.lastShare = time.Time{}
	s.buckets = [rateBuckets]uint64{}
	s.bucketAt, s.bucketStart = 0, time.Time{}
}

func sq(n uint64) float64 { return float64(n) * float64(n) }

// rateWindow is how far back the "right now" rate looks.
//
// It is a genuine tension, not an arbitrary constant. At difficulty 4096 a
// 0.5 TH/s rig lands an accepted share about every 35 seconds, so a short
// window reports mostly Poisson noise -- a 60-second window would routinely
// read 0.00 or double the true rate on a perfectly healthy link. Five minutes
// buys roughly 8 shares, which is still noisy (about +/-35%) but no longer
// meaningless, while staying short enough to fall to zero within one rotation
// of a link going idle.
const (
	rateBuckets    = 30
	rateBucketSecs = 10
	rateWindow     = rateBuckets * rateBucketSecs * time.Second
)

// addRecentLocked advances the ring to now and credits work to the current
// slice. Advancing on write AND on read is what makes an idle link decay to
// zero on its own instead of freezing at its last value.
func (s *linkStats) addRecentLocked(now time.Time, d uint64) {
	s.advanceLocked(now)
	s.buckets[s.bucketAt] += d
}

func (s *linkStats) advanceLocked(now time.Time) {
	if s.bucketStart.IsZero() {
		s.bucketStart = now
		return
	}
	steps := int(now.Sub(s.bucketStart) / (rateBucketSecs * time.Second))
	if steps <= 0 {
		return
	}
	if steps >= rateBuckets {
		s.buckets = [rateBuckets]uint64{}
		s.bucketAt = 0
	} else {
		for i := 0; i < steps; i++ {
			s.bucketAt = (s.bucketAt + 1) % rateBuckets
			s.buckets[s.bucketAt] = 0
		}
	}
	s.bucketStart = s.bucketStart.Add(time.Duration(steps) * rateBucketSecs * time.Second)
}

// recentThsLocked is what this link is carrying at this moment, for a link
// with a miner bound (see fillLocked for the unbound case).
//
// The denominator is the time since binding, clamped. The upper clamp is the
// window itself; the lower clamp matters more, because for the first
// half-minute of a visit almost no shares have landed and dividing by a few
// seconds would turn one early share into an absurd number. Erring low on a
// fresh binding is the safe direction -- it converges upward within a minute,
// whereas erring high looks like a fault that is not there.
const minRateSpan = 60 * time.Second

func (s *linkStats) recentThsLocked(now time.Time) float64 {
	if s.boundAt.IsZero() {
		return 0
	}
	s.advanceLocked(now)
	var sum uint64
	for _, b := range s.buckets {
		sum += b
	}
	span := now.Sub(s.boundAt)
	if span > rateWindow {
		span = rateWindow
	}
	if span < minRateSpan {
		span = minRateSpan
	}
	return thsFromWork(sum, span)
}
