package fsm

import (
	"crypto/rand"
	"fmt"
	"sync"

	"github.com/oklog/ulid/v2"
)

// orderedIDs mints IDs that sort in the order they were minted, across
// goroutines: signal IDs, and on BoltDB event versions. ulid.Make reads the clock before it takes the monotonic reader's
// lock, and the reader hands out fresh random entropy whenever the millisecond
// it is given differs from the one it last saw — so a mint that observed its
// millisecond, lost the lock to a mint on the next millisecond, and then took
// it, resets the reader and gets random entropy under the earlier millisecond,
// which sorts before the earlier ID about half the time. Everything that orders
// signals by ID (one name's outlet; a consumer draining several names) would
// then apply the later one first, and BoltDB, which reads a run's events in key
// order, would fold or archive them out of order.
//
// Here the clock is read under the same lock as the entropy, and a millisecond
// behind the last one minted is clamped to it, so the reader only ever sees a
// non-decreasing sequence and increments within it. The clamp is also what
// makes a wall-clock step backwards harmless: without it the step would reset
// the reader the same way a stale caller does, and IDs minted during the step
// would sort before the ones minted just before it.
type orderedIDs struct {
	mu   sync.Mutex
	now  func() uint64
	last uint64
	mono *ulid.MonotonicEntropy
}

func newOrderedIDs(now func() uint64) *orderedIDs {
	return &orderedIDs{now: now, mono: ulid.Monotonic(rand.Reader, 0)}
}

func (s *orderedIDs) mint() ulid.ULID {
	s.mu.Lock()
	defer s.mu.Unlock()
	ms := s.now()
	if ms < s.last {
		ms = s.last
	}
	s.last = ms
	return ulid.MustNew(ms, s.mono)
}

// mintAfter mints an ID that sorts after floor too, which another process may have minted by a clock ahead of this
// one. The millisecond after floor's is then the least this one goes on from, so the entropy begins afresh under it
// as at any new millisecond, and is not asked to follow floor's.
func (s *orderedIDs) mintAfter(floor ulid.ULID) (ulid.ULID, error) {
	if floor.Time() >= ulid.MaxTime() {
		return ulid.ULID{}, fmt.Errorf("no id sorts after %s", floor)
	}
	id := s.mint()
	if id.Compare(floor) > 0 {
		return id, nil
	}
	s.mu.Lock()
	s.last = max(s.last, floor.Time()+1)
	s.mu.Unlock()
	return s.mint(), nil
}

// setClock replaces the clock mint reads. The seam a consumer's test uses to
// put several mints inside one millisecond, where only the entropy orders them.
func (s *orderedIDs) setClock(now func() uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = now
}
