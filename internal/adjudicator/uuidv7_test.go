package adjudicator_test

import (
	"bytes"
	"encoding/binary"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// millisOf returns the milliseconds since 1970 that the UUID u of version 7
// holds.
func millisOf(u uuid.UUID) int64 {
	return int64(binary.BigEndian.Uint64(u[:8]) >> 16)
}

// checkV7 fails the test when u is not a UUID of version 7 with the variant
// of RFC 9562.
func checkV7(t *testing.T, u uuid.UUID) {
	t.Helper()
	if u[6]>>4 != 7 || u[8]>>6 != 0b10 {
		t.Fatalf("NewV7 returned %s, which has the version %d and the variant %b, want 7 and 10", u, u[6]>>4, u[8]>>6)
	}
}

// The UUIDs of version 7 that many callers take at once grow in the order
// of the calls, while the clock under the LeaderClock moves back and forth.
func TestUUIDv7GrowsInTheOrderOfTheCallsWhileTheClockGoesBack(t *testing.T) {
	const callers, each = 8, 200
	base := &jumpClock{}
	l := adjudicator.NewLeaderClock(base, opt.None[ids.Stamp]())
	var (
		mu    sync.Mutex
		uuids []uuid.UUID
	)
	calls := testworkers.Start(callers, func(int) error {
		for range each {
			// The lock makes the order of the slice the order of the
			// calls.
			mu.Lock()
			uuids = append(uuids, l.NewV7())
			mu.Unlock()
		}
		return nil
	})
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	for i, u := range uuids {
		checkV7(t, u)
		if i > 0 && bytes.Compare(u[:], uuids[i-1][:]) <= 0 {
			t.Fatalf("call %d of NewV7 returned %s, which is not greater than %s of call %d", i, u, uuids[i-1], i-1)
		}
	}
	if !base.wentBack() {
		t.Fatalf("the clock under the LeaderClock never went back, so the test checked nothing")
	}
}

// A UUID holds the millisecond of the leader time. While the clock stays
// behind the leader time, the UUIDs keep its millisecond, and still grow.
func TestUUIDv7HoldsTheMillisecondOfTheLeaderTime(t *testing.T) {
	base := &setClock{now: t0.Add(1500 * time.Microsecond)}
	l := adjudicator.NewLeaderClock(base, opt.None[ids.Stamp]())
	first := l.NewV7()
	if got, want := millisOf(first), t0.Add(time.Millisecond).UnixMilli(); got != want {
		t.Fatalf("the leader time is %v, and the UUID holds the millisecond %d, want %d", l.StampNow(), got, want)
	}
	base.set(t0.Add(-time.Hour))
	second := l.NewV7()
	if millisOf(second) != millisOf(first) || bytes.Compare(second[:], first[:]) <= 0 {
		t.Fatalf("with the clock an hour back, NewV7 returned %s after %s, want the same millisecond and a greater UUID", second, first)
	}
	if got := l.StampNow(); got != ids.StampOf(t0.Add(1500*time.Microsecond)) {
		t.Fatalf("the UUIDs moved the stamp to %v, want it to stay at %v", got, ids.StampOf(t0.Add(1500*time.Microsecond)))
	}
}

// A LeaderClock of a new term starts at the floor, the leader time of the
// last entry. Its first UUID takes the millisecond after the floor, also
// when the clock under it went back, so it is greater than each UUID that
// the term before took up to the floor. The leader time then moves to the
// start of that millisecond, so a later floor is not before it.
func TestUUIDv7OfANewTermIsGreaterThanTheUUIDsBeforeItsFloor(t *testing.T) {
	base := &setClock{now: t0.Add(1500 * time.Microsecond)}
	old := adjudicator.NewLeaderClock(base, opt.None[ids.Stamp]())
	var last uuid.UUID
	for range 100 {
		last = old.NewV7()
	}
	floor := old.StampNow()

	base.set(t0.Add(-24 * time.Hour))
	next := adjudicator.NewLeaderClock(base, opt.Some(floor))
	first := next.NewV7()
	if bytes.Compare(first[:], last[:]) <= 0 {
		t.Fatalf("the first UUID %s of the new term is not greater than the last UUID %s before its floor %v", first, last, floor)
	}
	start := t0.Add(2 * time.Millisecond)
	if got := millisOf(first); got != start.UnixMilli() {
		t.Fatalf("the first UUID of the new term holds the millisecond %d, want %d, the one after the floor %v", got, start.UnixMilli(), floor)
	}
	if got := next.StampNow(); got != ids.StampOf(start) {
		t.Fatalf("after the first UUID of the new term, the stamp is %v, want %v, the start of its millisecond", got, ids.StampOf(start))
	}

	// A third term, whose floor is the leader time of an entry after the
	// first UUID, starts after that UUID too.
	third := adjudicator.NewLeaderClock(base, opt.Some(next.StampNow()))
	if u := third.NewV7(); bytes.Compare(u[:], first[:]) <= 0 {
		t.Fatalf("the first UUID %s of the third term is not greater than %s of the second term", u, first)
	}
}

// A LeaderClock that a node keeps across its terms, and that Advance raises
// to the floor of a new term, gives UUIDs greater than each UUID that
// another leader gave up to the floor, also when the floor is in the
// millisecond of the last UUID of the clock: the other leader can have
// taken a greater counter in that millisecond. Advance also raises the
// leader time to the floor.
func TestAdvanceRaisesTheUUIDsAndTheTimeOfAClockToTheFloorOfATerm(t *testing.T) {
	base := &setClock{now: t0.Add(1500 * time.Microsecond)}
	mine := adjudicator.NewLeaderClock(base, opt.None[ids.Stamp]())
	mine.NewV7()
	other := adjudicator.NewLeaderClock(base, opt.None[ids.Stamp]())
	var last uuid.UUID
	for range 100 {
		last = other.NewV7()
	}
	floor := other.StampNow()
	if millisOf(last) != t0.Add(1500*time.Microsecond).UnixMilli() {
		t.Fatalf("the other leader took the millisecond %d, want the one of the clock", millisOf(last))
	}

	mine.Advance(floor)
	for range 100 {
		u := mine.NewV7()
		if millisOf(u) <= millisOf(last) {
			t.Fatalf("a UUID after Advance to the floor %v holds the millisecond %d, want one after the millisecond %d of the floor", floor, millisOf(u), millisOf(last))
		}
		if bytes.Compare(u[:], last[:]) <= 0 {
			t.Fatalf("a UUID %s after Advance to the floor %v is not greater than the UUID %s of the other leader", u, floor, last)
		}
	}
	later := ids.StampOf(t0.Add(time.Hour))
	mine.Advance(later)
	if got := mine.StampNow(); got < later {
		t.Errorf("after Advance to %v, the stamp is %v", later, got)
	}
}
