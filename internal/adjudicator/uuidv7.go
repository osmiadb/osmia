package adjudicator

import (
	"crypto/rand"
	"encoding/binary"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The UUIDs of version 7 come from the LeaderClock, which keeps them in the
// order of their generation (RFC 9562, section 6.2, method 1). From its
// first bit, a UUID holds:
//
//   - the milliseconds since 1970 of the leader time, 48 bits;
//   - the version 7, 4 bits;
//   - the first 12 bits of a counter of 42 bits;
//   - the variant, 2 bits;
//   - the last 30 bits of the counter;
//   - random bits, 32 bits.
//
// In each new millisecond, the counter starts at a random value whose first
// bit is 0, and each later UUID of that millisecond adds 1 to it. So a
// millisecond has 2^41 UUIDs or more. When the counter passes its largest
// value, the next UUID takes the next millisecond. The leader time does not
// go back, so the pair of the millisecond and the counter grows at each
// UUID, and the UUIDs, compared as bytes, grow in the order of the calls.
//
// The millisecond of a UUID is never after the leader time that the
// LeaderClock gives after it: when a UUID takes a millisecond after the
// leader time, the leader time moves to the start of that millisecond. So
// the leader time of each entry is at or after the millisecond of each UUID
// that its transaction took. A LeaderClock starts its UUIDs in the
// millisecond after its floor, the leader time of the last entry in the
// state. So the UUIDs of a term are greater than each UUID that a committed
// transaction of an earlier term wrote, across a restart and a change of
// the leader, also when the clock under the leader went back. A UUID that
// went only to a client, and is in no entry, has no such bound: after a
// restart with the clock moved back, a new UUID can be smaller than it.

const (
	// v7CounterBits is the number of the bits of the counter.
	v7CounterBits = 42
	// v7MaxCounter is the largest value of the counter.
	v7MaxCounter = 1<<v7CounterBits - 1
	// v7MaxMillis is the largest millisecond that a UUID holds, in the year
	// 10889. An entry holds a leader time up to the year 9999.
	v7MaxMillis = 1<<48 - 1
)

// defectUUIDv7GoesBack is the defect switch that makes NewV7 take the
// millisecond of the clock under the LeaderClock, with a random counter, at
// each call. The UUIDs then go back with that clock, and do not follow the
// order of the calls inside a millisecond.
const defectUUIDv7GoesBack = "uuidv7_goes_back"

// v7State is the millisecond and the counter of the last UUID of version 7.
type v7State struct {
	millis, counter uint64
}

// v7Start returns the state before the first UUID of a LeaderClock whose
// floor is floor: the millisecond of the floor with the largest counter, so
// that the first UUID takes a later millisecond.
func v7Start(floor time.Time) v7State {
	return v7State{millis: v7Millis(floor), counter: v7MaxCounter}
}

// v7Millis returns the milliseconds since 1970 of t, which a UUID holds. A
// time before 1970 counts as 1970, and a time after the last millisecond
// counts as that millisecond.
func v7Millis(t time.Time) uint64 {
	ms := t.UnixMilli()
	switch {
	case ms < 0:
		return 0
	case ms > v7MaxMillis:
		return v7MaxMillis
	}
	return uint64(ms)
}

// NewV7 returns a UUID of version 7. It is greater than every UUID that the
// LeaderClock returned before. Its millisecond is the one of the leader
// time, or a later one when the leader time has not passed the millisecond
// of the last UUID.
func (l *LeaderClock) NewV7() uuid.UUID {
	// rand.Read never fails: it stops the process when the operating
	// system gives no random bytes.
	var r [12]byte
	//detcheck:allow leader generates UUIDv7 random seed and tail bits
	_, _ = rand.Read(r[:])
	seed := binary.BigEndian.Uint64(r[:8]) >> (64 - (v7CounterBits - 1))
	l.mu.Lock()
	s := l.nextV7(seed)
	l.mu.Unlock()
	var u uuid.UUID
	binary.BigEndian.PutUint64(u[:8], s.millis<<16|0x7<<12|s.counter>>30)
	binary.BigEndian.PutUint32(u[8:12], 0b10<<30|uint32(s.counter&(1<<30-1)))
	copy(u[12:], r[8:])
	return u
}

// nextV7 moves the state of the UUIDs to the next UUID, and returns it. A
// counter that starts a millisecond is seed. The caller holds mu.
func (l *LeaderClock) nextV7(seed uint64) v7State {
	if testport.Enabled && testport.Defect(defectUUIDv7GoesBack) {
		return v7State{millis: v7Millis(l.base.Now()), counter: seed}
	}
	now := v7Millis(l.now())
	switch {
	case now > l.ids.millis:
		l.ids = v7State{millis: now, counter: seed}
	case l.ids.counter < v7MaxCounter:
		l.ids.counter++
	default:
		l.ids = v7State{millis: l.ids.millis + 1, counter: seed}
	}
	if start := time.UnixMilli(int64(l.ids.millis)).UTC(); l.last.Before(start) {
		l.last = start
	}
	return l.ids
}

// Advance raises the LeaderClock to floor, the leader time of the last
// entry in a state that a new term starts on: the leader time does not go
// back from floor, and the next UUID takes a millisecond after the one of
// floor, as for a LeaderClock that NewLeaderClock started at floor. Another
// leader can have given UUIDs in the millisecond of floor, so the next UUID
// takes a later millisecond also when the LeaderClock gave UUIDs in it.
func (l *LeaderClock) Advance(floor time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f := wall(floor); l.last.Before(f) {
		l.last = f
	}
	if start := v7Start(floor); start.millis >= l.ids.millis {
		l.ids = start
	}
}
