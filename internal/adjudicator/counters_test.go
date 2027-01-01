package adjudicator

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// state is the state of the counters that the tests read: the value of each
// counter, at an LSN. It records the LSN from which each read asked.
type state struct {
	values map[string]uint64
	lsn    logentry.LSN
	// from holds the LSN from which each read asked, in order.
	from []logentry.LSN
	// err is the error of each read, when it is not nil.
	err error
}

// read returns the read of the counter at key in s.
func (s *state) read(key string) commitrequest.ReadCounter {
	return func(from logentry.LSN) (uint64, logentry.LSN, error) {
		s.from = append(s.from, from)
		if s.err != nil {
			return 0, 0, s.err
		}
		return s.values[key], max(s.lsn, from), nil
	}
}

// fresh is the snapshot of a transaction that read the state after every
// entry of a test.
const fresh = logentry.LSN(math.MaxUint64)

// counterMark returns the mark of the counter at key.
func counterMark(key string) Mark {
	return Mark{Key: []byte(key), Prefix: []byte{8}, Value: commitrequest.Counter}
}

// take takes a number from the counter at key with the highest number
// limit, and fails the test on an error.
func take(t *testing.T, a *Adjudicator, s *state, key string, limit uint64) uint64 {
	t.Helper()
	n, err := a.TakeNumber(t.Context(), counterMark(key), limit, 0, fresh, s.read(key))
	if err != nil {
		t.Fatalf("TakeNumber of %s: %v", key, err)
	}
	return n
}

// written returns the value that the entry at lsn wrote at key, and false
// when it wrote none.
func written(t *testing.T, j *journal, lsn logentry.LSN, key string) (uint64, bool) {
	t.Helper()
	for _, m := range j.entry(t, lsn).Mutations {
		if put, ok := m.(logentry.TablePut); ok && string(put.Key) == key {
			if len(put.Value) == 0 || put.Value[0] != 8 {
				t.Fatalf("the entry at LSN %d wrote %x at %s, want the prefix of the mark", lsn, put.Value, key)
			}
			n, size := binary.Uvarint(put.Value[1:])
			if size <= 0 || 1+size != len(put.Value) {
				t.Fatalf("the entry at LSN %d wrote %x at %s, want the prefix and a varint", lsn, put.Value, key)
			}
			return n, true
		}
	}
	return 0, false
}

func TestTakeNumbersIfMatchWaitHookBeforeLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{
			Journal:         j,
			Clock:           fixedClock{},
			MaxHeldCounters: 1,
			FlushCounters:   1,
			ReadChunk:       as.readChunk(t),
			DeletableUpTo:   func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) },
		})
		s := &state{values: map[string]uint64{}}
		alone, err := a.Alone(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var hookCalls int
		ctx := commitrequest.WithWaitHook(t.Context(), func() { hookCalls++ })
		takes := []commitrequest.CounterTake{
			{Mark: counterMark("k1"), Limit: 100, Floor: 0, Want: 1},
			{Mark: counterMark("k2"), Limit: 100, Floor: 0, Want: 1},
		}
		done := make(chan error, 1)
		go func() {
			_, err := a.TakeNumbersIfMatch(ctx, takes, fresh, func(k []byte) commitrequest.ReadCounter { return s.read(string(k)) })
			done <- err
		}()
		synctest.Wait()
		if hookCalls != 1 {
			alone.End()
			if err := <-done; err != nil {
				t.Errorf("TakeNumbersIfMatch: %v", err)
			}
			t.Fatalf("hookCalls before lockedBatch = %d, want 1", hookCalls)
		}
		alone.End()
		if err := <-done; err != nil {
			t.Fatalf("TakeNumbersIfMatch: %v", err)
		}
	})
}

// A counter gives the numbers after the value that it read, each once, in
// increasing order, and reads the state once. A CounterRaise commit raises
// the counter when it is higher. After the highest number of the counter,
// TakeNumber gives 0.
func TestACounterGivesEachNumberOnceInIncreasingOrder(t *testing.T) {
	j := newJournal(0)
	as := &appliedState{j: j, kv: map[string][]byte{}}
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	key := autoIncrementKey(t, 1)
	mark := Mark{Key: key, Prefix: []byte{8}, Value: commitrequest.Counter}
	s := &state{values: map[string]uint64{string(key): 5}}
	takeKey := func() uint64 {
		n, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.read(string(key)))
		if err != nil {
			t.Fatalf("TakeNumber: %v", err)
		}
		return n
	}
	for want := uint64(6); want <= 8; want++ {
		if n := takeKey(); n != want {
			t.Fatalf("TakeNumber gave %d, want %d", n, want)
		}
	}
	commit(t, a, Request{Marks: []Mark{mark}, CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 20}}})
	commit(t, a, Request{Marks: []Mark{mark}, CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 10}}})
	if n := takeKey(); n != 21 {
		t.Fatalf("TakeNumber after the raises to 20 and 10 gave %d, want 21", n)
	}
	if len(s.from) != 1 {
		t.Fatalf("the counter read the state %d times, want once", len(s.from))
	}
	commit(t, a, Request{Marks: []Mark{mark}, CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 99}}})
	if n := takeKey(); n != 100 {
		t.Fatalf("TakeNumber gave %d, want the highest number 100", n)
	}
	if n := takeKey(); n != 0 {
		t.Fatalf("TakeNumber after the highest number gave %d, want 0", n)
	}
	s.err = errors.New("the state stopped")
	if _, err := a.TakeNumber(t.Context(), counterMark("d"), 100, 0, fresh, s.read("d")); !errors.Is(err, s.err) {
		t.Fatalf("TakeNumber of a counter whose read fails = %v, want the error of the read", err)
	}
}

// The mark of a counter writes the highest number that the counter gave
// when the Adjudicator appended the entry, also a number that another
// transaction took after the transaction of the mark. A mark of a counter
// whose key an entry deleted after the number writes nothing.
func TestTheMarkOfACounterHoldsItsHighestNumberAtTheAppend(t *testing.T) {
	j := newJournal(0)
	as := &appliedState{j: j, kv: map[string][]byte{}}
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	key := autoIncrementKey(t, 1)
	mark := Mark{Key: key, Prefix: []byte{8}, Value: commitrequest.Counter}
	s := &state{values: map[string]uint64{}}
	if _, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.read(string(key))); err != nil {
		t.Fatal(err)
	}
	if _, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.read(string(key))); err != nil {
		t.Fatal(err)
	}
	ans := commit(t, a, Request{Mutations: puts("row"), Marks: []Mark{mark}})
	if n, ok := written(t, j, ans.LSN, string(key)); !ok || n != 2 {
		t.Fatalf("the mark wrote %d (%v), want 2", n, ok)
	}
	commit(t, a, Request{Marks: []Mark{mark}, CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 50}}})
	ans = commit(t, a, Request{Mutations: puts("row 2"), Marks: []Mark{mark}})
	if n, _ := written(t, j, ans.LSN, string(key)); n != 50 {
		t.Fatalf("the mark after the raise wrote %d, want 50", n)
	}
	commit(t, a, Request{Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: key, Upper: append(slices.Clone(key), 0)}}})
	ans = commit(t, a, Request{Mutations: puts("row 3"), Marks: []Mark{mark}})
	if n, ok := written(t, j, ans.LSN, string(key)); ok {
		t.Fatalf("the mark of a deleted counter wrote %d, want nothing", n)
	}
}

// After an entry that deletes the key of a counter, by a range or alone, the
// Adjudicator reads the counter again, from a state at that entry or after
// it. A read of an older state is read again.
func TestAnEntryThatDeletesACounterMakesTheAdjudicatorReadItAgain(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: 0, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	s := &state{values: map[string]uint64{"c": 3, "d": 7}}
	take(t, a, s, "c", 100)
	take(t, a, s, "d", 100)
	ranged := commit(t, a, Request{Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("b"), Upper: []byte("cc")}}})
	s.values["c"] = 0
	if n := take(t, a, s, "c", 100); n != 1 {
		t.Fatalf("TakeNumber after the delete of the counter gave %d, want 1", n)
	}
	if got := s.from[len(s.from)-1]; got != ranged.LSN {
		t.Fatalf("the read after the delete asked from LSN %d, want %d", got, ranged.LSN)
	}
	if n := take(t, a, s, "d", 100); n != 9 {
		t.Fatalf("the counter outside the deleted range gave %d, want 9", n)
	}
	alone := commit(t, a, Request{Mutations: []logentry.Mutation{logentry.TableDelete{Key: []byte("d")}}})
	s.values["d"] = 0
	reads := len(s.from)
	stale := true
	read := func(from logentry.LSN) (uint64, logentry.LSN, error) {
		s.from = append(s.from, from)
		if stale {
			stale = false
			return 9, alone.LSN - 1, nil
		}
		return 0, alone.LSN, nil
	}
	if n, err := a.TakeNumber(t.Context(), counterMark("d"), 100, 0, fresh, read); err != nil || n != 1 {
		t.Fatalf("TakeNumber after the delete of the key alone = %d, %v, want 1", n, err)
	}
	if got := s.from[reads:]; !slices.Equal(got, []logentry.LSN{alone.LSN, alone.LSN}) {
		t.Fatalf("the reads after the delete asked from %v, want twice from %d: the read of an older state is read again", got, alone.LSN)
	}
}

// At its limit of counters, the Adjudicator lets go of each counter whose
// value an entry wrote, and reads such a counter again from a state at that
// entry or after it. It keeps a counter that gave a number that no entry
// wrote.
func TestTheAdjudicatorLetsGoOfTheCountersThatAnEntryWrote(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	a.counters.max = 2
	s := &state{values: map[string]uint64{}}
	take(t, a, s, "a", 100)
	wrote := commit(t, a, Request{Mutations: puts("row"), Marks: []Mark{counterMark("a")}})
	take(t, a, s, "b", 100)
	reads := len(s.from)
	take(t, a, s, "c", 100)
	if _, ok := a.counters.held["a"]; ok {
		t.Fatal("the Adjudicator holds the written counter a at its limit")
	}
	if _, ok := a.counters.held["b"]; !ok {
		t.Fatal("the Adjudicator let go of the counter b, whose number no entry wrote")
	}
	if got := s.from[reads]; got != wrote.LSN {
		t.Fatalf("the read of c asked from LSN %d, want %d, the entry that wrote the counter a that the Adjudicator let go", got, wrote.LSN)
	}
	if j.count() != 1 {
		t.Fatalf("the journal took %d entries, want the commit alone: a written counter makes room without an entry", j.count())
	}
}

// logState is the state that the entries of a journal build: the value of
// each counter, from the last entry that wrote it.
type logState struct {
	j *journal
	t *testing.T
}

// read returns the read of the counter at key in the state after the last
// entry of the journal.
func (l logState) read(key string) commitrequest.ReadCounter {
	return func(from logentry.LSN) (uint64, logentry.LSN, error) {
		l.j.mu.Lock()
		last := l.j.last
		l.j.mu.Unlock()
		if from > last {
			l.t.Fatalf("a read asked from LSN %d, after the last entry %d", from, last)
		}
		var value uint64
		for lsn := logentry.LSN(1); lsn <= last; lsn++ {
			if v, ok := written(l.t, l.j, lsn, key); ok {
				value = v
			}
		}
		return value, last, nil
	}
}

// The Adjudicator holds no more counters than its limit, also when each
// counter gave numbers that no entry wrote, as the counters of transactions
// that never commit do. It first appends an entry that writes such
// counters, and then lets go of them. A counter that it reads again gives
// the numbers after those that it gave before.
func TestTheAdjudicatorHoldsNoMoreCountersThanItsLimit(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	a.counters.max, a.counters.flush = 3, 2
	s := logState{j: j, t: t}
	last := map[string]uint64{}
	for round := 0; round < 4; round++ {
		for _, key := range []string{"a", "b", "c", "d", "e"} {
			n, err := a.TakeNumber(t.Context(), counterMark(key), 100, 0, fresh, s.read(key))
			if err != nil {
				t.Fatalf("TakeNumber of %s: %v", key, err)
			}
			if n <= last[key] {
				t.Fatalf("the counter %s gave %d after %d", key, n, last[key])
			}
			last[key] = n
			if held := len(a.counters.held); held > a.counters.max {
				t.Fatalf("the Adjudicator holds %d counters, over its limit of %d", held, a.counters.max)
			}
		}
	}
	if j.count() == 0 {
		t.Fatal("the journal took no entry, want the entries that wrote the counters that the Adjudicator let go")
	}
}

// A statement of a run alone takes its numbers through the run, which holds
// the token of serial, so the entry that makes room is appended in the run.
// The run then commits. Outside the run, a take that must make room waits
// for the token, and fails when its context ends first. A take whose entry
// the Journal does not take fails with the error of the append.
func TestARunAloneMakesRoomForItsCounters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newJournal(0)
		a := Start(Config{Journal: j, Clock: fixedClock{}, Closed: errClosed, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		a.counters.max = 1
		s := logState{j: j, t: t}
		if _, err := a.TakeNumber(t.Context(), counterMark("a"), 100, 0, fresh, s.read("a")); err != nil {
			t.Fatal(err)
		}
		alone, err := a.Alone(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := a.TakeNumber(ended, counterMark("b"), 100, 0, fresh, s.read("b")); !errors.Is(err, context.Canceled) {
			t.Fatalf("a take outside the run alone that must make room = %v, want the end of its context", err)
		}
		if n, err := alone.TakeNumber(t.Context(), counterMark("b"), 100, 0, fresh, s.read("b")); err != nil || n != 1 {
			t.Fatalf("the take of the run alone = %d, %v, want 1", n, err)
		}
		if j.count() != 1 || len(a.counters.held) != 1 {
			t.Fatalf("the journal took %d entries, and the Adjudicator holds %d counters, want the entry that wrote a, and b alone", j.count(), len(a.counters.held))
		}
		if v, ok := written(t, j, 1, "a"); !ok || v != 1 {
			t.Fatalf("the entry that made room wrote %d (%v) for a, want 1", v, ok)
		}
		ans, err := alone.Commit(t.Context(), Request{Mutations: puts("row"), Marks: []Mark{counterMark("b")}})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("the commit of the run alone = %+v, %v, want Committed", ans, err)
		}
		a.Release(ans.Ticket)

		if _, err := a.TakeNumber(t.Context(), counterMark("c"), 100, 0, fresh, s.read("c")); err != nil {
			t.Fatal(err)
		}
		if _, err := alone.TakeNumber(t.Context(), counterMark("d"), 100, 0, fresh, s.read("d")); err == nil {
			t.Fatal("a take of the run alone after its end made room")
		}
		j.appendErr = errClosed
		_, err = a.TakeNumber(t.Context(), counterMark("d"), 100, 0, fresh, s.read("d"))
		wantReason(t, "a take whose entry the journal does not take", err, reasons.LeaderUnavailable)
		if len(a.counters.held) > a.counters.max {
			t.Fatalf("the Adjudicator holds %d counters, over its limit of %d", len(a.counters.held), a.counters.max)
		}
	})
}

// SaveNumbers appends an entry that writes the counter past the number, and
// waits until the Journal committed it. A later number up to that value
// needs no entry. It fails with LEADER_UNAVAILABLE when the Journal does not
// confirm the entry, and with the error of the context when the context
// ends first.
func TestSaveNumbersWritesTheNumbersBeforeTheCallerShowsThem(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	s := &state{values: map[string]uint64{}}
	n := take(t, a, s, "c", 100)
	if err := a.SaveNumbers(t.Context(), []commitrequest.Save{{Mark: counterMark("c"), Number: n}}); err != nil {
		t.Fatalf("SaveNumbers: %v", err)
	}
	if j.count() != 1 {
		t.Fatalf("the journal took %d entries, want the entry of the save", j.count())
	}
	if v, _ := written(t, j, 1, "c"); v != n+saveAhead {
		t.Fatalf("the save wrote %d, want %d", v, n+saveAhead)
	}
	n = take(t, a, s, "c", 100)
	if err := a.SaveNumbers(t.Context(), []commitrequest.Save{{Mark: counterMark("c"), Number: n}}); err != nil {
		t.Fatalf("SaveNumbers of a written number: %v", err)
	}
	if j.count() != 1 {
		t.Fatalf("the journal took %d entries, want no entry for a number that an entry wrote", j.count())
	}

	if _, err := a.TakeNumber(t.Context(), counterMark("c"), 100, 89, fresh, s.read("c")); err != nil {
		t.Fatal(err)
	}
	n = take(t, a, s, "c", 100)
	if err := a.SaveNumbers(t.Context(), []commitrequest.Save{{Mark: counterMark("c"), Number: n}}); err != nil {
		t.Fatalf("SaveNumbers near the highest number: %v", err)
	}
	if v, _ := written(t, j, 2, "c"); v != 100 {
		t.Fatalf("the save near the highest number wrote %d, want the highest number 100", v)
	}

	j.waitErr = errors.New("the replicas did not answer")
	n = take(t, a, s, "d", 100)
	err := a.SaveNumbers(t.Context(), []commitrequest.Save{{Mark: counterMark("d"), Number: n}})
	wantReason(t, "SaveNumbers that the journal does not confirm", err, reasons.LeaderUnavailable)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	n = take(t, a, s, "d", 100)
	if err := a.SaveNumbers(ctx, []commitrequest.Save{{Mark: counterMark("d"), Number: n}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("SaveNumbers whose context ended = %v, want the end of the context", err)
	}
}

// A counter that the Adjudicator does not hold has its value in an entry at
// or before the floor, which committed before the term. SaveNumbers then
// waits for no entry of the term: the Journal has no ticket of the term for
// such an entry.
func TestSaveNumbersOfACounterBeforeTheTermWaitsForNoEntry(t *testing.T) {
	j := newJournal(5)
	j.waitErr = errors.New("the save waited for an entry")
	a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: 5, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	if err := a.SaveNumbers(t.Context(), []commitrequest.Save{{Mark: counterMark("c"), Number: 3}}); err != nil {
		t.Fatalf("SaveNumbers of a counter that the Adjudicator does not hold = %v, want nil", err)
	}
	if j.count() != 0 {
		t.Fatalf("the journal took %d entries, want none", j.count())
	}
}

// takeAt takes a number from the counter at key for a transaction whose
// snapshot is at the LSN snapshot.
func takeAt(t *testing.T, a *Adjudicator, s *state, key string, snapshot logentry.LSN) (uint64, error) {
	t.Helper()
	return a.TakeNumber(t.Context(), counterMark(key), 100, 0, snapshot, s.read(key))
}

// An entry that deletes a counter, by a range or alone, makes a take of a
// transaction whose snapshot is before the entry fail with CounterDeleted,
// which names the entry: the counter gives its numbers from 1 again, and
// such a snapshot can still have rows with them. A take of a snapshot at the
// entry or after it, and a take of another counter, gets a number.
func TestATakeOfASnapshotBeforeTheDeleteOfTheCounterFails(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: 0, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	s := &state{values: map[string]uint64{"c": 3, "d": 7}}
	before := commit(t, a, Request{Mutations: puts("row")})
	take(t, a, s, "c", 100)
	take(t, a, s, "d", 100)
	ranged := commit(t, a, Request{Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("b"), Upper: []byte("cc")}}})
	s.values["c"] = 0
	n, err := takeAt(t, a, s, "c", before.LSN)
	if d, ok := errors.AsType[commitrequest.CounterDeleted](err); !ok || d.Deleted != ranged.LSN || n != 0 {
		t.Fatalf("a take of a snapshot before the delete of the counter = %d, %v, want CounterDeleted at LSN %d", n, err, ranged.LSN)
	}
	if n, err := takeAt(t, a, s, "d", before.LSN); err != nil || n != 9 {
		t.Fatalf("a take of a counter outside the deleted range = %d, %v, want 9", n, err)
	}
	if n, err := takeAt(t, a, s, "c", ranged.LSN); err != nil || n != 1 {
		t.Fatalf("a take of a snapshot at the delete = %d, %v, want 1, the first number of the counter again", n, err)
	}
	alone := commit(t, a, Request{Mutations: []logentry.Mutation{logentry.TableDelete{Key: []byte("c")}}})
	if _, err := takeAt(t, a, s, "c", ranged.LSN); !errors.Is(err, commitrequest.CounterDeleted{Deleted: alone.LSN}) {
		t.Fatalf("a take of a snapshot before the delete of the counter alone = %v, want CounterDeleted at LSN %d", err, alone.LSN)
	}
}

// The Adjudicator keeps the deletes within its budget. A take of a snapshot
// before the deletes that it keeps, or before the term, fails: it cannot
// tell whether an entry deleted the counter.
func TestATakeOfASnapshotBeforeTheDeletesThatTheAdjudicatorKeepsFails(t *testing.T) {
	j := newJournal(5)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: 5, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	s := &state{values: map[string]uint64{"c": 3}}
	if _, err := takeAt(t, a, s, "c", 4); !errors.Is(err, commitrequest.CounterDeleted{Deleted: 5}) {
		t.Fatalf("a take of a snapshot before the term = %v, want CounterDeleted at the last entry before the term", err)
	}
	a.counters.deleteBudget = 2
	first := commit(t, a, Request{Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("x"), Upper: []byte("y")}}})
	second := commit(t, a, Request{Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("y"), Upper: []byte("z")}}})
	if _, err := takeAt(t, a, s, "c", first.LSN-1); !errors.Is(err, commitrequest.CounterDeleted{Deleted: second.LSN}) {
		t.Fatalf("a take of a snapshot before the deletes that the Adjudicator keeps = %v, want CounterDeleted at LSN %d", err, second.LSN)
	}
	if n, err := takeAt(t, a, s, "c", first.LSN); err != nil || n != 4 {
		t.Fatalf("a take of a snapshot at the first delete that the Adjudicator dropped = %d, %v, want 4", n, err)
	}
}

// Flushing candidate marks that were already flushed and evicted before flush
// takes the serial token appends no empty entry to the journal.
func TestFlushDoesNotAppendAnEmptyEntryWhenAllMarksWereAlreadyEvicted(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	s := &state{values: map[string]uint64{}}
	take(t, a, s, "c", 100)
	if err := a.lock(t.Context()); err != nil {
		t.Fatal(err)
	}
	// First flush persists "c".
	if err := a.flush(t.Context(), []Mark{counterMark("c")}); err != nil {
		a.unlock()
		t.Fatal(err)
	}
	// Evict "c" from held as a concurrent caller's room() would.
	a.counters.mu.Lock()
	delete(a.counters.held, "c")
	a.counters.mu.Unlock()
	before := j.last
	// Second flush for the same already-evicted mark must be a no-op and
	// append no empty entry.
	if err := a.flush(t.Context(), []Mark{counterMark("c")}); err != nil {
		a.unlock()
		t.Fatal(err)
	}
	a.unlock()
	if j.last != before {
		t.Fatalf("flush of evicted marks appended entry at LSN %d (before=%d), want no append", j.last, before)
	}
}

// When a batch both deletes a counter key (such as PURGE TENANT) and carries a
// Counter mark for it (such as a subsequent INSERT in the same batch), and the
// counter was flushed and evicted between TakeNumber and Commit, Commit restores
// the flushed counter value after the delete so the counter is not lost on disk.
func TestCommitRestoresAnEvictedCounterDeletedByTheSameBatch(t *testing.T) {
	j := newJournal(0)
	kv := map[string][]byte{}
	var applied logentry.LSN
	applyAll := func() {
		for next := applied + 1; ; next++ {
			raw, ok := j.entries[next]
			if !ok {
				break
			}
			e, err := logentry.DecodeEntry(next, raw)
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range e.Mutations {
				switch m := m.(type) {
				case logentry.TablePut:
					kv[string(m.Key)] = slices.Clone(m.Value)
				case logentry.TableDelete:
					delete(kv, string(m.Key))
				case logentry.TableDeleteRange:
					for k := range kv {
						if k >= string(m.Lower) && k < string(m.Upper) {
							delete(kv, k)
						}
					}
				}
			}
			applied = next
		}
	}
	readChunk := func(_ context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
		applyAll()
		return valueAt(kv, key), max(applied, from), nil
	}
	readCounter := func(key string) commitrequest.ReadCounter {
		return func(from logentry.LSN) (uint64, logentry.LSN, error) {
			applyAll()
			raw := kv[key]
			if len(raw) == 0 {
				return 0, max(applied, from), nil
			}
			v, _ := binary.Uvarint(raw[1:])
			return v, max(applied, from), nil
		}
	}
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: readChunk, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	a.counters.max = 2
	a.counters.flush = 1

	// Allocate 1, 2 from counter "c".
	if n, err := a.TakeNumber(t.Context(), counterMark("c"), 100, 0, fresh, readCounter("c")); err != nil || n != 1 {
		t.Fatalf("first TakeNumber(c) = %d, %v, want 1", n, err)
	}
	if n, err := a.TakeNumber(t.Context(), counterMark("c"), 100, 0, fresh, readCounter("c")); err != nil || n != 2 {
		t.Fatalf("second TakeNumber(c) = %d, %v, want 2", n, err)
	}
	// Trigger flush + eviction of "c" by taking from other counters.
	for _, k := range []string{"d", "e", "f"} {
		if _, err := a.TakeNumber(t.Context(), counterMark(k), 100, 0, fresh, readCounter(k)); err != nil {
			t.Fatalf("TakeNumber(%s): %v", k, err)
		}
	}
	// Ensure "c" is flushed and evicted from held.
	if err := a.lock(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := a.flush(t.Context(), []Mark{counterMark("c")}); err != nil {
		a.unlock()
		t.Fatal(err)
	}
	a.counters.mu.Lock()
	if h, ok := a.counters.held["c"]; ok && h.high() == h.written {
		delete(a.counters.held, "c")
		a.counters.floor = max(a.counters.floor, h.at)
	}
	a.counters.mu.Unlock()
	a.unlock()

	// Now commit a batch that BOTH deletes "c" via TableDeleteRange AND has
	// counterMark("c") (as PURGE TENANT + INSERT in the same batch does).
	ans := commit(t, a, Request{
		Mutations: []logentry.Mutation{
			logentry.TableDeleteRange{Lower: []byte("b"), Upper: []byte("d")},
			logentry.TablePut{Key: []byte("row"), Value: []byte("v")},
		},
		Marks: []Mark{counterMark("c")},
	})
	n, ok := written(t, j, ans.LSN, "c")
	if !ok || n != 2 {
		t.Fatalf("commit entry at LSN %d wrote counter c = %d (%v), want 2 restored after TableDeleteRange", ans.LSN, n, ok)
	}
	applyAll()
	// A subsequent TakeNumber must resume at 3, never resetting to 1.
	if next, err := a.TakeNumber(t.Context(), counterMark("c"), 100, 0, ans.LSN, readCounter("c")); err != nil || next != 3 {
		t.Fatalf("TakeNumber(c) after purge+insert commit = %d, %v, want 3", next, err)
	}
}

// A batch deletes a counter, as PURGE TENANT does, and writes it with its
// mark, as an INSERT after the PURGE TENANT in the same transaction does.
// The Adjudicator holds the counter when it decides the batch, and a take of
// another counter lets go of it before the fill of the entry. The entry
// still writes the counter after its delete, so the counter stays at the
// numbers that it gave.
func TestCommitWritesADeletedCounterThatATakeLetGoBeforeTheFill(t *testing.T) {
	j := newJournal(0)
	s := &appliedState{j: j, kv: map[string][]byte{}}
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: s.readChunk(t), MaxHeldCounters: 1, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	mark := counterMark("c")
	for want := uint64(1); want <= 2; want++ {
		if n, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.readCounter(t, mark.Key)); err != nil || n != want {
			t.Fatalf("TakeNumber(c) = %d, %v, want %d", n, err, want)
		}
	}
	// The entry writes the counter, so a take of another counter can let go
	// of it without an entry of its own.
	saved := commit(t, a, Request{Marks: []Mark{mark}})
	if n, ok := written(t, j, saved.LSN, "c"); !ok || n != 2 {
		t.Fatalf("the entry of the mark wrote %d (%v), want 2", n, ok)
	}
	fills := 0
	a.beforeFill = func() {
		fills++
		if _, err := a.TakeNumber(t.Context(), counterMark("d"), 100, 0, fresh, s.readCounter(t, []byte("d"))); err != nil {
			t.Error(err)
		}
		a.counters.mu.Lock()
		_, held := a.counters.held["c"]
		a.counters.mu.Unlock()
		if held {
			t.Error("the take of the counter d did not let go of the counter c")
		}
	}
	ans := commit(t, a, Request{
		Mutations: []logentry.Mutation{
			logentry.TableDeleteRange{Lower: []byte("b"), Upper: []byte("d")},
			logentry.TablePut{Key: []byte("row"), Value: []byte("v")},
		},
		Marks: []Mark{mark},
	})
	a.beforeFill = nil
	if fills != 1 {
		t.Fatalf("the commit filled its entry %d times, want once", fills)
	}
	if n, ok := written(t, j, ans.LSN, "c"); !ok || n != 2 {
		t.Fatalf("the entry that deletes the counter c and has its mark wrote %d (%v), want 2 after the delete", n, ok)
	}
	if n, err := a.TakeNumber(t.Context(), mark, 100, 0, ans.LSN, s.readCounter(t, mark.Key)); err != nil || n != 3 {
		t.Fatalf("TakeNumber(c) after the entry = %d, %v, want 3", n, err)
	}
}

// unwritten selects up to flush dirty counters in deterministic (at, key)
// ascending order, regardless of map iteration order.
func TestUnwrittenSortsDirtyCountersDeterministically(t *testing.T) {
	cs := &counters{
		held:  map[string]*counter{},
		max:   12,
		flush: 4,
	}
	entries := []struct {
		key     string
		at      logentry.LSN
		written uint64
		taken   uint64
	}{
		{"k-clean", 1, 5, 5},
		{"k-d", 5, 1, 2},
		{"k-b", 3, 1, 2},
		{"k-a", 3, 1, 2},
		{"k-c", 2, 1, 2},
		{"k-f", 10, 1, 2},
		{"k-e", 3, 1, 2},
		{"k-g", 1, 1, 2},
		{"k-h", 4, 1, 2},
		{"k-i", 2, 1, 2},
	}
	for _, e := range entries {
		cs.held[e.key] = &counter{
			mark:    counterMark(e.key),
			taken:   e.taken,
			written: e.written,
			at:      e.at,
		}
	}
	want := []string{"k-g", "k-c", "k-i", "k-a"}
	for range 8 {
		marks := cs.unwritten()
		got := make([]string, len(marks))
		for i, m := range marks {
			got[i] = string(m.Key)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("unwritten() returned %v, want %v", got, want)
		}
	}

	// End-to-end flush when max held counters is reached appends the exact
	// lowest (at, key) dirty counters in sorted order.
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	a.counters.max = 4
	a.counters.flush = 2
	lsns := map[string]logentry.LSN{"d": 40, "c": 20, "b": 20, "a": 30, "e": 50}
	readAt := func(key string) commitrequest.ReadCounter {
		return func(from logentry.LSN) (uint64, logentry.LSN, error) {
			return 0, max(lsns[key], from), nil
		}
	}
	for _, k := range []string{"d", "c", "b", "a"} {
		if _, err := a.TakeNumber(t.Context(), counterMark(k), 100, 0, fresh, readAt(k)); err != nil {
			t.Fatalf("TakeNumber(%s): %v", k, err)
		}
	}
	if _, err := a.TakeNumber(t.Context(), counterMark("e"), 100, 0, fresh, readAt("e")); err != nil {
		t.Fatalf("TakeNumber(e): %v", err)
	}
	var flushedKeys []string
	for _, m := range j.entry(t, 1).Mutations {
		if put, ok := m.(logentry.TablePut); ok {
			flushedKeys = append(flushedKeys, string(put.Key))
		}
	}
	if !slices.Equal(flushedKeys, []string{"b", "c"}) {
		t.Fatalf("flush entry wrote keys %v, want [b c]", flushedKeys)
	}
}

// A floor of TakeNumber raises the number that the counter gives. A floor
// at the highest number of the counter gives 0, and leaves the counter as it
// was: a later TakeNumber without the floor gives the next number.
func TestTakeNumberGivesANumberAboveTheFloorWithinTheLimit(t *testing.T) {
	a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	s := &state{values: map[string]uint64{"c": 5}}
	for _, tc := range []struct{ floor, want uint64 }{{100, 0}, {0, 6}, {50, 51}, {10, 52}} {
		n, err := a.TakeNumber(t.Context(), counterMark("c"), 100, tc.floor, fresh, s.read("c"))
		if err != nil || n != tc.want {
			t.Fatalf("TakeNumber with the floor %d = %d, %v, want %d", tc.floor, n, err, tc.want)
		}
	}
}

// appliedState is the state of the entries of a journal, which reads apply
// in the order of their LSNs.
type appliedState struct {
	j       *journal
	kv      map[string][]byte
	applied logentry.LSN
}

// apply applies each entry of the journal after the last one that s applied.
func (s *appliedState) apply(t *testing.T) {
	for next := s.applied + 1; ; next++ {
		raw, ok := s.j.entries[next]
		if !ok {
			return
		}
		e, err := logentry.DecodeEntry(next, raw)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range e.Mutations {
			switch m := m.(type) {
			case logentry.TablePut:
				s.kv[string(m.Key)] = slices.Clone(m.Value)
			case logentry.TableDelete:
				delete(s.kv, string(m.Key))
			case logentry.TableDeleteRange:
				for k := range s.kv {
					if k >= string(m.Lower) && k < string(m.Upper) {
						delete(s.kv, k)
					}
				}
			}
		}
		s.applied = next
	}
}

// readChunk reads key in s after it applied the journal.
func (s *appliedState) readChunk(t *testing.T) commitrequest.ReadChunk {
	return func(_ context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
		s.apply(t)
		return valueAt(s.kv, key), max(s.applied, from), nil
	}
}

// readCounter reads the counter at key in s after it applied the journal.
func (s *appliedState) readCounter(t *testing.T, key []byte) commitrequest.ReadCounter {
	return func(from logentry.LSN) (uint64, logentry.LSN, error) {
		s.apply(t)
		raw := s.kv[string(key)]
		if len(raw) == 0 {
			return 0, max(s.applied, from), nil
		}
		v, _ := binary.Uvarint(raw[1:])
		return v, max(s.applied, from), nil
	}
}

// autoIncrementKey returns the key of the counter of the column column of
// the table 7, which has no tenant column.
func autoIncrementKey(t *testing.T, column uint64) []byte {
	t.Helper()
	key, err := tablekey.AutoIncrementKey(7, ids.ColumnID(column), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// The commit of a request raises the counters of its CounterRaises, also a
// counter that the Adjudicator does not hold, which it reads from the
// state: the mark of the counter writes the floor, and the counter gives the
// numbers after it. A raise below the counter leaves it. A request that
// aborts raises nothing.
func TestACommitRaisesItsCounters(t *testing.T) {
	j := newJournal(0)
	s := &appliedState{j: j, kv: map[string][]byte{}}
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: s.readChunk(t), DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	key := autoIncrementKey(t, 1)
	mark := Mark{Key: key, Prefix: []byte{8}, Value: commitrequest.Counter}
	first := commit(t, a, Request{Marks: []Mark{mark}, CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 40}}})
	if n, ok := written(t, j, first.LSN, string(key)); !ok || n != 40 {
		t.Fatalf("the entry of the raise to 40 wrote %d (%v), want 40", n, ok)
	}
	second := commit(t, a, Request{Marks: []Mark{mark}, CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 10}}})
	if n, ok := written(t, j, second.LSN, string(key)); !ok || n != 40 {
		t.Fatalf("the entry of the raise to 10 wrote %d (%v), want 40", n, ok)
	}
	write := commit(t, a, Request{Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("row"), Value: []byte("v")}}, Writes: points("row")})
	aborted := commit(t, a, Request{
		Snapshot:      write.LSN - 1,
		Reads:         points("row"),
		Marks:         []Mark{mark},
		CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 90}},
	})
	if aborted.Kind != Aborted {
		t.Fatalf("the raise that read a row that a later entry wrote = %v, want aborted", aborted)
	}
	if n, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.readCounter(t, key)); err != nil || n != 41 {
		t.Fatalf("TakeNumber after the raises = %d, %v, want 41", n, err)
	}
	for _, tc := range []struct {
		what  string
		raise commitrequest.CounterRaise
		marks []Mark
	}{
		{"a raise to 0", commitrequest.CounterRaise{Key: key, Limit: 100, Floor: 0}, []Mark{mark}},
		{"a raise above its limit", commitrequest.CounterRaise{Key: key, Limit: 100, Floor: 101}, []Mark{mark}},
		{"a raise without the mark of its counter", commitrequest.CounterRaise{Key: key, Limit: 100, Floor: 5}, nil},
		{"a raise of a key of no known kind", commitrequest.CounterRaise{Key: []byte("c"), Limit: 100, Floor: 5}, []Mark{counterMark("c")}},
		{"a raise of a table_row key", commitrequest.CounterRaise{Key: keys.TableRow.Tag(), Limit: 100, Floor: 5}, []Mark{counterMark(string(keys.TableRow.Tag()))}},
	} {
		if _, err := a.Commit(t.Context(), Request{Marks: tc.marks, CounterRaises: []commitrequest.CounterRaise{tc.raise}}); err == nil {
			t.Errorf("Commit of %s succeeded, want an error", tc.what)
		}
	}
}

// When the Adjudicator lets go of a counter that a request raises after the
// preload of the request, the request reads the counter again, and its
// commit still raises it.
func TestARaiseOfACounterThatTheAdjudicatorLetGoDecidesAgain(t *testing.T) {
	j := newJournal(0)
	s := &appliedState{j: j, kv: map[string][]byte{}}
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: s.readChunk(t), MaxHeldCounters: 1, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	key, other := autoIncrementKey(t, 1), autoIncrementKey(t, 2)
	mark := Mark{Key: key, Prefix: []byte{8}, Value: commitrequest.Counter}
	otherMark := Mark{Key: other, Prefix: []byte{8}, Value: commitrequest.Counter}
	// The Adjudicator holds the counter, which gave a number, so the preload
	// does not read it. The take of the other counter writes the counter and
	// lets go of it.
	if n, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.readCounter(t, key)); err != nil || n != 1 {
		t.Fatalf("TakeNumber before the raise = %d, %v, want 1", n, err)
	}
	retries := 0
	a.afterPreload = func(ctx context.Context) {
		a.afterPreload = nil
		if _, err := a.TakeNumber(ctx, otherMark, 100, 0, fresh, s.readCounter(t, other)); err != nil {
			t.Error(err)
		}
	}
	a.afterRetry = func(context.Context) { retries++ }
	ans := commit(t, a, Request{Marks: []Mark{mark}, CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 40}}})
	if n, ok := written(t, j, ans.LSN, string(key)); !ok || n != 40 {
		t.Fatalf("the entry of the raise wrote %d (%v), want 40", n, ok)
	}
	if retries != 1 {
		t.Errorf("the commit decided again %d times, want once", retries)
	}
	if n, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.readCounter(t, key)); err != nil || n != 41 {
		t.Fatalf("TakeNumber after the raise = %d, %v, want 41", n, err)
	}
}

// A request raises more counters than the Adjudicator holds, through Commit
// and through a run alone. Each commit raises each counter once, and the
// counters give the numbers after their floors. The state reads each
// counter a bounded number of times, so the commit does not decide again
// without end.
func TestACommitRaisesMoreCountersThanTheAdjudicatorHolds(t *testing.T) {
	for _, alone := range []bool{false, true} {
		t.Run(map[bool]string{false: "Commit", true: "Alone"}[alone], func(t *testing.T) {
			j := newJournal(0)
			s := &appliedState{j: j, kv: map[string][]byte{}}
			reads := 0
			read := s.readChunk(t)
			a := Start(Config{Journal: j, Clock: fixedClock{}, MaxHeldCounters: 1, ReadChunk: func(ctx context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
				if reads++; reads > 20 {
					return opt.None[[]byte](), 0, errors.New("the commit read the counters 20 times")
				}
				return read(ctx, key, from)
			},
				DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
			var marks []Mark
			var raises []commitrequest.CounterRaise
			for col := range uint64(3) {
				key := autoIncrementKey(t, col+1)
				marks = append(marks, Mark{Key: key, Prefix: []byte{8}, Value: commitrequest.Counter})
				raises = append(raises, commitrequest.CounterRaise{Key: key, Limit: 100, Floor: 10 * (col + 1)})
			}
			// The first counter gave a number, so the Adjudicator holds it.
			if n, err := a.TakeNumber(t.Context(), marks[0], 100, 0, fresh, s.readCounter(t, marks[0].Key)); err != nil || n != 1 {
				t.Fatalf("TakeNumber before the raises = %d, %v, want 1", n, err)
			}
			req := Request{Marks: marks, CounterRaises: raises}
			var ans Answer
			if alone {
				r, err := a.Alone(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if ans, err = r.Commit(t.Context(), req); err != nil {
					t.Fatalf("the commit of the run alone: %v", err)
				}
			} else {
				var err error
				if ans, err = a.Commit(t.Context(), req); err != nil {
					t.Fatalf("Commit: %v", err)
				}
			}
			if ans.Kind != Committed {
				t.Fatalf("the commit of the raises = %+v, want Committed", ans)
			}
			a.Release(ans.Ticket)
			for i, r := range raises {
				if n, ok := written(t, j, ans.LSN, string(r.Key)); !ok || n != r.Floor {
					t.Errorf("the entry of the raises wrote %d (%v) for the counter %d, want %d", n, ok, i, r.Floor)
				}
			}
			for i, r := range raises {
				if n, err := a.TakeNumber(t.Context(), marks[i], 100, 0, fresh, s.readCounter(t, r.Key)); err != nil || n != r.Floor+1 {
					t.Errorf("TakeNumber of the counter %d after the raises = %d, %v, want %d", i, n, err, r.Floor+1)
				}
			}
		})
	}
}

// A request that raises a counter and fails before the Journal takes its
// entry raises nothing: its EmitCompletion fails, the Journal fails the append,
// or its context ends before the append. The counter gives the number after its
// value, through Commit and through a run alone, whether the Adjudicator
// held it or read it for the raise.
func TestARaiseThatFailsBeforeTheAppendRaisesNothing(t *testing.T) {
	for _, failure := range []string{"EmitCompletion", "append", "context"} {
		for _, alone := range []bool{false, true} {
			for _, held := range []bool{false, true} {
				name := failure + map[bool]string{false: "/Commit", true: "/Alone"}[alone] + map[bool]string{false: "/read", true: "/held"}[held]
				t.Run(name, func(t *testing.T) {
					j := newJournal(0)
					s := &appliedState{j: j, kv: map[string][]byte{}}
					a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: s.readChunk(t), ReadState: newChunkStore(j).readState, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
					key := autoIncrementKey(t, 1)
					mark := Mark{Key: key, Prefix: []byte{8}, Value: commitrequest.Counter}
					var want uint64 = 1
					if held {
						if n, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.readCounter(t, key)); err != nil || n != 1 {
							t.Fatalf("TakeNumber before the raise = %d, %v, want 1", n, err)
						}
						want = 2
					}
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					errCompletion := errors.New("the response is too large")
					emit := commitrequest.StreamEmit{Stream: 1, Event: logentry.StreamEvent{EventID: emitID(1), Payload: logentry.NewEventBytes([]byte("p"))}}
					req := Request{Marks: []Mark{mark}, CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 40}}}
					switch failure {
					case "EmitCompletion":
						req.StreamOps = []commitrequest.StreamOp{emit}
						req.EmitCompletion = opt.Some(commitrequest.CompleteEmitResults(func(context.Context, commitrequest.AssignedEmits) error {
							return errCompletion
						}))
					case "append":
						j.appendErr = errors.New("the disk failed")
					case "context":
						req.StreamOps = []commitrequest.StreamOp{emit}
						req.EmitCompletion = opt.Some(commitrequest.CompleteEmitResults(func(context.Context, commitrequest.AssignedEmits) error {
							cancel()
							return nil
						}))
					}
					var err error
					if alone {
						r, aerr := a.Alone(t.Context())
						if aerr != nil {
							t.Fatal(aerr)
						}
						_, err = r.Commit(ctx, req)
					} else {
						_, err = a.Commit(ctx, req)
					}
					switch failure {
					case "EmitCompletion":
						if !errors.Is(err, errCompletion) {
							t.Fatalf("the commit of the raise returned %v, want %v", err, errCompletion)
						}
					case "context":
						if !errors.Is(err, context.Canceled) {
							t.Fatalf("the commit of the raise returned %v, want context.Canceled", err)
						}
					default:
						if err == nil {
							t.Fatalf("the commit of the raise succeeded, want the failure of %s", failure)
						}
					}
					j.appendErr = nil
					if n := j.count(); n != 0 {
						t.Fatalf("the journal took %d entries, want none", n)
					}
					if n, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.readCounter(t, key)); err != nil || n != want {
						t.Fatalf("TakeNumber after the failed raise = %d, %v, want %d", n, err, want)
					}
				})
			}
		}
	}
}

// A take of a counter before the Journal takes the entry of a raise gives
// the number after the counter, as before the raise, and the entry still
// writes the floor. After the entry, the counter gives the numbers after the
// floor.
func TestATakeBeforeTheEntryOfARaiseGivesTheNumberBeforeTheRaise(t *testing.T) {
	j := newJournal(0)
	s := &appliedState{j: j, kv: map[string][]byte{}}
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: s.readChunk(t), ReadState: newChunkStore(j).readState, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	key := autoIncrementKey(t, 1)
	mark := Mark{Key: key, Prefix: []byte{8}, Value: commitrequest.Counter}
	if n, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.readCounter(t, key)); err != nil || n != 1 {
		t.Fatalf("TakeNumber before the raise = %d, %v, want 1", n, err)
	}
	var during uint64
	emit := commitrequest.StreamEmit{Stream: 1, Event: logentry.StreamEvent{EventID: emitID(1), Payload: logentry.NewEventBytes([]byte("p"))}}
	ans := commit(t, a, Request{
		Marks:         []Mark{mark},
		CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 40}},
		StreamOps:     []commitrequest.StreamOp{emit},
		EmitCompletion: opt.Some(commitrequest.CompleteEmitResults(func(context.Context, commitrequest.AssignedEmits) error {
			var err error
			during, err = a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.readCounter(t, key))
			return err
		})),
	})
	if during != 2 {
		t.Fatalf("TakeNumber before the entry of the raise = %d, want 2", during)
	}
	if n, ok := written(t, j, ans.LSN, string(key)); !ok || n != 40 {
		t.Fatalf("the entry of the raise wrote %d (%v), want 40", n, ok)
	}
	if n, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, s.readCounter(t, key)); err != nil || n != 41 {
		t.Fatalf("TakeNumber after the raise = %d, %v, want 41", n, err)
	}
}

// The Adjudicator lets go of a counter that a request raises after the fill
// of its entry, before the Journal takes it. When another held counter is
// clean, appended evicts the clean counter and keeps the raised counter held
// within MaxHeldCounters. When every other held counter is dirty, appended
// evicts the clean raised counter and raises floor so len(held) stays within
// MaxHeldCounters.
func TestARaiseHoldsACounterThatTheAdjudicatorLetGoAfterTheFill(t *testing.T) {
	t.Run("evicts clean non-raised counter to keep raised counter held", func(t *testing.T) {
		j := newJournal(0)
		s := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: s.readChunk(t), ReadState: newChunkStore(j).readState, MaxHeldCounters: 1, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		key, other := autoIncrementKey(t, 1), autoIncrementKey(t, 2)
		mark := Mark{Key: key, Prefix: []byte{8}, Value: commitrequest.Counter}
		otherMark := Mark{Key: other, Prefix: []byte{8}, Value: commitrequest.Counter}
		first := commit(t, a, Request{Marks: []Mark{mark}, CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 10}}})
		staleCalled := false
		stale := func(from logentry.LSN) (uint64, logentry.LSN, error) {
			staleCalled = true
			if from > first.LSN {
				return 0, 0, fmt.Errorf("a read from %d, after the state at %d", from, first.LSN)
			}
			return 10, first.LSN, nil
		}
		emit := commitrequest.StreamEmit{Stream: 1, Event: logentry.StreamEvent{EventID: emitID(1), Payload: logentry.NewEventBytes([]byte("p"))}}
		ans := commit(t, a, Request{
			Marks:         []Mark{mark},
			CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 40}},
			StreamOps:     []commitrequest.StreamOp{emit},
			EmitCompletion: opt.Some(commitrequest.CompleteEmitResults(func(context.Context, commitrequest.AssignedEmits) error {
				// Load other (evicting clean key) and mark it clean without appending
				// an extra entry inside EmitCompletion (which must not shift CommitPos.LSN).
				takenOther, err := a.TakeNumber(t.Context(), otherMark, 100, 0, fresh, func(logentry.LSN) (uint64, logentry.LSN, error) { return 5, first.LSN, nil })
				if err != nil {
					return err
				}
				a.counters.mu.Lock()
				c := a.counters.held[string(other)]
				a.counters.mu.Unlock()
				a.counters.appended(logentry.NewTicket(1, first.LSN), []filled{{c: c, value: takenOther}}, nil)
				return nil
			})),
		})
		a.counters.mu.Lock()
		held := len(a.counters.held)
		a.counters.mu.Unlock()
		if held != 1 {
			t.Fatalf("len(counters.held) = %d, want 1", held)
		}
		if n, ok := written(t, j, ans.LSN, string(key)); !ok || n != 40 {
			t.Fatalf("the entry of the raise wrote %d (%v), want 40", n, ok)
		}
		if n, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, stale); err != nil || n != 41 {
			t.Fatalf("TakeNumber after the raise = %d, %v, want 41", n, err)
		}
		if staleCalled {
			t.Fatal("expected raised counter to stay held without calling stale reader")
		}
	})

	t.Run("evicts clean raised counter when all other held counters are dirty", func(t *testing.T) {
		j := newJournal(0)
		s := &appliedState{j: j, kv: map[string][]byte{}}
		const maxHeld = 2
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: s.readChunk(t), MaxHeldCounters: maxHeld, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		key, d1, d2 := autoIncrementKey(t, 1), autoIncrementKey(t, 2), autoIncrementKey(t, 3)
		mark := Mark{Key: key, Prefix: []byte{8}, Value: commitrequest.Counter}
		d1Mark := Mark{Key: d1, Prefix: []byte{8}, Value: commitrequest.Counter}
		d2Mark := Mark{Key: d2, Prefix: []byte{8}, Value: commitrequest.Counter}
		first := commit(t, a, Request{Marks: []Mark{mark}, CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 10}}})
		if _, err := a.TakeNumber(t.Context(), d1Mark, 100, 0, fresh, s.readCounter(t, d1)); err != nil {
			t.Fatalf("TakeNumber(d1): %v", err)
		}
		if _, err := a.TakeNumber(t.Context(), d2Mark, 100, 0, fresh, s.readCounter(t, d2)); err != nil {
			t.Fatalf("TakeNumber(d2): %v", err)
		}
		ans := commit(t, a, Request{
			Marks:         []Mark{mark},
			CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 100, Floor: 40}},
		})
		a.counters.mu.Lock()
		held := len(a.counters.held)
		floor := a.counters.floor
		a.counters.mu.Unlock()
		if held > maxHeld {
			t.Fatalf("len(counters.held) = %d, want <= %d", held, maxHeld)
		}
		if floor < ans.LSN {
			t.Fatalf("counters.floor = %d, want >= %d", floor, ans.LSN)
		}
		stale := func(from logentry.LSN) (uint64, logentry.LSN, error) {
			if from > first.LSN {
				return 0, 0, fmt.Errorf("a read from %d, after the state at %d", from, first.LSN)
			}
			return 10, first.LSN, nil
		}
		if _, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, stale); err == nil {
			t.Fatal("stale TakeNumber succeeded, want error because floor >= ans.LSN")
		}
		freshAtAns := func(from logentry.LSN) (uint64, logentry.LSN, error) {
			if from < ans.LSN {
				return 0, 0, fmt.Errorf("expected floor >= %d, got %d", ans.LSN, from)
			}
			return 40, from, nil
		}
		if n, err := a.TakeNumber(t.Context(), mark, 100, 0, fresh, freshAtAns); err != nil || n != 41 {
			t.Fatalf("TakeNumber after raise with fresh reader = %d, %v, want 41", n, err)
		}
	})
}

func TestTakeNumbersIfMatchPartialMismatchMutatesNothing(t *testing.T) {
	readFor := func(s *state) func([]byte) commitrequest.ReadCounter {
		return func(key []byte) commitrequest.ReadCounter {
			return s.read(string(key))
		}
	}

	t.Run("partial mismatch mutates nothing", func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k0, k1 := autoIncrementKey(t, 1), autoIncrementKey(t, 2)
		m0, m1 := Mark{Key: k0, Prefix: []byte{8}, Value: commitrequest.Counter}, Mark{Key: k1, Prefix: []byte{8}, Value: commitrequest.Counter}
		s := &state{values: map[string]uint64{string(k0): 0, string(k1): 5}}

		res, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 104, Want: 105},
			{Mark: m1, Limit: 200, Floor: 0, Want: 2},
		}, fresh, readFor(s))
		if err != nil {
			t.Fatalf("TakeNumbersIfMatch: %v", err)
		}
		mismatch, ok := res.(commitrequest.CounterTakesMismatch)
		if !ok || !slices.Equal(mismatch.Observed, []uint64{0, 5}) {
			t.Fatalf("res = %#v, want CounterTakesMismatch{Observed: [0 5]}", res)
		}
		if n, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, readFor(s)(k0)); err != nil || n != 1 {
			t.Fatalf("TakeNumber(k0) after partial mismatch = %d, %v, want 1", n, err)
		}
		if n, err := a.TakeNumber(t.Context(), m1, 200, 0, fresh, readFor(s)(k1)); err != nil || n != 6 {
			t.Fatalf("TakeNumber(k1) after partial mismatch = %d, %v, want 6", n, err)
		}
	})

	t.Run("overflow mutates nothing", func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k0, k1 := autoIncrementKey(t, 1), autoIncrementKey(t, 2)
		m0, m1 := Mark{Key: k0, Prefix: []byte{8}, Value: commitrequest.Counter}, Mark{Key: k1, Prefix: []byte{8}, Value: commitrequest.Counter}
		s := &state{values: map[string]uint64{string(k0): 0, string(k1): 0}}

		res, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 104, Want: 105},
			{Mark: m1, Limit: 10, Floor: 10, Want: 11},
		}, fresh, readFor(s))
		if err != nil {
			t.Fatalf("TakeNumbersIfMatch overflow: %v", err)
		}
		if full, ok := res.(commitrequest.CounterTakesFull); !ok || full.Index != 1 {
			t.Fatalf("res = %#v, want CounterTakesFull{Index: 1}", res)
		}
		if n, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, readFor(s)(k0)); err != nil || n != 1 {
			t.Fatalf("TakeNumber(k0) after overflow = %d, %v, want 1", n, err)
		}
	})

	t.Run("all match commits atomically across duplicate and distinct keys", func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k0, k1 := autoIncrementKey(t, 1), autoIncrementKey(t, 2)
		m0, m1 := Mark{Key: k0, Prefix: []byte{8}, Value: commitrequest.Counter}, Mark{Key: k1, Prefix: []byte{8}, Value: commitrequest.Counter}
		s := &state{values: map[string]uint64{string(k0): 1, string(k1): 3}}

		res, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 0, Want: 2},
			{Mark: m0, Limit: 200, Floor: 10, Want: 11},
			{Mark: m1, Limit: 200, Floor: 0, Want: 4},
		}, fresh, readFor(s))
		if err != nil {
			t.Fatalf("TakeNumbersIfMatch all-match: %v", err)
		}
		if _, ok := res.(commitrequest.CounterTakesMatched); !ok {
			t.Fatalf("res = %#v, want CounterTakesMatched", res)
		}
		if n, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, readFor(s)(k0)); err != nil || n != 12 {
			t.Fatalf("TakeNumber(k0) after match = %d, %v, want 12", n, err)
		}
		if n, err := a.TakeNumber(t.Context(), m1, 200, 0, fresh, readFor(s)(k1)); err != nil || n != 5 {
			t.Fatalf("TakeNumber(k1) after match = %d, %v, want 5", n, err)
		}
	})

	t.Run("observed reports taken not SaveNumbers reservation", func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k0 := autoIncrementKey(t, 1)
		m0 := Mark{Key: k0, Prefix: []byte{8}, Value: commitrequest.Counter}
		s := &state{values: map[string]uint64{}}
		n, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, readFor(s)(k0))
		if err != nil || n != 1 {
			t.Fatalf("TakeNumber = %d, %v, want 1", n, err)
		}
		if err := a.SaveNumbers(t.Context(), []commitrequest.Save{{Mark: m0, Number: 1}}); err != nil {
			t.Fatalf("SaveNumbers: %v", err)
		}
		res, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 0, Want: 1},
		}, fresh, readFor(s))
		if err != nil {
			t.Fatalf("TakeNumbersIfMatch: %v", err)
		}
		if mismatch, ok := res.(commitrequest.CounterTakesMismatch); !ok || !slices.Equal(mismatch.Observed, []uint64{1}) {
			t.Fatalf("res = %#v, want CounterTakesMismatch{Observed: [1]} (taken, not reserved)", res)
		}
		retry, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 0, Want: 2},
		}, fresh, readFor(s))
		if _, ok := retry.(commitrequest.CounterTakesMatched); err != nil || !ok {
			t.Fatalf("retry TakeNumbersIfMatch = %#v, %v, want CounterTakesMatched", retry, err)
		}
	})

	t.Run("distinct keys exceeding MaxHeldCounters stay bounded and atomic", func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		const maxHeld = 2
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), MaxHeldCounters: maxHeld, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k0, k1, k2 := autoIncrementKey(t, 1), autoIncrementKey(t, 2), autoIncrementKey(t, 3)
		m0 := Mark{Key: k0, Prefix: []byte{8}, Value: commitrequest.Counter}
		m1 := Mark{Key: k1, Prefix: []byte{8}, Value: commitrequest.Counter}
		m2 := Mark{Key: k2, Prefix: []byte{8}, Value: commitrequest.Counter}
		read := as.readCounter

		// Partial mismatch appends nothing and mutates nothing.
		if _, err := a.TakeNumber(t.Context(), m1, 200, 0, fresh, read(t, k1)); err != nil {
			t.Fatal(err)
		}
		if _, err := a.TakeNumber(t.Context(), m1, 200, 0, fresh, read(t, k1)); err != nil {
			t.Fatal(err)
		}
		beforeEntries := j.count()
		res, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 104, Want: 105},
			{Mark: m1, Limit: 200, Floor: 0, Want: 1},
			{Mark: m2, Limit: 200, Floor: 0, Want: 1},
		}, fresh, func(key []byte) commitrequest.ReadCounter { return read(t, key) })
		if err != nil {
			t.Fatalf("overflow TakeNumbersIfMatch mismatch: %v", err)
		}
		if mismatch, ok := res.(commitrequest.CounterTakesMismatch); !ok || !slices.Equal(mismatch.Observed, []uint64{0, 2, 0}) {
			t.Fatalf("res = %#v, want CounterTakesMismatch{Observed: [0 2 0]}", res)
		}
		if j.count() != beforeEntries {
			t.Fatalf("mismatch appended to journal: got %d entries, want %d", j.count(), beforeEntries)
		}

		// All match flushes cleanly and keeps len(held) <= maxHeld.
		res, err = a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 104, Want: 105},
			{Mark: m1, Limit: 200, Floor: 0, Want: 3},
			{Mark: m2, Limit: 200, Floor: 0, Want: 1},
		}, fresh, func(key []byte) commitrequest.ReadCounter { return read(t, key) })
		if _, ok := res.(commitrequest.CounterTakesMatched); err != nil || !ok {
			t.Fatalf("overflow TakeNumbersIfMatch match = %#v, %v, want CounterTakesMatched", res, err)
		}
		a.counters.mu.Lock()
		held := len(a.counters.held)
		a.counters.mu.Unlock()
		if held > maxHeld {
			t.Fatalf("len(counters.held) = %d, want <= %d", held, maxHeld)
		}
		for _, tc := range []struct {
			mark Mark
			want uint64
		}{{m0, 106}, {m1, 4}, {m2, 2}} {
			if n, err := a.TakeNumber(t.Context(), tc.mark, 200, 0, fresh, read(t, tc.mark.Key)); err != nil || n != tc.want {
				t.Fatalf("TakeNumber after overflow match = %d, %v, want %d", n, err, tc.want)
			}
		}
	})

	t.Run("deleted counter fails with CounterDeleted without mutating", func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k0, k1 := autoIncrementKey(t, 1), autoIncrementKey(t, 2)
		m0, m1 := Mark{Key: k0, Prefix: []byte{8}, Value: commitrequest.Counter}, Mark{Key: k1, Prefix: []byte{8}, Value: commitrequest.Counter}
		s := &state{values: map[string]uint64{}}
		if _, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, readFor(s)(k0)); err != nil {
			t.Fatal(err)
		}
		delAns := commit(t, a, Request{Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: k1, Upper: append(slices.Clone(k1), 0)}}})
		_, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 10, Want: 11},
			{Mark: m1, Limit: 200, Floor: 0, Want: 1},
		}, delAns.LSN-1, readFor(s))
		if _, deleted := errors.AsType[commitrequest.CounterDeleted](err); !deleted {
			t.Fatalf("err = %v, want CounterDeleted", err)
		}
		if n, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, readFor(s)(k0)); err != nil || n != 2 {
			t.Fatalf("TakeNumber(k0) after CounterDeleted = %d, %v, want 2", n, err)
		}
	})

	t.Run("overflow deleted counter fails with CounterDeleted without mutating", func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), MaxHeldCounters: 2, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k0, k1, k2 := autoIncrementKey(t, 1), autoIncrementKey(t, 2), autoIncrementKey(t, 3)
		m0 := Mark{Key: k0, Prefix: []byte{8}, Value: commitrequest.Counter}
		m1 := Mark{Key: k1, Prefix: []byte{8}, Value: commitrequest.Counter}
		m2 := Mark{Key: k2, Prefix: []byte{8}, Value: commitrequest.Counter}
		s := &state{values: map[string]uint64{}}
		if _, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, readFor(s)(k0)); err != nil {
			t.Fatal(err)
		}
		delAns := commit(t, a, Request{Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: k1, Upper: append(slices.Clone(k1), 0)}}})
		beforeEntries := j.count()
		_, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 10, Want: 11},
			{Mark: m1, Limit: 200, Floor: 0, Want: 1},
			{Mark: m2, Limit: 200, Floor: 0, Want: 1},
		}, delAns.LSN-1, readFor(s))
		if d, deleted := errors.AsType[commitrequest.CounterDeleted](err); !deleted || d.Deleted != delAns.LSN {
			t.Fatalf("err = %v, want CounterDeleted{Deleted: %d}", err, delAns.LSN)
		}
		if j.count() != beforeEntries {
			t.Fatalf("deleted overflow appended to journal: got %d entries, want %d", j.count(), beforeEntries)
		}
		if n, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, readFor(s)(k0)); err != nil || n != 2 {
			t.Fatalf("TakeNumber(k0) after overflow CounterDeleted = %d, %v, want 2", n, err)
		}
	})

	t.Run("overflow full slot fails with CounterTakesFull without mutating", func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), MaxHeldCounters: 2, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k0, k1, k2 := autoIncrementKey(t, 1), autoIncrementKey(t, 2), autoIncrementKey(t, 3)
		m0 := Mark{Key: k0, Prefix: []byte{8}, Value: commitrequest.Counter}
		m1 := Mark{Key: k1, Prefix: []byte{8}, Value: commitrequest.Counter}
		m2 := Mark{Key: k2, Prefix: []byte{8}, Value: commitrequest.Counter}
		s := &state{values: map[string]uint64{}}
		if _, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, readFor(s)(k0)); err != nil {
			t.Fatal(err)
		}
		beforeEntries := j.count()
		res, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 10, Want: 11},
			{Mark: m1, Limit: 10, Floor: 10, Want: 11},
			{Mark: m2, Limit: 200, Floor: 0, Want: 1},
		}, fresh, readFor(s))
		if err != nil {
			t.Fatalf("overflow full TakeNumbersIfMatch: %v", err)
		}
		if full, ok := res.(commitrequest.CounterTakesFull); !ok || full.Index != 1 {
			t.Fatalf("res = %#v, want CounterTakesFull{Index: 1}", res)
		}
		if j.count() != beforeEntries {
			t.Fatalf("full overflow appended to journal: got %d entries, want %d", j.count(), beforeEntries)
		}
		if n, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, readFor(s)(k0)); err != nil || n != 2 {
			t.Fatalf("TakeNumber(k0) after overflow full = %d, %v, want 2", n, err)
		}
	})

	t.Run("overflow match raises floor to prevent stale duplicate", func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), MaxHeldCounters: 2, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k0, k1, k2 := autoIncrementKey(t, 1), autoIncrementKey(t, 2), autoIncrementKey(t, 3)
		m0 := Mark{Key: k0, Prefix: []byte{8}, Value: commitrequest.Counter}
		m1 := Mark{Key: k1, Prefix: []byte{8}, Value: commitrequest.Counter}
		m2 := Mark{Key: k2, Prefix: []byte{8}, Value: commitrequest.Counter}
		res, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 0, Want: 1},
			{Mark: m1, Limit: 200, Floor: 0, Want: 1},
			{Mark: m2, Limit: 200, Floor: 0, Want: 1},
		}, fresh, func(key []byte) commitrequest.ReadCounter { return as.readCounter(t, key) })
		if _, ok := res.(commitrequest.CounterTakesMatched); err != nil || !ok {
			t.Fatalf("overflow TakeNumbersIfMatch = %#v, %v, want CounterTakesMatched", res, err)
		}
		writeLSN := j.last
		var gotFrom []logentry.LSN
		lagging := func(from logentry.LSN) (uint64, logentry.LSN, error) {
			gotFrom = append(gotFrom, from)
			if from < writeLSN {
				return 0, from, nil
			}
			return as.readCounter(t, k0)(from)
		}
		n, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, lagging)
		if err != nil || n != 2 {
			t.Fatalf("TakeNumber(k0) after overflow write = %d, %v (from=%v), want 2", n, err, gotFrom)
		}
		if len(gotFrom) == 0 || gotFrom[0] < writeLSN {
			t.Fatalf("lagging reader asked from %v, want >= %d", gotFrom, writeLSN)
		}
	})

	t.Run("overflow stale preloaded counter is reread when floor advances", func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), MaxHeldCounters: 2, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k0, k1, k2 := autoIncrementKey(t, 1), autoIncrementKey(t, 2), autoIncrementKey(t, 3)
		k3, k4, k5 := autoIncrementKey(t, 4), autoIncrementKey(t, 5), autoIncrementKey(t, 6)
		m0 := Mark{Key: k0, Prefix: []byte{8}, Value: commitrequest.Counter}
		m1 := Mark{Key: k1, Prefix: []byte{8}, Value: commitrequest.Counter}
		m2 := Mark{Key: k2, Prefix: []byte{8}, Value: commitrequest.Counter}
		m3 := Mark{Key: k3, Prefix: []byte{8}, Value: commitrequest.Counter}
		m4 := Mark{Key: k4, Prefix: []byte{8}, Value: commitrequest.Counter}
		m5 := Mark{Key: k5, Prefix: []byte{8}, Value: commitrequest.Counter}
		if _, err := a.TakeNumber(t.Context(), m3, 200, 0, fresh, as.readCounter(t, k3)); err != nil {
			t.Fatal(err)
		}
		// k3 becomes clean at LSN 1 while cs.floor stays 0; k4 fills MaxHeldCounters.
		commit(t, a, Request{Marks: []Mark{m3}})
		if _, err := a.TakeNumber(t.Context(), m4, 200, 0, fresh, as.readCounter(t, k4)); err != nil {
			t.Fatal(err)
		}
		var k0From []logentry.LSN
		triggered := false
		read := func(key []byte) commitrequest.ReadCounter {
			return func(from logentry.LSN) (uint64, logentry.LSN, error) {
				switch string(key) {
				case string(k0):
					k0From = append(k0From, from)
					if from < 1 {
						return 0, 0, nil
					}
					return 5, from, nil
				case string(k2):
					if !triggered {
						triggered = true
						// Evicting clean k3 advances cs.floor to 1 after k0 was preloaded at 0.
						if _, err := a.TakeNumber(t.Context(), m5, 200, 0, fresh, as.readCounter(t, k5)); err != nil {
							return 0, 0, err
						}
					}
					return 0, from, nil
				default:
					return 0, from, nil
				}
			}
		}
		res, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 0, Want: 6},
			{Mark: m1, Limit: 200, Floor: 0, Want: 1},
			{Mark: m2, Limit: 200, Floor: 0, Want: 1},
		}, fresh, read)
		if err != nil {
			t.Fatalf("overflow stale reread TakeNumbersIfMatch: %v", err)
		}
		if !triggered {
			t.Fatal("expected read of k2 to advance floor")
		}
		if _, ok := res.(commitrequest.CounterTakesMatched); !ok {
			t.Fatalf("res = %#v, want CounterTakesMatched", res)
		}
		if !slices.Equal(k0From, []logentry.LSN{0, 1}) {
			t.Fatalf("k0 read from %v, want [0 1]", k0From)
		}
	})

	t.Run("held path discards stale read when floor advances during read", func(t *testing.T) {
		j := newJournal(0)
		as := &appliedState{j: j, kv: map[string][]byte{}}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: as.readChunk(t), MaxHeldCounters: 3, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		k0 := autoIncrementKey(t, 1)
		k2, k3, k4, k5 := autoIncrementKey(t, 2), autoIncrementKey(t, 3), autoIncrementKey(t, 4), autoIncrementKey(t, 5)
		m0 := Mark{Key: k0, Prefix: []byte{8}, Value: commitrequest.Counter}
		m2 := Mark{Key: k2, Prefix: []byte{8}, Value: commitrequest.Counter}
		m3 := Mark{Key: k3, Prefix: []byte{8}, Value: commitrequest.Counter}
		m4 := Mark{Key: k4, Prefix: []byte{8}, Value: commitrequest.Counter}
		m5 := Mark{Key: k5, Prefix: []byte{8}, Value: commitrequest.Counter}
		if _, err := a.TakeNumber(t.Context(), m2, 200, 0, fresh, as.readCounter(t, k2)); err != nil {
			t.Fatal(err)
		}
		if _, err := a.TakeNumber(t.Context(), m3, 200, 0, fresh, as.readCounter(t, k3)); err != nil {
			t.Fatal(err)
		}
		// k2 and k3 are clean at LSN 1 while cs.floor stays 0; room remains for m0 without eviction.
		commit(t, a, Request{Marks: []Mark{m2, m3}})
		var k0From []logentry.LSN
		triggered := false
		read := func(key []byte) commitrequest.ReadCounter {
			return func(from logentry.LSN) (uint64, logentry.LSN, error) {
				if string(key) != string(k0) {
					return as.readCounter(t, key)(from)
				}
				k0From = append(k0From, from)
				if !triggered {
					triggered = true
					// m4 fills MaxHeldCounters; m5 evicts clean k2 (advancing cs.floor to 1) while leaving clean k3.
					if _, err := a.TakeNumber(t.Context(), m4, 200, 0, fresh, as.readCounter(t, k4)); err != nil {
						return 0, 0, err
					}
					if _, err := a.TakeNumber(t.Context(), m5, 200, 0, fresh, as.readCounter(t, k5)); err != nil {
						return 0, 0, err
					}
					return 0, 0, nil
				}
				if from < 1 {
					return 0, 0, nil
				}
				return 5, from, nil
			}
		}
		res, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
			{Mark: m0, Limit: 200, Floor: 0, Want: 6},
		}, fresh, read)
		if err != nil {
			t.Fatalf("held floorcheck TakeNumbersIfMatch: %v", err)
		}
		if !triggered {
			t.Fatal("expected read of k0 to advance floor")
		}
		if _, ok := res.(commitrequest.CounterTakesMatched); !ok {
			t.Fatalf("res = %#v, want CounterTakesMatched", res)
		}
		if !slices.Equal(k0From, []logentry.LSN{0, 1}) {
			t.Fatalf("k0 read from %v, want [0 1]", k0From)
		}
		if n, err := a.TakeNumber(t.Context(), m0, 200, 0, fresh, read(k0)); err != nil || n != 7 {
			t.Fatalf("TakeNumber(k0) after held match = %d, %v, want 7", n, err)
		}
	})
}

func TestCounterRaisesDoNotGrowHeldCountersPastLimit(t *testing.T) {
	j := newJournal(0)
	s := &appliedState{j: j, kv: map[string][]byte{}}
	const maxHeld = 4
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: s.readChunk(t), MaxHeldCounters: maxHeld, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	for i := range uint64(200) {
		key := autoIncrementKey(t, i+1)
		mark := Mark{Key: key, Prefix: []byte{8}, Value: commitrequest.Counter}
		ans := commit(t, a, Request{
			Marks:         []Mark{mark},
			CounterRaises: []commitrequest.CounterRaise{{Key: key, Limit: 1000, Floor: i + 1}},
		})
		a.Release(ans.Ticket)
		a.counters.mu.Lock()
		held := len(a.counters.held)
		a.counters.mu.Unlock()
		if held > maxHeld {
			t.Fatalf("after raise commit %d: len(counters.held) = %d, want <= %d", i+1, held, maxHeld)
		}
	}
}
