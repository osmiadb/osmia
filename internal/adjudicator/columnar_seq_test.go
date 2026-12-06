package adjudicator

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// seqDay is the UTC day of the rows of the appends of the tests.
const seqDay int32 = 20_000

// seqKey returns the key of the counter of the sequence numbers of the table
// and the tenant, or of the table with no tenant column for "".
func seqKey(t testing.TB, table uint64, tenant string) []byte {
	t.Helper()
	kt := keyspace.NoTenant()
	if tenant != "" {
		kt = keyspace.ForTenant(tenant)
	}
	k, err := keyspace.ColumnarSeqKey(table, kt)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// columnarAppend returns an append of n rows to the table for the tenant,
// whose counter is at key.
func columnarAppend(key []byte, table uint64, tenant string, n int) commitrequest.ColumnarAppend {
	ts := make([]int64, n)
	rows := make([][]byte, n)
	for i := range n {
		ts[i] = int64(seqDay)*logentry.MicrosPerDay + int64(i)
		rows[i] = fmt.Appendf(nil, "row %d", i)
	}
	return commitrequest.ColumnarAppend{SeqKey: key, ColumnarAppend: logentry.ColumnarAppend{
		TableID:           table,
		PartitionDay:      seqDay,
		HasTenant:         tenant != "",
		Tenant:            tenant,
		TimeIndexColumnID: 1,
		Columns:           []logentry.ColumnarColumnSpec{{ColumnID: 1, Kind: uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)}},
		Timestamps:        ts,
		Rows:              rows,
	}}
}

// seqRange is the range of the sequence numbers of one append of an entry.
type seqRange struct {
	lsn   logentry.LSN
	first uint64
	n     uint64
}

// appendsOf returns the ranges of the appends of the entry at lsn by the
// tenant of each append, and the value that the entry wrote to each counter
// of the sequence numbers, by key.
func appendsOf(t *testing.T, j *journal, lsn logentry.LSN) (map[string][]seqRange, map[string]uint64) {
	t.Helper()
	ranges, counters := map[string][]seqRange{}, map[string]uint64{}
	for _, m := range j.entry(t, lsn).Mutations {
		switch m := m.(type) {
		case logentry.ColumnarAppend:
			ranges[m.Tenant] = append(ranges[m.Tenant], seqRange{lsn: lsn, first: m.FirstSeq, n: uint64(len(m.Rows))})
		case logentry.TablePut:
			if kind, ok := keys.KindOf(m.Key); !ok || kind != keys.ColumnarSeq {
				continue
			}
			v, err := decodeSeqCounter(m.Value)
			if err != nil {
				t.Fatalf("the entry at LSN %d wrote a counter that does not decode: %v", lsn, err)
			}
			counters[string(m.Key)] = v
		}
	}
	return ranges, counters
}

// storedSeq returns the value of the counter at key in the state after the
// last entry of the journal of cs.
func storedSeq(t *testing.T, cs *chunkStore, key []byte) uint64 {
	t.Helper()
	cs.mu.Lock()
	cs.applyLocked()
	raw := bytes.Clone(cs.chunks[string(key)])
	cs.mu.Unlock()
	v, err := decodeSeqCounter(raw)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// Concurrent appends to the counters of two tenants, each request with
// appends of a few days of the rows of one tenant, all commit with no
// conflict: an append reads nothing. In the order of the LSNs, and of the
// appends in each entry, the ranges of each counter follow each other with
// no gap and no overlap from the value that the state had, and each entry
// writes the counter with its last number.
func TestConcurrentColumnarAppendsGetContiguousSequenceNumbers(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read})
	tenants := []string{"t1", "t2"}
	keyOf := map[string][]byte{"t1": seqKey(t, 7, "t1"), "t2": seqKey(t, 7, "t2")}
	// The state holds the counter of t2, which the cache does not hold.
	cs.chunks[string(keyOf["t2"])] = encodeSeqCounter(100)

	const workers, steps = 8, 16
	calls := testworkers.Start(workers, func(id int) error {
		tenant := tenants[id%2]
		for step := range steps {
			key := keyOf[tenant]
			req := Request{Snapshot: 0, ColumnarAppends: []commitrequest.ColumnarAppend{
				columnarAppend(key, 7, tenant, 1+(id+step)%5),
				columnarAppend(key, 7, tenant, 1+step%3),
			}}
			ans, err := a.Commit(t.Context(), req)
			if err != nil {
				return fmt.Errorf("worker %d step %d: %w", id, step, err)
			}
			if ans.Kind != Committed {
				return fmt.Errorf("worker %d step %d got %+v, want Committed", id, step, ans)
			}
			a.Release(ans.LSN)
		}
		return nil
	})
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}

	next := map[string]uint64{"t1": 1, "t2": 101}
	for lsn := logentry.LSN(1); lsn <= j.last; lsn++ {
		ranges, counters := appendsOf(t, j, lsn)
		for tenant, rs := range ranges {
			for _, r := range rs {
				if r.first != next[tenant] {
					t.Fatalf("an append of %s at LSN %d has the numbers from %d, want %d", tenant, lsn, r.first, next[tenant])
				}
				next[tenant] += r.n
			}
			if got := counters[string(keyOf[tenant])]; got != next[tenant]-1 {
				t.Fatalf("the entry at LSN %d writes the counter of %s with %d, want its last number %d", lsn, tenant, got, next[tenant]-1)
			}
		}
	}
	if got := int(j.last); got != workers*steps {
		t.Fatalf("the journal has %d entries, want %d", got, workers*steps)
	}
	for _, tenant := range tenants {
		if got := storedSeq(t, cs, keyOf[tenant]); got != next[tenant]-1 {
			t.Errorf("the state holds the counter of %s at %d, want %d", tenant, got, next[tenant]-1)
		}
	}
}

// Two commits that read the same counter, which the cache does not hold,
// before either takes the token of serial, get numbers that do not overlap.
func TestConcurrentPreloadsOfACounterGiveNumbersThatDoNotOverlap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newJournal(0)
		cs := newChunkStore(j)
		key := seqKey(t, 3, "")
		cs.chunks[string(key)] = encodeSeqCounter(10)
		bothReading := make(chan struct{}, 2)
		release := make(chan struct{})
		cs.readHook = func(string, logentry.LSN) {
			bothReading <- struct{}{}
			<-release
		}
		a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read})
		answers := make(chan Answer, 2)
		for _, n := range []int{2, 3} {
			go func() {
				ans, err := a.Commit(t.Context(), Request{Snapshot: 0, ColumnarAppends: []commitrequest.ColumnarAppend{columnarAppend(key, 3, "", n)}})
				if err != nil {
					t.Errorf("Commit of %d rows: %v", n, err)
				}
				answers <- ans
			}()
		}
		<-bothReading
		<-bothReading
		cs.mu.Lock()
		cs.readHook = nil
		cs.mu.Unlock()
		close(release)
		for range 2 {
			if ans := <-answers; ans.Kind != Committed {
				t.Fatalf("got %+v, want Committed", ans)
			}
		}
		first, _ := appendsOf(t, j, 1)
		second, _ := appendsOf(t, j, 2)
		a1, a2 := first[""][0], second[""][0]
		if a1.first != 11 || a2.first != a1.first+a1.n {
			t.Fatalf("the appends got the numbers from %d (%d rows) and from %d, want from 11 and after the first", a1.first, a1.n, a2.first)
		}
		if got := storedSeq(t, cs, key); got != 15 {
			t.Fatalf("the state holds the counter at %d, want 15", got)
		}
	})
}

// TRUNCATE TABLE and the expiry of days keep the counter, and the next
// append continues its numbers. PURGE TENANT, which deletes the counter of a
// tenant, and DROP TABLE, which deletes the range of the counters of the
// table, start the numbers from 1 again, also for an append in the same
// entry as the delete. A range deletion of other keys does not drop the
// counter from the cache.
func TestDeletingACounterStartsItsNumbersAgainAndTruncateKeepsIt(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read})
	key := seqKey(t, 7, "t1")
	other := seqKey(t, 7, "t2")
	appendRows := func(n int, extra Request) seqRange {
		t.Helper()
		extra.Snapshot = j.last
		extra.ColumnarAppends = []commitrequest.ColumnarAppend{columnarAppend(key, 7, "t1", n)}
		ans := commit(t, a, extra)
		if ans.Kind != Committed {
			t.Fatalf("the append got %+v, want Committed", ans)
		}
		ranges, _ := appendsOf(t, j, ans.LSN)
		return ranges["t1"][0]
	}
	if r := appendRows(3, Request{}); r.first != 1 {
		t.Fatalf("the first append got the numbers from %d, want 1", r.first)
	}
	commit(t, a, Request{Snapshot: j.last, ColumnarAppends: []commitrequest.ColumnarAppend{columnarAppend(other, 7, "t2", 4)}})

	reads := cs.readCount()
	rows := keyspace.TableRowGroupSpan(7)
	for name, req := range map[string]Request{
		"TRUNCATE TABLE":  {ColumnarDeletes: []logentry.ColumnarDelete{{TableID: 7}}},
		"TRUNCATE for t1": {ColumnarDeletes: []logentry.ColumnarDelete{{TableID: 7, HasTenant: true, Tenant: "t1"}}},
		"the expiry of a day": {ExpireColumnarParts: []logentry.ExpireColumnarParts{{TableID: 7, Partitions: []logentry.ExpiredPartition{
			{PartitionDay: seqDay, MaxTimestamp: int64(seqDay) * logentry.MicrosPerDay},
		}}}},
		"a range deletion of rows": {Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: rows.Start, Upper: rows.End}}},
	} {
		req.Snapshot = j.last
		if ans := commit(t, a, req); ans.Kind != Committed {
			t.Fatalf("%s got %+v, want Committed", name, ans)
		}
	}
	if r := appendRows(2, Request{}); r.first != 4 {
		t.Fatalf("the append after TRUNCATE got the numbers from %d, want 4", r.first)
	}
	if got := cs.readCount(); got != reads {
		t.Fatalf("the appends after TRUNCATE read %d counters, want none: the cache keeps the counter", got-reads)
	}

	// PURGE TENANT deletes the counter of the tenant alone.
	purge := commit(t, a, Request{Snapshot: j.last, Mutations: []logentry.Mutation{logentry.TableDelete{Key: key}}, ColumnarDeletes: []logentry.ColumnarDelete{{TableID: 7, HasTenant: true, Tenant: "t1"}}})
	if r := appendRows(2, Request{}); r.first != 1 {
		t.Fatalf("the append after PURGE TENANT got the numbers from %d, want 1", r.first)
	}
	cs.mu.Lock()
	last := cs.reads[len(cs.reads)-1]
	cs.mu.Unlock()
	if last.key != string(key) || last.from < purge.LSN {
		t.Fatalf("the append after PURGE TENANT read %x from LSN %d, want the counter from LSN %d", last.key, last.from, purge.LSN)
	}
	commit(t, a, Request{Snapshot: j.last, ColumnarAppends: []commitrequest.ColumnarAppend{columnarAppend(other, 7, "t2", 1)}})
	if ranges, _ := appendsOf(t, j, j.last); ranges["t2"][0].first != 5 {
		t.Fatalf("the counter of t2 after PURGE TENANT of t1 gave %d, want 5", ranges["t2"][0].first)
	}

	// DROP TABLE deletes the range of the counters of the table, and an
	// append in the same entry gets the numbers from 1.
	group := keyspace.ColumnarSeqGroupSpan(7)
	drop := []logentry.Mutation{logentry.TableDeleteRange{Lower: group.Start, Upper: group.End}}
	if r := appendRows(5, Request{}); r.first != 3 {
		t.Fatalf("the append before DROP TABLE got the numbers from %d, want 3", r.first)
	}
	if r := appendRows(2, Request{Mutations: drop}); r.first != 1 {
		t.Fatalf("the append in the entry of the range deletion got the numbers from %d, want 1", r.first)
	}
	commit(t, a, Request{Snapshot: j.last, Mutations: drop})
	if r := appendRows(1, Request{}); r.first != 1 {
		t.Fatalf("the append after DROP TABLE got the numbers from %d, want 1", r.first)
	}
	if got := storedSeq(t, cs, other); got != 0 {
		t.Fatalf("the state holds the counter of t2 at %d after DROP TABLE, want none", got)
	}
}

// The cache holds at most maxSeqCounters counters. At the limit, it lets go
// of the counter that it used least recently, raises its floor, and reads
// the counter again from a state at the floor or after it, so the numbers of
// the counter continue.
func TestTheCacheOfTheCountersIsBoundedAndReadsAnEvictedCounterAgain(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read})
	if a.seqs.max != 1<<16 {
		t.Fatalf("the cache holds %d counters, want 65,536", a.seqs.max)
	}
	a.seqs.max = 2
	k1, k2, k3 := seqKey(t, 1, ""), seqKey(t, 2, ""), seqKey(t, 3, "")
	appendTo := func(key []byte, table uint64, n int) seqRange {
		t.Helper()
		ans := commit(t, a, Request{Snapshot: j.last, ColumnarAppends: []commitrequest.ColumnarAppend{columnarAppend(key, table, "", n)}})
		ranges, _ := appendsOf(t, j, ans.LSN)
		return ranges[""][0]
	}
	first := appendTo(k1, 1, 4)
	appendTo(k2, 2, 1)
	appendTo(k1, 1, 1) // k2 is now the least recently used.
	appendTo(k3, 3, 1)
	a.seqs.mu.Lock()
	_, has1 := a.seqs.entries[string(k1)]
	_, has2 := a.seqs.entries[string(k2)]
	_, has3 := a.seqs.entries[string(k3)]
	n, floor := len(a.seqs.entries), a.seqs.floor
	a.seqs.mu.Unlock()
	if n != 2 || !has1 || has2 || !has3 {
		t.Fatalf("the cache holds %d counters (k1 %v, k2 %v, k3 %v), want k1 and k3", n, has1, has2, has3)
	}
	if floor < first.lsn+1 {
		t.Fatalf("the floor of the cache is %d, want at least the LSN %d of the evicted counter", floor, first.lsn+1)
	}
	reads := cs.readCount()
	if r := appendTo(k2, 2, 3); r.first != 2 {
		t.Fatalf("the evicted counter gave the numbers from %d, want 2", r.first)
	}
	if got := cs.readCount() - reads; got != 1 {
		t.Fatalf("the append to the evicted counter read %d counters, want 1", got)
	}
	if r := appendTo(k1, 1, 1); r.first != 6 {
		t.Fatalf("k1 gave the numbers from %d, want 6", r.first)
	}
}

// The numbers of a counter end at the highest uint64. An append whose rows
// would pass it fails with VALUE_OUT_OF_RANGE, also when an earlier append of
// the same request takes the numbers up to the limit, and the Journal takes
// no entry.
func TestAnAppendPastTheHighestSequenceNumberFails(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read})
	key := seqKey(t, 9, "t1")
	cs.chunks[string(key)] = encodeSeqCounter(math.MaxUint64 - 3)

	_, err := a.Commit(t.Context(), Request{ColumnarAppends: []commitrequest.ColumnarAppend{
		columnarAppend(key, 9, "t1", 2),
		columnarAppend(key, 9, "t1", 2),
	}})
	wantReason(t, "two appends past the limit", err, reasons.ValueOutOfRange)
	if got := j.count(); got != 0 {
		t.Fatalf("the journal took %d entries, want none", got)
	}

	ans := commit(t, a, Request{ColumnarAppends: []commitrequest.ColumnarAppend{columnarAppend(key, 9, "t1", 3)}})
	ranges, counters := appendsOf(t, j, ans.LSN)
	if r := ranges["t1"][0]; r.first != math.MaxUint64-2 || counters[string(key)] != math.MaxUint64 {
		t.Fatalf("the append up to the limit got the numbers from %d and the counter %d, want from %d up to the highest uint64", r.first, counters[string(key)], uint64(math.MaxUint64-2))
	}
	_, err = a.Commit(t.Context(), Request{Snapshot: ans.LSN, ColumnarAppends: []commitrequest.ColumnarAppend{columnarAppend(key, 9, "t1", 1)}})
	wantReason(t, "an append after the limit", err, reasons.ValueOutOfRange)
	if got := j.count(); got != 1 {
		t.Fatalf("the journal took %d entries, want 1", got)
	}
}

// The entry of a request has its mutations, the deletions, the expiries, and
// then the appends with their numbers and the writes of their counters. An
// append keeps the rows of the request: the Adjudicator does not copy them.
// A request whose Journal append fails leaves the cache as it was, so the
// next request gets the same numbers.
func TestTheEntryOfAnAppendHasTheColumnarMutationsInOrder(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read})
	key := seqKey(t, 4, "")
	ap := columnarAppend(key, 4, "", 2)
	req := Request{
		Mutations:       puts("row"),
		ColumnarDeletes: []logentry.ColumnarDelete{{TableID: 4}},
		ExpireColumnarParts: []logentry.ExpireColumnarParts{{TableID: 4, Partitions: []logentry.ExpiredPartition{
			{PartitionDay: seqDay - 1, MaxTimestamp: int64(seqDay)*logentry.MicrosPerDay - 1},
		}}},
		ColumnarAppends: []commitrequest.ColumnarAppend{ap},
	}
	if out := columnarMutations(req, seqs{first: []uint64{1}, updates: []seqUpdate{{key: key, highest: 2}}}); &out[2].(logentry.ColumnarAppend).Rows[0][0] != &ap.Rows[0][0] {
		t.Fatal("the append of the entry has a copy of the rows of the request")
	}

	j.appendErr = errors.New("the disk failed")
	if _, err := a.Commit(t.Context(), req); err == nil {
		t.Fatal("a commit that the journal failed got no error")
	}
	j.appendErr = nil
	ans := commit(t, a, req)
	ms := j.entry(t, ans.LSN).Mutations
	if len(ms) != 5 {
		t.Fatalf("the entry has %d mutations, want 5: %+v", len(ms), ms)
	}
	if _, ok := ms[0].(logentry.TablePut); !ok {
		t.Errorf("mutation 0 is %T, want the TablePut of the request", ms[0])
	}
	if _, ok := ms[1].(logentry.ColumnarDelete); !ok {
		t.Errorf("mutation 1 is %T, want ColumnarDelete", ms[1])
	}
	if _, ok := ms[2].(logentry.ExpireColumnarParts); !ok {
		t.Errorf("mutation 2 is %T, want ExpireColumnarParts", ms[2])
	}
	if got, ok := ms[3].(logentry.ColumnarAppend); !ok || got.FirstSeq != 1 || !bytes.Equal(got.Rows[1], ap.Rows[1]) {
		t.Errorf("mutation 3 is %+v, want the append from the number 1 after the failed commit", ms[3])
	}
	if put, ok := ms[4].(logentry.TablePut); !ok || !bytes.Equal(put.Key, key) {
		t.Errorf("mutation 4 is %+v, want the write of the counter", ms[4])
	} else if v, err := decodeSeqCounter(put.Value); err != nil || v != 2 {
		t.Errorf("the entry writes the counter %d, %v, want 2", v, err)
	}
}

// An append with a key of another kind, an append when the Adjudicator has no
// reader, and an append that EncodeEntry refuses get an error and no entry.
// A run alone gives the numbers as a commit does.
func TestColumnarAppendsAreCheckedAndARunAloneGivesTheirNumbers(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ReadChunk: cs.read})
	key := seqKey(t, 4, "t1")
	rowCounter, err := keyspace.RowIdCounterKey(4, keyspace.ForTenant("t1"))
	if err != nil {
		t.Fatal(err)
	}
	noRows := columnarAppend(key, 4, "t1", 1)
	noRows.Rows = nil
	for name, c := range map[string]struct {
		a   *Adjudicator
		app commitrequest.ColumnarAppend
	}{
		"a key of another kind": {a, columnarAppend(rowCounter, 4, "t1", 1)},
		"no reader":             {Start(Config{Journal: j, Clock: fixedClock{}}), columnarAppend(key, 4, "t1", 1)},
		"an append with no row": {a, noRows},
	} {
		if _, err := c.a.Commit(t.Context(), Request{ColumnarAppends: []commitrequest.ColumnarAppend{c.app}}); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if got := j.count(); got != 0 {
		t.Fatalf("the journal took %d entries, want none", got)
	}

	alone, err := a.Alone(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ans, err := alone.Commit(t.Context(), Request{Snapshot: alone.LSN(), ColumnarAppends: []commitrequest.ColumnarAppend{columnarAppend(key, 4, "t1", 2)}})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("Alone.Commit = %+v, %v", ans, err)
	}
	if ranges, _ := appendsOf(t, j, ans.LSN); ranges["t1"][0].first != 1 {
		t.Fatalf("the append of the run alone got the numbers from %d, want 1", ranges["t1"][0].first)
	}
	if ans := commit(t, a, Request{Snapshot: ans.LSN, ColumnarAppends: []commitrequest.ColumnarAppend{columnarAppend(key, 4, "t1", 1)}}); ans.Kind != Committed {
		t.Fatalf("the append after the run alone got %+v", ans)
	} else if ranges, _ := appendsOf(t, j, ans.LSN); ranges["t1"][0].first != 3 {
		t.Fatalf("the append after the run alone got the numbers from %d, want 3", ranges["t1"][0].first)
	}
}
