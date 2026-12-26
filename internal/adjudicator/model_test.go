package adjudicator

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// The types and the values of the commit requests, under shorter names for
// the tests.
type (
	Request = commitrequest.Request
	Answer  = commitrequest.Answer
	Range   = commitrequest.Range
	Mark    = commitrequest.Mark
)

const (
	Committed       = commitrequest.Committed
	Aborted         = commitrequest.Aborted
	BuildAgain      = commitrequest.BuildAgain
	Unknown         = commitrequest.Unknown
	Conflict        = commitrequest.Conflict
	HistoryLimit    = commitrequest.HistoryLimit
	BeforeFloor     = commitrequest.BeforeFloor
	HighestObjectID = commitrequest.HighestObjectID
)

// Point is commitrequest.Point.
var Point = commitrequest.Point

// t0 is the time of the clock of the tests.
var t0 = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)

// fixedClock is a clock that stays at t0.
type fixedClock struct{}

func (fixedClock) Now() time.Time { return t0 }

// journal is a Journal in memory. It gives the LSNs after the LSN that it
// starts at, keeps the bytes of each entry, and commits each entry at once.
type journal struct {
	mu      sync.Mutex
	last    logentry.LSN
	entries map[logentry.LSN][]byte
	// appendErr is the error of each Append, and waitErr the error of each
	// WaitCommitted, when they are not nil.
	appendErr, waitErr error
	// block makes WaitCommitted wait until its context ends.
	block bool
	// hold, when it is not nil, makes Append wait until it closes.
	hold chan struct{}
}

func newJournal(last logentry.LSN) *journal {
	return &journal{last: last, entries: map[logentry.LSN][]byte{}}
}

// journalTerm is the term of the tickets of the journal.
const journalTerm logentry.Term = 3

func (j *journal) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	if j.hold != nil {
		<-j.hold
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if j.appendErr != nil {
		return nil, j.appendErr
	}
	j.last++
	j.entries[j.last] = bytes.Clone(data)
	return logentry.Accepted{Ticket: logentry.NewTicket(journalTerm, j.last)}, nil
}

func (j *journal) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	j.mu.Lock()
	_, took := j.entries[ticket.LSN()]
	err, block := j.waitErr, j.block
	j.mu.Unlock()
	if ticket.Term() != journalTerm || !took {
		return fmt.Errorf("the journal of the test took no entry with the ticket of LSN %d in term %d", ticket.LSN(), ticket.Term())
	}
	if block {
		<-ctx.Done()
		return ctx.Err()
	}
	return err
}

// entry returns the entry that the journal took at lsn.
func (j *journal) entry(t *testing.T, lsn logentry.LSN) logentry.Entry {
	t.Helper()
	j.mu.Lock()
	data, ok := j.entries[lsn]
	j.mu.Unlock()
	if !ok {
		t.Fatalf("the journal took no entry at LSN %d", lsn)
	}
	e, err := logentry.DecodeEntry(lsn, data)
	if err != nil {
		t.Fatalf("decode the entry at LSN %d: %v", lsn, err)
	}
	return e
}

// count returns the number of the entries that the journal took.
func (j *journal) count() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.entries)
}

// commit sends req to a, and fails the test on an error.
func commit(t *testing.T, a *Adjudicator, req Request) Answer {
	t.Helper()
	ans, err := a.Commit(t.Context(), req)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if ans.Kind == Committed && ans.LSN != 0 {
		a.Release(ans.Ticket)
	}
	return ans
}

// points returns the point range of each key.
func points(keys ...string) []Range {
	rs := make([]Range, len(keys))
	for i, k := range keys {
		rs[i] = Point([]byte(k))
	}
	return rs
}

// puts returns a TablePut of each key, with the key as its value.
func puts(keys ...string) []logentry.Mutation {
	ms := make([]logentry.Mutation, len(keys))
	for i, k := range keys {
		ms[i] = logentry.TablePut{Key: []byte(k), Value: []byte(k)}
	}
	return ms
}

// write returns the request that writes keys on the state at snapshot, and
// reads nothing.
func write(snapshot logentry.LSN, keys ...string) Request {
	return Request{Snapshot: snapshot, Writes: points(keys...), Mutations: puts(keys...), BaseCatalogVersion: ids.CatalogVersion(snapshot)}
}

// modelEntry is an entry that the model knows: its LSN, and the ranges that
// it wrote.
type modelEntry struct {
	lsn    logentry.LSN
	writes []Range
}

// overlap reports whether the ranges a and b hold a key in common. It does
// not sort or index: it compares the ends of the two ranges.
func overlap(a, b Range) bool {
	if empty(keyRangeOf(a)) || empty(keyRangeOf(b)) {
		return false
	}
	return (b.Upper == nil || bytes.Compare(a.Lower, b.Upper) < 0) && (a.Upper == nil || bytes.Compare(b.Lower, a.Upper) < 0)
}

// conflicts reports whether an entry of log after snapshot wrote into a range
// of reads. This is the rule of the serial order: a transaction that read on
// the state at snapshot reads the same at the end of log, when no later
// entry wrote into what it read.
func conflicts(log []modelEntry, snapshot logentry.LSN, reads []Range) bool {
	_, ok := firstConflict(log, snapshot, reads)
	return ok
}

// firstConflict returns the index in reads of the first read that an entry
// of log after snapshot wrote into, and false when no entry did.
func firstConflict(log []modelEntry, snapshot logentry.LSN, reads []Range) (int, bool) {
	for i, r := range reads {
		for _, e := range log {
			if e.lsn <= snapshot {
				continue
			}
			for _, w := range e.writes {
				if overlap(w, r) {
					return i, true
				}
			}
		}
	}
	return 0, false
}

// sequences returns every sequence of up to n items of items.
func sequences[T any](items []T, n int) [][]T {
	seqs := [][]T{nil}
	last := [][]T{nil}
	for range n {
		var next [][]T
		for _, s := range last {
			for _, it := range items {
				next = append(next, append(append([]T(nil), s...), it))
			}
		}
		seqs = append(seqs, next...)
		last = next
	}
	return seqs
}

// A leader of an earlier term appended some entries. The new leader holds a
// prefix of them in its log: the entries that can still commit. The entries
// after that prefix never commit. The entries of the prefix commit with the
// first entry of the new term, so every entry of an earlier term that commits
// is at the floor or before it. And the reads of the new term start at the
// floor or after it.
//
// The specification of the earlier rule added to the history the entries of
// the earlier term that the new leader applied after it became the leader.
// The test runs every such case on a small set of keys. For each snapshot of
// the term and each set of reads, the answer of the Adjudicator, whose
// history starts empty, is the answer of the serial order over every
// committed entry, and the answer of the earlier rule. So the earlier rule
// adds nothing. A request before the floor that reads a key aborts, so the
// floor misses no conflict either, and a request that reads nothing commits.
func TestTheFloorMakesTheEntriesOfAnEarlierTermUnnecessary(t *testing.T) {
	writeSets := [][]string{{"a"}, {"b"}, {"a", "b"}}
	readSets := [][]string{nil, {"a"}, {"b"}, {"a", "b"}}
	cases := 0
	for _, old := range sequences(writeSets, 3) {
		// The new leader holds the entries 1 to m of the earlier term.
		for m := range len(old) + 1 {
			var earlier []modelEntry
			for i, w := range old[:m] {
				earlier = append(earlier, modelEntry{lsn: logentry.LSN(i + 1), writes: points(w...)})
			}
			// The new leader had applied the entries up to applied when
			// it became the leader.
			for applied := range m + 1 {
				for _, term := range sequences(writeSets, 2) {
					floor := logentry.LSN(m)
					j := newJournal(floor)
					a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: floor})
					log := append([]modelEntry(nil), earlier...)
					for _, w := range term {
						ans := commit(t, a, write(j.last, w...))
						if ans.Kind != Committed {
							t.Fatalf("a request with no read got %+v, want Committed", ans)
						}
						log = append(log, modelEntry{lsn: ans.LSN, writes: points(w...)})
					}
					// The earlier rule keeps the entries after applied.
					earlierRule := log[applied:]
					for s := range j.last + 1 {
						for _, r := range readSets {
							cases++
							reads := points(r...)
							ans := commit(t, a, Request{Snapshot: s, Reads: reads})
							got := ans.Kind == Aborted
							serial := conflicts(log, s, reads)
							what := fmt.Sprintf("earlier entries %v, %d of them in the log of the new leader, %d applied, entries of the term %v, snapshot %d, reads %v", old, m, applied, term, s, r)
							if s < floor && len(reads) > 0 {
								if ans.Kind != Aborted || ans.Reason != BeforeFloor {
									t.Fatalf("%s: got %+v, want an abort before the floor", what, ans)
								}
								continue
							}
							if got != serial {
								t.Fatalf("%s: aborted is %t, and the serial order says %t", what, got, serial)
							}
							if rule := conflicts(earlierRule, s, reads); rule != serial {
								t.Fatalf("%s: the earlier rule says %t, and the serial order says %t", what, rule, serial)
							}
						}
					}
				}
			}
		}
	}
	t.Logf("checked %d requests", cases)
}

// model is the rules of the Adjudicator, written to be read and not to be
// fast: it keeps every entry, and checks the reads of a request against
// each write range of each later entry.
type model struct {
	log      []modelEntry
	floor    logentry.LSN
	appended logentry.LSN
	// kept is what the budget of the history keeps.
	kept    budgetModel
	catalog logentry.LSN
	highest uint64
}

// budgetModel is the rule of the budget of the history, written to be read:
// each range counts once, in the last entry that wrote it. An entry that
// wrote a range twice counts it once. An entry whose ranges later entries
// all wrote again counts nothing, and its drop moves no limit. The history
// drops its oldest entries while its ranges have more bytes than max, and
// limited is the last entry that it dropped with a range. An entry with more
// bytes than max, counted with each range as many times as it wrote it,
// drops every entry, itself too.
type budgetModel struct {
	max     int64
	size    int64
	limited logentry.LSN
	// owner gives the entry that counts each range, by the key of the
	// range.
	owner map[string]logentry.LSN
	// entries are the entries that count a range, oldest first.
	entries []budgetEntry
}

type budgetEntry struct {
	lsn  logentry.LSN
	size int64
	live int
}

// rangeKey names the range r in budgetModel.owner.
func rangeKey(r Range) string { return fmt.Sprintf("%q %q %t", r.Lower, r.Upper, r.Upper == nil) }

// add adds the entry at lsn, which wrote writes.
func (m *budgetModel) add(lsn logentry.LSN, writes []Range) {
	if m.owner == nil {
		m.owner = map[string]logentry.LSN{}
	}
	var total int64
	for _, w := range writes {
		if !empty(keyRangeOf(w)) {
			total += rangeBytes(w)
		}
	}
	if total > m.max {
		m.owner, m.entries, m.size, m.limited = map[string]logentry.LSN{}, nil, 0, lsn
		return
	}
	e := budgetEntry{lsn: lsn}
	for _, w := range writes {
		if empty(keyRangeOf(w)) {
			continue
		}
		k, n := rangeKey(w), rangeBytes(w)
		if prev, ok := m.owner[k]; ok {
			if prev == lsn {
				continue
			}
			i := slices.IndexFunc(m.entries, func(o budgetEntry) bool { return o.lsn == prev })
			m.entries[i].size -= n
			m.entries[i].live--
			m.size -= n
		}
		m.owner[k] = lsn
		e.size += n
		e.live++
	}
	if e.live > 0 {
		m.entries = append(m.entries, e)
		m.size += e.size
	}
	if m.size > m.max && len(m.entries) > 0 {
		m.evictToBudget()
	}
}

func (m *budgetModel) evictToBudget() {
	for m.size > m.max && len(m.entries) > 0 {
		old := m.entries[0]
		m.entries = m.entries[1:]
		if old.live == 0 {
			continue
		}
		m.size -= old.size
		m.limited = max(m.limited, old.lsn)
		maps.DeleteFunc(m.owner, func(_ string, o logentry.LSN) bool { return o == old.lsn })
	}
}

// addPendingAndApply models RecordPending (which retains the deduplicated
// pending entry alongside conflict entries under the combined budget without
// superseding conflict yet) followed by AddApplied (which moves it into
// conflict where matching ranges supersede older applied writes).
func (m *budgetModel) addPendingAndApply(lsn logentry.LSN, writes []Range) {
	if m.owner == nil {
		m.owner = map[string]logentry.LSN{}
	}
	seen := map[string]bool{}
	var dedup []Range
	var pendingSize int64
	for _, w := range writes {
		if empty(keyRangeOf(w)) {
			continue
		}
		k := rangeKey(w)
		if seen[k] {
			continue
		}
		seen[k] = true
		dedup = append(dedup, w)
		pendingSize += rangeBytes(w)
	}
	if pendingSize == 0 {
		return
	}
	for m.size+pendingSize > m.max && len(m.entries) > 0 {
		old := m.entries[0]
		m.entries = m.entries[1:]
		if old.live == 0 {
			continue
		}
		m.size -= old.size
		m.limited = max(m.limited, old.lsn)
		maps.DeleteFunc(m.owner, func(_ string, o logentry.LSN) bool { return o == old.lsn })
	}
	if pendingSize > m.max {
		m.limited = max(m.limited, lsn)
		return
	}
	m.add(lsn, dedup)
}

// liveEntries returns the number of the entries that count a range.
func (m *budgetModel) liveEntries() int {
	n := 0
	for _, e := range m.entries {
		if e.live > 0 {
			n++
		}
	}
	return n
}

// rangeBytes returns the bytes that r counts: the key of a point, and both
// ends of another range.
func rangeBytes(r Range) int64 {
	if r.Upper != nil && bytes.Equal(r.Upper, append(bytes.Clone(r.Lower), 0)) {
		return int64(len(r.Lower))
	}
	return int64(len(r.Lower) + len(r.Upper))
}

// decide returns the answer of the model to req, and the mutations of its
// entry when it commits one.
func (m *model) decide(req Request) (Answer, []logentry.Mutation) {
	switch {
	case len(req.Reads) == 0:
	case req.Snapshot < m.floor:
		return Answer{Kind: Aborted, Reason: BeforeFloor, LSN: m.appended}, nil
	case req.Snapshot < m.kept.limited:
		return Answer{Kind: Aborted, Reason: HistoryLimit, LSN: m.appended}, nil
	}
	if read, ok := firstConflict(m.log, req.Snapshot, req.Reads); ok {
		return Answer{Kind: Aborted, Reason: Conflict, LSN: m.appended, Read: read}, nil
	}
	switch {
	case len(req.Mutations) == 0 && len(req.Marks) == 0:
		return Answer{Kind: Committed}, nil
	case logentry.LSN(req.BaseCatalogVersion) < m.catalog:
		return Answer{Kind: BuildAgain, Catalog: m.catalog}, nil
	}
	m.appended++
	lsn := m.appended
	mutations := append([]logentry.Mutation(nil), req.Mutations...)
	for _, mk := range req.Marks {
		value := appendUvarint(bytes.Clone(mk.Prefix), m.highest)
		mutations = append(mutations, logentry.TablePut{Key: mk.Key, Value: value})
	}
	m.log = append(m.log, modelEntry{lsn: lsn, writes: req.Writes})
	m.kept.addPendingAndApply(lsn, req.Writes)
	if req.CatalogChange.IsSome() {
		m.catalog = lsn
	}
	return Answer{
		Kind:       Committed,
		LSN:        lsn,
		Ticket:     logentry.NewTicket(journalTerm, lsn),
		CommitTime: t0,
		CommitPos:  opt.Some(commitrequest.CommitPos{LSN: lsn, RefLSN: req.SharedSnapshot, CatalogVersion: ids.CatalogVersion(m.catalog)}),
	}, mutations
}

// appendUvarint appends v to b in the varint encoding of unsigned
// integers: seven bits in each byte, the lowest first, with the high bit set
// on each byte except the last.
func appendUvarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

// randomRange returns a range over the keys "", "a", "b", "c", and "d": a
// point, a range with an end, a range with no end, or an empty range.
func randomRange(r *rand.Rand) Range {
	keys := []string{"", "a", "b", "c", "d"}
	lower := []byte(keys[r.IntN(len(keys))])
	switch r.IntN(4) {
	case 0:
		return Range{Lower: lower}
	case 1, 2:
		return Point(lower)
	}
	return Range{Lower: lower, Upper: []byte(keys[r.IntN(len(keys))])}
}

// randomRanges returns up to n random ranges.
func randomRanges(r *rand.Rand, n int) []Range {
	rs := make([]Range, r.IntN(n+1))
	for i := range rs {
		rs[i] = randomRange(r)
	}
	return rs
}

// The test sends many random requests, and gives object IDs between them.
// Each answer, and each entry that the Journal takes, is the one of the
// model. The budget of the history is small, so the history drops entries.
func TestTheAdjudicatorDecidesAsTheModel(t *testing.T) {
	// seen counts the answers of each kind and reason, so that the test
	// fails when the random requests miss one of them.
	seen := map[string]int{}
	for seed := range uint64(20) {
		r := rand.New(rand.NewPCG(seed, 7))
		floor := logentry.LSN(r.IntN(3))
		j := newJournal(floor)
		a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: floor, ObjectIDs: 10})
		const budget = 6
		a.hist.setMax(budget)
		m := &model{floor: floor, appended: floor, kept: budgetModel{max: budget}, highest: 10}
		for i := range 300 {
			if r.IntN(5) == 0 {
				id, err := a.NewObjectID()
				if err != nil {
					t.Fatalf("NewObjectID: %v", err)
				}
				m.highest++
				if id != m.highest {
					t.Fatalf("seed %d, step %d: NewObjectID gave %d, want %d", seed, i, id, m.highest)
				}
				continue
			}
			low := max(int(floor)-1, 0)
			req := Request{Snapshot: logentry.LSN(low + r.IntN(int(m.appended)-low+1)), Reads: randomRanges(r, 3)}
			if r.IntN(3) > 0 {
				req.Writes = randomRanges(r, 3)
				req.Mutations = puts("w")
				if r.IntN(3) == 0 {
					req.Marks = []Mark{{Key: []byte("counter"), Prefix: []byte{8}, Value: HighestObjectID}}
				}
				if r.IntN(4) == 0 {
					req.CatalogChange = opt.Some(commitrequest.CatalogChange{})
				}
				req.BaseCatalogVersion = ids.CatalogVersion(req.Snapshot)
			}
			want, mutations := m.decide(req)
			got := commit(t, a, req)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("seed %d, step %d: the request %+v got %+v, want %+v", seed, i, req, got, want)
			}
			seen[fmt.Sprintf("kind %d, reason %d, entry %t", got.Kind, got.Reason, got.LSN != 0 && got.Kind == Committed)]++
			if got.Kind == Committed && got.LSN != 0 {
				e := j.entry(t, got.LSN)
				if !reflect.DeepEqual(e.Mutations, mutations) {
					t.Fatalf("seed %d, step %d: the entry has the mutations %v, want %v", seed, i, e.Mutations, mutations)
				}
				if !e.LeaderTime.Equal(t0) {
					t.Fatalf("seed %d, step %d: the entry has the leader time %s, want %s", seed, i, e.LeaderTime, t0)
				}
				a.hist.AddApplied(got.Ticket, req.Writes)
			}
			if a.hist.Size() != m.kept.size {
				t.Fatalf("seed %d, step %d: the history has %d bytes, want %d", seed, i, a.hist.Size(), m.kept.size)
			}
		}
	}
	for _, want := range []Answer{{Kind: Committed, LSN: 1}, {Kind: Committed}, {Kind: Aborted, Reason: Conflict}, {Kind: Aborted, Reason: HistoryLimit}, {Kind: Aborted, Reason: BeforeFloor}, {Kind: BuildAgain}} {
		key := fmt.Sprintf("kind %d, reason %d, entry %t", want.Kind, want.Reason, want.LSN != 0)
		if seen[key] == 0 {
			t.Errorf("no request got the answer of %s; the answers were %v", key, seen)
		}
	}
}

// TestCommitHistoryMatchesReferenceModelAcrossDeepTrees compares history
// directly against a simple ground-truth slice model across multi-level
// B-Trees, mixing point writes, hot-key overwrites across multiple LSNs,
// DeleteRange spans, unbounded upper ranges, exact adjacent boundaries, empty
// ranges, and FIFO eviction cycles.
func TestCommitHistoryMatchesReferenceModelAcrossDeepTrees(t *testing.T) {
	// Build a deterministic key pool with adjacent prefixes and hot keys.
	const numKeys = 180
	keyPool := make([][]byte, numKeys)
	keyPool[0] = nil
	for i := 1; i < numKeys; i++ {
		keyPool[i] = fmt.Appendf(nil, "k%03d", i)
	}
	hotKeys := [][]byte{[]byte("k010"), []byte("k050"), []byte("k100")}

	genRange := func(r *rand.Rand) Range {
		switch r.IntN(10) {
		case 0, 1:
			// Hot point key to force overwrites across LSNs.
			return Point(hotKeys[r.IntN(len(hotKeys))])
		case 2, 3, 4:
			// General point key across wide key space.
			return Point(keyPool[r.IntN(len(keyPool))])
		case 5, 6:
			// Bounded span (including adjacent and wide DeleteRange-like spans).
			lo := keyPool[r.IntN(len(keyPool))]
			hi := keyPool[r.IntN(len(keyPool))]
			return Range{Lower: lo, Upper: hi}
		case 7:
			// Adjacent boundary span [k_i, k_{i+1}) or [k_i, k_i\x00\x00).
			i := r.IntN(len(keyPool) - 1)
			return Range{Lower: keyPool[i], Upper: keyPool[i+1]}
		case 8:
			// Unbounded upper range (Upper == nil).
			return Range{Lower: keyPool[r.IntN(len(keyPool))]}
		default:
			// Hot DeleteRange span overwritten across LSNs.
			return Range{Lower: []byte("k040"), Upper: []byte("k060")}
		}
	}

	type refEntry struct {
		lsn    logentry.LSN
		writes []Range
	}

	var seenConflictFirst, seenConflictLater, seenClean, seenLimit, seenFloor int
	var maxPoints, maxSpans int

	for _, cfg := range []struct {
		seed   uint64
		budget int64
		steps  int
	}{
		{seed: 1, budget: 80, steps: 600},
		{seed: 2, budget: 600, steps: 1000},
		{seed: 3, budget: 2400, steps: 1400},
	} {
		r := rand.New(rand.NewPCG(cfg.seed, 761))
		floor := logentry.LSN(r.IntN(4))
		h := NewCommitHistoryWithBudget(floor, cfg.budget)
		var ref []refEntry
		kept := budgetModel{max: cfg.budget}
		lsn := floor

		for step := range cfg.steps {
			// Commit a new entry with 0..6 write ranges (sometimes with duplicates).
			nw := r.IntN(7)
			writes := make([]Range, nw)
			for i := range nw {
				if i > 0 && r.IntN(5) == 0 {
					writes[i] = writes[i-1]
				} else {
					writes[i] = genRange(r)
				}
			}
			lsn++
			h.Add(lsn, writes)

			ref = append(ref, refEntry{lsn: lsn, writes: writes})
			kept.add(lsn, writes)
			refLimited := kept.limited

			if h.Size() != kept.size || h.conflict.limited != refLimited || h.conflict.count-h.conflict.dead != kept.liveEntries() {
				t.Fatalf("seed %d step %d: history=(size=%d limited=%d live entries=%d), ref=(%d, %d, %d)",
					cfg.seed, step, h.Size(), h.conflict.limited, h.conflict.count-h.conflict.dead, kept.size, refLimited, kept.liveEntries())
			}
			maxPoints = max(maxPoints, h.conflict.points.count)
			maxSpans = max(maxSpans, h.conflict.spans.count)

			// Check 4 random validation queries against the ground-truth slice model.
			for range 4 {
				low := max(int(floor)-1, 0)
				snap := logentry.LSN(low + r.IntN(int(lsn)-low+2))
				nr := r.IntN(6)
				reads := make([]Range, nr)
				for i := range nr {
					reads[i] = genRange(r)
				}

				gotReason, gotRead, gotAbort := h.CheckConflict(floor, snap, reads)
				var wantReason commitrequest.Reason
				var wantRead int
				var wantAbort bool
				switch {
				case nr == 0:
				case snap < floor:
					wantReason, wantAbort = BeforeFloor, true
				case snap < refLimited:
					wantReason, wantAbort = HistoryLimit, true
				default:
					for ri, rd := range reads {
						if empty(keyRangeOf(rd)) {
							continue
						}
						for _, e := range ref {
							if e.lsn <= snap {
								continue
							}
							for _, w := range e.writes {
								if overlap(w, rd) {
									wantReason, wantRead, wantAbort = Conflict, ri, true
									break
								}
							}
							if wantAbort {
								break
							}
						}
						if wantAbort {
							break
						}
					}
				}

				if gotAbort != wantAbort || gotReason != wantReason || gotRead != wantRead {
					t.Fatalf("seed %d step %d snap %d reads %+v: got (%d, %d, %t), want (%d, %d, %t)",
						cfg.seed, step, snap, reads, gotReason, gotRead, gotAbort, wantReason, wantRead, wantAbort)
				}
				switch {
				case !gotAbort:
					seenClean++
				case gotReason == BeforeFloor:
					seenFloor++
				case gotReason == HistoryLimit:
					seenLimit++
				case gotReason == Conflict && gotRead == 0:
					seenConflictFirst++
				case gotReason == Conflict && gotRead > 0:
					seenConflictLater++
				}
			}

			if step%100 == 0 || step == cfg.steps-1 {
				verifyTreeInvariants(t, &h.conflict.points)
				verifyTreeInvariants(t, &h.conflict.spans)
			}
		}
	}

	if seenClean == 0 || seenFloor == 0 || seenLimit == 0 || seenConflictFirst == 0 || seenConflictLater == 0 {
		t.Fatalf("missing outcome coverage: clean=%d floor=%d limit=%d conflict0=%d conflictLater=%d",
			seenClean, seenFloor, seenLimit, seenConflictFirst, seenConflictLater)
	}
	if maxPoints <= treeMaxItems || maxSpans <= treeMaxItems {
		t.Fatalf("trees did not exceed single node: maxPoints=%d maxSpans=%d (treeMaxItems=%d)",
			maxPoints, maxSpans, treeMaxItems)
	}
	t.Logf("max tree sizes: points=%d spans=%d; outcomes: clean=%d floor=%d limit=%d conflict0=%d conflictLater=%d",
		maxPoints, maxSpans, seenClean, seenFloor, seenLimit, seenConflictFirst, seenConflictLater)
}
