package ledger

import (
	"context"
	"crypto/sha256"
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

func putCommit(t *testing.T, store objstore.Store, ownDB byte, hist backupfmt.HistoryRef, seq backupfmt.CommitSeq, prev opt.Val[backupfmt.CommitID], cut backupfmt.UnixNanos, restorable bool, bases backupfmt.CommitBases) Commit {
	t.Helper()
	pidRaw := make([]byte, backupfmt.ProcessIDSize)
	pidRaw[0] = 1
	pid, err := backupfmt.ProcessIDFromBytes(pidRaw)
	if err != nil {
		t.Fatal(err)
	}
	nonceRaw := make([]byte, backupfmt.CommitNonceSize)
	nonceRaw[0] = byte(hist.Index)
	nonceRaw[1] = byte(seq)
	nonce, err := backupfmt.CommitNonceFromBytes(nonceRaw)
	if err != nil {
		t.Fatal(err)
	}
	c := backupfmt.Commit{
		Place:            backupfmt.Place{History: hist.Index, Seq: seq},
		PreviousCommitID: prev,
		BootSeq:          1,
		BootID:           pid,
		CutTime:          cut,
		Restorable:       restorable,
		Bases:            bases,
		Nonce:            nonce,
	}
	payload, err := backupfmt.EncodeCommit(c)
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(dbID(t, ownDB), payload)
	if err != nil {
		t.Fatal(err)
	}
	key, err := backupfmt.CommitKey(hist, seq)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutExclusive(t.Context(), key, env); err != nil {
		t.Fatal(err)
	}
	return Commit{Commit: c, ID: backupfmt.CommitIDOf(payload)}
}

type oracleCommit struct {
	place      backupfmt.Place
	cut        backupfmt.UnixNanos
	restorable bool
}

type oracleSegment struct {
	commits []oracleCommit
	toTime  opt.Val[backupfmt.UnixNanos]
}

// linearSearch is the simple reference scan over segments (newest first).
func linearSearch(segs []oracleSegment, t backupfmt.UnixNanos) (backupfmt.Place, backupfmt.UnixNanos, bool) {
	for i, s := range segs {
		if to, ok := s.toTime.Get(); ok {
			t = min(t, to)
		}
		if len(s.commits) == 0 {
			continue
		}
		if s.commits[0].cut > t && i+1 < len(segs) {
			continue
		}
		for _, c := range s.commits {
			if c.cut >= t {
				return c.place, t, true
			}
		}
		return backupfmt.Place{}, 0, false
	}
	return backupfmt.Place{}, 0, false
}

// TestSearchOracle compares History.Search against linearSearch across every
// time around every cut, with holes, a floor, zero/negative ToTime, and zero,
// one, and two takeovers built by hand.
func TestSearchOracle(t *testing.T) {
	sum := sha256.Sum256([]byte("manifest"))

	type segSpec struct {
		logIdx  backupfmt.LogIndex
		num     ids.HistoryNumber
		hid     byte
		cuts    []backupfmt.UnixNanos
		rest    []bool
		toTime  opt.Val[backupfmt.UnixNanos]
		closedS backupfmt.CommitSeq // 0 means none closed in this segment
	}

	buildAndCheck := func(t *testing.T, specs []segSpec, floor opt.Val[backupfmt.Floor]) {
		t.Helper()
		store := objstore.NewMem()
		var lastHist backupfmt.HistoryRef
		var lastID backupfmt.CommitID
		var oracleSegs []oracleSegment
		var allTimes []backupfmt.UnixNanos

		for i, sp := range specs {
			dh := identity(t, 1, sp.num, sp.hid)
			hist := backupfmt.HistoryRef{Index: sp.logIdx, ID: dh.HistoryID()}
			var cut opt.Val[backupfmt.Cut]
			if i > 0 {
				cut = opt.Some(backupfmt.Cut{
					History:  lastHist,
					Seq:      backupfmt.CommitSeq(len(specs[i-1].cuts)),
					CommitID: lastID,
					ToTime:   mustGet(t, specs[i-1].toTime),
				})
				allTimes = append(allTimes, mustGet(t, specs[i-1].toTime)-1, mustGet(t, specs[i-1].toTime), mustGet(t, specs[i-1].toTime)+1)
			}
			var itemFloor opt.Val[backupfmt.Floor]
			if i == len(specs)-1 {
				itemFloor = floor
			}
			writeItem(t, store, sp.logIdx, backupfmt.StartItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, byte(sp.logIdx)),
				WrittenAt: backupfmt.UnixNanos(sp.logIdx * 10), Identity: dh, Current: hist,
				Cut: cut, Floor: itemFloor,
			})
			var prev opt.Val[backupfmt.CommitID]
			var oc []oracleCommit
			manifestKey, err := backupfmt.FileKey(hist, 1, "meta", 1, sum)
			if err != nil {
				t.Fatal(err)
			}
			for j, ct := range sp.cuts {
				seq := backupfmt.CommitSeq(j + 1)
				var bases backupfmt.CommitBases = backupfmt.BasesAt{Seq: 1}
				if seq == 1 {
					bases = backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
						ShardID: "meta", CheckpointLSN: 1, CutTime: ct, Manifest: manifestKey,
						WalFrom: backupfmt.Place{History: sp.logIdx, Seq: 1}, TakenAt: ct,
					}}}}
				}
				c := putCommit(t, store, 1, hist, seq, prev, ct, sp.rest[j], bases)
				prev = opt.Some(c.ID)
				lastID = c.ID
				allTimes = append(allTimes, ct-1, ct, ct+1)
				if sp.closedS == 0 || seq >= sp.closedS {
					oc = append(oc, oracleCommit{place: c.Commit.Place, cut: ct, restorable: sp.rest[j]})
				}
			}
			lastHist = hist
			oracleSegs = append([]oracleSegment{{commits: oc, toTime: sp.toTime}}, oracleSegs...)
		}

		// Delete closed commits below floor so Search cannot read them.
		if fl, ok := floor.Get(); ok {
			for _, sp := range specs {
				if sp.logIdx < fl.Closed.History {
					dh := identity(t, 1, sp.num, sp.hid)
					hist := backupfmt.HistoryRef{Index: sp.logIdx, ID: dh.HistoryID()}
					for j := range sp.cuts {
						k, err := backupfmt.CommitKey(hist, backupfmt.CommitSeq(j+1))
						if err != nil {
							t.Fatal(err)
						}
						if err := store.Delete(t.Context(), k); err != nil {
							t.Fatal(err)
						}
					}
					oracleSegs = dropOracleHistory(oracleSegs, sp.logIdx)
				} else if sp.logIdx == fl.Closed.History {
					dh := identity(t, 1, sp.num, sp.hid)
					hist := backupfmt.HistoryRef{Index: sp.logIdx, ID: dh.HistoryID()}
					for seq := backupfmt.CommitSeq(1); seq < fl.Closed.Seq; seq++ {
						k, err := backupfmt.CommitKey(hist, seq)
						if err != nil {
							t.Fatal(err)
						}
						if err := store.Delete(t.Context(), k); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
		}

		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		for _, qt := range allTimes {
			gotAt, gotOK, err := h.Search(t.Context(), qt)
			if err != nil {
				t.Fatalf("Search(%d): %v", qt, err)
			}
			wantPlace, wantTime, wantOK := linearSearch(oracleSegs, qt)
			if gotOK != wantOK {
				t.Fatalf("Search(%d) ok = %t, want %t", qt, gotOK, wantOK)
			}
			if gotOK && (gotAt.Commit.Commit.Place != wantPlace || gotAt.Time != wantTime) {
				t.Fatalf("Search(%d) = (%v, t=%d), want (%v, t=%d)", qt, gotAt.Commit.Commit.Place, gotAt.Time, wantPlace, wantTime)
			}
		}
	}

	t.Run("zero_takeovers_with_holes_and_floor", func(t *testing.T) {
		buildAndCheck(t, []segSpec{{
			logIdx: 1, num: 1, hid: 1,
			cuts:    []backupfmt.UnixNanos{10, 20, 20, 30, 40, 50},
			rest:    []bool{false, true, false, false, true, true},
			closedS: 2,
		}}, opt.Some(backupfmt.Floor{
			Closed: backupfmt.Place{History: 1, Seq: 2}, Oldest: backupfmt.Place{History: 1, Seq: 2}, OldestTime: 20,
		}))
	})

	t.Run("one_takeover_clamping_to_time", func(t *testing.T) {
		buildAndCheck(t, []segSpec{
			{logIdx: 1, num: 1, hid: 1, cuts: []backupfmt.UnixNanos{10, 20, 30, 40}, rest: []bool{true, false, true, true}, toTime: opt.Some(backupfmt.UnixNanos(35))},
			{logIdx: 2, num: 2, hid: 2, cuts: []backupfmt.UnixNanos{60, 70, 80}, rest: []bool{false, true, true}},
		}, opt.None[backupfmt.Floor]())
	})

	t.Run("two_takeovers_with_floor_and_zero_totime", func(t *testing.T) {
		buildAndCheck(t, []segSpec{
			{logIdx: 1, num: 1, hid: 1, cuts: []backupfmt.UnixNanos{-20, -10, 0}, rest: []bool{true, true, true}, toTime: opt.Some(backupfmt.UnixNanos(0))},
			{logIdx: 2, num: 2, hid: 2, cuts: []backupfmt.UnixNanos{10, 20, 30}, rest: []bool{false, true, true}, toTime: opt.Some(backupfmt.UnixNanos(25)), closedS: 2},
			{logIdx: 3, num: 3, hid: 3, cuts: []backupfmt.UnixNanos{50, 60}, rest: []bool{true, true}},
		}, opt.Some(backupfmt.Floor{
			Closed: backupfmt.Place{History: 2, Seq: 2}, Oldest: backupfmt.Place{History: 2, Seq: 2}, OldestTime: 20,
		}))
	})
}

func dropOracleHistory(segs []oracleSegment, idx backupfmt.LogIndex) []oracleSegment {
	var out []oracleSegment
	for _, s := range segs {
		if len(s.commits) > 0 && s.commits[0].place.History == idx {
			continue
		}
		out = append(out, s)
	}
	return out
}

func mustGet[T any](t *testing.T, v opt.Val[T]) T {
	t.Helper()
	got, ok := v.Get()
	if !ok {
		t.Fatal("expected opt.Some")
	}
	return got
}

func TestLastOf(t *testing.T) {
	for _, n := range []uint64{0, 1, 2, 3, 7, 8, 1000, 100_000, 604_800} {
		s := &numbers{n: n}
		got, err := lastOf(t.Context(), s, 0, func(i uint64) (backupfmt.ObjectKey, error) {
			return backupfmt.ItemKey(backupfmt.LogIndex(i))
		})
		if err != nil || got != n {
			t.Errorf("lastOf(%d) = %d (%v), want %d", n, got, err, n)
		}
		if s.reads > 42 {
			t.Errorf("lastOf(%d) made %d reads, want <= 42", n, s.reads)
		}
	}
	// Overflow boundary check near math.MaxUint64.
	s := &highNumbers{minMissing: math.MaxUint64 - 2}
	got, err := lastOf(t.Context(), s, math.MaxUint64-5, func(i uint64) (backupfmt.ObjectKey, error) {
		return backupfmt.ItemKey(backupfmt.LogIndex(i))
	})
	if err != nil || got != math.MaxUint64-3 {
		t.Errorf("lastOf near MaxUint64 = %d (%v), want %d", got, err, uint64(math.MaxUint64-3))
	}
}

type numbers struct {
	objstore.Reader
	n     uint64
	reads int
}

func (s *numbers) GetRange(_ context.Context, key backupfmt.ObjectKey, _, _ int64) ([]byte, error) {
	s.reads++
	if i, _ := backupfmt.ItemIndex(key); uint64(i) > s.n {
		return nil, objstore.ErrNotFound
	}
	return nil, nil
}

type highNumbers struct {
	objstore.Reader
	minMissing uint64
}

func (s *highNumbers) GetRange(_ context.Context, key backupfmt.ObjectKey, _, _ int64) ([]byte, error) {
	if i, _ := backupfmt.ItemIndex(key); uint64(i) >= s.minMissing {
		return nil, objstore.ErrNotFound
	}
	return nil, nil
}

func TestHistoryOldestRestorableStateAndRange(t *testing.T) {
	store := objstore.NewMem()
	dh1 := identity(t, 1, 1, 1)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	writeItem(t, store, 1, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
	})
	sum := sha256.Sum256([]byte("m"))
	mKey, err := backupfmt.FileKey(h1, 1, "meta", 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	st1 := backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
		ShardID: "meta", CheckpointLSN: 1, CutTime: 10, Manifest: mKey, WalFrom: backupfmt.Place{History: 1, Seq: 1}, TakenAt: 10,
	}}}
	c1 := putCommit(t, store, 1, h1, 1, opt.None[backupfmt.CommitID](), 10, false, backupfmt.NewBases{State: st1})
	c2 := putCommit(t, store, 1, h1, 2, opt.Some(c1.ID), 20, true, backupfmt.BasesAt{Seq: 1})
	c3 := putCommit(t, store, 1, h1, 3, opt.Some(c2.ID), 30, true, backupfmt.BasesAt{Seq: 1})

	h, err := ReadHistory(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	oldest, ok, err := h.Oldest(t.Context())
	if err != nil || !ok || oldest.Commit.Commit.Place != c2.Commit.Place {
		t.Fatalf("Oldest = %+v, %t, %v; want commit 2", oldest, ok, err)
	}
	state, err := h.EndState(t.Context(), 0)
	if err != nil || len(state.Bases) != 1 || state.Bases[0].Manifest != mKey {
		t.Fatalf("EndState = %+v, %v", state, err)
	}
	var seqs []backupfmt.CommitSeq
	if err := h.Range(t.Context(), 1, At{Segment: 0, Commit: c3}, func(_ backupfmt.HistoryRef, c Commit) error {
		seqs = append(seqs, c.Commit.Place.Seq)
		return nil
	}); err != nil {
		t.Fatalf("Range: %v", err)
	}
	if len(seqs) != 3 || seqs[0] != 1 || seqs[2] != 3 {
		t.Fatalf("Range seqs = %v, want [1 2 3]", seqs)
	}
	// Mismatched final commit ID must fail.
	badTarget := c3
	badTarget.ID = c2.ID
	if err := h.Range(t.Context(), 1, At{Segment: 0, Commit: badTarget}, func(backupfmt.HistoryRef, Commit) error { return nil }); err == nil {
		t.Error("Range accepted changed final commit ID")
	}
	// Broken PreviousCommitID chain must fail.
	key2, err := backupfmt.CommitKey(h1, 2)
	if err != nil {
		t.Fatal(err)
	}
	badC2 := c2.Commit
	badC2.PreviousCommitID = opt.Some(c2.ID)
	payload, err := backupfmt.EncodeCommit(badC2)
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(dbID(t, 1), payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), key2, env); err != nil {
		t.Fatal(err)
	}
	if err := h.Range(t.Context(), 1, At{Segment: 0, Commit: c3}, func(backupfmt.HistoryRef, Commit) error { return nil }); err == nil {
		t.Error("Range accepted broken PreviousCommitID link")
	}
}

func TestSearchEmptySegmentAndRange(t *testing.T) {
	store := objstore.NewMem()
	dh1 := identity(t, 1, 1, 1)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	writeItem(t, store, 1, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
	})
	h, err := ReadHistory(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := h.Search(t.Context(), 10); err != nil || ok {
		t.Fatalf("Search on empty history = %t, %v; want false, nil", ok, err)
	}
	if _, err := h.Head(t.Context()); err == nil {
		t.Error("Head on empty history succeeded")
	}
	if _, ok, err := h.Oldest(t.Context()); err != nil || ok {
		t.Fatalf("Oldest on empty history = %t, %v; want false, nil", ok, err)
	}
}
