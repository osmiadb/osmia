package ledger

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

func putCommit(t *testing.T, store objstore.Store, ownDB byte, destID backupfmt.DestinationID, hist backupfmt.HistoryRef, seq backupfmt.CommitSeq, prev opt.Val[backupfmt.CommitID], cut backupfmt.UnixNanos, restorable bool, bases backupfmt.CommitBases) Commit {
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
		Version:          backupfmt.CommitVersion,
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
	key, err := backupfmt.CommitKey(destID, hist, seq)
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
		destID := backupfmt.DestinationIDOf(itemID(t, byte(specs[0].logIdx)))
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
				Cut: cut,
			})
			if fl, ok := itemFloor.Get(); ok {
				writeItem(t, store, sp.logIdx+1, backupfmt.CloseItem{
					Version: backupfmt.LogItemVersion, ID: itemID(t, byte(sp.logIdx+100)),
					WrittenAt: backupfmt.UnixNanos(sp.logIdx*10 + 1), Identity: dh, Current: hist,
					Floor: fl, Retention: 10,
				})
			}
			var prev opt.Val[backupfmt.CommitID]
			var oc []oracleCommit
			manifestKey, err := backupfmt.FileKey(destID, hist, 1, "meta", 1, sum)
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
				c := putCommit(t, store, 1, destID, hist, seq, prev, ct, sp.rest[j], bases)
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
						k, err := backupfmt.CommitKey(destID, hist, backupfmt.CommitSeq(j+1))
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
						k, err := backupfmt.CommitKey(destID, hist, seq)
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
			Closed: backupfmt.Place{History: 1, Seq: 2}, Oldest: backupfmt.Place{History: 1, Seq: 2}, OldestTime: 11,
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
			{logIdx: 1, num: 1, hid: 1, cuts: []backupfmt.UnixNanos{-20, -10, 0}, rest: []bool{true, true, true}, toTime: opt.Some(backupfmt.UnixNanos(0)), closedS: 2},
			{logIdx: 2, num: 2, hid: 2, cuts: []backupfmt.UnixNanos{10, 20, 30}, rest: []bool{false, true, true}, toTime: opt.Some(backupfmt.UnixNanos(25))},
			{logIdx: 3, num: 3, hid: 3, cuts: []backupfmt.UnixNanos{50, 60}, rest: []bool{true, true}},
		}, opt.Some(backupfmt.Floor{
			Closed: backupfmt.Place{History: 1, Seq: 2}, Oldest: backupfmt.Place{History: 1, Seq: 2}, OldestTime: -19,
		}))
	})

	t.Run("two_takeovers_prunes_closed_parent", func(t *testing.T) {
		buildAndCheck(t, []segSpec{
			{logIdx: 1, num: 1, hid: 1, cuts: []backupfmt.UnixNanos{-20, -10, 0}, rest: []bool{true, true, true}, toTime: opt.Some(backupfmt.UnixNanos(0))},
			{logIdx: 2, num: 2, hid: 2, cuts: []backupfmt.UnixNanos{10, 20, 30}, rest: []bool{false, true, true}, toTime: opt.Some(backupfmt.UnixNanos(25)), closedS: 2},
			{logIdx: 3, num: 3, hid: 3, cuts: []backupfmt.UnixNanos{50, 60}, rest: []bool{true, true}},
		}, opt.Some(backupfmt.Floor{
			Closed: backupfmt.Place{History: 2, Seq: 2}, Oldest: backupfmt.Place{History: 2, Seq: 2}, OldestTime: 11,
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
	dest := backupfmt.DestinationIDOf(itemID(t, 1))
	for _, n := range []uint64{0, 1, 2, 3, 7, 8, 1000, 100_000, 604_800} {
		s := &numbers{n: n}
		got, err := lastOf(t.Context(), s, 0, func(i uint64) (backupfmt.ObjectKey, error) {
			return backupfmt.ItemKey(backupfmt.LogIndex(i), dest)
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
		return backupfmt.ItemKey(backupfmt.LogIndex(i), dest)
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
	if lk, _ := backupfmt.ParseLogItemKey(key); uint64(lk.Index) > s.n {
		return nil, objstore.ErrNotFound
	}
	return nil, nil
}

type highNumbers struct {
	objstore.Reader
	minMissing uint64
}

func (s *highNumbers) GetRange(_ context.Context, key backupfmt.ObjectKey, _, _ int64) ([]byte, error) {
	if lk, _ := backupfmt.ParseLogItemKey(key); uint64(lk.Index) >= s.minMissing {
		return nil, objstore.ErrNotFound
	}
	return nil, nil
}

func TestHistoryOldestRestorableStateAndRange(t *testing.T) {
	store := objstore.NewMem()
	dh1 := identity(t, 1, 1, 1)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	destID := backupfmt.DestinationIDOf(itemID(t, 1))
	writeItem(t, store, 1, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
	})
	sum := sha256.Sum256([]byte("m"))
	mKey, err := backupfmt.FileKey(destID, h1, 1, "meta", 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	st1 := backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
		ShardID: "meta", CheckpointLSN: 1, CutTime: 10, Manifest: mKey, WalFrom: backupfmt.Place{History: 1, Seq: 1}, TakenAt: 10,
	}}}
	c1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 10, false, backupfmt.NewBases{State: st1})
	c2 := putCommit(t, store, 1, destID, h1, 2, opt.Some(c1.ID), 20, true, backupfmt.BasesAt{Seq: 1})
	c3 := putCommit(t, store, 1, destID, h1, 3, opt.Some(c2.ID), 30, true, backupfmt.BasesAt{Seq: 1})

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
	key2, err := backupfmt.CommitKey(destID, h1, 2)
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

func TestFindEnforcesSegmentBounds(t *testing.T) {
	t.Run("rejects_commit_after_cut", func(t *testing.T) {
		store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		l := mustOpen(t, store, d, own)
		commit(t, l, 1)
		writeTakeover(t, store, own, identity(t, 1, 2, 2), 1)
		commit(t, l, 2)
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Find(t.Context(), backupfmt.Place{History: 1, Seq: 2}); err != nil {
			t.Fatalf("Find at cut commit failed: %v", err)
		}
		if at, err := h.Find(t.Context(), backupfmt.Place{History: 1, Seq: 3}); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("Find after cut returned %v, %v; want ErrNotFound", at.Commit.Commit.Place, err)
		}
	})

	t.Run("rejects_commit_before_first_open", func(t *testing.T) {
		store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		l := mustOpen(t, store, d, own)
		commit(t, l, 1)
		commit(t, l, 2)
		fl := backupfmt.Floor{
			Closed:     backupfmt.Place{History: 1, Seq: 2},
			Oldest:     backupfmt.Place{History: 1, Seq: 2},
			OldestTime: 1,
		}
		if err := l.Close(t.Context(), now, fl, 10); err != nil {
			t.Fatal(err)
		}
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		if at, err := h.Find(t.Context(), backupfmt.Place{History: 1, Seq: 1}); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("Find before First returned %v, %v; want ErrNotFound", at.Commit.Commit.Place, err)
		}
		if _, err := h.Find(t.Context(), backupfmt.Place{History: 1, Seq: 2}); err != nil {
			t.Fatalf("Find at First failed: %v", err)
		}
	})
}

func TestHistoryNextAcrossTakeoverAndEmptySegments(t *testing.T) {
	t.Run("skips_empty_newer_segment", func(t *testing.T) {
		store := objstore.NewMem()
		dh1 := identity(t, 1, 1, 1)
		dh2 := identity(t, 1, 2, 2)
		h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
		h2 := backupfmt.HistoryRef{Index: 2, ID: dh2.HistoryID()}
		destID := backupfmt.DestinationIDOf(itemID(t, 1))
		writeItem(t, store, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
		})
		c1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 10, false, backupfmt.NoBases{})
		c2 := putCommit(t, store, 1, destID, h1, 2, opt.Some(c1.ID), 20, false, backupfmt.NoBases{})
		writeItem(t, store, 2, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh2, Current: h2,
			Cut: opt.Some(backupfmt.Cut{History: h1, Seq: 2, CommitID: c2.ID, ToTime: 20}),
		})
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.LoadAll(t.Context()); err != nil {
			t.Fatal(err)
		}
		got, ok, err := h.Next(t.Context(), At{Segment: 1, Commit: c2})
		if err != nil || ok {
			t.Fatalf("Next into empty newer segment = (%+v, %t, %v), want (At{}, false, nil)", got, ok, err)
		}
	})

	t.Run("skips_middle_empty_segment_to_nonempty", func(t *testing.T) {
		store := objstore.NewMem()
		dh1 := identity(t, 1, 1, 1)
		dh2 := identity(t, 1, 2, 2)
		dh3 := identity(t, 1, 3, 3)
		h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
		h2 := backupfmt.HistoryRef{Index: 2, ID: dh2.HistoryID()}
		h3 := backupfmt.HistoryRef{Index: 3, ID: dh3.HistoryID()}
		destID := backupfmt.DestinationIDOf(itemID(t, 1))
		writeItem(t, store, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
		})
		c1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 10, false, backupfmt.NoBases{})
		c2 := putCommit(t, store, 1, destID, h1, 2, opt.Some(c1.ID), 20, false, backupfmt.NoBases{})
		writeItem(t, store, 2, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh2, Current: h2,
			Cut: opt.Some(backupfmt.Cut{History: h1, Seq: 2, CommitID: c2.ID, ToTime: 20}),
		})
		writeItem(t, store, 3, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 3), WrittenAt: 3, Identity: dh3, Current: h3,
			Floor: opt.Some(backupfmt.Floor{
				Closed: backupfmt.Place{History: 3, Seq: 1}, Oldest: backupfmt.Place{History: 3, Seq: 1}, OldestTime: 30,
			}),
		})
		c3 := putCommit(t, store, 1, destID, h3, 1, opt.None[backupfmt.CommitID](), 30, false, backupfmt.NoBases{})
		h := &History{
			store:       store,
			Destination: destID,
			Segments: []Segment{
				{History: h3, First: 1, End: 1},
				{History: h2, First: 1, End: 0},
				{History: h1, First: 1, End: 2},
			},
		}
		got, ok, err := h.Next(t.Context(), At{Segment: 2, Commit: c2})
		if err != nil || !ok || got.Segment != 0 || got.Commit.ID != c3.ID {
			t.Fatalf("Next across empty middle segment = (seg=%d, id=%v, ok=%t, err=%v), want (0, %v, true, nil)", got.Segment, got.Commit.ID, ok, err, c3.ID)
		}
	})

	t.Run("steps_to_first_open_not_first_plus_one", func(t *testing.T) {
		store := objstore.NewMem()
		dh1 := identity(t, 1, 1, 1)
		dh2 := identity(t, 1, 2, 2)
		h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
		h2 := backupfmt.HistoryRef{Index: 2, ID: dh2.HistoryID()}
		destID := backupfmt.DestinationIDOf(itemID(t, 1))
		writeItem(t, store, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
		})
		c1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 10, false, backupfmt.NoBases{})
		writeItem(t, store, 2, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh2, Current: h2,
			Cut: opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: c1.ID, ToTime: 10}),
		})
		h2c1 := putCommit(t, store, 1, destID, h2, 1, opt.None[backupfmt.CommitID](), 20, false, backupfmt.NoBases{})
		putCommit(t, store, 1, destID, h2, 2, opt.Some(h2c1.ID), 30, false, backupfmt.NoBases{})
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.LoadAll(t.Context()); err != nil {
			t.Fatal(err)
		}
		got, ok, err := h.Next(t.Context(), At{Segment: 1, Commit: c1})
		if err != nil || !ok || got.Segment != 0 || got.Commit.ID != h2c1.ID {
			t.Fatalf("Next across takeover = (seg=%d, place=%v, ok=%t, err=%v), want (0, %v, true, nil)", got.Segment, got.Commit.Commit.Place, ok, err, h2c1.Commit.Place)
		}
	})
}

type moveOnReadStore struct {
	objstore.Reader
	target backupfmt.ObjectKey
	hook   func()
}

func (m *moveOnReadStore) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if key == m.target && m.hook != nil {
		h := m.hook
		m.hook = nil
		h()
	}
	return m.Reader.Get(ctx, key)
}

func TestReadHistoryRetriesWhenLogMoves(t *testing.T) {
	store := objstore.NewMem()
	dh1 := identity(t, 1, 1, 1)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	destID := backupfmt.DestinationIDOf(itemID(t, 1))
	writeItem(t, store, 1, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
	})
	putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 10, false, backupfmt.NoBases{})
	key2, err := backupfmt.ItemKey(2, backupfmt.DestinationIDOf(itemID(t, 1)))
	if err != nil {
		t.Fatal(err)
	}
	wrapped := &moveOnReadStore{
		Reader: store,
		target: key2,
		hook: func() {
			p := backupfmt.Place{History: 1, Seq: 1}
			writeItem(t, store, 2, backupfmt.CloseItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh1, Current: h1,
				Floor: backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 10}, Retention: 100,
			})
		},
	}
	h, err := ReadHistory(t.Context(), wrapped)
	if err != nil {
		t.Fatal(err)
	}
	if h.Index != 2 {
		t.Fatalf("ReadHistory returned log index %d, want 2 after concurrent move", h.Index)
	}
}

func TestHistoryOldestUsesFloorOldest(t *testing.T) {
	store := objstore.NewMem()
	dh1 := identity(t, 1, 1, 1)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	fl := backupfmt.Floor{
		Closed:     backupfmt.Place{History: 1, Seq: 1},
		Oldest:     backupfmt.Place{History: 1, Seq: 2},
		OldestTime: 20,
	}
	writeItem(t, store, 1, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
	})
	destID := backupfmt.DestinationIDOf(itemID(t, 1))
	writeItem(t, store, 2, backupfmt.CloseItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh1, Current: h1,
		Floor: fl, Retention: 10,
	})
	c1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 10, false, backupfmt.NoBases{})
	c2 := putCommit(t, store, 1, destID, h1, 2, opt.Some(c1.ID), 20, false, backupfmt.NoBases{})
	h, err := ReadHistory(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	oldest, ok, err := h.Oldest(t.Context())
	if err != nil || !ok || oldest.Commit.Commit.Place != c2.Commit.Place {
		t.Fatalf("Oldest = (%v, %t, %v), want %v", oldest.Commit.Commit.Place, ok, err, c2.Commit.Place)
	}
}

func TestReadCommitRejectsWrongPlaceAndWALHistory(t *testing.T) {
	store := objstore.NewMem()
	dh1 := identity(t, 1, 1, 1)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	h1Other := backupfmt.HistoryRef{Index: 1, ID: historyID(t, 9)}
	pidRaw := make([]byte, backupfmt.ProcessIDSize)
	pidRaw[0] = 1
	pid, err := backupfmt.ProcessIDFromBytes(pidRaw)
	if err != nil {
		t.Fatal(err)
	}
	nonceRaw := make([]byte, backupfmt.CommitNonceSize)
	nonceRaw[0] = 1
	nonce, err := backupfmt.CommitNonceFromBytes(nonceRaw)
	if err != nil {
		t.Fatal(err)
	}
	destA := backupfmt.DestinationIDOf(itemID(t, 1))
	destB := backupfmt.DestinationIDOf(itemID(t, 2))
	prevID := backupfmt.CommitIDOf([]byte("prev"))
	sum := sha256.Sum256([]byte("w"))
	otherHistWAL, err := backupfmt.WALKey(destA, h1Other, 2, 1, 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	otherDestWAL, err := backupfmt.WALKey(destB, h1, 2, 1, 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	otherDestManifest, err := backupfmt.FileKey(destB, h1, 1, "meta", 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	key2, err := backupfmt.CommitKey(destA, h1, 2)
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]backupfmt.Commit{
		"wrong_seq": {
			Version: backupfmt.CommitVersion,
			Place:   backupfmt.Place{History: 1, Seq: 3}, PreviousCommitID: opt.Some(prevID),
			BootSeq: 1, BootID: pid, CutTime: 10, Bases: backupfmt.NoBases{}, Nonce: nonce,
		},
		"wrong_history_index": {
			Version: backupfmt.CommitVersion,
			Place:   backupfmt.Place{History: 2, Seq: 2}, PreviousCommitID: opt.Some(prevID),
			BootSeq: 1, BootID: pid, CutTime: 10, Bases: backupfmt.NoBases{}, Nonce: nonce,
		},
		"wrong_wal_history_id": {
			Version: backupfmt.CommitVersion,
			Place:   backupfmt.Place{History: 1, Seq: 2}, PreviousCommitID: opt.Some(prevID),
			BootSeq: 1, BootID: pid, CutTime: 10, Bases: backupfmt.NoBases{}, Nonce: nonce,
			WAL: []backupfmt.CommitWAL{{ShardID: "meta", FirstLSN: 1, LastLSN: 1, Payload: backupfmt.ObjectWAL{Key: otherHistWAL}}},
		},
		"wrong_wal_destination_id": {
			Version: backupfmt.CommitVersion,
			Place:   backupfmt.Place{History: 1, Seq: 2}, PreviousCommitID: opt.Some(prevID),
			BootSeq: 1, BootID: pid, CutTime: 10, Bases: backupfmt.NoBases{}, Nonce: nonce,
			WAL: []backupfmt.CommitWAL{{ShardID: "meta", FirstLSN: 1, LastLSN: 1, Payload: backupfmt.ObjectWAL{Key: otherDestWAL}}},
		},
		"wrong_base_destination_id": {
			Version: backupfmt.CommitVersion,
			Place:   backupfmt.Place{History: 1, Seq: 2}, PreviousCommitID: opt.Some(prevID),
			BootSeq: 1, BootID: pid, CutTime: 10, Restorable: true,
			Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
				ShardID: "meta", CheckpointLSN: 1, CutTime: 5, Manifest: otherDestManifest,
				WalFrom: backupfmt.Place{History: 1, Seq: 1}, TakenAt: 5,
			}}}},
			Nonce: nonce,
		},
	} {
		t.Run(name, func(t *testing.T) {
			payload, err := backupfmt.EncodeCommit(c)
			if err != nil {
				t.Fatal(err)
			}
			env, err := backupfmt.EncodeEnvelope(dh1.DatabaseID(), payload)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Put(t.Context(), key2, env); err != nil {
				t.Fatal(err)
			}
			if _, err := ReadCommit(t.Context(), store, destA, h1, 2); err == nil {
				t.Fatalf("ReadCommit accepted %s", name)
			}
		})
	}
	// StateOf also rejects a NewBases manifest carrying another DestinationID.
	foreignBaseCommit := Commit{Commit: backupfmt.Commit{
		Version: backupfmt.CommitVersion,
		Place:   backupfmt.Place{History: 1, Seq: 2}, PreviousCommitID: opt.Some(prevID),
		BootSeq: 1, BootID: pid, CutTime: 10, Restorable: true,
		Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
			ShardID: "meta", CheckpointLSN: 1, CutTime: 5, Manifest: otherDestManifest,
			WalFrom: backupfmt.Place{History: 1, Seq: 1}, TakenAt: 5,
		}}}},
		Nonce: nonce,
	}}
	if _, err := StateOf(t.Context(), store, destA, h1, foreignBaseCommit); err == nil {
		t.Fatal("StateOf accepted base manifest from another destination")
	}
	// A commit planted only under another DestinationID is invisible to ReadCommit(destA, ...).
	otherCommitStore := objstore.NewMem()
	putCommit(t, otherCommitStore, 1, destB, h1, 1, opt.None[backupfmt.CommitID](), 10, false, backupfmt.NoBases{})
	if got, err := ReadCommit(t.Context(), otherCommitStore, destA, h1, 1); err != nil || got.IsSome() {
		t.Fatalf("ReadCommit(destA) saw commit of destB: %+v, %v", got, err)
	}
}

func TestLastItemRejectsDatabaseIDMismatch(t *testing.T) {
	store := objstore.NewMem()
	dh1 := identity(t, 1, 1, 1)
	dh2 := identity(t, 2, 1, 1)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	destID := backupfmt.DestinationIDOf(itemID(t, 1))
	writeItem(t, store, 1, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
	})
	p := backupfmt.Place{History: 1, Seq: 1}
	payload, err := backupfmt.EncodeLogItem(backupfmt.CloseItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh2, Current: h1,
		Floor: backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, Retention: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(dh2.DatabaseID(), payload)
	if err != nil {
		t.Fatal(err)
	}
	key2, err := backupfmt.ItemKey(2, destID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutExclusive(t.Context(), key2, env); err != nil {
		t.Fatal(err)
	}
	if _, err := LastItem(t.Context(), store); err == nil {
		t.Fatal("LastItem accepted log item 2 with mismatched database ID")
	}
}

func TestHistoryOldestTime(t *testing.T) {
	sum := sha256.Sum256([]byte("manifest"))
	destID := backupfmt.DestinationIDOf(itemID(t, 1))
	makeBases := func(t *testing.T, hist backupfmt.HistoryRef, cuts ...backupfmt.UnixNanos) backupfmt.NewBases {
		t.Helper()
		shards := []ids.ShardID{"meta", "global"}
		bases := make([]backupfmt.ShardBase, len(cuts))
		for i, ct := range cuts {
			mKey, err := backupfmt.FileKey(destID, hist, 1, shards[i], backupfmt.ObjectSeq(i+1), sum)
			if err != nil {
				t.Fatal(err)
			}
			bases[i] = backupfmt.ShardBase{
				ShardID: shards[i], CheckpointLSN: 1, CutTime: ct, Manifest: mKey,
				WalFrom: backupfmt.Place{History: hist.Index, Seq: 1}, TakenAt: ct,
			}
		}
		return backupfmt.NewBases{State: backupfmt.BaseState{Bases: bases}}
	}

	t.Run("after_predecessor_with_repeated_cut", func(t *testing.T) {
		store := objstore.NewMem()
		dh1 := identity(t, 1, 1, 1)
		h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
		writeItem(t, store, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
		})
		c1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 10, false, backupfmt.NoBases{})
		c2 := putCommit(t, store, 1, destID, h1, 2, opt.Some(c1.ID), 20, true, makeBases(t, h1, 10))
		c3 := putCommit(t, store, 1, destID, h1, 3, opt.Some(c2.ID), 20, true, backupfmt.BasesAt{Seq: 2})
		c4 := putCommit(t, store, 1, destID, h1, 4, opt.Some(c3.ID), 30, true, backupfmt.BasesAt{Seq: 2})
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		ot, err := h.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Segment: 0, Commit: c4})
		if err != nil || ot != 21 {
			t.Fatalf("OldestTime(c4) = %d, %v; want 21, nil", ot, err)
		}
		got, ok, err := h.Search(t.Context(), ot)
		if err != nil || !ok || got.Commit.Commit.Place != c4.Commit.Place {
			t.Fatalf("Search(%d) = (%v, %t, %v), want %v", ot, got.Commit.Commit.Place, ok, err, c4.Commit.Place)
		}
		prev, ok, err := h.Search(t.Context(), ot-1)
		if err != nil || !ok || prev.Commit.Commit.Place == c4.Commit.Place {
			t.Fatalf("Search(%d) = (%v, %t, %v), want != %v", ot-1, prev.Commit.Commit.Place, ok, err, c4.Commit.Place)
		}
		if _, err := h.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Segment: 0, Commit: c3}); err == nil {
			t.Error("OldestTime(c3) succeeded when open predecessor shares cut time")
		}
	})

	t.Run("first_commit_with_open_parent", func(t *testing.T) {
		store := objstore.NewMem()
		dh1 := identity(t, 1, 1, 1)
		dh2 := identity(t, 1, 2, 2)
		h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
		h2 := backupfmt.HistoryRef{Index: 2, ID: dh2.HistoryID()}
		writeItem(t, store, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
		})
		p1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 10, true, makeBases(t, h1, 5))
		p2 := putCommit(t, store, 1, destID, h1, 2, opt.Some(p1.ID), 20, true, backupfmt.BasesAt{Seq: 1})
		writeItem(t, store, 2, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh2, Current: h2,
			Cut: opt.Some(backupfmt.Cut{History: h1, Seq: 2, CommitID: p2.ID, ToTime: 20}),
		})
		c1 := putCommit(t, store, 1, destID, h2, 1, opt.None[backupfmt.CommitID](), 40, true, makeBases(t, h2, 25))
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		ot, err := h.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Segment: 0, Commit: c1})
		if err != nil || ot != 40 {
			t.Fatalf("OldestTime(h2/1 with open parent) = %d, %v; want 40, nil", ot, err)
		}
		got, ok, err := h.Search(t.Context(), ot)
		if err != nil || !ok || got.Commit.Commit.Place != c1.Commit.Place {
			t.Fatalf("Search(%d) = (%v, %t, %v), want %v", ot, got.Commit.Commit.Place, ok, err, c1.Commit.Place)
		}
		prev, ok, err := h.Search(t.Context(), ot-1)
		if err != nil || !ok || prev.Commit.Commit.Place != p2.Commit.Place {
			t.Fatalf("Search(%d) = (%v, %t, %v), want parent %v", ot-1, prev.Commit.Commit.Place, ok, err, p2.Commit.Place)
		}
	})

	t.Run("first_commit_without_open_parent", func(t *testing.T) {
		store := objstore.NewMem()
		dh1 := identity(t, 1, 1, 1)
		dh2 := identity(t, 1, 2, 2)
		h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
		h2 := backupfmt.HistoryRef{Index: 2, ID: dh2.HistoryID()}
		writeItem(t, store, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
		})
		writeItem(t, store, 2, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh2, Current: h2,
			Floor: opt.Some(backupfmt.Floor{
				Closed: backupfmt.Place{History: 2, Seq: 1}, Oldest: backupfmt.Place{History: 2, Seq: 1}, OldestTime: 18,
			}),
		})
		c1 := putCommit(t, store, 1, destID, h2, 1, opt.None[backupfmt.CommitID](), 30, true, makeBases(t, h2, 12, 18))
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		ot, err := h.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Segment: 0, Commit: c1})
		if err != nil || ot != 18 {
			t.Fatalf("OldestTime(h2/1 without open parent) = %d, %v; want 18, nil", ot, err)
		}
		storeEmpty := objstore.NewMem()
		writeItem(t, storeEmpty, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
		})
		emptyC1 := putCommit(t, storeEmpty, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 30, false, backupfmt.NoBases{})
		hEmpty, err := ReadHistory(t.Context(), storeEmpty)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := hEmpty.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Segment: 0, Commit: emptyC1}); err == nil {
			t.Error("OldestTime accepted empty base state without open parent")
		}
	})

	t.Run("first_commit_with_closed_parent_uses_bases", func(t *testing.T) {
		store := objstore.NewMem()
		dh1 := identity(t, 1, 1, 1)
		dh2 := identity(t, 1, 2, 2)
		h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
		h2 := backupfmt.HistoryRef{Index: 2, ID: dh2.HistoryID()}
		writeItem(t, store, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
		})
		p1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 10, true, makeBases(t, h1, 5))
		writeItem(t, store, 2, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh2, Current: h2,
			Cut: opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: p1.ID, ToTime: 10}),
			Floor: opt.Some(backupfmt.Floor{
				Closed: backupfmt.Place{History: 2, Seq: 1}, Oldest: backupfmt.Place{History: 2, Seq: 1}, OldestTime: 15,
			}),
		})
		c1 := putCommit(t, store, 1, destID, h2, 1, opt.None[backupfmt.CommitID](), 30, true, makeBases(t, h2, 15))
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		ot, err := h.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Segment: 0, Commit: c1})
		if err != nil || ot != 15 {
			t.Fatalf("OldestTime with closed parent = %d, %v; want 15, nil", ot, err)
		}
	})

	t.Run("first_commit_with_empty_open_parent_uses_bases", func(t *testing.T) {
		store := objstore.NewMem()
		dh1 := identity(t, 1, 1, 1)
		dh2 := identity(t, 1, 2, 2)
		h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
		h2 := backupfmt.HistoryRef{Index: 2, ID: dh2.HistoryID()}
		c1 := putCommit(t, store, 1, destID, h2, 1, opt.None[backupfmt.CommitID](), 30, true, makeBases(t, h2, 14))
		h := &History{
			store:       store,
			Destination: destID,
			Index:       2,
			Item: backupfmt.StartItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh2, Current: h2,
			},
			Segments: []Segment{
				{History: h2, First: 1, End: 1},
				{History: h1, First: 1, End: 0},
			},
			whole: true,
		}
		ot, err := h.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Segment: 0, Commit: c1})
		if err != nil || ot != 14 {
			t.Fatalf("OldestTime with empty open parent = %d, %v; want 14, nil", ot, err)
		}
	})

	t.Run("closed_predecessor_uses_matching_floor_only", func(t *testing.T) {
		store := objstore.NewMem()
		dh1 := identity(t, 1, 1, 1)
		h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
		writeItem(t, store, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
		})
		fl := backupfmt.Floor{
			Closed: backupfmt.Place{History: 1, Seq: 2}, Oldest: backupfmt.Place{History: 1, Seq: 2}, OldestTime: 17,
		}
		writeItem(t, store, 2, backupfmt.CloseItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh1, Current: h1,
			Floor: fl, Retention: 10,
		})
		c1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 10, true, makeBases(t, h1, 5))
		c2 := putCommit(t, store, 1, destID, h1, 2, opt.Some(c1.ID), 20, true, backupfmt.BasesAt{Seq: 1})
		putCommit(t, store, 1, destID, h1, 3, opt.Some(c2.ID), 30, true, backupfmt.BasesAt{Seq: 1})
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		ot, err := h.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Segment: 0, Commit: c2})
		if err != nil || ot != 17 {
			t.Fatalf("OldestTime(closed pred, matching floor) = %d, %v; want 17, nil", ot, err)
		}
		hMismatch := &History{
			store:       store,
			Destination: destID,
			Index:       2,
			Item: backupfmt.CloseItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh1, Current: h1,
				Floor:     backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 2}, Oldest: backupfmt.Place{History: 1, Seq: 3}, OldestTime: 21},
				Retention: 10,
			},
			Segments: []Segment{{History: h1, First: 2, End: 3}},
		}
		if _, err := hMismatch.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Segment: 0, Commit: c2}); err == nil {
			t.Error("OldestTime succeeded with closed predecessor and non-matching floor")
		}
	})

	t.Run("max_int64_predecessor_overflows", func(t *testing.T) {
		store := objstore.NewMem()
		dh1 := identity(t, 1, 1, 1)
		h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
		writeItem(t, store, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
		})
		c1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), math.MaxInt64-1, false, backupfmt.NoBases{})
		c2 := putCommit(t, store, 1, destID, h1, 2, opt.Some(c1.ID), math.MaxInt64, false, backupfmt.NoBases{})
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		if ot, err := h.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Segment: 0, Commit: c2}); err != nil || ot != math.MaxInt64 {
			t.Fatalf("OldestTime(MaxInt64-1 pred) = %d, %v; want MaxInt64", ot, err)
		}
		store2 := objstore.NewMem()
		writeItem(t, store2, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
		})
		o1 := putCommit(t, store2, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), math.MaxInt64, false, backupfmt.NoBases{})
		o2 := putCommit(t, store2, 1, destID, h1, 2, opt.Some(o1.ID), math.MaxInt64, false, backupfmt.NoBases{})
		h2, err := ReadHistory(t.Context(), store2)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h2.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Segment: 0, Commit: o2}); err == nil {
			t.Error("OldestTime accepted MaxInt64 predecessor cut")
		}
	})
}

func TestOldestTimeBeforeAndAfterClose(t *testing.T) {
	dh1, dh2 := identity(t, 1, 1, 1), identity(t, 1, 2, 2)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	h2 := backupfmt.HistoryRef{Index: 2, ID: dh2.HistoryID()}
	destID := backupfmt.DestinationIDOf(itemID(t, 1))
	bases := func(hist backupfmt.HistoryRef, cut backupfmt.UnixNanos) backupfmt.CommitBases {
		key, err := backupfmt.FileKey(destID, hist, 1, "meta", 1, sha256.Sum256([]byte("manifest")))
		if err != nil {
			t.Fatal(err)
		}
		return backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
			ShardID: "meta", CutTime: cut, Manifest: key, WalFrom: backupfmt.Place{History: hist.Index, Seq: 1},
		}}}}
	}
	oldest := backupfmt.Place{History: 2, Seq: 1}
	for name, tc := range map[string]struct {
		closed backupfmt.Place
		want   backupfmt.UnixNanos
	}{
		"closes_parent":            {closed: oldest, want: 25},
		"closes_parent_to_its_end": {closed: backupfmt.Place{History: 1, Seq: 3}, want: 25},
		"keeps_parent_end":         {closed: backupfmt.Place{History: 1, Seq: 2}, want: 40},
		"keeps_parent":             {closed: backupfmt.Place{History: 1, Seq: 1}, want: 40},
	} {
		t.Run(name, func(t *testing.T) {
			store := objstore.NewMem()
			writeItem(t, store, 1, backupfmt.StartItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
			})
			p1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 10, true, bases(h1, 5))
			p2 := putCommit(t, store, 1, destID, h1, 2, opt.Some(p1.ID), 20, true, backupfmt.BasesAt{Seq: 1})
			writeItem(t, store, 2, backupfmt.StartItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh2, Current: h2,
				Cut: opt.Some(backupfmt.Cut{History: h1, Seq: 2, CommitID: p2.ID, ToTime: 20}),
			})
			c1 := putCommit(t, store, 1, destID, h2, 1, opt.None[backupfmt.CommitID](), 40, true, bases(h2, 25))
			h, err := ReadHistory(t.Context(), store)
			if err != nil {
				t.Fatal(err)
			}
			before, err := h.OldestTime(t.Context(), opt.Some(tc.closed), At{Commit: c1})
			if err != nil || before != tc.want {
				t.Fatalf("OldestTime before Close = %d, %v; want %d", before, err, tc.want)
			}
			writeItem(t, store, 3, backupfmt.CloseItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 3), WrittenAt: 3, Identity: dh2, Current: h2,
				Floor: backupfmt.Floor{Closed: tc.closed, Oldest: oldest, OldestTime: before}, Retention: 10,
			})
			h, err = ReadHistory(t.Context(), store)
			if err != nil {
				t.Fatal(err)
			}
			at, ok, err := h.Oldest(t.Context())
			if err != nil || !ok {
				t.Fatalf("Oldest = %t, %v", ok, err)
			}
			// A closed place older than the floor changes nothing.
			for _, closed := range []opt.Val[backupfmt.Place]{opt.None[backupfmt.Place](), opt.Some(backupfmt.Place{History: 1, Seq: 1})} {
				after, err := h.OldestTime(t.Context(), closed, at)
				if err != nil || after != before {
					t.Fatalf("OldestTime after Close = %d, %v; want %d", after, err, before)
				}
			}
		})
	}
}

func TestOldestTimeRefusesACommitItCannotPlace(t *testing.T) {
	store := objstore.NewMem()
	dh1 := identity(t, 1, 1, 1)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	h2 := backupfmt.HistoryRef{Index: 2, ID: dh1.HistoryID()}
	destID := backupfmt.DestinationIDOf(itemID(t, 1))
	writeItem(t, store, 1, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
	})
	c1 := putCommit(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 30, false, backupfmt.NoBases{})
	c2 := putCommit(t, store, 1, destID, h1, 2, opt.Some(c1.ID), 20, false, backupfmt.NoBases{})
	c3 := putCommit(t, store, 1, destID, h1, 3, opt.Some(c2.ID), 40, false, backupfmt.NoBases{})
	other := putCommit(t, store, 1, destID, h2, 1, opt.None[backupfmt.CommitID](), 30, false, backupfmt.NoBases{})
	history := func(first, end backupfmt.CommitSeq) *History {
		return &History{
			store:       store,
			Destination: destID,
			Index:       1,
			Item: backupfmt.CloseItem{
				Floor: backupfmt.Floor{Oldest: c2.Commit.Place, OldestTime: 7},
			},
			Segments: []Segment{{History: h1, First: first, End: end}, {History: h2, First: 1, End: 1}},
			whole:    true,
		}
	}
	for name, tc := range map[string]struct {
		first, end backupfmt.CommitSeq
		oldest     Commit
	}{
		"cut_goes_back":   {first: 1, end: 3, oldest: c2},
		"past_end":        {first: 1, end: 2, oldest: c3},
		"before_first":    {first: 3, end: 3, oldest: c2},
		"another_history": {first: 1, end: 3, oldest: other},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := history(tc.first, tc.end).OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Commit: tc.oldest})
			if err == nil {
				t.Errorf("OldestTime = %d, want an error", got)
			}
		})
	}
}

func TestReaderIgnoresOtherDestinationID(t *testing.T) {
	store := objstore.NewMem()
	dh1 := identity(t, 1, 1, 1)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	firstID := itemID(t, 1)
	destA := backupfmt.DestinationIDOf(firstID)
	destB := backupfmt.DestinationIDOf(itemID(t, 2))
	p := backupfmt.Place{History: 1, Seq: 1}
	writeItem(t, store, 1, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: firstID, WrittenAt: 1, Identity: dh1, Current: h1,
	})
	writeItem(t, store, 2, backupfmt.CloseItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 10), WrittenAt: 2, Identity: dh1, Current: h1,
		Floor: backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, Retention: 10,
	})
	// Plant an item under another DestinationID at index 3 (and a foreign database).
	otherDH := identity(t, 2, 1, 2)
	otherKey, err := backupfmt.ItemKey(3, destB)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := backupfmt.EncodeLogItem(backupfmt.CloseItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 99), WrittenAt: 99, Identity: otherDH,
		Current: backupfmt.HistoryRef{Index: 1, ID: otherDH.HistoryID()},
		Floor:   backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, Retention: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(otherDH.DatabaseID(), payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutExclusive(t.Context(), otherKey, env); err != nil {
		t.Fatal(err)
	}
	lastOpt, err := LastItem(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	last, ok := lastOpt.Get()
	if !ok || last.Index != 2 || last.Item.ItemIdentity() != dh1 {
		t.Fatalf("LastItem = (%+v, %t), want index 2 of own history", last, ok)
	}
	if item3, err := ReadItem(t.Context(), store, destA, 3); err != nil || item3.IsSome() {
		t.Fatalf("ReadItem(destA, 3) = (%+v, %v), want none", item3, err)
	}
	h, err := ReadHistory(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	if h.Index != 2 || h.Destination != destA || h.Item.ItemIdentity() != dh1 {
		t.Fatalf("ReadHistory = idx=%d dest=%s identity=%v", h.Index, h.Destination, h.Item.ItemIdentity())
	}
	if moved, err := h.Moved(t.Context()); err != nil || moved {
		t.Fatalf("Moved = (%t, %v), want (false, nil)", moved, err)
	}
}

func TestSearchBelowOldestTimeWithoutOpenParent(t *testing.T) {
	store := objstore.NewMem()
	dh1 := identity(t, 1, 1, 1)
	dh2 := identity(t, 1, 2, 2)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	h2 := backupfmt.HistoryRef{Index: 2, ID: dh2.HistoryID()}
	destID := backupfmt.DestinationIDOf(itemID(t, 1))
	first := backupfmt.Place{History: 2, Seq: 1}
	key, err := backupfmt.FileKey(destID, h2, 1, "meta", 1, sha256.Sum256([]byte("manifest")))
	if err != nil {
		t.Fatal(err)
	}
	base := backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
		ShardID: "meta", CutTime: 18, WalFrom: first, Manifest: key,
	}}}}
	c := putCommit(t, store, 1, destID, h2, 1, opt.None[backupfmt.CommitID](), 18, true, base)
	writeItem(t, store, 1, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 1), WrittenAt: 1, Identity: dh1, Current: h1,
	})
	writeItem(t, store, 2, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 2), WrittenAt: 2, Identity: dh2, Current: h2,
		Floor: opt.Some(backupfmt.Floor{Oldest: first, Closed: first, OldestTime: 18}),
	})
	r, err := ReadHistory(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	ot, err := r.OldestTime(t.Context(), opt.None[backupfmt.Place](), At{Commit: c})
	if err != nil || ot != 18 {
		t.Fatalf("OldestTime = %d, %v; want 18, nil", ot, err)
	}
	atExact, ok, err := r.Search(t.Context(), ot)
	if err != nil || !ok || atExact.Commit.Commit.Place != first {
		t.Fatalf("Search(%d) = (%v, %t, %v), want %v", ot, atExact.Commit.Commit.Place, ok, err, first)
	}
	// Without an open parent, Search returns the first commit for earlier times too;
	// callers must compare the requested time with Floor.OldestTime.
	atBefore, ok, err := r.Search(t.Context(), ot-1)
	if err != nil || !ok || atBefore.Commit.Commit.Place != first {
		t.Fatalf("Search(%d) = (%v, %t, %v), want %v", ot-1, atBefore.Commit.Commit.Place, ok, err, first)
	}
}

func TestReadBaseManifestRefusesAnotherDestination(t *testing.T) {
	store := objstore.NewMem()
	destination := func(digit string) backupfmt.DestinationID {
		id, err := backupfmt.ParseDestinationID(strings.Repeat(digit, 32))
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	own, other := destination("a"), destination("b")
	hist := backupfmt.HistoryRef{Index: 1, ID: historyID(t, 1)}
	sum := sha256.Sum256([]byte("file"))
	fileKey := func(dest backupfmt.DestinationID, shard ids.ShardID, n backupfmt.ObjectSeq) backupfmt.ObjectKey {
		k, err := backupfmt.FileKey(dest, hist, 1, shard, n, sum)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	put := func(key backupfmt.ObjectKey, shard ids.ShardID, files ...backupfmt.ObjectKey) {
		m := backupfmt.BaseManifest{Version: backupfmt.ManifestVersion, DatabaseID: dbID(t, 1), ShardID: shard}
		for i, obj := range files {
			m.Files = append(m.Files, backupfmt.BaseFile{Path: strconv.Itoa(i), SHA256: sum, Object: opt.Some(obj)})
		}
		payload, err := backupfmt.EncodeBaseManifest(m)
		if err != nil {
			t.Fatal(err)
		}
		env, err := backupfmt.EncodeEnvelope(m.DatabaseID, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.PutExclusive(t.Context(), key, env); err != nil {
			t.Fatal(err)
		}
	}

	good := fileKey(own, "meta", 1)
	put(good, "meta", fileKey(own, "meta", 2), fileKey(own, "meta", 3))
	got, err := ReadBaseManifest(t.Context(), store, own, good)
	if m, ok := got.Get(); err != nil || !ok || len(m.Files) != 2 {
		t.Fatalf("ReadBaseManifest = %+v, %v; want 2 files", got, err)
	}
	free, err := ReadBaseManifest(t.Context(), store, own, fileKey(own, "meta", 4))
	if err != nil || free.IsSome() {
		t.Fatalf("ReadBaseManifest of a free name = %+v, %v; want None", free, err)
	}

	foreignFiles := fileKey(own, "meta", 5)
	put(foreignFiles, "meta", fileKey(other, "meta", 6), fileKey(other, "meta", 7))
	foreignName := fileKey(other, "meta", 8)
	put(foreignName, "meta")
	otherShard := fileKey(own, "meta", 9)
	put(otherShard, "global", fileKey(own, "global", 10))
	for desc, key := range map[string]backupfmt.ObjectKey{
		"files all of another destination": foreignFiles,
		"name of another destination":      foreignName,
		"shard other than of the name":     otherShard,
		"name of no base file":             backupfmt.FirstItemKey(),
	} {
		if got, err := ReadBaseManifest(t.Context(), store, own, key); err == nil {
			t.Errorf("%s: ReadBaseManifest = %+v; want an error", desc, got)
		}
	}
}

func TestReadRejectsMismatchedEnvelopeDatabaseID(t *testing.T) {
	store := objstore.NewMem()
	dh1 := identity(t, 1, 1, 1)
	dh2 := identity(t, 2, 1, 2)
	h1 := backupfmt.HistoryRef{Index: 1, ID: dh1.HistoryID()}
	firstID := itemID(t, 1)
	destID := backupfmt.DestinationIDOf(firstID)
	writeItem(t, store, 1, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: firstID, WrittenAt: 1, Identity: dh1, Current: h1,
	})
	putCommit(t, store, 2, destID, h1, 1, opt.None[backupfmt.CommitID](), 100, false, backupfmt.NoBases{})
	h, err := ReadHistory(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Head(t.Context()); err == nil || !strings.Contains(err.Error(), dh2.DatabaseID().String()) || !strings.Contains(err.Error(), dh1.DatabaseID().String()) {
		t.Fatalf("Head() err = %v, want mismatch naming %s and %s", err, dh2.DatabaseID(), dh1.DatabaseID())
	}
}

func putCommitWithDate(
	t *testing.T,
	store objstore.Store,
	ownDB byte,
	destID backupfmt.DestinationID,
	hist backupfmt.HistoryRef,
	seq backupfmt.CommitSeq,
	prev opt.Val[backupfmt.CommitID],
	cut backupfmt.UnixNanos,
	cutDate opt.Val[backupfmt.UnixNanos],
	lastDated opt.Val[backupfmt.Place],
	restorable bool,
	lastRestorable opt.Val[backupfmt.Place],
) Commit {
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
	var bases backupfmt.CommitBases = backupfmt.NoBases{}
	if restorable {
		bases = backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
			ShardID:       "meta",
			CheckpointLSN: 1,
			CutTime:       cut,
			Manifest:      fileKeyFor(t, destID, hist, seq, "meta"),
			LiveBytes:     1,
			WalFrom:       backupfmt.Place{History: hist.Index, Seq: 1},
			TakenAt:       cut,
		}}}}
	}
	c := backupfmt.Commit{
		Version:          backupfmt.CommitVersion,
		Place:            backupfmt.Place{History: hist.Index, Seq: seq},
		PreviousCommitID: prev,
		BootSeq:          1,
		BootID:           pid,
		CutTime:          cut,
		CutDate:          cutDate,
		LastDated:        lastDated,
		Restorable:       restorable,
		LastRestorable:   lastRestorable,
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
	key, err := backupfmt.CommitKey(destID, hist, seq)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutExclusive(t.Context(), key, env); err != nil {
		t.Fatal(err)
	}
	return Commit{Commit: c, ID: backupfmt.CommitIDOf(payload)}
}

func fileKeyFor(t *testing.T, dest backupfmt.DestinationID, hist backupfmt.HistoryRef, seq backupfmt.CommitSeq, shard ids.ShardID) backupfmt.ObjectKey {
	t.Helper()
	sum := sha256.Sum256([]byte("manifest"))
	k, err := backupfmt.FileKey(dest, hist, seq, shard, 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestSearchDateRestorableAndOldestPlaceBounds(t *testing.T) {
	noScan := func(At, backupfmt.UnixNanos, backupfmt.UnixNanos) (opt.Val[backupfmt.UnixNanos], error) {
		return opt.None[backupfmt.UnixNanos](), nil
	}
	newHist := func(t *testing.T) (objstore.Store, backupfmt.DestinationID, backupfmt.HistoryRef) {
		t.Helper()
		store := objstore.NewMem()
		dh := identity(t, 1, 1, 1)
		h1 := backupfmt.HistoryRef{Index: 1, ID: dh.HistoryID()}
		firstID := itemID(t, 1)
		destID := backupfmt.DestinationIDOf(firstID)
		writeItem(t, store, 1, backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: firstID, WrittenAt: 1, Identity: dh, Current: h1,
		})
		return store, destID, h1
	}

	t.Run("next_commit_unrestorable", func(t *testing.T) {
		store, destID, h1 := newHist(t)
		c1 := putCommitWithDate(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 1000, opt.Some(backupfmt.UnixNanos(100)), opt.None[backupfmt.Place](), true, opt.None[backupfmt.Place]())
		c2 := putCommitWithDate(t, store, 1, destID, h1, 2, opt.Some(c1.ID), 1001, opt.Some(backupfmt.UnixNanos(300)), opt.Some(c1.Commit.Place), false, opt.Some(c1.Commit.Place))
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		head, err := h.Head(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		// Strictly inside gap (target > dated.Date()): returns DateGap at c2.
		match, err := h.SearchDate(t.Context(), head, opt.Some(c1.Commit.Place), 100, 200, noScan)
		if err != nil {
			t.Fatal(err)
		}
		dg, ok := match.(DateGap)
		if !ok || dg.At.Commit.Commit.Place != c2.Commit.Place {
			t.Fatalf("SearchDate(200) = %#v, want DateGap at %v", match, c2.Commit.Place)
		}
		// Exactly at dated.Date() when dated is restorable: returns DateFound at c1.
		match, err = h.SearchDate(t.Context(), head, opt.Some(c1.Commit.Place), 100, 100, noScan)
		if err != nil {
			t.Fatal(err)
		}
		df, ok := match.(DateFound)
		if !ok || df.At.Commit.Commit.Place != c1.Commit.Place {
			t.Fatalf("SearchDate(100) = %#v, want DateFound at %v", match, c1.Commit.Place)
		}
	})

	t.Run("dated_commit_unrestorable_with_unrestorable_next", func(t *testing.T) {
		store, destID, h1 := newHist(t)
		c1 := putCommitWithDate(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 1000, opt.Some(backupfmt.UnixNanos(100)), opt.None[backupfmt.Place](), false, opt.None[backupfmt.Place]())
		putCommitWithDate(t, store, 1, destID, h1, 2, opt.Some(c1.ID), 1001, opt.Some(backupfmt.UnixNanos(300)), opt.Some(c1.Commit.Place), false, opt.None[backupfmt.Place]())
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		head, err := h.Head(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		match, err := h.SearchDate(t.Context(), head, opt.Some(c1.Commit.Place), 100, 100, noScan)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := match.(DateGap); !ok {
			t.Fatalf("SearchDate(100) with unrestorable dated and next = %#v, want DateGap", match)
		}
	})

	t.Run("dated_commit_unrestorable_at_end", func(t *testing.T) {
		store, destID, h1 := newHist(t)
		c1 := putCommitWithDate(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 1000, opt.Some(backupfmt.UnixNanos(100)), opt.None[backupfmt.Place](), false, opt.None[backupfmt.Place]())
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		head, err := h.Head(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		match, err := h.SearchDate(t.Context(), head, opt.Some(c1.Commit.Place), 100, 150, noScan)
		if err != nil {
			t.Fatal(err)
		}
		dg, ok := match.(DateGap)
		if !ok || dg.At.Commit.Commit.Place != c1.Commit.Place {
			t.Fatalf("SearchDate(150) at unrestorable head = %#v, want DateGap at %v", match, c1.Commit.Place)
		}
	})

	t.Run("findDated_stops_at_oldestPlace", func(t *testing.T) {
		store, destID, h1 := newHist(t)
		c1 := putCommitWithDate(t, store, 1, destID, h1, 1, opt.None[backupfmt.CommitID](), 1000, opt.Some(backupfmt.UnixNanos(100)), opt.None[backupfmt.Place](), false, opt.None[backupfmt.Place]())
		c2 := putCommitWithDate(t, store, 1, destID, h1, 2, opt.Some(c1.ID), 1001, opt.None[backupfmt.UnixNanos](), opt.Some(c1.Commit.Place), true, opt.None[backupfmt.Place]())
		putCommitWithDate(t, store, 1, destID, h1, 3, opt.Some(c2.ID), 1002, opt.Some(backupfmt.UnixNanos(200)), opt.Some(c1.Commit.Place), true, opt.Some(c2.Commit.Place))
		h, err := ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		head, err := h.Head(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		match, err := h.SearchDate(t.Context(), head, opt.Some(c2.Commit.Place), 1001, 150, noScan)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := match.(DateBeforeOldest); !ok {
			t.Fatalf("SearchDate(150) with oldestPlace=c2 = %#v, want DateBeforeOldest", match)
		}
		// Direct check that findDated refuses cur itself when cur < oldestPlace.
		c1At, err := h.Find(t.Context(), c1.Commit.Place)
		if err != nil {
			t.Fatal(err)
		}
		if got, found, err := h.findDated(t.Context(), c1At, c1.Commit.Place, opt.Some(c2.Commit.Place), 150); err != nil || found {
			t.Fatalf("findDated(cur=c1, oldestPlace=c2) = (%#v, %t, %v), want found=false", got, found, err)
		}
	})
}
