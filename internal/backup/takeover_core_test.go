package backup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

type fakeTakeoverHost struct {
	t *testing.T
	h *fakeHost
}

func (f fakeTakeoverHost) LocalIdentity(context.Context) (ids.DatabaseHistory, error) {
	return f.h.history, nil
}

func (f fakeTakeoverHost) LocalStateUpTo() time.Time {
	var maxT time.Time
	for _, sh := range f.h.shards {
		if lt := f.h.heldTime[sh]; lt.After(maxT) {
			maxT = lt
		}
		for _, e := range f.h.entries[sh] {
			if decoded, derr := logentry.DecodeEntry(e.lsn, e.data); derr == nil && decoded.LeaderTime.Time().After(maxT) {
				maxT = decoded.LeaderTime.Time()
			}
		}
	}
	return maxT
}

func (f fakeTakeoverHost) ShardIDs() []ids.ShardID                   { return f.h.ShardIDs() }
func (f fakeTakeoverHost) ShardMapEpoch() (ids.ShardMapEpoch, error) { return f.h.ShardMapEpoch(), nil }
func (f fakeTakeoverHost) AdvanceWatermarkFloor(t time.Time) error {
	return f.h.AdvanceWatermarkFloor(t)
}

func (f fakeTakeoverHost) PrepareCheckpoint(_ context.Context, shardID ids.ShardID) error {
	if len(f.h.entries[shardID]) > 0 {
		f.h.checkpoint(f.t, shardID)
		last := f.h.entries[shardID][len(f.h.entries[shardID])-1]
		if decoded, derr := logentry.DecodeEntry(last.lsn, last.data); derr == nil {
			f.h.heldTime[shardID] = decoded.LeaderTime.Time()
		}
	}
	return nil
}

func (f fakeTakeoverHost) HoldShardCheckpoint(ctx context.Context, shardID ids.ShardID) (HeldCheckpoint, error) {
	return f.h.HoldShardCheckpoint(ctx, shardID)
}

func (f fakeTakeoverHost) EstimateShardFiles(_ context.Context, shardID ids.ShardID) ([]CheckpointFile, map[string]statemachine.FileSums, error) {
	filesMap := f.h.heldFiles[shardID]
	paths := make([]string, 0, len(filesMap))
	for p := range filesMap {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	out := make([]CheckpointFile, 0, len(paths))
	sums := make(map[string]statemachine.FileSums, len(paths))
	for _, p := range paths {
		data := filesMap[p]
		fs, err := statemachine.CheckFile(p, int64(len(data)), bytes.NewReader(data))
		if err != nil {
			return nil, nil, err
		}
		out = append(out, CheckpointFile{Path: p, Size: int64(len(data))})
		sums[p] = fs
	}
	return out, sums, nil
}

func restoreIntoFakeHost(t *testing.T, store objstore.Reader, at opt.Val[time.Time], clk *fakeClock) (*fakeHost, *vfs.Mem) {
	t.Helper()
	fs := vfs.NewMem()
	rRes, err := Restore(t.Context(), RestoreOptions{
		FS:      fs,
		Store:   store,
		DataDir: "/restored",
		ToTime:  at,
	})
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	rf, err := fs.Open("/restored/" + RecordFile)
	if err != nil {
		t.Fatalf("open restored backup-state: %v", err)
	}
	rawRec, err := io.ReadAll(rf)
	if cerr := rf.Close(); err != nil || cerr != nil {
		t.Fatalf("read restored backup-state: %v", errors.Join(err, cerr))
	}
	h := newFakeHost(rRes.DatabaseHistory, clk, shardmap.MetaID, shardmap.GlobalID, tenant)
	h.kept = opt.Some(rawRec)
	ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
	defer func() {
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	for _, sid := range h.shards {
		m, err := statemachine.Open(fs, filepath.Join("/restored/shards", string(sid)), statemachine.Options{
			CatalogOnly: sid == shardmap.MetaID,
			Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
		})
		if err != nil {
			t.Fatalf("open restored shard %q: %v", sid, err)
		}
		snap, err := m.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		files := map[string][]byte{}
		for _, f := range snap.Files() {
			r, err := snap.Open(f.Path)
			if err != nil {
				t.Fatal(err)
			}
			buf := new(bytes.Buffer)
			if _, err := buf.ReadFrom(r); err != nil {
				t.Fatal(err)
			}
			files[f.Path] = buf.Bytes()
		}
		h.heldFiles[sid] = files
		h.heldLSN[sid] = m.AppliedLSN()
		if lt, ok := m.LeaderTime().Get(); ok {
			h.heldTime[sid] = lt.Time()
		} else {
			h.heldTime[sid] = time.Time{}
		}
		// Capture KV entries for commit-based mutations on restored host if needed.
		if err := errors.Join(snap.Close(), m.Close()); err != nil {
			t.Fatal(err)
		}
	}
	return h, fs
}

func runTakeover(t *testing.T, store objstore.Store, h *fakeHost, name string, optsFn func(*TakeoverOptions)) (TakeoverResult, error) {
	t.Helper()
	opts := TakeoverOptions{
		Store:           store,
		DestinationName: name,
		DestinationURL:  name,
		DataDir:         "/data",
		Records:         NewRecordStore(h),
		Host:            fakeTakeoverHost{t: t, h: h},
		Clock:           h.clk,
		Yes:             true,
	}
	if optsFn != nil {
		optsFn(&opts)
	}
	return Takeover(t.Context(), opts)
}

func finishFirstStartHost(t *testing.T, h *fakeHost) {
	t.Helper()
	rs := NewRecordStore(h)
	wonOpt, err := LoadWonTakeover(rs)
	if err != nil {
		t.Fatal(err)
	}
	won, ok := wonOpt.Get()
	if !ok {
		t.Fatal("expected TakeoverWon")
	}
	h.history = won.Identity
	if err := FinishTakeover(rs); err != nil {
		t.Fatalf("FinishTakeover: %v", err)
	}
}

func seedProdWithOneWrite(t *testing.T) (*objstore.Mem, *fakeHost, life, time.Time) {
	t.Helper()
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, h.shards...)
	for _, sid := range h.shards {
		h.heldTime[sid] = h.clk.WallNow().Time()
	}
	l.pass(t)
	h.clk.Advance(time.Minute)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, h.shards...)
	for _, sid := range h.shards {
		h.heldTime[sid] = h.clk.WallNow().Time()
	}
	l.pass(t)
	return store, h, l, h.clk.WallNow().Time()
}

func TestATakeoverOfARestoredDataDirectory(t *testing.T) {
	store, h, l, tCut := seedProdWithOneWrite(t)
	// Write more in prod after tCut so takeover must discard it.
	h.clk.Advance(time.Minute)
	h.put(t, tenant, "x", "2")
	l.pass(t)

	rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(2*time.Minute)))
	res, err := runTakeover(t, store, rHost, urlOf(store), nil)
	if err != nil {
		t.Fatalf("Takeover: %v", err)
	}
	if res.Plan.Summary.PreviousHistoryNumber != 1 || res.Plan.Summary.HistoryNumber != 2 {
		t.Fatalf("histories = (%d -> %d), want (1 -> 2)", res.Plan.Summary.PreviousHistoryNumber, res.Plan.Summary.HistoryNumber)
	}
	if p, ok := res.Plan.Summary.Parent.(TakeoverParentCut); !ok || p.HistoryNumber != 1 {
		t.Fatalf("parent history = (%+v, %t), want history 1", p, ok)
	}
	if !res.Plan.Summary.DiscardedFrom.IsSome() || !res.Plan.Summary.DiscardedTo.IsSome() {
		t.Fatalf("expected non-empty discarded range, got %+v", res.Plan.Summary)
	}
	if rec := loadTestRecord(t, rHost); !isWonState(rec.Takeover) {
		t.Fatalf("takeover state = %T, want TakeoverWon", rec.Takeover)
	}
	if !loadTestRecord(t, rHost).Source.IsSome() {
		t.Fatal("Source must remain until first start finishes")
	}
	// Restore of new history works immediately after takeover, even before first start.
	if got, err := restoredAt(t, store, tCut.Add(2*time.Minute)); err != nil || got["x"] != "1" {
		t.Fatalf("restore new history before first start = %v, %v; want x=1", got, err)
	}
	// Finish first start and verify backup shipping continues on the same destination.
	finishFirstStartHost(t, rHost)
	if loadTestRecord(t, rHost).Source.IsSome() {
		t.Fatal("Source must be removed at first start after takeover")
	}
	l2 := newRestoredLife(t, store, rHost, time.Hour)
	if err := l2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatalf("VerifyDestinationAtBoot after takeover: %v", err)
	}
	// Restore before cut still returns x=1.
	if got, err := restoredAt(t, store, tCut); err != nil || got["x"] != "1" {
		t.Fatalf("restore at cut = %v, %v; want x=1", got, err)
	}
	// Old production server stops with exit 3 when it looks at the destination.
	l.nextLook = clock.Mono{}
	_, lerr := l.Step(t.Context())
	assertExit3ViaHalt(t, lerr, 1, 2)
}

func isWonState(s backupfmt.TakeoverState) bool {
	_, ok := s.(backupfmt.TakeoverWon)
	return ok
}

func isAskedState(s backupfmt.TakeoverState) bool {
	_, ok := s.(backupfmt.TakeoverAsked)
	return ok
}

func isSendingState(s backupfmt.TakeoverState) bool {
	_, ok := s.(backupfmt.TakeoverSending)
	return ok
}

func isNoneState(s backupfmt.TakeoverState) bool {
	_, ok := s.(backupfmt.TakeoverNone)
	return ok
}

func TestATakeoverOfTheRefusedServer(t *testing.T) {
	store, prod, lProd, _ := seedProdWithOneWrite(t)
	// A copy of prod advances the destination.
	copyHost := prod.dataDirCopy()
	lCopy := newLife(t, store, copyHost)
	if err := lCopy.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	copyHost.put(t, tenant, "x", "copy")
	lCopy.pass(t)

	// prod is now refused at boot (restart with fresh Shipper).
	if err := newLife(t, store, prod).VerifyDestinationAtBoot(t.Context()); err == nil {
		t.Fatal("expected prod boot refusal")
	}
	_ = lProd
	// prod takes over in place.
	res, err := runTakeover(t, store, prod, urlOf(store), nil)
	if err != nil {
		t.Fatalf("prod Takeover: %v", err)
	}
	if res.Plan.Summary.SourceKind != TakeoverSourceExisting || res.Plan.Summary.HistoryNumber != 2 {
		t.Fatalf("summary = %+v, want existing history 2", res.Plan.Summary)
	}
	finishFirstStartHost(t, prod)
	lProd2 := newLife(t, store, prod)
	if err := lProd2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatalf("prod boot after takeover: %v", err)
	}
	lCopy.nextLook = clock.Mono{}
	_, lerr := lCopy.Step(t.Context())
	assertExit3ViaHalt(t, lerr, 1, 2)
}

func TestATakeoverThatStopsAnywhereFinishes(t *testing.T) {
	stages := []TakeoverHookStage{
		TakeoverHookAfterSendingSaved,
		TakeoverHookAfterProbe,
		TakeoverHookAfterCommit1Uploaded,
		TakeoverHookAfterAskedSaved,
		TakeoverHookBeforeSwitchCreate,
		TakeoverHookAfterSwitchCreate,
	}
	for _, stage := range stages {
		t.Run(stageName(stage), func(t *testing.T) {
			store, _, _, tCut := seedProdWithOneWrite(t)
			rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
			// Force actual cancellation inside Takeover at stage.
			ctx2, cancel2 := context.WithCancel(t.Context())
			opts := TakeoverOptions{
				Store:           store,
				DestinationName: urlOf(store),
				DestinationURL:  urlOf(store),
				DataDir:         "/data",
				Records:         NewRecordStore(rHost),
				Host:            fakeTakeoverHost{t: t, h: rHost},
				Clock:           rHost.clk,
				Yes:             true,
				Hook: func(st TakeoverHookStage) {
					if st == stage {
						cancel2()
					}
				},
			}
			_, err := Takeover(ctx2, opts)
			if stage <= TakeoverHookAfterCommit1Uploaded {
				// Before asked is saved, any stop reverts to none.
				if err == nil {
					t.Fatalf("stage %d: expected cancellation error", stage)
				}
				if !isNoneState(loadTestRecord(t, rHost).Takeover) {
					t.Fatalf("stage %d: state = %T, want TakeoverNone", stage, loadTestRecord(t, rHost).Takeover)
				}
				if openErr := CheckRecordForOpen(NewRecordStore(rHost), "/data"); openErr != nil {
					t.Fatalf("stage %d: open refused after revert: %v", stage, openErr)
				}
			} else if stage == TakeoverHookAfterAskedSaved || stage == TakeoverHookBeforeSwitchCreate {
				// After asked is saved, server open must refuse and next run finishes without asking.
				if !isAskedState(loadTestRecord(t, rHost).Takeover) {
					t.Fatalf("stage %d: state = %T, want TakeoverAsked", stage, loadTestRecord(t, rHost).Takeover)
				}
				if openErr := CheckRecordForOpen(NewRecordStore(rHost), "/data"); openErr == nil {
					t.Fatalf("stage %d: expected open refusal in asked state", stage)
				}
			}
			// Second run with fresh context finishes cleanly without asking.
			res, err2 := runTakeover(t, store, rHost, urlOf(store), func(o *TakeoverOptions) {
				o.Yes = false
				o.Confirm = func(TakeoverPlan) (bool, error) {
					if stage >= TakeoverHookAfterAskedSaved {
						t.Fatal("asked/won resume must not ask confirmation again")
					}
					return true, nil
				}
			})
			if err2 != nil {
				t.Fatalf("second run at stage %d failed: %v", stage, err2)
			}
			if res.Plan.Summary.HistoryNumber != 2 || !isWonState(loadTestRecord(t, rHost).Takeover) {
				t.Fatalf("second run at stage %d: res=%+v state=%T", stage, res, loadTestRecord(t, rHost).Takeover)
			}
		})
	}
}

func stageName(s TakeoverHookStage) string {
	switch s {
	case TakeoverHookAfterSendingSaved:
		return "after_sending"
	case TakeoverHookAfterProbe:
		return "after_probe"
	case TakeoverHookAfterCommit1Uploaded:
		return "after_commit1"
	case TakeoverHookAfterAskedSaved:
		return "after_asked"
	case TakeoverHookBeforeSwitchCreate:
		return "before_switch"
	case TakeoverHookAfterSwitchCreate:
		return "after_switch"
	case TakeoverHookAfterClosedSaved:
		return "after_closed"
	case TakeoverHookBeforeLostSaved:
		return "before_lost"
	default:
		return "unknown"
	}
}

func TestATakeoverBeginsAgainAfterACloseAndCutClosed(t *testing.T) {
	store, prod, lProd, tCut := seedProdWithOneWrite(t)
	rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Hour)))

	// Advance prod within retention (so Try 1 still has a cut); inject a Close
	// right before switch create that advances the oldest place past the cut.
	prod.clk.Advance(10 * time.Minute)
	prod.put(t, tenant, "x", "later")
	prod.checkpoint(t, prod.shards...)
	for _, sid := range prod.shards {
		prod.heldTime[sid] = prod.clk.WallNow().Time()
	}
	lProd.pass(t)
	lh, dest := currentDest(t, store)
	head, err := lh.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	injected := false
	retried := false
	cutClosed := false
	res, err := runTakeover(t, store, rHost, urlOf(store), func(o *TakeoverOptions) {
		o.OnRetry = func(tryNum int, _ time.Time) {
			if tryNum == 2 {
				retried = true
			}
		}
		o.OnCutClosed = func() { cutClosed = true }
		o.Hook = func(st TakeoverHookStage) {
			if st == TakeoverHookBeforeSwitchCreate && !injected {
				injected = true
				fl := backupfmt.Floor{
					Closed:     head.Commit.Commit.Place,
					Oldest:     head.Commit.Commit.Place,
					OldestTime: head.Commit.Commit.CutTime,
				}
				writeFakeClose(t, store, dest, lh.Index+1, prod.history, lh.Segments[0].History, fl, prod.clk.WallNow().Time(), 0x71)
			}
		}
	})
	if err != nil {
		t.Fatalf("Takeover after Close: %v", err)
	}
	if !retried || !cutClosed {
		t.Fatalf("retried=%t cutClosed=%t, want both true (res=%+v)", retried, cutClosed, res)
	}
	if res.Plan.Summary.Parent != (TakeoverNoParent{Reason: TakeoverNoCutClosed}) {
		t.Fatalf("expected no parent after cut closed, got %+v", res.Plan.Summary)
	}
	if res.Plan.Summary.HistoryNumber != 2 {
		t.Fatalf("history number = %d, want 2 (Close must not bump history number)", res.Plan.Summary.HistoryNumber)
	}
}

func TestCloseFollowedByAnotherTakeoverOnSameReadMarksProdAndRefuses(t *testing.T) {
	store, prod, _, _ := seedProdWithOneWrite(t)
	other := prod.dataDirCopy()
	lh, dest := currentDest(t, store)
	injected := false
	sawLost := false
	sawClosed := false
	_, err := runTakeover(t, store, prod, urlOf(store), func(o *TakeoverOptions) {
		o.Hook = func(st TakeoverHookStage) {
			switch st {
			case TakeoverHookBeforeSwitchCreate:
				if !injected {
					injected = true
					// Write Close at index 2 and another directory's Start at index 3.
					fl := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 1}, Oldest: backupfmt.Place{History: 1, Seq: 1}, OldestTime: backupfmt.UnixNanos(prod.clk.WallNow().Time().UnixNano())}
					writeFakeClose(t, store, dest, lh.Index+1, prod.history, lh.Segments[0].History, fl, prod.clk.WallNow().Time(), 0x81)
					otherDH := makeDH(t, prod.history.DatabaseID(), 2, 0x82)
					otherHost := other.dataDirCopy()
					otherHost.history = otherDH
					plantHistory(t, store, dest, lh.Index+2, otherDH, opt.None[backupfmt.Cut](), otherHost, 1, prod.clk.WallNow().Time(), 0x83, true, opt.None[backupfmt.BaseState](), opt.Some(fl))
				}
			case TakeoverHookBeforeLostSaved:
				sawLost = true
			case TakeoverHookAfterClosedSaved:
				sawClosed = true
			case TakeoverHookAfterSendingSaved, TakeoverHookAfterProbe, TakeoverHookAfterCommit1Uploaded, TakeoverHookAfterAskedSaved, TakeoverHookAfterSwitchCreate:
			}
		}
	})
	if err == nil {
		t.Fatal("expected loss error when Close + Start appeared")
	}
	if !sawLost || sawClosed {
		t.Fatalf("expected direct OutcomeLost on the single read (sawLost=%t sawClosed=%t)", sawLost, sawClosed)
	}
	rec := loadTestRecord(t, prod)
	if !isNoneState(rec.Takeover) {
		t.Fatalf("state = %T, want TakeoverNone", rec.Takeover)
	}
	assertSupersededMark(t, prod, prod.history, 2)
	assertUnreachableRefused(t, prod, 2)
}

type ignoreExclusiveOnceStore struct {
	*ignoreExclusiveStore
}

func (s ignoreExclusiveOnceStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return s.Put(ctx, key, data)
}

func TestDestinationIgnoringConditionalCreateRevertsToNone(t *testing.T) {
	store, _, _, tCut := seedProdWithOneWrite(t)
	rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
	broken := ignoreExclusiveOnceStore{ignoreExclusiveStore: &ignoreExclusiveStore{Store: store}}
	_, err := runTakeover(t, broken, rHost, urlOf(store), nil)
	if err == nil {
		t.Fatal("expected refusal when destination ignores conditional create")
	}
	if !isNoneState(loadTestRecord(t, rHost).Takeover) {
		t.Fatalf("state = %T, want TakeoverNone", loadTestRecord(t, rHost).Takeover)
	}
	// Only create-check should have been written for the probe; no new log item.
	if lh, _ := currentDest(t, store); lh.Index != 1 {
		t.Fatalf("log index = %d, want 1", lh.Index)
	}
}

func TestOneOfTwoTakeoversWins(t *testing.T) {
	for _, kind := range []string{"restored", "production"} {
		t.Run(kind, func(t *testing.T) {
			store, prod, _, tCut := seedProdWithOneWrite(t)
			var loser *fakeHost
			if kind == "restored" {
				loser, _ = restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
			} else {
				loser = prod.dataDirCopy()
			}
			winner, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))

			// Winner takes over while loser is paused right before creating log/2.
			wonOnce := false
			_, err := runTakeover(t, store, loser, urlOf(store), func(o *TakeoverOptions) {
				o.Hook = func(st TakeoverHookStage) {
					if st == TakeoverHookBeforeSwitchCreate && !wonOnce {
						wonOnce = true
						if _, werr := runTakeover(t, store, winner, urlOf(store), nil); werr != nil {
							t.Fatalf("winner Takeover: %v", werr)
						}
					}
				}
			})
			if err == nil {
				t.Fatal("expected loser to lose")
			}
			rec := loadTestRecord(t, loser)
			if !isNoneState(rec.Takeover) {
				t.Fatalf("loser state = %T, want TakeoverNone", rec.Takeover)
			}
			if kind == "production" {
				assertSupersededMark(t, loser, loser.history, 2)
			} else if rec.Superseded.IsSome() {
				t.Fatalf("restored loser must not get superseded mark: %+v", rec.Superseded)
			}
			// Loser can start at a new empty destination.
			newDest := objstore.NewMem()
			lNew := newLife(t, newDest, loser)
			if err := lNew.VerifyDestinationAtBoot(t.Context()); err != nil {
				t.Fatalf("loser boot at new empty destination: %v", err)
			}
		})
	}
}

func TestAStartThatArrivesLateIsTheOwnOne(t *testing.T) {
	store, _, _, tCut := seedProdWithOneWrite(t)
	rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
	recStore := newRecordingStore(store)
	// First run saves asked, then simulates a network error on PutExclusiveOnce
	// (while the create did not land yet).
	dropOnce := true
	recStore.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
		if k, ok := key.Get(); ok && strings.HasPrefix(k.String(), "log/") && k.String() != "log/1" && op == objstore.OpPutExclusive && dropOnce {
			dropOnce = false
			return objstore.ErrUnreachable
		}
		return nil
	}
	if _, err := runTakeover(t, recStore, rHost, urlOf(store), nil); err == nil {
		t.Fatal("expected undecided error")
	}
	rec := loadTestRecord(t, rHost)
	asked, ok := rec.Takeover.(backupfmt.TakeoverAsked)
	if !ok {
		t.Fatalf("state = %T, want TakeoverAsked", rec.Takeover)
	}
	// Late start arrives before second run finishes.
	ownStart, err := decodeStartEnvelope(asked.StartBytes)
	if err != nil {
		t.Fatal(err)
	}
	key, err := backupfmt.ItemKey(ownStart.Current.Index, asked.Draft.DestinationID)
	if err != nil {
		t.Fatal(err)
	}
	putObject(t, store, key, asked.StartBytes)
	// Second run recognizes own start and wins, also accepting --expected-history 1.
	res, err := runTakeover(t, store, rHost, urlOf(store), func(o *TakeoverOptions) {
		o.ExpectedHistory = opt.Some[ids.HistoryNumber](1)
	})
	if err != nil {
		t.Fatalf("second run failed: %v", err)
	}
	if res.Plan.Summary.HistoryNumber != 2 || !isWonState(loadTestRecord(t, rHost).Takeover) {
		t.Fatalf("res=%+v state=%T", res, loadTestRecord(t, rHost).Takeover)
	}
}

func TestAskedChecksDestinationNameAnchorCommit1AndWonChecks(t *testing.T) {
	store, _, _, tCut := seedProdWithOneWrite(t)
	rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
	recStore := newRecordingStore(store)
	recStore.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
		if k, ok := key.Get(); ok && strings.HasPrefix(k.String(), "log/") && k.String() != "log/1" && op == objstore.OpPutExclusive {
			return objstore.ErrUnreachable
		}
		return nil
	}
	if _, err := runTakeover(t, recStore, rHost, urlOf(store), nil); err == nil {
		t.Fatal("expected undecided error")
	}
	asked := loadTestRecord(t, rHost).Takeover.(backupfmt.TakeoverAsked)

	// Dry-run in asked state writes nothing and reports AskedFree.
	beforeBytes := append([]byte(nil), hBytes(rHost)...)
	dryRes, err := runTakeover(t, store, rHost, urlOf(store), func(o *TakeoverOptions) {
		o.DryRun = true
	})
	if err != nil || dryRes.Plan.RunState != (TakeoverRunAsked{Outcome: AskedFree}) {
		t.Fatalf("dry-run in asked: res=%+v err=%v", dryRes, err)
	}
	if !bytes.Equal(beforeBytes, hBytes(rHost)) {
		t.Fatal("dry-run modified backup-state")
	}

	// Different destination name (even a full copy) must be refused and stay asked.
	copyDest := copyStore(t, store)
	if _, err := runTakeover(t, copyDest, rHost, "file:///copy-of-dest", nil); err == nil || !strings.Contains(err.Error(), urlOf(store)) {
		t.Fatalf("wrong URL in asked: err=%v, want error containing %q", err, urlOf(store))
	}
	if !isAskedState(loadTestRecord(t, rHost).Takeover) {
		t.Fatal("wrong URL must keep asked state")
	}

	// Same URL pointing to an empty destination stays asked and names osmia clone.
	emptyDest := objstore.NewMem()
	if _, err := runTakeover(t, emptyDest, rHost, urlOf(store), nil); err == nil || !strings.Contains(err.Error(), "osmia clone --from") {
		t.Fatalf("empty dest in asked: err=%v, want osmia clone hint", err)
	}
	if !isAskedState(loadTestRecord(t, rHost).Takeover) {
		t.Fatal("empty dest must keep asked state")
	}

	// Missing commit 1 stays asked and does not send switch item.
	ownStart, err := decodeStartEnvelope(asked.StartBytes)
	if err != nil {
		t.Fatal(err)
	}
	c1Key, err := backupfmt.CommitKey(asked.Draft.DestinationID, ownStart.Current, 1)
	if err != nil {
		t.Fatal(err)
	}
	c1Bytes, err := store.Get(t.Context(), c1Key)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), c1Key); err != nil {
		t.Fatal(err)
	}
	if _, err := runTakeover(t, store, rHost, urlOf(store), nil); err == nil {
		t.Fatal("expected error when commit 1 is missing")
	}
	if !isAskedState(loadTestRecord(t, rHost).Takeover) {
		t.Fatal("missing commit 1 must keep asked state")
	}
	if lh, _ := currentDest(t, store); lh.Index != 1 {
		t.Fatalf("switch item must not be sent when commit 1 is missing; index=%d", lh.Index)
	}
	// Restore commit 1; now resume succeeds.
	putObject(t, store, c1Key, c1Bytes)
	if _, err := runTakeover(t, store, rHost, urlOf(store), nil); err != nil {
		t.Fatalf("resume after restoring commit 1: %v", err)
	}
	if !isWonState(loadTestRecord(t, rHost).Takeover) {
		t.Fatal("expected TakeoverWon")
	}

	// In won state, another destination (empty) keeps won and fails; original returns nil.
	if _, err := runTakeover(t, objstore.NewMem(), rHost, urlOf(store), nil); err == nil {
		t.Fatal("won with empty dest must fail")
	}
	if !isWonState(loadTestRecord(t, rHost).Takeover) {
		t.Fatal("won must keep TakeoverWon")
	}
	if _, err := runTakeover(t, store, rHost, urlOf(store), nil); err != nil {
		t.Fatalf("won re-run on right dest: %v", err)
	}

	// If another start arrives later, won stays won, returns error, and writes mark with won's identity.
	won := loadTestRecord(t, rHost).Takeover.(backupfmt.TakeoverWon)
	lh, dest := currentDest(t, store)
	h3DH := makeDH(t, won.Identity.DatabaseID(), 3, 0x93)
	h3Host := rHost.dataDirCopy()
	h3Host.history = h3DH
	plantHistory(t, store, dest, lh.Index+1, h3DH, opt.None[backupfmt.Cut](), h3Host, 1, rHost.clk.WallNow().Time(), 0x94, true, opt.None[backupfmt.BaseState](), opt.None[backupfmt.Floor]())
	if _, err := runTakeover(t, store, rHost, urlOf(store), nil); err == nil {
		t.Fatal("won superseded by later start must fail")
	}
	if !isWonState(loadTestRecord(t, rHost).Takeover) {
		t.Fatal("won must stay won even after later start")
	}
	sup, ok := loadTestRecord(t, rHost).Superseded.Get()
	if !ok || sup.Identity != won.Identity || sup.ByHistory != 3 {
		t.Fatalf("superseded mark = (%+v, %t), want identity=%v by=3", sup, ok, won.Identity)
	}
}

func hBytes(h *fakeHost) []byte {
	b, _ := h.kept.Get()
	return b
}

func TestDestinationEmptiedBeforeAskedRevertsAndAfterCheckStaysAsked(t *testing.T) {
	// Emptied between commit 1 and SaveTakeoverAsked -> none, nothing written.
	store, _, _, tCut := seedProdWithOneWrite(t)
	rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
	emptied := false
	_, err := runTakeover(t, store, rHost, urlOf(store), func(o *TakeoverOptions) {
		o.Hook = func(st TakeoverHookStage) {
			if st == TakeoverHookAfterCommit1Uploaded && !emptied {
				emptied = true
				list, _ := store.List(t.Context(), "")
				for _, item := range list {
					_ = store.Delete(t.Context(), item.Key)
				}
			}
		}
	})
	if err == nil || !isNoneState(loadTestRecord(t, rHost).Takeover) {
		t.Fatalf("emptied before asked: err=%v state=%T", err, loadTestRecord(t, rHost).Takeover)
	}
	if list, _ := store.List(t.Context(), "log/"); len(list) != 0 {
		t.Fatalf("log items written after empty: %v", list)
	}

	// Emptied between check and switch create -> stays asked.
	store2, _, _, tCut2 := seedProdWithOneWrite(t)
	rHost2, _ := restoreIntoFakeHost(t, store2, opt.Some(tCut2), newFakeClock(tCut2.Add(time.Minute)))
	emptied2 := false
	_, err2 := runTakeover(t, store2, rHost2, urlOf(store2), func(o *TakeoverOptions) {
		o.Hook = func(st TakeoverHookStage) {
			if st == TakeoverHookBeforeSwitchCreate && !emptied2 {
				emptied2 = true
				list, _ := store2.List(t.Context(), "")
				for _, item := range list {
					_ = store2.Delete(t.Context(), item.Key)
				}
			}
		}
	})
	if err2 == nil || !isAskedState(loadTestRecord(t, rHost2).Takeover) {
		t.Fatalf("emptied before create: err=%v state=%T", err2, loadTestRecord(t, rHost2).Takeover)
	}
}

func TestCutDestinationMismatchDivergedCommitAndNoEntry(t *testing.T) {
	// Moved X -> Y with both having commit 2; restored from X refused at Y.
	storeX, prod, lX, tCut := seedProdWithOneWrite(t)
	storeY := objstore.NewMem()
	lY := newLife(t, storeY, prod)
	if err := lY.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	prod.clk.Advance(time.Minute)
	prod.put(t, tenant, "x", "in-Y")
	lY.pass(t)
	rFromX, _ := restoreIntoFakeHost(t, storeX, opt.Some(tCut), newFakeClock(tCut.Add(2*time.Minute)))
	if _, err := runTakeover(t, storeY, rFromX, urlOf(storeY), nil); err == nil {
		t.Fatal("restored from X must be refused at Y")
	}
	if lh, _ := currentDest(t, storeY); lh.Index != 1 {
		t.Fatalf("Y log must remain untouched, index=%d", lh.Index)
	}
	_ = lX

	// Copy of destination with same DestinationID and diverged commit at cut -> refused.
	copyX := copyStore(t, storeX)
	lhX, destX := currentDest(t, copyX)
	srcRec := loadTestRecord(t, rFromX)
	srcVal, ok := srcRec.Source.Get()
	if !ok {
		t.Fatal("expected Source on restored record")
	}
	cKey, err := backupfmt.CommitKey(destX, lhX.Segments[0].History, srcVal.Cut.Seq)
	if err != nil {
		t.Fatal(err)
	}
	c2Env, err := copyX.Get(t.Context(), cKey)
	if err != nil {
		t.Fatal(err)
	}
	_, c2Payload, err := backupfmt.DecodeEnvelope(c2Env)
	if err != nil {
		t.Fatal(err)
	}
	c2, _, err := backupfmt.DecodeCommit(c2Payload)
	if err != nil {
		t.Fatal(err)
	}
	c2.CutTime++
	newPayload, err := backupfmt.EncodeCommit(c2)
	if err != nil {
		t.Fatal(err)
	}
	if err := copyX.Put(t.Context(), cKey, wrapPayload(t, prod.history.DatabaseID(), newPayload)); err != nil {
		t.Fatal(err)
	}
	if _, err := runTakeover(t, copyX, rFromX, urlOf(copyX), nil); err == nil {
		t.Fatal("diverged commit at cut must be refused")
	}

	// Production dir with no entry for destination -> refused; entry with no arrived commit -> succeeds without cut.
	noEntryHost := prod.dataDirCopy()
	noEntryHost.kept = opt.None[[]byte]()
	if _, err := runTakeover(t, storeY, noEntryHost, urlOf(storeY), nil); err == nil {
		t.Fatal("existing dir with no entry must be refused")
	}
	noCommitStore, noCommitHost := objstore.NewMem(), realHost(t)
	lNC := newLife(t, noCommitStore, noCommitHost)
	if err := lNC.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Drop commit 1 ID from LastCommit to model an entry whose first commit never arrived.
	rsNC := NewRecordStore(noCommitHost)
	if err := rsNC.Update(func(r *backupfmt.BackupRecord) error {
		kl := r.Histories[0].State.(backupfmt.KnownLog)
		kl.LastCommit = opt.None[backupfmt.CommitRef]()
		kl.SentCommitIDs = nil
		r.Histories[0].State = kl
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	resNC, err := runTakeover(t, noCommitStore, noCommitHost, urlOf(noCommitStore), nil)
	if err != nil {
		t.Fatalf("existing dir with entry and no commit should succeed without cut: %v", err)
	}
	if resNC.Plan.Summary.Parent != (TakeoverNoParent{Reason: TakeoverNoCutNoCommit}) {
		t.Fatalf("expected NoCutNoCommit, got %+v", resNC.Plan.Summary)
	}
}

// seedClosedLastCommit leaves a server directory whose last commit another copy
// closed. It needs a synctest bubble.
func seedClosedLastCommit(t *testing.T) (*objstore.Mem, *fakeHost) {
	t.Helper()
	store, prod, _, _ := seedProdWithOneWrite(t)
	copyHost := prod.dataDirCopy()
	lCopy := newLifeWithRetention(t, store, copyHost, time.Hour)
	if err := lCopy.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	copyHost.clk.Advance(3 * time.Hour)
	copyHost.put(t, tenant, "x", "new")
	copyHost.checkpoint(t, copyHost.shards...)
	for _, sid := range copyHost.shards {
		copyHost.heldTime[sid] = copyHost.clk.WallNow().Time()
	}
	lCopy.pass(t)
	runGC(t, lCopy)
	return store, prod
}

func TestTakeoverOfServerWhoseLastCommitIsClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, prod := seedClosedLastCommit(t)

		res, err := runTakeover(t, store, prod, urlOf(store), nil)
		if err != nil {
			t.Fatalf("takeover with closed last commit: %v", err)
		}
		if res.Plan.Summary.Parent != (TakeoverNoParent{Reason: TakeoverNoCutClosed}) {
			t.Fatalf("expected NoCutClosed, got %+v", res.Plan.Summary)
		}
		assertRestoreWindowWorks(t, store)
	})
}

func TestTakeoverWhatIsDiscardedNothingOnlyWhenUnchanged(t *testing.T) {
	store, prod, l, tCut := seedProdWithOneWrite(t)
	// Advance clock with no WAL writes -> keepalive commit only.
	prod.clk.Advance(2 * time.Minute)
	l.pass(t)
	rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(3*time.Minute)))
	dryRes, err := runTakeover(t, store, rHost, urlOf(store), func(o *TakeoverOptions) { o.DryRun = true })
	if err != nil {
		t.Fatalf("dry-run: %v", err)
	}
	if dryRes.Plan.Summary.DiscardedFrom.IsSome() || dryRes.Plan.Summary.DiscardedTo.IsSome() {
		t.Fatalf("keepalive-only commits after cut should discard nothing, got %+v", dryRes.Plan.Summary)
	}
}

func TestTakeoverCutTimeAdvancesWatermarkFloor(t *testing.T) {
	store, prod, l, tCut := seedProdWithOneWrite(t)
	prod.clk.Advance(5 * time.Minute)
	l.pass(t)
	// Restored dir whose local clock is behind cut time must still advance termclock floor before commit 1.
	rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(-10*time.Minute)))
	if _, err := runTakeover(t, store, rHost, urlOf(store), nil); err != nil {
		t.Fatalf("Takeover: %v", err)
	}
	if rHost.watermarkFloor.Before(tCut) {
		t.Fatalf("watermark floor = %v, want >= %v", rHost.watermarkFloor, tCut)
	}
}

type restoredShipperHost struct {
	*fakeHost
}

func (r restoredShipperHost) CommittedLSN(shardID ids.ShardID) (logentry.LSN, error) {
	lsn, err := r.fakeHost.CommittedLSN(shardID)
	if err != nil {
		return 0, err
	}
	if held := r.heldLSN[shardID]; held > lsn {
		return held, nil
	}
	return lsn, nil
}

func newRestoredLife(t *testing.T, store objstore.Store, h *fakeHost, retention time.Duration) life {
	t.Helper()
	var logs bytes.Buffer
	s, err := New(Config{
		Store:     store,
		URL:       urlOf(store),
		Retention: retention,
		Records:   NewRecordStore(h),
		Host:      restoredShipperHost{fakeHost: h},
		Clock:     h.clk,
		Logger:    logging.New(&logs, slog.LevelInfo),
	})
	if err != nil {
		t.Fatal(err)
	}
	return life{Shipper: s, host: h, logs: &logs}
}

func TestRetentionOverRealTakeover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, prod, l, tCut := seedProdWithOneWrite(t)
		prod.clk.Advance(time.Minute)
		prod.put(t, tenant, "x", "after-cut")
		prod.checkpoint(t, prod.shards...)
		for _, sid := range prod.shards {
			prod.heldTime[sid] = prod.clk.WallNow().Time()
		}
		l.pass(t)
		h1Ref := func() backupfmt.HistoryRef {
			lh, _ := currentDest(t, store)
			return lh.Segments[0].History
		}()
		before := allObjects(t, store)

		rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(2*time.Hour)))
		if _, err := runTakeover(t, store, rHost, urlOf(store), nil); err != nil {
			t.Fatalf("Takeover: %v", err)
		}
		finishFirstStartHost(t, rHost)
		l2 := newRestoredLife(t, store, rHost, 1000*time.Hour)
		if err := l2.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatal(err)
		}
		l2.pass(t)
		<-clock.NewTimer(clock.Real{}, 59*time.Minute).C()
		rHost.clk.Advance(59 * time.Minute)
		runGC(t, l2)
		if got, err := restoredAt(t, store, tCut); err != nil || got["x"] != "1" {
			t.Fatalf("restore at cut before 1h = %v, %v", got, err)
		}
		<-clock.NewTimer(clock.Real{}, time.Minute).C()
		rHost.clk.Advance(time.Minute)
		runGC(t, l2)
		// Post-cut commit of history 1 must be removed; restore at cut still succeeds.
		finalObjs := allObjects(t, store)
		removed := 0
		for name := range before {
			key, err := backupfmt.ParseObjectKey(name)
			if err != nil {
				continue
			}
			parsed, ok := backupfmt.ParseHistoryObject(key)
			if !ok || parsed.ObjectHistory() != h1Ref {
				continue
			}
			if _, exists := finalObjs[name]; !exists {
				removed++
			}
		}
		if removed == 0 {
			t.Fatal("expected retention over real takeover to delete post-cut history-1 objects")
		}
		assertRestoreWindowWorks(t, store)
	})
}

func TestTakeoverStateTableSendingRevertsAndDryRun(t *testing.T) {
	store, prod, _, _ := seedProdWithOneWrite(t)
	// Leave prod in sending with unsent WAL.
	prod.put(t, tenant, "unsent", "v1")
	rs := NewRecordStore(prod)
	if err := rs.Update(func(r *backupfmt.BackupRecord) error {
		r.Takeover = backupfmt.TakeoverSending{Draft: backupfmt.TakeoverDraft{
			URL:           urlOf(store),
			DestinationID: storeDest(t, store),
			LastItemIndex: 1,
			LastItemID:    itemIDFromDest(t, store),
			HistoryID:     makeHistoryID(t, 0x55),
			Summary: backupfmt.TakeoverSummary{
				DatabaseID:            prod.history.DatabaseID(),
				PreviousHistoryNumber: 1,
				HistoryNumber:         2,
				HistoryID:             makeHistoryID(t, 0x55),
				SourceKind:            backupfmt.TakeoverSourceExisting,
				Parent:                backupfmt.TakeoverNoParent{Reason: backupfmt.TakeoverNoCutNoCommit},
			},
		}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Dry-run leaves sending intact and reports TakeoverRunSending.
	dryRes, err := runTakeover(t, store, prod, urlOf(store), func(o *TakeoverOptions) { o.DryRun = true })
	if err != nil || dryRes.Plan.RunState != (TakeoverRunSending{}) {
		t.Fatalf("dry-run in sending: res=%+v err=%v", dryRes, err)
	}
	if !isSendingState(loadTestRecord(t, prod).Takeover) {
		t.Fatal("dry-run in sending must keep sending")
	}
	// Server open refuses sending.
	if err := CheckRecordForOpen(rs, "/data"); err == nil {
		t.Fatal("expected open refusal in sending")
	}
	// Prompt N reverts sending to none and preserves unsent WAL.
	_, err = runTakeover(t, store, prod, urlOf(store), func(o *TakeoverOptions) {
		o.Yes = false
		o.Confirm = func(TakeoverPlan) (bool, error) { return false, nil }
	})
	if !errors.Is(err, ErrTakeoverCanceled) {
		t.Fatalf("prompt N err = %v, want ErrTakeoverCanceled", err)
	}
	if !isNoneState(loadTestRecord(t, prod).Takeover) {
		t.Fatalf("after N, state = %T, want TakeoverNone", loadTestRecord(t, prod).Takeover)
	}
	if err := CheckRecordForOpen(NewRecordStore(prod), "/data"); err != nil {
		t.Fatalf("open after revert: %v", err)
	}
}

func storeDest(t *testing.T, store objstore.Reader) backupfmt.DestinationID {
	t.Helper()
	_, d := currentDest(t, store)
	return d
}

func itemIDFromDest(t *testing.T, store objstore.Reader) backupfmt.ItemID {
	t.Helper()
	first, err := ledger.ReadFirstItem(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	it, ok := first.Get()
	if !ok {
		t.Fatal("missing first item")
	}
	return it.Item.ItemID()
}

func TestSecondTakeoverGoesBackFurther(t *testing.T) {
	store, _, _, t1 := seedProdWithOneWrite(t)
	h2Host, _ := restoreIntoFakeHost(t, store, opt.Some(t1), newFakeClock(t1.Add(time.Minute)))
	if _, err := runTakeover(t, store, h2Host, urlOf(store), nil); err != nil {
		t.Fatalf("first takeover: %v", err)
	}
	finishFirstStartHost(t, h2Host)
	l2 := newRestoredLife(t, store, h2Host, time.Hour)
	if err := l2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	h2Host.clk.Advance(time.Minute)
	h2Host.put(t, tenant, "x", "h2")
	h2Host.checkpoint(t, h2Host.shards...)
	for _, sid := range h2Host.shards {
		h2Host.heldTime[sid] = h2Host.clk.WallNow().Time()
	}
	l2.pass(t)

	// Restore back to t1 (history 1) and take over as history 3.
	h3Host, _ := restoreIntoFakeHost(t, store, opt.Some(t1), newFakeClock(t1.Add(5*time.Minute)))
	res3, err := runTakeover(t, store, h3Host, urlOf(store), nil)
	if err != nil {
		t.Fatalf("second takeover: %v", err)
	}
	if res3.Plan.Summary.PreviousHistoryNumber != 2 || res3.Plan.Summary.HistoryNumber != 3 {
		t.Fatalf("second takeover histories = (%d -> %d), want (2 -> 3)", res3.Plan.Summary.PreviousHistoryNumber, res3.Plan.Summary.HistoryNumber)
	}
	if p, ok := res3.Plan.Summary.Parent.(TakeoverParentCut); !ok || p.HistoryNumber != 1 {
		t.Fatalf("second takeover parent history = (%+v, %t), want history 1", p, ok)
	}
}

func TestTakeoverRefusesEvictedDestinationAndHandlesSentCommit(t *testing.T) {
	// Eviction after 8 other destinations -> refused.
	store0, prod, _, _ := seedProdWithOneWrite(t)
	for i := range 8 {
		other := objstore.NewMem()
		lOther := newLife(t, other, prod)
		if err := lOther.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatalf("boot dest %d: %v", i, err)
		}
	}
	if _, err := runTakeover(t, store0, prod, urlOf(store0), nil); err == nil {
		t.Fatal("expected refusal after destination evicted from 8-entry list")
	}

	// Sent-without-answer commit that arrived becomes the cut.
	store1, h1, l1, _ := seedProdWithOneWrite(t)
	lh1, dest1 := currentDest(t, store1)
	head1, err := lh1.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	h1.clk.Advance(time.Minute)
	h1.put(t, tenant, "x", "sent-cut")
	h1.checkpoint(t, h1.shards...)
	for _, sid := range h1.shards {
		h1.heldTime[sid] = h1.clk.WallNow().Time()
	}
	l1.pass(t)
	lhAfter, _ := currentDest(t, store1)
	headAfter, err := lhAfter.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	rs1 := NewRecordStore(h1)
	if err := rs1.Update(func(r *backupfmt.BackupRecord) error {
		kl := r.Histories[0].State.(backupfmt.KnownLog)
		kl.LastCommit = opt.Some(backupfmt.CommitRef{Seq: head1.Commit.Commit.Place.Seq, ID: head1.Commit.ID})
		kl.SentCommitIDs = []backupfmt.CommitID{headAfter.Commit.ID}
		r.Histories[0].State = kl
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dryRes, err := runTakeover(t, store1, h1, urlOf(store1), func(o *TakeoverOptions) { o.DryRun = true })
	if err != nil {
		t.Fatalf("dry-run with arrived sent commit: %v", err)
	}
	wantCut := time.Unix(0, int64(headAfter.Commit.Commit.CutTime)).UTC()
	if p, ok := dryRes.Plan.Summary.Parent.(TakeoverParentCut); !ok || !p.CutTime.Equal(wantCut) {
		t.Fatalf("parent = %+v, want cut at arrived sent commit time %v", dryRes.Plan.Summary.Parent, wantCut)
	}
	if dryRes.Plan.Summary.DiscardedFrom.IsSome() || dryRes.Plan.Summary.DiscardedTo.IsSome() {
		t.Fatalf("expected nothing discarded when sent commit is head, got %+v", dryRes.Plan.Summary)
	}
	_ = dest1
}
