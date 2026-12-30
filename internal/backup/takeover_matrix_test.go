package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// outageStore stops answering from the first read of stopAt on.
type outageStore struct {
	objstore.Store
	stopAt backupfmt.ObjectKey
	down   bool
}

var errTakeoverOutage = errors.New("test: destination does not answer")

func (s *outageStore) Get(ctx context.Context, k backupfmt.ObjectKey) ([]byte, error) {
	if k == s.stopAt {
		s.down = true
	}
	if s.down {
		return nil, errTakeoverOutage
	}
	return s.Store.Get(ctx, k)
}

func (s *outageStore) GetRange(ctx context.Context, k backupfmt.ObjectKey, off, n int64) ([]byte, error) {
	if k == s.stopAt {
		s.down = true
	}
	if s.down {
		return nil, errTakeoverOutage
	}
	return s.Store.GetRange(ctx, k, off, n)
}

func TestLostWhenReadAfterOtherStartFailsMarksProd(t *testing.T) {
	store, prod, _, _ := seedProdWithOneWrite(t)
	other := prod.dataDirCopy()
	lh, dest := currentDest(t, store)
	stop, err := backupfmt.ItemKey(lh.Index+2, dest)
	if err != nil {
		t.Fatal(err)
	}
	st := &outageStore{Store: store, stopAt: stop}
	_, err = runTakeover(t, st, prod, urlOf(store), func(o *TakeoverOptions) {
		o.Hook = func(s TakeoverHookStage) {
			if s == TakeoverHookBeforeSwitchCreate {
				dh := makeDH(t, prod.history.DatabaseID(), 2, 0x82)
				oh := other.dataDirCopy()
				oh.history = dh
				fl := backupfmt.Floor{
					Closed:     backupfmt.Place{History: 1, Seq: 1},
					Oldest:     backupfmt.Place{History: 1, Seq: 1},
					OldestTime: backupfmt.UnixNanos(prod.clk.WallNow().Time().UnixNano()),
				}
				plantHistory(t, store, dest, lh.Index+1, dh, opt.None[backupfmt.Cut](), oh, 1, prod.clk.WallNow().Time(), 0x83, true, opt.None[backupfmt.BaseState](), opt.Some(fl))
			}
		}
	})
	rec := loadTestRecord(t, prod)
	if !st.down || err == nil || !isNoneState(rec.Takeover) || !rec.Superseded.IsSome() {
		t.Fatalf("down=%t err=%v state=%T mark=%t, want none with superseded mark", st.down, err, rec.Takeover, rec.Superseded.IsSome())
	}
}

func TestOfferedTakeoverAfterOpenStartArrived(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, h.shards...)
	for _, sid := range h.shards {
		h.heldTime[sid] = h.clk.WallNow().Time()
	}
	startLife(t, store, h)
	first, err := ledger.ReadFirstItem(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	it, _ := first.Get()
	orig := h.dataDirCopy()
	orig.kept = opt.Some(encodeTestRecord(t, backupfmt.BackupRecord{
		Version:  backupfmt.BackupRecordVersion,
		Takeover: backupfmt.TakeoverNone{},
		Histories: []backupfmt.LocalHistory{{
			URL:   urlOf(store),
			State: backupfmt.OpenStart{Identity: h.history, SentItemIDs: []backupfmt.ItemID{it.Item.ItemID()}},
		}},
	}))
	berr := newLife(t, store, orig).VerifyDestinationAtBoot(t.Context())
	if berr == nil || !strings.Contains(berr.Error(), "osmia takeover") {
		t.Fatalf("start err = %v, want refusal offering osmia takeover", berr)
	}
	res, err := runTakeover(t, store, orig, urlOf(store), nil)
	if err != nil {
		t.Fatalf("offered takeover refused: %v", err)
	}
	if res.Plan.Summary.Parent != (TakeoverNoParent{Reason: TakeoverNoCutNoCommit}) {
		t.Fatalf("parent = %+v, want no parent: TakeoverNoCutNoCommit", res.Plan.Summary.Parent)
	}
}

func TestDryRunAskedOutcomesAndWonOutcomesAndPlanFields(t *testing.T) {
	// Dry-run plan on production directory carries LocalStateUpTo and canonical destination/dir.
	store, prod, _, _ := seedProdWithOneWrite(t)
	prod.put(t, tenant, "local", "after")
	dryProd, err := Takeover(t.Context(), TakeoverOptions{
		Store:           store,
		DestinationName: `file dir="/canonical/b"`,
		DestinationURL:  "file:///canonical/b",
		DataDir:         "/canonical/prod",
		Records:         NewRecordStore(prod),
		Host:            fakeTakeoverHost{t: t, h: prod},
		Clock:           prod.clk,
		DryRun:          true,
	})
	if err != nil {
		t.Fatalf("dry-run prod: %v", err)
	}
	if !dryProd.Plan.LocalStateUpTo.IsSome() || dryProd.Plan.DestinationURL != "file:///canonical/b" || dryProd.Plan.DataDir != "/canonical/prod" {
		t.Fatalf("dry-run plan = %+v, want LocalStateUpTo and canonical URL/dir", dryProd.Plan)
	}

	// Asked + Close -> AskedClosed (not AskedFree).
	lh, dest := currentDest(t, store)
	ctxStop, cancelStop := context.WithCancel(t.Context())
	_, _ = Takeover(ctxStop, TakeoverOptions{
		Store:           store,
		DestinationName: urlOf(store),
		DestinationURL:  urlOf(store),
		DataDir:         "/prod",
		Records:         NewRecordStore(prod),
		Host:            fakeTakeoverHost{t: t, h: prod},
		Clock:           prod.clk,
		Yes:             true,
		Hook: func(s TakeoverHookStage) {
			if s == TakeoverHookAfterAskedSaved {
				cancelStop()
			}
		},
	})
	if !isAskedState(loadTestRecord(t, prod).Takeover) {
		t.Fatal("setup: expected TakeoverAsked")
	}
	fl := backupfmt.Floor{
		Closed:     backupfmt.Place{History: 1, Seq: 1},
		Oldest:     backupfmt.Place{History: 1, Seq: 1},
		OldestTime: backupfmt.UnixNanos(prod.clk.WallNow().Time().Add(-time.Hour).UnixNano()),
	}
	writeFakeClose(t, store, dest, lh.Index+1, prod.history, lh.Segments[0].History, fl, prod.clk.WallNow().Time(), 0x71)
	resClosed, err := runTakeover(t, store, prod, urlOf(store), func(o *TakeoverOptions) { o.DryRun = true })
	if err != nil || resClosed.Plan.RunState != (TakeoverRunAsked{Outcome: AskedClosed}) {
		t.Fatalf("asked closed dry-run = (%+v, %v), want AskedClosed with nil err", resClosed.Plan.RunState, err)
	}

	// Asked + other start -> AskedLost.
	otherDH := makeDH(t, prod.history.DatabaseID(), 2, 0x88)
	otherHost := prod.dataDirCopy()
	otherHost.history = otherDH
	plantHistory(t, store, dest, lh.Index+2, otherDH, opt.None[backupfmt.Cut](), otherHost, 1, prod.clk.WallNow().Time(), 0x89, true, opt.None[backupfmt.BaseState](), opt.Some(fl))
	resLost, err := runTakeover(t, store, prod, urlOf(store), func(o *TakeoverOptions) { o.DryRun = true })
	if err == nil || resLost.Plan.RunState != (TakeoverRunAsked{Outcome: AskedLost}) {
		t.Fatalf("asked lost dry-run = (%+v, %v), want AskedLost with err", resLost.Plan.RunState, err)
	}

	// Dry-run in won state distinguishes WonOwn, WonLost, and WonUnconfirmed.
	store2, _, _, tCut := seedProdWithOneWrite(t)
	rHost, _ := restoreIntoFakeHost(t, store2, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
	if _, err := runTakeover(t, store2, rHost, urlOf(store2), nil); err != nil {
		t.Fatalf("takeover: %v", err)
	}
	resWonOwn, err := runTakeover(t, store2, rHost, urlOf(store2), func(o *TakeoverOptions) { o.DryRun = true })
	if err != nil || resWonOwn.Plan.RunState != (TakeoverRunWon{Outcome: WonOwn}) {
		t.Fatalf("won own dry-run = (%+v, %v), want WonOwn", resWonOwn.Plan.RunState, err)
	}
	resWonUnconf, err := runTakeover(t, objstore.NewMem(), rHost, urlOf(store2), func(o *TakeoverOptions) { o.DryRun = true })
	if err == nil || resWonUnconf.Plan.RunState != (TakeoverRunWon{Outcome: WonUnconfirmed}) {
		t.Fatalf("won unconfirmed dry-run = (%+v, %v), want WonUnconfirmed", resWonUnconf.Plan.RunState, err)
	}
	lh2, dest2 := currentDest(t, store2)
	won := loadTestRecord(t, rHost).Takeover.(backupfmt.TakeoverWon)
	h3DH := makeDH(t, won.Identity.DatabaseID(), 3, 0x91)
	h3Host := rHost.dataDirCopy()
	h3Host.history = h3DH
	plantHistory(t, store2, dest2, lh2.Index+1, h3DH, opt.None[backupfmt.Cut](), h3Host, 1, rHost.clk.WallNow().Time(), 0x92, true, opt.None[backupfmt.BaseState](), opt.None[backupfmt.Floor]())
	resWonLost, err := runTakeover(t, store2, rHost, urlOf(store2), func(o *TakeoverOptions) { o.DryRun = true })
	if err == nil || resWonLost.Plan.RunState != (TakeoverRunWon{Outcome: WonLost}) {
		t.Fatalf("won lost dry-run = (%+v, %v), want WonLost", resWonLost.Plan.RunState, err)
	}
}

func TestSwitchCallbackPairing(t *testing.T) {
	t.Run("resume_asked_already_won_does_not_call_done", func(t *testing.T) {
		store, _, _, tCut := seedProdWithOneWrite(t)
		rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
		recStore := newRecordingStore(store)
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
		asked := loadTestRecord(t, rHost).Takeover.(backupfmt.TakeoverAsked)
		ownStart, err := decodeStartEnvelope(asked.StartBytes)
		if err != nil {
			t.Fatal(err)
		}
		key, err := backupfmt.ItemKey(ownStart.Current.Index, asked.Draft.DestinationID)
		if err != nil {
			t.Fatal(err)
		}
		putObject(t, store, key, asked.StartBytes)

		starts, dones := 0, 0
		if _, err := runTakeover(t, store, rHost, urlOf(store), func(o *TakeoverOptions) {
			o.OnSwitchStart = func() { starts++ }
			o.OnSwitchDone = func(bool) { dones++ }
		}); err != nil {
			t.Fatalf("resume failed: %v", err)
		}
		if starts != 0 || dones != 0 {
			t.Fatalf("callbacks = (starts=%d dones=%d), want (0, 0)", starts, dones)
		}
	})

	t.Run("close_retry_closes_switch_line_before_retry", func(t *testing.T) {
		store, prod, _, tCut := seedProdWithOneWrite(t)
		rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
		lh, dest := currentDest(t, store)
		var out strings.Builder
		injected := false
		if _, err := runTakeover(t, store, rHost, urlOf(store), func(o *TakeoverOptions) {
			o.OnSwitchStart = func() { out.WriteString("Switching active history... ") }
			o.OnSwitchDone = func(won bool) {
				if won {
					out.WriteString("done\n")
				} else {
					out.WriteString("\n")
				}
			}
			o.OnRetry = func(int, time.Time) { out.WriteString("RETRY\n") }
			o.Hook = func(st TakeoverHookStage) {
				if st == TakeoverHookBeforeSwitchCreate && !injected {
					injected = true
					fl := backupfmt.Floor{
						Closed:     backupfmt.Place{History: 1, Seq: 1},
						Oldest:     backupfmt.Place{History: 1, Seq: 1},
						OldestTime: backupfmt.UnixNanos(prod.clk.WallNow().Time().UnixNano()),
					}
					writeFakeClose(t, store, dest, lh.Index+1, prod.history, lh.Segments[0].History, fl, prod.clk.WallNow().Time(), 0x77)
				}
			}
		}); err != nil {
			t.Fatalf("takeover: %v", err)
		}
		if !strings.Contains(out.String(), "Switching active history... \nRETRY\n") {
			t.Fatalf("stderr output = %q, want newline before RETRY", out.String())
		}
	})
}

type failEpochHost struct {
	fakeTakeoverHost
	err error
}

func (h failEpochHost) ShardMapEpoch() (ids.ShardMapEpoch, error) {
	return 0, h.err
}

func TestShardMapEpochFailureRevertsSending(t *testing.T) {
	store, _, _, tCut := seedProdWithOneWrite(t)
	rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
	epochErr := errors.New("meta shard_map unreadable")
	_, err := Takeover(t.Context(), TakeoverOptions{
		Store:           store,
		DestinationName: urlOf(store),
		DestinationURL:  urlOf(store),
		DataDir:         "/data",
		Records:         NewRecordStore(rHost),
		Host:            failEpochHost{fakeTakeoverHost: fakeTakeoverHost{t: t, h: rHost}, err: epochErr},
		Clock:           rHost.clk,
		Yes:             true,
	})
	if !errors.Is(err, epochErr) {
		t.Fatalf("Takeover err = %v, want %v", err, epochErr)
	}
	if !isNoneState(loadTestRecord(t, rHost).Takeover) {
		t.Fatalf("state = %T, want TakeoverNone after ShardMapEpoch failure", loadTestRecord(t, rHost).Takeover)
	}
}

type failNthSaveLocal struct {
	*fakeHost
	failAt int
	saves  int
	err    error
}

func (l *failNthSaveLocal) Save(data []byte) error {
	l.saves++
	if l.saves == l.failAt {
		return l.err
	}
	return l.fakeHost.Save(data)
}

func TestRevertTakeoverSendingErrorIsJoined(t *testing.T) {
	store, _, _, tCut := seedProdWithOneWrite(t)
	rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
	revertErr := errors.New("disk write failed on revert")
	// Save #1 persists TakeoverSending; Save #2 is RevertTakeoverSending.
	fl := &failNthSaveLocal{fakeHost: rHost, failAt: 2, err: revertErr}
	ctxCancel, cancel := context.WithCancel(t.Context())
	_, err := Takeover(ctxCancel, TakeoverOptions{
		Store:           store,
		DestinationName: urlOf(store),
		DestinationURL:  urlOf(store),
		DataDir:         "/data",
		Records:         NewRecordStore(fl),
		Host:            fakeTakeoverHost{t: t, h: rHost},
		Clock:           rHost.clk,
		Yes:             true,
		Hook: func(s TakeoverHookStage) {
			if s == TakeoverHookAfterSendingSaved {
				cancel()
			}
		},
	})
	if !errors.Is(err, revertErr) {
		t.Fatalf("Takeover err = %v, want joined revert error %v", err, revertErr)
	}
}

// seedUnrestorableCut leaves a data directory whose last confirmed commit is
// inside an unrestorable range.
func seedUnrestorableCut(t *testing.T) (*objstore.Mem, *fakeHost) {
	t.Helper()
	store, prod, _, _ := seedProdWithOneWrite(t)
	// Inject an unrestorable commit directly after head and make it the cut.
	lh, dest := currentDest(t, store)
	head, err := lh.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	nonce, err := backupfmt.NewCommitNonce(bytes.NewReader(bytes.Repeat([]byte{0x41}, backupfmt.CommitNonceSize)))
	if err != nil {
		t.Fatal(err)
	}
	unrestSeq := head.Commit.Commit.Place.Seq + 1
	unrestCommit := backupfmt.Commit{
		Version:          backupfmt.CommitVersion,
		Place:            backupfmt.Place{History: lh.Segments[0].History.Index, Seq: unrestSeq},
		PreviousCommitID: opt.Some(head.Commit.ID),
		BootSeq:          head.Commit.Commit.BootSeq,
		BootID:           head.Commit.Commit.BootID,
		CutTime:          head.Commit.Commit.CutTime + backupfmt.UnixNanos(time.Second),
		Restorable:       false,
		LastRestorable:   opt.Some(head.Commit.Commit.Place),
		Ends:             head.Commit.Commit.Ends,
		Bases:            head.Commit.Commit.Bases,
		Nonce:            nonce,
	}
	payload, err := backupfmt.EncodeCommit(unrestCommit)
	if err != nil {
		t.Fatal(err)
	}
	cID := backupfmt.CommitIDOf(payload)
	key, err := backupfmt.CommitKey(dest, lh.Segments[0].History, unrestSeq)
	if err != nil {
		t.Fatal(err)
	}
	putObject(t, store, key, wrapPayload(t, prod.history.DatabaseID(), payload))
	rs := NewRecordStore(prod)
	if err := rs.Update(func(r *backupfmt.BackupRecord) error {
		kl := r.Histories[0].State.(backupfmt.KnownLog)
		kl.LastCommit = opt.Some(backupfmt.CommitRef{Seq: unrestSeq, ID: cID})
		kl.SentCommitIDs = nil
		r.Histories[0].State = kl
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return store, prod
}

func TestTakeoverUnrestorableCutFlagInPlan(t *testing.T) {
	store, prod := seedUnrestorableCut(t)
	dryRes, err := runTakeover(t, store, prod, urlOf(store), func(o *TakeoverOptions) { o.DryRun = true })
	if err != nil {
		t.Fatalf("dry-run on unrestorable cut: %v", err)
	}
	if p, ok := dryRes.Plan.Summary.Parent.(TakeoverParentCut); !ok || p.Restorable {
		t.Fatalf("parent = %+v, want an unrestorable cut", dryRes.Plan.Summary.Parent)
	}
}

func TestTakeoverCutTimeLowerLimitWhenLaterThanLocal(t *testing.T) {
	store, prod, l, _ := seedProdWithOneWrite(t)
	// Advance destination cut time strictly past every local entry time of prod.
	later := prod.clk.WallNow().Time().Add(2 * time.Hour)
	prod.clk.Advance(2 * time.Hour)
	l.pass(t)
	// Rewind prod's clock and reset watermarkFloor before running takeover so
	// only AdvanceWatermarkFloor(commit1Cut) can raise it back to later.
	prod.clk = newFakeClock(later.Add(-3 * time.Hour))
	for _, sid := range prod.shards {
		prod.heldTime[sid] = later.Add(-3 * time.Hour)
	}
	prod.watermarkFloor = time.Time{}
	if _, err := runTakeover(t, store, prod, urlOf(store), nil); err != nil {
		t.Fatalf("Takeover: %v", err)
	}
	wantFloor := later.UTC()
	if prod.watermarkFloor.Before(wantFloor) {
		t.Fatalf("watermark floor = %v, want >= parent cut %v", prod.watermarkFloor, wantFloor)
	}
}

func TestTakeoverSentCommitBeforeClosedPlaceIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, prod, _, _ := seedProdWithOneWrite(t)
		copyHost := prod.dataDirCopy()
		lCopy := newLifeWithRetention(t, store, copyHost, time.Hour)
		if err := lCopy.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatal(err)
		}
		copyHost.clk.Advance(3 * time.Hour)
		copyHost.put(t, tenant, "x", "later")
		copyHost.checkpoint(t, copyHost.shards...)
		for _, sid := range copyHost.shards {
			copyHost.heldTime[sid] = copyHost.clk.WallNow().Time()
		}
		lCopy.pass(t)
		runGC(t, lCopy)

		lh, _ := currentDest(t, store)
		fl, hasFloor := lh.Item.ItemFloor().Get()
		if !hasFloor {
			t.Fatal("expected floor after GC")
		}
		// Record a sent commit ID at seq 1 (which is before fl.Closed), and
		// fail the test if ReadCommit tries to read it.
		closedKey, err := backupfmt.CommitKey(lh.Destination, lh.Segments[0].History, 1)
		if err != nil {
			t.Fatal(err)
		}
		rs := NewRecordStore(prod)
		if err := rs.Update(func(r *backupfmt.BackupRecord) error {
			kl := r.Histories[0].State.(backupfmt.KnownLog)
			kl.LastCommit = opt.None[backupfmt.CommitRef]()
			kl.SentCommitIDs = []backupfmt.CommitID{backupfmt.CommitIDOf([]byte("closed"))}
			r.Histories[0].State = kl
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		_ = fl
		guard := newRecordingStore(store)
		guard.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
			if k, ok := key.Get(); ok && op == objstore.OpGet && k == closedKey {
				return errors.New("must not read closed commit before fl.Closed")
			}
			return nil
		}
		res, err := runTakeover(t, guard, prod, urlOf(store), func(o *TakeoverOptions) { o.DryRun = true })
		if err != nil {
			t.Fatalf("dry-run read closed commit: %v", err)
		}
		if res.Plan.Summary.Parent != (TakeoverNoParent{Reason: TakeoverNoCutNoCommit}) {
			t.Fatalf("parent = %+v, want no parent: TakeoverNoCutNoCommit", res.Plan.Summary.Parent)
		}
	})
}

func TestTakeoverDiscardRangeForEarlierHistoryAndInsideCommit(t *testing.T) {
	// Earlier history cut with identical shard ends and cut time must still report a discarded range.
	store, prod, l, tCut := seedProdWithOneWrite(t)
	// Restore back to tCut (in history 1) before history 2 starts, then start history 2
	// with identical shard LSNs and cut time so wc.Cut.History != curHist is the sole difference.
	earlierHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(2*time.Minute)))
	lh1, dest := currentDest(t, store)
	head1, err := lh1.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	h2DH := makeDH(t, prod.history.DatabaseID(), 2, 0x82)
	fl := backupfmt.Floor{
		Closed:     head1.Commit.Commit.Place,
		Oldest:     head1.Commit.Commit.Place,
		OldestTime: head1.Commit.Commit.CutTime,
	}
	base1, err := lh1.State(t.Context(), head1)
	if err != nil {
		t.Fatal(err)
	}
	earlierSrc, _ := loadTestRecord(t, earlierHost).Source.Get()
	plantHistory(t, store, dest, lh1.Index+1, h2DH, opt.Some(earlierSrc.Cut), prod, 1, tCut, 0x83, true, opt.Some(base1), opt.Some(fl))
	lh2, _ := currentDest(t, store)
	head2, err := lh2.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	sameEnds := slices.EqualFunc(head1.Commit.Commit.Ends, head2.Commit.Commit.Ends, func(a, b backupfmt.ShardEnd) bool {
		return a.ShardID == b.ShardID && a.LSN == b.LSN
	})
	if !sameEnds || head1.Commit.Commit.CutTime != head2.Commit.Commit.CutTime {
		t.Fatalf("expected history 2 head to share shard LSNs and cut time with history 1 cut: h1=(%v,%d) h2=(%v,%d)",
			head1.Commit.Commit.Ends, head1.Commit.Commit.CutTime, head2.Commit.Commit.Ends, head2.Commit.Commit.CutTime)
	}
	if err := NewRecordStore(earlierHost).Update(func(r *backupfmt.BackupRecord) error {
		src, _ := r.Source.Get()
		src.Current = lh2.Segments[0].History
		r.Source = opt.Some(src)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dryEarlier, err := runTakeover(t, store, earlierHost, urlOf(store), func(o *TakeoverOptions) { o.DryRun = true })
	if err != nil {
		t.Fatalf("dry-run earlier history: %v", err)
	}
	if !dryEarlier.Plan.Summary.DiscardedFrom.IsSome() || !dryEarlier.Plan.Summary.DiscardedTo.IsSome() {
		t.Fatalf("cut in earlier history must report discarded range, got %+v", dryEarlier.Plan.Summary)
	}

	// Cut strictly inside a commit (same history, same shard ends, earlier ToTime) must report a discarded range.
	lh, _ := currentDest(t, store)
	head, err := lh.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	insideTime := time.Unix(0, int64(head.Commit.Commit.CutTime-1)).UTC()
	if err := NewRecordStore(earlierHost).Update(func(r *backupfmt.BackupRecord) error {
		src, _ := r.Source.Get()
		src.Current = lh.Segments[0].History
		src.Cut = backupfmt.Cut{
			History:  lh.Segments[0].History,
			Seq:      head.Commit.Commit.Place.Seq,
			CommitID: head.Commit.ID,
			ToTime:   backupfmt.UnixNanos(insideTime.UnixNano()),
		}
		r.Source = opt.Some(src)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dryInside, err := runTakeover(t, store, earlierHost, urlOf(store), func(o *TakeoverOptions) { o.DryRun = true })
	if err != nil {
		t.Fatalf("dry-run inside commit: %v", err)
	}
	if !dryInside.Plan.Summary.DiscardedFrom.IsSome() || !dryInside.Plan.Summary.DiscardedTo.IsSome() {
		t.Fatalf("cut inside commit must report discarded range, got %+v", dryInside.Plan.Summary)
	}
	_ = prod
	_ = l
}

func TestTakeoverStopAfterClosedAndEmptiedAfterCreateAndCutBetweenClosedAndOldest(t *testing.T) {
	t.Run("stop_after_closed_saved_leaves_none", func(t *testing.T) {
		store, prod, _, tCut := seedProdWithOneWrite(t)
		rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
		lh, dest := currentDest(t, store)
		ctx2, cancel2 := context.WithCancel(t.Context())
		injected := false
		_, err := Takeover(ctx2, TakeoverOptions{
			Store:           store,
			DestinationName: urlOf(store),
			DestinationURL:  urlOf(store),
			DataDir:         "/data",
			Records:         NewRecordStore(rHost),
			Host:            fakeTakeoverHost{t: t, h: rHost},
			Clock:           rHost.clk,
			Yes:             true,
			Hook: func(st TakeoverHookStage) {
				if st == TakeoverHookBeforeSwitchCreate && !injected {
					injected = true
					fl := backupfmt.Floor{
						Closed:     backupfmt.Place{History: 1, Seq: 1},
						Oldest:     backupfmt.Place{History: 1, Seq: 1},
						OldestTime: backupfmt.UnixNanos(prod.clk.WallNow().Time().UnixNano()),
					}
					writeFakeClose(t, store, dest, lh.Index+1, prod.history, lh.Segments[0].History, fl, prod.clk.WallNow().Time(), 0x73)
				}
				if st == TakeoverHookAfterClosedSaved {
					cancel2()
				}
			},
		})
		if err == nil || !isNoneState(loadTestRecord(t, rHost).Takeover) {
			t.Fatalf("after closed saved stop: err=%v state=%T, want TakeoverNone", err, loadTestRecord(t, rHost).Takeover)
		}
	})

	t.Run("destination_emptied_between_create_and_read_stays_asked", func(t *testing.T) {
		store, _, _, tCut := seedProdWithOneWrite(t)
		rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
		emptied := false
		_, err := runTakeover(t, store, rHost, urlOf(store), func(o *TakeoverOptions) {
			o.Hook = func(st TakeoverHookStage) {
				if st == TakeoverHookAfterSwitchCreate && !emptied {
					emptied = true
					list, _ := store.List(t.Context(), "")
					for _, it := range list {
						_ = store.Delete(t.Context(), it.Key)
					}
				}
			}
		})
		if err == nil || !isAskedState(loadTestRecord(t, rHost).Takeover) {
			t.Fatalf("emptied after create: err=%v state=%T, want TakeoverAsked", err, loadTestRecord(t, rHost).Takeover)
		}
	})

	t.Run("cut_between_closed_and_oldest", func(t *testing.T) {
		store, prod, l, tCut := seedProdWithOneWrite(t)
		prod.clk.Advance(time.Minute)
		prod.put(t, tenant, "x", "after")
		prod.checkpoint(t, prod.shards...)
		for _, sid := range prod.shards {
			prod.heldTime[sid] = prod.clk.WallNow().Time()
		}
		l.pass(t)
		lh, dest := currentDest(t, store)
		head, err := lh.Head(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		rHost, _ := restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(2*time.Minute)))
		src, _ := loadTestRecord(t, rHost).Source.Get()
		// Close place == cut place (not before), oldest == head place (after cut).
		fl := backupfmt.Floor{
			Closed:     backupfmt.Place{History: src.Cut.History.Index, Seq: src.Cut.Seq},
			Oldest:     head.Commit.Commit.Place,
			OldestTime: head.Commit.Commit.CutTime,
		}
		writeFakeClose(t, store, dest, lh.Index+1, prod.history, lh.Segments[0].History, fl, prod.clk.WallNow().Time(), 0x74)
		res, err := runTakeover(t, store, rHost, urlOf(store), nil)
		if err != nil {
			t.Fatalf("takeover with cut between closed and oldest: %v", err)
		}
		if res.Plan.Summary.Parent != (TakeoverNoParent{Reason: TakeoverNoCutClosed}) {
			t.Fatalf("parent = %+v, want no parent: TakeoverNoCutClosed", res.Plan.Summary.Parent)
		}
		assertRestoreWindowWorks(t, store)
	})
}

func TestTakeoverAskedOwnStartFollowedByLaterStartAndDryRunNoMutate(t *testing.T) {
	store, prod, _, _ := seedProdWithOneWrite(t)
	other := prod.dataDirCopy()
	recStore := newRecordingStore(store)
	dropOnce := true
	recStore.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
		if k, ok := key.Get(); ok && strings.HasPrefix(k.String(), "log/") && k.String() != "log/1" && op == objstore.OpPutExclusive && dropOnce {
			dropOnce = false
			return objstore.ErrUnreachable
		}
		return nil
	}
	if _, err := runTakeover(t, recStore, prod, urlOf(store), nil); err == nil {
		t.Fatal("expected undecided error")
	}
	asked := loadTestRecord(t, prod).Takeover.(backupfmt.TakeoverAsked)
	ownStart, err := decodeStartEnvelope(asked.StartBytes)
	if err != nil {
		t.Fatal(err)
	}
	ownKey, err := backupfmt.ItemKey(ownStart.Current.Index, asked.Draft.DestinationID)
	if err != nil {
		t.Fatal(err)
	}
	putObject(t, store, ownKey, asked.StartBytes)

	// Another directory starts history 3 right after own start.
	h3DH := makeDH(t, prod.history.DatabaseID(), 3, 0xa3)
	h3Host := other.dataDirCopy()
	h3Host.history = h3DH
	plantHistory(t, store, asked.Draft.DestinationID, ownStart.Current.Index+1, h3DH, opt.None[backupfmt.Cut](), h3Host, 1, prod.clk.WallNow().Time(), 0xa4, true, opt.None[backupfmt.BaseState](), opt.None[backupfmt.Floor]())

	// --dry-run must NOT mutate backup-state (no superseded mark written).
	before := append([]byte(nil), hBytes(prod)...)
	dryRes, err := runTakeover(t, store, prod, urlOf(store), func(o *TakeoverOptions) { o.DryRun = true })
	if err == nil || dryRes.Plan.RunState != (TakeoverRunAsked{Outcome: AskedLost}) {
		t.Fatalf("dry-run asked own+later = (%+v, %v), want AskedLost", dryRes.Plan.RunState, err)
	}
	if !bytes.Equal(before, hBytes(prod)) {
		t.Fatal("dry-run mutated backup-state bytes before superseded refusal")
	}
	// Real run clears to none and writes superseded mark for history 3.
	if _, err := runTakeover(t, store, prod, urlOf(store), nil); err == nil {
		t.Fatal("expected lost error")
	}
	if !isNoneState(loadTestRecord(t, prod).Takeover) {
		t.Fatalf("state = %T, want TakeoverNone", loadTestRecord(t, prod).Takeover)
	}
	assertSupersededMark(t, prod, prod.history, 3)

	// Also verify --dry-run before Step-1 superseded refusal leaves record bytes identical.
	store2, prod2, _, _ := seedProdWithOneWrite(t)
	lh2, dest2 := currentDest(t, store2)
	h2DH := makeDH(t, prod2.history.DatabaseID(), 2, 0xb2)
	h2Host := prod2.dataDirCopy()
	h2Host.history = h2DH
	plantHistory(t, store2, dest2, lh2.Index+1, h2DH, opt.None[backupfmt.Cut](), h2Host, 1, prod2.clk.WallNow().Time(), 0xb3, true, opt.None[backupfmt.BaseState](), opt.None[backupfmt.Floor]())
	before2 := append([]byte(nil), hBytes(prod2)...)
	if _, err := runTakeover(t, store2, prod2, urlOf(store2), func(o *TakeoverOptions) { o.DryRun = true }); err == nil {
		t.Fatal("expected superseded refusal in dry-run")
	}
	if !bytes.Equal(before2, hBytes(prod2)) {
		t.Fatal("dry-run Step-1 superseded refusal modified backup-state bytes")
	}
}

func TestTakeoverStateMatrix(t *testing.T) {
	states := []string{"none", "sending", "asked", "won"}
	actions := []string{"dry-run", "open", "answer-n", "sigint", "sigterm", "unreachable", "run"}
	for _, st := range states {
		for _, act := range actions {
			t.Run(st+"_"+act, func(t *testing.T) {
				store, prod, _, tCut := seedProdWithOneWrite(t)
				h := prod
				if st == "asked" || st == "won" {
					h, _ = restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(tCut.Add(time.Minute)))
				}
				switch st {
				case "none":
				case "sending":
					if err := NewRecordStore(h).Update(func(r *backupfmt.BackupRecord) error {
						r.Takeover = backupfmt.TakeoverSending{Draft: backupfmt.TakeoverDraft{
							URL:           urlOf(store),
							DestinationID: storeDest(t, store),
							LastItemIndex: 1,
							LastItemID:    itemIDFromDest(t, store),
							HistoryID:     makeHistoryID(t, 0x61),
							Summary: backupfmt.TakeoverSummary{
								DatabaseID:            h.history.DatabaseID(),
								PreviousHistoryNumber: 1,
								HistoryNumber:         2,
								HistoryID:             makeHistoryID(t, 0x61),
								SourceKind:            backupfmt.TakeoverSourceExisting,
								Parent:                backupfmt.TakeoverNoParent{Reason: backupfmt.TakeoverNoCutNoCommit},
							},
						}}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				case "asked":
					ctxStop, cancelStop := context.WithCancel(t.Context())
					_, _ = Takeover(ctxStop, TakeoverOptions{
						Store:           store,
						DestinationName: urlOf(store),
						DestinationURL:  urlOf(store),
						DataDir:         "/data",
						Records:         NewRecordStore(h),
						Host:            fakeTakeoverHost{t: t, h: h},
						Clock:           h.clk,
						Yes:             true,
						Hook: func(s TakeoverHookStage) {
							if s == TakeoverHookAfterAskedSaved {
								cancelStop()
							}
						},
					})
				case "won":
					if _, err := runTakeover(t, store, h, urlOf(store), nil); err != nil {
						t.Fatal(err)
					}
				}
				beforeRec := append([]byte(nil), hBytes(h)...)
				beforeLog, _ := currentDest(t, store)

				switch act {
				case "dry-run":
					_, err := runTakeover(t, store, h, urlOf(store), func(o *TakeoverOptions) { o.DryRun = true })
					if err != nil {
						t.Fatalf("dry-run err = %v", err)
					}
					if !bytes.Equal(beforeRec, hBytes(h)) {
						t.Fatal("dry-run modified record")
					}
					afterLog, _ := currentDest(t, store)
					if afterLog.Index != beforeLog.Index {
						t.Fatalf("dry-run changed log index %d -> %d", beforeLog.Index, afterLog.Index)
					}
				case "open":
					openErr := CheckRecordForOpen(NewRecordStore(h), "/data")
					wantRefuse := st == "sending" || st == "asked"
					if (openErr != nil) != wantRefuse {
						t.Fatalf("CheckRecordForOpen(%s) = %v, wantRefuse=%t", st, openErr, wantRefuse)
					}
				case "answer-n":
					_, err := runTakeover(t, store, h, urlOf(store), func(o *TakeoverOptions) {
						o.Yes = false
						o.Confirm = func(TakeoverPlan) (bool, error) { return false, nil }
					})
					switch st {
					case "none", "sending":
						if !errors.Is(err, ErrTakeoverCanceled) || !isNoneState(loadTestRecord(t, h).Takeover) {
							t.Fatalf("answer-n(%s): err=%v state=%T", st, err, loadTestRecord(t, h).Takeover)
						}
					case "asked", "won":
						if err != nil || !isWonState(loadTestRecord(t, h).Takeover) {
							t.Fatalf("answer-n(%s) must proceed without asking: err=%v state=%T", st, err, loadTestRecord(t, h).Takeover)
						}
					}
				case "sigint", "sigterm":
					cCtx, cancel := context.WithCancel(t.Context())
					cancel()
					_, err := Takeover(cCtx, TakeoverOptions{
						Store:           store,
						DestinationName: urlOf(store),
						DestinationURL:  urlOf(store),
						DataDir:         "/data",
						Records:         NewRecordStore(h),
						Host:            fakeTakeoverHost{t: t, h: h},
						Clock:           h.clk,
						Yes:             true,
					})
					switch st {
					case "none", "sending":
						if !errors.Is(err, ErrTakeoverCanceled) || !isNoneState(loadTestRecord(t, h).Takeover) {
							t.Fatalf("%s(%s): err=%v state=%T", act, st, err, loadTestRecord(t, h).Takeover)
						}
					case "asked":
						if err == nil || !isAskedState(loadTestRecord(t, h).Takeover) {
							t.Fatalf("%s(asked): err=%v state=%T", act, err, loadTestRecord(t, h).Takeover)
						}
					case "won":
						if err == nil || !isWonState(loadTestRecord(t, h).Takeover) {
							t.Fatalf("%s(won): err=%v state=%T", act, err, loadTestRecord(t, h).Takeover)
						}
					}
				case "unreachable":
					unreach := &outageStore{Store: store, stopAt: backupfmt.FirstItemKey()}
					_, err := runTakeover(t, unreach, h, urlOf(store), nil)
					if err == nil {
						t.Fatalf("unreachable(%s) unexpectedly succeeded", st)
					}
					switch st {
					case "none", "sending":
						if !isNoneState(loadTestRecord(t, h).Takeover) {
							t.Fatalf("unreachable(%s): state=%T, want none", st, loadTestRecord(t, h).Takeover)
						}
					case "asked":
						if !isAskedState(loadTestRecord(t, h).Takeover) {
							t.Fatalf("unreachable(asked): state=%T, want asked", loadTestRecord(t, h).Takeover)
						}
					case "won":
						if !isWonState(loadTestRecord(t, h).Takeover) {
							t.Fatalf("unreachable(won): state=%T, want won", loadTestRecord(t, h).Takeover)
						}
					}
				case "run":
					res, err := runTakeover(t, store, h, urlOf(store), nil)
					if err != nil {
						t.Fatalf("run(%s): %v", st, err)
					}
					if res.Plan.Summary.HistoryNumber != 2 || !isWonState(loadTestRecord(t, h).Takeover) {
						t.Fatalf("run(%s): res=%+v state=%T", st, res, loadTestRecord(t, h).Takeover)
					}
				}
			})
		}
	}
}

// seedNoCommit leaves a data directory that knows the destination but no commit
// of its own.
func seedNoCommit(t *testing.T) (*objstore.Mem, *fakeHost) {
	t.Helper()
	store, prod, _, _ := seedProdWithOneWrite(t)
	if err := NewRecordStore(prod).Update(func(r *backupfmt.BackupRecord) error {
		kl, ok := r.Histories[0].State.(backupfmt.KnownLog)
		if !ok {
			return fmt.Errorf("history state is %T, want KnownLog", r.Histories[0].State)
		}
		kl.LastCommit = opt.None[backupfmt.CommitRef]()
		kl.SentCommitIDs = nil
		r.Histories[0].State = kl
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return store, prod
}

// The plan of an asked or won data directory is built from the saved draft, and
// it shows the same parent as the plan of the first run.
func TestTakeoverDryRunKeepsParentInAskedAndWon(t *testing.T) {
	for name, tc := range map[string]struct {
		seed func(*testing.T) (*objstore.Mem, *fakeHost)
		want func(TakeoverParent) bool
	}{
		"no_commit": {seedNoCommit, func(p TakeoverParent) bool {
			return p == TakeoverNoParent{Reason: TakeoverNoCutNoCommit}
		}},
		"cut_closed": {seedClosedLastCommit, func(p TakeoverParent) bool {
			return p == TakeoverNoParent{Reason: TakeoverNoCutClosed}
		}},
		"unrestorable_cut": {seedUnrestorableCut, func(p TakeoverParent) bool {
			cut, ok := p.(TakeoverParentCut)
			return ok && !cut.Restorable
		}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store, prod := tc.seed(t)
				dryRun := func(o *TakeoverOptions) { o.DryRun = true }
				fresh, err := runTakeover(t, store, prod, urlOf(store), dryRun)
				if err != nil {
					t.Fatalf("fresh dry run: %v", err)
				}
				if !tc.want(fresh.Plan.Summary.Parent) {
					t.Fatalf("fresh parent = %+v", fresh.Plan.Summary.Parent)
				}

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if _, err := Takeover(ctx, TakeoverOptions{
					Store: store, DestinationName: urlOf(store), DestinationURL: urlOf(store), DataDir: "/data",
					Records: NewRecordStore(prod), Host: fakeTakeoverHost{t: t, h: prod}, Clock: prod.clk, Yes: true,
					Hook: func(s TakeoverHookStage) {
						if s == TakeoverHookAfterAskedSaved {
							cancel()
						}
					},
				}); err == nil {
					t.Fatal("takeover canceled after asked succeeded")
				}
				asked, err := runTakeover(t, store, prod, urlOf(store), dryRun)
				if err != nil {
					t.Fatalf("asked dry run: %v", err)
				}
				if _, ok := asked.Plan.RunState.(TakeoverRunAsked); !ok {
					t.Fatalf("run state = %T, want asked", asked.Plan.RunState)
				}
				if asked.Plan.Summary.Parent != fresh.Plan.Summary.Parent {
					t.Errorf("asked parent = %+v, want %+v", asked.Plan.Summary.Parent, fresh.Plan.Summary.Parent)
				}

				unchecked, err := runTakeover(t, store, prod, urlOf(store), func(o *TakeoverOptions) {
					o.DryRun = true
					o.ExpectedHistory = opt.Some[ids.HistoryNumber](9)
				})
				if err == nil || unchecked.Plan.RunState != (TakeoverRunAsked{Outcome: AskedNotChecked}) {
					t.Errorf("wrong expected history: run state = %+v, err = %v, want AskedNotChecked", unchecked.Plan.RunState, err)
				}
				if unchecked.Plan.Summary.Parent != fresh.Plan.Summary.Parent {
					t.Errorf("unchecked asked parent = %+v, want %+v", unchecked.Plan.Summary.Parent, fresh.Plan.Summary.Parent)
				}

				if _, err := runTakeover(t, store, prod, urlOf(store), nil); err != nil {
					t.Fatalf("resume: %v", err)
				}
				won, err := runTakeover(t, store, prod, urlOf(store), dryRun)
				if err != nil {
					t.Fatalf("won dry run: %v", err)
				}
				if won.Plan.RunState != (TakeoverRunWon{Outcome: WonOwn}) {
					t.Fatalf("run state = %+v, want won", won.Plan.RunState)
				}
				if won.Plan.Summary.Parent != fresh.Plan.Summary.Parent {
					t.Errorf("won parent = %+v, want %+v", won.Plan.Summary.Parent, fresh.Plan.Summary.Parent)
				}

				wrong, err := runTakeover(t, store, prod, urlOf(store), func(o *TakeoverOptions) {
					o.DryRun = true
					o.ExpectedHistory = opt.Some[ids.HistoryNumber](9)
				})
				if err == nil || wrong.Plan.RunState != (TakeoverRunWon{Outcome: WonNotChecked}) {
					t.Errorf("wrong expected history: run state = %+v, err = %v, want WonNotChecked", wrong.Plan.RunState, err)
				}
			})
		})
	}
}

// A restore to exactly the oldest restorable time, followed by a takeover,
// leaves the oldest commit as the answer for that time. Commit 1 of the new
// history must not take it over, with or without a log floor.
func TestTakeoverAtOldestTimeKeepsOldestSearchable(t *testing.T) {
	for name, withFloor := range map[string]bool{"without_floor": false, "with_floor": true} {
		t.Run(name, func(t *testing.T) {
			store, prod, l, _ := seedProdWithOneWrite(t)
			if withFloor {
				l.retention = time.Second
				prod.clk.Advance(time.Minute)
				prod.put(t, tenant, "x", "3")
				prod.checkpoint(t, prod.shards...)
				for _, sid := range prod.shards {
					prod.heldTime[sid] = prod.clk.WallNow().Time()
				}
				l.pass(t)
				runGC(t, l)
			}
			before, err := OpenSnapshotReader(t.Context(), store)
			if err != nil {
				t.Fatal(err)
			}
			oldestTime := before.Window().TMin
			lhBefore, _ := currentDest(t, store)
			if _, ok := lhBefore.Item.ItemFloor().Get(); ok != withFloor {
				t.Fatalf("log floor present = %t, want %t", ok, withFloor)
			}
			oldest, ok, err := lhBefore.Oldest(t.Context())
			if err != nil || !ok {
				t.Fatalf("oldest = (%t, %v)", ok, err)
			}

			at := time.Unix(0, int64(oldestTime)).UTC()
			h, _ := restoreIntoFakeHost(t, store, opt.Some(at), newFakeClock(at))
			for _, sid := range h.shards {
				h.heldTime[sid] = at
			}
			if _, err := runTakeover(t, store, h, urlOf(store), nil); err != nil {
				t.Fatalf("takeover: %v", err)
			}

			after, _ := currentDest(t, store)
			got, ok, err := after.Search(t.Context(), oldestTime)
			if err != nil || !ok {
				t.Fatalf("search = (%t, %v)", ok, err)
			}
			if got.Commit.Commit.Place != oldest.Commit.Commit.Place {
				t.Errorf("Search(%d) = %v, want the oldest commit %v", oldestTime, got.Commit.Commit.Place, oldest.Commit.Commit.Place)
			}
		})
	}
}
