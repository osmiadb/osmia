package backup

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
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
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

func TestWalFromNewShardAfterRetentionClose(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	for range 15 {
		h.clk.Advance(time.Minute)
		h.put(t, tenant, "x", "v")
		s.pass(t)
	}
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "v2")
	h.checkpoint(t, h.shards...)
	for _, sh := range h.shards {
		s.enqueueBase(sh)
	}
	s.pass(t)
	h.clk.Advance(time.Second)
	s.pass(t)
	h.clk.Advance(2 * time.Hour)
	s.nextGC = clock.Mono{}
	s.pass(t) // close old past abandoned bootSeq
	h.clk.Advance(2 * time.Hour)
	s.nextGC = clock.Mono{}
	s.pass(t) // sweep abandoned manifest
	s.pass(t)
	known, ok := s.led.Item()
	if !ok {
		t.Fatal("missing known item")
	}
	fl, hasFloor := known.Item.ItemFloor().Get()
	if !hasFloor || fl.Closed.Seq <= 1 {
		t.Fatalf("expected Floor.Closed.Seq > 1, got %+v", fl)
	}
	lh, err := s.led.History()
	if err != nil {
		t.Fatal(err)
	}
	c1Key, err := backupfmt.CommitKey(lh.Destination, lh.Segments[0].History, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(t.Context(), c1Key); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("expected commit 1 deleted, got %v", err)
	}

	shard2 := shardmap.DataShardID(2)
	h.shards = append(h.shards, shard2)
	h.put(t, shard2, "a", "1")
	h.checkpoint(t, shard2)
	cpLSN := h.heldLSN[shard2]
	h.put(t, shard2, "b", "2")
	h.put(t, shard2, "c", "3")
	h.heldLSN[shard2] = cpLSN
	now := h.clk.WallNow().Time()
	s.startPass(ids.StampOf(now), ids.EpochMicrosOf(now), true)
	for s.Shipper.pass != nil {
		if err := s.stepPass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	s.enqueueBase(shard2)
	for range 30 {
		if s.base == nil && len(s.baseQueue) == 0 {
			break
		}
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatalf("stepBase for new shard after retention close failed: %v", err)
		}
	}
}

func TestLookFailureRecoversAndNextOutageFails(t *testing.T) {
	store, h := newRecordingStore(objstore.NewMem()), realHost(t)
	l := startLife(t, store, h)
	fail := true
	store.onAction = func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
		if op == objstore.OpGet && fail {
			fail = false
			return objstore.ErrUnreachable
		}
		return nil
	}
	l.nextLook = clock.Mono{}
	l.nextWAL = l.now().mono.Add(time.Hour)
	if _, err := l.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := countEvent(l.logs.String(), "backup_failing"); got != 1 {
		t.Fatalf("backup_failing after transient look failure = %d, want 1", got)
	}
	l.nextLook = clock.Mono{}
	l.nextWAL = l.now().mono.Add(time.Hour)
	if _, err := l.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := countEvent(l.logs.String(), "backup_recovered"); got != 1 {
		t.Fatalf("backup_recovered after look recovery = %d, want 1\nlogs:\n%s", got, l.logs)
	}
	store.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error { return objstore.ErrUnreachable }
	h.put(t, tenant, "x", "w")
	l.nextWAL = clock.Mono{}
	for range 10 {
		if _, err := l.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if got := countEvent(l.logs.String(), "backup_failing"); got != 2 {
		t.Fatalf("backup_failing on second outage = %d, want 2\nlogs:\n%s", got, l.logs)
	}
}

func TestGapEventsWithLostAnswers(t *testing.T) {
	run := func(t *testing.T, loseStart, loseEnd bool) (started, recovered int) {
		store, h := newRecordingStore(objstore.NewMem()), realHost(t)
		l := startLife(t, store, h)
		l.nextGC = l.now().mono.Add(1000 * time.Hour)
		h.put(t, tenant, "x", "0")
		l.pass(t)
		h.clk.Advance(time.Second)
		h.put(t, tenant, "x", "1")
		h.put(t, tenant, "x", "2")
		h.reclaimedBelow[tenant] = logentry.LSN(len(h.entries[tenant]))
		lose := func() {
			done := false
			store.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
				if k, ok := key.Get(); ok && op == objstore.OpPutExclusive && isCommit(k) && !done {
					done = true
					return objstore.ErrUnreachable
				}
				return nil
			}
		}
		h.diskFull = true
		if loseStart {
			lose()
		}
		l.pass(t)
		l.pass(t)
		h.clk.Advance(time.Second)
		l.pass(t)
		if !l.Stats().Unrestorable {
			t.Fatal("expected unrestorable")
		}
		started = countEvent(l.logs.String(), "backup_unrestorable_started")
		h.checkpoint(t, tenant)
		h.diskFull = false
		l.enqueueBase(tenant)
		for len(l.uploaded) == 0 {
			if _, err := l.stepBase(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if loseEnd {
			lose()
		}
		for range 4 {
			h.clk.Advance(2 * time.Second)
			h.put(t, tenant, "y", "z")
			l.pass(t)
		}
		if l.Stats().Unrestorable {
			t.Fatal("still unrestorable")
		}
		return started, countEvent(l.logs.String(), "backup_unrestorable_recovered")
	}
	for _, c := range [][2]bool{{false, false}, {true, false}, {false, true}} {
		s, r := run(t, c[0], c[1])
		if s != 1 || r != 1 {
			t.Errorf("loseStart=%t loseEnd=%t: started=%d recovered=%d, want 1 and 1", c[0], c[1], s, r)
		}
	}
}

func TestUnrestorablePersistsAcrossRestartAfterEqualCut(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.put(t, tenant, "x", "0")
	l.pass(t)
	h.clk.Advance(time.Second)
	h.put(t, tenant, "x", "1")
	h.put(t, tenant, "x", "2")
	h.reclaimedBelow[tenant] = logentry.LSN(len(h.entries[tenant]))
	h.checkpoint(t, tenant)
	cut, date, _ := h.CloseCut(t.Context())
	l.startPass(cut, date, true)
	for l.Shipper.pass != nil {
		if err := l.stepPass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	l.enqueueBase(tenant)
	for len(l.uploaded) == 0 {
		if _, err := l.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	prevLast, _ := l.led.Last().Get()
	eqCut := time.Unix(0, int64(prevLast.Commit.CutTime)).UTC()
	l.startPass(ids.StampOf(eqCut), ids.EpochMicrosOf(eqCut), true)
	for l.Shipper.pass != nil {
		if err := l.stepPass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if !l.Stats().Unrestorable {
		t.Fatal("expected Unrestorable=true before restart")
	}
	l2 := newLife(t, store, h)
	if err := l2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	last2, _ := l2.led.Last().Get()
	if last2.Commit.Restorable {
		t.Fatal("expected last commit after boot to remain Restorable=false")
	}
	if !l2.Stats().Unrestorable {
		t.Fatal("Stats().Unrestorable dropped to false after restart with Restorable=false equal-cut commit")
	}
	h.clk.Advance(2 * time.Second)
	l2.pass(t)
	if l2.Stats().Unrestorable {
		t.Fatal("Stats().Unrestorable stayed true after strictly later restorable commit")
	}
	if countEvent(l2.logs.String(), "backup_unrestorable_recovered") != 1 {
		t.Errorf("expected backup_unrestorable_recovered after restart healing commit, logs:\n%s", l2.logs)
	}
}

func TestRangeReadDoesNotBlockWALAndResolvesAfterBoot(t *testing.T) {
	// Corrupt commit 2 before restart: WAL shipping must keep advancing.
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(1000 * time.Hour)
	for range 3 {
		h.clk.Advance(time.Minute)
		h.put(t, tenant, "x", "v")
		l.pass(t)
	}
	lh, _ := l.led.History()
	k, _ := backupfmt.CommitKey(lh.Destination, lh.Segments[0].History, 2)
	raw, err := store.Get(t.Context(), k)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 1
	if err := store.Put(t.Context(), k, raw); err != nil {
		t.Fatal(err)
	}
	n := newLife(t, store, h)
	n.nextGC = n.now().mono.Add(1000 * time.Hour)
	if err := n.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	made, _ := n.led.Made()
	h.put(t, tenant, "x", "new")
	for range 30 {
		h.clk.Advance(2 * time.Second)
		n.nextWAL = clock.Mono{}
		if _, err := n.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	after, _ := n.led.Made()
	if after <= made {
		t.Fatalf("range read failure blocked WAL shipping: made stayed %d", made)
	}

	// Healthy restart populates RestorableFrom after boot via resolveRangePending (guards S17).
	store2, h2 := objstore.NewMem(), realHost(t)
	l2 := startLife(t, store2, h2)
	l2.nextGC = l2.now().mono.Add(1000 * time.Hour)
	h2.clk.Advance(time.Minute)
	h2.put(t, tenant, "x", "ok")
	l2.pass(t)
	n2 := newLife(t, store2, h2)
	n2.nextGC = n2.now().mono.Add(1000 * time.Hour)
	if err := n2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	n2.nextWAL = n2.now().mono.Add(time.Hour)
	n2.nextLook = n2.now().mono.Add(time.Hour)
	if _, err := n2.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !n2.Stats().RestorableFrom.IsSome() {
		t.Error("RestorableFrom stayed None after post-boot range lookup Step")
	}
}

func TestFailedCommitDoesNotMutateCachedOldestTime(t *testing.T) {
	store, h := &failCommitStore{Store: objstore.NewMem()}, realHost(t)
	l := newLife(t, store, h)
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Upload initial bases so the next commit would be the first restorable commit.
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, h.shards...)
	for _, sh := range h.shards {
		l.enqueueBase(sh)
	}
	for l.base != nil || len(l.baseQueue) > 0 {
		if _, err := l.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	// A commit that first holds the bases is not restorable, and the one after
	// it is.
	h.clk.Advance(time.Second)
	l.pass(t)
	if l.cachedRestorableTo.IsSome() {
		t.Fatal("a restorable commit landed before the failing one")
	}
	h.clk.Advance(time.Second)
	l.cachedOldestTime = opt.None[backupfmt.UnixNanos]()
	var candidate []byte
	store.fail = func(data []byte) { candidate = bytes.Clone(data) }
	cut, date, err := h.CloseCut(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	l.startPass(cut, date, true)
	var commitErr error
	for l.Shipper.pass != nil {
		if err := l.stepPass(t.Context()); err != nil {
			commitErr = err
			break
		}
	}
	if !errors.Is(commitErr, objstore.ErrUnreachable) {
		t.Fatalf("expected commit failure, got %v", commitErr)
	}
	_, payload, err := backupfmt.DecodeEnvelope(candidate)
	if err != nil {
		t.Fatal(err)
	}
	commit, _, err := backupfmt.DecodeCommit(payload)
	if err != nil {
		t.Fatal(err)
	}
	if !commit.Restorable {
		t.Fatal("the failed commit is not restorable, so it cannot set cachedOldestTime")
	}
	if l.cachedOldestTime.IsSome() {
		t.Fatalf("failed Commit polluted cachedOldestTime = %v", l.cachedOldestTime)
	}
}

// failCommitStore fails every commit write once fail is set, after handing it
// the bytes of the commit.
type failCommitStore struct {
	objstore.Store
	fail func(data []byte)
}

func (s *failCommitStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if isCommit(key) && s.fail != nil {
		s.fail(data)
		return objstore.ErrUnreachable
	}
	return s.Store.PutExclusive(ctx, key, data)
}

func TestGapErrorReportsNearestRestorableBounds(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.put(t, tenant, "x", "0")
	l.pass(t)
	beforeCommit, _ := l.led.Last().Get()
	h.clk.Advance(time.Second)
	h.put(t, tenant, "x", "1")
	inside := h.clk.WallNow().Time()
	h.put(t, tenant, "x", "2")
	h.reclaimedBelow[tenant] = logentry.LSN(len(h.entries[tenant]))
	h.checkpoint(t, tenant)
	l.pass(t)
	h.clk.Advance(time.Minute)
	l.pass(t)
	h.clk.Advance(time.Minute)
	l.pass(t)
	// Find the last unrestorable commit right before the healing restorable commit.
	allCommits := commits(t, store)
	var lastGapCut time.Time
	for _, c := range allCommits {
		if !c.Commit.Restorable && c.Commit.LastRestorable.IsSome() {
			lastGapCut = time.Unix(0, int64(c.Commit.CutTime)).UTC()
		}
	}
	if lastGapCut.IsZero() {
		t.Fatal("missing unrestorable commit after gap")
	}

	_, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/out", ToTime: opt.Some(inside)})
	gapErr, ok := errors.AsType[*GapError](err)
	if !ok {
		t.Fatalf("expected *GapError, got %v", err)
	}
	afterNS, hasAfter := gapErr.After.Get()
	if !hasAfter || afterNS != beforeCommit.Commit.CutTime {
		t.Fatalf("GapError.After = (%d, %t), want %d", afterNS, hasAfter, beforeCommit.Commit.CutTime)
	}
	untilNS, hasUntil := gapErr.Until.Get()
	wantUntil := backupfmt.UnixNanos(lastGapCut.Add(time.Nanosecond).UnixNano())
	if !hasUntil || untilNS != wantUntil {
		t.Fatalf("GapError.Until = (%s, %t), want %s", time.Unix(0, int64(untilNS)).UTC(), hasUntil, lastGapCut.Add(time.Nanosecond))
	}
	if _, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/ok", ToTime: opt.Some(lastGapCut.Add(time.Nanosecond))}); err != nil {
		t.Fatalf("Restore at GapError.Until failed: %v", err)
	}
	if _, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/gap", ToTime: opt.Some(lastGapCut)}); err == nil {
		t.Fatal("Restore at GapError.Until-1ns succeeded")
	}
}

func TestRestoreMissingWALObjectAndValidationErrors(t *testing.T) {
	setup := func(t *testing.T) (*objstore.Mem, *fakeHost, backupfmt.ObjectKey, []backupfmt.ObjectKey) {
		t.Helper()
		store, h := objstore.NewMem(), realHost(t)
		l := startLife(t, store, h)
		h.put(t, tenant, "x", strings.Repeat("a", 3*inlineWALBytes))
		l.pass(t)
		var wal backupfmt.ObjectKey
		last, _ := l.led.Last().Get()
		for _, w := range last.Commit.WAL {
			if o, ok := w.Payload.(backupfmt.ObjectWAL); ok {
				wal = o.Key
			}
		}
		h.put(t, tenant, "x", "b")
		l.pass(t)
		h.put(t, tenant, "x", "c")
		l.pass(t)
		var cs []backupfmt.ObjectKey
		objs, _ := store.List(t.Context(), "")
		for _, o := range objs {
			if isCommit(o.Key) {
				cs = append(cs, o.Key)
			}
		}
		return store, h, wal, cs
	}

	t.Run("missing_external_wal_returns_lsn_gap", func(t *testing.T) {
		store, _, wal, _ := setup(t)
		if err := store.Delete(t.Context(), wal); err != nil {
			t.Fatal(err)
		}
		_, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/o"})
		ge, ok := errors.AsType[*LSNGapError](err)
		if !ok {
			t.Fatalf("err = %v (%T), want *LSNGapError", err, err)
		}
		if ge.MissingFirst == 0 || ge.MissingLast < ge.MissingFirst || !ge.PrevTime.IsSome() || !ge.NextTime.IsSome() {
			t.Fatalf("incomplete LSNGapError: %+v", ge)
		}
	})

	t.Run("damaged_commits_report_key_and_offset", func(t *testing.T) {
		for _, idx := range []int{-2, -1} {
			store, _, _, cs := setup(t)
			target := cs[len(cs)+idx]
			raw, err := store.Get(t.Context(), target)
			if err != nil {
				t.Fatal(err)
			}
			raw[len(raw)-1] ^= 1
			if err := store.Put(t.Context(), target, raw); err != nil {
				t.Fatal(err)
			}
			_, err = Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/o"})
			ae, ok := errors.AsType[*ArchiveError](err)
			if !ok || !ae.Key.IsSome() || !ae.Offset.IsSome() {
				t.Errorf("idx=%d err = %v, want *ArchiveError with Key and Offset", idx, err)
			}
		}
	})

	t.Run("unknown_version_wrong_lsn_wrong_db", func(t *testing.T) {
		store, h, wal, _ := setup(t)
		orig, err := store.Get(t.Context(), wal)
		if err != nil {
			t.Fatal(err)
		}
		// Unknown envelope version.
		badVer := slices.Clone(orig)
		badVer[8] = 99
		if err := store.Put(t.Context(), wal, badVer); err != nil {
			t.Fatal(err)
		}
		if _, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/o"}); err == nil {
			t.Error("accepted unknown envelope version")
		} else if ae, ok := errors.AsType[*ArchiveError](err); !ok || !ae.Offset.IsSome() {
			t.Errorf("unknown version err = %v, want *ArchiveError with Offset", err)
		}
		// Wrong WAL database ID (guards R5).
		otherDB, err := ids.NewDatabaseID(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		_, payload, err := backupfmt.DecodeEnvelope(orig)
		if err != nil {
			t.Fatal(err)
		}
		wrongEnv, err := backupfmt.EncodeEnvelope(otherDB, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(t.Context(), wal, wrongEnv); err != nil {
			t.Fatal(err)
		}
		if _, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/o"}); err == nil {
			t.Error("accepted WAL object from another database (R5)")
		}
		// Wrong frame LSN inside WAL object (guards R4).
		frames, err := DecodeWALFrames(payload)
		if err != nil || len(frames) == 0 {
			t.Fatalf("DecodeWALFrames: %v len=%d", err, len(frames))
		}
		badMeta := frames[0].Meta
		badMeta.LSN += 10
		badPayload, err := EncodeWALFrame(nil, badMeta, frames[0].Entry)
		if err != nil {
			t.Fatal(err)
		}
		badEnv, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), badPayload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(t.Context(), wal, badEnv); err != nil {
			t.Fatal(err)
		}
		if _, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/o"}); err == nil {
			t.Error("accepted WAL frame with wrong LSN (R4)")
		} else if _, ok := errors.AsType[*ArchiveError](err); !ok {
			t.Errorf("wrong WAL frame LSN err = %v (%T), want *ArchiveError (R4)", err, err)
		}
		// Wrong base object database ID (guards R6).
		if err := store.Put(t.Context(), wal, orig); err != nil {
			t.Fatal(err)
		}
		r, err := OpenSnapshotReader(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		bf := r.BaseManifests(tenant)[0].Files[0]
		_ = r.Close()
		bfKey, _ := bf.Object.Get()
		bOrig, _ := store.Get(t.Context(), bfKey)
		_, bPayload, _ := backupfmt.DecodeEnvelope(bOrig)
		bWrong, _ := backupfmt.EncodeEnvelope(otherDB, bPayload)
		if err := store.Put(t.Context(), bfKey, bWrong); err != nil {
			t.Fatal(err)
		}
		if _, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/o"}); err == nil {
			t.Error("accepted base object from another database (R6)")
		}
		// Wrong manifest envelope database ID (guards L5).
		if err := store.Put(t.Context(), bfKey, bOrig); err != nil {
			t.Fatal(err)
		}
		r2, err := OpenSnapshotReader(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		manKey := r2.db.bases[tenant][0].key
		_ = r2.Close()
		mOrig, _ := store.Get(t.Context(), manKey)
		_, mPayload, _ := backupfmt.DecodeEnvelope(mOrig)
		mWrong, _ := backupfmt.EncodeEnvelope(otherDB, mPayload)
		if err := store.Put(t.Context(), manKey, mWrong); err != nil {
			t.Fatal(err)
		}
		if _, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/o"}); err == nil {
			t.Error("accepted base manifest envelope from another database (L5)")
		}
	})
}

func TestRetentionRoundBoundNeverExceedsSweepBatch(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	lh, err := l.led.History()
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	boot, _ := l.led.BootSeq()
	for i := range sweepBatch + 1500 {
		k, err := backupfmt.FileKey(lh.Destination, lh.Segments[0].History, boot, tenant, backupfmt.ObjectSeq(i+1), sha256.Sum256([]byte{byte(i), byte(i >> 8)}))
		if err != nil {
			t.Fatal(err)
		}
		if err := store.PutExclusive(t.Context(), k, env); err != nil {
			t.Fatal(err)
		}
	}
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "live")
	h.checkpoint(t, h.shards...)
	l = newLife(t, store, h)
	l.nextGC = l.now().mono.Add(1000 * time.Hour)
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, sh := range h.shards {
		l.enqueueBase(sh)
	}
	l.pass(t)
	h.clk.Advance(time.Second)
	l.pass(t)
	h.clk.Advance(2 * time.Hour)
	l.nextGC = clock.Mono{}
	l.pass(t)
	h.clk.Advance(2 * time.Hour)
	l.nextGC = clock.Mono{}
	most := 0
	for range 40000 {
		if _, err := l.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
		if l.gc != nil {
			most = max(most, len(l.gc.objects)+len(l.gc.aborts))
		} else if l.nextGC.Sub(l.now().mono) > 0 {
			break
		}
	}
	if most != sweepBatch {
		t.Fatalf("most queued delete names = %d, want exact cap %d", most, sweepBatch)
	}
}

func TestDamagedOrMissingManifestDoesNotBlockNewBases(t *testing.T) {
	for _, remove := range []bool{false, true} {
		name := "corrupt"
		if remove {
			name = "missing"
		}
		t.Run(name, func(t *testing.T) {
			store, h := objstore.NewMem(), realHost(t)
			l := startLife(t, store, h)
			h.clk.Advance(time.Minute)
			l.pass(t)
			b, _ := baseOf(l.led.State(), tenant).Get()
			if remove {
				if err := store.Delete(t.Context(), b.Manifest); err != nil {
					t.Fatal(err)
				}
			} else {
				raw, err := store.Get(t.Context(), b.Manifest)
				if err != nil {
					t.Fatal(err)
				}
				raw[len(raw)-1] ^= 1
				if err := store.Put(t.Context(), b.Manifest, raw); err != nil {
					t.Fatal(err)
				}
			}
			h.clk.Advance(200 * time.Hour)
			h.put(t, tenant, "x", "1")
			h.checkpoint(t, h.shards...)
			for range 30 {
				h.clk.Advance(time.Hour)
				l.nextWAL = clock.Mono{}
				for range 60 {
					n, err := l.Step(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					if n != background.Now() {
						break
					}
				}
			}
			after, _ := baseOf(l.led.State(), tenant).Get()
			if after.Manifest == b.Manifest {
				t.Fatalf("%s previous manifest blocked replacement base upload", name)
			}
		})
	}
}

func TestWALReleasedOnlyAfterLookProofAndLagStaysUnreset(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	before := h.markedShipped[tenant]
	// Write a new entry and advance only the WAL pass without calling Look.
	h.clk.Advance(10 * time.Second)
	h.put(t, tenant, "x", "unproved")
	cut, date, err := h.CloseCut(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	l.startPass(cut, date, true)
	for l.Shipper.pass != nil {
		if err := l.stepPass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if h.markedShipped[tenant] != before {
		t.Fatalf("WAL released before Look proof: got %d, want %d (S1)", h.markedShipped[tenant], before)
	}
	// While unproved, an idle startPass must not reset lastCompleted (guards W9).
	prevComplete := l.lastCompleted
	h.clk.Advance(5 * time.Second)
	now := h.clk.WallNow().Time()
	l.startPass(ids.StampOf(now), ids.EpochMicrosOf(now), false)
	if l.lastCompleted != prevComplete {
		t.Fatalf("lastCompleted advanced before Look proof: %v -> %v (W9)", prevComplete, l.lastCompleted)
	}
	// Once Look runs, WAL is released.
	l.nextLook = clock.Mono{}
	if _, err := l.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if h.markedShipped[tenant] <= before {
		t.Fatalf("WAL not released after Look proof: %d <= %d", h.markedShipped[tenant], before)
	}
	// With no new entries and less than keepaliveInterval elapsed, startPass must stay idle (kills W7b).
	h.clk.Advance(20 * time.Second)
	now = h.clk.WallNow().Time()
	l.startPass(ids.StampOf(now), ids.EpochMicrosOf(now), false)
	if l.Shipper.pass != nil {
		t.Fatal("startPass started a commit 20s after last commit with no new entries (W7b)")
	}
}

func TestBaseOlderThanHoleDoesNotClearGap(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.put(t, tenant, "x", "0")
	l.pass(t)
	// Take a base checkpoint at LSN 1, BEFORE the reclaimed gap at LSN 2..3.
	h.checkpoint(t, tenant)
	oldCP := h.heldLSN[tenant]
	oldFiles := h.heldFiles[tenant]
	h.clk.Advance(time.Second)
	h.put(t, tenant, "x", "1")
	h.put(t, tenant, "x", "2")
	h.reclaimedBelow[tenant] = logentry.LSN(len(h.entries[tenant]))
	h.put(t, tenant, "x", "3")
	l.pass(t) // records HoleLSN = 2
	// Now upload the OLD base (CheckpointLSN = 1 < HoleLSN = 2).
	h.heldLSN[tenant] = oldCP
	h.heldFiles[tenant] = oldFiles
	l.enqueueBase(tenant)
	for len(l.uploaded) == 0 {
		if _, err := l.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	h.clk.Advance(2 * time.Second)
	l.pass(t)
	last, _ := l.led.Last().Get()
	if last.Commit.Restorable {
		t.Fatal("base older than HoleLSN cleared gap and marked commit restorable (W6)")
	}
	if !l.Stats().Unrestorable {
		t.Fatal("Stats().Unrestorable cleared by base older than HoleLSN (W6)")
	}
}

func TestRestartWithRolledBackClockAdvancesWatermarkFloor(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.clk.Advance(time.Minute)
	h.put(t, tenant, "x", "1")
	l.pass(t)
	cut := h.clk.WallNow().Time()
	if h.watermarkFloor.Before(cut) {
		t.Fatalf("AdvanceWatermarkFloor not called with cut %s (got %s) (W10)", cut, h.watermarkFloor)
	}
}

func TestRetentionEqualCutRemapsToEarliestCommit(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(1000 * time.Hour)
	h.clk.Advance(time.Minute)
	h.put(t, tenant, "x", "1")
	l.pass(t)
	h.checkpoint(t, h.shards...)
	for _, sh := range h.shards {
		l.enqueueBase(sh)
	}
	l.pass(t)
	h.clk.Advance(time.Second)
	l.pass(t) // commit A (restorable)
	eqCutTime := h.clk.WallNow().Time().Add(time.Second)
	h.clk.Advance(time.Second)
	h.put(t, tenant, "x", "1b")
	l.pass(t)
	firstEq, _ := l.led.Last().Get()
	// Create a second restorable commit with the exact same cut time.
	h.put(t, tenant, "x", "2")
	l.startPass(ids.StampOf(eqCutTime), ids.EpochMicrosOf(eqCutTime), true)
	for l.Shipper.pass != nil {
		if err := l.stepPass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	secondEq, _ := l.led.Last().Get()
	if secondEq.Commit.CutTime != firstEq.Commit.CutTime || secondEq.Commit.Place.Seq <= firstEq.Commit.Place.Seq {
		t.Fatalf("expected equal-cut pair: first=%+v second=%+v", firstEq.Commit, secondEq.Commit)
	}
	// Set retention to 0s (via 1s and clock - 1s? Actually retention=1s, clock unchanged so edge = eqCut - 1s? No, edge = eqCut + 1s so Search returns false and closeOld falls back to last restorable commit!).
	l.retention = time.Second
	h.clk.Advance(2 * time.Second)
	if err := l.closeOld(t.Context(), h.clk.WallNow().Time()); err != nil {
		t.Fatal(err)
	}
	known, ok := l.led.Item()
	if !ok {
		t.Fatal("missing Close item")
	}
	fl, hasFloor := known.Item.ItemFloor().Get()
	if !hasFloor {
		t.Fatal("missing floor on Close item")
	}
	if fl.Oldest != firstEq.Commit.Place {
		t.Fatalf("equal-cut fallback chose %v, want earliest equal-cut commit %v (G5)", fl.Oldest, firstEq.Commit.Place)
	}
}

func TestRestoreCrossShardFloors(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	baseCut := h.clk.WallNow().Time()
	cutTime := baseCut.Add(2 * time.Second)
	lateTime := baseCut.Add(10 * time.Second)

	// Append Global LSN 1 at baseCut+1s and LSN 2 at lateTime (after cutTime).
	h.clk.Advance(time.Second)
	h.commit(t, shardmap.GlobalID, logentry.TablePut{Key: []byte("g"), Value: []byte("at-1")})
	h.appendEntry(shardmap.GlobalID, lateTime, []byte("at-2"))
	gRaw, err := logentry.EncodeEntry(logentry.Entry{
		LSN:            logentry.LSN(len(h.entries[shardmap.GlobalID])),
		LeaderTime:     ids.StampOf(lateTime),
		CatalogVersion: 2,
		ShardMapEpoch:  1,
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("g"), Value: []byte("at-2")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	gLSN := logentry.LSN(len(h.entries[shardmap.GlobalID]))
	h.entries[shardmap.GlobalID][gLSN-1].data = gRaw

	// Append two Meta entries at lateTime: the first raises only
	// CatalogVersion to 2, the second only the ShardMap epoch to 2.
	catRaw, err := logentry.EncodeEntry(logentry.Entry{
		LSN:            logentry.LSN(len(h.entries[shardmap.MetaID]) + 1),
		LeaderTime:     ids.StampOf(lateTime),
		CatalogVersion: 2,
		ShardMapEpoch:  1,
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("cat"), Value: []byte("2")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.entries[shardmap.MetaID] = append(h.entries[shardmap.MetaID], walEntry{lsn: logentry.LSN(len(h.entries[shardmap.MetaID]) + 1), data: catRaw})

	sm2, err := shardmap.Marshal(makeShardMap(1, 2))
	if err != nil {
		t.Fatal(err)
	}
	mLSN := logentry.LSN(len(h.entries[shardmap.MetaID]) + 1)
	mRaw, err := logentry.EncodeEntry(logentry.Entry{
		LSN:            mLSN,
		LeaderTime:     ids.StampOf(lateTime).Next(),
		CatalogVersion: 2,
		ShardMapEpoch:  2,
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ShardMapKey(), Value: sm2}},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.entries[shardmap.MetaID] = append(h.entries[shardmap.MetaID], walEntry{lsn: mLSN, data: mRaw})

	// Append Tenant LSN 1 at cutTime referencing Global LSN 2, CatalogVersion 2, and ShardMapEpoch 2.
	tRaw, err := logentry.EncodeEntry(logentry.Entry{
		LSN:            1,
		LeaderTime:     ids.StampOf(cutTime),
		CatalogVersion: 2,
		ShardMapEpoch:  2,
		RefLSN:         opt.Some(gLSN),
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("x"), Value: []byte("ref")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.entries[tenant] = append(h.entries[tenant], walEntry{lsn: 1, data: tRaw})

	h.clk.Advance(20 * time.Second)
	l.pass(t)

	fs := vfs.NewMem()
	if _, err := Restore(t.Context(), RestoreOptions{FS: fs, Store: store, DataDir: "/out", ToTime: opt.Some(cutTime)}); err != nil {
		t.Fatalf("Restore with cross-shard floors: %v", err)
	}
	ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
	defer func() { _ = ex.Close() }()
	gm, err := statemachine.Open(fs, "/out/shards/"+string(shardmap.GlobalID), statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: ex}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gm.Close() }()
	if gm.AppliedLSN() < gLSN {
		t.Fatalf("global applied LSN = %d, want >= %d (maxRefLSN floor X1/X2)", gm.AppliedLSN(), gLSN)
	}
	mm, err := statemachine.Open(fs, "/out/shards/"+string(shardmap.MetaID), statemachine.Options{CatalogOnly: true, Tables: kv.Options{Clock: clock.Real{}, Executor: ex}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mm.Close() }()
	if mm.CatalogVersion() < 2 {
		t.Fatalf("meta catalog version = %d, want >= 2 (maxCatalogVersion floor X6)", mm.CatalogVersion())
	}
	smVal, err := metaEpochOf(mm)
	if err != nil {
		t.Fatal(err)
	}
	if sm, ok := smVal.Get(); !ok || sm.Epoch < 2 {
		t.Fatalf("meta shard_map epoch = (%+v, %t), want >= 2 (maxShardMapEpoch floor X5)", sm, ok)
	}

	// Verify post-replay guards X2 (global applied LSN < maxRefLSN) and
	// X6 (meta catalog version < maxCatVer) when referenced entries are absent.
	t.Run("missing_referenced_global_and_meta_floors", func(t *testing.T) {
		sg, hg := objstore.NewMem(), realHost(t)
		lg := startLife(t, sg, hg)
		ct := hg.clk.WallNow().Time().Add(2 * time.Second)
		raw, err := logentry.EncodeEntry(logentry.Entry{
			LSN: 1, LeaderTime: ids.StampOf(ct), CatalogVersion: 1, ShardMapEpoch: 1,
			RefLSN:    opt.Some(logentry.LSN(5)),
			Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("x"), Value: []byte("ref")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		hg.entries[tenant] = append(hg.entries[tenant], walEntry{lsn: 1, data: raw})
		hg.clk.Advance(5 * time.Second)
		lg.pass(t)
		if _, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: sg, DataDir: "/o", ToTime: opt.Some(ct)}); err == nil || !strings.Contains(err.Error(), "ref_lsn") {
			t.Fatalf("expected ref_lsn floor error (X2), got %v", err)
		}

		sm, hm := objstore.NewMem(), realHost(t)
		lm := startLife(t, sm, hm)
		ct2 := hm.clk.WallNow().Time().Add(2 * time.Second)
		raw2, err := logentry.EncodeEntry(logentry.Entry{
			LSN: 1, LeaderTime: ids.StampOf(ct2), CatalogVersion: 5, ShardMapEpoch: 1,
			Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("x"), Value: []byte("cat")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		hm.entries[tenant] = append(hm.entries[tenant], walEntry{lsn: 1, data: raw2})
		hm.clk.Advance(5 * time.Second)
		lm.pass(t)
		if _, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: sm, DataDir: "/o", ToTime: opt.Some(ct2)}); err == nil || !strings.Contains(err.Error(), "catalog_version") {
			t.Fatalf("expected catalog_version floor error (X6), got %v", err)
		}
	})
}

func TestAdoptLocalBehindAndReaderLogMoveRetry(t *testing.T) {
	// localBehindError (guards S7).
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.put(t, tenant, "x", "1")
	l.pass(t)
	behind := h.dataDirCopy()
	behind.entries[tenant] = nil
	n := newLife(t, store, behind)
	err := n.VerifyDestinationAtBoot(t.Context())
	if _, ok := errors.AsType[*DestinationError](err); !ok {
		t.Fatalf("local behind boot = %v, want *DestinationError (S7)", err)
	}
	if !strings.Contains(err.Error(), "advanced past this data directory in history 1") || !strings.Contains(err.Error(), "osmia takeover --to") {
		t.Errorf("unexpected error text: %v", err)
	}

	// Reader retries when the log advances and a read commit disappears (guards R3).
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "2")
	h.checkpoint(t, h.shards...)
	l.pass(t)
	h.clk.Advance(time.Second)
	h.put(t, tenant, "x", "3")
	h.checkpoint(t, h.shards...)
	for _, sh := range h.shards {
		l.enqueueBase(sh)
	}
	l.pass(t)
	h.clk.Advance(time.Second)
	l.pass(t) // commits NewBases at head so older commits are no longer referenced by BasesAt
	oldCommitKey := func() backupfmt.ObjectKey {
		t.Helper()
		lh, err := l.led.History()
		if err != nil {
			t.Fatal(err)
		}
		k, err := backupfmt.CommitKey(lh.Destination, lh.Segments[0].History, 2)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}()
	var movedOnce atomic.Bool
	wrapped := &moveOnNextReadStore{
		Store: store,
		hook: func(key backupfmt.ObjectKey) {
			if key == oldCommitKey && movedOnce.CompareAndSwap(false, true) {
				lh, err := l.led.History()
				if err != nil {
					return
				}
				head, err := lh.Head(context.Background())
				if err != nil {
					return
				}
				fl := backupfmt.Floor{Closed: head.Commit.Commit.Place, Oldest: head.Commit.Commit.Place, OldestTime: head.Commit.Commit.CutTime}
				_ = l.led.Close(context.Background(), h.clk.WallNow().Time(), fl, backupfmt.DurationNanos(time.Hour))
				_ = store.Delete(context.Background(), oldCommitKey)
			}
		},
	}
	r, err := OpenSnapshotReader(t.Context(), wrapped)
	if err != nil {
		t.Fatalf("OpenSnapshotReader during concurrent log advance and sweep: %v (R3)", err)
	}
	_ = r.Close()
	if !movedOnce.Load() {
		t.Fatal("moveOnNextReadStore hook did not fire")
	}
}

type moveOnNextReadStore struct {
	objstore.Store
	hook func(backupfmt.ObjectKey)
}

func (s *moveOnNextReadStore) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if s.hook != nil {
		s.hook(key)
	}
	return s.Store.Get(ctx, key)
}

func TestAbandonedBaseAfterLostManifestPutIsSwept(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, tenant)
	var manKey backupfmt.ObjectKey
	var loseOnce atomic.Bool
	loseOnce.Store(true)
	rec := newRecordingStore(store)
	s.setHook(func(stage hookStage, _ ids.ShardID, key backupfmt.ObjectKey) {
		if stage == hookBeforeBaseManifestWrite {
			manKey = key
		}
	})
	rec.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
		if k, ok := key.Get(); ok && op == objstore.OpPutExclusive && k == manKey && loseOnce.CompareAndSwap(true, false) {
			return objstore.ErrUnreachable
		}
		return nil
	}
	s.store = rec
	s.led = ledger.New(rec, s.records, urlOf(store))
	if err := s.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.enqueueBase(tenant)
	for range 20 {
		_, err := s.stepBase(t.Context())
		if errors.Is(err, objstore.ErrUnreachable) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	// Abandon the attempt and upload a newer base so the abandoned manifest is swept.
	s.setHook(nil)
	if err := s.releaseBase(); err != nil {
		t.Fatal(err)
	}
	// Simulate the delayed manifest arriving at the destination after abandonment.
	env, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), []byte("late-manifest"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutExclusive(t.Context(), manKey, env); err != nil {
		t.Fatal(err)
	}
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "2")
	h.checkpoint(t, h.shards...)
	s.store = store
	s.led = ledger.New(store, s.records, urlOf(store))
	if err := s.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, sh := range h.shards {
		s.enqueueBase(sh)
	}
	s.pass(t)
	h.clk.Advance(time.Second)
	s.pass(t)
	h.clk.Advance(2 * time.Hour)
	s.nextGC = clock.Mono{}
	s.pass(t) // close old past abandoned bootSeq
	h.clk.Advance(2 * time.Hour)
	s.nextGC = clock.Mono{}
	s.pass(t) // sweep abandoned manifest
	s.pass(t)
	if _, err := store.Get(t.Context(), manKey); !errors.Is(err, objstore.ErrNotFound) {
		known, _ := s.led.Item()
		t.Errorf("abandoned late manifest %s was not swept (known=%+v state=%+v): %v", manKey, known, s.led.State(), err)
	}
	wantRestored(t, store, map[string]string{"x": "2"})
}

func TestPaginatedGCAdvancesOnePagePerStepAndRunsHourly(t *testing.T) {
	store, h := newRecordingStore(objstore.NewMem()), realHost(t)
	s := startLife(t, store, h)
	lh, err := s.led.History()
	if err != nil {
		t.Fatal(err)
	}
	boot, _ := s.led.BootSeq()
	env, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2500 {
		k, err := backupfmt.FileKey(lh.Destination, lh.Segments[0].History, boot, tenant, backupfmt.ObjectSeq(i+1), sha256.Sum256([]byte{byte(i), byte(i >> 8)}))
		if err != nil {
			t.Fatal(err)
		}
		if err := store.PutExclusive(t.Context(), k, env); err != nil {
			t.Fatal(err)
		}
	}
	// Replace base after advancing > 1 hour WITHOUT forcing s.nextGC = instant{}.
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "live")
	h.checkpoint(t, h.shards...)
	s2 := newLife(t, store, h)
	if err := s2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, sh := range h.shards {
		s2.enqueueBase(sh)
	}
	s2.pass(t)
	h.clk.Advance(2 * time.Hour)
	// Advance without forcing s2.nextGC: one Step lists at most one page, and
	// WAL commits keep advancing while pagination is in progress.
	listsBefore := len(store.listPageMax)
	s2.nextWAL = s2.now().mono.Add(time.Hour)
	s2.nextLook = s2.now().mono.Add(time.Hour)
	if _, err := s2.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if delta := len(store.listPageMax) - listsBefore; delta > 1 {
		t.Fatalf("single GC Step issued %d list calls, want <= 1", delta)
	}
	// Interleave a WAL commit while GC pagination is mid-run.
	madeBefore, _ := s2.led.Made()
	h.put(t, tenant, "interleaved", "1")
	s2.nextWAL = clock.Mono{}
	if _, err := s2.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	for s2.Shipper.pass != nil {
		if err := s2.stepPass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if madeAfter, _ := s2.led.Made(); madeAfter <= madeBefore {
		t.Fatalf("WAL did not interleave during paginated GC: made %d -> %d", madeBefore, madeAfter)
	}
	for range 3000 {
		if _, err := s2.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
		if s2.gc == nil && s2.nextGC.Sub(s2.now().mono) > 0 {
			break
		}
	}
	known, ok := s2.led.Item()
	if !ok || !known.Item.ItemFloor().IsSome() {
		t.Fatalf("hourly periodic GC did not write Close item without manual nextGC reset: ok=%t known=%+v", ok, known)
	}
}

func TestBaseFileReuseSkipsUnchangedFiles(t *testing.T) {
	store, h := newRecordingStore(objstore.NewMem()), realHost(t)
	s := startLife(t, store, h)
	h.clk.Advance(time.Minute)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, tenant)
	s.enqueueBase(tenant)
	for s.base != nil || len(s.baseQueue) > 0 {
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	s.pass(t)
	s.pass(t)
	store.putKeys = nil
	s.enqueueBase(tenant)
	for s.base != nil || len(s.baseQueue) > 0 {
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(store.putKeys); got != 1 {
		t.Fatalf("second base on unchanged checkpoint uploaded %d objects (%v), want 1 (manifest only; B2)", got, store.putKeys)
	}
}

// A hole that clears on one shard before another shard has any base leaves no
// restorable commit, so the destination has not recovered.
func TestUnrestorableNotRecoveredBeforeFirstRestorableCommit(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := newLife(t, store, h)
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	h.put(t, shardmap.MetaID, "m", "1")
	h.put(t, shardmap.MetaID, "m", "2")
	h.reclaimedBelow[shardmap.MetaID] = logentry.LSN(len(h.entries[shardmap.MetaID]))
	h.checkpoint(t, h.shards...)
	restorable := false
	for i := range 200 {
		if i%6 == 0 {
			h.clk.Advance(2 * time.Second)
		}
		if _, err := l.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
		last, ok := l.led.Last().Get()
		if ok && (last.Commit.Restorable || last.Commit.LastRestorable.IsSome()) {
			restorable = true
		}
		if restorable || countEvent(l.logs.String(), "backup_unrestorable_started") == 0 {
			continue
		}
		if countEvent(l.logs.String(), "backup_unrestorable_recovered") != 0 || !l.Stats().Unrestorable {
			t.Fatalf("step %d: recovered before any restorable commit (unrestorable=%t)", i, l.Stats().Unrestorable)
		}
	}
	if !restorable {
		t.Fatal("no restorable commit landed")
	}
	if n := countEvent(l.logs.String(), "backup_unrestorable_recovered"); n != 1 || l.Stats().Unrestorable {
		t.Fatalf("after the first restorable commit: recovered events = %d, unrestorable = %t", n, l.Stats().Unrestorable)
	}
}

type advancingClock struct {
	base *fakeClock
	step atomic.Int64
}

func (c *advancingClock) WallNow() clock.Wall {
	if d := time.Duration(c.step.Load()); d > 0 {
		c.base.AdvanceWall(d)
	}
	return c.base.WallNow()
}

func (c *advancingClock) MonoNow() clock.Mono {
	if d := time.Duration(c.step.Load()); d > 0 {
		c.base.AdvanceMono(d)
	}
	return c.base.MonoNow()
}

// setupUnrestorableTip creates a destination whose last commit is unrestorable
// and follows an earlier restorable commit, with no new base uploaded yet.
func setupUnrestorableTip(t *testing.T) (*objstore.Mem, *fakeHost, logentry.LSN) {
	t.Helper()
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(1000 * time.Hour)
	h.clk.Advance(time.Second)
	h.put(t, tenant, "x", "restorable")
	l.pass(t)
	last, ok := l.led.Last().Get()
	if !ok || !last.Commit.Restorable {
		t.Fatalf("expected restorable commit before gap, got ok=%t restorable=%t", ok, last.Commit.Restorable)
	}
	h.diskFull = true
	h.clk.Advance(time.Second)
	h.put(t, tenant, "x", "gap-1")
	h.put(t, tenant, "x", "gap-2")
	h.reclaimedBelow[tenant] = logentry.LSN(len(h.entries[tenant]))
	l.pass(t)
	last, ok = l.led.Last().Get()
	if !ok || last.Commit.Restorable || !last.Commit.LastRestorable.IsSome() {
		t.Fatalf("expected unrestorable commit with LastRestorable after gap, got ok=%t commit=%+v", ok, last.Commit)
	}
	idx := slices.IndexFunc(last.Commit.Ends, func(e backupfmt.ShardEnd) bool { return e.ShardID == tenant })
	if idx < 0 {
		t.Fatalf("expected shard %q in last commit ends %+v", tenant, last.Commit.Ends)
	}
	return store, h, last.Commit.Ends[idx].LSN
}

func TestStepDoesNotStopOnSlowUnrestorableRestart(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failRange bool
	}{
		{name: "slow_range_read"},
		{name: "slow_failing_range_read", failRange: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store, h, tipLSN := setupUnrestorableTip(t)
				rec := newRecordingStore(store)
				var booted atomic.Bool
				var failOnce atomic.Bool
				failOnce.Store(tc.failRange)
				var rangeOpSeen atomic.Bool
				var inRangeStep atomic.Bool
				rec.onAction = func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
					if !booted.Load() {
						return nil
					}
					h.clk.Advance(1100 * time.Millisecond)
					if inRangeStep.Load() && (op == objstore.OpGet || op == objstore.OpGetRange) {
						rangeOpSeen.Store(true)
						if failOnce.CompareAndSwap(true, false) {
							return objstore.ErrUnreachable
						}
					}
					return nil
				}

				restarted := newLife(t, rec, h)
				if err := restarted.VerifyDestinationAtBoot(t.Context()); err != nil {
					t.Fatal(err)
				}
				booted.Store(true)

				ex := background.New(background.Options{Clock: h.clk, Stepped: true})
				var sawRangeStep bool
				var appended bool
				var wantLSN logentry.LSN
				task := ex.Register("backup", background.Maintenance, func(ctx context.Context) (background.Next, error) {
					made, _ := restarted.led.Made()
					proved, _ := restarted.led.Proved()
					preNow := restarted.now()
					preNextWAL := restarted.nextWAL
					preRange := restarted.resolveRangePending && !preNow.mono.Before(restarted.nextRange)
					willRunRange := preRange &&
						restarted.led.Ready() &&
						preNow.mono.Before(restarted.nextLook) &&
						restarted.Shipper.pass == nil &&
						!restarted.gc.waitsForProof(made, proved) &&
						preNow.mono.Before(preNextWAL) &&
						restarted.base == nil &&
						(len(restarted.baseQueue) == 0 || restarted.host.IsDiskFull()) &&
						(restarted.gc == nil || !restarted.gcReady()) &&
						(restarted.gc != nil || preNow.mono.Before(restarted.nextGC))
					inRangeStep.Store(willRunRange)
					next, err := restarted.Step(ctx)
					wasRange := inRangeStep.Swap(false)
					if err != nil {
						return next, err
					}
					if next == background.Idle() {
						t.Errorf("Step returned Next=%+v while shipper is open", next)
					}
					if wasRange && rangeOpSeen.Load() && !sawRangeStep {
						if restarted.now().mono.Before(preNextWAL) {
							t.Errorf("expected slow range read to cross nextWAL")
						}
						sawRangeStep = true
						if next != background.Now() {
							t.Errorf("range read step crossed nextWAL yet returned Next=%+v, want Now()", next)
						}
						if !appended {
							appended = true
							h.put(t, tenant, "x", "after-restart")
							var lerr error
							wantLSN, lerr = h.CommittedLSN(tenant)
							if lerr != nil {
								return next, lerr
							}
						}
					}
					return next, nil
				}, func(err error) {
					t.Errorf("backup task failed: %v", err)
				})
				restarted.Attach(task)
				restarted.Start()

				reached := func() bool {
					if !appended {
						return false
					}
					last, ok := restarted.led.Last().Get()
					if !ok {
						return false
					}
					for _, e := range last.Commit.Ends {
						if e.ShardID == tenant && e.LSN >= wantLSN && wantLSN > tipLSN {
							return true
						}
					}
					return false
				}

				for range 200 {
					if reached() {
						break
					}
					if _, ran := ex.Step(); ran {
						continue
					}
					_, wakeAt := ex.Quiet()
					if wakeAt.IsZero() {
						t.Fatalf("backup task became idle forever (sawRangeStep=%t, appended=%t)", sawRangeStep, appended)
					}
					if d := wakeAt.Sub(h.clk.WallNow().Time()); d > 0 {
						h.clk.Advance(d)
					}
				}
				if !sawRangeStep {
					t.Fatal("test did not exercise a slow range read crossing nextWAL")
				}
				if !reached() {
					t.Fatalf("entry LSN %d did not reach destination (ends=%v)", wantLSN, restarted.ends)
				}
				if err := restarted.Close(); err != nil {
					t.Fatal(err)
				}
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestStepReturnsMoreWhenClockCrossesNextWAL(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failRange bool
	}{
		{name: "normal_return"},
		{name: "range_failure_return", failRange: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store, h, _ := setupUnrestorableTip(t)
				rec := newRecordingStore(store)
				clk := &advancingClock{base: h.clk}
				var failGet atomic.Bool
				rec.onAction = func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
					if failGet.Load() && (op == objstore.OpGet || op == objstore.OpGetRange) {
						return objstore.ErrUnreachable
					}
					return nil
				}

				records := NewRecordStore(h)
				s, err := New(Config{
					Store:     rec,
					URL:       urlOf(store),
					Retention: time.Hour,
					Records:   records,
					Host:      h,
					Clock:     clk,
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
					t.Fatal(err)
				}
				now := s.now()
				s.nextLook = now.mono.Add(time.Hour)
				s.nextGC = now.mono.Add(time.Hour)
				s.nextWAL = now.mono.Add(s.walInterval)
				if tc.failRange {
					s.resolveRangePending = true
					s.nextRange = clock.Mono{}
					failGet.Store(true)
				} else {
					s.resolveRangePending = false
				}

				// First reading (inside step) is +600ms (< 1s walInterval);
				// second reading (building Next) is +1200ms (>= 1s walInterval).
				clk.step.Store(int64(600 * time.Millisecond))
				next, err := s.Step(t.Context())
				if err != nil {
					t.Fatalf("Step: %v", err)
				}
				if next != background.Now() {
					t.Fatalf("Step returned Next=%+v when nextWAL became due between clock reads, want Now()", next)
				}
				if tc.failRange && !s.failingSubsys[subsysRange] {
					t.Fatal("range_failure_return did not hit subsysRange failure branch")
				}
			})
		})
	}
}
