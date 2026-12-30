package backup

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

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
)

func TestWhatADeadProcessLeftGoes(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	lh, err := s.led.History()
	if err != nil {
		t.Fatal(err)
	}
	bootSeq, _ := s.led.BootSeq()
	hist := lh.Segments[0].History
	// Plant an unfinished upload from the same boot sequence (abandoned) and an
	// orphan base file sent by boot 1 before the current manifest.
	orphanKey, err := backupfmt.FileKey(lh.Destination, hist, bootSeq, tenant, 1, sha256.Sum256([]byte("orphan")))
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), []byte("orphan"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutExclusive(t.Context(), orphanKey, env); err != nil {
		t.Fatal(err)
	}
	upKey, err := backupfmt.FileKey(lh.Destination, hist, bootSeq, tenant, 2, sha256.Sum256([]byte("partial")))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.StartMultipart(t.Context(), upKey, objstore.MinMultipartPartSize+10); err != nil {
		t.Fatal(err)
	}
	// Run a newer process so bootSeq advances and a newer base manifest exists.
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, h.shards...)
	s2 := newLife(t, store, h)
	s2.nextGC = s2.now().mono.Add(100_000 * time.Hour)
	if err := s2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, shard := range h.shards {
		s2.enqueueBase(shard)
	}
	s2.pass(t)
	h.clk.Advance(time.Second)
	s2.pass(t)
	h.clk.Advance(2 * time.Hour)
	s2.nextGC = clock.Mono{}
	s2.pass(t)
	h.clk.Advance(2 * time.Hour)
	s2.nextGC = clock.Mono{}
	s2.pass(t)
	s2.pass(t)
	if _, err := store.Get(t.Context(), orphanKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Errorf("orphan base file left behind: %v", err)
	}
	left, err := store.ListIncomplete(t.Context(), backupfmt.DestinationPrefix(lh.Destination))
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Errorf("incomplete uploads left behind: %+v", left)
	}
	wantRestored(t, store, map[string]string{"x": "1"})
}

func TestIdleCopyRefusedAfterTwoMinutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		a := startLife(t, store, h)
		copyHost := h.dataDirCopy()
		// Advance two minutes with zero writes: Rule 4 keepalive commits advance.
		h.clk.Advance(2 * time.Minute)
		<-clock.NewTimer(clock.Real{}, 2*time.Minute).C()
		a.pass(t)
		if a.stopped() {
			t.Fatalf("running server halted: %s", a.logs)
		}
		copyHost.clk.Advance(2 * time.Minute)
		copyLife := newLife(t, store, copyHost)
		err := copyLife.VerifyDestinationAtBoot(t.Context())
		if _, ok := errors.AsType[*DestinationError](err); !ok {
			t.Fatalf("copy start = %v, want *DestinationError", err)
		}
		if countEvent(copyLife.logs.String(), "backup_history_conflict") != 1 {
			t.Errorf("copy did not log backup_history_conflict: %s", copyLife.logs)
		}
		// Original server keeps going cleanly.
		h.put(t, tenant, "x", "live")
		a.pass(t)
		if a.stopped() {
			t.Fatalf("original server halted after refusing copy: %s", a.logs)
		}
		wantRestored(t, store, map[string]string{"x": "live"})
	})
}

func TestRetentionDuringLargeBaseUploadKeepsNewFiles(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, h.shards...)
	s.pass(t)
	h.clk.Advance(2 * time.Hour)
	s.nextGC = clock.Mono{}
	s.pass(t) // close old

	// Start a new base upload with two files; pause after uploading the first file
	// while retention runs and WAL commits proceed.
	h.put(t, tenant, "x", "2")
	h.checkpoint(t, tenant)
	s.enqueueBase(tenant)
	var firstFile backupfmt.ObjectKey
	s.setHook(func(stage hookStage, _ ids.ShardID, key backupfmt.ObjectKey) {
		if stage == hookAfterBaseFileUpload && firstFile == (backupfmt.ObjectKey{}) {
			firstFile = key
		}
	})
	for firstFile == (backupfmt.ObjectKey{}) {
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	// Commits continue while the base upload is paused.
	h.clk.Advance(time.Minute)
	h.put(t, tenant, "y", "during")
	s.pass(t)
	// Force retention to sweep immediately while s.base is active.
	h.clk.Advance(2 * time.Hour)
	s.gc = &gcPass{}
	for s.gc != nil {
		if err := s.stepGC(t.Context(), s.now()); err != nil {
			t.Fatal(err)
		}
		s.pass(t)
	}
	if _, err := store.Get(t.Context(), firstFile); err != nil {
		t.Fatalf("retention deleted file %s of active base upload: %v", firstFile, err)
	}
	// Finish base upload and verify restore.
	for s.base != nil {
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	s.pass(t)
	wantRestored(t, store, map[string]string{"x": "2", "y": "during"})
}

func TestLateDeleteAfterSameContentReuploadKeepsNewFile(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	sameFiles := maps.Clone(h.heldFiles[tenant])
	sameLSN := h.heldLSN[tenant]
	s := startLife(t, store, h)
	h.clk.Advance(time.Second)
	s.pass(t)
	oldBase, ok := baseOf(s.led.State(), tenant).Get()
	if !ok {
		t.Fatal("missing initial base")
	}
	lh, err := s.led.History()
	if err != nil {
		t.Fatal(err)
	}
	oldMan, err := readManifest(t.Context(), store, lh.Destination, oldBase.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldMan.Files) == 0 {
		t.Fatal("expected at least one file in base manifest")
	}
	oldFileKey, _ := oldMan.Files[0].Object.Get()

	// Replace with a base containing different content, then a third base that
	// brings back the exact same snapshot files as the first base.
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "other")
	h.checkpoint(t, tenant)
	s.enqueueBase(tenant)
	s.pass(t)
	s.pass(t)
	h.clk.Advance(2 * time.Hour)
	s.pass(t) // close old

	// Capture deletion of oldFileKey and delay it until after re-upload.
	var delayedDelete opt.Val[backupfmt.ObjectKey]
	inner := store
	wrapped := &recordingStore{Store: inner}
	wrapped.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
		if op == objstore.OpDelete {
			if k, ok := key.Get(); ok && k == oldFileKey {
				delayedDelete = opt.Some(k)
				return nil
			}
		}
		return nil
	}
	s.store = wrapped
	s.led = ledger.New(wrapped, s.records, urlOf(store))
	if err := s.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Replace back to original file bytes (same content -> new object key).
	h.heldFiles[tenant] = sameFiles
	h.heldLSN[tenant] = sameLSN
	s.enqueueBase(tenant)
	h.clk.Advance(time.Second)
	s.pass(t)
	h.clk.Advance(time.Second)
	s.pass(t)
	newBase, _ := baseOf(s.led.State(), tenant).Get()
	newMan, err := readManifest(t.Context(), inner, lh.Destination, newBase.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	var newFileKey backupfmt.ObjectKey
	for _, f := range newMan.Files {
		if f.SHA256 == oldMan.Files[0].SHA256 {
			newFileKey, _ = f.Object.Get()
		}
	}
	if newFileKey == (backupfmt.ObjectKey{}) {
		t.Fatalf("re-uploaded same-content file missing in new manifest (want %x, old=%s, new=%+v)", oldMan.Files[0].SHA256, oldFileKey, newMan.Files)
	}
	if newFileKey == oldFileKey {
		t.Fatalf("re-uploaded same-content file reused deleted key %s", oldFileKey)
	}
	// Execute the delayed delete of oldFileKey now.
	if err := inner.Delete(t.Context(), oldFileKey); err != nil && !errors.Is(err, objstore.ErrNotFound) {
		t.Fatal(err)
	}
	_ = delayedDelete
	if _, err := inner.Get(t.Context(), newFileKey); err != nil {
		t.Fatalf("new file %s missing after late delete of %s: %v", newFileKey, oldFileKey, err)
	}
	wantRestored(t, inner, map[string]string{"x": "other"})
}

func TestUnreferencedWALDeletedWhenClosed(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	lh, err := s.led.History()
	if err != nil {
		t.Fatal(err)
	}
	bootSeq, _ := s.led.BootSeq()
	made, _ := s.led.Made()
	unreferencedWAL, err := backupfmt.WALKey(lh.Destination, lh.Segments[0].History, made, bootSeq, 999, sha256.Sum256([]byte("dangling")))
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), []byte("dangling"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutExclusive(t.Context(), unreferencedWAL, env); err != nil {
		t.Fatal(err)
	}
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "after")
	h.checkpoint(t, h.shards...)
	for _, shard := range h.shards {
		s.enqueueBase(shard)
	}
	s.pass(t)
	h.clk.Advance(time.Second)
	s.pass(t)
	h.clk.Advance(time.Second)
	s.pass(t)
	h.clk.Advance(2 * time.Hour)
	s.nextGC = clock.Mono{}
	s.pass(t) // close old past made
	h.clk.Advance(2 * time.Hour)
	s.nextGC = clock.Mono{}
	s.pass(t) // sweep closed commits and unreferenced WAL
	s.pass(t)
	if _, err := store.Get(t.Context(), unreferencedWAL); !errors.Is(err, objstore.ErrNotFound) {
		known, _ := s.led.Item()
		fl, _ := known.Item.ItemFloor().Get()
		t.Errorf("unreferenced WAL %s remained after seq was closed (floor=%+v): %v", unreferencedWAL, fl, err)
	}
	wantRestored(t, store, map[string]string{"x": "after"})
}

func TestFileDestinationEmptiedWhileRunningHalts(t *testing.T) {
	dir := t.TempDir()
	store, err := objstore.Open(t.Context(), "file://"+dir, objstore.Options{FS: vfs.OS{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	h := realHost(t)
	s := newLife(t, store, h)
	if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.pass(t)
	// Remove contents of file:// destination while keeping the empty directory.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			t.Fatal(err)
		}
	}
	// A new start sees the emptied directory and is refused.
	if err := newLife(t, store, h).VerifyDestinationAtBoot(t.Context()); err == nil {
		t.Error("new start accepted emptied destination")
	} else if _, ok := errors.AsType[*DestinationError](err); !ok {
		t.Errorf("new start err = %v, want *DestinationError", err)
	}
	// Running server commits a new entry (not yet proved), destination is wiped,
	// and then look runs: halt with DESTINATION_MISSING without releasing WAL.
	before := h.markedShipped[tenant]
	h.put(t, tenant, "x", "after-wipe-unproved")
	cut, date, err := h.CloseCut(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s.startPass(cut, date, true)
	for s.Shipper.pass != nil {
		if err := s.stepPass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	// Wipe destination contents again so the next look fails with LostError.
	entries, err = os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			t.Fatal(err)
		}
	}
	s.nextLook = clock.Mono{}
	_, err = s.Step(t.Context())
	if err != nil {
		t.Fatalf("Step after wipe: %v", err)
	}
	if s.haltedWith() != opt.Some(HaltDestinationMissing) {
		t.Fatalf("halt reason = %v, want HaltDestinationMissing", s.haltedWith())
	}
	if countEvent(s.logs.String(), "backup_destination_missing") != 1 {
		t.Errorf("expected backup_destination_missing event, logs:\n%s", s.logs)
	}
	if h.markedShipped[tenant] != before {
		t.Errorf("WAL released after destination wiped: %d > %d", h.markedShipped[tenant], before)
	}
	// After halt, nothing new is written.
	afterEntries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	h.clk.Advance(time.Minute)
	if _, err := s.Step(t.Context()); err != nil {
		t.Fatalf("halted Step: %v", err)
	}
	afterEntries2, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterEntries) != len(afterEntries2) {
		t.Errorf("halted server wrote to emptied destination: before=%v after=%v", afterEntries, afterEntries2)
	}
}

func TestLogItem1DeletedDetectedByRetentionAndBoot(t *testing.T) {
	for _, corruptManifest := range []bool{false, true} {
		name := "only_log1"
		if corruptManifest {
			name = "log1_and_missing_manifest"
		}
		t.Run(name, func(t *testing.T) {
			store, h := objstore.NewMem(), realHost(t)
			s := startLife(t, store, h)
			h.clk.Advance(2 * time.Hour)
			h.put(t, tenant, "x", "1")
			h.checkpoint(t, h.shards...)
			s.pass(t)
			s.nextGC = clock.Mono{}
			s.pass(t) // writes log/2 (CloseItem)
			if err := store.Delete(t.Context(), backupfmt.FirstItemKey()); err != nil {
				t.Fatal(err)
			}
			if corruptManifest {
				b, _ := baseOf(s.led.State(), tenant).Get()
				if err := store.Delete(t.Context(), b.Manifest); err != nil {
					t.Fatal(err)
				}
			}
			// New start refuses.
			if err := newLife(t, store, h).VerifyDestinationAtBoot(t.Context()); err == nil {
				t.Error("new start accepted destination missing log/1")
			}
			// Running retention detects missing log/1 BEFORE step 3 reads the manifest.
			s.nextGC = clock.Mono{}
			s.nextLook = s.now().mono.Add(time.Hour)
			s.nextWAL = s.now().mono.Add(time.Hour)
			s.gc = nil
			if _, err := s.Step(t.Context()); err != nil {
				t.Fatalf("retention Step: %v", err)
			}
			if s.haltedWith() != opt.Some(HaltDestinationMissing) {
				t.Fatalf("halt reason = %v, want HaltDestinationMissing", s.haltedWith())
			}
			if countEvent(s.logs.String(), "backup_destination_missing") != 1 {
				t.Errorf("expected backup_destination_missing event, logs:\n%s", s.logs)
			}
		})
	}
}

func TestCloseWithDifferentRetentionEmitsAllFourFields(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s1 := newLife(t, store, h) // retention = 1h
	s1.nextGC = s1.now().mono.Add(100_000 * time.Hour)
	if err := s1.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	s1.pass(t)
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, h.shards...)
	s1.pass(t)
	// Start a second process with 2h retention so it sees s1's Close(1h) — or
	// let s2 write Close(2h) and s1 read it on Look.
	s2 := newLifeWithRetention(t, store, h, 2*time.Hour)
	if err := s2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	s2.pass(t)
	s2.nextGC = clock.Mono{}
	s2.pass(t)
	if known, ok := s2.led.Item(); !ok || !known.Item.ItemFloor().IsSome() {
		t.Fatalf("s2 did not write Close item: ok=%t known=%+v", ok, known)
	}
	// Read the Close written by s2 with s1 (configured retention 1h).
	s1.nextLook = clock.Mono{}
	if _, err := s1.Step(t.Context()); err != nil {
		t.Fatalf("s1 look: %v", err)
	}
	logs := s1.logs.String()
	if countEvent(logs, "backup_closed_with_different_retention") != 1 {
		s1Item, _ := s1.led.Item()
		s2Item, _ := s2.led.Item()
		t.Fatalf("expected 1 backup_closed_with_different_retention event (s1=%+v s2=%+v), logs:\n%s", s1Item, s2Item, logs)
	}
	for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
		if !strings.Contains(line, `"event":"backup_closed_with_different_retention"`) {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		for _, field := range []string{"configured_retention_seconds", "closed_retention_seconds", "closed_at", "restorable_from"} {
			if _, ok := rec[field]; !ok {
				t.Errorf("missing field %q in %v", field, rec)
			}
		}
		if rec["configured_retention_seconds"] != float64(3600) || rec["closed_retention_seconds"] != float64(7200) {
			t.Errorf("unexpected retentions: %v", rec)
		}
	}
}

func TestCloseWithDifferentRetentionDeferredUntilBootSucceeds(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s1 := newLife(t, store, h) // retention = 1h
	s1.nextGC = s1.now().mono.Add(100_000 * time.Hour)
	if err := s1.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	s1.pass(t)
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, h.shards...)
	s1.pass(t)
	// Save a snapshot of the data directory before s2 writes its 2h Close item.
	snap := h.dataDirCopy()

	// Write a CloseItem from another writer with a different retention (2h)
	// that keeps s1's last commit open.
	known, ok := s1.led.Item()
	if !ok {
		t.Fatal("s1 missing known log item")
	}
	lh, err := s1.led.History()
	if err != nil {
		t.Fatal(err)
	}
	closeID, err := backupfmt.NewItemID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p := backupfmt.Place{History: 1, Seq: 1}
	closePayload, err := backupfmt.EncodeLogItem(backupfmt.CloseItem{
		Version:   backupfmt.LogItemVersion,
		ID:        closeID,
		WrittenAt: backupfmt.UnixNanos(h.clk.WallNow().Time().UnixNano()),
		Identity:  known.Item.ItemIdentity(),
		Current:   known.Item.ItemCurrent(),
		Floor:     backupfmt.Floor{Closed: p, Oldest: p, OldestTime: backupfmt.UnixNanos(h.clk.WallNow().Time().UnixNano())},
		Retention: backupfmt.DurationNanos(2 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	closeEnv, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), closePayload)
	if err != nil {
		t.Fatal(err)
	}
	closeKey, err := backupfmt.ItemKey(known.Index+1, lh.Destination)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutExclusive(t.Context(), closeKey, closeEnv); err != nil {
		t.Fatal(err)
	}

	// Refused Boot that reads the Close item must emit zero events.
	ign := &ignoreExclusiveStore{Store: store}
	refused := newLife(t, ign, snap)
	err = refused.VerifyDestinationAtBoot(t.Context())
	if _, ok := errors.AsType[*DestinationError](err); !ok {
		t.Fatalf("refused Boot = %v, want *DestinationError", err)
	}
	if got := countEvent(refused.logs.String(), "backup_closed_with_different_retention"); got != 0 {
		t.Fatalf("refused Boot emitted %d backup_closed_with_different_retention events, logs:\n%s", got, refused.logs)
	}

	// Succeeding Boot on the same snapshot emits the event once with all 4 fields.
	okLife := newLife(t, store, snap)
	if err := okLife.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatalf("succeeding Boot = %v", err)
	}
	logs := okLife.logs.String()
	if got := countEvent(logs, "backup_closed_with_different_retention"); got != 1 {
		t.Fatalf("succeeding Boot emitted %d backup_closed_with_different_retention events, want 1, logs:\n%s", got, logs)
	}
	for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
		if !strings.Contains(line, `"event":"backup_closed_with_different_retention"`) {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		for _, field := range []string{"configured_retention_seconds", "closed_retention_seconds", "closed_at", "restorable_from"} {
			if _, ok := rec[field]; !ok {
				t.Errorf("missing field %q in %v", field, rec)
			}
		}
		if rec["configured_retention_seconds"] != float64(3600) || rec["closed_retention_seconds"] != float64(7200) {
			t.Errorf("unexpected retentions: %v", rec)
		}
	}
}

func TestOldFormatDestinationRejected(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	env, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), []byte("legacy"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutExclusive(t.Context(), backupfmt.MarkerKey(), env); err != nil {
		t.Fatal(err)
	}
	l := newLife(t, store, h)
	err = l.VerifyDestinationAtBoot(t.Context())
	if _, ok := errors.AsType[*DestinationError](err); !ok {
		t.Fatalf("VerifyDestinationAtBoot = %v, want *DestinationError", err)
	}
	if countEvent(l.logs.String(), "backup_destination_in_use") != 1 {
		t.Errorf("expected backup_destination_in_use, logs:\n%s", l.logs)
	}
	if !strings.Contains(l.logs.String(), `"destination_database_id":""`) {
		t.Errorf("expected empty destination_database_id for incompatible format, logs:\n%s", l.logs)
	}
	if _, err := OpenSnapshotReader(t.Context(), store); err == nil || !strings.Contains(err.Error(), "older format") {
		t.Errorf("OpenSnapshotReader = %v, want older format error", err)
	}
}

func TestRetentionSweepsOverTenThousandNamesAndRetriesImmediately(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	lh, err := s.led.History()
	if err != nil {
		t.Fatal(err)
	}
	bootSeq, _ := s.led.BootSeq()
	hist := lh.Segments[0].History
	env, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	const total = sweepBatch + 150
	keys := make([]backupfmt.ObjectKey, total)
	for i := range total {
		k, err := backupfmt.FileKey(lh.Destination, hist, bootSeq, tenant, backupfmt.ObjectSeq(i+1), sha256.Sum256([]byte{byte(i), byte(i >> 8)}))
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = k
		if err := store.PutExclusive(t.Context(), k, env); err != nil {
			t.Fatal(err)
		}
	}
	// Advance and publish a new base after all planted files so they are unreferenced.
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "live")
	h.checkpoint(t, h.shards...)
	s2 := newLife(t, store, h)
	s2.nextGC = s2.now().mono.Add(100_000 * time.Hour)
	if err := s2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, shard := range h.shards {
		s2.enqueueBase(shard)
	}
	s2.pass(t)
	h.clk.Advance(time.Second)
	s2.pass(t)
	h.clk.Advance(2 * time.Hour)
	s2.nextGC = clock.Mono{}
	s2.pass(t) // writes Close pointing at s2's base (bootSeq=2)
	h.clk.Advance(2 * time.Hour)
	s2.nextGC = clock.Mono{}
	// Inject one transient error during the first GC attempt and verify nextGC stays due.
	var failOnce atomic.Bool
	failOnce.Store(true)
	rec := newRecordingStore(store)
	rec.onAction = func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
		if op == objstore.OpList && failOnce.CompareAndSwap(true, false) {
			return objstore.ErrUnreachable
		}
		return nil
	}
	s2.store = rec
	s2.led = ledger.New(rec, s2.records, urlOf(store))
	if err := s2.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	beforeNextGC := s2.nextGC
	s2.nextWAL = s2.now().mono.Add(time.Hour)
	s2.nextLook = s2.now().mono.Add(time.Hour)
	if _, err := s2.Step(t.Context()); err != nil {
		t.Fatalf("expected transient GC error to be swallowed into retry, got %v", err)
	}
	if s2.nextGC != beforeNextGC {
		t.Errorf("failed GC bumped nextGC from %v to %v instead of retrying immediately", beforeNextGC, s2.nextGC)
	}
	// Run GC to completion within the same hour (no extra 1-hour wait after first 10,000 batch).
	steps := 0
	for range 25000 {
		steps++
		if _, err := s2.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
		if s2.gc == nil && s2.nextGC.Sub(s2.now().mono) > 0 {
			break
		}
	}
	for _, idx := range []int{0, 5000, sweepBatch, total - 1} {
		if _, err := store.Get(t.Context(), keys[idx]); !errors.Is(err, objstore.ErrNotFound) {
			t.Errorf("planted object %d (%s) still present after %d steps (gc=%v nextGC=%v now=%v delKeys=%d): %v", idx, keys[idx], steps, s2.gc != nil, s2.nextGC, s2.now().mono, len(rec.delKeys), err)
		}
	}
}

func TestBaseCadenceCooldownAndPostCutWALBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		s := newLife(t, store, h)
		s.basePeriodic = 156 * time.Hour
		s.baseCooldown = 5 * time.Minute
		s.baseMinBytes = 100
		s.watchdogTimeout = 24 * time.Hour
		if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatal(err)
		}
		s.pass(t)
		// First base established; idle shard does not cut repeatedly every second.
		h.clk.Advance(time.Second)
		s.pass(t)
		if len(s.baseQueue) != 0 || s.base != nil {
			t.Fatal("idle shard triggered redundant base")
		}
		// Periodic cadence counts from cut, not upload end, on both wall and
		// monotonic clocks: hold upload for 10h, then advance 146h (156h from cut).
		h.clk.Advance(156 * time.Hour)
		<-clock.NewTimer(clock.Real{}, 156*time.Hour).C()
		s.pass(t)
		cutStart := h.clk.WallNow().Time()
		s.enqueueBase(tenant)
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
		h.clk.Advance(10 * time.Hour)
		<-clock.NewTimer(clock.Real{}, 10*time.Hour).C()
		for s.base != nil {
			if _, err := s.stepBase(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		lastRec := s.lastBase[tenant]
		if !lastRec.cut.wall.Equal(cutStart) {
			t.Errorf("cut time = %v, want %v (before upload)", lastRec.cut.wall, cutStart)
		}
		// Cooldown counts from upload end: immediately after upload end, even with
		// lots of WAL, base waits for cooldown.
		h.put(t, tenant, "x", strings.Repeat("a", 500))
		s.pass(t)
		if s.baseDue(tenant, s.now()) {
			t.Error("base due immediately after slow upload; cooldown must count from upload end")
		}
		h.clk.AdvanceWall(5 * time.Minute)
		if s.baseDue(tenant, s.now()) {
			t.Error("base due after wall-only 5m advance; cooldown must count on monotonic clock")
		}
		h.clk.AdvanceMono(5 * time.Minute)
		<-clock.NewTimer(clock.Real{}, 5*time.Minute).C()
		if !s.baseDue(tenant, s.now()) {
			t.Error("base not due after 5m monotonic cooldown from upload end")
		}

		// Reset WAL bytes via a fresh base so we isolate the 156h periodic trigger
		// measured strictly from cutStart on both wall and monotonic clocks.
		s.enqueueBase(tenant)
		for s.base != nil || len(s.baseQueue) > 0 {
			if _, err := s.stepBase(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		s.pass(t)
		s.pass(t)
		// Slow upload where time advances during HoldShardCheckpoint itself:
		// cut must be read BEFORE the hold (kills B3).
		s.enqueueBase(tenant)
		cut2 := h.clk.WallNow().Time()
		h.onHold = func(shard ids.ShardID) (HeldCheckpoint, error) {
			h.onHold = nil
			h.clk.Advance(10 * time.Hour)
			<-clock.NewTimer(clock.Real{}, 10*time.Hour).C()
			return h.HoldShardCheckpoint(t.Context(), shard)
		}
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
		for s.base != nil {
			if _, err := s.stepBase(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		s.pass(t)
		s.pass(t)
		if !s.lastBase[tenant].cut.wall.Equal(cut2) {
			t.Fatalf("cut2 = %v, want %v", s.lastBase[tenant].cut.wall, cut2)
		}
		// At T+155h59m on wall clock alone (mono still at T+10h), base is not due yet.
		h.clk.AdvanceWall(145*time.Hour + 59*time.Minute)
		if s.baseDue(tenant, s.now()) {
			t.Error("periodic base due before 156h from cut on wall clock")
		}
		// At T+156h on wall clock alone (mono still at T+10h), periodic base is due.
		h.clk.AdvanceWall(time.Minute)
		if !s.baseDue(tenant, s.now()) {
			t.Error("periodic base not due at 156h from cut on wall clock alone")
		}
		// Roll wall clock back to cut2; monotonic clock alone must stay idle until 156h.
		h.clk.AdvanceWall(-156 * time.Hour)
		if s.baseDue(tenant, s.now()) {
			t.Error("periodic base due with both wall and monotonic clocks before 156h")
		}
		h.clk.AdvanceMono(145*time.Hour + 59*time.Minute)
		if s.baseDue(tenant, s.now()) {
			t.Error("periodic base due before 156h from cut on monotonic clock")
		}
		h.clk.AdvanceMono(time.Minute)
		if !s.baseDue(tenant, s.now()) {
			t.Error("periodic base not due at 156h from cut on monotonic clock alone")
		}
		h.clk.AdvanceWall(156 * time.Hour)

		// Post-cut WAL bytes preserved across base upload, commit entry, and restart.
		s.enqueueBase(tenant)
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
		if s.base == nil {
			t.Fatal("expected active base upload before writing post-cut WAL")
		}
		h.put(t, tenant, "y", strings.Repeat("b", 400))
		s.pass(t)
		for s.base != nil {
			if _, err := s.stepBase(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		s.pass(t) // base enters commit
		if s.bytes[tenant] < 400 {
			t.Errorf("post-cut WAL bytes lost when base entered commit: got %d, want >= 400", s.bytes[tenant])
		}
		savedBytes := s.bytes[tenant]
		restarted := startLife(t, store, h)
		if restarted.bytes[tenant] != savedBytes {
			t.Errorf("WAL bytes after restart = %d, want %d", restarted.bytes[tenant], savedBytes)
		}
	})
}

func TestWALBeforeFirstBaseDiskFullBatchCapAndWatchdog(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	h.diskFull = true
	s := newLife(t, store, h)
	if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	h.put(t, tenant, "x", "during-full")
	s.pass(t)
	if s.ends[tenant] != 1 {
		t.Errorf("WAL did not ship before first base during DISK_FULL: ends=%d", s.ends[tenant])
	}
	if countEvent(s.logs.String(), "backup_failing") != 0 {
		t.Errorf("DISK_FULL marked backup as failing: %s", s.logs)
	}
	// Clear disk full so bases can run.
	h.diskFull = false
	s.pass(t)
	// Test > 8 MiB WAL splitting into multiple external WAL objects.
	h.put(t, tenant, "big1", strings.Repeat("1", 5<<20))
	h.put(t, tenant, "big2", strings.Repeat("2", 5<<20))
	s.pass(t)
	last, _ := s.led.Last().Get()
	if len(last.Commit.WAL) == 0 {
		t.Fatal("expected external WAL objects in commit")
	}
	for _, w := range last.Commit.WAL {
		obj, ok := w.Payload.(backupfmt.ObjectWAL)
		if !ok {
			continue
		}
		data, err := store.Get(t.Context(), obj.Key)
		if err != nil {
			t.Fatal(err)
		}
		if len(data) > maxWALObjectBytes+backupfmt.EnvelopeHeaderSize+backupfmt.EnvelopeTrailerSize+256 {
			t.Errorf("WAL object exceeded 8 MiB bound: %d bytes", len(data))
		}
	}
	// Multipart retry reuses buffered part without re-reading disk.
	var openCalls atomic.Int32
	bigData := bytes.Repeat([]byte("M"), int(objstore.MinMultipartPartSize)+1024)
	cp := &fakeHeldCheckpoint{
		lsn: 1, leaderTime: h.clk.WallNow().Time(), files: map[string][]byte{"kv/big": bigData},
		onOpen: func(string) ([]byte, error) {
			openCalls.Add(1)
			return bigData, nil
		},
	}
	h.onHold = func(ids.ShardID) (HeldCheckpoint, error) { return cp, nil }
	rec := newRecordingStore(store)
	var failPart atomic.Bool
	failPart.Store(true)
	rec.onAction = func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
		if op == objstore.OpUploadPart && failPart.CompareAndSwap(true, false) {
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
	for s.base == nil {
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for range 20 {
		_, err := s.stepBase(t.Context())
		if s.base == nil {
			break
		}
		if err != nil && !errors.Is(err, objstore.ErrUnreachable) {
			t.Fatal(err)
		}
	}
	// Check + 1 Open for multipart start (retried part reuses buffer).
	if got := openCalls.Load(); got != 2 {
		t.Errorf("held checkpoint Open calls = %d, want 2 (Check + single stream Open)", got)
	}
	// Let the uploaded base enter a commit before enqueuing another base for the DISK_FULL check.
	s.pass(t)
	s.pass(t)
	// DISK_FULL during an active multipart base upload releases the hold and
	// re-queues the shard without dropping it (use distinct bytes so Rule 9
	// does not reuse the previous upload).
	bigData2 := bytes.Repeat([]byte("N"), int(objstore.MinMultipartPartSize)+1024)
	cp = &fakeHeldCheckpoint{
		lsn: 2, leaderTime: h.clk.WallNow().Time(), files: map[string][]byte{"kv/big2": bigData2},
	}
	s.enqueueBase(tenant)
	for range 10 {
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
		if s.base != nil && s.base.curFile != nil {
			if _, isMP := s.base.curFile.phase.(baseFileMultipartUpload); isMP {
				break
			}
		}
	}
	if s.base == nil || s.base.curFile == nil {
		t.Fatal("failed to enter active multipart upload phase")
	}
	h.diskFull = true
	_, err := s.stepBase(t.Context())
	if !errors.Is(err, errBaseDeferredDiskFull) {
		t.Fatalf("stepBase during DISK_FULL = %v, want errBaseDeferredDiskFull", err)
	}
	if s.base != nil {
		t.Error("active multipart base was not released during DISK_FULL")
	}
	if !slices.Contains(s.baseQueue, tenant) {
		t.Error("deferred shard was not re-queued during DISK_FULL")
	}
	h.diskFull = false
	s.baseQueue = nil
	// Watchdog aborts stalled upload after timeout.
	s.watchdogTimeout = 10 * time.Millisecond
	s.enqueueBase(tenant)
	for s.base == nil {
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	s.base.lastProgressMono = s.now().mono.Add(-time.Second)
	if _, err := s.stepBase(t.Context()); err == nil || !strings.Contains(err.Error(), "without byte progress") {
		t.Errorf("watchdog err = %v, want timeout error", err)
	}
}

func TestManifestRetryReusesBytesAcrossEpochChange(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, tenant)
	var firstKey backupfmt.ObjectKey
	failOnce := true
	rec := newRecordingStore(store)
	var manKey backupfmt.ObjectKey
	s.setHook(func(stage hookStage, _ ids.ShardID, key backupfmt.ObjectKey) {
		if stage == hookBeforeBaseManifestWrite {
			manKey = key
		}
	})
	rec.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
		if op == objstore.OpPutExclusive {
			if k, ok := key.Get(); ok && manKey != (backupfmt.ObjectKey{}) && k == manKey && failOnce {
				firstKey = k
				failOnce = false
				return objstore.ErrUnreachable
			}
		}
		return nil
	}
	s.store = rec
	s.led = ledger.New(rec, s.records, urlOf(store))
	if err := s.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.enqueueBase(tenant)
	// Step until manifest put fails once (change shard map epoch between retries).
	for range 20 {
		_, err := s.stepBase(t.Context())
		if errors.Is(err, objstore.ErrUnreachable) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if firstKey == (backupfmt.ObjectKey{}) {
		t.Fatal("did not intercept manifest put")
	}
	h.epoch = 99
	for s.base != nil {
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	lh, _ := s.led.History()
	m, err := readManifest(t.Context(), store, lh.Destination, firstKey)
	if err != nil {
		t.Fatal(err)
	}
	if m.ShardMapEpoch != 1 {
		t.Errorf("retried manifest changed shard map epoch from 1 to %d", m.ShardMapEpoch)
	}
}

func TestUnreachableAtBootThenEveryRule11Halt(t *testing.T) {
	cases := []struct {
		name      string
		setup     func(t *testing.T, store objstore.Store, h *fakeHost)
		wantHalt  HaltReason
		wantEvent string
	}{
		{
			name: "foreign_db",
			setup: func(t *testing.T, store objstore.Store, _ *fakeHost) {
				other := realHost(t)
				startLife(t, store, other)
			},
			wantHalt:  HaltDestinationInUse,
			wantEvent: "backup_destination_in_use",
		},
		{
			name: "other_branch",
			setup: func(t *testing.T, store objstore.Store, h *fakeHost) {
				otherHist, err := ids.NewHistoryID(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				dh, err := ids.NewDatabaseHistory(h.history.DatabaseID(), 1, otherHist)
				if err != nil {
					t.Fatal(err)
				}
				other := newFakeHost(dh, newFakeClock(historyT0), h.shards...)
				startLife(t, store, other)
			},
			wantHalt:  HaltDestinationInUse,
			wantEvent: "backup_destination_in_use",
		},
		{
			name: "old_format",
			setup: func(t *testing.T, store objstore.Store, h *fakeHost) {
				env, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), []byte("old"))
				if err != nil {
					t.Fatal(err)
				}
				if err := store.PutExclusive(t.Context(), backupfmt.MarkerKey(), env); err != nil {
					t.Fatal(err)
				}
			},
			wantHalt:  HaltDestinationInUse,
			wantEvent: "backup_destination_in_use",
		},
		{
			name: "superseded",
			setup: func(t *testing.T, store objstore.Store, h *fakeHost) {
				// Start with own log/1, then plant a newer StartItem in log/2.
				startLife(t, store, h)
				lh, _ := ledger.ReadHistory(t.Context(), store)
				newHistID, _ := ids.NewHistoryID(rand.Reader)
				newDH, _ := ids.NewDatabaseHistory(h.history.DatabaseID(), 2, newHistID)
				id, _ := backupfmt.NewItemID(rand.Reader)
				st := backupfmt.StartItem{
					Version:   backupfmt.LogItemVersion,
					ID:        id,
					WrittenAt: backupfmt.UnixNanos(historyT0.UnixNano()),
					Identity:  newDH,
					Current:   backupfmt.HistoryRef{Index: 2, ID: newHistID},
					Cut: opt.Some(backupfmt.Cut{
						History:  lh.Segments[0].History,
						Seq:      1,
						CommitID: backupfmt.CommitIDOf([]byte("cut")),
						ToTime:   backupfmt.UnixNanos(historyT0.UnixNano()),
					}),
				}
				payload, err := backupfmt.EncodeLogItem(st)
				if err != nil {
					t.Fatal(err)
				}
				env, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), payload)
				if err != nil {
					t.Fatal(err)
				}
				k, err := backupfmt.ItemKey(2, lh.Destination)
				if err != nil {
					t.Fatal(err)
				}
				if err := store.PutExclusive(t.Context(), k, env); err != nil {
					t.Fatal(err)
				}
			},
			wantHalt:  HaltHistoryConflict,
			wantEvent: "backup_history_conflict",
		},
		{
			name: "other_writer",
			setup: func(t *testing.T, store objstore.Store, h *fakeHost) {
				a := startLife(t, store, h)
				cp := h.dataDirCopy()
				h.put(t, tenant, "x", "A")
				a.pass(t)
				// Reset cp's host record to before h's commit by copying cp before a.pass.
				_ = cp
			},
			wantHalt:  HaltHistoryConflict,
			wantEvent: "backup_history_conflict",
		},
		{
			name: "lost",
			setup: func(t *testing.T, store objstore.Store, h *fakeHost) {
				startLife(t, store, h)
				if err := store.Delete(t.Context(), backupfmt.FirstItemKey()); err != nil {
					t.Fatal(err)
				}
			},
			wantHalt:  HaltDestinationMissing,
			wantEvent: "backup_destination_missing",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, h := objstore.NewMem(), realHost(t)
			if tc.name == "other_writer" {
				// Build snapshot of h before a writes commit so boot sees a missing commit.
				a := startLife(t, store, h)
				cp := h.dataDirCopy()
				h.put(t, tenant, "x", "A")
				a.pass(t)
				h = cp
			} else {
				tc.setup(t, store, h)
			}
			var down atomic.Bool
			down.Store(true)
			rec := newRecordingStore(store)
			rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error {
				if down.Load() {
					return objstore.ErrUnreachable
				}
				return nil
			}
			var logs bytes.Buffer
			s, err := New(Config{Store: rec, URL: urlOf(store), Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk, Logger: logging.New(&logs, slog.LevelInfo)})
			if err != nil {
				t.Fatal(err)
			}
			life := life{Shipper: s, host: h, logs: &logs}
			if err := life.VerifyDestinationAtBoot(t.Context()); err != nil {
				t.Fatalf("unreachable boot must not fail startup: %v", err)
			}
			if countEvent(life.logs.String(), "backup_failing") != 1 {
				t.Errorf("expected backup_failing at unreachable boot: %s", life.logs)
			}
			down.Store(false)
			_, err = life.Step(t.Context())
			if tc.name == "superseded" {
				var taken *TakenOverError
				if !errors.As(err, &taken) || taken.OwnHistory != 1 || taken.NewHistory != 2 {
					t.Fatalf("first contact Step = %T (%v), want *TakenOverError(1->2)", err, err)
				}
				if got := taken.StopRecord().Event(); got != "backup_superseded" {
					t.Errorf("stop event = %q, want backup_superseded", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("first contact Step failed service instead of halting: %v", err)
			}
			if life.haltedWith() != opt.Some(tc.wantHalt) {
				t.Errorf("halt reason = %v, want %v", life.haltedWith(), tc.wantHalt)
			}
			if countEvent(life.logs.String(), tc.wantEvent) != 1 {
				t.Errorf("expected 1 %s event, logs:\n%s", tc.wantEvent, life.logs)
			}
		})
	}
}

func TestConditionalCreateUnsupportedRefused(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	startLife(t, store, h)
	ign := &ignoreExclusiveStore{Store: store}
	bootLife := newLife(t, ign, h)
	err := bootLife.VerifyDestinationAtBoot(t.Context())
	if _, ok := errors.AsType[*DestinationError](err); !ok {
		t.Fatalf("err = %v, want *DestinationError", err)
	}
	if countEvent(bootLife.logs.String(), "backup_destination_in_use") != 0 {
		t.Errorf("boot refusal emitted backup_destination_in_use for conditional-create failure: %s", bootLife.logs)
	}
	// Post-boot first contact (destination unreachable at boot, then ignores
	// conditional create): emits backup_failing once, keeps halt_reason unset,
	// and never ships anything.
	var down atomic.Bool
	down.Store(true)
	rec := newRecordingStore(ign)
	rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error {
		if down.Load() {
			return objstore.ErrUnreachable
		}
		return nil
	}
	var logs bytes.Buffer
	s, err := New(Config{Store: rec, URL: urlOf(store), Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk, Logger: logging.New(&logs, slog.LevelInfo)})
	if err != nil {
		t.Fatal(err)
	}
	l := life{Shipper: s, host: h, logs: &logs}
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatalf("unreachable boot must succeed: %v", err)
	}
	down.Store(false)
	before, err := store.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Step(t.Context()); err != nil {
		t.Fatalf("post-boot Step: %v", err)
	}
	if l.haltedWith().IsSome() {
		t.Errorf("post-boot conditional-create unsupported set haltReason = %v, want None", l.haltedWith())
	}
	if countEvent(l.logs.String(), "backup_destination_in_use") != 0 {
		t.Errorf("post-boot emitted backup_destination_in_use: %s", l.logs)
	}
	if countEvent(l.logs.String(), "backup_failing") != 1 {
		t.Errorf("post-boot expected 1 backup_failing event, logs:\n%s", l.logs)
	}
	if l.led.Ready() {
		t.Error("ledger must not become ready on conditional-create-unsupported destination")
	}
	after, err := store.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Errorf("post-boot shipped objects despite unsupported conditional create: before=%d after=%d", len(before), len(after))
	}
}

type ignoreExclusiveStore struct {
	objstore.Store
}

func (s *ignoreExclusiveStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return s.Put(ctx, key, data)
}

func TestCorruptManifestStopsGCAndUnknownNamesStay(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	foreignDest, _ := backupfmt.ParseDestinationID("ffffffffffffffffffffffffffffffff")
	foreignHistID, _ := ids.NewHistoryID(rand.Reader)
	foreignKey, err := backupfmt.CommitKey(foreignDest, backupfmt.HistoryRef{Index: 1, ID: foreignHistID}, 1)
	if err != nil {
		t.Fatal(err)
	}
	env, _ := backupfmt.EncodeEnvelope(h.history.DatabaseID(), []byte("foreign"))
	if err := store.PutExclusive(t.Context(), foreignKey, env); err != nil {
		t.Fatal(err)
	}
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, h.shards...)
	s.pass(t)
	s.nextGC = clock.Mono{}
	s.pass(t)
	h.clk.Advance(2 * time.Hour)
	lh, err := s.led.History()
	if err != nil {
		t.Fatal(err)
	}
	known, ok := s.led.Item()
	if !ok {
		t.Fatal("missing known item")
	}
	fl, hasFloor := known.Item.ItemFloor().Get()
	if !hasFloor {
		t.Fatalf("missing floor on %+v", known)
	}
	at, err := lh.Find(t.Context(), fl.Oldest)
	if err != nil {
		t.Fatal(err)
	}
	st, err := lh.State(t.Context(), at)
	if err != nil {
		t.Fatal(err)
	}
	var manKey backupfmt.ObjectKey
	for _, b := range st.Bases {
		if b.ShardID == tenant {
			manKey = b.Manifest
		}
	}
	if manKey == (backupfmt.ObjectKey{}) {
		t.Fatalf("missing tenant manifest in state %+v", st)
	}
	if err := store.Put(t.Context(), manKey, []byte("corrupt")); err != nil {
		t.Fatal(err)
	}
	rec := newRecordingStore(store)
	s.store = rec
	s.led = ledger.New(rec, s.records, urlOf(store))
	if err := s.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.gc = &gcPass{}
	var gotErr error
	for s.gc != nil {
		if err := s.stepGC(t.Context(), s.now()); err != nil {
			gotErr = err
			break
		}
	}
	if gotErr == nil {
		t.Fatal("GC succeeded despite corrupt oldest manifest")
	}
	if len(rec.delKeys) != 0 {
		t.Errorf("GC deleted objects despite corrupt manifest: %v", rec.delKeys)
	}
	if _, err := store.Get(t.Context(), foreignKey); err != nil {
		t.Errorf("foreign DestinationID object was touched: %v", err)
	}

	// Healthy GC sweep must also preserve unknown names, foreign DestinationID
	// incomplete uploads, and future-boot incomplete uploads of the same history,
	// while aborting earlier/same-boot abandoned uploads and retrying after a
	// failed AbortIncomplete.
	t.Run("healthy_gc_preserves_unknown_and_foreign_and_retries_abort", func(t *testing.T) {
		gs, gh := objstore.NewMem(), realHost(t)
		gl := startLife(t, gs, gh)
		lh, err := gl.led.History()
		if err != nil {
			t.Fatal(err)
		}
		bootSeq, _ := gl.led.BootSeq()
		curHist := lh.Segments[0].History
		// Foreign DestinationID incomplete upload.
		fDest, _ := backupfmt.ParseDestinationID("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")
		fHist, _ := ids.NewHistoryID(rand.Reader)
		fUpKey, err := backupfmt.FileKey(fDest, backupfmt.HistoryRef{Index: 1, ID: fHist}, 1, tenant, 1, sha256.Sum256([]byte("fup")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := gs.StartMultipart(t.Context(), fUpKey, objstore.MinMultipartPartSize+1); err != nil {
			t.Fatal(err)
		}
		// Same destination, future bootSeq incomplete upload (well above check's bootSeq).
		futureKey, err := backupfmt.FileKey(lh.Destination, curHist, bootSeq+100, tenant, 1, sha256.Sum256([]byte("fut")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := gs.StartMultipart(t.Context(), futureKey, objstore.MinMultipartPartSize+1); err != nil {
			t.Fatal(err)
		}
		// Own abandoned incomplete upload that must be aborted on retry after 1 failure.
		ownKey, err := backupfmt.FileKey(lh.Destination, curHist, bootSeq, tenant, 99, sha256.Sum256([]byte("own")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := gs.StartMultipart(t.Context(), ownKey, objstore.MinMultipartPartSize+1); err != nil {
			t.Fatal(err)
		}
		// Unknown object name and unknown incomplete upload under destination prefix.
		if err := gs.Put(t.Context(), backupfmt.MarkerKey(), []byte("keep-unknown")); err != nil {
			t.Fatal(err)
		}
		if _, err := gs.StartMultipart(t.Context(), backupfmt.MarkerKey(), objstore.MinMultipartPartSize+1); err != nil {
			t.Fatal(err)
		}
		failAbort := true
		grec := newRecordingStore(gs)
		grec.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
			if op == objstore.OpAbortIncomplete && failAbort {
				if k, ok := key.Get(); ok && k == ownKey {
					failAbort = false
					return objstore.ErrUnreachable
				}
			}
			return nil
		}
		// The destination listing also returns an upload whose name is not a
		// history object.
		all, err := gs.ListIncomplete(t.Context(), "")
		if err != nil {
			t.Fatal(err)
		}
		unknown := slices.IndexFunc(all, func(u objstore.IncompleteUpload) bool { return u.Key == backupfmt.MarkerKey() })
		if unknown < 0 {
			t.Fatal("missing unknown-key upload")
		}
		gl.store = &strayUploadStore{Store: grec, stray: all[unknown]}
		gl.led = ledger.New(grec, gl.records, urlOf(gs))
		if err := gl.check(t.Context()); err != nil {
			t.Fatal(err)
		}
		gl.nextWAL = gl.now().mono.Add(time.Hour)
		gl.nextLook = gl.now().mono.Add(time.Hour)
		gl.nextGC = clock.Mono{}
		// First sweep fails once on AbortIncomplete; nextGC must remain due for immediate retry.
		for range 10 {
			if _, err := gl.Step(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !failAbort {
				break
			}
		}
		if failAbort {
			t.Fatal("AbortIncomplete fault never fired")
		}
		// Retry sweeps own abandoned upload while keeping foreign, future, and unknown entries.
		gl.nextGC = clock.Mono{}
		for range 20 {
			gl.pass(t)
			if gl.gc == nil {
				break
			}
		}
		left, err := gs.ListIncomplete(t.Context(), "")
		if err != nil {
			t.Fatal(err)
		}
		var leftKeys []backupfmt.ObjectKey
		for _, u := range left {
			leftKeys = append(leftKeys, u.Key)
		}
		if !slices.Contains(leftKeys, fUpKey) {
			t.Errorf("healthy GC aborted foreign DestinationID upload %s (left=%v)", fUpKey, leftKeys)
		}
		if !slices.Contains(leftKeys, futureKey) {
			t.Errorf("healthy GC aborted future-boot upload %s (left=%v)", futureKey, leftKeys)
		}
		if !slices.Contains(leftKeys, backupfmt.MarkerKey()) {
			t.Errorf("healthy GC aborted unknown-key upload %s (left=%v)", backupfmt.MarkerKey(), leftKeys)
		}
		if slices.Contains(leftKeys, ownKey) {
			t.Errorf("healthy GC did not abort own abandoned upload %s after retry (left=%v)", ownKey, leftKeys)
		}
		if _, err := gs.Get(t.Context(), backupfmt.MarkerKey()); err != nil {
			t.Errorf("healthy GC deleted unknown key: %v", err)
		}
	})
}

func TestFileStoreRemovesEmptyRetiredBaseDirs(t *testing.T) {
	dir := t.TempDir()
	store, err := objstore.Open(t.Context(), "file://"+dir, objstore.Options{FS: vfs.OS{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	h := realHost(t)
	s := startLife(t, store, h)
	oldBase, _ := baseOf(s.led.State(), tenant).Get()
	oldFileDir := filepath.Dir(filepath.Join(dir, filepath.FromSlash(oldBase.Manifest.String())))
	h.clk.Advance(2 * time.Hour)
	h.put(t, tenant, "x", "new-content")
	h.checkpoint(t, h.shards...)
	s2 := newLife(t, store, h)
	s2.nextGC = s2.now().mono.Add(100_000 * time.Hour)
	if err := s2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, shard := range h.shards {
		s2.enqueueBase(shard)
	}
	s2.pass(t)
	h.clk.Advance(time.Second)
	s2.pass(t)
	h.clk.Advance(2 * time.Hour)
	s2.nextGC = clock.Mono{}
	s2.pass(t)
	h.clk.Advance(2 * time.Hour)
	s2.nextGC = clock.Mono{}
	s2.pass(t)
	s2.pass(t)
	if _, err := os.Stat(oldFileDir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("retired empty shard dir %s still exists: %v", oldFileDir, err)
	}
}

func TestRestoreSymlinkEscapeCleanupAndValidationErrors(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	h.put(t, tenant, "x", "ok")
	s.pass(t)

	// Corrupt a WAL object frame to verify ArchiveError carries key & offset.
	h.put(t, tenant, "big", strings.Repeat("z", 3*inlineWALBytes))
	s.pass(t)
	last, _ := s.led.Last().Get()
	var walKey backupfmt.ObjectKey
	for _, w := range last.Commit.WAL {
		if obj, ok := w.Payload.(backupfmt.ObjectWAL); ok {
			walKey = obj.Key
		}
	}
	raw, err := store.Get(t.Context(), walKey)
	if err != nil {
		t.Fatal(err)
	}
	bad := slices.Clone(raw)
	bad[backupfmt.EnvelopeHeaderSize+1] ^= 0xff
	if err := store.Put(t.Context(), walKey, bad); err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/bad"}); err == nil {
		t.Fatal("expected error for corrupt WAL frame")
	} else if ae, ok := errors.AsType[*ArchiveError](err); !ok || !ae.Key.IsSome() {
		t.Errorf("err = %v, want *ArchiveError with key", err)
	}
	// Restore original WAL and verify clean restore removes nothing extra on failure
	// and blocks symlink escape in parent directory.
	if err := store.Put(t.Context(), walKey, raw); err != nil {
		t.Fatal(err)
	}
	// Symlink inside staging pointing outside must be rejected by confined root.
	outside := t.TempDir()
	stage := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(stage, "escape")); err != nil {
		t.Fatal(err)
	}
	root, err := vfs.OpenRoot(vfs.OS{}, stage)
	if err != nil {
		t.Fatal(err)
	}
	err = writeConfinedFile(root, "escape/pwned", []byte("bad"))
	_ = root.Close()
	if err == nil {
		t.Fatal("writeConfinedFile followed symlink escaping staging")
	}
	if _, serr := os.Stat(filepath.Join(outside, "pwned")); !errors.Is(serr, fs.ErrNotExist) {
		t.Fatalf("symlink escape created file outside staging: %v", serr)
	}

	// Non-empty target fails cleanly without leaving staging dirs or a mark.
	nonEmpty := t.TempDir()
	if err := os.WriteFile(filepath.Join(nonEmpty, "keep"), []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(t.Context(), RestoreOptions{FS: vfs.OS{}, Store: store, DataDir: nonEmpty}); err == nil {
		t.Fatal("restore into non-empty dir succeeded")
	}
	entries, err := os.ReadDir(nonEmpty)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	if !slices.Equal(names, []string{"keep"}) {
		t.Errorf("non-empty target entries = %v, want [keep]", names)
	}

	// Cross-shard floor check & auxiliary directories excluded.
	fsMem := vfs.NewMem()
	res, err := Restore(t.Context(), RestoreOptions{FS: fsMem, Store: store, DataDir: "/restored"})
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	for _, excluded := range []string{"ref_kv", "uptime", "token-usage"} {
		if _, err := fsMem.Stat(filepath.Join("/restored", excluded)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("restored directory unexpectedly contains %s: %v", excluded, err)
		}
	}
	if res.SourceDatabaseID != h.history.DatabaseID() {
		t.Errorf("source db ID = %s, want %s", res.SourceDatabaseID, h.history.DatabaseID())
	}
	// Verify RestoreReader refuses mismatched base file contents.
	r, err := OpenSnapshotReader(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	m := r.BaseManifests(tenant)[0]
	bf := m.Files[0]
	bfKey, _ := bf.Object.Get()
	origObj, _ := store.Get(t.Context(), bfKey)
	tampered := slices.Clone(origObj)
	tampered[backupfmt.EnvelopeHeaderSize] ^= 0xff
	tamperedEnv, _ := backupfmt.EncodeEnvelope(h.history.DatabaseID(), tampered[backupfmt.EnvelopeHeaderSize:len(tampered)-backupfmt.EnvelopeTrailerSize])
	if err := store.Put(t.Context(), bfKey, tamperedEnv); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadBaseObject(t.Context(), tenant, bf); err == nil {
		t.Error("ReadBaseObject accepted tampered bytes")
	}
	if err := store.Put(t.Context(), bfKey, origObj); err != nil {
		t.Fatal(err)
	}
}

func TestMultiShardGapAndTransientCheckRetry(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := startLife(t, store, h)
	h.put(t, tenant, "x", "0")
	h.put(t, shardmap.GlobalID, "g", "0")
	s.pass(t)
	h.clk.Advance(time.Second)
	h.put(t, tenant, "x", "1")
	h.put(t, tenant, "x", "2")
	h.put(t, shardmap.GlobalID, "g", "1")
	h.put(t, shardmap.GlobalID, "g", "2")
	h.reclaimedBelow[tenant] = logentry.LSN(len(h.entries[tenant]))
	h.reclaimedBelow[shardmap.GlobalID] = logentry.LSN(len(h.entries[shardmap.GlobalID]))
	s.pass(t)
	if countEvent(s.logs.String(), "backup_unrestorable_started") != 1 {
		t.Errorf("expected 1 backup_unrestorable_started across two gapped shards, logs:\n%s", s.logs)
	}
	if countEvent(s.logs.String(), "backup_unrestorable_recovered") != 0 {
		t.Errorf("premature backup_unrestorable_recovered, logs:\n%s", s.logs)
	}
	h.checkpoint(t, tenant)
	s.enqueueBase(tenant)
	h.clk.Advance(time.Second)
	s.pass(t)
	s.pass(t)
	if countEvent(s.logs.String(), "backup_unrestorable_recovered") != 0 {
		t.Errorf("recovered before second shard gap closed, logs:\n%s", s.logs)
	}
	h.checkpoint(t, shardmap.GlobalID)
	s.enqueueBase(shardmap.GlobalID)
	h.clk.Advance(time.Second)
	s.pass(t)
	h.clk.Advance(time.Second)
	s.pass(t)
	if countEvent(s.logs.String(), "backup_unrestorable_recovered") != 1 {
		t.Errorf("expected 1 backup_unrestorable_recovered once all gaps healed, logs:\n%s", s.logs)
	}

	// Verify backup_failing and backup_recovered emit once per outage episode
	// across WAL and GC failures, and verify transient first-check failure retry.
	t.Run("failing_recovered_once_and_transient_check_retry", func(t *testing.T) {
		fs, fh := objstore.NewMem(), realHost(t)
		startLife(t, fs, fh)
		var down atomic.Bool
		down.Store(true)
		rec := newRecordingStore(fs)
		rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error {
			if down.Load() {
				return objstore.ErrUnreachable
			}
			return nil
		}
		var logs bytes.Buffer
		sh, err := New(Config{Store: rec, URL: urlOf(fs), Retention: time.Hour, Records: NewRecordStore(fh), Host: fh, Clock: fh.clk, Logger: logging.New(&logs, slog.LevelInfo)})
		if err != nil {
			t.Fatal(err)
		}
		l := life{Shipper: sh, host: fh, logs: &logs}
		if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatalf("unreachable boot: %v", err)
		}
		// Multiple failed first-check retries emit backup_failing only once.
		for range 3 {
			fh.clk.Advance(time.Second)
			if _, err := l.Step(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if got := countEvent(l.logs.String(), "backup_failing"); got != 1 {
			t.Errorf("backup_failing during outage = %d, want 1", got)
		}
		down.Store(false)
		l.pass(t)
		if got := countEvent(l.logs.String(), "backup_recovered"); got != 1 {
			t.Errorf("backup_recovered after recovery = %d, want 1", got)
		}
		// Second outage on WAL emits backup_failing once and recovers once.
		down.Store(true)
		fh.put(t, tenant, "z", "1")
		l.nextWAL = clock.Mono{}
		for range 10 {
			if _, err := l.Step(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if got := countEvent(l.logs.String(), "backup_failing"); got != 2 {
			t.Errorf("backup_failing on second outage = %d, want 2", got)
		}
		down.Store(false)
		fh.put(t, tenant, "z2", "2")
		l.pass(t)
		if got := countEvent(l.logs.String(), "backup_recovered"); got != 2 {
			t.Errorf("backup_recovered on second recovery = %d, want 2", got)
		}
	})
}

// strayUploadStore adds one upload to every page of incomplete uploads.
type strayUploadStore struct {
	objstore.Store
	stray objstore.IncompleteUpload
}

func (s *strayUploadStore) ListIncompletePage(ctx context.Context, prefix string, cursor opt.Val[objstore.PageCursor], maxKeys int) (objstore.ListIncompletePageResult, error) {
	page, err := s.Store.ListIncompletePage(ctx, prefix, cursor, maxKeys)
	page.Uploads = append(page.Uploads, s.stray)
	return page, err
}
