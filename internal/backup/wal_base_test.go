package backup

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestWALPassBatchingWatermarkOrderLagAndErrRangeReclaimed(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	rec := newRecordingStore(mem)
	host := newFakeHost(dbID, clk, "meta")
	var tlMu sync.Mutex
	var timeline []string
	host.setTimeline(&tlMu, &timeline)
	rec.setTimeline(&tlMu, &timeline)

	big := bytes.Repeat([]byte("a"), 5<<20)
	host.appendEntry("meta", t0, big)
	host.appendEntry("meta", t0.Add(time.Second), big)
	host.heldFiles["meta"] = map[string][]byte{"kv/m": []byte("m")}

	firstLagCount := 0
	s, err := New(Config{
		Store:     rec,
		Retention: time.Hour,
		Host:      host,
		Clock:     clk,
		OnFirstLag: func() {
			firstLagCount++
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, lag := s.Stats(); lag.IsSome() {
		t.Fatalf("lag before first send = %v, want None", lag)
	}
	writeTestManifest(t, mem, dbID, "meta", 0, 0, t0, map[string][]byte{"kv/m": []byte("m")})
	driveUntilIdle(t, s, 32)

	wals, err := mem.List(t.Context(), "shards/meta/wal/")
	if err != nil || len(wals) != 2 {
		t.Fatalf("WAL segments = %v, err = %v, want 2 separate batches", wals, err)
	}
	raw, err := mem.Get(t.Context(), wals[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	_, payload, err := backupfmt.DecodeEnvelope(raw)
	if err != nil {
		t.Fatal(err)
	}
	frames, err := DecodeWALFrames(payload)
	if err != nil || len(frames) != 1 || frames[0].Meta.LSN != 1 {
		t.Fatalf("DecodeWALFrames = %v, err = %v, want 1 frame at LSN 1", frames, err)
	}
	corrupt := bytes.Clone(payload)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, err := DecodeWALFrames(corrupt); err == nil {
		t.Fatalf("DecodeWALFrames accepted corrupted frame CRC")
	}

	// Unified timeline across store and host must enforce:
	// AdvanceWatermarkFloor < Put(watermarks/single.pb) < MarkShipped.
	tlMu.Lock()
	tl := slices.Clone(timeline)
	tlMu.Unlock()
	advIdx := slices.Index(tl, "host:advance_watermark_floor")
	wmPutIdx := slices.Index(tl, "store:put:watermarks/single.pb")
	markIdx := slices.Index(tl, "host:mark_shipped:meta")
	if advIdx < 0 || wmPutIdx < 0 || markIdx < 0 {
		t.Fatalf("missing expected timeline events in %v", tl)
	}
	if advIdx >= wmPutIdx {
		t.Fatalf("AdvanceWatermarkFloor (idx %d) did not precede Put(watermarks/single.pb) (idx %d): %v", advIdx, wmPutIdx, tl)
	}
	if wmPutIdx >= markIdx {
		t.Fatalf("Put(watermarks/single.pb) (idx %d) did not precede MarkShipped (idx %d): %v", wmPutIdx, markIdx, tl)
	}
	if firstLagCount != 1 {
		t.Fatalf("OnFirstLag count = %d, want 1", firstLagCount)
	}
	clk.Advance(5 * time.Second)
	if _, lag := s.Stats(); !lag.IsSome() {
		t.Fatalf("lag after send = None, want Some")
	} else if got, _ := lag.Get(); got != 5*time.Second {
		t.Fatalf("lag = %s, want 5s", got)
	}

	host.appendEntry("meta", t0.Add(6*time.Second), []byte("reclaimed"))
	host.mu.Lock()
	host.reclaimedBelow["meta"] = 4
	host.mu.Unlock()
	clk.Advance(time.Second)
	s.mu.Lock()
	s.nextWALMono = time.Time{}
	s.mu.Unlock()
	driveUntilIdle(t, s, 32)
	s.mu.Lock()
	shippedAfter := s.shippedLSN["meta"]
	s.mu.Unlock()
	if shippedAfter < 3 {
		t.Fatalf("shippedLSN after ErrRangeReclaimed recovery = %d, want >= 3", shippedAfter)
	}
}

func TestWALSkipsWatermarkUploadWhenZeroShardsCompleted(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	host := newFakeHost(dbID, clk, "meta")
	s, err := New(Config{
		Store:     mem,
		Retention: time.Hour,
		Host:      host,
		Clock:     clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.recovered = true
	s.forceBaseAdvance["meta"] = true
	s.mu.Unlock()
	// Run only WAL pass so forceBaseAdvance skips all shards.
	for range 8 {
		more, err := s.stepWAL(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			break
		}
	}
	wmKey, err := backupfmt.WatermarksKey(s.writerID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mem.Get(t.Context(), wmKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("expected no watermarks/single.pb uploaded when 0 shards completed, got err=%v", err)
	}

	// Non-positive HighTime values must be ignored during recovery.
	badPayload, err := backupfmt.EncodeNodeWatermarks(backupfmt.NodeWatermarks{
		DatabaseID: dbID,
		WriterID:   s.writerID,
		Watermarks: []backupfmt.ShardWatermark{
			{ShardID: "meta", ShippedLSN: 1, HighTime: -12345},
			{ShardID: "global", ShippedLSN: 2, HighTime: 0},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	badEnv, err := backupfmt.EncodeEnvelope(dbID, badPayload)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(t.Context(), wmKey, badEnv); err != nil {
		t.Fatal(err)
	}
	s2, err := New(Config{
		Store:     mem,
		Retention: time.Hour,
		Host:      newFakeHost(dbID, clk, "meta", "global"),
		Clock:     clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s2.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 16 {
		if _, err := s2.stepRecovery(t.Context()); err != nil {
			t.Fatal(err)
		}
		s2.mu.Lock()
		done := s2.recovered
		s2.mu.Unlock()
		if done {
			break
		}
	}
	s2.mu.Lock()
	_, hasMeta := s2.highTime["meta"].Get()
	_, hasGlobal := s2.highTime["global"].Get()
	s2.mu.Unlock()
	if hasMeta || hasGlobal {
		t.Fatalf("non-positive HighTime was accepted in recoverWatermarks (meta=%t global=%t)", hasMeta, hasGlobal)
	}
}

func TestWALShipsBeforeFirstBaseEvenDuringDiskFull(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	host := newFakeHost(dbID, clk, "meta")
	host.diskFull = true
	host.appendEntry("meta", t0, []byte("entry-1"))
	host.appendEntry("meta", t0.Add(time.Second), []byte("entry-2"))
	host.heldFiles["meta"] = map[string][]byte{"kv/init.sst": []byte("init")}

	s, err := New(Config{
		Store:     mem,
		Retention: time.Hour,
		Host:      host,
		Clock:     clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	driveUntilIdle(t, s, 32)

	wals, err := mem.List(t.Context(), "shards/meta/wal/")
	if err != nil || len(wals) == 0 {
		t.Fatalf("expected WAL shipped before first base during DISK_FULL, got %v, err=%v", wals, err)
	}
	host.mu.Lock()
	marked := host.markedShipped["meta"]
	host.mu.Unlock()
	if marked != 2 {
		t.Fatalf("markedShipped[meta] = %d, want 2", marked)
	}
	bases, err := mem.List(t.Context(), "shards/meta/bases/")
	if err != nil || len(bases) != 0 {
		t.Fatalf("expected 0 base manifests during DISK_FULL, got %v, err=%v", bases, err)
	}
	wmKey, err := backupfmt.WatermarksKey(s.writerID)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := mem.Get(t.Context(), wmKey)
	if err != nil {
		t.Fatalf("watermarks/single.pb missing: %v", err)
	}
	_, payload, err := backupfmt.DecodeEnvelope(raw)
	if err != nil {
		t.Fatal(err)
	}
	wm, err := backupfmt.DecodeNodeWatermarks(payload)
	if err != nil {
		t.Fatal(err)
	}
	for _, sw := range wm.Watermarks {
		if sw.HighTime <= 0 {
			t.Fatalf("watermark %s had non-positive HighTime %d", sw.ShardID, sw.HighTime)
		}
	}
}

func TestIdleShardPeriodicBaseCutsOnceNotEverySecond(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	host := newFakeHost(dbID, clk, "meta")
	host.appendEntry("meta", t0, []byte("single-entry"))
	host.heldFiles["meta"] = map[string][]byte{"kv/idle.sst": []byte("idle")}

	s, err := New(Config{
		Store:        mem,
		Retention:    time.Hour,
		Host:         host,
		Clock:        clk,
		BasePeriodic: 156 * time.Hour,
		BaseCooldown: 5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	driveUntilIdle(t, s, 64)
	s.mu.Lock()
	genAfterInit := s.nextGen["meta"]
	s.mu.Unlock()
	if genAfterInit != 1 {
		t.Fatalf("nextGen after initial base = %d, want 1", genAfterInit)
	}

	// Advance past BasePeriodic while held.LeaderTime stays pinned at t0.
	clk.Advance(156*time.Hour + time.Second)
	for range 5 {
		clk.Advance(time.Second)
		s.mu.Lock()
		s.nextWALMono = time.Time{}
		s.mu.Unlock()
		driveUntilIdle(t, s, 32)
	}
	s.mu.Lock()
	genAfter := s.nextGen["meta"]
	s.mu.Unlock()
	if genAfter != genAfterInit+1 {
		t.Fatalf("idle shard periodic base storm: nextGen = %d, want %d (exactly 1 new base)", genAfter, genAfterInit+1)
	}

	// Verify manifest.CutTime stayed pinned to held.LeaderTime (t0).
	mk, err := backupfmt.BaseManifestKey("meta", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := mem.Get(t.Context(), mk)
	if err != nil {
		t.Fatalf("periodic manifest missing: %v", err)
	}
	_, payload, err := backupfmt.DecodeEnvelope(raw)
	if err != nil {
		t.Fatal(err)
	}
	m, err := backupfmt.DecodeBaseManifest(payload)
	if err != nil {
		t.Fatal(err)
	}
	if got := time.Unix(0, int64(m.CutTime)).UTC(); !got.Equal(t0) {
		t.Fatalf("manifest.CutTime = %s, want LeaderTime %s", got, t0)
	}
}

func TestRestartRestoresWALBytesAndBaseCompletionPreservesPostCutWALBytes(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0.Add(10 * time.Minute))
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	writeTestManifest(t, mem, dbID, "meta", 1, 0, t0, map[string][]byte{"kv/base.sst": []byte("base")})

	// Seed 3 MiB WAL segment strictly after base@1.
	walKey, err := backupfmt.WalSegmentKey("meta", 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	walEnv, err := backupfmt.EncodeEnvelope(dbID, bytes.Repeat([]byte("w"), 3<<20))
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(t.Context(), walKey, walEnv); err != nil {
		t.Fatal(err)
	}

	host := newFakeHost(dbID, clk, "meta")
	host.appendEntry("meta", t0, []byte("e1"))
	host.appendEntry("meta", t0, []byte("e2"))
	host.appendEntry("meta", t0.Add(time.Minute), bytes.Repeat([]byte("x"), 2<<20))
	host.heldFiles["meta"] = map[string][]byte{"kv/next.sst": []byte("next")}
	host.heldLSN["meta"] = 3

	s, err := New(Config{
		Store:        mem,
		Retention:    time.Hour,
		Host:         host,
		Clock:        clk,
		BaseMinBytes: 4 << 20,
		BaseCooldown: 5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 16 {
		if _, err := s.stepRecovery(t.Context()); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		done := s.recovered
		s.mu.Unlock()
		if done {
			break
		}
	}
	s.mu.Lock()
	restoredBytes := s.shippedWALBytesSinceBase["meta"]
	s.mu.Unlock()
	if restoredBytes < 3<<20 {
		t.Fatalf("restored shippedWALBytesSinceBase = %d, want >= %d", restoredBytes, 3<<20)
	}
	// First WAL pass ships the 2 MiB entry (total > 4 MiB); next WAL tick
	// triggers the size-based base cut.
	driveUntilIdle(t, s, 32)
	s.mu.Lock()
	s.nextWALMono = time.Time{}
	s.mu.Unlock()
	driveUntilIdle(t, s, 32)
	bases, err := mem.List(t.Context(), "shards/meta/bases/")
	if err != nil || len(bases) != 2 {
		t.Fatalf("expected 2 base manifests after 3 MiB restored + 2 MiB shipped (> 4 MiB), got %v, err=%v", bases, err)
	}

	// Verify WAL shipped after cutLSN during an active base upload is retained
	// in shippedWALBytesSinceBase after base completion.
	host.heldFiles["meta"] = map[string][]byte{"kv/cut.sst": []byte("cut")}
	host.heldLSN["meta"] = 3
	s.mu.Lock()
	s.enqueueBaseLocked("meta")
	s.mu.Unlock()
	if _, err := s.stepBase(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Append entry 4 (strictly after cutLSN=3) and ship it while base@3 is active.
	postPayload := bytes.Repeat([]byte("p"), 128<<10)
	host.appendEntry("meta", t0.Add(2*time.Minute), postPayload)
	s.mu.Lock()
	s.activeWAL = nil
	s.nextWALMono = time.Time{}
	s.mu.Unlock()
	for range 8 {
		more, err := s.stepWAL(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			break
		}
	}
	s.mu.Lock()
	postTracked := s.activeBase.postCutWALBytes
	s.mu.Unlock()
	if postTracked <= 0 {
		t.Fatalf("expected positive postCutWALBytes during active base upload, got %d", postTracked)
	}
	for range 16 {
		more, err := s.stepBase(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			break
		}
	}
	s.mu.Lock()
	retained := s.shippedWALBytesSinceBase["meta"]
	s.mu.Unlock()
	if retained != postTracked {
		t.Fatalf("shippedWALBytesSinceBase after base completion = %d, want %d (post-cut WAL bytes)", retained, postTracked)
	}
}

func TestBaseMultipartUploadDiskFullAndWatchdogAbort(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	bigFile := bytes.Repeat([]byte("z"), (9<<20)+17)
	sum := sha256.Sum256(bigFile)
	objKey, err := backupfmt.ObjectBlobKey("meta", sum)
	if err != nil {
		t.Fatal(err)
	}
	host := newFakeHost(dbID, clk, "meta")
	host.heldFiles["meta"] = map[string][]byte{"kv/big.sst": bigFile}
	host.heldLSN["meta"] = 1
	host.heldTime["meta"] = t0
	s, err := New(Config{
		Store:           mem,
		Retention:       time.Hour,
		Host:            host,
		Clock:           clk,
		WatchdogTimeout: 2 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	driveUntilIdle(t, s, 64)
	gotEnv, err := mem.Get(t.Context(), objKey)
	if err != nil {
		t.Fatalf("multipart object missing: %v", err)
	}
	_, gotPayload, err := backupfmt.DecodeEnvelope(gotEnv)
	if err != nil {
		t.Fatalf("DecodeEnvelope multipart object: %v", err)
	}
	if !bytes.Equal(gotPayload, bigFile) {
		t.Fatalf("multipart object payload mismatch: got %d bytes, want %d", len(gotPayload), len(bigFile))
	}

	host.mu.Lock()
	host.heldFiles["meta"] = map[string][]byte{"kv/next.sst": []byte("next")}
	host.heldLSN["meta"] = 2
	host.mu.Unlock()
	s.mu.Lock()
	s.enqueueBaseLocked("meta")
	s.mu.Unlock()
	if _, err := s.stepBase(t.Context()); err != nil {
		t.Fatal(err)
	}
	held := host.lastHeld["meta"]
	host.mu.Lock()
	host.diskFull = true
	host.mu.Unlock()
	if _, err := s.stepBase(t.Context()); !errors.Is(err, errBaseDeferredDiskFull) {
		t.Fatalf("stepBase during DISK_FULL = %v, want errBaseDeferredDiskFull", err)
	}
	if !held.isClosed() {
		t.Fatalf("held snapshot was not closed on DISK_FULL abort")
	}
	s.mu.Lock()
	inFlightLen := len(s.inFlightHashes)
	s.mu.Unlock()
	if inFlightLen != 0 {
		t.Fatalf("inFlightHashes not cleared on DISK_FULL abort: %d", inFlightLen)
	}
}

func TestBaseMultipartUploadRetryReusesBufferedPart(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	rec := newRecordingStore(mem)
	bigFile := make([]byte, (11<<20)+17)
	for i := range bigFile {
		bigFile[i] = byte(i*31 + (i >> 8) + 7)
	}
	sum := sha256.Sum256(bigFile)
	objKey, err := backupfmt.ObjectBlobKey("meta", sum)
	if err != nil {
		t.Fatal(err)
	}
	host := newFakeHost(dbID, clk, "meta")
	host.heldFiles["meta"] = map[string][]byte{"kv/big.sst": bigFile}
	host.heldLSN["meta"] = 1
	host.heldTime["meta"] = t0
	s, err := New(Config{
		Store:     rec,
		Retention: time.Hour,
		Host:      host,
		Clock:     clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}

	failOnce := true
	failed := false
	rec.onAction = func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
		if failOnce && op == objstore.OpUploadPart {
			failOnce = false
			failed = true
			return objstore.ErrUnreachable
		}
		return nil
	}

	s.mu.Lock()
	s.enqueueBaseLocked("meta")
	s.mu.Unlock()
	sawErr := false
	done := false
	for range 32 {
		more, err := s.stepBase(t.Context())
		if err != nil {
			if !sawErr && errors.Is(err, objstore.ErrUnreachable) {
				sawErr = true
				continue
			}
			t.Fatalf("stepBase: %v", err)
		}
		if !more {
			done = true
			break
		}
	}
	if !failed || !sawErr {
		t.Fatalf("expected one injected UploadPart failure (failed=%t sawErr=%t)", failed, sawErr)
	}
	if !done {
		t.Fatal("stepBase did not finish multipart upload retry within 32 steps")
	}
	gotEnv, err := mem.Get(t.Context(), objKey)
	if err != nil {
		t.Fatalf("multipart object missing: %v", err)
	}
	_, gotPayload, err := backupfmt.DecodeEnvelope(gotEnv)
	if err != nil {
		t.Fatalf("DecodeEnvelope multipart object: %v", err)
	}
	if !bytes.Equal(gotPayload, bigFile) {
		t.Fatalf("multipart object payload mismatch after UploadPart retry: got %d bytes, want %d", len(gotPayload), len(bigFile))
	}
	if inc, err := mem.ListIncomplete(t.Context(), "shards/"); err != nil || len(inc) != 0 {
		t.Fatalf("expected 0 incomplete uploads after retry completed, got %v, %v", inc, err)
	}
}

func TestBaseWatchdogAbortsStalledUpload(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	rec := newRecordingStore(mem)
	host := newFakeHost(dbID, clk, "meta")
	host.heldFiles["meta"] = map[string][]byte{"kv/stall.sst": []byte("payload")}
	host.heldLSN["meta"] = 1
	host.heldTime["meta"] = t0
	s, err := New(Config{
		Store:           rec,
		Retention:       time.Hour,
		Host:            host,
		Clock:           clk,
		WatchdogTimeout: 2 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.enqueueBaseLocked("meta")
	s.mu.Unlock()
	if _, err := s.stepBase(t.Context()); err != nil {
		t.Fatal(err)
	}
	held := host.lastHeld["meta"]
	s.mu.Lock()
	s.activeBase.lastProgressMono = s.activeBase.lastProgressMono.Add(-3 * time.Minute)
	s.mu.Unlock()
	if _, err := s.stepBase(t.Context()); err == nil {
		t.Fatalf("expected watchdog abort error")
	}
	if !held.isClosed() {
		t.Fatalf("held checkpoint not closed on watchdog abort")
	}
	s.mu.Lock()
	active := s.activeBase
	inFlight := len(s.inFlightHashes)
	s.mu.Unlock()
	if active != nil || inFlight != 0 {
		t.Fatalf("after watchdog abort active=%v inFlight=%d, want nil and 0", active, inFlight)
	}
}

func TestBaseAbandonedAfterLostManifestPutProtectsObjectsFromActiveGC(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	rec := newRecordingStore(mem)
	payload := []byte("persisted-manifest-object")
	sum := sha256.Sum256(payload)
	objKey, err := backupfmt.ObjectBlobKey("meta", sum)
	if err != nil {
		t.Fatal(err)
	}
	host := newFakeHost(dbID, clk, "meta")
	host.heldFiles["meta"] = map[string][]byte{"kv/new.sst": payload}
	host.heldLSN["meta"] = 1
	host.heldTime["meta"] = t0
	s, err := New(Config{
		Store:     rec,
		Retention: time.Hour,
		Host:      host,
		Clock:     clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Simulate an active GC pass that already finished listing manifests
	// before this base wrote manifest.pb.
	s.mu.Lock()
	s.recovered = true
	s.pendingBaseChecked["meta"] = true
	s.gcActiveRefs["meta"] = map[[32]byte]struct{}{}
	s.activeGC = &gcPassState{
		phase:        gcDeleteObject,
		shards:       []ids.ShardID{"meta"},
		objectKeys:   []backupfmt.ObjectKey{objKey},
		retainedRefs: map[[32]byte]struct{}{},
	}
	s.enqueueBaseLocked("meta")
	s.mu.Unlock()

	// Persist manifest.pb to mem while returning ErrUnreachable.
	lostPut := false
	rec.onPutData = func(key backupfmt.ObjectKey, data []byte) (bool, error) {
		if strings.HasSuffix(key.String(), "/manifest.pb") {
			if perr := mem.Put(t.Context(), key, data); perr != nil {
				return true, perr
			}
			lostPut = true
			return true, objstore.ErrUnreachable
		}
		return false, nil
	}
	for range 8 {
		_, err := s.stepBase(t.Context())
		if errors.Is(err, objstore.ErrUnreachable) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !lostPut {
		t.Fatalf("manifest PUT was not attempted")
	}
	// Abort via DISK_FULL after the manifest PUT attempt.
	host.mu.Lock()
	host.diskFull = true
	host.mu.Unlock()
	if _, err := s.stepBase(t.Context()); !errors.Is(err, errBaseDeferredDiskFull) {
		t.Fatalf("stepBase DISK_FULL abort = %v, want errBaseDeferredDiskFull", err)
	}
	// Finish GC; every object referenced by the persisted manifest must survive.
	for range 64 {
		more, err := s.stepGC(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			break
		}
	}
	if _, err := mem.Get(t.Context(), objKey); err != nil {
		t.Fatalf("object referenced by persisted manifest was swept after abandonBase: %v", err)
	}
}

func TestOrphanedIncompleteUploadsSweptByGCAfterAbortFailure(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	rec := newRecordingStore(mem)
	bigFile := bytes.Repeat([]byte("m"), (9<<20)+1)
	host := newFakeHost(dbID, clk, "meta")
	host.heldFiles["meta"] = map[string][]byte{"kv/big.sst": bigFile}
	host.heldLSN["meta"] = 1
	host.heldTime["meta"] = t0
	s, err := New(Config{
		Store:     rec,
		Retention: time.Hour,
		Host:      host,
		Clock:     clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.recovered = true
	s.enqueueBaseLocked("meta")
	s.mu.Unlock()
	// Advance until StartMultipart has created an incomplete upload.
	for range 6 {
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
		if inc, _ := mem.ListIncomplete(t.Context(), "shards/"); len(inc) == 1 {
			break
		}
	}
	// Fail AbortIncomplete during DISK_FULL abort.
	abortFail := true
	rec.onAction = func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
		if abortFail && op == objstore.OpAbortIncomplete {
			return objstore.ErrUnreachable
		}
		return nil
	}
	host.mu.Lock()
	host.diskFull = true
	host.mu.Unlock()
	if _, err := s.stepBase(t.Context()); !errors.Is(err, objstore.ErrUnreachable) {
		t.Fatalf("expected abort failure error, got %v", err)
	}
	if inc, err := mem.ListIncomplete(t.Context(), "shards/"); err != nil || len(inc) != 1 {
		t.Fatalf("expected 1 orphaned incomplete upload before GC, got %v, %v", inc, err)
	}
	// Destination recovers and GC runs; 0 incomplete uploads must remain.
	abortFail = false
	s.mu.Lock()
	s.nextWALMono = clock.Monotonic().Add(time.Hour)
	s.mu.Unlock()
	driveUntilIdle(t, s, 64)
	if inc, err := mem.ListIncomplete(t.Context(), "shards/"); err != nil || len(inc) != 0 {
		t.Fatalf("expected 0 incomplete uploads after GC, got %v, %v", inc, err)
	}
}

func TestReclaimedWALJumpsToRetainedBaseContiguousEnd(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	putWAL := func(t *testing.T, mem objstore.Store, dbID ids.DatabaseID, first, last logentry.LSN) {
		t.Helper()
		k, err := backupfmt.WalSegmentKey("meta", first, last)
		if err != nil {
			t.Fatal(err)
		}
		env, err := backupfmt.EncodeEnvelope(dbID, []byte("wal"))
		if err != nil {
			t.Fatal(err)
		}
		if err := mem.Put(t.Context(), k, env); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		name           string
		storedWALSpans [][2]logentry.LSN
		totalEntries   int
		reclaimedBelow logentry.LSN
		wantFirst      logentry.LSN
		wantLast       logentry.LSN
		wantMarked     logentry.LSN
	}{
		{
			name:           "newer_wal_still_local",
			storedWALSpans: [][2]logentry.LSN{{2, 3}},
			totalEntries:   6,
			reclaimedBelow: 5,
			wantFirst:      6,
			wantLast:       6,
			wantMarked:     6,
		},
		{
			name:           "newer_wal_reclaimed_after_second_base",
			storedWALSpans: [][2]logentry.LSN{{2, 3}, {6, 8}},
			totalEntries:   10,
			reclaimedBelow: 9,
			wantFirst:      9,
			wantLast:       10,
			wantMarked:     10,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakeClock(t0)
			dbID := mustDBID(t)
			mem := objstore.NewMem()
			writeTestManifest(t, mem, dbID, "meta", 1, 0, t0, map[string][]byte{"kv/b1.sst": []byte("b1")})
			writeTestManifest(t, mem, dbID, "meta", 5, 1, t0, map[string][]byte{"kv/b5.sst": []byte("b5")})
			for _, sp := range tc.storedWALSpans {
				putWAL(t, mem, dbID, sp[0], sp[1])
			}

			host := newFakeHost(dbID, clk, "meta")
			for i := range tc.totalEntries {
				host.appendEntry("meta", t0.Add(time.Duration(i)*time.Second), []byte("p"))
			}
			host.reclaimedBelow["meta"] = tc.reclaimedBelow

			s, err := New(Config{
				Store:        mem,
				Retention:    time.Hour,
				Host:         host,
				Clock:        clk,
				BaseMinBytes: 4 << 20,
				BaseCooldown: 5 * time.Minute,
				BasePeriodic: 156 * time.Hour,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
				t.Fatal(err)
			}
			driveUntilIdle(t, s, 64)

			s.mu.Lock()
			forced := s.forceBaseAdvance["meta"]
			shipped := s.shippedLSN["meta"]
			s.mu.Unlock()
			if forced {
				t.Fatalf("forceBaseAdvance[meta] = true, want false")
			}
			if shipped != tc.wantMarked {
				t.Fatalf("shippedLSN[meta] = %d, want %d", shipped, tc.wantMarked)
			}
			bases, err := mem.List(t.Context(), "shards/meta/bases/")
			if err != nil || len(bases) != 2 {
				t.Fatalf("bases = %v, err=%v; want 2 (no forced base advance)", bases, err)
			}
			wantKey, err := backupfmt.WalSegmentKey("meta", tc.wantFirst, tc.wantLast)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := mem.Get(t.Context(), wantKey); err != nil {
				t.Fatalf("missing expected WAL segment %s: %v", wantKey, err)
			}
			host.mu.Lock()
			marked := host.markedShipped["meta"]
			host.mu.Unlock()
			if marked != tc.wantMarked {
				t.Fatalf("markedShipped[meta] = %d, want %d", marked, tc.wantMarked)
			}
		})
	}
}

func TestMultiShardReclaimedWALDoesNotEmitRecoveredInSamePass(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	writeTestManifest(t, mem, dbID, "meta", 1, 0, t0, map[string][]byte{"kv/m.sst": []byte("m")})
	writeTestManifest(t, mem, dbID, "global", 1, 0, t0, map[string][]byte{"kv/g.sst": []byte("g")})

	host := newFakeHost(dbID, clk, "meta", "global")
	for _, sh := range []ids.ShardID{"meta", "global"} {
		for i := range 4 {
			host.appendEntry(sh, t0.Add(time.Duration(i)*time.Second), []byte("p"))
		}
		host.heldFiles[sh] = map[string][]byte{"kv/new.sst": []byte("new")}
	}
	host.reclaimedBelow["meta"] = 4

	var logBuf bytes.Buffer
	s, err := New(Config{
		Store:        mem,
		Retention:    time.Hour,
		Host:         host,
		Clock:        clk,
		Logger:       logging.New(&logBuf, slog.LevelInfo),
		BaseMinBytes: 4 << 20,
		BaseCooldown: 5 * time.Minute,
		BasePeriodic: 156 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 16 {
		if _, err := s.stepRecovery(t.Context()); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		done := s.recovered
		s.mu.Unlock()
		if done {
			break
		}
	}
	for range 16 {
		more, err := s.stepWAL(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			break
		}
	}
	if got := countEvent(logBuf.String(), "backup_failing"); got != 1 {
		t.Fatalf("backup_failing count = %d, want 1; log=%s", got, logBuf.String())
	}
	if got := countEvent(logBuf.String(), "backup_recovered"); got != 0 {
		t.Fatalf("backup_recovered emitted %d times in the same WAL pass as ErrRangeReclaimed; log=%s", got, logBuf.String())
	}
	globalWAL, err := backupfmt.WalSegmentKey("global", 2, 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mem.Get(t.Context(), globalWAL); err != nil {
		t.Fatalf("healthy shard global did not ship WAL segment %s: %v", globalWAL, err)
	}
	// A subsequent WAL pass while meta is still skipped under DISK_FULL must
	// not emit backup_recovered either.
	host.mu.Lock()
	host.diskFull = true
	host.mu.Unlock()
	s.mu.Lock()
	s.nextWALMono = time.Time{}
	s.mu.Unlock()
	driveUntilIdle(t, s, 64)
	if got := countEvent(logBuf.String(), "backup_recovered"); got != 0 {
		t.Fatalf("backup_recovered emitted %d times while meta remained skipped for forced base advance; log=%s", got, logBuf.String())
	}
	// Once meta completes its forced base and a clean WAL pass runs,
	// backup_recovered emits once.
	host.mu.Lock()
	host.diskFull = false
	host.mu.Unlock()
	driveUntilIdle(t, s, 64)
	s.mu.Lock()
	s.nextWALMono = time.Time{}
	s.mu.Unlock()
	driveUntilIdle(t, s, 64)
	if got := countEvent(logBuf.String(), "backup_recovered"); got != 1 {
		t.Fatalf("backup_recovered count after recovery = %d, want 1; log=%s", got, logBuf.String())
	}
}
