package backup

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"os"
	"path/filepath"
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
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestForcedOrderObjectSurvivesWhenLastOldManifestDeletedDuringBase(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	sharedBytes := []byte("shared-sst-payload-bytes")
	oldManifest := writeTestManifest(t, mem, dbID, "meta", 1, 0, t0, map[string][]byte{
		"kv/000001.sst": sharedBytes,
	})
	sum := sha256.Sum256(sharedBytes)
	objKey, err := backupfmt.ObjectBlobKey("meta", sum)
	if err != nil {
		t.Fatal(err)
	}
	host := newFakeHost(dbID, clk, "meta")
	host.heldFiles["meta"] = map[string][]byte{"kv/000001.sst": sharedBytes}
	host.heldLSN["meta"] = 2
	host.heldTime["meta"] = t0.Add(time.Hour)

	s, err := New(Config{
		Store:        mem,
		Retention:    30 * time.Minute,
		Host:         host,
		Clock:        clk,
		BaseMinBytes: 1,
		BaseCooldown: time.Second,
		BasePeriodic: 2 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	driveUntilIdle(t, s, 64)
	clk.Advance(3 * time.Hour)
	s.mu.Lock()
	s.nextWALMono = time.Time{}
	s.mu.Unlock()

	atExistence := make(chan struct{})
	releaseBase := make(chan struct{})
	var hitExistence bool
	var hitMu sync.Mutex
	s.setHook(func(stage hookStage, shard ids.ShardID, key backupfmt.ObjectKey) {
		if stage == hookAfterBaseExistenceCheck && shard == "meta" && key == objKey {
			hitMu.Lock()
			hitExistence = true
			hitMu.Unlock()
			close(atExistence)
			<-releaseBase
		}
	})

	calls := testworkers.Start(1, func(int) error {
		for range 64 {
			next, err := s.Step(t.Context())
			if err != nil {
				return err
			}
			if !next.More {
				break
			}
		}
		hitMu.Lock()
		ok := hitExistence
		hitMu.Unlock()
		if !ok {
			close(atExistence)
			return errors.New("never hit hookAfterBaseExistenceCheck")
		}
		return nil
	})

	<-atExistence
	hitMu.Lock()
	ok := hitExistence
	hitMu.Unlock()
	if !ok {
		if err := calls.Wait(); err != nil {
			t.Fatal(err)
		}
		t.Fatal("hookAfterBaseExistenceCheck was not triggered")
	}
	if err := mem.Delete(t.Context(), oldManifest); err != nil {
		t.Fatal(err)
	}
	if !s.objectReferenced("meta", map[[32]byte]struct{}{}, sum) {
		t.Fatalf("object digest was not protected by inFlightHashes between existence check and manifest write")
	}
	if err := s.deleteOwnedKey(t.Context(), dbID, "meta", objKey, true); err != nil {
		t.Fatal(err)
	}
	if _, err := mem.Get(t.Context(), objKey); err != nil {
		t.Fatalf("shared object vanished during window before manifest write: %v", err)
	}
	close(releaseBase)
	if err := calls.Wait(); err != nil {
		t.Fatalf("Shipper.Step error: %v", err)
	}
	if _, err := mem.Get(t.Context(), objKey); err != nil {
		t.Fatalf("shared object missing after new manifest write: %v", err)
	}
	manifests, err := mem.List(t.Context(), "shards/meta/bases/")
	if err != nil || len(manifests) != 1 {
		t.Fatalf("manifests = %v, err = %v, want 1 new manifest", manifests, err)
	}
}

func TestManifestCompletionTransfersHashesIntoGCActiveRefs(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	payload := []byte("new-base-object")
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
	driveUntilIdle(t, s, 64)
	s.mu.Lock()
	s.gcActiveRefs["meta"] = map[[32]byte]struct{}{}
	s.activeGC = &gcPassState{phase: gcDeleteObject, shards: []ids.ShardID{"meta"}, retainedRefs: map[[32]byte]struct{}{}}
	s.enqueueBaseLocked("meta")
	s.mu.Unlock()
	for range 10 {
		more, err := s.stepBase(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			break
		}
	}
	s.mu.Lock()
	inFlight := s.inFlightHashes[sum]
	_, inGCRefs := s.gcActiveRefs["meta"][sum]
	s.mu.Unlock()
	if inFlight != 0 {
		t.Fatalf("inFlightHashes count = %d after manifest write, want 0", inFlight)
	}
	if !inGCRefs {
		t.Fatalf("digest was not inserted into gcActiveRefs before leaving inFlightHashes")
	}
	if err := s.deleteOwnedKey(t.Context(), dbID, "meta", objKey, true); err != nil {
		t.Fatal(err)
	}
	if _, err := mem.Get(t.Context(), objKey); err != nil {
		t.Fatalf("object deleted despite gcActiveRefs protection: %v", err)
	}
}

func TestRecoveryGenContiguousChainAbortsAndPendingBaseBeforeSweep(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	pendingPayload := []byte("pre-uploaded-object-bytes")
	pendingSum := sha256.Sum256(pendingPayload)
	pendingObjKey, err := backupfmt.ObjectBlobKey("meta", pendingSum)
	if err != nil {
		t.Fatal(err)
	}
	envObj, err := backupfmt.EncodeEnvelope(dbID, pendingPayload)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(t.Context(), pendingObjKey, envObj); err != nil {
		t.Fatal(err)
	}
	incompKey, err := backupfmt.BaseManifestKey("meta", 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mem.StartMultipart(t.Context(), incompKey, 10<<20); err != nil {
		t.Fatal(err)
	}
	for _, span := range []walSpan{{1, 2, 0}, {4, 5, 0}} {
		k, err := backupfmt.WalSegmentKey("meta", span.first, span.last)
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

	host := newFakeHost(dbID, clk, "meta")
	host.heldFiles["meta"] = map[string][]byte{"kv/000001.sst": pendingPayload}
	host.heldLSN["meta"] = 2
	host.heldTime["meta"] = t0
	rec := newRecordingStore(mem)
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
	gotGen := s.nextGen["meta"]
	gotShipped := s.shippedLSN["meta"]
	checked := s.pendingBaseChecked["meta"]
	s.mu.Unlock()
	if gotGen != 4 {
		t.Fatalf("nextGen[meta] = %d, want 4", gotGen)
	}
	if gotShipped != 2 {
		t.Fatalf("shippedLSN[meta] = %d, want 2 (stop at gap before 4..5)", gotShipped)
	}
	if checked {
		t.Fatalf("pendingBaseChecked[meta] = true immediately after recovery, want false")
	}
	incomp, err := mem.ListIncomplete(t.Context(), "")
	if err != nil || len(incomp) != 0 {
		t.Fatalf("incomplete uploads after recovery = %v, %v, want empty", incomp, err)
	}

	// Force the first base attempt to fail while GC attempts to run; object
	// sweep must stay held until the first base attempt completes.
	host.mu.Lock()
	host.holdErr = errors.New("temporary checkpoint hold failure")
	host.mu.Unlock()
	s.mu.Lock()
	s.gcDue = true
	s.enqueueBaseLocked("meta")
	s.mu.Unlock()
	for range 16 {
		if _, err := s.stepGC(t.Context()); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		done := s.activeGC == nil
		s.mu.Unlock()
		if done {
			break
		}
	}
	if _, err := mem.Get(t.Context(), pendingObjKey); err != nil {
		t.Fatalf("pre-uploaded object was swept while first base attempt was pending/failing: %v", err)
	}

	// Now let the first base attempt succeed and confirm reuse without re-upload.
	host.mu.Lock()
	host.holdErr = nil
	host.mu.Unlock()
	driveUntilIdle(t, s, 64)
	if _, err := mem.Get(t.Context(), pendingObjKey); err != nil {
		t.Fatalf("pre-uploaded object missing after base completion: %v", err)
	}
	rec.mu.Lock()
	for _, k := range rec.putKeys {
		if k == pendingObjKey.String() {
			rec.mu.Unlock()
			t.Fatalf("pending base re-uploaded already-existing object %s", k)
		}
	}
	rec.mu.Unlock()
}

func TestRecoveryStartsFromOldestBaseAndShipsGapBeforeMarkShipped(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	writeTestManifest(t, mem, dbID, "meta", 1, 0, t0, map[string][]byte{"kv/b1.sst": []byte("b1")})
	writeTestManifest(t, mem, dbID, "meta", 5, 1, t0.Add(time.Minute), map[string][]byte{"kv/b5.sst": []byte("b5")})

	wal23, err := backupfmt.WalSegmentKey("meta", 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	env23, err := backupfmt.EncodeEnvelope(dbID, []byte("wal23"))
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(t.Context(), wal23, env23); err != nil {
		t.Fatal(err)
	}

	host := newFakeHost(dbID, clk, "meta")
	for i := range 6 {
		host.appendEntry("meta", t0.Add(time.Duration(i)*time.Second), []byte("payload"))
	}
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
	driveUntilIdle(t, s, 64)

	wal45, err := backupfmt.WalSegmentKey("meta", 4, 5)
	if err != nil {
		t.Fatal(err)
	}
	wal66, err := backupfmt.WalSegmentKey("meta", 6, 6)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mem.Get(t.Context(), wal45); err != nil {
		t.Fatalf("missing WAL gap segment 4-5: %v", err)
	}
	if _, err := mem.Get(t.Context(), wal66); err != nil {
		t.Fatalf("missing WAL segment 6-6: %v", err)
	}
	host.mu.Lock()
	marked := host.markedShipped["meta"]
	host.mu.Unlock()
	if marked != 6 {
		t.Fatalf("markedShipped[meta] = %d, want 6", marked)
	}
}

func TestRecoveryRetriesTransientErrorsWithoutSkippingManifestOrAbort(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	mk := writeTestManifest(t, mem, dbID, "meta", 7, 2, t0, map[string][]byte{"kv/m.sst": []byte("m")})
	incompKey, err := backupfmt.BaseManifestKey("meta", 8, 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mem.StartMultipart(t.Context(), incompKey, 10<<20); err != nil {
		t.Fatal(err)
	}

	rec := newRecordingStore(mem)
	var failManifestOnce, failAbortOnce bool
	rec.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
		k, _ := key.Get()
		if op == objstore.OpGet && k == mk && !failManifestOnce {
			failManifestOnce = true
			return objstore.ErrUnreachable
		}
		if op == objstore.OpAbortIncomplete && k == incompKey && !failAbortOnce {
			failAbortOnce = true
			return objstore.ErrUnreachable
		}
		return nil
	}

	s, err := New(Config{
		Store:     rec,
		Retention: time.Hour,
		Host:      newFakeHost(dbID, clk, "meta"),
		Clock:     clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 32 {
		_, err := s.stepRecovery(t.Context())
		if err != nil && !errors.Is(err, objstore.ErrUnreachable) {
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
	_, hasBase := s.lastBase["meta"]
	shipped := s.shippedLSN["meta"]
	s.mu.Unlock()
	if !hasBase || shipped != 7 {
		t.Fatalf("recovery skipped manifest on transient error: hasBase=%t shippedLSN=%d, want true and 7", hasBase, shipped)
	}
	if inc, err := mem.ListIncomplete(t.Context(), "shards/"); err != nil || len(inc) != 0 {
		t.Fatalf("recovery skipped incomplete upload abort on transient error: %v, %v", inc, err)
	}
}

func TestRecoveryAtBucketRootIgnoresForeignIncompleteUpload(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	srv := s3fake.New(s3fake.Options{Bucket: "bkt", ConditionalMode: s3fake.Conditional412})
	defer srv.Close()
	// Initiate an incomplete multipart upload under a foreign prefix.
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL()+"/bkt/other/foo?uploads=", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("create foreign multipart upload status = %d, want 200", resp.StatusCode)
	}
	if srv.IncompleteCount() != 1 {
		t.Fatalf("expected 1 foreign incomplete upload seeded, got %d", srv.IncompleteCount())
	}

	store := openS3FakeBackupStore(t, srv, "")
	s, err := New(Config{
		Store:     store,
		Retention: time.Hour,
		Host:      newFakeHost(mustDBID(t), newFakeClock(t0), "meta"),
		Clock:     newFakeClock(t0),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 16 {
		if _, err := s.stepRecovery(t.Context()); err != nil {
			t.Fatalf("recovery failed on foreign incomplete upload at bucket root: %v", err)
		}
		s.mu.Lock()
		done := s.recovered
		s.mu.Unlock()
		if done {
			break
		}
	}
	if srv.IncompleteCount() != 1 {
		t.Fatalf("foreign incomplete upload was disturbed: count=%d, want 1", srv.IncompleteCount())
	}
}

func TestIncompleteSweepRemovesOwnWatermarksAndMarkerIgnoringForeign(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)

	stageTmp := func(t *testing.T, dir, tok, key string) string {
		t.Helper()
		tmpDir := filepath.Join(dir, ".tmp")
		if err := os.MkdirAll(tmpDir, 0o700); err != nil {
			t.Fatal(err)
		}
		enc := base64.RawURLEncoding.EncodeToString([]byte(key))
		p := filepath.Join(tmpDir, "p."+tok+"."+enc)
		if err := os.WriteFile(p, []byte("staged"), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	assertExists := func(t *testing.T, p string, want bool) {
		t.Helper()
		_, err := os.Stat(p)
		if want && err != nil {
			t.Fatalf("expected %s to remain untouched, stat err=%v", p, err)
		}
		if !want && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %s to be removed, stat err=%v", p, err)
		}
	}

	for _, mode := range []string{"recovery", "gc"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			st, err := objstore.Open(t.Context(), "file://"+dir, objstore.Options{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = st.Close() })

			s, err := New(Config{
				Store:     st,
				Retention: time.Hour,
				Host:      newFakeHost(dbID, clk, "meta"),
				Clock:     clk,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
				t.Fatal(err)
			}

			ownWM := stageTmp(t, dir, "0000000000000001", s.watermarksKey.String())
			ownMarker := stageTmp(t, dir, "0000000000000002", backupfmt.MarkerKey().String())
			foreignWM := stageTmp(t, dir, "0000000000000003", "watermarks/other.pb")
			foreignOther := stageTmp(t, dir, "0000000000000004", "other/foo")

			if mode == "recovery" {
				for range 32 {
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
			} else {
				s.mu.Lock()
				s.recovered = true
				s.pendingBaseChecked["meta"] = true
				s.gcDue = true
				s.mu.Unlock()
				for range 32 {
					more, err := s.stepGC(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					if !more {
						break
					}
				}
			}

			assertExists(t, ownWM, false)
			assertExists(t, ownMarker, false)
			assertExists(t, foreignWM, true)
			assertExists(t, foreignOther, true)
		})
	}
}

func TestCorruptManifestStopsGCAndRecovery(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0.Add(48 * time.Hour))
	myID := mustDBID(t)

	for _, tc := range []struct {
		name    string
		corrupt func(t *testing.T, raw []byte) []byte
	}{
		{
			name: "corrupt_envelope",
			corrupt: func(_ *testing.T, raw []byte) []byte {
				// Flip 1 bit in the trailing CRC-32C.
				out := bytes.Clone(raw)
				out[len(out)-1] ^= 0x01
				return out
			},
		},
		{
			name: "undecodable_payload",
			corrupt: func(t *testing.T, _ []byte) []byte {
				t.Helper()
				env, err := backupfmt.EncodeEnvelope(myID, []byte{0xff, 0xff, 0xff, 0xff})
				if err != nil {
					t.Fatal(err)
				}
				return env
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := objstore.NewMem()
			payload := []byte("protected-by-corrupt-manifest")
			sum := sha256.Sum256(payload)
			objKey, err := backupfmt.ObjectBlobKey("meta", sum)
			if err != nil {
				t.Fatal(err)
			}
			mk := writeTestManifest(t, mem, myID, "meta", 1, 0, t0, map[string][]byte{"kv/p.sst": payload})
			raw, err := mem.Get(t.Context(), mk)
			if err != nil {
				t.Fatal(err)
			}
			if err := mem.Put(t.Context(), mk, tc.corrupt(t, raw)); err != nil {
				t.Fatal(err)
			}

			s, err := New(Config{
				Store:     mem,
				Retention: time.Hour,
				Host:      newFakeHost(myID, clk, "meta"),
				Clock:     clk,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
				t.Fatal(err)
			}
			// Recovery must fail cleanly instead of silently skipping the corrupt manifest.
			var recErr error
			for range 16 {
				if _, err := s.stepRecovery(t.Context()); err != nil {
					recErr = err
					break
				}
			}
			if recErr == nil {
				t.Fatalf("recovery silently skipped corrupt manifest (%s)", tc.name)
			}
			// GC must also fail and preserve every object referenced by the manifest.
			s.mu.Lock()
			s.recovered = true
			s.pendingBaseChecked["meta"] = true
			s.gcDue = true
			s.mu.Unlock()
			var gcErr error
			for range 16 {
				if _, err := s.stepGC(t.Context()); err != nil {
					gcErr = err
					break
				}
			}
			if gcErr == nil {
				t.Fatalf("GC silently skipped corrupt manifest (%s)", tc.name)
			}
			if _, err := mem.Get(t.Context(), objKey); err != nil {
				t.Fatalf("object referenced by corrupt manifest was deleted: %v", err)
			}
		})
	}
}

func TestPaginatedRecoveryAndGCAdvanceOnePagePerStep(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0.Add(48 * time.Hour))
	myID := mustDBID(t)
	mem := objstore.NewMem()
	for i := range 5 {
		lsn := logentry.LSN(i + 1)
		cut := t0.Add(time.Duration(i) * time.Hour)
		if i == 4 {
			cut = clk.Now().Add(-10 * time.Minute)
		}
		writeTestManifest(t, mem, myID, "meta", lsn, backupfmt.BaseGen(i), cut, map[string][]byte{
			"kv/file.sst": []byte{byte(i)},
		})
		wk, err := backupfmt.WalSegmentKey("meta", lsn, lsn)
		if err != nil {
			t.Fatal(err)
		}
		env, err := backupfmt.EncodeEnvelope(myID, []byte("w"))
		if err != nil {
			t.Fatal(err)
		}
		if err := mem.Put(t.Context(), wk, env); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 3 {
		ik, err := backupfmt.BaseManifestKey("meta", logentry.LSN(10+i), backupfmt.BaseGen(10+i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mem.StartMultipart(t.Context(), ik, 10<<20); err != nil {
			t.Fatal(err)
		}
	}

	rec := newRecordingStore(mem)
	s, err := New(Config{
		Store:     rec,
		Retention: time.Hour,
		Host:      newFakeHost(myID, clk, "meta"),
		Clock:     clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	s.listPageSize = 2
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	steps := 0
	for range 128 {
		steps++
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
	gotShipped := s.shippedLSN["meta"]
	gotNextGen := s.nextGen["meta"]
	s.mu.Unlock()
	if gotShipped != 5 || gotNextGen != 13 {
		t.Fatalf("paginated recovery shippedLSN=%d nextGen=%d, want 5 and 13", gotShipped, gotNextGen)
	}
	rec.mu.Lock()
	maxes := slices.Clone(rec.listPageMax)
	rec.mu.Unlock()
	if len(maxes) < 7 {
		t.Fatalf("expected multi-page listing calls (bases>=3, wal>=3, incomplete>=2), got %d calls: %v", len(maxes), maxes)
	}
	for _, m := range maxes {
		if m != 2 {
			t.Fatalf("listPage maxKeys = %d, want 2", m)
		}
	}

	// Run GC with listPageSize=2 and verify only the latest manifest survives.
	s.mu.Lock()
	s.pendingBaseChecked["meta"] = true
	s.gcDue = true
	s.mu.Unlock()
	for range 128 {
		more, err := s.stepGC(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			break
		}
	}
	// Retention keeps B_anchor (base@4, latest cut <= floor) and base@5
	// (cut inside retention), and deletes bases 1..3 and WALs 1..4.
	remainingBases, err := mem.List(t.Context(), "shards/meta/bases/")
	if err != nil || len(remainingBases) != 2 {
		t.Fatalf("remaining bases after paginated GC = %v, err=%v, want 2 (anchor base@4 and base@5)", remainingBases, err)
	}
	remainingWALs, err := mem.List(t.Context(), "shards/meta/wal/")
	if err != nil || len(remainingWALs) != 1 {
		t.Fatalf("remaining WALs after paginated GC = %v, err=%v, want 1 (WAL 5-5)", remainingWALs, err)
	}
	if inc, err := mem.ListIncomplete(t.Context(), "shards/"); err != nil || len(inc) != 0 {
		t.Fatalf("remaining incomplete uploads after paginated GC = %v, err=%v, want 0", inc, err)
	}
}

func TestGCKeepsForeignAndTruncatedAndSweepsSupersededAndExpired(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0.Add(48 * time.Hour))
	myID := mustDBID(t)
	otherID := mustDBID(t)
	mem := objstore.NewMem()

	oldBytes := []byte("old-canary-bytes")
	newBytes := []byte("live-bytes")
	foreignBytes := []byte("foreign-db-bytes")

	oldManifest := writeTestManifest(t, mem, myID, "meta", 1, 0, t0, map[string][]byte{"kv/old.sst": oldBytes})
	supersededManifest := writeTestManifest(t, mem, myID, "meta", 5, 0, t0.Add(24*time.Hour), map[string][]byte{"kv/new.sst": newBytes})
	anchorManifest := writeTestManifest(t, mem, myID, "meta", 5, 1, t0.Add(24*time.Hour), map[string][]byte{"kv/new.sst": newBytes})
	foreignSum := sha256.Sum256(foreignBytes)
	foreignKey, err := backupfmt.ObjectBlobKey("meta", foreignSum)
	if err != nil {
		t.Fatal(err)
	}
	foreignEnv, err := backupfmt.EncodeEnvelope(otherID, foreignBytes)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(t.Context(), foreignKey, foreignEnv); err != nil {
		t.Fatal(err)
	}
	oldWAL, err := backupfmt.WalSegmentKey("meta", 1, 5)
	if err != nil {
		t.Fatal(err)
	}
	oldWALEnv, err := backupfmt.EncodeEnvelope(myID, []byte("covered-wal"))
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(t.Context(), oldWAL, oldWALEnv); err != nil {
		t.Fatal(err)
	}
	spanWAL, err := backupfmt.WalSegmentKey("meta", 4, 6)
	if err != nil {
		t.Fatal(err)
	}
	spanWALEnv, err := backupfmt.EncodeEnvelope(myID, []byte("spanning-wal"))
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(t.Context(), spanWAL, spanWALEnv); err != nil {
		t.Fatal(err)
	}

	host := newFakeHost(myID, clk, "meta")
	rec := newRecordingStore(mem)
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
	s.pendingBaseChecked["meta"] = true
	s.gcDue = true
	s.nextWALMono = clock.Monotonic().Add(time.Hour)
	s.mu.Unlock()
	driveUntilIdle(t, s, 64)

	for _, deleted := range []backupfmt.ObjectKey{oldManifest, supersededManifest, oldWAL} {
		if _, err := mem.Get(t.Context(), deleted); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("expected %s deleted, got err=%v", deleted, err)
		}
	}
	oldObjSum := sha256.Sum256(oldBytes)
	oldObjKey, _ := backupfmt.ObjectBlobKey("meta", oldObjSum)
	if _, err := mem.Get(t.Context(), oldObjKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("expected old canary object deleted, got err=%v", err)
	}
	newObjSum := sha256.Sum256(newBytes)
	newObjKey, _ := backupfmt.ObjectBlobKey("meta", newObjSum)
	for _, kept := range []backupfmt.ObjectKey{anchorManifest, newObjKey, foreignKey, spanWAL} {
		if _, err := mem.Get(t.Context(), kept); err != nil {
			t.Fatalf("expected %s kept, got err=%v", kept, err)
		}
	}
	rec.mu.Lock()
	ops := slices.Clone(rec.ops)
	rec.mu.Unlock()
	for i, op := range ops {
		if k, ok := strings.CutPrefix(op, "delete:"); ok {
			if i == 0 || ops[i-1] != "get_range:"+k {
				t.Fatalf("delete of %s was not immediately preceded by get_range (prev=%v)", k, ops[:i])
			}
		}
	}
}

func TestGCFileStoreRemovesEmptyRetiredBaseDirs(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0.Add(48 * time.Hour))
	myID := mustDBID(t)
	dir := t.TempDir()
	st, err := objstore.Open(t.Context(), "file://"+dir, objstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// Expired base (1-0), superseded gen (5-0), retained anchor (5-1), and
	// retained recent base inside retention (6-0).
	writeTestManifest(t, st, myID, "meta", 1, 0, t0, map[string][]byte{"kv/old.sst": []byte("old")})
	writeTestManifest(t, st, myID, "meta", 5, 0, t0.Add(24*time.Hour), map[string][]byte{"kv/sup.sst": []byte("sup")})
	anchorKey := writeTestManifest(t, st, myID, "meta", 5, 1, t0.Add(24*time.Hour), map[string][]byte{"kv/anc.sst": []byte("anc")})
	recentKey := writeTestManifest(t, st, myID, "meta", 6, 0, clk.Now().Add(-10*time.Minute), map[string][]byte{"kv/new.sst": []byte("new")})

	s, err := New(Config{
		Store:     st,
		Retention: time.Hour,
		Host:      newFakeHost(myID, clk, "meta"),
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
	s.pendingBaseChecked["meta"] = true
	s.gcDue = true
	s.nextWALMono = clock.Monotonic().Add(time.Hour)
	s.mu.Unlock()
	driveUntilIdle(t, s, 64)

	entries, err := os.ReadDir(filepath.Join(dir, "shards", "meta", "bases"))
	if err != nil {
		t.Fatalf("ReadDir(bases): %v", err)
	}
	got := make([]string, len(entries))
	for i, e := range entries {
		got[i] = e.Name()
	}
	want := []string{
		filepath.Base(filepath.Dir(anchorKey.String())),
		filepath.Base(filepath.Dir(recentKey.String())),
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("bases/ directories after GC = %q, want %q", got, want)
	}
}
