package backup

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"hash/crc32"
	"io"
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
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock { return &fakeClock{now: t.UTC()} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type fakeHeldCheckpoint struct {
	lsn        logentry.LSN
	leaderTime time.Time
	catVer     logentry.LSN
	files      map[string][]byte
	closed     bool
	mu         sync.Mutex
}

func (h *fakeHeldCheckpoint) LSN() logentry.LSN            { return h.lsn }
func (h *fakeHeldCheckpoint) LeaderTime() time.Time        { return h.leaderTime }
func (h *fakeHeldCheckpoint) CatalogVersion() logentry.LSN { return h.catVer }

func (h *fakeHeldCheckpoint) Files() []CheckpointFile {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]CheckpointFile, 0, len(h.files))
	for p, b := range h.files {
		out = append(out, CheckpointFile{Path: p, Size: int64(len(b))})
	}
	slices.SortFunc(out, func(a, b CheckpointFile) int {
		return strings.Compare(a.Path, b.Path)
	})
	return out
}

func (h *fakeHeldCheckpoint) Open(path string) (*io.SectionReader, error) {
	h.mu.Lock()
	b, ok := h.files[path]
	h.mu.Unlock()
	if !ok {
		return nil, errors.New("missing held file: " + path)
	}
	return io.NewSectionReader(bytes.NewReader(b), 0, int64(len(b))), nil
}

func (h *fakeHeldCheckpoint) Close() error {
	h.mu.Lock()
	h.closed = true
	h.mu.Unlock()
	return nil
}

func (h *fakeHeldCheckpoint) isClosed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closed
}

type walEntry struct {
	lsn  logentry.LSN
	data []byte
}

type fakeHost struct {
	mu             sync.Mutex
	dbID           ids.DatabaseID
	shards         []ids.ShardID
	clk            *fakeClock
	epoch          ids.ShardMapEpoch
	diskFull       bool
	unshipped      int64
	reclaimedBelow map[ids.ShardID]logentry.LSN
	entries        map[ids.ShardID][]walEntry
	heldFiles      map[ids.ShardID]map[string][]byte
	heldLSN        map[ids.ShardID]logentry.LSN
	heldTime       map[ids.ShardID]time.Time
	lastHeld       map[ids.ShardID]*fakeHeldCheckpoint
	watermarkFloor time.Time
	markedShipped  map[ids.ShardID]logentry.LSN
	callLog        []string
}

func newFakeHost(dbID ids.DatabaseID, clk *fakeClock, shards ...ids.ShardID) *fakeHost {
	return &fakeHost{
		dbID:           dbID,
		shards:         shards,
		clk:            clk,
		epoch:          1,
		reclaimedBelow: map[ids.ShardID]logentry.LSN{},
		entries:        map[ids.ShardID][]walEntry{},
		heldFiles:      map[ids.ShardID]map[string][]byte{},
		heldLSN:        map[ids.ShardID]logentry.LSN{},
		heldTime:       map[ids.ShardID]time.Time{},
		lastHeld:       map[ids.ShardID]*fakeHeldCheckpoint{},
		markedShipped:  map[ids.ShardID]logentry.LSN{},
	}
}

func (h *fakeHost) DatabaseID() opt.Val[ids.DatabaseID] { return opt.Some(h.dbID) }
func (h *fakeHost) ShardIDs() []ids.ShardID             { return slices.Clone(h.shards) }
func (h *fakeHost) ShardMapEpoch() ids.ShardMapEpoch    { return h.epoch }

func (h *fakeHost) IsDiskFull() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.diskFull
}

func (h *fakeHost) UnshippedBytes() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.unshipped
}

func (h *fakeHost) appendEntry(shard ids.ShardID, lt time.Time, payload []byte) logentry.LSN {
	h.mu.Lock()
	defer h.mu.Unlock()
	lsn := logentry.LSN(len(h.entries[shard]) + 1)
	if len(h.entries[shard]) > 0 {
		lsn = h.entries[shard][len(h.entries[shard])-1].lsn + 1
	}
	raw, err := logentry.EncodeEntry(logentry.Entry{
		LSN:            lsn,
		LeaderTime:     lt.UTC(),
		CatalogVersion: lsn,
		ShardMapEpoch:  h.epoch,
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("k"), Value: payload}},
	})
	if err != nil {
		panic(err)
	}
	h.entries[shard] = append(h.entries[shard], walEntry{lsn: lsn, data: raw})
	h.heldLSN[shard] = lsn
	h.heldTime[shard] = lt.UTC()
	h.unshipped += int64(len(raw))
	return lsn
}

func (h *fakeHost) CloseShardTime(_ context.Context, shardID ids.ShardID) (time.Time, logentry.LSN, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var last logentry.LSN
	if list := h.entries[shardID]; len(list) > 0 {
		last = list[len(list)-1].lsn
	}
	return h.clk.Now().UTC(), last, nil
}

func (h *fakeHost) ScanShardRange(ctx context.Context, shardID ids.ShardID, afterLSN, upToLSN logentry.LSN, fn func(logentry.LSN, []byte) error) error {
	h.mu.Lock()
	if minLSN, ok := h.reclaimedBelow[shardID]; ok && afterLSN+1 < minLSN {
		h.mu.Unlock()
		return &RangeReclaimedError{Requested: afterLSN + 1, Available: minLSN}
	}
	list := slices.Clone(h.entries[shardID])
	h.mu.Unlock()
	for _, e := range list {
		if err := ctx.Err(); err != nil {
			return err
		}
		if e.lsn <= afterLSN {
			continue
		}
		if e.lsn > upToLSN {
			break
		}
		if err := fn(e.lsn, e.data); err != nil {
			return err
		}
	}
	return nil
}

func (h *fakeHost) AdvanceWatermarkFloor(t time.Time) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.callLog = append(h.callLog, "advance_watermark_floor")
	if t.After(h.watermarkFloor) {
		h.watermarkFloor = t
	}
	return nil
}

func (h *fakeHost) MarkShipped(shardID ids.ShardID, lsn logentry.LSN) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.callLog = append(h.callLog, "mark_shipped:"+string(shardID))
	if lsn > h.markedShipped[shardID] {
		h.markedShipped[shardID] = lsn
	}
	return nil
}

func (h *fakeHost) HoldShardCheckpoint(_ context.Context, shardID ids.ShardID) (HeldCheckpoint, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	files := make(map[string][]byte, len(h.heldFiles[shardID]))
	for p, b := range h.heldFiles[shardID] {
		files[p] = bytes.Clone(b)
	}
	cp := &fakeHeldCheckpoint{
		lsn:        h.heldLSN[shardID],
		leaderTime: h.heldTime[shardID],
		catVer:     h.heldLSN[shardID],
		files:      files,
	}
	h.lastHeld[shardID] = cp
	return cp, nil
}

type recordingStore struct {
	objstore.Store
	mu       sync.Mutex
	ops      []string
	putKeys  []string
	delKeys  []string
	onAction func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error
}

func newRecordingStore(inner objstore.Store) *recordingStore {
	return &recordingStore{Store: inner}
}

func (r *recordingStore) record(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
	r.mu.Lock()
	name := string(op)
	if k, ok := key.Get(); ok {
		name += ":" + k.String()
		if op == objstore.OpPut || op == objstore.OpPutExclusive {
			r.putKeys = append(r.putKeys, k.String())
		}
		if op == objstore.OpDelete {
			r.delKeys = append(r.delKeys, k.String())
		}
	}
	r.ops = append(r.ops, name)
	fn := r.onAction
	r.mu.Unlock()
	if fn != nil {
		return fn(op, key)
	}
	return nil
}

func (r *recordingStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if err := r.record(objstore.OpPutExclusive, opt.Some(key)); err != nil {
		return err
	}
	return r.Store.PutExclusive(ctx, key, data)
}

func (r *recordingStore) Put(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if err := r.record(objstore.OpPut, opt.Some(key)); err != nil {
		return err
	}
	return r.Store.Put(ctx, key, data)
}

func (r *recordingStore) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if err := r.record(objstore.OpGet, opt.Some(key)); err != nil {
		return nil, err
	}
	return r.Store.Get(ctx, key)
}

func (r *recordingStore) GetRange(ctx context.Context, key backupfmt.ObjectKey, offset, n int64) ([]byte, error) {
	if err := r.record(objstore.OpGetRange, opt.Some(key)); err != nil {
		return nil, err
	}
	return r.Store.GetRange(ctx, key, offset, n)
}

func (r *recordingStore) Delete(ctx context.Context, key backupfmt.ObjectKey) error {
	if err := r.record(objstore.OpDelete, opt.Some(key)); err != nil {
		return err
	}
	return r.Store.Delete(ctx, key)
}

func (r *recordingStore) StartMultipart(ctx context.Context, key backupfmt.ObjectKey, totalSize int64) (objstore.MultipartUpload, error) {
	if err := r.record(objstore.OpStartMultipart, opt.Some(key)); err != nil {
		return objstore.MultipartUpload{}, err
	}
	return r.Store.StartMultipart(ctx, key, totalSize)
}

func (r *recordingStore) UploadPart(ctx context.Context, upload objstore.MultipartUpload, partNumber int32, data []byte) (objstore.CompletedPart, error) {
	if err := r.record(objstore.OpUploadPart, opt.Some(upload.Key)); err != nil {
		return objstore.CompletedPart{}, err
	}
	return r.Store.UploadPart(ctx, upload, partNumber, data)
}

func mustDBID(t *testing.T) ids.DatabaseID {
	t.Helper()
	id, err := ids.NewDatabaseID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func driveUntilIdle(t *testing.T, s *Shipper, maxSteps int) {
	t.Helper()
	for range maxSteps {
		next, err := s.Step(t.Context())
		if err != nil {
			t.Fatalf("Shipper.Step: %v", err)
		}
		if !next.More {
			return
		}
	}
	t.Fatalf("Shipper did not reach idle within %d steps", maxSteps)
}

func countEvent(logs string, ev string) int {
	return strings.Count(logs, `"event":"`+ev+`"`)
}

func writeTestManifest(t *testing.T, store objstore.Store, dbID ids.DatabaseID, shard ids.ShardID, lsn logentry.LSN, gen backupfmt.BaseGen, cut time.Time, fileData map[string][]byte) backupfmt.ObjectKey {
	t.Helper()
	files := make([]backupfmt.BaseFile, 0, len(fileData))
	for p, payload := range fileData {
		sum := sha256.Sum256(payload)
		crc := crc32.Checksum(payload, crc32cTable)
		ok, err := backupfmt.ObjectBlobKey(shard, sum)
		if err != nil {
			t.Fatal(err)
		}
		env, err := backupfmt.EncodeEnvelope(dbID, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(t.Context(), ok, env); err != nil {
			t.Fatal(err)
		}
		files = append(files, backupfmt.BaseFile{
			Path:   p,
			SHA256: sum,
			Size:   uint64(len(payload)),
			CRC32C: crc,
		})
	}
	slices.SortFunc(files, func(a, b backupfmt.BaseFile) int { return strings.Compare(a.Path, b.Path) })
	mk, err := backupfmt.BaseManifestKey(shard, lsn, gen)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := backupfmt.EncodeBaseManifest(backupfmt.BaseManifest{
		Version:        backupfmt.ManifestVersion,
		DatabaseID:     dbID,
		ShardID:        shard,
		CheckpointLSN:  lsn,
		Generation:     gen,
		CutTime:        backupfmt.UnixNanos(cut.UTC().UnixNano()),
		CatalogVersion: ids.CatalogVersion(lsn),
		ShardMapEpoch:  1,
		Files:          files,
	})
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(dbID, raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), mk, env); err != nil {
		t.Fatal(err)
	}
	return mk
}

func TestMarkerVerificationSelfProbeAndModes(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name    string
		mode    s3fake.ConditionalCreateMode
		wantErr bool
	}{
		{name: "412", mode: s3fake.Conditional412, wantErr: false},
		{name: "409", mode: s3fake.Conditional409, wantErr: false},
		{name: "501", mode: s3fake.Conditional501, wantErr: true},
		{name: "405", mode: s3fake.Conditional405, wantErr: true},
		{name: "400", mode: s3fake.Conditional400, wantErr: true},
		{name: "ignore", mode: s3fake.ConditionalIgnore, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := s3fake.New(s3fake.Options{Bucket: "bkt", ConditionalMode: tc.mode})
			defer srv.Close()
			store, err := objstore.Open(t.Context(), "s3://bkt/pref", objstore.Options{
				LookupEnv: func(k string) (string, bool) {
					switch k {
					case "AWS_ENDPOINT_URL_S3":
						return srv.URL(), true
					case "AWS_REGION":
						return "us-east-1", true
					case "AWS_ACCESS_KEY_ID":
						return "ak", true
					case "AWS_SECRET_ACCESS_KEY":
						return "sk", true
					}
					return "", false
				},
				Transport:  srv.Transport(),
				IsolateEnv: true,
			})
			if err != nil {
				t.Fatalf("objstore.Open: %v", err)
			}
			defer func() {
				if cerr := store.Close(); cerr != nil {
					t.Errorf("store.Close: %v", cerr)
				}
			}()
			dbID := mustDBID(t)
			s, err := New(Config{
				Store:     store,
				Retention: time.Hour,
				Host:      newFakeHost(dbID, newFakeClock(t0), "meta"),
				Clock:     newFakeClock(t0),
			})
			if err != nil {
				t.Fatal(err)
			}
			err = s.VerifyMarkerAtBoot(t.Context())
			if tc.wantErr {
				var me *MarkerError
				if !errors.As(err, &me) {
					t.Fatalf("VerifyMarkerAtBoot = %v, want *MarkerError", err)
				}
				// Ignored conditional create must clean up our probe marker.
				if tc.mode == s3fake.ConditionalIgnore {
					if _, exists := srv.RawObject("pref/marker"); exists {
						t.Fatalf("probe marker was left behind on ConditionalIgnore destination")
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("VerifyMarkerAtBoot = %v, want nil", err)
			}
			if _, exists := srv.RawObject("pref/marker"); !exists {
				t.Fatalf("marker was not created")
			}
		})
	}
}

func TestMarkerUnreachableAtBootThenForeignHalts(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	myID := mustDBID(t)
	otherID := mustDBID(t)
	mem := objstore.NewMem()
	rec := newRecordingStore(mem)
	unreachable := true
	rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error {
		if unreachable {
			return objstore.ErrUnreachable
		}
		return nil
	}
	var logBuf bytes.Buffer
	host := newFakeHost(myID, clk, "meta")
	host.unshipped = 777
	s, err := New(Config{
		Store:     rec,
		Retention: time.Hour,
		Host:      host,
		Clock:     clk,
		Logger:    logging.New(&logBuf, slog.LevelInfo),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatalf("VerifyMarkerAtBoot unreachable = %v, want nil", err)
	}
	if got := countEvent(logBuf.String(), "backup_failing"); got != 1 {
		t.Fatalf("backup_failing count = %d, want 1; log=%s", got, logBuf.String())
	}
	// Repeat unreachable ticks must not upload or spam backup_failing.
	if _, err := s.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := countEvent(logBuf.String(), "backup_failing"); got != 1 {
		t.Fatalf("backup_failing spammed: %d", got)
	}
	rec.mu.Lock()
	putsBefore := len(rec.putKeys)
	rec.mu.Unlock()
	if putsBefore != 0 {
		t.Fatalf("uploaded %d objects while markerUnverified", putsBefore)
	}

	// Destination returns holding another DB's marker.
	foreignEnv, err := encodeMarkerEnvelope(otherID, backupfmt.UnixNanos(t0.UnixNano()))
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(t.Context(), backupfmt.MarkerKey(), foreignEnv); err != nil {
		t.Fatal(err)
	}
	unreachable = false
	next, err := s.Step(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if next.More || next.After != 0 || !next.At.IsZero() {
		t.Fatalf("halted Step returned %+v, want zero Next", next)
	}
	if got := countEvent(logBuf.String(), "backup_destination_in_use"); got != 1 {
		t.Fatalf("backup_destination_in_use count = %d, want 1; log=%s", got, logBuf.String())
	}
	rec.mu.Lock()
	putsAfter := len(rec.putKeys)
	delsAfter := len(rec.delKeys)
	rec.mu.Unlock()
	if putsAfter != 0 || delsAfter != 0 {
		t.Fatalf("wrote %d or deleted %d objects on foreign destination", putsAfter, delsAfter)
	}
}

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
	// Run recovery and initial WAL pass; then trigger a new base due to periodic 2h.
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

	// Drive shipper on a helper worker while main goroutine deletes the last
	// old manifest and runs a full GC sweep outside Shipper.mu.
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
	// Delete the last old manifest referencing objKey right between the
	// existence check and the new manifest write.
	if err := mem.Delete(t.Context(), oldManifest); err != nil {
		t.Fatal(err)
	}
	// Verify directly that inFlightHashes protects objKey even when no manifest
	// currently references it.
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
	// After manifest write completes, both the new manifest and objKey must exist.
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
	// Simulate an active GC pass on shard "meta" that started before the base
	// completed (so g.retainedRefs does not contain sum).
	s.mu.Lock()
	s.gcActiveRefs["meta"] = map[[32]byte]struct{}{}
	s.activeGC = &gcPassState{phase: gcDeleteObject, shards: []ids.ShardID{"meta"}, retainedRefs: map[[32]byte]struct{}{}}
	s.enqueueBaseLocked("meta")
	s.mu.Unlock()
	if _, err := s.stepBase(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 8 {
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
	// Existing base at LSN 0 gen 0 and WAL [1..2] and [4..5] (gap at 3).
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
	// Incomplete multipart upload at gen 3 must bump nextGen to 4 and be aborted.
	incompKey, err := backupfmt.BaseManifestKey("meta", 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mem.StartMultipart(t.Context(), incompKey, 10<<20); err != nil {
		t.Fatal(err)
	}
	// Contiguous WAL [1..2] and non-contiguous [4..5].
	for _, span := range []walSpan{{1, 2}, {4, 5}} {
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
	// Run recovery only.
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

	// Trigger GC before base runs: shard "meta" objects must NOT be swept yet.
	s.mu.Lock()
	s.gcDue = true
	s.mu.Unlock()
	driveUntilIdle(t, s, 64)
	if _, err := mem.Get(t.Context(), pendingObjKey); err != nil {
		t.Fatalf("pre-uploaded object was swept before pending base ran: %v", err)
	}
	// The pending base must have reused pendingObjKey without re-uploading it.
	rec.mu.Lock()
	for _, k := range rec.putKeys {
		if k == pendingObjKey.String() {
			rec.mu.Unlock()
			t.Fatalf("pending base re-uploaded already-existing object %s", k)
		}
	}
	rec.mu.Unlock()
}

func TestWALPassBatchingWatermarkOrderLagAndErrRangeReclaimed(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	host := newFakeHost(dbID, clk, "meta")
	big := bytes.Repeat([]byte("a"), 5<<20)
	host.appendEntry("meta", t0, big)
	host.appendEntry("meta", t0.Add(time.Second), big)
	host.heldFiles["meta"] = map[string][]byte{"kv/m": []byte("m")}

	firstLagCount := 0
	s, err := New(Config{
		Store:     mem,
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
	// Before first completed send, lag is None.
	if _, lag := s.Stats(); lag.IsSome() {
		t.Fatalf("lag before first send = %v, want None", lag)
	}
	// Seed an initial base at LSN 0 so the WAL pass ships both 5 MiB entries as
	// separate <= 8 MiB batches.
	writeTestManifest(t, mem, dbID, "meta", 0, 0, t0, map[string][]byte{"kv/m": []byte("m")})
	driveUntilIdle(t, s, 32)

	wals, err := mem.List(t.Context(), "shards/meta/wal/")
	if err != nil || len(wals) != 2 {
		t.Fatalf("WAL segments = %v, err = %v, want 2 separate batches", wals, err)
	}
	// Decode frames and verify CRC mismatch detection.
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

	host.mu.Lock()
	order := slices.Clone(host.callLog)
	host.mu.Unlock()
	if len(order) < 2 || order[0] != "advance_watermark_floor" || order[1] != "mark_shipped:meta" {
		t.Fatalf("host call order = %v, want advance_watermark_floor before mark_shipped:meta", order)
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

	// Simulate ErrRangeReclaimed for LSN 3: shipper queues a base checkpoint and
	// advances shippedLSN past the reclaimed range once the base completes.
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

	// DISK_FULL aborts an active base and releases its held snapshot and hashes.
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
	if _, err := s.stepBase(t.Context()); err == nil {
		t.Fatalf("expected DISK_FULL abort error")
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
	// Backdate lastProgressMono past the 2m watchdog without advancing byte progress.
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
	// Verify every Delete was preceded by a GetRange(0, 32) check.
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
