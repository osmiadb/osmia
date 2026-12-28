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
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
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

// sumsOf returns the checksums of the bytes of r, as the Check of a
// HeldCheckpoint does. A fake has files of any name, so it does not check
// them.
func sumsOf(r io.Reader, mayRead func() error) (statemachine.FileSums, error) {
	sha, crc := sha256.New(), crc32.New(crc32cTable)
	for buf := make([]byte, 256<<10); ; {
		if err := mayRead(); err != nil {
			return statemachine.FileSums{}, err
		}
		n, err := r.Read(buf)
		sha.Write(buf[:n])
		crc.Write(buf[:n])
		if errors.Is(err, io.EOF) {
			return statemachine.FileSums{SHA256: [32]byte(sha.Sum(nil)), CRC32C: crc.Sum32()}, nil
		}
		if err != nil {
			return statemachine.FileSums{}, err
		}
	}
}

func (h *fakeHeldCheckpoint) Check(path string, mayRead func() error) (statemachine.FileSums, error) {
	r, err := h.Open(path, statemachine.FileSums{})
	if err != nil {
		return statemachine.FileSums{}, err
	}
	return sumsOf(r, mayRead)
}

func (h *fakeHeldCheckpoint) Open(path string, _ statemachine.FileSums) (io.Reader, error) {
	h.mu.Lock()
	b, ok := h.files[path]
	h.mu.Unlock()
	if !ok {
		return nil, errors.New("missing held file: " + path)
	}
	return bytes.NewReader(b), nil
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
	holdErr        error
	watermarkFloor time.Time
	markedShipped  map[ids.ShardID]logentry.LSN
	callLog        []string
	timelineMu     *sync.Mutex
	timeline       *[]string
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

func (h *fakeHost) setTimeline(mu *sync.Mutex, tl *[]string) {
	h.mu.Lock()
	h.timelineMu = mu
	h.timeline = tl
	h.mu.Unlock()
}

func (h *fakeHost) recordTimeline(ev string) {
	if h.timeline != nil && h.timelineMu != nil {
		h.timelineMu.Lock()
		*h.timeline = append(*h.timeline, ev)
		h.timelineMu.Unlock()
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
	h.callLog = append(h.callLog, "advance_watermark_floor")
	if t.After(h.watermarkFloor) {
		h.watermarkFloor = t
	}
	h.mu.Unlock()
	h.recordTimeline("host:advance_watermark_floor")
	return nil
}

func (h *fakeHost) MarkShipped(shardID ids.ShardID, lsn logentry.LSN) error {
	h.mu.Lock()
	h.callLog = append(h.callLog, "mark_shipped:"+string(shardID))
	if lsn > h.markedShipped[shardID] {
		h.markedShipped[shardID] = lsn
	}
	h.mu.Unlock()
	h.recordTimeline("host:mark_shipped:" + string(shardID))
	return nil
}

func (h *fakeHost) HoldShardCheckpoint(_ context.Context, shardID ids.ShardID) (HeldCheckpoint, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.holdErr != nil {
		return nil, h.holdErr
	}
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
	mu           sync.Mutex
	ops          []string
	putKeys      []string
	delKeys      []string
	onAction     func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error
	onPutData    func(key backupfmt.ObjectKey, data []byte) (bool, error)
	timelineMu   *sync.Mutex
	timeline     *[]string
	listPageMax  []int
	listPrefixes []string
}

func newRecordingStore(inner objstore.Store) *recordingStore {
	return &recordingStore{Store: inner}
}

func (r *recordingStore) setTimeline(mu *sync.Mutex, tl *[]string) {
	r.mu.Lock()
	r.timelineMu = mu
	r.timeline = tl
	r.mu.Unlock()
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
	tmu := r.timelineMu
	tl := r.timeline
	r.mu.Unlock()
	if tl != nil && tmu != nil {
		tmu.Lock()
		*tl = append(*tl, "store:"+name)
		tmu.Unlock()
	}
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
	r.mu.Lock()
	hook := r.onPutData
	r.mu.Unlock()
	if hook != nil {
		handled, err := hook(key, data)
		if handled {
			return err
		}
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

func (r *recordingStore) ListPage(ctx context.Context, prefix string, cursor opt.Val[objstore.PageCursor], maxKeys int) (objstore.ListPageResult, error) {
	r.mu.Lock()
	r.listPageMax = append(r.listPageMax, maxKeys)
	r.listPrefixes = append(r.listPrefixes, prefix)
	r.mu.Unlock()
	if err := r.record(objstore.OpList, opt.None[backupfmt.ObjectKey]()); err != nil {
		return objstore.ListPageResult{}, err
	}
	return r.Store.ListPage(ctx, prefix, cursor, maxKeys)
}

func (r *recordingStore) ListIncompletePage(ctx context.Context, prefix string, cursor opt.Val[objstore.PageCursor], maxKeys int) (objstore.ListIncompletePageResult, error) {
	r.mu.Lock()
	r.listPageMax = append(r.listPageMax, maxKeys)
	r.mu.Unlock()
	if err := r.record(objstore.OpListIncomplete, opt.None[backupfmt.ObjectKey]()); err != nil {
		return objstore.ListIncompletePageResult{}, err
	}
	return r.Store.ListIncompletePage(ctx, prefix, cursor, maxKeys)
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

func (r *recordingStore) AbortIncomplete(ctx context.Context, upload objstore.IncompleteUpload) error {
	if err := r.record(objstore.OpAbortIncomplete, opt.Some(upload.Key)); err != nil {
		return err
	}
	return r.Store.AbortIncomplete(ctx, upload)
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

func openS3FakeBackupStore(t *testing.T, srv *s3fake.Server, prefix string) objstore.Store {
	t.Helper()
	rawURL := "s3://" + srv.Bucket()
	if prefix != "" {
		rawURL += "/" + prefix
	}
	store, err := objstore.Open(t.Context(), rawURL, objstore.Options{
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
		t.Fatalf("objstore.Open(%q): %v", rawURL, err)
	}
	t.Cleanup(func() {
		if cerr := store.Close(); cerr != nil {
			t.Errorf("store.Close: %v", cerr)
		}
	})
	return store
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
			store := openS3FakeBackupStore(t, srv, "pref")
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
			s.mu.Lock()
			_, verified := s.marker.(markerVerified)
			s.mu.Unlock()
			if !verified {
				t.Fatal("marker is not verified")
			}
		})
	}
}

// TestMarkerClaimReadsTheMarkerAfterAConflict: the marker of another database
// arrives after the first read, and the create of the own one gets the answer
// 409.
func TestMarkerClaimReadsTheMarkerAfterAConflict(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	srv := s3fake.New(s3fake.Options{Bucket: "bkt", ConditionalMode: s3fake.Conditional409})
	defer srv.Close()
	store := openS3FakeBackupStore(t, srv, "pref")
	other, err := encodeMarkerEnvelope(mustDBID(t), backupfmt.UnixNanos(t0.UnixNano()))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), backupfmt.MarkerKey(), other); err != nil {
		t.Fatal(err)
	}
	var missed atomic.Bool
	srv.SetFault(func(r *http.Request) s3fake.FaultAction {
		if r.Method == http.MethodGet && missed.CompareAndSwap(false, true) {
			return s3fake.FaultAction{Status: http.StatusNotFound, Code: "NoSuchKey"}
		}
		return s3fake.FaultAction{}
	})
	s, err := New(Config{Store: store, Retention: time.Hour, Host: newFakeHost(mustDBID(t), newFakeClock(t0), "meta"), Clock: newFakeClock(t0)})
	if err != nil {
		t.Fatal(err)
	}
	err = s.VerifyMarkerAtBoot(t.Context())
	if _, ok := errors.AsType[*MarkerError](err); !ok {
		t.Fatalf("VerifyMarkerAtBoot = %v, want *MarkerError", err)
	}
}

func TestMarkerSelfProbeRejectsOwnExistingMarkerOnIgnoreIfNoneMatch(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	srv := s3fake.New(s3fake.Options{Bucket: "bkt", ConditionalMode: s3fake.ConditionalIgnore})
	defer srv.Close()
	store := openS3FakeBackupStore(t, srv, "pref")
	dbID := mustDBID(t)
	origBytes, err := encodeMarkerEnvelope(dbID, backupfmt.UnixNanos(t0.UnixNano()))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), backupfmt.MarkerKey(), origBytes); err != nil {
		t.Fatal(err)
	}

	var logBuf bytes.Buffer
	s, err := New(Config{
		Store:     store,
		Retention: time.Hour,
		Host:      newFakeHost(dbID, newFakeClock(t0), "meta"),
		Clock:     newFakeClock(t0),
		Logger:    logging.New(&logBuf, slog.LevelInfo),
	})
	if err != nil {
		t.Fatal(err)
	}
	for boot := 1; boot <= 2; boot++ {
		err := s.VerifyMarkerAtBoot(t.Context())
		if _, ok := errors.AsType[*MarkerError](err); !ok || !errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
			t.Fatalf("boot %d VerifyMarkerAtBoot = %v, want *MarkerError wrapping ErrConditionalCreateUnsupported", boot, err)
		}
		got, ok := srv.RawObject("pref/marker")
		if !ok || !bytes.Equal(got, origBytes) {
			t.Fatalf("boot %d marker after rejection was not restored cleanly (ok=%t)", boot, ok)
		}
	}
	// Non-boot retry must also leave markerUnverified.
	if _, err := s.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	_, verified := s.marker.(markerVerified)
	s.mu.Unlock()
	if verified {
		t.Fatalf("marker transitioned to markerVerified on ConditionalIgnore destination")
	}
	if got := countEvent(logBuf.String(), "backup_failing"); got != 1 {
		t.Fatalf("backup_failing count = %d, want 1", got)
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

func TestDiskFullYieldsToGCWithoutLogFlappingAndPerSubsystemFailureState(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	rec := newRecordingStore(mem)
	host := newFakeHost(dbID, clk, "meta")
	host.heldFiles["meta"] = map[string][]byte{"kv/a.sst": []byte("a")}
	host.heldLSN["meta"] = 1
	host.heldTime["meta"] = t0
	host.diskFull = true

	var logBuf bytes.Buffer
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
		t.Fatal(err)
	}
	// Seed an expired manifest so GC has visible work to finish during DISK_FULL.
	expiredManifest := writeTestManifest(t, mem, dbID, "meta", 1, 0, t0.Add(-48*time.Hour), map[string][]byte{"kv/old.sst": []byte("old")})
	supersededManifest := writeTestManifest(t, mem, dbID, "meta", 1, 1, t0.Add(-48*time.Hour), map[string][]byte{"kv/old.sst": []byte("old")})
	s.mu.Lock()
	s.recovered = true
	s.enqueueBaseLocked("meta")
	s.gcDue = true
	s.nextWALMono = clock.Monotonic().Add(time.Hour)
	s.mu.Unlock()
	driveUntilIdle(t, s, 64)

	if got := countEvent(logBuf.String(), "backup_failing"); got != 0 {
		t.Fatalf("backup_failing emitted %d times during DISK_FULL defer; log=%s", got, logBuf.String())
	}
	if got := countEvent(logBuf.String(), "backup_recovered"); got != 0 {
		t.Fatalf("backup_recovered emitted %d times during DISK_FULL defer; log=%s", got, logBuf.String())
	}
	if _, err := mem.Get(t.Context(), expiredManifest); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("GC was starved during DISK_FULL: superseded manifest still present (err=%v)", err)
	}
	if _, err := mem.Get(t.Context(), supersededManifest); err != nil {
		t.Fatalf("latest manifest missing: %v", err)
	}

	// Persistent base destination failure with succeeding WAL must emit
	// backup_failing once and backup_recovered 0 times until base succeeds.
	host.mu.Lock()
	host.diskFull = false
	host.mu.Unlock()
	baseFail := true
	rec.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
		if baseFail && op == objstore.OpGetRange {
			if k, ok := key.Get(); ok && strings.Contains(k.String(), "/objects/") {
				return objstore.ErrUnreachable
			}
		}
		return nil
	}
	for range 3 {
		s.mu.Lock()
		s.nextWALMono = time.Time{}
		s.enqueueBaseLocked("meta")
		s.mu.Unlock()
		for range 8 {
			next, err := s.Step(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if !next.More {
				break
			}
		}
	}
	if got := countEvent(logBuf.String(), "backup_failing"); got != 1 {
		t.Fatalf("backup_failing count = %d, want 1; log=%s", got, logBuf.String())
	}
	if got := countEvent(logBuf.String(), "backup_recovered"); got != 0 {
		t.Fatalf("backup_recovered emitted %d times while base still failing; log=%s", got, logBuf.String())
	}

	// Once base succeeds, backup_recovered emits exactly once.
	baseFail = false
	s.mu.Lock()
	s.nextWALMono = time.Time{}
	s.mu.Unlock()
	driveUntilIdle(t, s, 64)
	if got := countEvent(logBuf.String(), "backup_recovered"); got != 1 {
		t.Fatalf("backup_recovered count after base recovery = %d, want 1; log=%s", got, logBuf.String())
	}
}

func TestPeriodicHourlyGCRunsWithoutGCDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dbID := mustDBID(t)
		mem := objstore.NewMem()
		clk := clock.Real{}
		host := newFakeHost(dbID, newFakeClock(clk.Now()), "meta")
		host.heldFiles["meta"] = map[string][]byte{"kv/init.sst": []byte("init")}
		host.heldLSN["meta"] = 1
		host.heldTime["meta"] = clk.Now()

		s, err := New(Config{
			Store:       mem,
			Retention:   30 * time.Minute,
			Host:        host,
			Clock:       clk,
			WALInterval: time.Second,
			GCInterval:  time.Hour,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
			t.Fatal(err)
		}
		driveUntilIdle(t, s, 64)

		s.mu.Lock()
		gcDue := s.gcDue
		s.mu.Unlock()
		if gcDue {
			t.Fatal("gcDue remained true after initial idle")
		}

		// Seed an expired manifest older than base@1 without setting gcDue.
		oldManifest := writeTestManifest(t, mem, dbID, "meta", 0, 0, clk.Now().Add(-2*time.Hour), map[string][]byte{"kv/old.sst": []byte("old")})
		if _, err := mem.Get(t.Context(), oldManifest); err != nil {
			t.Fatal(err)
		}

		tm := clock.NewTimer(clk, time.Hour)
		<-tm.C()
		driveUntilIdle(t, s, 64)

		if _, err := mem.Get(t.Context(), oldManifest); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("periodic hourly GC did not run when gcDue==false: expired manifest err=%v", err)
		}
	})
}

func countListPrefix(rec *recordingStore, prefix string) int {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	n := 0
	for _, p := range rec.listPrefixes {
		if p == prefix {
			n++
		}
	}
	return n
}

func TestGCDueSetMidPassTriggersImmediateFollowUpPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dbID := mustDBID(t)
		mem := objstore.NewMem()
		rec := newRecordingStore(mem)
		clk := clock.Real{}
		now := clk.Now().UTC()

		base1 := writeTestManifest(t, mem, dbID, "meta", 1, 0, now.Add(-48*time.Hour), map[string][]byte{"kv/b1.sst": []byte("b1")})
		base2 := writeTestManifest(t, mem, dbID, "meta", 2, 0, now.Add(-47*time.Hour), map[string][]byte{"kv/b2.sst": []byte("b2")})

		b3Payload := []byte("b3")
		b3ObjKey, err := backupfmt.ObjectBlobKey("meta", sha256.Sum256(b3Payload))
		if err != nil {
			t.Fatal(err)
		}
		host := newFakeHost(dbID, newFakeClock(now), "meta")
		host.heldFiles["meta"] = map[string][]byte{"kv/b3.sst": b3Payload}
		host.heldLSN["meta"] = 3
		host.heldTime["meta"] = now.Add(-2 * time.Hour)

		s, err := New(Config{
			Store:       rec,
			Retention:   time.Hour,
			Host:        host,
			Clock:       clk,
			WALInterval: time.Second,
			GCInterval:  time.Hour,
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

		// Advance GC pass 1 until it finishes listing bases for meta (seeing only base1 and base2).
		started := false
		for range 16 {
			if _, err := s.Step(t.Context()); err != nil {
				t.Fatal(err)
			}
			s.mu.Lock()
			if s.activeGC != nil && s.activeGC.phase == gcReadManifest {
				started = true
				gcDue := s.gcDue
				s.mu.Unlock()
				if gcDue {
					t.Fatal("gcDue was not cleared when GC pass 1 started")
				}
				break
			}
			s.mu.Unlock()
		}
		if !started {
			t.Fatal("GC pass 1 did not reach gcReadManifest")
		}

		// Preempt in-flight GC pass 1 with base3 so completeBase sets gcDue mid-pass.
		s.mu.Lock()
		s.enqueueBaseLocked("meta")
		s.mu.Unlock()
		for range 16 {
			if _, err := s.Step(t.Context()); err != nil {
				t.Fatal(err)
			}
			s.mu.Lock()
			baseDone := s.activeBase == nil && len(s.baseQueue) == 0
			s.mu.Unlock()
			if baseDone {
				break
			}
		}
		base3Key, err := backupfmt.BaseManifestKey("meta", 3, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mem.Get(t.Context(), base3Key); err != nil {
			t.Fatalf("base3 manifest missing after mid-pass completion: %v", err)
		}
		s.mu.Lock()
		pass1Active := s.activeGC != nil
		gcDueAfterBase3 := s.gcDue
		s.mu.Unlock()
		if !pass1Active {
			t.Fatal("GC pass 1 ended before base3 completed")
		}
		if !gcDueAfterBase3 {
			t.Fatal("gcDue was not set by completeBase mid-pass")
		}

		// Finish GC pass 1 and assert gcDue remains true with More=true.
		var pass1EndNext background.Next
		pass1Done := false
		for range 64 {
			next, err := s.Step(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			s.mu.Lock()
			if s.activeGC == nil {
				pass1Done = true
				gcDueAtEnd := s.gcDue
				s.mu.Unlock()
				pass1EndNext = next
				if !gcDueAtEnd {
					t.Fatal("GC pass 1 completion cleared gcDue set by mid-pass completeBase")
				}
				break
			}
			s.mu.Unlock()
		}
		if !pass1Done {
			t.Fatal("GC pass 1 did not finish")
		}
		if !pass1EndNext.More {
			t.Fatalf("Step after GC pass 1 returned More=false (After=%s), want immediate follow-up GC pass", pass1EndNext.After)
		}
		if got := countListPrefix(rec, "shards/meta/bases/"); got != 1 {
			t.Fatalf("bases list count after pass 1 = %d, want 1", got)
		}
		if _, err := mem.Get(t.Context(), base1); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("pass 1 did not delete expired base1: err=%v", err)
		}
		if _, err := mem.Get(t.Context(), base2); err != nil {
			t.Fatalf("pass 1 unexpectedly deleted base2 before re-listing base3: err=%v", err)
		}
		if _, err := mem.Get(t.Context(), b3ObjKey); err != nil {
			t.Fatalf("pass 1 deleted base3 object despite gcActiveRefs: err=%v", err)
		}

		// Without advancing virtual time, follow-up GC pass 2 must run immediately and delete base2.
		var lastNext background.Next
		idle := false
		for range 64 {
			next, err := s.Step(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			lastNext = next
			if !next.More {
				idle = true
				break
			}
		}
		if !idle {
			t.Fatal("Shipper did not reach idle after follow-up GC pass 2")
		}
		if got := countListPrefix(rec, "shards/meta/bases/"); got != 2 {
			t.Fatalf("bases list count after pass 2 = %d, want 2", got)
		}
		if _, err := mem.Get(t.Context(), base2); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("follow-up GC pass 2 did not delete base2 after base3 became anchor: err=%v", err)
		}
		if _, err := mem.Get(t.Context(), base3Key); err != nil {
			t.Fatalf("base3 manifest missing after GC pass 2: err=%v", err)
		}
		if _, err := mem.Get(t.Context(), b3ObjKey); err != nil {
			t.Fatalf("base3 object missing after GC pass 2: err=%v", err)
		}
		s.mu.Lock()
		finalGCDue := s.gcDue
		s.mu.Unlock()
		if finalGCDue {
			t.Fatal("gcDue remained true after follow-up GC pass 2 completed")
		}
		if lastNext.After <= 0 {
			t.Fatalf("expected positive idle delay after pass 2, got %s", lastNext.After)
		}
	})
}

func TestGCDueRestoredOnPassError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		periodic bool
		failOp   objstore.Op
	}{
		{name: "start_list_error_with_gc_due", periodic: false, failOp: objstore.OpList},
		{name: "mid_pass_delete_error_with_gc_due", periodic: false, failOp: objstore.OpDelete},
		{name: "periodic_list_error", periodic: true, failOp: objstore.OpList},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dbID := mustDBID(t)
				mem := objstore.NewMem()
				rec := newRecordingStore(mem)
				clk := clock.Real{}
				now := clk.Now().UTC()

				base1 := writeTestManifest(t, mem, dbID, "meta", 1, 0, now.Add(-48*time.Hour), map[string][]byte{"kv/b1.sst": []byte("b1")})
				base2 := writeTestManifest(t, mem, dbID, "meta", 2, 0, now.Add(-47*time.Hour), map[string][]byte{"kv/b2.sst": []byte("b2")})

				s, err := New(Config{
					Store:       rec,
					Retention:   time.Hour,
					Host:        newFakeHost(dbID, newFakeClock(now), "meta"),
					Clock:       clk,
					WALInterval: time.Second,
					GCInterval:  time.Hour,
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
				s.gcDue = !tc.periodic
				s.nextWALMono = clock.Monotonic().Add(time.Hour)
				s.mu.Unlock()

				if tc.periodic {
					tm := clock.NewTimer(clk, time.Hour)
					<-tm.C()
					s.mu.Lock()
					s.nextWALMono = clock.Monotonic().Add(time.Hour)
					s.mu.Unlock()
				}

				failArmed := true
				sawErr := false
				var gcDueBeforeErr bool
				rec.onAction = func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
					if failArmed && op == tc.failOp {
						failArmed = false
						sawErr = true
						s.mu.Lock()
						gcDueBeforeErr = s.gcDue
						s.mu.Unlock()
						return objstore.ErrUnreachable
					}
					return nil
				}

				var errNext background.Next
				for range 64 {
					next, err := s.Step(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					errNext = next
					if !next.More {
						break
					}
				}
				if !sawErr {
					t.Fatalf("did not inject %s error", tc.failOp)
				}
				if gcDueBeforeErr {
					t.Fatalf("gcDue was still true when %s failed mid-pass", tc.failOp)
				}
				s.mu.Lock()
				activeAfterErr := s.activeGC
				gcDueAfterErr := s.gcDue
				s.mu.Unlock()
				if activeAfterErr != nil {
					t.Fatal("activeGC was not cleared on GC error")
				}
				if !gcDueAfterErr {
					t.Fatal("gcDue was not restored to true on GC error")
				}
				if errNext.After != time.Second {
					t.Fatalf("retry delay after GC error = %s, want %s", errNext.After, time.Second)
				}

				// Wait only walInterval (1s, not gcInterval 1h) and verify GC retries and succeeds.
				tm := clock.NewTimer(clk, time.Second)
				<-tm.C()
				s.mu.Lock()
				s.nextWALMono = clock.Monotonic().Add(time.Hour)
				s.mu.Unlock()
				driveUntilIdle(t, s, 64)

				if _, err := mem.Get(t.Context(), base1); !errors.Is(err, objstore.ErrNotFound) {
					t.Fatalf("retried GC did not delete expired base1: err=%v", err)
				}
				if _, err := mem.Get(t.Context(), base2); err != nil {
					t.Fatalf("retried GC unexpectedly deleted anchor base2: err=%v", err)
				}
				s.mu.Lock()
				gcDueFinal := s.gcDue
				s.mu.Unlock()
				if gcDueFinal {
					t.Fatal("gcDue remained true after retried GC pass succeeded")
				}
			})
		})
	}
}
