package backup

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"hash/crc32"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	elapsed time.Duration
}

func newFakeClock(t time.Time) *fakeClock { return &fakeClock{now: t.UTC()} }

func (c *fakeClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.now)
}

func (c *fakeClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.elapsed)
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.elapsed += d
	c.mu.Unlock()
}

func (c *fakeClock) SetWall(t time.Time) {
	c.mu.Lock()
	c.now = t.UTC()
	c.mu.Unlock()
}

func (c *fakeClock) AdvanceWall(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func (c *fakeClock) AdvanceMono(d time.Duration) {
	c.mu.Lock()
	c.elapsed += d
	c.mu.Unlock()
}

type fakeHeldCheckpoint struct {
	lsn        logentry.LSN
	leaderTime time.Time
	catVer     logentry.LSN
	files      map[string][]byte
	closed     bool
	mu         sync.Mutex
	onOpen     func(path string) ([]byte, error)
}

func (h *fakeHeldCheckpoint) LSN() logentry.LSN { return h.lsn }
func (h *fakeHeldCheckpoint) LeaderTime() opt.Val[ids.Stamp] {
	if h.leaderTime.IsZero() {
		return opt.None[ids.Stamp]()
	}
	return opt.Some(ids.StampOf(h.leaderTime))
}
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
	fn := h.onOpen
	b, ok := h.files[path]
	h.mu.Unlock()
	if fn != nil {
		data, err := fn(path)
		if err != nil {
			return nil, err
		}
		return bytes.NewReader(data), nil
	}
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

type walEntry struct {
	lsn  logentry.LSN
	data []byte
}

type fakeHost struct {
	mu             sync.Mutex
	history        ids.DatabaseHistory
	shards         []ids.ShardID
	clk            *fakeClock
	epoch          ids.ShardMapEpoch
	diskFull       bool
	unshipped      int64
	deletable      opt.Val[ids.EpochMicros]
	stampFloor     opt.Val[ids.Stamp]
	lastCut        time.Time
	reclaimedBelow map[ids.ShardID]logentry.LSN
	entries        map[ids.ShardID][]walEntry
	heldFiles      map[ids.ShardID]map[string][]byte
	heldLSN        map[ids.ShardID]logentry.LSN
	heldTime       map[ids.ShardID]time.Time
	lastHeld       map[ids.ShardID]*fakeHeldCheckpoint
	holdErr        error
	onHold         func(ids.ShardID) (HeldCheckpoint, error)
	heldCat        map[ids.ShardID]logentry.LSN
	watermarkFloor time.Time
	markedShipped  map[ids.ShardID]logentry.LSN
	kept           opt.Val[[]byte]
	keepErr        error
	saves          int
	callLog        []string
	timelineMu     *sync.Mutex
	timeline       *[]string
}

func newFakeHost(dh ids.DatabaseHistory, clk *fakeClock, shards ...ids.ShardID) *fakeHost {
	return &fakeHost{
		history:        dh,
		shards:         shards,
		clk:            clk,
		epoch:          1,
		reclaimedBelow: map[ids.ShardID]logentry.LSN{},
		entries:        map[ids.ShardID][]walEntry{},
		heldFiles:      map[ids.ShardID]map[string][]byte{},
		heldLSN:        map[ids.ShardID]logentry.LSN{},
		heldTime:       map[ids.ShardID]time.Time{},
		lastHeld:       map[ids.ShardID]*fakeHeldCheckpoint{},
		heldCat:        map[ids.ShardID]logentry.LSN{},
		markedShipped:  map[ids.ShardID]logentry.LSN{},
	}
}

func (h *fakeHost) recordTimeline(ev string) {
	if h.timeline != nil && h.timelineMu != nil {
		h.timelineMu.Lock()
		*h.timeline = append(*h.timeline, ev)
		h.timelineMu.Unlock()
	}
}

func (h *fakeHost) DatabaseHistory() opt.Val[ids.DatabaseHistory] { return opt.Some(h.history) }
func (h *fakeHost) ShardIDs() []ids.ShardID                       { return slices.Clone(h.shards) }
func (h *fakeHost) ShardMapEpoch() ids.ShardMapEpoch              { return h.epoch }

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
		LeaderTime:     ids.StampOf(lt.UTC()),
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

func (h *fakeHost) CloseCut(context.Context) (cut ids.Stamp, date ids.EpochMicros, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	w := h.clk.WallNow().Time().UTC()
	cutTime := w
	if floor, ok := h.stampFloor.Get(); ok && cutTime.Before(floor.Time()) {
		cutTime = floor.Time()
	}
	if !h.lastCut.IsZero() && cutTime.Before(h.lastCut) {
		cutTime = h.lastCut
	}
	h.lastCut = cutTime
	return ids.StampOf(cutTime), ids.EpochMicrosOf(w), nil
}

func (h *fakeHost) DeletableUpTo() ids.EpochMicros {
	h.mu.Lock()
	d := h.deletable
	h.mu.Unlock()
	if v, ok := d.Get(); ok {
		return v
	}
	return ids.EpochMicrosOf(h.clk.WallNow().Time())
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

func (h *fakeHost) CommittedLSN(shardID ids.ShardID) (logentry.LSN, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if list := h.entries[shardID]; len(list) > 0 {
		return list[len(list)-1].lsn, nil
	}
	return 0, nil
}

func (h *fakeHost) Path() string { return "/data/" + RecordFile }

func (h *fakeHost) Load() (opt.Val[[]byte], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.kept, nil
}

func (h *fakeHost) Save(data []byte) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.keepErr != nil {
		return h.keepErr
	}
	h.saves++
	h.kept = opt.Some(bytes.Clone(data))
	return nil
}

func (h *fakeHost) Remove() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.keepErr != nil {
		return h.keepErr
	}
	h.kept = opt.None[[]byte]()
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
	fn := h.onHold
	herr := h.holdErr
	h.mu.Unlock()
	if fn != nil {
		return fn(shardID)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if herr != nil {
		return nil, herr
	}
	files := make(map[string][]byte, len(h.heldFiles[shardID]))
	for p, b := range h.heldFiles[shardID] {
		files[p] = bytes.Clone(b)
	}
	cp := &fakeHeldCheckpoint{
		lsn:        h.heldLSN[shardID],
		leaderTime: h.heldTime[shardID],
		catVer:     h.heldCat[shardID],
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

func (r *recordingStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if err := r.record(objstore.OpPutExclusive, opt.Some(key)); err != nil {
		return err
	}
	return r.Store.PutExclusiveOnce(ctx, key, data)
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
	r.listPrefixes = append(r.listPrefixes, prefix)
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

func (r *recordingStore) CompleteMultipart(ctx context.Context, upload objstore.MultipartUpload, parts []objstore.CompletedPart) error {
	if err := r.record(objstore.OpCompleteUpload, opt.Some(upload.Key)); err != nil {
		return err
	}
	return r.Store.CompleteMultipart(ctx, upload, parts)
}

func (r *recordingStore) AbortIncomplete(ctx context.Context, upload objstore.IncompleteUpload) error {
	if err := r.record(objstore.OpAbortIncomplete, opt.Some(upload.Key)); err != nil {
		return err
	}
	return r.Store.AbortIncomplete(ctx, upload)
}

func mustDBHistory(t *testing.T) ids.DatabaseHistory {
	t.Helper()
	dbID, err := ids.NewDatabaseID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	histID, err := ids.NewHistoryID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	dh, err := ids.NewDatabaseHistory(dbID, 1, histID)
	if err != nil {
		t.Fatal(err)
	}
	return dh
}

func driveUntilIdle(t *testing.T, s *Shipper, maxSteps int) {
	t.Helper()
	for range maxSteps {
		next, err := s.Step(t.Context())
		if err != nil {
			t.Fatalf("Shipper.Step: %v", err)
		}
		if next != background.Now() {
			return
		}
	}
	t.Fatalf("Shipper did not reach idle within %d steps", maxSteps)
}

func countEvent(logs string, ev string) int {
	return strings.Count(logs, `"event":"`+ev+`"`)
}
