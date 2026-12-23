package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

type fakeCloneHeld struct {
	lsn      logentry.LSN
	lt       time.Time
	catVer   logentry.LSN
	files    map[string][]byte
	closed   bool
	onClosed func()
}

func (h *fakeCloneHeld) LSN() logentry.LSN            { return h.lsn }
func (h *fakeCloneHeld) LeaderTime() time.Time        { return h.lt }
func (h *fakeCloneHeld) CatalogVersion() logentry.LSN { return h.catVer }
func (h *fakeCloneHeld) Files() []CheckpointFile {
	names := make([]string, 0, len(h.files))
	for p := range h.files {
		names = append(names, p)
	}
	slices.Sort(names)
	out := make([]CheckpointFile, len(names))
	for i, p := range names {
		out[i] = CheckpointFile{Path: p, Size: int64(len(h.files[p]))}
	}
	return out
}
func (h *fakeCloneHeld) Open(p string) (*io.SectionReader, error) {
	b, ok := h.files[p]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return io.NewSectionReader(bytes.NewReader(b), 0, int64(len(b))), nil
}
func (h *fakeCloneHeld) Close() error {
	h.closed = true
	if h.onClosed != nil {
		h.onClosed()
	}
	return nil
}

type fakeWALEntry struct {
	lsn  logentry.LSN
	data []byte
}

type fakeCloneHost struct {
	mu         sync.Mutex
	shards     []ids.ShardID
	applied    map[ids.ShardID]logentry.LSN
	committed  map[ids.ShardID]logentry.LSN
	wal        map[ids.ShardID][]fakeWALEntry
	held       map[ids.ShardID]*fakeCloneHeld
	floors     map[ids.ShardID]opt.Val[logentry.LSN]
	pinHistory []struct {
		sid   ids.ShardID
		floor opt.Val[logentry.LSN]
	}
	pinnedBytes  int64
	pinnedAge    opt.Val[time.Duration]
	oldestSegAge opt.Val[time.Duration]
	cutTime      time.Time
	advancedWM   opt.Val[time.Time]
	epoch        ids.ShardMapEpoch
	onScan       func(sid ids.ShardID)
	openHolds    int
}

func newFakeCloneHost() *fakeCloneHost {
	return &fakeCloneHost{
		shards:    []ids.ShardID{shardmap.MetaID, shardmap.GlobalID, "shard_1"},
		applied:   map[ids.ShardID]logentry.LSN{shardmap.MetaID: 1, shardmap.GlobalID: 1, "shard_1": 1},
		committed: map[ids.ShardID]logentry.LSN{shardmap.MetaID: 1, shardmap.GlobalID: 1, "shard_1": 1},
		wal:       map[ids.ShardID][]fakeWALEntry{},
		held:      map[ids.ShardID]*fakeCloneHeld{},
		floors:    map[ids.ShardID]opt.Val[logentry.LSN]{},
		cutTime:   time.Unix(1_700_000_100, 0).UTC(),
		epoch:     1,
	}
}

func (h *fakeCloneHost) ShardIDs() []ids.ShardID { return slices.Clone(h.shards) }
func (h *fakeCloneHost) AppliedLSN(sid ids.ShardID) (logentry.LSN, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.applied[sid], nil
}
func (h *fakeCloneHost) CommittedLSN(sid ids.ShardID) (logentry.LSN, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.committed[sid], nil
}
func (h *fakeCloneHost) HoldShardCheckpoint(_ context.Context, sid ids.ShardID) (HeldCheckpoint, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	base := h.held[sid]
	if base == nil {
		base = &fakeCloneHeld{lsn: h.applied[sid], lt: h.cutTime.Add(-time.Second), catVer: 1, files: map[string][]byte{}}
	}
	h.openHolds++
	cp := *base
	cp.closed = false
	cp.onClosed = func() {
		h.mu.Lock()
		h.openHolds--
		h.mu.Unlock()
	}
	return &cp, nil
}
func (h *fakeCloneHost) SetCloneFloor(sid ids.ShardID, floor opt.Val[logentry.LSN]) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pinHistory = append(h.pinHistory, struct {
		sid   ids.ShardID
		floor opt.Val[logentry.LSN]
	}{sid: sid, floor: floor})
	if floor.IsSome() {
		h.floors[sid] = floor
	} else {
		delete(h.floors, sid)
	}
	return nil
}
func (h *fakeCloneHost) PinnedCloneBytes() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.pinnedBytes
}
func (h *fakeCloneHost) OldestPinnedCloneSegmentAge() opt.Val[time.Duration] {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.pinnedAge
}
func (h *fakeCloneHost) OldestSegmentAge() opt.Val[time.Duration] {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.oldestSegAge
}
func (h *fakeCloneHost) ScanShardRange(_ context.Context, sid ids.ShardID, afterLSN, upToLSN logentry.LSN, fn func(logentry.LSN, []byte) error) error {
	if h.onScan != nil {
		h.onScan(sid)
	}
	h.mu.Lock()
	entries := slices.Clone(h.wal[sid])
	h.mu.Unlock()
	for _, e := range entries {
		if e.lsn > afterLSN && e.lsn <= upToLSN {
			if err := fn(e.lsn, e.data); err != nil {
				return err
			}
		}
	}
	return nil
}
func (h *fakeCloneHost) ReserveClosedCut(context.Context) (time.Time, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cutTime, nil
}
func (h *fakeCloneHost) AdvanceWatermarkFloor(t time.Time) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.advancedWM = opt.Some(t)
	return nil
}
func (h *fakeCloneHost) ShardMapEpoch() ids.ShardMapEpoch { return h.epoch }

func encodeTestEntry(t *testing.T, e logentry.Entry) []byte {
	t.Helper()
	b, err := logentry.EncodeEntry(e)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestClonerBoundsAndSingleFlight(t *testing.T) {
	t.Run("precheck_rejects_old_segment", func(t *testing.T) {
		h := newFakeCloneHost()
		h.oldestSegAge = opt.Some(time.Hour)
		c := NewCloner(h)
		err := c.StreamClone(t.Context(), func(*osmiav1.CloneResponse) error { return nil })
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.InvalidState {
			t.Fatalf("precheck err = %v, want INVALID_STATE", err)
		}
		if c.ActiveStreams() != 0 || len(h.pinHistory) != 0 {
			t.Fatalf("active=%d pins=%d, want 0 and 0", c.ActiveStreams(), len(h.pinHistory))
		}
	})

	t.Run("single_flight_server_busy_with_metadata", func(t *testing.T) {
		h := newFakeCloneHost()
		c := NewCloner(h)
		var sawBusy bool
		err := c.StreamClone(t.Context(), func(resp *osmiav1.CloneResponse) error {
			if resp.GetHeader() != nil {
				if got := c.ActiveStreams(); got != 1 {
					t.Errorf("ActiveStreams during clone = %d, want 1", got)
				}
				err2 := c.StreamClone(t.Context(), func(*osmiav1.CloneResponse) error { return nil })
				de, ok := errors.AsType[*dberr.Error](err2)
				if !ok || de.Reason() != reasons.ServerBusy {
					t.Errorf("concurrent Clone err = %v, want SERVER_BUSY", err2)
				} else if lim, lok := de.Value(reasons.MetadataLimit); !lok || lim != "clone_streams_in_progress" {
					t.Errorf("concurrent Clone metadata limit = (%q, %v), want clone_streams_in_progress", lim, lok)
				}
				sawBusy = true
			}
			return nil
		})
		if err != nil || !sawBusy {
			t.Fatalf("StreamClone = %v (sawBusy=%v)", err, sawBusy)
		}
		if c.ActiveStreams() != 0 || len(h.floors) != 0 || h.openHolds != 0 {
			t.Fatalf("post-clone active=%d floors=%v holds=%d, want all 0", c.ActiveStreams(), h.floors, h.openHolds)
		}
	})

	t.Run("stall_timeout_releases_floors_and_holds", func(t *testing.T) {
		h := newFakeCloneHost()
		now := time.Unix(1000, 0)
		c := NewCloner(h)
		c.now = func() time.Time { return now }
		h.held[shardmap.MetaID] = &fakeCloneHeld{lsn: 1, lt: h.cutTime, catVer: 1, files: map[string][]byte{"kv/f1": []byte("abc")}}
		err := c.StreamClone(t.Context(), func(resp *osmiav1.CloneResponse) error {
			if resp.GetShardBegin() != nil {
				now = now.Add(DefaultCloneStallTimeout)
			}
			return nil
		})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.DeadlineExceeded {
			t.Fatalf("stall err = %v, want DEADLINE_EXCEEDED", err)
		}
		if c.ActiveStreams() != 0 || len(h.floors) != 0 || h.openHolds != 0 {
			t.Fatalf("after stall active=%d floors=%v holds=%d, want all 0", c.ActiveStreams(), h.floors, h.openHolds)
		}
	})

	t.Run("pinned_bytes_abort_releases_floors", func(t *testing.T) {
		h := newFakeCloneHost()
		c := NewCloner(h)
		h.held[shardmap.MetaID] = &fakeCloneHeld{lsn: 1, lt: h.cutTime, catVer: 1, files: map[string][]byte{"kv/f1": []byte("abc")}}
		err := c.StreamClone(t.Context(), func(resp *osmiav1.CloneResponse) error {
			if resp.GetShardBegin() != nil {
				h.pinnedBytes = DefaultCloneMaxPinnedBytes + 1
			}
			return nil
		})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.SnapshotExpired {
			t.Fatalf("pinned bytes err = %v, want SNAPSHOT_EXPIRED", err)
		}
		if c.ActiveStreams() != 0 || len(h.floors) != 0 || h.openHolds != 0 {
			t.Fatalf("after pinned-bytes abort active=%d floors=%v holds=%d, want all 0", c.ActiveStreams(), h.floors, h.openHolds)
		}
	})

	t.Run("aged_wal_abort_releases_floors", func(t *testing.T) {
		h := newFakeCloneHost()
		c := NewCloner(h)
		h.held[shardmap.MetaID] = &fakeCloneHeld{lsn: 1, lt: h.cutTime, catVer: 1, files: map[string][]byte{"kv/f1": []byte("abc")}}
		err := c.StreamClone(t.Context(), func(resp *osmiav1.CloneResponse) error {
			if resp.GetShardBegin() != nil {
				h.pinnedAge = opt.Some(DefaultCloneMaxPinnedAge)
			}
			return nil
		})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.SnapshotExpired {
			t.Fatalf("aged WAL err = %v, want SNAPSHOT_EXPIRED", err)
		}
		if c.ActiveStreams() != 0 || len(h.floors) != 0 || h.openHolds != 0 {
			t.Fatalf("after aged-WAL abort active=%d floors=%v holds=%d, want all 0", c.ActiveStreams(), h.floors, h.openHolds)
		}
	})

	t.Run("chunked_file_and_wal_and_causality_check", func(t *testing.T) {
		h := newFakeCloneHost()
		c := NewCloner(h)
		c.chunkBytes = 1024
		bigFile := bytes.Repeat([]byte("F"), 3500)
		h.held[shardmap.MetaID] = &fakeCloneHeld{lsn: 1, lt: h.cutTime.Add(-time.Second), catVer: 1, files: map[string][]byte{"kv/big": bigFile}}
		bigPayload := bytes.Repeat([]byte("W"), 3000)
		bigEntry := encodeTestEntry(t, logentry.Entry{
			LSN:            2,
			LeaderTime:     h.cutTime.Add(-100 * time.Millisecond),
			CatalogVersion: 1,
			ShardMapEpoch:  1,
			Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("k"), Value: bigPayload}},
		})
		h.wal["shard_1"] = []fakeWALEntry{{lsn: 2, data: bigEntry}}
		h.committed["shard_1"] = 2

		var fileChunks, walChunks int
		err := c.StreamClone(t.Context(), func(resp *osmiav1.CloneResponse) error {
			if fc := resp.GetFileChunk(); fc != nil {
				fileChunks++
				if len(fc.GetData()) > c.chunkBytes {
					t.Errorf("file chunk len %d > %d", len(fc.GetData()), c.chunkBytes)
				}
			}
			if wc := resp.GetWalChunk(); wc != nil {
				walChunks++
				if len(wc.GetData()) > c.chunkBytes {
					t.Errorf("wal chunk len %d > %d", len(wc.GetData()), c.chunkBytes)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("StreamClone: %v", err)
		}
		if fileChunks < 4 || walChunks < 3 {
			t.Fatalf("chunk counts file=%d wal=%d, want >=4 and >=3", fileChunks, walChunks)
		}
		if wm, ok := h.advancedWM.Get(); !ok || !wm.Equal(h.cutTime) {
			t.Fatalf("AdvanceWatermarkFloor = %v, want Some(%v)", h.advancedWM, h.cutTime)
		}

		// Verify onScan is invoked for tail WAL streaming.
		var scanned []ids.ShardID
		h.onScan = func(sid ids.ShardID) { scanned = append(scanned, sid) }
		if err := c.StreamClone(t.Context(), func(*osmiav1.CloneResponse) error { return nil }); err != nil {
			t.Fatalf("StreamClone with onScan: %v", err)
		}
		if !slices.Contains(scanned, "shard_1") {
			t.Fatalf("onScan shards = %v, want shard_1", scanned)
		}
		h.onScan = nil

		// Violate ref_lsn bound: tenant WAL references Global LSN 5 while Global cut is 1.
		badEntry := encodeTestEntry(t, logentry.Entry{
			LSN:           2,
			LeaderTime:    h.cutTime.Add(-100 * time.Millisecond),
			ShardMapEpoch: 1,
			RefLSN:        opt.Some(logentry.LSN(5)),
		})
		h.wal["shard_1"] = []fakeWALEntry{{lsn: 2, data: badEntry}}
		if err := c.StreamClone(t.Context(), func(*osmiav1.CloneResponse) error { return nil }); err == nil {
			t.Fatal("expected causality error when cut_lsns[global] < maxRefLSN")
		}
	})
}

type slowReaderAt struct {
	size      int64
	stepBytes int64
	stepDelay time.Duration
	fill      byte
}

func (r *slowReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= r.size {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), r.size-off))
	if r.stepDelay > 0 && r.stepBytes > 0 {
		delay := time.Duration(int64(r.stepDelay) * int64(n) / r.stepBytes)
		if delay > 0 {
			<-clock.NewElapsedTimer(delay).C()
		}
	}
	for i := range n {
		p[i] = r.fill
	}
	if off+int64(n) >= r.size {
		return n, io.EOF
	}
	return n, nil
}

type slowCloneHeld struct {
	lsn    logentry.LSN
	lt     time.Time
	catVer logentry.LSN
	size   int64
	reader io.ReaderAt
	closed bool
}

func (h *slowCloneHeld) LSN() logentry.LSN            { return h.lsn }
func (h *slowCloneHeld) LeaderTime() time.Time        { return h.lt }
func (h *slowCloneHeld) CatalogVersion() logentry.LSN { return h.catVer }
func (h *slowCloneHeld) Files() []CheckpointFile {
	return []CheckpointFile{{Path: "kv/huge", Size: h.size}}
}
func (h *slowCloneHeld) Open(p string) (*io.SectionReader, error) {
	if p != "kv/huge" {
		return nil, fs.ErrNotExist
	}
	return io.NewSectionReader(h.reader, 0, h.size), nil
}
func (h *slowCloneHeld) Close() error {
	h.closed = true
	return nil
}

type slowCloneHost struct {
	*fakeCloneHost
	heldMeta *slowCloneHeld
}

func (h *slowCloneHost) HoldShardCheckpoint(ctx context.Context, sid ids.ShardID) (HeldCheckpoint, error) {
	if sid == shardmap.MetaID {
		return h.heldMeta, nil
	}
	return h.fakeCloneHost.HoldShardCheckpoint(ctx, sid)
}

func TestClonerSlowHashSucceedsWhileStalledSendAborts(t *testing.T) {
	t.Run("slow_70mib_hash_at_1mib_per_sec_succeeds", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const fileSize = 70 << 20
			base := newFakeCloneHost()
			held := &slowCloneHeld{
				lsn:    1,
				lt:     base.cutTime.Add(-time.Second),
				catVer: 1,
				size:   fileSize,
				reader: &slowReaderAt{
					size:      fileSize,
					stepBytes: 1 << 20,
					stepDelay: time.Second,
					fill:      'X',
				},
			}
			host := &slowCloneHost{fakeCloneHost: base, heldMeta: held}
			c := NewCloner(host)
			var gotBytes int64
			if err := c.StreamClone(t.Context(), func(resp *osmiav1.CloneResponse) error {
				if fc := resp.GetFileChunk(); fc != nil {
					gotBytes += int64(len(fc.GetData()))
				}
				return nil
			}); err != nil {
				t.Fatalf("StreamClone with 70s slow hash failed: %v", err)
			}
			if gotBytes != fileSize || !held.closed {
				t.Fatalf("gotBytes=%d closed=%v, want %d and true", gotBytes, held.closed, fileSize)
			}
		})
	})

	t.Run("stalled_send_over_60s_aborts_with_deadline_exceeded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newFakeCloneHost()
			h.held[shardmap.MetaID] = &fakeCloneHeld{lsn: 1, lt: h.cutTime, catVer: 1, files: map[string][]byte{"kv/f1": []byte("abc")}}
			c := NewCloner(h)
			err := c.StreamClone(t.Context(), func(resp *osmiav1.CloneResponse) error {
				if resp.GetFileChunk() != nil {
					<-clock.NewElapsedTimer(DefaultCloneStallTimeout + time.Second).C()
				}
				return nil
			})
			de, ok := errors.AsType[*dberr.Error](err)
			if !ok || de.Reason() != reasons.DeadlineExceeded {
				t.Fatalf("stalled send err = %v, want DEADLINE_EXCEEDED", err)
			}
			if c.ActiveStreams() != 0 || len(h.floors) != 0 || h.openHolds != 0 {
				t.Fatalf("after stalled send active=%d floors=%v holds=%d, want all 0", c.ActiveStreams(), h.floors, h.openHolds)
			}
		})
	})
}

func makeOfflineSourceDir(t *testing.T, fsys vfs.FS, dir string, dbID ids.DatabaseID, clk clock.Clock) (ids.DatabaseID, string) {
	t.Helper()
	shards := []ids.ShardID{shardmap.MetaID, shardmap.GlobalID, "shard_1"}
	if err := fsys.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mkdir(filepath.Join(dir, shardsDirName)); err != nil {
		t.Fatal(err)
	}
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	defer func() {
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	sm := makeShardMap(1, 1)
	smBytes, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	var seed []commitlog.SeedShard
	rawDB := dbID.Bytes()
	for _, sid := range shards {
		sdir := filepath.Join(dir, shardsDirName, string(sid))
		if err := fsys.Mkdir(sdir); err != nil {
			t.Fatal(err)
		}
		m, err := statemachine.Open(fsys, sdir, statemachine.Options{
			CatalogOnly: sid == shardmap.MetaID,
			Tables:      kv.Options{Clock: clk, Executor: ex},
		})
		if err != nil {
			t.Fatal(err)
		}
		var muts []logentry.Mutation
		if sid == shardmap.MetaID {
			tokKey := append(slices.Clone(catalog.TokenSpan().Start), 1)
			issKey := append(slices.Clone(catalog.IssuerSpan().Start), 1)
			hashKey := append(slices.Clone(catalog.TokenHashSpan().Start), 1)
			roleKey := append(slices.Clone(catalog.RoleSpan().Start), 1)
			muts = []logentry.Mutation{
				logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawDB[:]},
				logentry.TablePut{Key: keyspace.ShardMapKey(), Value: smBytes},
				logentry.TablePut{Key: tokKey, Value: []byte("tok")},
				logentry.TablePut{Key: issKey, Value: []byte("iss")},
				logentry.TablePut{Key: hashKey, Value: []byte("hash")},
				logentry.TablePut{Key: roleKey, Value: []byte("role")},
			}
		} else {
			muts = []logentry.Mutation{
				logentry.TablePut{Key: []byte("user_key"), Value: []byte("val_" + string(sid))},
			}
		}
		enc := encodeTestEntry(t, logentry.Entry{LSN: 1, LeaderTime: clk.Now(), Mutations: muts})
		if err := m.Apply(1, enc); err != nil {
			t.Fatal(err)
		}
		if err := m.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		seed = append(seed, commitlog.SeedShard{ShardID: sid, AppliedLSN: m.AppliedLSN()})
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
	}
	walDir := filepath.Join(dir, walDirName)
	if err := commitlog.Seed(fsys, walDir, seed); err != nil {
		t.Fatal(err)
	}
	// Leave a .tmp file in source wal dir to prove CloneLocal never mutates source.
	tmpWAL := filepath.Join(walDir, "00000000000000000002.wal.tmp")
	f, err := fsys.Create(tmpWAL)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return dbID, tmpWAL
}

func snapshotDirHashes(t *testing.T, fsys vfs.FS, root string) map[string]string {
	t.Helper()
	out := make(map[string]string)
	var walk func(dir string)
	walk = func(dir string) {
		names, err := fsys.List(dir)
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(names)
		for _, name := range names {
			full := filepath.Join(dir, name)
			info, err := fsys.Stat(full)
			if err != nil {
				t.Fatal(err)
			}
			if info.IsDir() {
				walk(full)
				continue
			}
			data, err := vfs.ReadFile(fsys, full)
			if err != nil {
				t.Fatal(err)
			}
			rel, err := filepath.Rel(root, full)
			if err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(data)
			out[filepath.ToSlash(rel)] = hex.EncodeToString(sum[:])
		}
	}
	walk(root)
	return out
}

func makeOfflineSourceDirWithShards(t *testing.T, fsys vfs.FS, dir string, dbID ids.DatabaseID, tenantCount int, clk clock.Clock) {
	t.Helper()
	sm := makeShardMap(tenantCount, 1)
	smBytes, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	shards := make([]ids.ShardID, 0, 2+tenantCount)
	shards = append(shards, shardmap.MetaID, shardmap.GlobalID)
	shards = append(shards, sm.ActiveTenantShards()...)
	if err := fsys.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mkdir(filepath.Join(dir, shardsDirName)); err != nil {
		t.Fatal(err)
	}
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	defer func() {
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	rawDB := dbID.Bytes()
	seed := make([]commitlog.SeedShard, 0, len(shards))
	for _, sid := range shards {
		sdir := filepath.Join(dir, shardsDirName, string(sid))
		if err := fsys.Mkdir(sdir); err != nil {
			t.Fatal(err)
		}
		m, err := statemachine.Open(fsys, sdir, statemachine.Options{
			CatalogOnly: sid == shardmap.MetaID,
			Tables:      kv.Options{Clock: clk, Executor: ex},
		})
		if err != nil {
			t.Fatal(err)
		}
		var muts []logentry.Mutation
		if sid == shardmap.MetaID {
			tokKey := append(slices.Clone(catalog.TokenSpan().Start), 1)
			muts = []logentry.Mutation{
				logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawDB[:]},
				logentry.TablePut{Key: keyspace.ShardMapKey(), Value: smBytes},
				logentry.TablePut{Key: tokKey, Value: []byte("tok")},
			}
		} else {
			muts = []logentry.Mutation{
				logentry.TablePut{Key: []byte("k_" + string(sid)), Value: []byte("v_" + string(sid))},
			}
		}
		enc := encodeTestEntry(t, logentry.Entry{LSN: 1, LeaderTime: clk.Now(), Mutations: muts})
		if err := m.Apply(1, enc); err != nil {
			t.Fatal(err)
		}
		if err := m.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		seed = append(seed, commitlog.SeedShard{ShardID: sid, AppliedLSN: m.AppliedLSN()})
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := commitlog.Seed(fsys, filepath.Join(dir, walDirName), seed); err != nil {
		t.Fatal(err)
	}
}

func TestCloneLocalOfflineSafetyAndFixup(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	mem := vfs.NewMem()
	srcDB, err := ids.DatabaseIDFromBytes([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	if err != nil {
		t.Fatal(err)
	}
	_, tmpWAL := makeOfflineSourceDir(t, mem, "/src", srcDB, clk)

	// Non-empty target must fail.
	if err := mem.Mkdir("/nonempty"); err != nil {
		t.Fatal(err)
	}
	if f, err := mem.Create("/nonempty/sentinel"); err != nil {
		t.Fatal(err)
	} else {
		_ = f.Close()
	}
	if _, err := CloneLocal(t.Context(), CloneLocalOptions{FS: mem, FromDir: "/src", DataDir: "/nonempty", Clock: clk}); err == nil {
		t.Fatal("CloneLocal into non-empty dir succeeded")
	}

	// Target inside source must fail.
	if _, err := CloneLocal(t.Context(), CloneLocalOptions{FS: mem, FromDir: "/src", DataDir: "/src/sub", Clock: clk}); err == nil {
		t.Fatal("CloneLocal into subdir of source succeeded")
	}

	// Locked source WAL must fail.
	lock, err := mem.Lock("/src/wal/LOCK")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CloneLocal(t.Context(), CloneLocalOptions{FS: mem, FromDir: "/src", DataDir: "/dst-locked", Clock: clk}); err == nil {
		t.Fatal("CloneLocal on locked source WAL succeeded")
	}
	_ = lock.Close()

	// Locked shard KV lock must fail.
	kvLock, err := mem.Lock("/src/shards/meta/kv/lock")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CloneLocal(t.Context(), CloneLocalOptions{FS: mem, FromDir: "/src", DataDir: "/dst-kvlocked", Clock: clk}); err == nil {
		t.Fatal("CloneLocal on locked shard KV succeeded")
	}
	_ = kvLock.Close()

	// Valid offline clone.
	res, err := CloneLocal(t.Context(), CloneLocalOptions{FS: mem, FromDir: "/src", DataDir: "/dst", Clock: clk})
	if err != nil {
		t.Fatalf("CloneLocal: %v", err)
	}
	if res.DatabaseID == srcDB || res.DatabaseID == (ids.DatabaseID{}) {
		t.Fatalf("cloned DatabaseID = %s, want fresh non-zero != %s", res.DatabaseID, srcDB)
	}
	// Source .tmp file must remain untouched.
	if _, err := mem.Stat(tmpWAL); err != nil {
		t.Fatalf("source tmp WAL vanished: %v", err)
	}

	// Verify Meta fixup: background_paused=true, tokens/issuers/hashes wiped, role kept.
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	defer func() { _ = ex.Close() }()
	m, err := statemachine.Open(mem, "/dst/shards/meta", statemachine.Options{
		CatalogOnly: true,
		Tables:      kv.Options{Clock: clk, Executor: ex},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close() }()
	v, err := m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	ctrl, err := catalog.Get(v.Get).ControlState()
	if err != nil || !ctrl.BackgroundPaused {
		t.Fatalf("cloned control_state = (%+v, %v), want BackgroundPaused=true", ctrl, err)
	}
	for _, tc := range []struct {
		name string
		span keyspace.Span
		want bool
	}{
		{"tokens", catalog.TokenSpan(), false},
		{"issuers", catalog.IssuerSpan(), false},
		{"hashes", catalog.TokenHashSpan(), false},
		{"roles", catalog.RoleSpan(), true},
	} {
		var found bool
		if err := v.Scan(tc.span.Start, tc.span.End, func(_, _ []byte) error {
			found = true
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if found != tc.want {
			t.Fatalf("cloned %s present = %v, want %v", tc.name, found, tc.want)
		}
	}
}

func TestCloneLocalConsistencyChecksWALReplayTornTailAnd65Shards(t *testing.T) {
	t.Run("missing_shard_dir_fails", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		mem := vfs.NewMem()
		srcDB, err := ids.DatabaseIDFromBytes([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
		if err != nil {
			t.Fatal(err)
		}
		makeOfflineSourceDir(t, mem, "/src", srcDB, clk)
		if err := removeAllFS(mem, "/src/shards/shard_1"); err != nil {
			t.Fatal(err)
		}
		if _, err := CloneLocal(t.Context(), CloneLocalOptions{FS: mem, FromDir: "/src", DataDir: "/dst", Clock: clk}); err == nil {
			t.Fatal("CloneLocal succeeded with missing shards/shard_1")
		}
	})

	t.Run("state_lsn_gt_wal_committed_fails", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		mem := vfs.NewMem()
		srcDB, err := ids.DatabaseIDFromBytes([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
		if err != nil {
			t.Fatal(err)
		}
		makeOfflineSourceDir(t, mem, "/src", srcDB, clk)
		// Advance shard_1 state machine to LSN 2 without committing LSN 2 to WAL.
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		m, err := statemachine.Open(mem, "/src/shards/shard_1", statemachine.Options{
			Tables: kv.Options{Clock: clk, Executor: ex},
		})
		if err != nil {
			t.Fatal(err)
		}
		enc := encodeTestEntry(t, logentry.Entry{
			LSN:        2,
			LeaderTime: clk.Now().Add(time.Second),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("ahead"), Value: []byte("v")}},
		})
		if err := m.Apply(2, enc); err != nil {
			t.Fatal(err)
		}
		if err := m.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(m.Close(), ex.Close()); err != nil {
			t.Fatal(err)
		}
		_, err = CloneLocal(t.Context(), CloneLocalOptions{FS: mem, FromDir: "/src", DataDir: "/dst", Clock: clk})
		if err == nil || !strings.Contains(err.Error(), "does not match WAL committed LSN") {
			t.Fatalf("CloneLocal state>WAL err = %v, want WAL committed LSN mismatch", err)
		}
	})

	t.Run("state_lsn_lt_wal_committed_fails", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		mem := vfs.NewMem()
		srcDB, err := ids.DatabaseIDFromBytes([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
		if err != nil {
			t.Fatal(err)
		}
		makeOfflineSourceDir(t, mem, "/src", srcDB, clk)
		// Replace WAL with a seed claiming shard_1 is already at LSN 2 while
		// shard_1's checkpointed state is still at LSN 1.
		if err := removeAllFS(mem, "/src/wal"); err != nil {
			t.Fatal(err)
		}
		if err := commitlog.Seed(mem, "/src/wal", []commitlog.SeedShard{
			{ShardID: shardmap.MetaID, AppliedLSN: 1},
			{ShardID: shardmap.GlobalID, AppliedLSN: 1},
			{ShardID: "shard_1", AppliedLSN: 2},
		}); err != nil {
			t.Fatal(err)
		}
		_, err = CloneLocal(t.Context(), CloneLocalOptions{FS: mem, FromDir: "/src", DataDir: "/dst", Clock: clk})
		if err == nil || !strings.Contains(err.Error(), "does not match WAL committed LSN") {
			t.Fatalf("CloneLocal state<WAL err = %v, want WAL committed LSN mismatch", err)
		}
	})

	t.Run("wal_replay_torn_tail_and_source_immutable", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			mem := vfs.NewMem()
			srcDB, err := ids.DatabaseIDFromBytes([]byte{3, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
			if err != nil {
				t.Fatal(err)
			}
			makeOfflineSourceDir(t, mem, "/src", srcDB, clk)
			// Append post-checkpoint WAL entries LSN 2 and LSN 3 for shard_1.
			t2 := clk.Now().UTC().Truncate(time.Microsecond).Add(5 * time.Second)
			t3 := t2.Add(7 * time.Second)
			ex := background.New(background.Options{Clock: clk, Stepped: true})
			cl, err := commitlog.Open(mem, "/src/wal", commitlog.Options{Clock: clk, Executor: ex})
			if err != nil {
				t.Fatal(err)
			}
			sh1, err := cl.Shard("shard_1")
			if err != nil {
				t.Fatal(err)
			}
			for _, tc := range []struct {
				lsn logentry.LSN
				lt  time.Time
				k   string
				v   string
			}{
				{2, t2, "wal_key_2", "wal_val_2"},
				{3, t3, "wal_key_3", "wal_val_3"},
			} {
				enc := encodeTestEntry(t, logentry.Entry{
					LSN:        tc.lsn,
					LeaderTime: tc.lt,
					Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte(tc.k), Value: []byte(tc.v)}},
				})
				tk, aerr := sh1.Append(t.Context(), enc)
				if aerr != nil {
					t.Fatal(aerr)
				}
				if werr := sh1.WaitCommitted(t.Context(), tk); werr != nil {
					t.Fatal(werr)
				}
			}
			if err := errors.Join(sh1.Close(), cl.Close(), ex.Close()); err != nil {
				t.Fatal(err)
			}

			// Append a torn trailing frame to the final .wal segment.
			names, err := mem.List("/src/wal")
			if err != nil {
				t.Fatal(err)
			}
			var lastWAL string
			for _, n := range names {
				if strings.HasSuffix(n, ".wal") && n > lastWAL {
					lastWAL = n
				}
			}
			if lastWAL == "" {
				t.Fatal("no .wal file found")
			}
			segPath := filepath.Join("/src/wal", lastWAL)
			orig, err := vfs.ReadFile(mem, segPath)
			if err != nil {
				t.Fatal(err)
			}
			f, err := mem.OpenReadWrite(segPath)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt([]byte{0xde, 0xad, 0xbe, 0xef, 1, 2, 3, 4}, int64(len(orig))); err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(f.Sync(), f.Close()); err != nil {
				t.Fatal(err)
			}

			before := snapshotDirHashes(t, mem, "/src")
			res, err := CloneLocal(t.Context(), CloneLocalOptions{FS: mem, FromDir: "/src", DataDir: "/dst", Clock: clk})
			if err != nil {
				t.Fatalf("CloneLocal with WAL replay + torn tail: %v", err)
			}
			after := snapshotDirHashes(t, mem, "/src")
			if len(before) != len(after) {
				t.Fatalf("source file count changed: before=%d after=%d", len(before), len(after))
			}
			for p, h1 := range before {
				if h2 := after[p]; h1 != h2 {
					t.Fatalf("source file %s mutated: before=%s after=%s", p, h1, h2)
				}
			}
			if !res.CutTime.Equal(t3) {
				t.Fatalf("CloneLocal CutTime = %v, want %v", res.CutTime, t3)
			}

			ex2 := background.New(background.Options{Clock: clk, Stepped: true})
			defer func() { _ = ex2.Close() }()
			mm, err := statemachine.Open(mem, "/dst/shards/meta", statemachine.Options{
				CatalogOnly: true,
				Tables:      kv.Options{Clock: clk, Executor: ex2},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = mm.Close() }()
			mv, err := mm.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = mv.Close() }()
			ctrl, err := catalog.Get(mv.Get).ControlState()
			if err != nil || !ctrl.BackgroundPaused {
				t.Fatalf("control_state = (%+v, %v), want BackgroundPaused=true", ctrl, err)
			}
			if pausedAt, ok := ctrl.BackgroundPausedAtMicros.Get(); !ok || pausedAt != ids.EpochMicrosOf(t3) {
				t.Fatalf("control_state.BackgroundPausedAtMicros = %v, want Some(%v)", ctrl.BackgroundPausedAtMicros, ids.EpochMicrosOf(t3))
			}

			sm1, err := statemachine.Open(mem, "/dst/shards/shard_1", statemachine.Options{
				Tables: kv.Options{Clock: clk, Executor: ex2},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = sm1.Close() }()
			sv, err := sm1.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = sv.Close() }()
			for _, tc := range []struct{ k, v string }{
				{"wal_key_2", "wal_val_2"},
				{"wal_key_3", "wal_val_3"},
			} {
				got, ok, gerr := sv.Get([]byte(tc.k))
				if gerr != nil || !ok || string(got) != tc.v {
					t.Fatalf("cloned shard_1[%q] = (%q, %v, %v), want %q", tc.k, got, ok, gerr, tc.v)
				}
			}
		})
	})

	t.Run("offline_65_tenant_shards", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		mem := vfs.NewMem()
		srcDB, err := ids.DatabaseIDFromBytes([]byte{9, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
		if err != nil {
			t.Fatal(err)
		}
		makeOfflineSourceDirWithShards(t, mem, "/src65", srcDB, 65, clk)
		res, err := CloneLocal(t.Context(), CloneLocalOptions{FS: mem, FromDir: "/src65", DataDir: "/dst65", Clock: clk})
		if err != nil {
			t.Fatalf("CloneLocal 65 tenant shards: %v", err)
		}
		if len(res.Shards) != 67 {
			t.Fatalf("len(Shards) = %d, want 67", len(res.Shards))
		}
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		defer func() { _ = ex.Close() }()
		m65, err := statemachine.Open(mem, "/dst65/shards/shard_65", statemachine.Options{
			Tables: kv.Options{Clock: clk, Executor: ex},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = m65.Close() }()
		v65, err := m65.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v65.Close() }()
		got, ok, err := v65.Get([]byte("k_shard_65"))
		if err != nil || !ok || string(got) != "v_shard_65" {
			t.Fatalf("cloned shard_65 value = (%q, %v, %v), want v_shard_65", got, ok, err)
		}
	})
}

func TestCloneRemoteValidationAndChecksumErrors(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	goodData := []byte("hello clone world")
	goodSHA := sha256.Sum256(goodData)
	goodCRC := crc32.Checksum(goodData, crc32cTable)

	runWith := func(name string, stream func(context.Context, func(*osmiav1.CloneResponse) error) error) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			mem := vfs.NewMem()
			dst := "/dst-" + name
			_, err := CloneRemote(t.Context(), CloneRemoteOptions{FS: mem, DataDir: dst, Stream: stream, Clock: clk})
			if err == nil {
				t.Fatalf("%s unexpectedly succeeded", name)
			}
			if _, serr := mem.Stat(dst); !errors.Is(serr, fs.ErrNotExist) {
				t.Fatalf("%s left target dir %s behind (err=%v)", name, dst, serr)
			}
		})
	}

	runWith("bad_file_crc", func(_ context.Context, onResp func(*osmiav1.CloneResponse) error) error {
		for _, r := range []*osmiav1.CloneResponse{
			{Part: &osmiav1.CloneResponse_Header{Header: &osmiav1.CloneHeader{FormatVersion: 1, ShardIds: []string{"meta", "global"}}}},
			{Part: &osmiav1.CloneResponse_ShardBegin{ShardBegin: &osmiav1.CloneShardBegin{
				ShardId: "meta",
				Files:   []*osmiav1.CloneFileMeta{{Path: "kv/a", Size: uint64(len(goodData)), Crc32C: goodCRC, Sha256: goodSHA[:]}},
			}}},
			{Part: &osmiav1.CloneResponse_FileChunk{FileChunk: &osmiav1.CloneFileChunk{
				ShardId: "meta", Path: "kv/a", Offset: 0, Data: goodData, Eof: true, Crc32C: goodCRC ^ 1,
			}}},
		} {
			if err := onResp(r); err != nil {
				return err
			}
		}
		return nil
	})

	runWith("path_traversal", func(_ context.Context, onResp func(*osmiav1.CloneResponse) error) error {
		if err := onResp(&osmiav1.CloneResponse{Part: &osmiav1.CloneResponse_Header{Header: &osmiav1.CloneHeader{FormatVersion: 1, ShardIds: []string{"meta", "global"}}}}); err != nil {
			return err
		}
		return onResp(&osmiav1.CloneResponse{Part: &osmiav1.CloneResponse_ShardBegin{ShardBegin: &osmiav1.CloneShardBegin{
			ShardId: "meta",
			Files:   []*osmiav1.CloneFileMeta{{Path: "../escape", Size: 0, Crc32C: crc32.Checksum(nil, crc32cTable), Sha256: goodSHA[:]}},
		}}})
	})

	runWith("bad_wal_crc", func(_ context.Context, onResp func(*osmiav1.CloneResponse) error) error {
		for _, r := range []*osmiav1.CloneResponse{
			{Part: &osmiav1.CloneResponse_Header{Header: &osmiav1.CloneHeader{FormatVersion: 1, ShardIds: []string{"meta", "global"}}}},
			{Part: &osmiav1.CloneResponse_ShardBegin{ShardBegin: &osmiav1.CloneShardBegin{ShardId: "meta"}}},
			{Part: &osmiav1.CloneResponse_WalChunk{WalChunk: &osmiav1.CloneWalChunk{
				ShardId: "meta", Lsn: 1, Offset: 0, Data: []byte("wal"), Eof: true, Crc32C: 0xdeadbeef,
			}}},
		} {
			if err := onResp(r); err != nil {
				return err
			}
		}
		return nil
	})

	runWith("missing_cut_lsn", func(_ context.Context, onResp func(*osmiav1.CloneResponse) error) error {
		for _, r := range []*osmiav1.CloneResponse{
			{Part: &osmiav1.CloneResponse_Header{Header: &osmiav1.CloneHeader{FormatVersion: 1, ShardIds: []string{"meta", "global"}}}},
			{Part: &osmiav1.CloneResponse_ShardBegin{ShardBegin: &osmiav1.CloneShardBegin{ShardId: "meta"}}},
			{Part: &osmiav1.CloneResponse_ShardBegin{ShardBegin: &osmiav1.CloneShardBegin{ShardId: "global"}}},
			{Part: &osmiav1.CloneResponse_Complete{Complete: &osmiav1.CloneComplete{CutLsns: map[string]uint64{"meta": 0}}}},
		} {
			if err := onResp(r); err != nil {
				return err
			}
		}
		return nil
	})
}

func captureValidCloneStream(t *testing.T, clk clock.Clock) []*osmiav1.CloneResponse {
	t.Helper()
	mem := vfs.NewMem()
	srcDB, err := ids.DatabaseIDFromBytes([]byte{5, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	if err != nil {
		t.Fatal(err)
	}
	makeOfflineSourceDirWithShards(t, mem, "/cap", srcDB, 1, clk)
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	defer func() { _ = ex.Close() }()
	shards := []ids.ShardID{shardmap.MetaID, shardmap.GlobalID, "shard_1"}
	held := make(map[ids.ShardID]*fakeCloneHeld, len(shards))
	for _, sid := range shards {
		sdir := filepath.Join("/cap", shardsDirName, string(sid))
		files := make(map[string][]byte)
		var walk func(string)
		walk = func(dir string) {
			names, lerr := mem.List(dir)
			if lerr != nil {
				t.Fatal(lerr)
			}
			for _, name := range names {
				full := filepath.Join(dir, name)
				info, serr := mem.Stat(full)
				if serr != nil {
					t.Fatal(serr)
				}
				if info.IsDir() {
					walk(full)
					continue
				}
				rel, rerr := filepath.Rel(sdir, full)
				if rerr != nil {
					t.Fatal(rerr)
				}
				data, derr := vfs.ReadFile(mem, full)
				if derr != nil {
					t.Fatal(derr)
				}
				files[filepath.ToSlash(rel)] = data
			}
		}
		walk(sdir)
		held[sid] = &fakeCloneHeld{lsn: 1, lt: clk.Now(), catVer: 0, files: files}
	}
	host := newFakeCloneHost()
	host.shards = shards
	host.held = held
	walEntry := encodeTestEntry(t, logentry.Entry{
		LSN:        2,
		LeaderTime: clk.Now().Add(time.Second),
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("tail_k"), Value: []byte("tail_v")}},
	})
	host.wal["shard_1"] = []fakeWALEntry{{lsn: 2, data: walEntry}}
	host.committed["shard_1"] = 2
	host.cutTime = clk.Now().Add(2 * time.Second)
	var out []*osmiav1.CloneResponse
	if err := NewCloner(host).StreamClone(t.Context(), func(resp *osmiav1.CloneResponse) error {
		out = append(out, resp)
		return nil
	}); err != nil {
		t.Fatalf("capture StreamClone: %v", err)
	}
	return out
}

func TestCloneRemoteIntegrityMutationsAndDurabilityFaults(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	valid := captureValidCloneStream(t, clk)

	cloneStream := func(in []*osmiav1.CloneResponse) []*osmiav1.CloneResponse {
		out := make([]*osmiav1.CloneResponse, len(in))
		copy(out, in)
		return out
	}

	// Sanity check: unmodified stream succeeds.
	{
		mem := vfs.NewMem()
		if _, err := CloneRemote(t.Context(), CloneRemoteOptions{
			FS:      mem,
			DataDir: "/valid",
			Clock:   clk,
			Stream: func(_ context.Context, onResp func(*osmiav1.CloneResponse) error) error {
				for _, r := range valid {
					if err := onResp(r); err != nil {
						return err
					}
				}
				return nil
			},
		}); err != nil {
			t.Fatalf("unmodified valid stream failed: %v", err)
		}
	}

	for _, tc := range []struct {
		name       string
		mutate     func([]*osmiav1.CloneResponse) []*osmiav1.CloneResponse
		wantSubstr string
	}{
		{
			name: "offset_mismatch",
			mutate: func(s []*osmiav1.CloneResponse) []*osmiav1.CloneResponse {
				for i, r := range s {
					if fc := r.GetFileChunk(); fc != nil && len(fc.GetData()) > 0 {
						cp := proto.Clone(fc).(*osmiav1.CloneFileChunk)
						cp.Offset++
						s[i] = &osmiav1.CloneResponse{Part: &osmiav1.CloneResponse_FileChunk{FileChunk: cp}}
						break
					}
				}
				return s
			},
			wantSubstr: "offset",
		},
		{
			name: "size_mismatch_overflow",
			mutate: func(s []*osmiav1.CloneResponse) []*osmiav1.CloneResponse {
				for i, r := range s {
					if fc := r.GetFileChunk(); fc != nil && len(fc.GetData()) > 0 {
						cp := proto.Clone(fc).(*osmiav1.CloneFileChunk)
						extra := append(slices.Clone(fc.GetData()), 'Z')
						cp.Data = extra
						cp.Crc32C = crc32.Checksum(extra, crc32cTable)
						s[i] = &osmiav1.CloneResponse{Part: &osmiav1.CloneResponse_FileChunk{FileChunk: cp}}
						break
					}
				}
				return s
			},
			wantSubstr: "exceeds declared size",
		},
		{
			name: "crc32c_mismatch",
			mutate: func(s []*osmiav1.CloneResponse) []*osmiav1.CloneResponse {
				for i, r := range s {
					if fc := r.GetFileChunk(); fc != nil && len(fc.GetData()) > 0 {
						cp := proto.Clone(fc).(*osmiav1.CloneFileChunk)
						cp.Crc32C ^= 1
						s[i] = &osmiav1.CloneResponse{Part: &osmiav1.CloneResponse_FileChunk{FileChunk: cp}}
						break
					}
				}
				return s
			},
			wantSubstr: "crc32c mismatch",
		},
		{
			name: "sha256_mismatch",
			mutate: func(s []*osmiav1.CloneResponse) []*osmiav1.CloneResponse {
				for i, r := range s {
					if sb := r.GetShardBegin(); sb != nil && len(sb.GetFiles()) > 0 {
						for j, fm := range sb.GetFiles() {
							if fm.GetSize() > 0 {
								sbCopy := proto.Clone(sb).(*osmiav1.CloneShardBegin)
								sbCopy.Files[j].Sha256[0] ^= 0xff
								s[i] = &osmiav1.CloneResponse{Part: &osmiav1.CloneResponse_ShardBegin{ShardBegin: sbCopy}}
								return s
							}
						}
					}
				}
				return s
			},
			wantSubstr: "sha256 mismatch",
		},
		{
			name: "missing_eof",
			mutate: func(s []*osmiav1.CloneResponse) []*osmiav1.CloneResponse {
				for i, r := range s {
					if fc := r.GetFileChunk(); fc != nil && fc.GetEof() && len(fc.GetData()) > 0 {
						cp := proto.Clone(fc).(*osmiav1.CloneFileChunk)
						cp.Eof = false
						s[i] = &osmiav1.CloneResponse{Part: &osmiav1.CloneResponse_FileChunk{FileChunk: cp}}
						break
					}
				}
				return s
			},
			wantSubstr: "incomplete",
		},
		{
			name: "wal_lsn_order_mismatch",
			mutate: func(s []*osmiav1.CloneResponse) []*osmiav1.CloneResponse {
				for i, r := range s {
					if wc := r.GetWalChunk(); wc != nil {
						cp := proto.Clone(wc).(*osmiav1.CloneWalChunk)
						cp.Lsn += 5
						s[i] = &osmiav1.CloneResponse{Part: &osmiav1.CloneResponse_WalChunk{WalChunk: cp}}
						break
					}
				}
				return s
			},
			wantSubstr: "LSN",
		},
		{
			name: "cut_lsn_mismatch",
			mutate: func(s []*osmiav1.CloneResponse) []*osmiav1.CloneResponse {
				last := len(s) - 1
				cp := proto.Clone(s[last].GetComplete()).(*osmiav1.CloneComplete)
				cp.CutLsns["meta"]++
				s[last] = &osmiav1.CloneResponse{Part: &osmiav1.CloneResponse_Complete{Complete: cp}}
				return s
			},
			wantSubstr: "cut LSN",
		},
		{
			name: "frame_after_complete",
			mutate: func(s []*osmiav1.CloneResponse) []*osmiav1.CloneResponse {
				return append(s, &osmiav1.CloneResponse{Part: &osmiav1.CloneResponse_Header{Header: &osmiav1.CloneHeader{FormatVersion: 1, ShardIds: []string{"meta", "global"}}}})
			},
			wantSubstr: "after CloneComplete",
		},
		{
			name: "premature_eof_before_complete",
			mutate: func(s []*osmiav1.CloneResponse) []*osmiav1.CloneResponse {
				return s[:len(s)-1]
			},
			wantSubstr: "before CloneComplete",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := vfs.NewMem()
			if err := mem.Mkdir("/parent"); err != nil {
				t.Fatal(err)
			}
			mutated := tc.mutate(cloneStream(valid))
			_, err := CloneRemote(t.Context(), CloneRemoteOptions{
				FS:      mem,
				DataDir: "/parent/dst",
				Clock:   clk,
				Stream: func(_ context.Context, onResp func(*osmiav1.CloneResponse) error) error {
					for _, r := range mutated {
						if err := onResp(r); err != nil {
							return err
						}
					}
					return nil
				},
			})
			if err == nil || !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("%s err = %v, want substring %q", tc.name, err, tc.wantSubstr)
			}
			entries, lerr := mem.List("/parent")
			if lerr != nil {
				t.Fatal(lerr)
			}
			if len(entries) != 0 {
				t.Fatalf("%s left entries in /parent: %v", tc.name, entries)
			}
		})
	}

	// Durability faults on staged file Sync, staged dir SyncDir, and parent SyncDir.
	for _, tc := range []struct {
		name string
		wrap func(parent string, hit *bool) vfs.FS
	}{
		{
			name: "staged_file_sync_fault",
			wrap: func(_ string, hit *bool) vfs.FS {
				return &vfstest.HookFS{
					Base: vfs.OS{},
					OnOpenRoot: func(base vfs.FS, dir string) (vfs.Root, error) {
						r, err := base.OpenRoot(dir)
						if err != nil {
							return nil, err
						}
						if !strings.Contains(dir, ".osmia-clone-") {
							return r, nil
						}
						return &syncFaultRoot{
							Root: r,
							onCreate: func(name string, f vfs.File) vfs.File {
								if !strings.Contains(filepath.ToSlash(name), "shards/meta/") {
									return f
								}
								return &vfstest.HookFile{
									Base: f,
									OnSync: func(base vfs.File) error {
										if !*hit {
											*hit = true
											return errors.New("injected clone file sync fault")
										}
										return base.Sync()
									},
								}
							},
						}, nil
					},
				}
			},
		},
		{
			name: "staged_dir_syncdir_fault",
			wrap: func(_ string, hit *bool) vfs.FS {
				return &vfstest.HookFS{
					Base: vfs.OS{},
					OnOpenRoot: func(base vfs.FS, dir string) (vfs.Root, error) {
						r, err := base.OpenRoot(dir)
						if err != nil {
							return nil, err
						}
						if !strings.Contains(dir, ".osmia-clone-") {
							return r, nil
						}
						return &syncFaultRoot{
							Root: r,
							onSyncDir: func(name string) error {
								if !*hit && filepath.ToSlash(filepath.Clean(name)) == "shards" {
									*hit = true
									return errors.New("injected clone dir sync fault")
								}
								return r.SyncDir(name)
							},
						}, nil
					},
				}
			},
		},
		{
			name: "parent_syncdir_fault",
			wrap: func(parent string, hit *bool) vfs.FS {
				return &vfstest.HookFS{
					Base: vfs.OS{},
					OnOpenDir: func(base vfs.FS, dir string) (vfs.Dir, error) {
						d, err := base.OpenDir(dir)
						if err != nil {
							return nil, err
						}
						if filepath.Clean(dir) != filepath.Clean(parent) {
							return d, nil
						}
						return &vfstest.HookDir{
							Base: d,
							OnSync: func(base vfs.Dir) error {
								if !*hit {
									*hit = true
									return errors.New("injected parent sync fault")
								}
								return base.Sync()
							},
						}, nil
					},
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := t.TempDir()
			hit := false
			faulted := tc.wrap(parent, &hit)
			dst := filepath.Join(parent, "cloned")
			_, err := CloneRemote(t.Context(), CloneRemoteOptions{
				FS:      faulted,
				DataDir: dst,
				Clock:   clk,
				Stream: func(_ context.Context, onResp func(*osmiav1.CloneResponse) error) error {
					for _, r := range valid {
						if err := onResp(r); err != nil {
							return err
						}
					}
					return nil
				},
			})
			if err == nil {
				t.Fatalf("%s unexpectedly succeeded", tc.name)
			}
			if !hit {
				t.Fatalf("%s fault was never triggered", tc.name)
			}
			entries, rerr := os.ReadDir(parent)
			if rerr != nil {
				t.Fatal(rerr)
			}
			if len(entries) != 0 {
				t.Fatalf("%s left entries in %s: %v", tc.name, parent, entries)
			}
		})
	}
}

type syncFaultRoot struct {
	vfs.Root
	onCreate  func(name string, f vfs.File) vfs.File
	onSyncDir func(name string) error
}

func (r *syncFaultRoot) Create(name string) (vfs.File, error) {
	f, err := r.Root.Create(name)
	if err != nil {
		return nil, err
	}
	if r.onCreate != nil {
		return r.onCreate(name, f), nil
	}
	return f, nil
}

func (r *syncFaultRoot) SyncDir(name string) error {
	if r.onSyncDir != nil {
		return r.onSyncDir(name)
	}
	return r.Root.SyncDir(name)
}
