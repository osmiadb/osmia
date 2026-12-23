package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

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
		if c.ActiveStreams() != 0 || len(h.floors) != 0 {
			t.Fatalf("after causality fail active=%d floors=%v, want 0", c.ActiveStreams(), h.floors)
		}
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
