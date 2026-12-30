package node

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func copyDirTree(t *testing.T, src, dst string) {
	t.Helper()
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range entries {
		s := filepath.Join(src, ent.Name())
		d := filepath.Join(dst, ent.Name())
		if ent.IsDir() {
			copyDirTree(t, s, d)
			continue
		}
		data, err := os.ReadFile(s)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(d, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCrashDuringInitialBootstrap(t *testing.T) {
	all := AllShardIDs()
	prefixes := []struct {
		name string
		ids  []ids.ShardID
	}{
		{name: "empty", ids: nil},
		{name: "meta_only", ids: all[:1]},
		{name: "meta_global", ids: all[:2]},
		{name: "meta_global_shard1", ids: all[:3]},
		{name: "meta_global_shard1_shard2", ids: all[:4]},
		{name: "all_except_last", ids: all[:len(all)-1]},
	}

	for _, tc := range prefixes {
		t.Run(tc.name, func(t *testing.T) {
			h, _, codes := testHalter()
			dir := filepath.Join(t.TempDir(), "data")
			shardsRoot := filepath.Join(dir, ShardsDir)
			if err := os.MkdirAll(shardsRoot, 0o755); err != nil {
				t.Fatal(err)
			}
			for _, id := range tc.ids {
				if err := os.Mkdir(filepath.Join(shardsRoot, string(id)), 0o755); err != nil {
					t.Fatal(err)
				}
			}

			for restart := range 2 {
				n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
				if err != nil {
					t.Fatalf("restart %d open: %v", restart+1, err)
				}
				if _, err := n.Lead(t.Context()); err != nil {
					_ = n.Close(context.Background(), false)
					t.Fatalf("restart %d lead: %v", restart+1, err)
				}
				if err := n.Close(t.Context(), true); err != nil {
					t.Fatalf("restart %d close: %v", restart+1, err)
				}
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
	}

	t.Run("empty_initialized_meta_statemachine_before_lead", func(t *testing.T) {
		h, _, codes := testHalter()
		dir := filepath.Join(t.TempDir(), "data")
		n0, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("initial open: %v", err)
		}
		if err := n0.Close(t.Context(), false); err != nil {
			t.Fatalf("initial close: %v", err)
		}
		// Simulate a crash before Lead wrote any WAL entry or 0x17 shard_map:
		// keep only shards/meta (with its empty state machine directory).
		if err := os.RemoveAll(filepath.Join(dir, WALDir)); err != nil {
			t.Fatal(err)
		}
		for _, id := range all[1:] {
			if err := os.RemoveAll(ShardDir(dir, id)); err != nil {
				t.Fatal(err)
			}
		}
		for restart := range 2 {
			n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
			if err != nil {
				t.Fatalf("restart %d open: %v", restart+1, err)
			}
			if _, err := n.Lead(t.Context()); err != nil {
				_ = n.Close(context.Background(), false)
				t.Fatalf("restart %d lead: %v", restart+1, err)
			}
			if err := n.Close(t.Context(), true); err != nil {
				t.Fatalf("restart %d close: %v", restart+1, err)
			}
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
}

func TestMissingMetaOrGlobalAfterBootstrapReturnsCorrupted(t *testing.T) {
	openLeadClose := func(t *testing.T) (string, func() []int) {
		t.Helper()
		h, _, codes := testHalter()
		dir := filepath.Join(t.TempDir(), "data")
		n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		if _, err := n.Lead(t.Context()); err != nil {
			_ = n.Close(context.Background(), false)
			t.Fatalf("lead: %v", err)
		}
		if err := n.Close(t.Context(), true); err != nil {
			t.Fatalf("close: %v", err)
		}
		return dir, func() []int { return *codes }
	}

	for _, tc := range []struct {
		name      string
		removeID  ids.ShardID
		removeWAL bool
	}{
		{name: "missing_meta", removeID: "meta"},
		{name: "missing_global", removeID: "global"},
		{name: "missing_global_without_wal", removeID: "global", removeWAL: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, codes := testHalter()
			dir, origCodes := openLeadClose(t)
			if tc.removeWAL {
				if err := os.RemoveAll(filepath.Join(dir, WALDir)); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.RemoveAll(ShardDir(dir, tc.removeID)); err != nil {
				t.Fatal(err)
			}
			_, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Open with %s = %v, want ErrDataCorrupted", tc.name, err)
			}
			if len(origCodes()) != 0 || len(*codes) != 0 {
				t.Errorf("unexpected exit codes: orig=%v reopen=%v", origCodes(), *codes)
			}
		})
	}
}

func TestCommitLogHeaderUnknownShardRejected(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	n1, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node 1: %v", err)
	}
	if _, err := n1.Lead(t.Context()); err != nil {
		_ = n1.Close(context.Background(), false)
		t.Fatalf("lead node 1: %v", err)
	}
	if err := n1.Close(t.Context(), true); err != nil {
		t.Fatalf("close node 1: %v", err)
	}

	// Add shard_99 to the CommitLog while leaving it absent from both
	// <dataDir>/shards and Meta's 0x17 shard_map.
	const phantomShard = ids.ShardID("shard_99")
	cl, err := commitlog.Open(vfs.OS{}, filepath.Join(dir, WALDir), commitlog.Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatalf("open commitlog: %v", err)
	}
	sl, err := cl.Shard(phantomShard)
	if err != nil {
		_ = cl.Close()
		t.Fatalf("open phantom shard log: %v", err)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: ids.StampOf(time.Date(2026, 12, 23, 21, 0, 0, 0, time.UTC)),
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("phantom"), Value: []byte("v")}},
	})
	if err != nil {
		_ = sl.Close()
		_ = cl.Close()
		t.Fatal(err)
	}
	ticket := journaltest.MustAppend(t, t.Context(), sl, data)
	if err := sl.WaitCommitted(t.Context(), ticket); err != nil {
		_ = sl.Close()
		_ = cl.Close()
		t.Fatalf("wait phantom entry: %v", err)
	}
	if err := sl.Close(); err != nil {
		_ = cl.Close()
		t.Fatalf("close phantom shard log: %v", err)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("close commitlog: %v", err)
	}
	if _, err := os.Stat(ShardDir(dir, phantomShard)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("phantom shard dir unexpectedly exists: stat err = %v", err)
	}

	n2, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node 2: %v", err)
	}
	defer func() {
		if err := n2.Close(context.Background(), false); err != nil {
			t.Errorf("close node 2: %v", err)
		}
	}()
	if _, err := n2.Lead(t.Context()); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Lead with unknown CommitLog shard %q = %v, want ErrDataCorrupted", phantomShard, err)
	}
	if len(*codes) != 0 {
		t.Errorf("unexpected exit codes: %v", *codes)
	}
}

func TestCrashDuringInitialBootstrapWithWAL(t *testing.T) {
	all := AllShardIDs()
	srcDir := filepath.Join(t.TempDir(), "src")
	h0, _, codes0 := testHalter()
	n0, err := Open(withExecutor(t, Options{
		FS:               vfs.OS{},
		Dir:              srcDir,
		Clock:            clock.Real{},
		Stop:             h0.Stop,
		CheckpointAmount: 1 << 30,
	}))
	if err != nil {
		t.Fatalf("open seed node: %v", err)
	}
	lead0, err := n0.Lead(t.Context())
	if err != nil {
		_ = n0.Close(context.Background(), false)
		t.Fatalf("lead seed node: %v", err)
	}
	if _, _, err := lead0.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "CREATE TABLE wal_boot (id INT64, PRIMARY KEY (id))"},
	}, nil, nil); err != nil {
		_ = n0.Close(context.Background(), false)
		t.Fatalf("seed DDL: %v", err)
	}
	if _, err := executeTx(lead0, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "INSERT INTO wal_boot (id) VALUES (42)"},
	}, nil, nil); err != nil {
		_ = n0.Close(context.Background(), false)
		t.Fatalf("seed INSERT: %v", err)
	}
	if err := n0.Close(t.Context(), false); err != nil {
		t.Fatalf("close seed node: %v", err)
	}
	if len(*codes0) != 0 {
		t.Fatalf("unexpected seed exit codes: %v", *codes0)
	}

	for k := range len(all) + 1 {
		t.Run(fmt.Sprintf("prefix_%d", k), func(t *testing.T) {
			h, _, codes := testHalter()
			dir := filepath.Join(t.TempDir(), "data")
			copyDirTree(t, filepath.Join(srcDir, WALDir), filepath.Join(dir, WALDir))
			shardsRoot := filepath.Join(dir, ShardsDir)
			if err := os.MkdirAll(shardsRoot, 0o755); err != nil {
				t.Fatal(err)
			}
			for _, id := range all[:k] {
				if err := os.Mkdir(filepath.Join(shardsRoot, string(id)), 0o755); err != nil {
					t.Fatal(err)
				}
			}

			n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
			if err != nil {
				t.Fatalf("open prefix %d: %v", k, err)
			}
			lead, err := n.Lead(t.Context())
			if err != nil {
				_ = n.Close(context.Background(), false)
				t.Fatalf("lead prefix %d: %v", k, err)
			}
			res, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
				{SQL: "SELECT id FROM wal_boot"},
			}, nil, nil)
			if err != nil {
				_ = n.Close(context.Background(), false)
				t.Fatalf("query prefix %d: %v", k, err)
			}
			if len(res) != 1 || len(res[0].Rows) != 1 || res[0].Rows[0][0].AsInt64() != 42 {
				_ = n.Close(context.Background(), false)
				t.Fatalf("prefix %d rows = %+v, want [[42]]", k, res)
			}
			if err := n.Close(t.Context(), true); err != nil {
				t.Fatalf("close prefix %d: %v", k, err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
	}
}

func TestUnreferencedShardDirReturnsCorrupted(t *testing.T) {
	for _, tc := range []struct {
		name    string
		withWAL bool
		marker  bool
	}{
		{name: "non_empty_without_wal", marker: true},
		{name: "empty_without_wal"},
		{name: "empty_with_wal", withWAL: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, codes := testHalter()
			dir := filepath.Join(t.TempDir(), "data")
			opts := Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}
			if tc.withWAL {
				seed, err := Open(withExecutor(t, opts))
				if err != nil {
					t.Fatalf("open seed node: %v", err)
				}
				if _, err := seed.Lead(t.Context()); err != nil {
					_ = seed.Close(context.Background(), false)
					t.Fatalf("lead seed node: %v", err)
				}
				if err := seed.Close(t.Context(), false); err != nil {
					t.Fatalf("close seed node: %v", err)
				}
				if err := os.RemoveAll(filepath.Join(dir, ShardsDir)); err != nil {
					t.Fatal(err)
				}
			}
			extraDir := ShardDir(dir, ids.ShardID("shard_99"))
			if err := os.MkdirAll(extraDir, 0o755); err != nil {
				t.Fatal(err)
			}
			if tc.marker {
				if err := os.WriteFile(filepath.Join(extraDir, "marker"), []byte("x"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			n, err := Open(withExecutor(t, opts))
			if err == nil {
				_ = n.Close(context.Background(), false)
			}
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Open with unreferenced shard_99 = %v, want ErrDataCorrupted", err)
			}
			if !strings.Contains(err.Error(), "contains unreferenced shard") {
				t.Fatalf("Open error = %q, want substring %q", err.Error(), "contains unreferenced shard")
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
	}
}

type syncRecordFS struct {
	vfs.FS
	synced []string
}

func (f *syncRecordFS) OpenDir(name string) (vfs.Dir, error) {
	d, err := f.FS.OpenDir(name)
	if err != nil {
		return nil, err
	}
	return &syncRecordDir{Dir: d, name: name, synced: &f.synced}, nil
}

type syncRecordDir struct {
	vfs.Dir
	name   string
	synced *[]string
}

func (d *syncRecordDir) Sync() error {
	*d.synced = append(*d.synced, d.name)
	return d.Dir.Sync()
}

func TestMakeDataDirSyncsRealParentForRelativeSpellings(t *testing.T) {
	root := t.TempDir()
	a := filepath.Join(root, "a")
	b := filepath.Join(a, "b")
	c := filepath.Join(b, "c")
	if err := os.MkdirAll(c, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(c)

	cases := []struct {
		name       string
		dir        string
		wantParent string
	}{
		{name: "dot", dir: ".", wantParent: b},
		{name: "dotdot", dir: "..", wantParent: a},
		{name: "dotdot_dotdot", dir: filepath.Join("..", ".."), wantParent: root},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &syncRecordFS{FS: vfs.OS{}}
			if err := makeDataDir(rec, tc.dir); err != nil {
				t.Fatalf("makeDataDir(%q): %v", tc.dir, err)
			}
			wantInfo, err := os.Stat(tc.wantParent)
			if err != nil {
				t.Fatalf("stat want parent %q: %v", tc.wantParent, err)
			}
			var matched bool
			for _, synced := range rec.synced {
				gotInfo, err := os.Stat(synced)
				if err != nil {
					t.Fatalf("stat synced dir %q: %v", synced, err)
				}
				if os.SameFile(wantInfo, gotInfo) {
					matched = true
					break
				}
			}
			if !matched {
				t.Fatalf("makeDataDir(%q) synced %q, want real parent %q", tc.dir, rec.synced, tc.wantParent)
			}
		})
	}
}

func TestOpenAndCreateAdminTokenRefuseUnfinishedRestoreMark(t *testing.T) {
	mem := vfs.NewMem()
	dir := "/half"
	if err := mem.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	f, err := mem.Create(filepath.Join(dir, ".osmia-restore-in-progress"))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	clk := clock.NewVirtual(clock.Real{})
	if _, err := Open(Options{
		FS:    mem,
		Dir:   dir,
		Clock: clk,
		Stop:  func(context.Context, error) error { return nil },
	}); err == nil || !strings.Contains(err.Error(), "did not finish") || !strings.Contains(err.Error(), "run it again") {
		t.Fatalf("Open on marked dir = %v, want unfinished restore message", err)
	}
	if _, err := Open(Options{
		FS:              mem,
		Dir:             dir,
		Clock:           clk,
		Stop:            func(context.Context, error) error { return nil },
		HoldForTakeover: true,
	}); err == nil || !strings.Contains(err.Error(), "did not finish") || !strings.Contains(err.Error(), "run it again") {
		t.Fatalf("Open with HoldForTakeover on marked dir = %v, want unfinished restore message", err)
	}
	if _, err := CreateAdminToken(t.Context(), mem, dir, clk); err == nil || !strings.Contains(err.Error(), "did not finish") || !strings.Contains(err.Error(), "run it again") {
		t.Fatalf("CreateAdminToken on marked dir = %v, want unfinished restore message", err)
	}
}
