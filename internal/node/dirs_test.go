package node

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
)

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
	cl, err := commitlog.Open(vfs.OS{}, filepath.Join(dir, WALDir), commitlog.Options{})
	if err != nil {
		t.Fatalf("open commitlog: %v", err)
	}
	sl, err := cl.Shard(phantomShard)
	if err != nil {
		_ = cl.Close()
		t.Fatalf("open phantom shard log: %v", err)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: time.Date(2026, 12, 23, 21, 0, 0, 0, time.UTC),
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("phantom"), Value: []byte("v")}},
	})
	if err != nil {
		_ = sl.Close()
		_ = cl.Close()
		t.Fatal(err)
	}
	ticket, err := sl.Append(t.Context(), data)
	if err != nil {
		_ = sl.Close()
		_ = cl.Close()
		t.Fatalf("append phantom entry: %v", err)
	}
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
