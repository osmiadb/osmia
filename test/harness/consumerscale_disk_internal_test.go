package harness

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDirDiskBytes(t *testing.T) {
	t.Run("empty directory", func(t *testing.T) {
		total, data, manifest, err := dirDiskBytes(t.TempDir())
		if err != nil {
			t.Fatalf("dirDiskBytes: %v", err)
		}
		if total != 0 || data != 0 || manifest != 0 {
			t.Fatalf("got total=%d data=%d manifest=%d, want 0, 0, 0", total, data, manifest)
		}
	})

	t.Run("nested shard layout splits manifest suffix from other files", func(t *testing.T) {
		root := t.TempDir()
		files := []struct {
			rel      string
			size     int
			manifest bool
		}{
			{"uptime", 12, false},
			{"token-usage", 19, false},
			{"shards/shard_0/kv/00000000000000000001.manifest", 311, true},
			{"shards/shard_3/kv/00000000000000000002.manifest", 319, true},
			{"shards/shard_3/kv/00000000000000000002.manifest.tmp", 73, false},
			{"shards/shard_3/kv/00000000000000000002.manifest.bak", 41, false},
			{"shards/shard_3/kv/a.data", 1498, false},
			{"shards/shard_3/kv/a.value", 512, false},
			{"shards/shard_3/stream/a.seg", 914, false},
			{"shards/shard_3/wal/a.wal", 256, false},
		}
		var wantData, wantManifest int64
		for _, f := range files {
			full := filepath.Join(root, filepath.FromSlash(f.rel))
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatalf("mkdir %s: %v", full, err)
			}
			if err := os.WriteFile(full, make([]byte, f.size), 0o644); err != nil {
				t.Fatalf("write %s: %v", full, err)
			}
			if f.manifest {
				wantManifest += int64(f.size)
			} else {
				wantData += int64(f.size)
			}
		}
		total, data, manifest, err := dirDiskBytes(root)
		if err != nil {
			t.Fatalf("dirDiskBytes: %v", err)
		}
		if data != wantData || manifest != wantManifest || total != wantData+wantManifest {
			t.Fatalf("got total=%d data=%d manifest=%d, want total=%d data=%d manifest=%d", total, data, manifest, wantData+wantManifest, wantData, wantManifest)
		}
	})

	t.Run("missing directory returns error", func(t *testing.T) {
		total, data, manifest, err := dirDiskBytes(filepath.Join(t.TempDir(), "does-not-exist"))
		if err == nil {
			t.Fatal("dirDiskBytes succeeded for missing directory, want error")
		}
		if total != 0 || data != 0 || manifest != 0 {
			t.Fatalf("got total=%d data=%d manifest=%d on error, want 0, 0, 0", total, data, manifest)
		}
	})
}
