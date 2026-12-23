package backup

import (
	"crypto/sha256"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"google.golang.org/protobuf/proto"
)

// FuzzRestoreArchive exercises OpenSnapshotReader and Restore on mutated
// manifest.pb payloads, traversal/absolute paths, escaping symlinks on wrapped
// VFS, LSN gaps, CRC flips, and mixed DatabaseIDs, ensuring no panic, no path
// escape, and no leftover staging directories on error.
func FuzzRestoreArchive(f *testing.F) {
	f.Add([]byte("kv/../../escape"), uint8(0), uint8(0))
	f.Add([]byte("/etc/passwd"), uint8(1), uint8(0))
	f.Add([]byte("kv/sub\\..\\escape"), uint8(2), uint8(1))
	f.Add([]byte("kv/MANIFEST-000001"), uint8(3), uint8(2))
	f.Add([]byte("streams/../kv/bad"), uint8(4), uint8(3))

	db1, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000101")
	if err != nil {
		f.Fatal(err)
	}
	db2, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000102")
	if err != nil {
		f.Fatal(err)
	}
	tBase := backupfmt.UnixNanos(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tSafe := tBase + backupfmt.UnixNanos(10*time.Second)

	f.Fuzz(func(t *testing.T, rawPath []byte, mode, flip uint8) {
		ctx := t.Context()
		store := objstore.NewMem()
		sm := makeShardMap(1, 1)
		baseData := []byte("stub")
		sum := sha256.Sum256(baseData)
		crc := crc32.Checksum(baseData, crc32cTable)
		mKey, err := backupfmt.BaseManifestKey(shardmap.MetaID, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		idBytes := db1.Bytes()

		switch mode % 5 {
		case 0:
			// Mutated manifest.pb with fuzzed path bytes (traversal / absolute / backslash).
			msg := &internalv1.BaseManifest{
				ManifestVersion: backupfmt.ManifestVersion,
				DatabaseId:      idBytes[:],
				ShardId:         string(shardmap.MetaID),
				CutTimeUnixNano: int64(tBase),
				Files: []*internalv1.BaseFile{{
					Path:   string(rawPath),
					Sha256: sum[:],
					Size:   uint64(len(baseData)),
					Crc32C: crc,
				}},
			}
			payload, merr := proto.Marshal(msg)
			if merr != nil {
				return
			}
			env, eerr := backupfmt.EncodeEnvelope(db1, payload)
			if eerr != nil {
				return
			}
			if perr := store.Put(ctx, mKey, env); perr != nil {
				return
			}
		case 1:
			// Flip bytes in a valid encoded manifest envelope.
			payload, perr := backupfmt.EncodeBaseManifest(backupfmt.BaseManifest{
				Version: backupfmt.ManifestVersion, DatabaseID: db1, ShardID: shardmap.MetaID, CutTime: tBase,
			})
			if perr != nil {
				return
			}
			env, eerr := backupfmt.EncodeEnvelope(db1, payload)
			if eerr != nil {
				return
			}
			if len(env) > 0 {
				env[int(flip)%len(env)] ^= flip | 1
			}
			if perr := store.Put(ctx, mKey, env); perr != nil {
				return
			}
		case 2:
			// Mixed DatabaseID across manifest and marker.
			id2Bytes := db2.Bytes()
			mk, _ := backupfmt.EncodeMarker(backupfmt.Marker{DatabaseID: db2, CreatedAt: tBase})
			mkEnv, _ := backupfmt.EncodeEnvelope(db2, mk)
			_ = store.Put(ctx, backupfmt.MarkerKey(), mkEnv)
			payload, _ := proto.Marshal(&internalv1.BaseManifest{
				ManifestVersion: backupfmt.ManifestVersion, DatabaseId: id2Bytes[:], ShardId: string(shardmap.MetaID), CutTimeUnixNano: int64(tBase),
			})
			env, _ := backupfmt.EncodeEnvelope(db1, payload)
			_ = store.Put(ctx, mKey, env)
		case 3:
			// LSN gap in WAL.
			wal := map[ids.ShardID][]synthWALEntry{
				shardmap.MetaID: {{
					meta:  backupfmt.WalEntryMeta{LSN: 5, Time: tBase + 1},
					entry: logentry.Entry{LSN: 5, LeaderTime: time.Unix(0, int64(tBase+1)).UTC()},
				}},
			}
			populateArchive(t, store, db1, sm, nil, wal, tBase, tSafe)
		default:
			// Raw mutated bytes fed directly to manifest object.
			if perr := store.Put(ctx, mKey, rawPath); perr != nil {
				return
			}
		}

		parent := t.TempDir()
		outside := t.TempDir()
		if err := os.Symlink(outside, filepath.Join(parent, "escape")); err != nil {
			t.Fatal(err)
		}
		fsys := wrapRestoreTestFS(t, vfs.OS{})
		dst := filepath.Join(parent, "restored")
		_, rerr := Restore(ctx, RestoreOptions{
			FS:      fsys,
			Store:   store,
			DataDir: dst,
		})
		if rerr != nil {
			entries, err := os.ReadDir(parent)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				if strings.HasPrefix(e.Name(), ".osmia-restore-") {
					t.Fatalf("leftover staging directory %s after failed restore", e.Name())
				}
			}
		}
		outEntries, err := os.ReadDir(outside)
		if err != nil {
			t.Fatal(err)
		}
		if len(outEntries) > 0 {
			t.Fatalf("restore escaped symlink target: %v", outEntries)
		}
	})
}
