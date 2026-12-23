package backup

import (
	"crypto/sha256"
	"errors"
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

func cloneArchiveIntoMem(tb testing.TB, src map[string][]byte) *objstore.Mem {
	tb.Helper()
	ctx := tb.Context()
	store := objstore.NewMem()
	for k, v := range src {
		key, err := backupfmt.ParseObjectKey(k)
		if err != nil {
			tb.Fatal(err)
		}
		if err := store.Put(ctx, key, v); err != nil {
			tb.Fatal(err)
		}
	}
	return store
}

func snapshotMemStore(tb testing.TB, s *objstore.Mem) map[string][]byte {
	tb.Helper()
	ctx := tb.Context()
	objs, err := s.List(ctx, "")
	if err != nil {
		tb.Fatal(err)
	}
	out := make(map[string][]byte, len(objs))
	for _, o := range objs {
		b, err := s.Get(ctx, o.Key)
		if err != nil {
			tb.Fatal(err)
		}
		out[o.Key.String()] = b
	}
	return out
}

// FuzzRestoreArchive exercises OpenSnapshotReader and Restore on mutated
// manifest.pb payloads, traversal/absolute paths, valid multi-shard restores,
// escaping symlinks on wrapped VFS, LSN gaps, CRC flips, and mixed
// DatabaseIDs, ensuring no panic, no path escape, and no leftover staging
// directories on error.
func FuzzRestoreArchive(f *testing.F) {
	f.Add([]byte("kv/../../escape"), uint8(0), uint8(0))
	f.Add([]byte("/etc/passwd"), uint8(1), uint8(0))
	f.Add([]byte("kv/sub\\..\\escape"), uint8(2), uint8(1))
	f.Add([]byte("kv/MANIFEST-000001"), uint8(3), uint8(2))
	f.Add([]byte("streams/../kv/bad"), uint8(4), uint8(3))
	f.Add([]byte("link/escaped"), uint8(5), uint8(0))
	f.Add([]byte("raw-garbage"), uint8(6), uint8(4))

	db1, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000101")
	if err != nil {
		f.Fatal(err)
	}
	db2, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000102")
	if err != nil {
		f.Fatal(err)
	}
	tBase := backupfmt.UnixNanos(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	t1 := tBase + backupfmt.UnixNanos(2*time.Second)
	tSafe := tBase + backupfmt.UnixNanos(10*time.Second)
	sm := makeShardMap(2, 1)

	s1 := objstore.NewMem()
	populateArchive(f, s1, db1, sm, nil, nil, tBase, tSafe)
	validDB1 := snapshotMemStore(f, s1)

	s2 := objstore.NewMem()
	populateArchive(f, s2, db2, makeShardMap(1, 1), map[ids.ShardID][]logentry.Mutation{
		shardmap.GlobalID:       {logentry.TablePut{Key: []byte{0x01, 'g'}, Value: []byte("2")}},
		shardmap.DataShardID(1): {logentry.TablePut{Key: []byte{0x01, 'd'}, Value: []byte("2")}},
	}, nil, t1, tSafe)
	validDB2 := snapshotMemStore(f, s2)
	// Remap db2's meta manifest to generation 1 so it does not overwrite db1's.
	for k, b := range validDB2 {
		if strings.HasSuffix(k, "/bases/00000000000000000001-0000000000/manifest.pb") {
			sid := ids.ShardID(strings.Split(k, "/")[1])
			hdr, payload, derr := backupfmt.DecodeEnvelope(b)
			if derr != nil {
				f.Fatal(derr)
			}
			bm, derr := backupfmt.DecodeBaseManifest(payload)
			if derr != nil {
				f.Fatal(derr)
			}
			bm.Generation = 1
			mp, derr := backupfmt.EncodeBaseManifest(bm)
			if derr != nil {
				f.Fatal(derr)
			}
			env, derr := backupfmt.EncodeEnvelope(hdr.DatabaseID, mp)
			if derr != nil {
				f.Fatal(derr)
			}
			nk, derr := backupfmt.BaseManifestKey(sid, bm.CheckpointLSN, 1)
			if derr != nil {
				f.Fatal(derr)
			}
			delete(validDB2, k)
			validDB2[nk.String()] = env
		}
	}

	sGap := objstore.NewMem()
	gapWAL := map[ids.ShardID][]synthWALEntry{
		shardmap.MetaID: {{
			meta:  backupfmt.WalEntryMeta{LSN: 5, Time: tBase + 1},
			entry: logentry.Entry{LSN: 5, LeaderTime: time.Unix(0, int64(tBase+1)).UTC()},
		}},
	}
	populateArchive(f, sGap, db1, sm, nil, gapWAL, tBase, tSafe)
	gappedDB1 := snapshotMemStore(f, sGap)

	mKey, err := backupfmt.BaseManifestKey(shardmap.MetaID, 1, 0)
	if err != nil {
		f.Fatal(err)
	}
	idBytes := db1.Bytes()
	baseData := []byte("stub")
	sum := sha256.Sum256(baseData)
	crc := crc32.Checksum(baseData, crc32cTable)
	otherWMKey, err := backupfmt.WatermarksKey(mustParseWriter(f, "other"))
	if err != nil {
		f.Fatal(err)
	}

	f.Fuzz(func(t *testing.T, rawPath []byte, mode, flip uint8) {
		ctx := t.Context()
		if mode%7 == 5 {
			// Confined-root symlink-escape fuzz path inside a staging root on OS VFS.
			stage := t.TempDir()
			outside := t.TempDir()
			if err := os.Symlink(outside, filepath.Join(stage, "link")); err != nil {
				t.Fatal(err)
			}
			root, err := vfs.OpenRoot(wrapRestoreTestFS(t, vfs.OS{}), stage)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if cerr := root.Close(); cerr != nil {
					t.Fatal(cerr)
				}
			}()
			_ = writeConfinedFile(root, "link/"+string(rawPath), rawPath)
			_ = writeConfinedFile(root, string(rawPath), rawPath)
			outEntries, err := os.ReadDir(outside)
			if err != nil {
				t.Fatal(err)
			}
			if len(outEntries) > 0 {
				t.Fatalf("writeConfinedFile escaped symlink target: %v", outEntries)
			}
			return
		}

		store := cloneArchiveIntoMem(t, validDB1)
		switch mode % 7 {
		case 0:
			// Complete valid archive with mutated manifest.pb file path.
			msg := &internalv1.BaseManifest{
				ManifestVersion: backupfmt.ManifestVersion,
				DatabaseId:      idBytes[:],
				ShardId:         string(shardmap.MetaID),
				CheckpointLsn:   1,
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
			orig, gerr := store.Get(ctx, mKey)
			if gerr != nil {
				return
			}
			if len(orig) > 0 {
				orig[int(flip)%len(orig)] ^= flip | 1
			}
			if perr := store.Put(ctx, mKey, orig); perr != nil {
				return
			}
		case 2:
			// Complete valid db1 archive combined with valid db2 objects so
			// MixedDatabaseIDsError is genuinely reached.
			for k, v := range validDB2 {
				if k == backupfmt.MarkerKey().String() {
					continue
				}
				dstKey, perr := backupfmt.ParseObjectKey(k)
				if perr != nil {
					t.Fatal(perr)
				}
				if strings.HasPrefix(k, "watermarks/") {
					dstKey = otherWMKey
				}
				if perr := store.Put(ctx, dstKey, v); perr != nil {
					return
				}
			}
		case 3:
			// Complete archive with LSN gap in Meta WAL.
			store = cloneArchiveIntoMem(t, gappedDB1)
		case 4:
			// Complete valid multi-shard archive: genuinely reaches
			// createStagingDir, vfs.OpenRoot, and writeConfinedFile.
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
		if mode%7 == 2 {
			if _, ok := errors.AsType[*MixedDatabaseIDsError](rerr); !ok {
				t.Fatalf("case 2 err = %v, want *MixedDatabaseIDsError", rerr)
			}
		}
		if mode%7 == 4 && rerr != nil {
			t.Fatalf("case 4 valid archive restore failed: %v", rerr)
		}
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

func mustParseWriter(tb testing.TB, s string) backupfmt.WriterID {
	tb.Helper()
	w, err := backupfmt.ParseWriterID(s)
	if err != nil {
		tb.Fatal(err)
	}
	return w
}
