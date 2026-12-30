package check

import (
	"bytes"
	"encoding/binary"
	"io/fs"
	"path/filepath"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/test/harness/history"
)

func snapshotDir(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, rerr := filepath.Rel(dir, path)
		if rerr != nil {
			return rerr
		}
		data, rerr := vfs.ReadFile(vfs.OS{}, path)
		if rerr != nil {
			return rerr
		}
		out[rel] = data
		return nil
	})
	if err != nil {
		t.Fatalf("snapshotDir(%s): %v", dir, err)
	}
	return out
}

func assertDirUnchanged(t *testing.T, label string, before, after map[string][]byte) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("%s changed file count: before=%d after=%d", label, len(before), len(after))
	}
	for k, bv := range before {
		av, ok := after[k]
		if !ok {
			t.Fatalf("%s deleted file %s", label, k)
		}
		if !bytes.Equal(bv, av) {
			t.Fatalf("%s modified file %s", label, k)
		}
	}
}

func TestInspectModeOpensLeaveBytesUnchanged(t *testing.T) {
	root := t.TempDir()

	// Prepare a State Machine directory with live data and a range deletion.
	smDir := filepath.Join(root, "sm")
	m, err := statemachine.Open(vfs.OS{}, smDir, statemachine.Options{
		Tables: kv.Options{Clock: clock.Real{}},
	})
	if err != nil {
		t.Fatalf("statemachine.Open: %v", err)
	}
	e := logentry.Entry{
		LSN:        1,
		LeaderTime: ids.StampOf(time.Unix(1, 0)),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: []byte{0x01, 'a'}, Value: []byte("one")},
			logentry.TablePut{Key: []byte{0x01, 'b'}, Value: []byte("two")},
			logentry.TableDeleteRange{Lower: []byte{0x01, 'a'}, Upper: []byte{0x01, 'b'}},
		},
	}
	raw, err := logentry.EncodeEntry(e)
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	if err := m.Apply(1, raw); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close SM: %v", err)
	}
	smBefore := snapshotDir(t, smDir)
	im, err := OpenMachine(vfs.OS{}, smDir, nil)
	if err != nil {
		t.Fatalf("OpenMachine: %v", err)
	}
	if err := im.Close(); err != nil {
		t.Fatalf("Close InspectMode SM: %v", err)
	}
	assertDirUnchanged(t, "OpenMachine", smBefore, snapshotDir(t, smDir))

	// Prepare a RefKV directory with a valid 32-byte root.
	refDir := filepath.Join(root, "ref_kv")
	store, err := kv.Open(vfs.OS{}, refDir, kv.Options{Clock: clock.Real{}, Group: keyspace.Group})
	if err != nil {
		t.Fatalf("kv.Open ref_kv: %v", err)
	}
	var b kv.Batch
	var rootRec [refKVRootBytes]byte
	binary.BigEndian.PutUint64(rootRec[8:], 1)
	b.SetApplied(rootRec[:])
	if err := store.Write(&b); err != nil {
		t.Fatalf("Write ref_kv: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close ref_kv: %v", err)
	}
	refBefore := snapshotDir(t, refDir)
	if _, _, err := CheckRefKV(refDir, history.Model{}, 1); err != nil {
		t.Fatalf("CheckRefKV: %v", err)
	}
	assertDirUnchanged(t, "CheckRefKV", refBefore, snapshotDir(t, refDir))
}
