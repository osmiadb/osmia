package statemachine

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io/fs"
	"path"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// cpartPath returns the path of the .cpart file of the hash h of a Machine
// in the directory "state".
func cpartPath(h [32]byte) string {
	return path.Join("state", columnarDir, hex.EncodeToString(h[:])+".cpart")
}

// onDisk reports whether fsys holds the file name.
func onDisk(t *testing.T, fsys vfs.FS, name string) bool {
	t.Helper()
	_, err := fsys.Stat(name)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return err == nil
}

// TestAFailedWriteOfAnInstallHoldsNoFile builds a rewrite of a file, and
// makes the write of its install fail: the install retires no file, and
// keeps no hold of the files of the Store, so the file leaves the disk as
// soon as the Store retires it.
func TestAFailedWriteOfAnInstallHoldsNoFile(t *testing.T) {
	disk := vfs.NewMem()
	it := openItMachine(t, disk)
	for i := range uint64(8) {
		it.apply(itInsert(t, string(rune('a'+i)), i+1, int64(i))...)
	}
	it.seal(8)
	it.apply(itInsert(t, "a", 1, 100)...)
	parts := it.m.ColumnarParts()
	if len(parts) != 1 {
		t.Fatalf("the seal made the files %v, want one", parts)
	}
	old := parts[0].Hash
	v, err := it.m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	b, err := v.BuildRewrite(itTable, itType, old, []columnar.Column{{ID: 1, Kind: colpart.KindInt64}}, func(r *columnar.Row, _, value []byte) (bool, error) {
		r.KVBytes = uint32(len(value))
		r.Values = append(r.Values[:0], columnar.Value{Int64: int64(binary.BigEndian.Uint64(value[len(value)-8:]))})
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	in, err := it.m.prepareInstall(b)
	if err != nil {
		t.Fatal(err)
	}
	if err := it.m.tables.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := in.commit(); !errors.Is(err, kv.ErrClosed) {
		t.Fatalf("the commit of the install on a closed layer = %v, want kv.ErrClosed", err)
	}
	if _, ok := it.m.col.store.Part(old); !ok {
		t.Fatal("the install retired the old file, while the write of its batch failed")
	}
	if err := v.Close(); err != nil && !errors.Is(err, kv.ErrClosed) {
		t.Fatal(err)
	}
	if err := it.m.col.store.Install(itTable, nil, [][32]byte{old}); err != nil {
		t.Fatal(err)
	}
	if onDisk(t, disk, cpartPath(old)) {
		t.Error("the old file stays on the disk after the Store retired it: the failed install kept a hold of it")
	}
	if err := it.m.Close(); !errors.Is(err, kv.ErrClosed) {
		t.Errorf("Close after the layer closed = %v, want kv.ErrClosed", err)
	}
}

// TestASecondCloseOfAViewKeepsTheHoldOfAnother opens two Views of one state
// and closes one twice: the second Close returns nil and releases nothing,
// so the other View still holds its LSN, and an install of a snapshot still
// waits for it.
func TestASecondCloseOfAViewKeepsTheHoldOfAnother(t *testing.T) {
	it := newItMachine(t)
	v1, err := it.m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	v2, err := it.m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	if v1.pin != v2.pin {
		t.Fatalf("the Views hold the LSNs %d and %d, want one LSN", v1.pin, v2.pin)
	}
	if err := v1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := v1.Close(); err != nil {
		t.Errorf("the second Close of a View = %v, want nil", err)
	}
	views := it.m.views
	views.mu.Lock()
	held := views.pins[v2.pin]
	views.mu.Unlock()
	if held != 1 || !views.openViews() {
		t.Errorf("after the second Close of a View the other View holds its LSN %d times, want once", held)
	}
	if err := v2.Close(); err != nil {
		t.Fatal(err)
	}
	if views.openViews() {
		t.Error("a View stays open after each View closed")
	}
}
