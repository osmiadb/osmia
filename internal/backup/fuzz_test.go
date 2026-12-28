package backup

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

func cloneMemStore(tb testing.TB, src *objstore.Mem) *objstore.Mem {
	tb.Helper()
	dst := objstore.NewMem()
	objs, err := src.List(tb.Context(), "")
	if err != nil {
		tb.Fatal(err)
	}
	for _, o := range objs {
		data, err := src.Get(tb.Context(), o.Key)
		if err != nil {
			tb.Fatal(err)
		}
		if err := dst.Put(tb.Context(), o.Key, slices.Clone(data)); err != nil {
			tb.Fatal(err)
		}
	}
	return dst
}

func FuzzRestoreArchive(f *testing.F) {
	f.Add([]byte{}, uint32(0), uint32(0))
	f.Add([]byte("corrupt"), uint32(1), uint32(0))
	f.Add([]byte{0xff, 0x00, 0xaa}, uint32(2), uint32(5))

	f.Fuzz(func(t *testing.T, patch []byte, keyIdx uint32, offset uint32) {
		store := objstore.NewMem()
		h := realHost(t)
		s := startLife(t, store, h)
		h.put(t, tenant, "x", "seed")
		s.pass(t)

		objs, err := store.List(t.Context(), "")
		if err != nil || len(objs) == 0 {
			return
		}
		mut := cloneMemStore(t, store)
		target := objs[int(keyIdx)%len(objs)].Key
		data, err := mut.Get(t.Context(), target)
		if err != nil {
			return
		}
		if len(patch) == 0 {
			_ = mut.Delete(t.Context(), target)
		} else {
			buf := slices.Clone(data)
			if len(buf) > 0 {
				pos := int(offset) % len(buf)
				copy(buf[pos:], patch)
				if pos+len(patch) > len(buf) {
					buf = append(buf, patch[len(buf)-pos:]...)
				}
			} else {
				buf = slices.Clone(patch)
			}
			_ = mut.Put(t.Context(), target, buf)
		}
		// Never panic on arbitrary mutated archive bytes.
		_, _ = ledger.ReadHistory(t.Context(), mut)
		fsys := wrapRestoreTestFS(t, vfs.NewMem())
		_, _ = Restore(t.Context(), RestoreOptions{FS: fsys, Store: mut, DataDir: "/out"})
	})
}
