package valuefile

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// errDisk is the error of an operation that faultFS fails.
var errDisk = syscall.EIO

// faultFS is a vfs.FS on vfs.Mem that records the operations on files, and
// fails the operation whose kind is failOp when it is the failAt-th of its
// kind, counted from 1.
type faultFS struct {
	vfstest.HookFS
	failOp string
	failAt int
	counts map[string]int
	ops    []string // each operation, with the number of bytes of a write
}

func newFaultFS(fsys vfs.FS) *faultFS {
	f := &faultFS{counts: map[string]int{}}
	f.HookFS = vfstest.HookFS{
		Base: fsys,
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			if err := f.op("create", 0); err != nil {
				return nil, err
			}
			return f.file(base.Create(name))
		},
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			if err := f.op("open", 0); err != nil {
				return nil, err
			}
			return f.file(base.Open(name))
		},
	}
	return f
}

func (f *faultFS) op(kind string, n int) error {
	f.counts[kind]++
	if kind == "write" {
		f.ops = append(f.ops, fmt.Sprintf("write %d", n))
	} else {
		f.ops = append(f.ops, kind)
	}
	if kind == f.failOp && f.counts[kind] == f.failAt {
		return errDisk
	}
	return nil
}

// file returns file, whose writes, syncs, reads, and closes are operations
// of f, or err when it is not nil.
func (f *faultFS) file(file vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return &vfstest.HookFile{
		Base: file,
		OnWrite: func(base vfs.File, p []byte) (int, error) {
			if err := f.op("write", len(p)); err != nil {
				return 0, err
			}
			return base.Write(p)
		},
		OnSync: func(base vfs.File) error {
			if err := f.op("sync", 0); err != nil {
				return err
			}
			return base.Sync()
		},
		OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
			if err := f.op("read", len(p)); err != nil {
				return 0, err
			}
			return base.ReadAt(p, off)
		},
		OnClose: func(base vfs.File) error {
			err := f.op("close", 0)
			if cerr := base.Close(); err == nil {
				err = cerr
			}
			return err
		},
	}, nil
}

// oneGroup puts every key in one group: the first byte of the key.
func oneGroup(key []byte) int { return min(len(key), 1) }

// testValue is a key and a value to write.
type testValue struct {
	key, value []byte
}

// written is a value file that a test wrote.
type written struct {
	fsys vfs.FS
	path string
	res  Result
	refs []base.ValueRef
	vals []testValue
}

// options returns the options of a test value file with the chunk size.
func options(chunkSize int64) Options {
	return Options{ID: 7, Generation: 3, ChunkSize: chunkSize, SyncInterval: 1 << 20, Group: oneGroup}
}

// writeValues writes vals to a new value file in fsys at path.
func writeValues(t testing.TB, fsys vfs.FS, path string, o Options, vals []testValue) written {
	t.Helper()
	d := disk.New(fsys, nil)
	w, err := Create(d, path, o)
	if err != nil {
		t.Fatal(err)
	}
	out := written{fsys: fsys, path: path, vals: vals}
	for _, v := range vals {
		ref, err := w.Add(v.key, v.value)
		if err != nil {
			t.Fatal(err)
		}
		out.refs = append(out.refs, ref)
	}
	if out.res, err = w.Finish(); err != nil {
		t.Fatal(err)
	}
	return out
}

// randomValues returns n values with random bytes and the sizes, cycled, and
// keys in the group "k".
func randomValues(rng *rand.Rand, n int, sizes ...int) []testValue {
	vals := make([]testValue, n)
	for i := range vals {
		key := fmt.Appendf(nil, "k%04d-", i)
		for range 12 {
			key = append(key, byte(rng.Uint32()))
		}
		value := make([]byte, sizes[i%len(sizes)])
		for j := range value {
			value[j] = byte(rng.Uint32())
		}
		vals[i] = testValue{key: key, value: value}
	}
	return vals
}

// fileBytes returns the bytes of the file at path.
func fileBytes(t testing.TB, fsys vfs.FS, path string) []byte {
	t.Helper()
	b, err := vfs.ReadFile(fsys, path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// memWith returns a new vfs.Mem with a file at path that holds b.
func memWith(t testing.TB, path string, b []byte) vfs.FS {
	t.Helper()
	fsys := vfs.NewMem()
	f, err := fsys.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return fsys
}

// openFile opens the value file at path in fsys, with a new disk.FS.
func openFile(t testing.TB, fsys vfs.FS, path string, tailChecksum uint32) (*Reader, *disk.FS) {
	t.Helper()
	d := disk.New(fsys, nil)
	r, err := Open(d, path, tailChecksum)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r, d
}

// wantCorrupted fails the test unless err has the mark of corrupted data and
// d is broken with such an error.
func wantCorrupted(t testing.TB, d *disk.FS, err error, what string) {
	t.Helper()
	if !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("%s = %v, want corrupted data", what, err)
	}
	if d != nil && !errors.Is(d.Err(), diskerr.ErrDataCorrupted) {
		t.Fatalf("after %s, the disk.FS has the error %v, want corrupted data", what, d.Err())
	}
}
