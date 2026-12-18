package valuefile

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
)

// chunkTestSizes are sizes around the chunk size 8: no byte, one byte, one
// byte short of a chunk, a chunk, one byte past it, and several chunks.
var chunkTestSizes = []int{0, 1, 7, 8, 9, 24, 29}

// checkAllParts fails the test unless each part of each value of w reads back
// from r, whole and from each offset with each length.
func checkAllParts(t *testing.T, r *Reader, w written) {
	t.Helper()
	for i, v := range w.vals {
		ref := w.refs[i]
		got, err := r.ReadValue([]byte("x"), ref)
		if err != nil || !bytes.Equal(got, append([]byte("x"), v.value...)) {
			t.Fatalf("ReadValue of the ordinal %d of %d bytes = %d bytes, %v", i, len(v.value), len(got), err)
		}
		for off := range len(v.value) + 1 {
			for n := range len(v.value) - off + 1 {
				p := make([]byte, n)
				if err := r.ReadAt(ref, p, uint64(off)); err != nil {
					t.Fatalf("ReadAt of %d bytes at %d of the ordinal %d: %v", n, off, i, err)
				}
				if !bytes.Equal(p, v.value[off:off+n]) {
					t.Fatalf("ReadAt of %d bytes at %d of the ordinal %d gives other bytes", n, off, i)
				}
			}
		}
	}
}

func TestValuesOfSizesAroundTheChunkSizeReadBackWholeAndInParts(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	vals := randomValues(rng, len(chunkTestSizes), chunkTestSizes...)
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), vals)
	r, _ := openFile(t, w.fsys, w.path, w.res.TailChecksum)
	if r.ID() != 7 || r.Generation() != 3 || r.ChunkSize() != 8 || r.Ordinals() != len(vals) {
		t.Fatalf("the reader has the ID %d, the generation %d, the chunk size %d, and %d ordinals", r.ID(), r.Generation(), r.ChunkSize(), r.Ordinals())
	}
	for i, ref := range w.refs {
		want := base.ValueRef{File: 7, Ordinal: uint32(i), Size: uint64(len(vals[i].value)), Checksum: ref.Checksum}
		if ref != want {
			t.Errorf("the reference of the ordinal %d is %+v, want %+v", i, ref, want)
		}
	}
	checkAllParts(t, r, w)
}

func TestValuesOfTheFixedChunkSizeReadBackWholeAndInParts(t *testing.T) {
	fixed := base.LoadFixed(0)
	c := int(fixed.ValueChunkSize)
	rng := rand.New(rand.NewPCG(3, 4))
	vals := randomValues(rng, 3, 2*c+5, c, 1)
	o := options(fixed.ValueChunkSize)
	o.SyncInterval = fixed.SyncInterval
	w := writeValues(t, vfs.NewMem(), "v.tmp", o, vals)
	r, _ := openFile(t, w.fsys, w.path, w.res.TailChecksum)
	for i, v := range vals {
		got, err := r.ReadValue(nil, w.refs[i])
		if err != nil || !bytes.Equal(got, v.value) {
			t.Fatalf("ReadValue of the ordinal %d = %v", i, err)
		}
		for _, part := range [][2]int{{0, 1}, {len(v.value) - 1, 1}, {c - 1, 2}, {len(v.value) / 2, len(v.value) / 3}} {
			off, n := min(part[0], len(v.value)), part[1]
			n = min(n, len(v.value)-off)
			p := make([]byte, n)
			if err := r.ReadAt(w.refs[i], p, uint64(off)); err != nil || !bytes.Equal(p, v.value[off:off+n]) {
				t.Fatalf("ReadAt of %d bytes at %d of the ordinal %d = %v", n, off, i, err)
			}
		}
	}
}

func TestTheChecksumOfAValueIsTheChecksumOfItsChunkChecksums(t *testing.T) {
	value := []byte("0123456789abcdefXYZ") // chunks of 8: "01234567", "89abcdef", "XYZ"
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), []testValue{{key: []byte("k"), value: value}})
	var sums []byte
	for _, chunk := range []string{"01234567", "89abcdef", "XYZ"} {
		sums = binary.LittleEndian.AppendUint32(sums, block.Checksum([]byte(chunk)))
	}
	if got, want := w.refs[0].Checksum, block.Checksum(sums); got != want {
		t.Fatalf("the checksum of the value is %#08x, want the CRC32C of its chunk checksums %#08x", got, want)
	}
	file := fileBytes(t, w.fsys, w.path)
	if !bytes.HasPrefix(file, append(sums, value...)) {
		t.Fatalf("the file does not start with the chunk checksums and then the value")
	}
	empty := writeValues(t, vfs.NewMem(), "e.tmp", options(8), []testValue{{key: []byte("k")}})
	if empty.refs[0].Checksum != block.Checksum(nil) {
		t.Fatalf("the checksum of an empty value is %#08x, want the CRC32C of no bytes", empty.refs[0].Checksum)
	}
}

func TestTheResultNamesTheFileByTheSHA256OfItsBytes(t *testing.T) {
	vals := []testValue{
		{key: []byte("kb"), value: []byte("two")},
		{key: []byte("ka"), value: []byte("three")},
		{key: []byte("kc"), value: []byte("")},
	}
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), vals)
	file := fileBytes(t, w.fsys, w.path)
	if want := base.FileNameOf(base.ValueFile, file); w.res.Name != want {
		t.Errorf("the name is %s, want %s", w.res.Name, want)
	}
	if w.res.Size != int64(len(file)) || w.res.TailChecksum != block.Checksum(file[len(file)-TailSize:]) {
		t.Errorf("the result has the size %d and the tail checksum %#08x for a file of %d bytes", w.res.Size, w.res.TailChecksum, len(file))
	}
	if w.res.Values != 3 || w.res.ValueBytes != 8 || string(w.res.MinKey) != "ka" || string(w.res.MaxKey) != "kc" {
		t.Errorf("the result is %+v, want 3 values of 8 bytes from the key ka to kc", w.res)
	}
	again := writeValues(t, vfs.NewMem(), "other.tmp", options(8), vals)
	if again.res.Name != w.res.Name {
		t.Errorf("the same values give the names %s and %s", w.res.Name, again.res.Name)
	}
	o := options(8)
	o.Generation++
	if other := writeValues(t, vfs.NewMem(), "v.tmp", o, vals); other.res.Name == w.res.Name {
		t.Errorf("two generations give the same name %s", w.res.Name)
	}
}

func TestTheWalkGivesTheOrdinalsWithTheirKeys(t *testing.T) {
	vals := randomValues(rand.New(rand.NewPCG(5, 6)), 5, 3, 0, 17)
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), vals)
	r, _ := openFile(t, w.fsys, w.path, w.res.TailChecksum)
	var got []Entry
	for e := range r.All() {
		got = append(got, e)
	}
	if len(got) != len(vals) {
		t.Fatalf("the walk gives %d entries, want %d", len(got), len(vals))
	}
	for i, e := range got {
		if !bytes.Equal(e.Key, vals[i].key) || e.Ref != w.refs[i] {
			t.Errorf("the entry %d is the ref %+v, want %+v and its key", i, e.Ref, w.refs[i])
		}
		if l, ok := r.Lookup(uint32(i)); !ok || !bytes.Equal(l.Key, e.Key) || l.Ref != e.Ref {
			t.Errorf("Lookup(%d) = %+v, %v", i, l.Ref, ok)
		}
	}
	if _, ok := r.Lookup(uint32(len(vals))); ok {
		t.Errorf("Lookup of an ordinal past the end is found")
	}
	n := 0
	for range r.All() {
		n++
		break
	}
	if n != 1 {
		t.Errorf("a walk that stops after one entry gives %d", n)
	}
}

func TestTheWriterRefusesAKeyOfAnotherGroup(t *testing.T) {
	fsys := vfs.NewMem()
	d := disk.New(fsys, nil)
	w, err := Create(d, "v.tmp", options(8))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Add([]byte("apple"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Add([]byte("banana"), []byte("secret value")); err == nil || errors.Is(err, diskerr.ErrDataCorrupted) || strings.Contains(err.Error(), "banana") {
		t.Fatalf("Add of a key of another group = %v, want an error with no mark and no key", err)
	}
	if _, err := w.Add(nil, []byte("2")); err == nil {
		t.Fatal("Add of an empty key, whose group is empty, is not refused")
	}
	ref, err := w.Add([]byte("avocado"), []byte("3"))
	if err != nil || ref.Ordinal != 1 {
		t.Fatalf("Add after a refused key = %+v, %v, want the ordinal 1", ref, err)
	}
	res, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if d.Err() != nil {
		t.Fatalf("a refused key broke the disk.FS: %v", d.Err())
	}
	if bytes.Contains(fileBytes(t, fsys, "v.tmp"), []byte("secret value")) || res.Values != 2 {
		t.Fatalf("the file holds the value of the refused key, or has %d values", res.Values)
	}
}

func TestTheWriterRefusesALengthOutOfTheKey(t *testing.T) {
	for _, g := range []int{-1, 4} {
		o := options(8)
		o.Group = func([]byte) int { return g }
		w, err := Create(disk.New(vfs.NewMem(), nil), "v.tmp", o)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Add([]byte("abc"), []byte("v")); err == nil || !strings.Contains(err.Error(), "group function gives the length") {
			t.Errorf("Add with a group of %d bytes for a key of 3 bytes = %v", g, err)
		}
		if err := w.Abort(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCreateWithNoGroupFunctionPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("Create with no group function did not panic")
		}
	}()
	o := options(8)
	o.Group = nil
	_, _ = Create(disk.New(vfs.NewMem(), nil), "v.tmp", o)
}

func TestCreateRefusesBadOptions(t *testing.T) {
	for _, tc := range []struct {
		chunk, sync int64
		want        string
	}{
		{0, 1, "chunk size"},
		{1 << 32, 1, "chunk size"},
		{8, 0, "sync interval"},
	} {
		o := options(tc.chunk)
		o.SyncInterval = tc.sync
		fsys := newFaultFS(vfs.NewMem())
		if _, err := Create(disk.New(fsys, nil), "v.tmp", o); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Create with the chunk size %d and the sync interval %d = %v, want an error about the %s", tc.chunk, tc.sync, err, tc.want)
		}
		if fsys.counts["create"] != 0 {
			t.Errorf("Create with bad options made a file")
		}
	}
}

func TestTheWriterSyncsEverySyncIntervalBytesAndAtTheEnd(t *testing.T) {
	fsys := newFaultFS(vfs.NewMem())
	o := options(8)
	o.SyncInterval = 10
	vals := randomValues(rand.New(rand.NewPCG(7, 8)), 3, 23, 5)
	w := writeValues(t, fsys, "v.tmp", o, vals)
	written, sinceSync := 0, 0
	for _, op := range fsys.ops {
		switch {
		case op == "sync":
			if sinceSync != 10 && written != int(w.res.Size) {
				t.Fatalf("a sync after %d bytes, at %d of %d bytes", sinceSync, written, w.res.Size)
			}
			sinceSync = 0
		case strings.HasPrefix(op, "write "):
			n, err := strconv.Atoi(op[len("write "):])
			if err != nil {
				t.Fatal(err)
			}
			written += n
			sinceSync += n
			if sinceSync > 10 {
				t.Fatalf("%d bytes are written with no sync", sinceSync)
			}
		}
	}
	if sinceSync != 0 || written != int(w.res.Size) {
		t.Fatalf("the file ends with %d bytes after the last sync, and %d of %d bytes are written", sinceSync, written, w.res.Size)
	}
	if fsys.counts["sync"] != int(w.res.Size+9)/10 {
		t.Fatalf("the writer synced %d times for %d bytes", fsys.counts["sync"], w.res.Size)
	}
}

func TestFinishOfAFileWithNoValueFails(t *testing.T) {
	fsys := newFaultFS(vfs.NewMem())
	w, err := Create(disk.New(fsys, nil), "v.tmp", options(8))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Finish(); err == nil || !strings.Contains(err.Error(), "no value") {
		t.Fatalf("Finish with no value = %v", err)
	}
	if fsys.counts["close"] != 1 {
		t.Fatalf("Finish with no value closed the file %d times", fsys.counts["close"])
	}
}

func TestAClosedWriterRefusesAddAndFinish(t *testing.T) {
	w, err := Create(disk.New(vfs.NewMem(), nil), "v.tmp", options(8))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Add([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Add([]byte("k"), []byte("v")); err == nil {
		t.Error("Add after Finish is not refused")
	}
	if _, err := w.Finish(); err == nil {
		t.Error("Finish after Finish is not refused")
	}
	if err := w.Abort(); err != nil {
		t.Errorf("Abort after Finish = %v", err)
	}
}

func TestTheWriterRefusesAnOrdinalOrAKeyPastTheTable(t *testing.T) {
	defer func(o, k uint64) { ordinalsMax, keyBytesMax = o, k }(ordinalsMax, keyBytesMax)
	ordinalsMax, keyBytesMax = 2, 6
	w, err := Create(disk.New(vfs.NewMem(), nil), "v.tmp", options(8))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Abort() }()
	if _, err := w.Add([]byte("kkk"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Add([]byte("kkkk"), nil); err == nil || !strings.Contains(err.Error(), "more than the most of 6") {
		t.Fatalf("Add of keys of 7 bytes = %v", err)
	}
	if _, err := w.Add([]byte("kkk"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Add([]byte("k"), nil); err == nil || !strings.Contains(err.Error(), "2 ordinals") {
		t.Fatalf("Add of a third ordinal = %v", err)
	}
}

// TestEachFailureOfTheDiskFailsTheWriter fails each operation of a write in
// turn, and checks that the writer returns an error with the mark of a write
// failure and closes the file once.
func TestEachFailureOfTheDiskFailsTheWriter(t *testing.T) {
	vals := randomValues(rand.New(rand.NewPCG(9, 10)), 2, 20)
	o := options(8)
	o.SyncInterval = 16
	probe := newFaultFS(vfs.NewMem())
	writeValues(t, probe, "v.tmp", o, vals)
	for _, op := range []string{"create", "write", "sync", "close"} {
		for at := 1; at <= probe.counts[op]; at++ {
			fsys := newFaultFS(vfs.NewMem())
			fsys.failOp, fsys.failAt = op, at
			d := disk.New(fsys, nil)
			err := func() error {
				w, err := Create(d, "v.tmp", o)
				if err != nil {
					return err
				}
				for _, v := range vals {
					if _, err := w.Add(v.key, v.value); err != nil {
						return errors.Join(err, w.Abort())
					}
				}
				_, err = w.Finish()
				return err
			}()
			if !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(d.Err(), diskerr.ErrWriteFailed) {
				t.Errorf("a failure of the %s %d gives %v, want a write failure", op, at, err)
			}
			want := 1
			if op == "create" {
				want = 0
			}
			if fsys.counts["close"] != want {
				t.Errorf("a failure of the %s %d closed the file %d times, want %d", op, at, fsys.counts["close"], want)
			}
		}
	}
}

func TestReadRefusesAReferenceThatTheFileDoesNotHold(t *testing.T) {
	vals := randomValues(rand.New(rand.NewPCG(11, 12)), 2, 10)
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), vals)
	good := w.refs[0]
	for _, tc := range []struct {
		name string
		ref  func(r base.ValueRef) base.ValueRef
	}{
		{"another file", func(r base.ValueRef) base.ValueRef { r.File++; return r }},
		{"an ordinal past the end", func(r base.ValueRef) base.ValueRef { r.Ordinal = 2; return r }},
		{"another size", func(r base.ValueRef) base.ValueRef { r.Size++; return r }},
		{"another checksum", func(r base.ValueRef) base.ValueRef { r.Checksum++; return r }},
	} {
		for _, read := range []string{"ReadValue", "ReadAt"} {
			r, d := openFile(t, w.fsys, w.path, w.res.TailChecksum)
			var err error
			if read == "ReadValue" {
				_, err = r.ReadValue(nil, tc.ref(good))
			} else {
				err = r.ReadAt(tc.ref(good), make([]byte, 1), 0)
			}
			wantCorrupted(t, d, err, read+" of a reference to "+tc.name)
		}
	}
}

func TestReadAtRefusesAPartBeyondTheValue(t *testing.T) {
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), []testValue{{key: []byte("k"), value: []byte("0123456789")}})
	r, d := openFile(t, w.fsys, w.path, w.res.TailChecksum)
	for _, part := range [][2]int{{11, 0}, {10, 1}, {0, 11}, {5, 6}} {
		err := r.ReadAt(w.refs[0], make([]byte, part[1]), uint64(part[0]))
		if err == nil || errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("ReadAt of %d bytes at %d of 10 bytes = %v, want an error with no mark", part[1], part[0], err)
		}
	}
	if d.Err() != nil {
		t.Fatalf("a part beyond the value broke the disk.FS: %v", d.Err())
	}
}

func TestOpenRefusesAWrongTailChecksumOrAShortFile(t *testing.T) {
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), []testValue{{key: []byte("k"), value: []byte("v")}})
	d := disk.New(w.fsys, nil)
	_, err := Open(d, w.path, w.res.TailChecksum+1)
	wantCorrupted(t, d, err, "Open with a wrong tail checksum")

	file := fileBytes(t, w.fsys, w.path)
	short := file[len(file)-TailSize+1:]
	d = disk.New(memWith(t, "s", short), nil)
	_, err = Open(d, "s", block.Checksum(short))
	wantCorrupted(t, d, err, "Open of a file shorter than a tail")

	d = disk.New(vfs.NewMem(), nil)
	_, err = Open(d, "missing", 0)
	wantCorrupted(t, d, err, "Open of a missing file")
}

// TestEachFailureOfAReadIsCorruptedData fails each read of an open, a read
// of a value, and a copy in turn.
func TestEachFailureOfAReadIsCorruptedData(t *testing.T) {
	vals := randomValues(rand.New(rand.NewPCG(13, 14)), 2, 20)
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), vals)
	file := fileBytes(t, w.fsys, w.path)
	run := func(fsys *faultFS) error {
		d := disk.New(fsys, nil)
		r, err := Open(d, "v", w.res.TailChecksum)
		if err != nil {
			return err
		}
		defer func() { _ = r.Close() }()
		if _, err := r.ReadValue(nil, w.refs[0]); err != nil {
			return err
		}
		if err := r.ReadAt(w.refs[1], make([]byte, 3), 7); err != nil {
			return err
		}
		_, err = Copy(d, r, []uint32{1}, "c.tmp", 4, 1<<20)
		return err
	}
	probe := newFaultFS(memWith(t, "v", file))
	if err := run(probe); err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{"open", "read"} {
		for at := 1; at <= probe.counts[op]; at++ {
			fsys := newFaultFS(memWith(t, "v", file))
			fsys.failOp, fsys.failAt = op, at
			err := run(fsys)
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Errorf("a failure of the %s %d gives %v, want corrupted data", op, at, err)
			}
		}
	}
}

func TestReaderCloseFailureIsCorruptedData(t *testing.T) {
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), []testValue{{key: []byte("k"), value: []byte("v")}})
	fsys := newFaultFS(w.fsys)
	fsys.failOp, fsys.failAt = "close", 1
	d := disk.New(fsys, nil)
	r, err := Open(d, w.path, w.res.TailChecksum)
	if err != nil {
		t.Fatal(err)
	}
	wantCorrupted(t, d, r.Close(), "Close that fails")
}

// memFile is a File of the bytes of a value file in memory.
type memFile struct{ b []byte }

func (f memFile) ReadAt(p []byte, off int64) error {
	if off < 0 || off > int64(len(f.b)) || int64(len(p)) > int64(len(f.b))-off {
		return fmt.Errorf("read %d bytes at %d of %d", len(p), off, len(f.b))
	}
	copy(p, f.b[off:])
	return nil
}

func (f memFile) Size() int64 { return int64(len(f.b)) }

// TestOpenFileReadsAFileThatTheCallerKeeps reads a value file through a File
// that is not a file of the disk. The Reader reads, walks, and copies its
// values as a Reader of Open does, and its Close leaves the File to the
// caller.
func TestOpenFileReadsAFileThatTheCallerKeeps(t *testing.T) {
	vals := randomValues(rand.New(rand.NewPCG(21, 22)), 5, 3, 17, 0)
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(4), vals)
	d := disk.New(vfs.NewMem(), nil)
	f := memFile{b: fileBytes(t, w.fsys, w.path)}
	r, err := OpenFile(d, f, "v", w.res.TailChecksum)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close of a Reader of OpenFile = %v, want nil", err)
	}
	for i, ref := range w.refs {
		got, err := r.ReadValue(nil, ref)
		if err != nil || !bytes.Equal(got, vals[i].value) {
			t.Fatalf("the value %d after Close = %q, %v, want %q", i, got, err, vals[i].value)
		}
	}
	res, err := Copy(d, r, []uint32{1, 3}, "c.tmp", 4, 1<<20)
	if err != nil || res.Values != 2 {
		t.Fatalf("the copy of a Reader of OpenFile = %+v, %v", res, err)
	}
	// A bad tail checksum is corrupted data, and breaks d.
	if _, err := OpenFile(d, f, "v", w.res.TailChecksum+1); err == nil {
		t.Fatal("OpenFile with a wrong checksum of the tail opened the file")
	}
	wantCorrupted(t, d, d.Err(), "OpenFile with a wrong checksum of the tail")
}

// TestSizeCountsTheRecordsWritten checks Size of a Writer after each value:
// the bytes of the records so far, which a step compares with its target.
func TestSizeCountsTheRecordsWritten(t *testing.T) {
	w, err := Create(disk.New(vfs.NewMem(), nil), "v.tmp", options(4))
	if err != nil {
		t.Fatal(err)
	}
	want := int64(0)
	for i, n := range []int{0, 1, 4, 9} {
		if got := w.Size(); got != want {
			t.Fatalf("Size before the value %d = %d, want %d", i, got, want)
		}
		if _, err := w.Add([]byte{'k', byte(i)}, make([]byte, n)); err != nil {
			t.Fatal(err)
		}
		chunks := (n + 3) / 4
		want += int64(4*chunks + n)
	}
	res, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if res.Size <= want {
		t.Fatalf("the file has %d bytes, and its records %d: the table and the tail are missing", res.Size, want)
	}
}
