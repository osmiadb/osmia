package valuefile

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
)

// heldBytes returns the windows of the dropped values and of the random parts
// of their keys that file holds. A window is 8 bytes. The values and the
// keys are random, so a window is in file by chance with a probability of
// about len(file) / 2^64.
func heldBytes(file []byte, dropped []testValue) []string {
	var held []string
	for _, v := range dropped {
		for _, part := range [][]byte{v.value, v.key[len("k0000-"):]} {
			for i := 0; i+8 <= len(part); i++ {
				if bytes.Contains(file, part[i:i+8]) {
					held = append(held, string(v.key[:5]))
					break
				}
			}
		}
	}
	return held
}

func TestACopyKeepsTheChosenOrdinalsAndHoldsNoByteOfTheOthers(t *testing.T) {
	rng := rand.New(rand.NewPCG(31, 32))
	vals := randomValues(rng, 24, 16, 8, 23, 40, 9)
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), vals)
	src, _ := openFile(t, w.fsys, w.path, w.res.TailChecksum)
	var keep []uint32
	var kept, dropped []testValue
	var keptBytes uint64
	for i, v := range vals {
		if rng.IntN(3) == 0 {
			keep = append(keep, uint32(i))
			kept = append(kept, v)
			keptBytes += uint64(len(v.value))
		} else {
			dropped = append(dropped, v)
		}
	}
	if len(keep) < 3 || len(dropped) < 3 {
		t.Fatalf("the seed keeps %d values and drops %d", len(keep), len(dropped))
	}
	res, err := Copy(disk.New(w.fsys, nil), src, keep, "c.tmp", 5, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	file := fileBytes(t, w.fsys, "c.tmp")
	if res.Name != base.FileNameOf(base.ValueFile, file) || res.Size != int64(len(file)) {
		t.Errorf("the copy has the name %s and the size %d", res.Name, res.Size)
	}
	if res.Values != len(keep) || res.ValueBytes != keptBytes {
		t.Errorf("the copy has %d values of %d bytes, want %d of %d", res.Values, res.ValueBytes, len(keep), keptBytes)
	}
	r, d := openFile(t, w.fsys, "c.tmp", res.TailChecksum)
	if r.ID() != src.ID() || r.Generation() != 5 || r.ChunkSize() != src.ChunkSize() || r.Ordinals() != len(vals) {
		t.Fatalf("the copy has the ID %d, the generation %d, the chunk size %d, and %d ordinals", r.ID(), r.Generation(), r.ChunkSize(), r.Ordinals())
	}
	var minKey, maxKey []byte
	next := 0
	for e := range r.All() {
		o := keep[next]
		next++
		if e.Ref != w.refs[o] || !bytes.Equal(e.Key, vals[o].key) {
			t.Errorf("the copy has the ordinal %d with the ref %+v, want %+v and its key", e.Ref.Ordinal, e.Ref, w.refs[o])
		}
		if minKey == nil || bytes.Compare(e.Key, minKey) < 0 {
			minKey = e.Key
		}
		if maxKey == nil || bytes.Compare(e.Key, maxKey) > 0 {
			maxKey = e.Key
		}
	}
	if next != len(keep) || !bytes.Equal(res.MinKey, minKey) || !bytes.Equal(res.MaxKey, maxKey) {
		t.Errorf("the copy walks %d ordinals, and has the keys from %q to %q", next, res.MinKey, res.MaxKey)
	}
	keptWritten := written{vals: kept}
	for _, o := range keep {
		keptWritten.refs = append(keptWritten.refs, w.refs[o])
	}
	checkAllParts(t, r, keptWritten)
	if held := heldBytes(file, dropped); len(held) > 0 {
		t.Errorf("the copy holds bytes of the dropped values of the keys %v", held)
	}
	if held := heldBytes(fileBytes(t, w.fsys, w.path), dropped); len(held) != len(dropped)*2 {
		t.Errorf("the check finds bytes of %d dropped values and keys in the source file, want %d", len(held), len(dropped)*2)
	}
	firstDropped := -1
	for i := range vals {
		_, ok := r.Lookup(uint32(i))
		if ok != slices.Contains(keep, uint32(i)) {
			t.Errorf("Lookup of the ordinal %d in the copy gives %v", i, ok)
		}
		if !ok && firstDropped < 0 {
			firstDropped = i
		}
	}
	_, err = r.ReadValue(nil, w.refs[firstDropped])
	wantCorrupted(t, d, err, "ReadValue of a dropped ordinal")
}

func TestACopyOfACopyKeepsTheOrdinals(t *testing.T) {
	vals := randomValues(rand.New(rand.NewPCG(33, 34)), 6, 12)
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), vals)
	src, _ := openFile(t, w.fsys, w.path, w.res.TailChecksum)
	first, err := Copy(disk.New(w.fsys, nil), src, []uint32{0, 2, 5}, "c1.tmp", 5, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	mid, _ := openFile(t, w.fsys, "c1.tmp", first.TailChecksum)
	second, err := Copy(disk.New(w.fsys, nil), mid, []uint32{5}, "c2.tmp", 6, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	r, _ := openFile(t, w.fsys, "c2.tmp", second.TailChecksum)
	if got, err := r.ReadValue(nil, w.refs[5]); err != nil || !bytes.Equal(got, vals[5].value) {
		t.Fatalf("ReadValue of the ordinal 5 of a copy of a copy = %v", err)
	}
	if r.Ordinals() != 6 || second.Values != 1 {
		t.Fatalf("the copy of a copy has %d ordinals and %d values", r.Ordinals(), second.Values)
	}
}

func TestCopyRefusesOrdinalsThatItCannotCopy(t *testing.T) {
	vals := randomValues(rand.New(rand.NewPCG(35, 36)), 4, 5)
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), vals)
	src, _ := openFile(t, w.fsys, w.path, w.res.TailChecksum)
	c, err := Copy(disk.New(w.fsys, nil), src, []uint32{1, 3}, "c.tmp", 5, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	holey, _ := openFile(t, w.fsys, "c.tmp", c.TailChecksum)
	for _, tc := range []struct {
		name     string
		src      *Reader
		ordinals []uint32
		want     string
	}{
		{"no ordinal", src, nil, "copy no ordinal"},
		{"ordinals out of order", src, []uint32{2, 1}, "after the ordinal 2"},
		{"an ordinal twice", src, []uint32{1, 1}, "after the ordinal 1"},
		{"an ordinal past the end", src, []uint32{4}, "does not hold it"},
		{"an absent ordinal", holey, []uint32{1, 2}, "does not hold it"},
	} {
		fsys := newFaultFS(vfs.NewMem())
		d := disk.New(fsys, nil)
		_, err := Copy(d, tc.src, tc.ordinals, "x.tmp", 5, 1<<20)
		if err == nil || errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Copy of %s = %v, want an error with no mark and %q", tc.name, err, tc.want)
		}
		if fsys.counts["create"] != 0 || d.Err() != nil {
			t.Errorf("Copy of %s made a file or broke the disk.FS", tc.name)
		}
	}
	if _, err := Copy(disk.New(newFaultFS(vfs.NewMem()), nil), src, []uint32{1}, "x.tmp", 5, 0); err == nil || !strings.Contains(err.Error(), "sync interval") {
		t.Errorf("Copy with the sync interval 0 = %v", err)
	}
}

// TestEachFailureOfTheDiskFailsACopy fails each operation of the new file of
// a copy in turn.
func TestEachFailureOfTheDiskFailsACopy(t *testing.T) {
	vals := randomValues(rand.New(rand.NewPCG(37, 38)), 3, 20)
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(8), vals)
	src, _ := openFile(t, w.fsys, w.path, w.res.TailChecksum)
	run := func(fsys *faultFS) error {
		_, err := Copy(disk.New(fsys, nil), src, []uint32{0, 2}, "c.tmp", 5, 16)
		return err
	}
	probe := newFaultFS(vfs.NewMem())
	if err := run(probe); err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{"create", "write", "sync", "close"} {
		for at := 1; at <= probe.counts[op]; at++ {
			fsys := newFaultFS(vfs.NewMem())
			fsys.failOp, fsys.failAt = op, at
			if err := run(fsys); !errors.Is(err, diskerr.ErrWriteFailed) {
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
