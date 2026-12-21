package datafile

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/cache"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
)

// openOn writes items on fsys, and opens the file with the cache.
func openOn(t *testing.T, fsys *opFS, items []base.Item, opts Options, blocks *cache.Cache) (*Reader, *disk.FS) {
	t.Helper()
	res, _, err := writeOn(fsys, items, opts)
	if err != nil {
		t.Fatal(err)
	}
	d := disk.New(fsys, nil)
	f, err := d.Open(tmpPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	r, err := Open(d, f, 0, res.Name, res.TailChecksum, blocks)
	if err != nil {
		t.Fatal(err)
	}
	return r, d
}

// reads returns the number of reads that fsys recorded.
func (f *opFS) reads() int {
	n := 0
	for _, op := range f.ops {
		if op == "read" {
			n++
		}
	}
	return n
}

func TestAReaderReadsABlockOnceThroughTheCache(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(8, 8)), 100)
	fsys := newOpFS()
	blocks := cache.New(1 << 20)
	r, _ := openOn(t, fsys, items, testOptions(), blocks)
	walk := func() {
		t.Helper()
		if err := checkWalk(r, items, base.Range{Upper: base.NoUpper()}, nil); err != nil {
			t.Fatal(err)
		}
	}
	before := fsys.reads()
	walk()
	first := fsys.reads() - before
	if first == 0 || blocks.Bytes() == 0 {
		t.Fatalf("the first walk read %d blocks, and the cache holds %d bytes, want more than 0 of both", first, blocks.Bytes())
	}
	walk()
	if again := fsys.reads() - before - first; again != 0 {
		t.Fatalf("the second walk read %d blocks from the disk, want 0", again)
	}
	for _, it := range items {
		if err := checkGet(r, items, it.Key); err != nil {
			t.Fatal(err)
		}
	}
	if fsys.reads()-before != first {
		t.Fatal("a get read a block from the disk after a walk put every block in the cache")
	}
}

func TestAHitOfTheCacheCopiesNoByte(t *testing.T) {
	var items []base.Item
	for i := range 100 {
		items = append(items, base.Item{Key: fmt.Appendf(nil, "k%03d", i), Kind: base.KindValue, Value: fmt.Appendf(nil, "v%d", i)})
	}
	blocks := cache.New(1 << 20)
	r, _ := openOn(t, newOpFS(), items, testOptions(), blocks)
	block := dataBlocks(t, r)[0]
	key := cache.Key{File: r.Name(), Offset: int64(block.Offset), Kind: kindData}
	it := r.Iter(base.Range{Upper: base.NoUpper()})
	if !it.First() {
		t.Fatalf("the walk found no item: %v", it.Err())
	}
	value := it.Item().Value
	h, err := blocks.Get(key, func() ([]byte, error) { return nil, errors.New("the block is not in the cache") })
	if err != nil {
		t.Fatal(err)
	}
	inBlock := false
	for i := range h.Bytes() {
		if len(value) > 0 && &h.Bytes()[i] == &value[0] {
			inBlock = true
		}
	}
	h.Release()
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if !inBlock {
		t.Fatal("the value of the first item is not in the bytes that the cache holds")
	}
}

func TestTheCacheGetsOnlyCheckedBlocks(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(8, 8)), 60)
	w := write(t, items, testOptions())
	r := mustOpen(t, w)
	all := dataBlocks(t, r)
	data := slices.Clone(w.bytes)
	bad := all[len(all)/2]
	data[bad.Offset+uint64(bad.Size)/2] ^= 1
	blocks := cache.New(1 << 20)
	r, _, err := openBytes(t, data, w, blocks)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkWalk(r, items, base.Range{Upper: base.NoUpper()}, nil); !isCorrupted(err) {
		t.Fatalf("the walk of a file with a changed block = %v, want corrupted data", err)
	}
	reads := 0
	for _, b := range all {
		h, err := blocks.Get(cache.Key{File: w.res.Name, Offset: int64(b.Offset), Kind: kindData}, func() ([]byte, error) {
			reads++
			return nil, errors.New("the block is not in the cache")
		})
		h.Release()
		if b.Offset == bad.Offset && err == nil {
			t.Fatal("the cache holds the changed block")
		}
	}
	if reads == 0 || reads == len(all) {
		t.Fatalf("%d of the %d data blocks are not in the cache, want the changed block and the blocks after it, and not all", reads, len(all))
	}
}

func TestAGetOfAKeyThatTheFilterDoesNotHoldReadsNoBlock(t *testing.T) {
	var items []base.Item
	for i := range 200 {
		items = append(items, base.Item{Key: fmt.Appendf(nil, "k%05d", 2*i), Kind: base.KindValue, Value: []byte("v")})
	}
	for _, noFilter := range []bool{false, true} {
		t.Run(fmt.Sprintf("no filter %t", noFilter), func(t *testing.T) {
			fsys := newOpFS()
			opts := testOptions()
			opts.NoFilter = noFilter
			r, _ := openOn(t, fsys, items, opts, noCache())
			before := fsys.reads()
			// The last key is after the largest key, so 199 keys are in the
			// range of the file.
			missed := 0
			for i := range 199 {
				key := fmt.Appendf(nil, "k%05d", 2*i+1)
				n := fsys.reads()
				if err := checkGet(r, items, key); err != nil {
					t.Fatal(err)
				}
				if fsys.reads() > n {
					missed++
				}
			}
			// 8-bit Binary Fuse gives about 0.39 percent of false positives.
			if !noFilter && missed > 10 {
				t.Fatalf("%d of 199 gets of keys that the file does not hold read a block, want 10 or fewer", missed)
			}
			if noFilter && missed != 199 {
				t.Fatalf("%d of 199 gets of keys in a file with no filter read a block, want all", missed)
			}
			for _, it := range items {
				if err := checkGet(r, items, it.Key); err != nil {
					t.Fatal(err)
				}
			}
			if fsys.reads() == before {
				t.Fatal("the gets read no block")
			}
		})
	}
}

func TestAGetOutsideTheKeysOfTheFileReadsNoBlock(t *testing.T) {
	items := []base.Item{
		{Key: []byte("b"), Kind: base.KindValue},
		{Key: []byte("d"), Kind: base.KindValue},
	}
	fsys := newOpFS()
	opts := testOptions()
	opts.NoFilter = true
	r, _ := openOn(t, fsys, items, opts, noCache())
	before := fsys.reads()
	for _, key := range []string{"", "a", "dd", "e"} {
		if err := checkGet(r, items, []byte(key)); err != nil {
			t.Fatal(err)
		}
	}
	if fsys.reads() != before {
		t.Fatal("a get of a key outside the keys of the file read a block")
	}
}

func TestAFailedReadIsCorruptedDataAndBreaksTheFS(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(8, 8)), 60)
	for _, skip := range []int{0, 1, 2, 3, 4} {
		t.Run(fmt.Sprintf("after %d reads", skip), func(t *testing.T) {
			fsys := newOpFS()
			res, _, err := writeOn(fsys, items, testOptions())
			if err != nil {
				t.Fatal(err)
			}
			fsys.fail, fsys.skip = "read", skip
			d := disk.New(fsys, nil)
			f, err := d.Open(tmpPath)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := f.Close(); err != nil {
					t.Error(err)
				}
			}()
			r, err := Open(d, f, 0, res.Name, res.TailChecksum, noCache())
			if err == nil {
				err = checkWalk(r, items, base.Range{Upper: base.NoUpper()}, nil)
			}
			if !isCorrupted(err) || !errors.Is(err, errDisk) || d.Err() == nil {
				t.Fatalf("the read = %v, and the disk.FS has %v, want corrupted data for both", err, d.Err())
			}
		})
	}
}

func TestAReadOfABrokenFSReturnsTheFirstError(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(8, 8)), 60)
	w := write(t, items, testOptions())
	data := slices.Clone(w.bytes)
	blocks := dataBlocks(t, mustOpen(t, w))
	data[blocks[0].Offset] ^= 1
	r, d, err := openBytes(t, data, w, noCache())
	if err != nil {
		t.Fatal(err)
	}
	first := errors.New("an earlier failure")
	if err := d.Fail(first); !errors.Is(err, first) {
		t.Fatalf("Fail = %v, want the earlier failure", err)
	}
	_, _, err = r.Get(items[0].Key)
	if !errors.Is(err, first) {
		t.Fatalf("the get of a changed block after an earlier failure = %v, want the earlier failure", err)
	}
}

func TestTheCacheGivesABlockOnlyAsTheKindThatWasChecked(t *testing.T) {
	var items []base.Item
	for i := range 100 {
		items = append(items, base.Item{Key: fmt.Appendf(nil, "k%03d", i), Kind: base.KindValue, Value: fmt.Appendf(nil, "v%d", i)})
	}
	blocks := cache.New(1 << 20)
	r, _ := openOn(t, newOpFS(), items, testOptions(), blocks)
	h := dataBlocks(t, r)[0]
	_, blk, err := r.readData(h, uint64(r.f.Size()), FillCache{})
	if err != nil {
		t.Fatal(err)
	}
	blk.Release()
	if _, blk, err := r.readIndex(h, uint64(r.f.Size()), FillCache{}); !isCorrupted(err) {
		blk.Release()
		t.Fatalf("the read of a data block in the cache as an index block = %v, want corrupted data", err)
	}
}

func TestReadersOfDifferentStoresDoNotShareCachedBlocks(t *testing.T) {
	items := []base.Item{
		{Key: []byte("k1"), Kind: base.KindValue, Value: []byte("v1")},
		{Key: []byte("k2"), Kind: base.KindValue, Value: []byte("v2")},
	}
	w := write(t, items, testOptions())
	blocks := cache.New(1 << 20)
	// Store 1 reads clean bytes into the shared block cache.
	r1, _, err := openBytesStore(t, 1, w.bytes, w, blocks)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkGet(r1, items, []byte("k1")); err != nil {
		t.Fatal(err)
	}

	// Store 2 has the exact same FileName and bytes, with one corrupted data block.
	bad := slices.Clone(w.bytes)
	blk := dataBlocks(t, r1)[0]
	bad[blk.Offset+uint64(blk.Size)/2] ^= 1
	r2, _, err := openBytesStore(t, 2, bad, w, blocks)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := r2.Get([]byte("k1")); !isCorrupted(err) {
		t.Fatalf("store 2 read corrupted block = %v, want corrupted data", err)
	}
	if err := checkGet(r1, items, []byte("k1")); err != nil {
		t.Fatalf("store 1 read after store 2 corruption failed: %v", err)
	}
}

func TestReaderBlockCacheModes(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(12, 34)), 100)
	fsys := newOpFS()
	shared := cache.New(1 << 20)
	local := cache.New(1 << 20)
	r, _ := openOn(t, fsys, items, testOptions(), shared)

	// PeekCache misses without filling the shared cache.
	if _, ok, err := r.GetWith(items[0].Key, PeekCache{}); err != nil || !ok {
		t.Fatalf("PeekCache GetWith = (%v, %v), want (true, nil)", ok, err)
	}
	if shared.Bytes() != 0 {
		t.Fatalf("PeekCache inserted %d bytes into shared cache, want 0", shared.Bytes())
	}

	// LocalCache fills local without touching shared.
	readsBefore := fsys.reads()
	if _, ok, err := r.GetWith(items[0].Key, LocalCache{Cache: local}); err != nil || !ok {
		t.Fatalf("LocalCache GetWith = (%v, %v), want (true, nil)", ok, err)
	}
	if local.Bytes() == 0 || shared.Bytes() != 0 {
		t.Fatalf("LocalCache bytes: local=%d shared=%d, want local>0 shared=0", local.Bytes(), shared.Bytes())
	}
	readsAfterLocal := fsys.reads()
	if _, ok, err := r.GetWith(items[0].Key, LocalCache{Cache: local}); err != nil || !ok {
		t.Fatalf("second LocalCache GetWith = (%v, %v), want (true, nil)", ok, err)
	}
	if fsys.reads() != readsAfterLocal || readsAfterLocal == readsBefore {
		t.Fatalf("LocalCache reads: before=%d afterFirst=%d afterSecond=%d", readsBefore, readsAfterLocal, fsys.reads())
	}

	// FillCache populates shared; a subsequent PeekCache hits shared without disk reads.
	if _, ok, err := r.GetWith(items[0].Key, FillCache{}); err != nil || !ok {
		t.Fatalf("FillCache GetWith = (%v, %v), want (true, nil)", ok, err)
	}
	if shared.Bytes() == 0 {
		t.Fatal("FillCache inserted 0 bytes into shared cache")
	}
	readsAfterFill := fsys.reads()
	if _, ok, err := r.GetWith(items[0].Key, PeekCache{}); err != nil || !ok {
		t.Fatalf("PeekCache after FillCache = (%v, %v), want (true, nil)", ok, err)
	}
	if fsys.reads() != readsAfterFill {
		t.Fatalf("PeekCache after FillCache read disk: before=%d after=%d", readsAfterFill, fsys.reads())
	}
}

func TestIterItemClampsKeyAndPreservesScratchBuffer(t *testing.T) {
	longKey := []byte("key-a-long-scratch-buffer-key")
	shortKey := []byte("key-b")
	items := []base.Item{
		{Key: longKey, Kind: base.KindValue, Value: []byte("v0")},
		{Key: shortKey, Kind: base.KindValue, Value: []byte("v1")},
		{Key: []byte("key-c0"), Kind: base.KindValue, Value: []byte("v2")},
	}
	r := mustOpen(t, write(t, items, testOptions()))
	it := r.Iter(base.Range{Upper: base.NoUpper()})
	t.Cleanup(func() { _ = it.Close() })
	if !it.First() {
		t.Fatalf("First returned false, err=%v", it.Err())
	}
	first := it.Item()
	if cap(first.Key) != len(first.Key) {
		t.Fatalf("cap(first.Key) = %d, len = %d, want equal", cap(first.Key), len(first.Key))
	}
	if cap(it.kbuf) < len(longKey) {
		t.Fatalf("cap(it.kbuf) after long key = %d, want >= %d", cap(it.kbuf), len(longKey))
	}
	origKey := slices.Clone(first.Key)
	_ = append(first.Key, []byte("ZZZZZ")...)
	if !slices.Equal(it.kbuf, origKey) {
		t.Fatalf("scratch buffer mutated: got %q, want %q", it.kbuf, origKey)
	}
	if !it.Next() {
		t.Fatalf("Next returned false, err=%v", it.Err())
	}
	second := it.Item()
	if string(second.Key) != string(shortKey) {
		t.Fatalf("next key = %q, want %q", second.Key, shortKey)
	}
	if cap(second.Key) != len(second.Key) {
		t.Fatalf("cap(second.Key) = %d, len = %d, want equal", cap(second.Key), len(second.Key))
	}
	if cap(it.kbuf) < len(longKey) {
		t.Fatalf("cap(it.kbuf) after short key = %d, want >= %d (it.kbuf was replaced with clamped slice)", cap(it.kbuf), len(longKey))
	}
	if allocs := testing.AllocsPerRun(100, func() { _ = it.Item() }); allocs != 0 {
		t.Fatalf("it.Item() allocated %.2f times per run, want 0", allocs)
	}
}
