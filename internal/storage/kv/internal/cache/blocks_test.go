package cache

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// fileNames are the names of a few files of the tests.
var fileNames = func() []base.FileName {
	names := make([]base.FileName, 4)
	for i := range names {
		names[i] = base.FileNameOf(base.DataFile, []byte{byte(i)})
	}
	return names
}()

// testKey returns the key of the block number i of the tests.
func testKey(i int) Key {
	return Key{File: fileNames[i%len(fileNames)], Offset: int64(i / len(fileNames) * 1000)}
}

// blockBytes returns the bytes of the block of key with the size: they
// differ for each key.
func blockBytes(key Key, size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(int(key.Offset)/1000 + i + int(key.File.Sum()[0])*7)
	}
	return b
}

// get gets the block of key with the size, and counts the calls of read in
// reads, which may be nil.
func get(c *Cache, key Key, size int, reads *int) (Handle, error) {
	h, err := c.Get(key, func() ([]byte, error) {
		if reads != nil {
			*reads++
		}
		return blockBytes(key, size), nil
	})
	if err != nil {
		return Handle{}, err
	}
	if !bytes.Equal(h.Bytes(), blockBytes(key, size)) {
		return Handle{}, fmt.Errorf("the block at the offset %d of %s has the wrong bytes", key.Offset, key.File)
	}
	return h, nil
}

// checkCache checks the bookkeeping of c against a count of its own: the
// lists, the bytes of each queue, the blocks that handles hold, and the
// budget.
func checkCache(c *Cache) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var bytes, small, pinned int64
	blocks, ghosts := 0, 0
	linked := map[int32]queue{}
	for _, q := range []queue{inSmall, inMain, inGhost} {
		l := c.listOf(q)
		n, prev := 0, noSlot
		for s := l.head; s != noSlot; s = c.entries[s].next {
			if c.entries[s].prev != prev {
				return fmt.Errorf("slot %d of queue %d: prev %d, want %d", s, q, c.entries[s].prev, prev)
			}
			linked[s] = q
			prev = s
			n++
		}
		if prev != l.tail || n != l.n {
			return fmt.Errorf("queue %d: tail %d and %d entries, want %d and %d", q, l.tail, l.n, prev, n)
		}
	}
	for key, s := range c.slots {
		e := &c.entries[s]
		if e.key != key {
			return fmt.Errorf("slot %d holds another key", s)
		}
		lq, isLinked := linked[s]
		if e.q == inGhost {
			if !isLinked || lq != inGhost || e.data != nil || e.refs != 0 {
				return fmt.Errorf("slot %d: a key of the list of recent keys is not one", s)
			}
			ghosts++
			continue
		}
		blocks++
		if e.charge != int64(len(e.data))+BlockCharge {
			return fmt.Errorf("slot %d: charge %d for %d bytes", s, e.charge, len(e.data))
		}
		bytes += int64(len(e.data)) + BlockCharge
		if e.q == inSmall {
			small += e.charge
		}
		if e.refs > 0 {
			pinned += e.charge
			if isLinked {
				return fmt.Errorf("slot %d: a block that a handle holds is in a queue", s)
			}
		} else if !isLinked || lq != e.q {
			return fmt.Errorf("slot %d: a block is not in its queue", s)
		}
	}
	if len(linked) != blocks+ghosts-int(countPinned(c)) {
		return fmt.Errorf("the queues hold %d entries that the map does not name", len(linked)-(blocks+ghosts-int(countPinned(c))))
	}
	switch {
	case bytes != c.bytes:
		return fmt.Errorf("the cache counts %d bytes, and holds %d", c.bytes, bytes)
	case bytes > c.budget:
		return fmt.Errorf("the cache holds %d bytes, more than its budget %d", bytes, c.budget)
	case small != c.smallBytes:
		return fmt.Errorf("the first queue counts %d bytes, and holds %d", c.smallBytes, small)
	case pinned != c.pinnedBytes:
		return fmt.Errorf("the cache counts %d bytes in handles, and handles hold %d", c.pinnedBytes, pinned)
	case blocks != c.blocks:
		return fmt.Errorf("the cache counts %d blocks, and holds %d", c.blocks, blocks)
	case ghosts > blocks:
		return fmt.Errorf("the list of recent keys holds %d keys, more than the %d blocks", ghosts, blocks)
	}
	return nil
}

// countPinned returns the number of blocks that handles hold. The lock of c
// is held.
func countPinned(c *Cache) int64 {
	var n int64
	for _, s := range c.slots {
		if e := &c.entries[s]; e.q != inGhost && e.refs > 0 {
			n++
		}
	}
	return n
}

// workload runs a fixed list of gets and releases on c, with a few handles
// held at a time, and checks c after each call when check is set. It
// returns the keys that c dropped, in order.
func workload(t *testing.T, c *Cache, check bool) []Key {
	t.Helper()
	var dropped []Key
	c.onDrop = func(k Key) { dropped = append(dropped, k) }
	r := rand.New(rand.NewPCG(1, 2))
	zipf := rand.NewZipf(r, 1.2, 1, 199)
	var held []Handle
	for i := range 3000 {
		n := int(zipf.Uint64())
		h, err := get(c, testKey(n), n%7*40, nil)
		if err != nil {
			t.Fatalf("get %d: %v", i, err)
		}
		held = append(held, h)
		if len(held) > 1+r.IntN(4) {
			held[0].Release()
			held = held[1:]
		}
		if check {
			if err := checkCache(c); err != nil {
				t.Fatalf("after get %d: %v", i, err)
			}
		}
	}
	for i := range held {
		held[i].Release()
	}
	if err := checkCache(c); err != nil {
		t.Fatal(err)
	}
	if c.pinnedBytes != 0 {
		t.Fatalf("%d bytes stay held after every release", c.pinnedBytes)
	}
	return dropped
}

func TestTheCacheNeverHoldsMoreThanItsBudget(t *testing.T) {
	c := New(8000)
	dropped := workload(t, c, true)
	if len(dropped) == 0 {
		t.Fatal("the workload drops no block, so it does not reach the budget")
	}
}

func TestTheCheckOfTheCacheFindsAWrongCount(t *testing.T) {
	c := New(8000)
	workload(t, c, false)
	c.bytes++
	if err := checkCache(c); err == nil {
		t.Fatal("the check does not find a count of the bytes that is one too large")
	}
}

func TestTheSameReadsDropTheSameBlocks(t *testing.T) {
	first := workload(t, New(8000), false)
	second := workload(t, New(8000), false)
	if !slices.Equal(first, second) {
		t.Fatalf("two runs of the same reads drop different blocks: %d and %d blocks", len(first), len(second))
	}
}

// blockLen is a size of a block whose charge is 200 bytes.
const blockLen = 200 - BlockCharge

func TestDropsFollowTheQueues(t *testing.T) {
	// The budget holds 10 blocks; the first queue reaches its size with one.
	const budget = 2000
	a, b, x, y := 0, 100, 200, 300
	tests := []struct {
		name  string
		reads []int // each read is a get and a release
		drops []int
		main  []int // blocks in the main queue at the end, newest first
	}{
		{
			name: "a walk passes through the first queue, and a key in the list of recent keys enters the main queue",
			reads: []int{
				a, a + 1, a + 2, a + 3, a, a + 1, a + 2, a + 3,
				b, b + 1, b + 2, b + 3, b + 4, b + 5, b + 6, b + 7, b + 8, b + 9,
				b,
			},
			drops: []int{b, b + 1, b + 2, b + 3, b + 4},
			main:  []int{b, a + 3, a + 2, a + 1, a},
		},
		{
			name: "a block of the main queue that readers got gets more rounds",
			reads: []int{
				x, x + 1, x + 2, x + 3, x + 4, x + 5, x + 6, x + 7, x + 8, x + 9,
				x, x + 1, x + 2, x + 3, x + 4, x + 5, x + 6, x + 7, x + 8, x + 9,
				x, x + 1,
				y, y + 1,
			},
			drops: []int{x + 2, y},
			main:  []int{x + 1, x, x + 9, x + 8, x + 7, x + 6, x + 5, x + 4, x + 3},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := New(budget)
			var drops []int
			c.onDrop = func(k Key) { drops = append(drops, keyNumber(k)) }
			for _, n := range tt.reads {
				h, err := get(c, testKey(n), blockLen, nil)
				if err != nil {
					t.Fatal(err)
				}
				h.Release()
			}
			if err := checkCache(c); err != nil {
				t.Fatal(err)
			}
			hits, misses, dropped := c.Counts()
			if want := uint64(len(tt.reads)); hits+misses != want || dropped != uint64(len(drops)) {
				t.Errorf("the counts are %d hits, %d misses, and %d drops, want %d reads and %d drops", hits, misses, dropped, want, len(drops))
			}
			if !slices.Equal(drops, tt.drops) {
				t.Errorf("drops %v, want %v", drops, tt.drops)
			}
			var main []int
			for s := c.main.head; s != noSlot; s = c.entries[s].next {
				main = append(main, keyNumber(c.entries[s].key))
			}
			if !slices.Equal(main, tt.main) {
				t.Errorf("the main queue holds %v, want %v", main, tt.main)
			}
		})
	}
}

// keyNumber returns the number i of testKey(i).
func keyNumber(k Key) int {
	for f, name := range fileNames {
		if name == k.File {
			return int(k.Offset/1000)*len(fileNames) + f
		}
	}
	return -1
}

// getter is a cache of blocks for walkMisses.
type getter func(key Key, read func() ([]byte, error)) (release func(), err error)

// walkMisses reads hot blocks twice, and then walks over many more blocks
// than the budget holds, with a read of one hot block after every few blocks
// of the walk. It returns the hot blocks that it reads again after the walk.
func walkMisses(get getter) ([]int, error) {
	const hot, walk = 24, 2000
	reads := 0
	read := func(n int) error {
		k := testKey(n)
		release, err := get(k, func() ([]byte, error) {
			reads++
			return blockBytes(k, blockLen), nil
		})
		if err != nil {
			return err
		}
		release()
		return nil
	}
	for range 2 {
		for n := range hot {
			if err := read(n); err != nil {
				return nil, err
			}
		}
	}
	for i := range walk {
		if err := read(hot + i); err != nil {
			return nil, err
		}
		if i%4 == 0 {
			if err := read(i / 4 % hot); err != nil {
				return nil, err
			}
		}
	}
	var missed []int
	for n := range hot {
		before := reads
		if err := read(n); err != nil {
			return nil, err
		}
		if reads != before {
			missed = append(missed, n)
		}
	}
	return missed, nil
}

// walkBudget holds 64 blocks of blockLen.
const walkBudget = 64 * 200

func TestAWalkDoesNotDropTheBlocksInSteadyUse(t *testing.T) {
	c := New(walkBudget)
	missed, err := walkMisses(func(key Key, read func() ([]byte, error)) (func(), error) {
		h, err := c.Get(key, read)
		return h.Release, err
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(missed) > 0 {
		t.Fatalf("the walk drops the hot blocks %v", missed)
	}
}

func TestTheCheckOfAWalkFindsACacheThatDropsTheOldestBlock(t *testing.T) {
	// A cache that drops the least recently used block loses the hot blocks
	// to the walk.
	lru := newLRU(walkBudget)
	missed, err := walkMisses(lru.get)
	if err != nil {
		t.Fatal(err)
	}
	if len(missed) == 0 {
		t.Fatal("the check does not find that a walk drops hot blocks from a cache that drops the least recently used block")
	}
}

// lru is a cache that drops the least recently used block.
type lru struct {
	budget, bytes int64
	order         []Key // from the least recently used
	blocks        map[Key][]byte
}

func newLRU(budget int64) *lru { return &lru{budget: budget, blocks: map[Key][]byte{}} }

func (l *lru) get(key Key, read func() ([]byte, error)) (func(), error) {
	if _, ok := l.blocks[key]; ok {
		l.order = slices.DeleteFunc(l.order, func(k Key) bool { return k == key })
		l.order = append(l.order, key)
		return func() {}, nil
	}
	data, err := read()
	if err != nil {
		return nil, err
	}
	charge := int64(len(data)) + BlockCharge
	for l.bytes+charge > l.budget && len(l.order) > 0 {
		old := l.order[0]
		l.order = l.order[1:]
		l.bytes -= int64(len(l.blocks[old])) + BlockCharge
		delete(l.blocks, old)
	}
	l.blocks[key] = data
	l.bytes += charge
	l.order = append(l.order, key)
	return func() {}, nil
}

func TestABlockLargerThanATenthOfTheBudgetIsNotKept(t *testing.T) {
	c := New(10000)
	for _, tt := range []struct {
		size  int
		reads int
	}{
		{1000 - BlockCharge, 1},
		{1000 - BlockCharge + 1, 2},
		{1 << 20, 2},
	} {
		reads := 0
		k := testKey(tt.size)
		for range 2 {
			h, err := get(c, k, tt.size, &reads)
			if err != nil {
				t.Fatal(err)
			}
			h.Release()
		}
		if reads != tt.reads {
			t.Errorf("a block of %d bytes: %d reads, want %d", tt.size, reads, tt.reads)
		}
		if err := checkCache(c); err != nil {
			t.Fatal(err)
		}
	}
}

func TestABudgetOfZeroKeepsNoBlock(t *testing.T) {
	c := New(0)
	reads := 0
	for range 2 {
		h, err := get(c, testKey(1), 0, &reads)
		if err != nil {
			t.Fatal(err)
		}
		h.Release()
	}
	if reads != 2 || c.Bytes() != 0 {
		t.Fatalf("%d reads and %d bytes, want 2 reads and 0 bytes", reads, c.Bytes())
	}
}

func TestNewTakesNoMemoryForTheBudget(t *testing.T) {
	// A budget of a PiB cannot be taken.
	c := New(1 << 50)
	if cap(c.entries) != 0 || cap(c.free) != 0 || c.Bytes() != 0 {
		t.Fatalf("a new cache holds %d entries and %d bytes", cap(c.entries), c.Bytes())
	}
	h, err := get(c, testKey(1), 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	h.Release()
	if c.Bytes() != 10+BlockCharge {
		t.Fatalf("the cache counts %d bytes for one block of 10 bytes", c.Bytes())
	}
}

// Two readers of one block append to its bytes into arrays of their own,
// also when the bytes that read returned have room past their length.
func TestAppendsToTheBytesOfABlockDoNotShareAnArray(t *testing.T) {
	c := New(2000)
	read := func() ([]byte, error) { return append(make([]byte, 0, 64), "block"...), nil }
	h1, err := c.Get(testKey(1), read)
	if err != nil {
		t.Fatal(err)
	}
	defer h1.Release()
	h2, err := c.Get(testKey(1), read)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Release()
	a := append(h1.Bytes(), '1')
	b := append(h2.Bytes(), '2')
	if string(a) != "block1" || string(b) != "block2" {
		t.Errorf("the appends of two readers of one block are %q and %q, want block1 and block2", a, b)
	}
}

func TestABlockThatAHandleHoldsIsNotDropped(t *testing.T) {
	c := New(2000)
	var held []Handle
	for n := range 10 {
		h, err := get(c, testKey(n), blockLen, nil)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, h)
	}
	reads := 0
	for range 2 {
		h, err := get(c, testKey(10), blockLen, &reads)
		if err != nil {
			t.Fatal(err)
		}
		h.Release()
	}
	if reads != 2 {
		t.Fatalf("a block with no room: %d reads, want 2, because it is not kept", reads)
	}
	if err := checkCache(c); err != nil {
		t.Fatal(err)
	}
	for n := range held {
		if !bytes.Equal(held[n].Bytes(), blockBytes(testKey(n), blockLen)) {
			t.Fatalf("the bytes of the held block %d changed", n)
		}
	}
	held[3].Release()
	var dropped []Key
	c.onDrop = func(k Key) { dropped = append(dropped, k) }
	h, err := get(c, testKey(10), blockLen, nil)
	if err != nil {
		t.Fatal(err)
	}
	h.Release()
	if !slices.Equal(dropped, []Key{testKey(3)}) {
		t.Fatalf("dropped %v, want only the block that no handle holds", dropped)
	}
	for i := range held {
		held[i].Release()
	}
	if err := checkCache(c); err != nil {
		t.Fatal(err)
	}
}

func TestAReadErrorIsNotKept(t *testing.T) {
	c := New(2000)
	errRead := errors.New("read failed")
	reads := 0
	for range 2 {
		_, err := c.Get(testKey(1), func() ([]byte, error) {
			reads++
			return nil, errRead
		})
		if !errors.Is(err, errRead) {
			t.Fatalf("Get returns %v, want the error of the read", err)
		}
	}
	if reads != 2 {
		t.Fatalf("%d reads, want 2", reads)
	}
	if err := checkCache(c); err != nil {
		t.Fatal(err)
	}
	if len(c.loads) != 0 {
		t.Fatal("a failed read stays in the reads that run")
	}
}

func TestASecondReleasePanics(t *testing.T) {
	c := New(2000)
	h, err := get(c, testKey(1), blockLen, nil)
	if err != nil {
		t.Fatal(err)
	}
	other := h
	h.Release()
	h.Release() // the zero Handle
	defer func() {
		if recover() == nil {
			t.Fatal("a Release of a copy of a released Handle does not panic")
		}
	}()
	other.Release()
}

// missTogether makes n readers miss one block at the same time: read runs
// while the n-1 other readers wait for it. It returns the result of each
// reader, and the number of reads.
func missTogether(t *testing.T, c *Cache, n int, read func() ([]byte, error)) ([]Handle, []error, int) {
	t.Helper()
	var waiting atomic.Int32
	allWaiting := make(chan struct{})
	c.onWait = func(Key) {
		if waiting.Add(1) == int32(n-1) {
			close(allWaiting)
		}
	}
	var reads atomic.Int32
	handles := make([]Handle, n)
	errs := make([]error, n)
	calls := testworkers.Start(n, func(i int) error {
		defer func() {
			if v := recover(); v != nil {
				errs[i] = fmt.Errorf("panic: %v", v)
			}
		}()
		handles[i], errs[i] = c.Get(testKey(1), func() ([]byte, error) {
			reads.Add(1)
			<-allWaiting
			return read()
		})
		return nil
	})
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	c.onWait = nil
	return handles, errs, int(reads.Load())
}

func TestReadersThatMissOneBlockCauseOneRead(t *testing.T) {
	const n = 8
	c := New(2000)
	want := blockBytes(testKey(1), blockLen)
	handles, errs, reads := missTogether(t, c, n, func() ([]byte, error) { return slices.Clone(want), nil })
	if reads != 1 {
		t.Fatalf("%d readers that miss one block cause %d reads", n, reads)
	}
	for i := range handles {
		if errs[i] != nil || !bytes.Equal(handles[i].Bytes(), want) {
			t.Fatalf("reader %d: error %v, or wrong bytes", i, errs[i])
		}
	}
	if c.entries[handles[0].slot].refs != n {
		t.Fatalf("the block has %d holders, want %d", c.entries[handles[0].slot].refs, n)
	}
	for i := range handles {
		handles[i].Release()
	}
	if err := checkCache(c); err != nil {
		t.Fatal(err)
	}
	if c.pinnedBytes != 0 {
		t.Fatal("the block stays held after every release")
	}
}

func TestReadersThatMissOneBlockGetTheErrorOfTheRead(t *testing.T) {
	const n = 8
	c := New(2000)
	errRead := errors.New("read failed")
	_, errs, reads := missTogether(t, c, n, func() ([]byte, error) { return nil, errRead })
	if reads != 1 {
		t.Fatalf("%d reads, want 1", reads)
	}
	for i, err := range errs {
		if !errors.Is(err, errRead) {
			t.Fatalf("reader %d gets %v, want the error of the read", i, err)
		}
	}
	if err := checkCache(c); err != nil {
		t.Fatal(err)
	}
}

func TestReadersThatWaitForAReadThatPanicsGetAnError(t *testing.T) {
	const n = 8
	c := New(2000)
	_, errs, reads := missTogether(t, c, n, func() ([]byte, error) { panic("the read panics") })
	if reads != 1 {
		t.Fatalf("%d reads, want 1", reads)
	}
	panicked, failed := 0, 0
	for _, err := range errs {
		switch {
		case err != nil && strings.HasPrefix(err.Error(), "panic: the read panics"):
			panicked++
		case err != nil && strings.Contains(err.Error(), "panicked"):
			failed++
		}
	}
	if panicked != 1 || failed != n-1 {
		t.Fatalf("%d readers panic and %d get an error, want 1 and %d: %v", panicked, failed, n-1, errs)
	}
	reads = 0
	h, err := c.Get(testKey(1), func() ([]byte, error) { reads++; return []byte{1}, nil })
	if err != nil || reads != 1 {
		t.Fatalf("a Get after the panic: %v, %d reads", err, reads)
	}
	h.Release()
}

func TestReadersOnManyGoroutines(t *testing.T) {
	c := New(8000)
	var mu sync.Mutex
	reads := 0
	err := testworkers.EachOn(8, 8, func(w int) error {
		r := rand.New(rand.NewPCG(uint64(w), 3))
		var held []Handle
		defer func() {
			for i := range held {
				held[i].Release()
			}
		}()
		for range 2000 {
			n := r.IntN(120)
			k := testKey(n)
			h, err := c.Get(k, func() ([]byte, error) {
				mu.Lock()
				reads++
				mu.Unlock()
				return blockBytes(k, n%5*50), nil
			})
			if err != nil {
				return err
			}
			if !bytes.Equal(h.Bytes(), blockBytes(k, n%5*50)) {
				return fmt.Errorf("block %d has the wrong bytes", n)
			}
			if c.Bytes() > 8000 {
				return fmt.Errorf("the cache holds %d bytes, more than its budget", c.Bytes())
			}
			held = append(held, h)
			if len(held) > 2 {
				held[0].Release()
				held = held[1:]
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := checkCache(c); err != nil {
		t.Fatal(err)
	}
	if c.pinnedBytes != 0 || len(c.loads) != 0 {
		t.Fatal("blocks stay held, or reads stay running, after every reader returned")
	}
	if reads >= 8*2000 {
		t.Fatal("no Get hits the cache")
	}
}

func TestKeysOfDifferentStoresDoNotAlias(t *testing.T) {
	c := New(8000)
	name := fileNames[0]
	k1 := Key{Store: 1, File: name, Offset: 1000, Kind: 1}
	k2 := Key{Store: 2, File: name, Offset: 1000, Kind: 1}
	want1 := []byte("store-1-block")
	want2 := []byte("store-2-block")
	reads := 0
	h1, err := c.Get(k1, func() ([]byte, error) {
		reads++
		return slices.Clone(want1), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h1.Release()
	h2, err := c.Get(k2, func() ([]byte, error) {
		reads++
		return slices.Clone(want2), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Release()
	if reads != 2 {
		t.Fatalf("reads = %d, want 2: identical File/Offset/Kind with different Store must not alias", reads)
	}
	if !bytes.Equal(h1.Bytes(), want1) || !bytes.Equal(h2.Bytes(), want2) {
		t.Fatalf("got %q and %q, want %q and %q", h1.Bytes(), h2.Bytes(), want1, want2)
	}
}

// TestAPeekChangesNoBlockOfTheCache fills a cache, and peeks at each block
// that it holds and at more blocks that it does not hold. A peek of a held
// block returns a copy of it with no read, and a peek of a missing block
// reads it. No peek keeps, drops, or moves a block, or counts a hit or a
// miss: the cache drops the same blocks after the peeks as with no peek.
func TestAPeekChangesNoBlockOfTheCache(t *testing.T) {
	fill := func(peek bool) []Key {
		c := New(2000)
		for n := range 8 {
			h, err := get(c, testKey(n), blockLen, nil)
			if err != nil {
				t.Fatal(err)
			}
			h.Release()
		}
		if peek {
			hits, misses, drops := c.Counts()
			bytesBefore := c.Bytes()
			for n := range 40 {
				reads := 0
				h, err := c.Peek(testKey(n), func() ([]byte, error) {
					reads++
					return blockBytes(testKey(n), blockLen), nil
				})
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(h.Bytes(), blockBytes(testKey(n), blockLen)) {
					t.Fatalf("the peek of the block %d returned the wrong bytes", n)
				}
				if want := 0; n >= 8 {
					want = 1
					if reads != want {
						t.Fatalf("the peek of the missing block %d read it %d times, want once", n, reads)
					}
				} else if reads != want {
					t.Fatalf("the peek of the held block %d read it %d times, want none", n, reads)
				}
				if n < 8 {
					// The peek returns a copy: a change of it changes
					// no block of the cache.
					h.Bytes()[0]++
					if !bytes.Equal(c.entries[c.slots[testKey(n)]].data, blockBytes(testKey(n), blockLen)) {
						t.Fatalf("a change of the bytes of the peek of the block %d changed the block of the cache", n)
					}
				}
				h.Release()
			}
			if h2, m2, d2 := c.Counts(); h2 != hits || m2 != misses || d2 != drops || c.Bytes() != bytesBefore {
				t.Fatalf("the peeks changed the counts from %d, %d, %d to %d, %d, %d, and the bytes from %d to %d", hits, misses, drops, h2, m2, d2, bytesBefore, c.Bytes())
			}
			if err := checkCache(c); err != nil {
				t.Fatal(err)
			}
		}
		var dropped []Key
		c.onDrop = func(k Key) { dropped = append(dropped, k) }
		for n := 8; n < 16; n++ {
			h, err := get(c, testKey(n), blockLen, nil)
			if err != nil {
				t.Fatal(err)
			}
			h.Release()
		}
		return dropped
	}
	if with, without := fill(true), fill(false); !slices.Equal(with, without) || len(without) == 0 {
		t.Fatalf("after the peeks, the cache dropped %v, and with no peek %v, want the same blocks", with, without)
	}
}
