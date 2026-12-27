package engine

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// heldMem is a memtable as the snapshots read it: in memory, or in its file
// after it moved. All non-atomic fields are guarded exclusively by owner's
// versionState.mu; pinPool stores its own list links and accounting in pinNode.
type heldMem struct {
	owner *Engine

	// src is the form that a read reads. The move changes it in one store.
	src atomic.Pointer[memSource]

	// The fields below are guarded by owner.versions.mu.

	// refs is the number of the snapshots that hold the memtable.
	refs int
	// state says where the memtable is after its flush.
	state pinState
	// size is the memory of the memtable when its flush ended.
	size int64
	// node is the pinPool entry created when the memtable is pinned, or nil.
	node *pinNode
	// path and fileSize are the path and the size of the file of the
	// memtable after it moved.
	path     string
	fileSize int64
}

// pinNodeState is the lifecycle state of a pinNode inside pinPool.
type pinNodeState uint8

const (
	// pinNodeRemoved is unlinked and counted in neither memory nor movingBytes.
	pinNodeRemoved pinNodeState = iota
	// pinNodeQueued is linked in the FIFO list and counted in memory.
	pinNodeQueued
	// pinNodeMoving is unlinked and counted in both memory and movingBytes.
	pinNodeMoving
	// pinNodeParked is unlinked and counted in memory after a move did not
	// complete.
	pinNodeParked
)

// pinNode is owned exclusively by pinPool. owner, held, and size are
// immutable after construction; prev, next, and state are guarded strictly by
// pinPool.mu.
type pinNode struct {
	owner *Engine
	held  *heldMem
	size  int64

	prev, next *pinNode
	state      pinNodeState
}

// memSource is a form of a memtable: the memtable m in memory, or its moved
// form mv.
type memSource struct {
	m  *memtable.Memtable
	mv *memtable.Moved
}

// pinState says where a memtable is after its flush.
type pinState uint8

const (
	// unflushed is a memtable whose flush did not end.
	unflushed pinState = iota
	// inMemory is a pinned memtable in memory.
	inMemory
	// moving is a pinned memtable that the move writes into a file. Reads
	// still read it in memory.
	moving
	// moved is a pinned memtable that reads read from its file.
	moved
	// dropped is a flushed memtable that no snapshot holds.
	dropped
)

// pins are the pinned memtables of one Engine: the flushed memtables that
// snapshots hold. versionState.mu guards all fields.
type pins struct {
	// list holds the pinned memtables, from the oldest flush.
	list []*heldMem
	// memory is the memory of the pinned memtables in memory, also while
	// they move, and disk is the bytes of the files of the moved ones.
	memory, disk int64
}

// spillGate serializes pinned-memtable spills for one Engine, tracks whether
// the temporary area was ensured during this open, and makes Close wait for
// any cross-store spill of this Engine to finish before cleanup.
//
// Lock order: lock of the owner around Write -> Engine.writeMu ->
// stepGate.mu -> spillGate.mu -> versionState.mu -> pinPool.mu / memPool.mu.
// spillGate runs no caller closure while holding mu.
type spillGate struct {
	mu sync.Mutex
	// tempMade is true after the first move of the open made sure that the
	// temporary area exists.
	tempMade bool
}

func (g *spillGate) lock()   { g.mu.Lock() }
func (g *spillGate) unlock() { g.mu.Unlock() }

// ensureTemp makes the temporary area at dir when it does not exist, and then
// syncs enginePath so the directory entry is durable. It checks once per open.
// The caller holds mu.
func (g *spillGate) ensureTemp(fsys *disk.FS, enginePath, dir string) error {
	if g.tempMade {
		return nil
	}
	_, err := fsys.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if err := fsys.Mkdir(dir); err != nil {
			return err
		}
		if err := fsys.SyncDir(enginePath); err != nil {
			return err
		}
	case err != nil:
		return err
	}
	g.tempMade = true
	return nil
}

// pinPool tracks in-memory pinned memtables across all stores attached to a
// Pool in FIFO flush order and spills the oldest across the pool whenever total
// pinned memory exceeds limit.
//
// Invariant: a node is linked in head..tail if and only if its state is
// pinNodeQueued.
//
// Lock ordering: stepGate.mu -> spillGate.mu -> versionState.mu -> pinPool.mu
// -> memlimit.Account.mu. pinPool never reads any Engine or heldMem field and
// never acquires an Engine lock while holding mu.
type pinPool struct {
	limit int64
	acct  *memlimit.Account

	mu          sync.Mutex
	head, tail  *pinNode
	memory      int64
	movingBytes int64
}

func newPinPool(limit int64, budget *memlimit.Budget) *pinPool {
	return &pinPool{
		limit: limit,
		acct:  budget.Account(memlimit.PinnedMemtables),
	}
}

func (p *pinPool) closeAccount() {
	p.mu.Lock()
	p.acct.Close()
	p.mu.Unlock()
}

// Memory returns the total in-memory pinned memtable bytes across the pool.
func (p *pinPool) Memory() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.memory
}

// add records held in the pool after its flush ends, returning the pinNode
// that represents it. The caller holds owner's versionState.mu.
func (p *pinPool) add(owner *Engine, held *heldMem, size int64) *pinNode {
	n := &pinNode{owner: owner, held: held, size: size}
	p.mu.Lock()
	p.memory += size
	p.acct.Add(size)
	p.pushTail(n)
	n.state = pinNodeQueued
	p.mu.Unlock()
	return n
}

// remove removes n from the pool when unpinned or moved to disk.
func (p *pinPool) remove(n *pinNode) {
	p.mu.Lock()
	switch n.state {
	case pinNodeQueued:
		p.unlink(n)
		p.memory -= n.size
		p.acct.Add(-n.size)
		n.state = pinNodeRemoved
	case pinNodeMoving:
		p.memory -= n.size
		p.movingBytes -= n.size
		p.acct.Add(-n.size)
		n.state = pinNodeRemoved
	case pinNodeParked:
		p.memory -= n.size
		p.acct.Add(-n.size)
		n.state = pinNodeRemoved
	case pinNodeRemoved:
	}
	p.mu.Unlock()
}

// clearMoving clears the in-flight moving accounting on n if a move did not
// complete (for example, because the owning store closed or broke).
func (p *pinPool) clearMoving(n *pinNode) {
	p.mu.Lock()
	switch n.state {
	case pinNodeMoving:
		p.movingBytes -= n.size
		n.state = pinNodeParked
	case pinNodeQueued, pinNodeParked, pinNodeRemoved:
	}
	p.mu.Unlock()
}

// claimOldest removes and returns the oldest inMemory pinned memtable across
// the pool when total non-moving pinned memory exceeds limit. Returns nil when
// within limit or no eligible memtable remains.
func (p *pinPool) claimOldest(limit int64) (*pinNode, *memtable.Memtable) {
	for {
		p.mu.Lock()
		if p.memory-p.movingBytes <= limit || p.head == nil {
			p.mu.Unlock()
			return nil, nil
		}
		n := p.head
		p.unlink(n)
		n.state = pinNodeMoving
		p.movingBytes += n.size
		p.mu.Unlock()

		m, ok := n.owner.versions.beginPinMove(n.held)
		if !ok {
			// beginPinMove rejects only after unpin or Close already removed n.
			continue
		}
		return n, m
	}
}

func (p *pinPool) pushTail(n *pinNode) {
	n.prev, n.next = p.tail, nil
	if p.tail != nil {
		p.tail.next = n
	} else {
		p.head = n
	}
	p.tail = n
}

func (p *pinPool) unlink(n *pinNode) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		p.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		p.tail = n.prev
	}
	n.prev, n.next = nil, nil
}

func newHeldMem(owner *Engine, m *memtable.Memtable) *heldMem {
	h := &heldMem{owner: owner}
	h.src.Store(&memSource{m: m})
	return h
}

// get returns what the memtable knows of key at the number n.
func (h *heldMem) get(key []byte, n uint64) (base.Item, memtable.Lookup, error) {
	src := h.src.Load()
	if src.mv != nil {
		return src.mv.Get(key, n)
	}
	it, l := src.m.Get(key, n)
	return it, l, nil
}

// walk returns an iterator over the keys of r at the number n, and the range
// deletions of the memtable at n that overlap r, which hide the keys of the
// older places.
func (h *heldMem) walk(n uint64, r base.Range) (base.Iterator, *memtable.Deletions) {
	src := h.src.Load()
	if src.mv != nil {
		it := src.mv.Walk(n, r)
		return it, it.Deletions()
	}
	it := src.m.Walk(n, r)
	return it, it.Deletions()
}

// removeMoved removes the files of the moved memtables at paths. After a
// break, it removes nothing, and returns the first error.
func (e *Engine) removeMoved(paths []string) error {
	var err error
	for _, p := range paths {
		err = base.JoinErr(err, e.fs.Remove(p))
	}
	return err
}

// movePinned moves the oldest pinned memtables in memory across the pool to
// files in their owning stores' temporary areas, until the pool's pinned
// memory is not above PinnedMemtableMemoryMax. The step that ends a flush
// calls it: only the end of a flush adds to the memory of the pinned
// memtables. Errors moving a sibling store's memtable break only that sibling
// store and do not fail the caller's step.
func (e *Engine) movePinned() error {
	for !noMove.Load() {
		limit := e.pinPool.limit
		if !e.sharedPool {
			limit = e.fixed.PinnedMemtableMemoryMax
		}
		n, m := e.pinPool.claimOldest(limit)
		if n == nil {
			return nil
		}
		if err := n.owner.move(n, m); err != nil && n.owner == e {
			return err
		}
	}
	return nil
}

// move writes the memtable m of n into a file of the temporary area, and
// then makes the reads of n.held read the file, in one change. When the last
// snapshot of n.held closed while the move wrote the file, move removes the
// file. A failure breaks the owning engine.
func (e *Engine) move(n *pinNode, m *memtable.Memtable) error {
	e.spill.lock()
	defer e.spill.unlock()

	if !e.versions.isPinMoving(n.held) {
		// isPinMoving rejects only after unpin or Close already removed n.
		return nil
	}
	if err := e.fs.Err(); err != nil {
		e.pinPool.clearMoving(n)
		return err
	}

	moveHook(moveStarts)
	mv, path, size, err := e.writeMoved(m)
	if err != nil {
		err = e.fs.Fail(fmt.Errorf("the move of the memtable of the batches up to %d: %w", m.Last(), err))
		e.pinPool.clearMoving(n)
		return err
	}
	moveHook(beforeMoveSwitch)
	gone := false
	if splitMove.Load() {
		gone = e.versions.tryHidePinForSplit(n.held, emptyMemtable(e.fixed))
		if !gone {
			moveHook(betweenMoveChanges)
		}
	}
	if !gone {
		gone = e.versions.commitPinMove(n, mv, path, size)
	}
	moveHook(afterMoveSwitch)
	if gone {
		return e.removeMoved([]string{path})
	}
	return nil
}

// emptyMemtable returns a frozen memtable with no batch.
func emptyMemtable(f base.Fixed) *memtable.Memtable {
	m := memtable.New(f)
	m.Freeze()
	return m
}

// writeMoved writes the moved form of the memtable m into a data file of the
// temporary area, and opens it. It returns the moved memtable, and the path
// and the size of the file. The caller holds e.spill.
func (e *Engine) writeMoved(m *memtable.Memtable) (*memtable.Moved, string, int64, error) {
	dir := filepath.Join(e.path, manifest.TempDir)
	if err := e.spill.ensureTemp(e.fs, e.path, dir); err != nil {
		return nil, "", 0, err
	}
	f, err := e.fs.Create(filepath.Join(dir, fmt.Sprintf("%d%s", m.Last(), manifest.TempSuffix)))
	if err != nil {
		return nil, "", 0, err
	}
	temp := f.Name()
	w, err := datafile.NewWriter(f, datafile.Options{
		Version:    datafile.FormatVersion1,
		Fixed:      e.fixed,
		Group:      noGroup,
		NoFilter:   true,
		Generation: m.Last(),
	})
	if err != nil {
		return nil, "", 0, err
	}
	if err := m.WriteMoved(w); err != nil {
		return nil, "", 0, errors.Join(err, w.Abort())
	}
	res, err := w.Finish()
	if err != nil {
		return nil, "", 0, err
	}
	path := filepath.Join(dir, res.Name.String())
	if err := e.fs.Rename(temp, path); err != nil {
		return nil, "", 0, err
	}
	rd, err := datafile.Open(e.fs, &tempFile{fs: e.fs, path: path, size: res.Size}, e.storeID, res.Name, res.TailChecksum, e.blocks)
	if err != nil {
		return nil, "", 0, err
	}
	mv, err := memtable.OpenMoved(func(r base.Range) base.Iterator { return rd.Iter(r) }, e.fs.Fail)
	if err != nil {
		return nil, "", 0, err
	}
	return mv, path, res.Size, nil
}

// noGroup is the function of the groups of the keys of a moved memtable,
// whose keys are not the keys of the owner: one group of every key.
func noGroup([]byte) int { return 0 }

// tempFile is a datafile.File of a moved memtable. It opens the file for
// each read, so that a moved memtable keeps no file open.
type tempFile struct {
	fs   *disk.FS
	path string
	size int64
}

var _ datafile.File = (*tempFile)(nil)

// ReadAt reads len(p) bytes from the offset off.
func (f *tempFile) ReadAt(p []byte, off int64) error {
	r, err := f.fs.Open(f.path)
	if err != nil {
		return err
	}
	err = r.ReadAt(p, off)
	return base.JoinErr(err, r.Close())
}

// Size returns the size of the file that its writer wrote.
func (f *tempFile) Size() int64 { return f.size }

// PinnedBytes returns the bytes that snapshots keep out of the current
// state. memory is the memory of the pinned memtables that did not move.
// disk is the bytes of the files of the moved memtables, and of the data
// files and the value files that snapshots and copies of the durable state
// keep and the current state does not name.
func (e *Engine) PinnedBytes() (memory, disk int64) {
	memory, disk = e.versions.pinnedBytes()
	return memory, disk + int64(e.dir.HeldBytes())
}
