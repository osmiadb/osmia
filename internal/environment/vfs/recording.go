//go:build osmiatest

package vfs

import (
	"fmt"
	"path/filepath"
	"slices"
	"syscall"
)

// Recording is a disk in memory that records each change and each sync. It
// rebuilds the disk that a crash leaves at any boundary of the recording.
//
// The recording is the list of the operations (Op) that changed the disk or
// synced it, in the order that they happened. A boundary is a position in
// that list: boundary b is the point after the first b operations, and before
// the rest. Boundary 0 is the start, and boundary len(Ops()) is now. Each
// write and each sync ends at a boundary.
//
// At a crash, the disk keeps each operation that was durable at the boundary.
// An operation is durable when a later sync covers it:
//
//   - a write or a truncate of a file is durable after a sync of that file,
//   - a creation, a removal, a rename, or a link of a name is durable after a
//     sync of the directory that holds the name. A rename changes two names.
//     When they are in two directories, each name is durable after a sync of
//     its own directory.
//
// A sync of a file that failed (FailSync) covers nothing, and no later sync
// covers the operations before it: the operating system can take the data that
// it did not write as written. Only a new write of the same data makes the
// data durable.
//
// A Crash decides what the disk keeps of each operation that was not durable:
// all of it, none of it, or, for a write, only the first bytes of its data.
// The disk after the crash applies the operations that it keeps in the order
// of the recording.
//
// This model can lose more than a real file system loses. So code that passes
// on a Recording syncs each file and each directory that it changes.
//
// The disk at the start of the recording is durable.
type Recording struct {
	// Mem is the disk now. Its record appends to ops.
	*Mem
	// start is the disk at the start of the recording.
	start *Mem
	// ops is the recording. Mem.mu guards it.
	ops []Op
}

// NewRecording returns a Recording that starts from a copy of the disk start.
func NewRecording(start *Mem) *Recording {
	base := start.Clone()
	r := &Recording{Mem: base.Clone(), start: base}
	r.record = func(op Op) { r.ops = append(r.ops, op) }
	return r
}

// Ops returns the recording. The operations share their Data with the
// Recording, and the caller must not change it.
func (r *Recording) Ops() []Op {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.ops)
}

// At returns a Recording that goes on from the boundary: the process stopped
// there, and the operating system runs on. Its disk has every operation before
// the boundary, and has no open files and no locks. The operations that were
// not durable at the boundary are still not durable. r does not change.
func (r *Recording) At(boundary int) (*Recording, error) {
	disk, err := r.Crash(boundary, KeepUnsynced)
	if err != nil {
		return nil, err
	}
	n := &Recording{Mem: disk, start: r.start, ops: r.Ops()[:boundary]}
	n.record = func(op Op) { n.ops = append(n.ops, op) }
	return n, nil
}

// FailSync records a sync of the file at name that failed. The caller returns
// the error of the sync.
func (r *Recording) FailSync(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := clean(name)
	n, err := r.walk(p)
	if err == nil && n.dir {
		err = syscall.EISDIR
	}
	if err != nil {
		return pathError("sync", name, err)
	}
	r.emit(Op{Kind: OpSyncFailed, Path: p, node: n.id})
	return nil
}

// Fate is what the disk keeps of an operation that was not durable at a
// crash. The zero value loses the operation.
type Fate struct {
	// Keep reports that the operation reaches the disk.
	Keep bool
	// Torn, when it is not zero, makes a write that reaches the disk keep
	// only the first Torn bytes of its data. It must be less than the length
	// of the data.
	Torn int
}

// A Crash decides the fate of each operation that was not durable at the
// boundary of a crash. Recording.Crash calls it once for each such operation,
// in the order of the recording. i is the index of op in the recording.
type Crash func(i int, op Op) Fate

// LoseUnsynced is the Crash of a power loss: the disk keeps only what was
// durable.
func LoseUnsynced(int, Op) Fate { return Fate{} }

// KeepUnsynced is the Crash of a process that stops while the operating system
// keeps running: the disk keeps every operation.
func KeepUnsynced(int, Op) Fate { return Fate{Keep: true} }

// Crash returns the disk that a crash at the boundary leaves. The disk is a
// new Mem, with no open files and no locks. The Recording does not change.
func (r *Recording) Crash(boundary int, c Crash) (*Mem, error) {
	r.mu.Lock()
	ops := r.ops
	nextID := r.nextID
	r.mu.Unlock()
	if boundary < 0 || boundary > len(ops) {
		return nil, fmt.Errorf("boundary %d is not in the recording, which has the boundaries 0 to %d", boundary, len(ops))
	}
	return crashed(r.start, ops[:boundary], nextID, c)
}

// crashed returns the disk that a crash after the operations ops leaves, from
// the disk start. The new disk gives the numbers from nextID to its new
// nodes. Nothing changes start while crashed runs.
func crashed(start *Mem, ops []Op, nextID uint64, c Crash) (*Mem, error) {
	nextSync, altSync := syncTargets(ops)
	cr := &Crasher{start: start, ops: ops, nextID: nextID, nextSync: nextSync, altSync: altSync}
	return cr.Crash(len(ops), c)
}

// syncTargets returns, for each operation in ops, the index of the next sync
// that covers its primary target (nextSync) and, for OpRename, its destination
// directory (altSync). Operations with no covering sync in ops receive
// len(ops).
func syncTargets(ops []Op) (nextSync, altSync []int) {
	n := len(ops)
	nextSync = make([]int, n)
	altSync = make([]int, n)
	last := map[uint64]int{}
	syncAfter := func(id uint64) int {
		if s, ok := last[id]; ok {
			return s
		}
		return n
	}
	for i := n - 1; i >= 0; i-- {
		op := ops[i]
		nextSync[i] = n
		altSync[i] = n
		switch op.Kind {
		case OpSync, OpSyncDir:
			last[op.node] = i
		case OpSyncFailed:
			delete(last, op.node)
		case OpWrite, OpTruncate:
			nextSync[i] = syncAfter(op.node)
		case OpCreate, OpMkdir, OpRemove:
			nextSync[i] = syncAfter(op.dir)
		case OpLink:
			nextSync[i] = syncAfter(op.newDir)
		case OpRename:
			nextSync[i] = syncAfter(op.dir)
			altSync[i] = syncAfter(op.newDir)
		}
	}
	return nextSync, altSync
}

// Crasher rebuilds crashes at many boundaries of one immutable snapshot of a
// Recording. It precomputes per-operation durability indices and periodic
// checkpoints of synced file bytes so repeated Crash calls do not replay
// already-synced file writes from the start. Safe for concurrent use.
type Crasher struct {
	start    *Mem
	ops      []Op
	nextID   uint64
	nextSync []int
	altSync  []int
	stride   int
	snaps    []map[uint64][]byte
}

// NewCrasher snapshots r and prepares a Crasher for repeated Crash calls
// against that snapshot. Later operations on r do not affect the Crasher.
func (r *Recording) NewCrasher() *Crasher {
	r.mu.Lock()
	ops := slices.Clone(r.ops)
	nextID := r.nextID
	r.mu.Unlock()
	start := r.start.Clone()
	n := len(ops)
	nextSync, altSync := syncTargets(ops)
	c := &Crasher{
		start:    start,
		ops:      ops,
		nextID:   nextID,
		nextSync: nextSync,
		altSync:  altSync,
	}
	// A checkpoint holds each operation on a file up to a sync of it, and an
	// operation before a failed sync is not in that order.
	if n < 512 || slices.ContainsFunc(ops, func(op Op) bool { return op.Kind == OpSyncFailed }) {
		return c
	}
	startFiles := map[uint64][]byte{}
	var collect func(nd *node)
	collect = func(nd *node) {
		if !nd.dir && len(nd.data) > 0 {
			startFiles[nd.id] = nd.data
		}
		for _, ch := range nd.entries {
			collect(ch)
		}
	}
	collect(start.root)
	// Cap checkpoints at 32 so snapshot memory stays bounded on long logs.
	c.stride = max(256, (n+31)/32)
	c.snaps = make([]map[uint64][]byte, (n-1)/c.stride+1)
	curFiles := map[uint64]*node{}
	pending := map[uint64][]int{}
	for i, op := range ops {
		if i > 0 && i%c.stride == 0 {
			snap := make(map[uint64][]byte, len(curFiles))
			for id, fn := range curFiles {
				fn.shared = len(fn.data) > 0
				snap[id] = fn.data
			}
			c.snaps[i/c.stride] = snap
		}
		switch op.Kind {
		case OpWrite, OpTruncate:
			pending[op.node] = append(pending[op.node], i)
		case OpSync:
			ps := pending[op.node]
			if len(ps) == 0 {
				continue
			}
			fn := curFiles[op.node]
			if fn == nil {
				d := startFiles[op.node]
				fn = &node{id: op.node, data: d, shared: len(d) > 0}
				curFiles[op.node] = fn
			}
			for _, j := range ps {
				pj := ops[j]
				if pj.Kind == OpWrite {
					fn.writeAt(pj.Data, pj.Offset)
				} else {
					fn.truncate(pj.Offset)
				}
			}
			pending[op.node] = ps[:0]
		case OpCreate, OpMkdir, OpLink, OpRename, OpRemove, OpSyncDir, OpSyncFailed:
		}
	}
	return c
}

// Crash returns the disk that a crash at boundary leaves, identical to
// Recording.Crash on the snapshot taken by NewCrasher.
func (c *Crasher) Crash(boundary int, crash Crash) (*Mem, error) {
	if boundary < 0 || boundary > len(c.ops) {
		return nil, fmt.Errorf("boundary %d is not in the recording, which has the boundaries 0 to %d", boundary, len(c.ops))
	}
	k := 0
	var snap map[uint64][]byte
	if len(c.snaps) > 0 {
		m := min(boundary/c.stride, len(c.snaps)-1)
		k = m * c.stride
		snap = c.snaps[m]
	}
	b := &rebuild{nodes: map[uint64]*node{}, crash: crash}
	disk := c.start.Clone()
	disk.nextID = c.nextID
	b.index(disk.root)
	for id, data := range snap {
		fn := b.get(id, false)
		fn.data = data
		fn.shared = len(data) > 0
		b.nodes[id] = fn
	}
	for i := range boundary {
		op := c.ops[i]
		if (op.Kind == OpWrite || op.Kind == OpTruncate) && c.nextSync[i] < k {
			continue
		}
		if err := b.apply(i, op, c.nextSync[i] < boundary, c.altSync[i] < boundary); err != nil {
			return nil, err
		}
	}
	return disk, nil
}

// rebuild holds the state of one Crash.
type rebuild struct {
	// nodes holds each node of the new disk by its number.
	nodes map[uint64]*node
	crash Crash
}

// index adds n, and each node under it, to b.nodes.
func (b *rebuild) index(n *node) {
	b.nodes[n.id] = n
	for _, c := range n.entries {
		b.index(c)
	}
}

// get returns the node of the number id, and makes it when the new disk does
// not have it.
func (b *rebuild) get(id uint64, dir bool) *node {
	n, ok := b.nodes[id]
	if !ok {
		n = &node{id: id, dir: dir}
		if dir {
			n.entries = map[string]*node{}
		}
		b.nodes[id] = n
	}
	return n
}

// apply applies to the new disk what it keeps of the operation op at index i.
func (b *rebuild) apply(i int, op Op, durable1, durable2 bool) error {
	decided := false
	var fate Fate
	// keep reports whether the disk keeps the part of op whose durability is
	// durable. It asks the Crash at most once for op.
	keep := func(durable bool) (bool, error) {
		if durable {
			return true, nil
		}
		if !decided {
			decided = true
			fate = b.crash(i, op)
			if err := checkFate(i, op, fate); err != nil {
				return false, err
			}
		}
		return fate.Keep, nil
	}
	switch op.Kind {
	case OpSync, OpSyncDir, OpSyncFailed:
		return nil
	case OpCreate, OpMkdir:
		n := b.get(op.node, op.Kind == OpMkdir)
		k, err := keep(durable1)
		if k {
			b.get(op.dir, true).entries[filepath.Base(op.Path)] = n
		}
		return err
	case OpWrite:
		k, err := keep(durable1)
		if k {
			data := op.Data
			if fate.Torn != 0 {
				data = data[:fate.Torn]
			}
			b.get(op.node, false).writeAt(data, op.Offset)
		}
		return err
	case OpTruncate:
		k, err := keep(durable1)
		if k {
			b.get(op.node, false).truncate(op.Offset)
		}
		return err
	case OpLink:
		k, err := keep(durable1)
		if k {
			b.get(op.newDir, true).entries[filepath.Base(op.NewPath)] = b.get(op.node, false)
		}
		return err
	case OpRename:
		n := b.get(op.node, false)
		k, err := keep(durable1)
		if err != nil {
			return err
		}
		if k {
			b.unlink(op.dir, filepath.Base(op.Path), op.node)
		}
		k, err = keep(durable2)
		if k {
			b.get(op.newDir, true).entries[filepath.Base(op.NewPath)] = n
		}
		return err
	case OpRemove:
		k, err := keep(durable1)
		if k {
			b.unlink(op.dir, filepath.Base(op.Path), op.node)
		}
		return err
	}
	return fmt.Errorf("operation %d has the unknown kind %v", i, op.Kind)
}

// unlink removes the name from the directory dir when the name holds the node
// id. The name holds another node when the disk lost an earlier operation on
// the name. Then the name stays.
func (b *rebuild) unlink(dir uint64, name string, id uint64) {
	d := b.get(dir, true)
	if n, ok := d.entries[name]; ok && n.id == id {
		delete(d.entries, name)
	}
}

// checkFate returns an error when fate is not a fate of the operation op at
// index i.
func checkFate(i int, op Op, fate Fate) error {
	switch {
	case fate.Torn == 0:
		return nil
	case op.Kind != OpWrite:
		return fmt.Errorf("the crash tears operation %d, %v, which is not a write", i, op)
	case !fate.Keep:
		return fmt.Errorf("the crash tears operation %d, %v, and does not keep it", i, op)
	case fate.Torn < 0 || fate.Torn >= len(op.Data):
		return fmt.Errorf("the crash tears operation %d, %v, at byte %d; a torn write keeps 1 to %d bytes", i, op, fate.Torn, len(op.Data)-1)
	}
	return nil
}
