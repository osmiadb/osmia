//go:build osmiatest

package vfs

import (
	"fmt"
	"path/filepath"
	"slices"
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
	b := &rebuild{ops: ops, lastSync: map[uint64]int{}, nodes: map[uint64]*node{}, crash: c}
	for i, op := range ops {
		if op.Kind == OpSync || op.Kind == OpSyncDir {
			b.lastSync[op.node] = i
		}
	}
	disk := start.Clone()
	disk.nextID = nextID
	b.index(disk.root)
	for i, op := range ops {
		if err := b.apply(i, op); err != nil {
			return nil, err
		}
	}
	return disk, nil
}

// rebuild holds the state of one Recording.Crash.
type rebuild struct {
	ops []Op
	// lastSync holds the index of the last sync of each node.
	lastSync map[uint64]int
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

// durable reports whether a sync of the node id follows the operation i.
func (b *rebuild) durable(i int, id uint64) bool {
	j, ok := b.lastSync[id]
	return ok && j > i
}

// apply applies to the new disk what it keeps of the operation op at index i.
func (b *rebuild) apply(i int, op Op) error {
	decided := false
	var fate Fate
	// keep reports whether the disk keeps the part of op that a sync of the
	// node id makes durable. It asks the Crash at most once for op.
	keep := func(id uint64) (bool, error) {
		if b.durable(i, id) {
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
	case OpSync, OpSyncDir:
		return nil
	case OpCreate, OpMkdir:
		n := b.get(op.node, op.Kind == OpMkdir)
		k, err := keep(op.dir)
		if k {
			b.get(op.dir, true).entries[filepath.Base(op.Path)] = n
		}
		return err
	case OpWrite:
		k, err := keep(op.node)
		if k {
			data := op.Data
			if fate.Torn != 0 {
				data = data[:fate.Torn]
			}
			b.get(op.node, false).writeAt(data, op.Offset)
		}
		return err
	case OpTruncate:
		k, err := keep(op.node)
		if k {
			b.get(op.node, false).truncate(op.Offset)
		}
		return err
	case OpLink:
		k, err := keep(op.newDir)
		if k {
			b.get(op.newDir, true).entries[filepath.Base(op.NewPath)] = b.get(op.node, false)
		}
		return err
	case OpRename:
		n := b.get(op.node, false)
		k, err := keep(op.dir)
		if err != nil {
			return err
		}
		if k {
			b.unlink(op.dir, filepath.Base(op.Path), op.node)
		}
		k, err = keep(op.newDir)
		if k {
			b.get(op.newDir, true).entries[filepath.Base(op.NewPath)] = n
		}
		return err
	case OpRemove:
		k, err := keep(op.dir)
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
