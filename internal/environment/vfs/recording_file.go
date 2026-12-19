//go:build osmiatest

package vfs

import (
	"cmp"
	"encoding/json/v2"
	"fmt"
	"slices"
)

// savedRecording is the form of a Recording as JSON: the disk at the start
// of the recording, and the operations. A Recording that is read from it
// rebuilds the same disk as the first one for each crash at each boundary.
type savedRecording struct {
	// Root is the number of the root directory of the disk at the start.
	Root uint64 `json:"root"`
	// Nodes holds each file and each directory of the disk at the start, in
	// the order of their numbers.
	Nodes []savedNode `json:"nodes"`
	// NextID is the number before the one of the next new node of the disk
	// after the last operation.
	NextID uint64 `json:"next_id"`
	// Ops holds the operations, in their order.
	Ops []savedOp `json:"ops"`
}

// savedNode is a file or a directory of a savedRecording.
type savedNode struct {
	ID  uint64 `json:"id"`
	Dir bool   `json:"dir,omitzero"`
	// Entries holds the number of the node of each name in a directory.
	Entries map[string]uint64 `json:"entries,omitempty"`
	// Data holds the data of a file.
	Data []byte `json:"data,omitempty"`
}

// savedOp is an Op of a savedRecording. Kind is the name of the kind, and
// the other fields are the fields of the Op.
type savedOp struct {
	Kind    string `json:"kind"`
	Path    string `json:"path"`
	NewPath string `json:"new_path,omitempty"`
	Offset  int64  `json:"offset,omitzero"`
	Data    []byte `json:"data,omitempty"`
	Node    uint64 `json:"node"`
	Dir     uint64 `json:"dir,omitzero"`
	NewDir  uint64 `json:"new_dir,omitzero"`
}

// opKinds are the kinds of an Op. A savedOp has the name of one of them.
var opKinds = []OpKind{OpCreate, OpMkdir, OpWrite, OpTruncate, OpLink, OpRename, OpRemove, OpSync, OpSyncDir}

// MarshalJSON returns the Recording as JSON: the disk at its start, and its
// operations. The same bytes come from the same Recording each time. A
// Recording that UnmarshalJSON reads from them gives the same disk as r for
// each crash at each boundary.
func (r *Recording) MarshalJSON() ([]byte, error) {
	r.mu.Lock()
	ops := r.ops
	nextID := r.nextID
	r.mu.Unlock()
	saved := savedRecording{Root: r.start.root.id, NextID: nextID}
	seen := map[uint64]bool{}
	var add func(n *node)
	add = func(n *node) {
		if seen[n.id] {
			return
		}
		seen[n.id] = true
		sn := savedNode{ID: n.id, Dir: n.dir, Data: n.data}
		if n.dir {
			sn.Entries = make(map[string]uint64, len(n.entries))
			for name, child := range n.entries {
				sn.Entries[name] = child.id
				add(child)
			}
		}
		saved.Nodes = append(saved.Nodes, sn)
	}
	add(r.start.root)
	slices.SortFunc(saved.Nodes, func(a, b savedNode) int { return cmp.Compare(a.ID, b.ID) })
	for _, op := range ops {
		saved.Ops = append(saved.Ops, savedOp{
			Kind: op.Kind.String(), Path: op.Path, NewPath: op.NewPath, Offset: op.Offset, Data: op.Data,
			Node: op.node, Dir: op.dir, NewDir: op.newDir,
		})
	}
	return json.Marshal(saved, json.Deterministic(true))
}

// UnmarshalJSON makes r the Recording of the JSON that MarshalJSON returned.
// The disk of r is the disk after the last operation, with no open file and
// no lock. r must not be in use.
func (r *Recording) UnmarshalJSON(data []byte) error {
	var saved savedRecording
	if err := json.Unmarshal(data, &saved); err != nil {
		return fmt.Errorf("read a recording: invalid JSON of %d bytes", len(data))
	}
	nodes := map[uint64]*node{}
	for _, sn := range saved.Nodes {
		if nodes[sn.ID] != nil {
			return fmt.Errorf("read a recording: the disk at the start has two nodes with the number %d", sn.ID)
		}
		if !sn.Dir && len(sn.Entries) > 0 {
			return fmt.Errorf("read a recording: the node %d is a file, and it has names", sn.ID)
		}
		n := &node{id: sn.ID, dir: sn.Dir, data: sn.Data}
		if sn.Dir {
			n.entries = make(map[string]*node, len(sn.Entries))
		}
		nodes[sn.ID] = n
	}
	for _, sn := range saved.Nodes {
		for name, id := range sn.Entries {
			child := nodes[id]
			if child == nil {
				return fmt.Errorf("read a recording: the name %q in the directory %d holds the node %d, and the disk at the start has no such node", name, sn.ID, id)
			}
			nodes[sn.ID].entries[name] = child
		}
	}
	root := nodes[saved.Root]
	if root == nil || !root.dir {
		return fmt.Errorf("read a recording: the root %d is not a directory of the disk at the start", saved.Root)
	}
	var ops []Op
	for i, so := range saved.Ops {
		k := slices.IndexFunc(opKinds, func(k OpKind) bool { return k.String() == so.Kind })
		if k < 0 {
			return fmt.Errorf("read a recording: operation %d has the unknown kind %q", i, so.Kind)
		}
		if so.Offset < 0 {
			return fmt.Errorf("read a recording: operation %d has the offset %d, which is less than 0", i, so.Offset)
		}
		ops = append(ops, Op{
			Kind: opKinds[k], Path: so.Path, NewPath: so.NewPath, Offset: so.Offset, Data: so.Data,
			node: so.Node, dir: so.Dir, newDir: so.NewDir,
		})
	}
	start := &Mem{root: root, locked: map[*node]bool{}}
	now, err := crashed(start, ops, saved.NextID, KeepUnsynced)
	if err != nil {
		return fmt.Errorf("read a recording: invalid JSON of %d bytes", len(data))
	}
	r.Mem, r.start, r.ops = now, start, ops
	r.record = func(op Op) { r.ops = append(r.ops, op) }
	return nil
}
