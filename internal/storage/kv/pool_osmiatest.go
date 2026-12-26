//go:build osmiatest

package kv

import (
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// CheckRoom returns a consistent (used, limit, ok) observation evaluated
// against the same limit reading under the pool mutex. Only the test-only
// build has it.
func (p *Pool) CheckRoom(waiting int64) (used, limit int64, ok bool) {
	return p.ep.CheckRoom(waiting)
}

// NewPoolWithLimit allocates a Pool with the fixed values of memoryBudget and
// a dynamic memtable byte limit returned by limit. Only the test-only build
// has it.
func NewPoolWithLimit(memoryBudget int64, limit func() int64) *Pool {
	return newPool(base.LoadFixed(memoryBudget), limit, nil, nil)
}

// OpenWithMemtableSize opens a Store with o and memtableSize overriding its
// memtable target size. Only the test-only build has it.
func OpenWithMemtableSize(fsys vfs.FS, dir string, o Options, memtableSize int64) (*EngineStore, error) {
	f := base.LoadFixed(o.MemoryBudget)
	f.MemtableSize = memtableSize
	o.fixed = &f
	return Open(fsys, dir, o)
}
