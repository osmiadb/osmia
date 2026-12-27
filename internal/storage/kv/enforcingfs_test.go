package kv_test

import (
	"sync"
	"syscall"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// enforcingSpaceFS enforces real syscall.ENOSPC on file writes that exceed its
// remaining free space when enforce is on. Removed files are not credited back
// so concurrent free space stays pinned at the test budget.
type enforcingSpaceFS struct {
	vfstest.HookFS
	mu      sync.Mutex
	avail   uint64
	enforce bool
}

func newEnforcingSpaceFS(avail uint64) *enforcingSpaceFS {
	s := &enforcingSpaceFS{avail: avail}
	s.HookFS = vfstest.HookFS{
		Base:     vfs.NewMem(),
		OnStatfs: s.statfs,
		OnCreate: s.create,
	}
	return s
}

func (s *enforcingSpaceFS) statfs(vfs.FS, string) (vfs.DiskSpace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return vfs.DiskSpace{Total: 1 << 40, Avail: s.avail}, nil
}

func (s *enforcingSpaceFS) create(base vfs.FS, name string) (vfs.File, error) {
	f, err := base.Create(name)
	if err != nil {
		return nil, err
	}
	return &vfstest.HookFile{
		Base: f,
		OnWrite: func(bf vfs.File, p []byte) (int, error) {
			s.mu.Lock()
			if s.enforce && uint64(len(p)) > s.avail {
				s.mu.Unlock()
				return 0, syscall.ENOSPC
			}
			enforce := s.enforce
			s.mu.Unlock()
			n, err := bf.Write(p)
			if enforce && n > 0 {
				s.mu.Lock()
				s.avail -= min(s.avail, uint64(n))
				s.mu.Unlock()
			}
			return n, err
		},
	}, nil
}

func (s *enforcingSpaceFS) set(avail uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.avail = avail
}

func (s *enforcingSpaceFS) setEnforce(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.enforce = on
}
