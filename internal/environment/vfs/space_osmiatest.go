//go:build osmiatest

package vfs

import (
	"errors"
	"io"
	"io/fs"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
)

// DiskBytes is a byte count used for simulated disk capacity and free space.
type DiskBytes uint64

type spaceMode uint8

const (
	spaceOff spaceMode = iota
	spaceAvail
	spaceCap
)

type spaceInode struct {
	size  int64
	links int
	open  int
}

// SpaceFS wraps an FS to simulate free space overrides and free-on-last-close
// capacity limits. It performs one lazy directory walk on the first SetCap
// (or first Statfs/Write under SetCap when no root was walked yet) and
// maintains used bytes with O(1) deltas afterward.
//
// Lock order: spaceFile.ioMu -> SpaceFS.mu (never the reverse).
type SpaceFS struct {
	fs FS

	mu       sync.Mutex
	root     string
	mode     spaceMode
	avail    DiskBytes
	capBytes DiskBytes
	enospc   bool

	walked   bool
	used     uint64
	reserved uint64
	byPath   map[string]*spaceInode

	preOpen   map[*spaceFile]struct{}
	preByPath map[string]map[*spaceFile]struct{}
}

// NewSpaceFS returns a SpaceFS wrapping fsys with no override active.
func NewSpaceFS(fsys FS) *SpaceFS {
	return &SpaceFS{
		fs:        fsys,
		byPath:    map[string]*spaceInode{},
		preOpen:   map[*spaceFile]struct{}{},
		preByPath: map[string]map[*spaceFile]struct{}{},
	}
}

// SetRoot configures the directory root tracked by capacity mode.
func (s *SpaceFS) SetRoot(dir string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if dir == "" {
		s.root = ""
		return
	}
	s.root = filepath.Clean(dir)
}

// SetAvail overrides reported available space with zero directory walking.
func (s *SpaceFS) SetAvail(avail DiskBytes) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mode = spaceAvail
	s.avail = avail
	s.enospc = false
}

// SetCap sets a simulated capacity cap. When enospc is true, writes or
// truncates that would grow tracked bytes past capBytes fail with
// syscall.ENOSPC.
func (s *SpaceFS) SetCap(capBytes DiskBytes, enospc bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mode = spaceCap
	s.capBytes = capBytes
	s.enospc = enospc
	if !s.walked && s.root != "" {
		// Any walk error is surfaced by the next Statfs or growing write.
		_ = s.walkLocked(s.root)
	}
}

// Clear disables any active free-space or capacity override.
func (s *SpaceFS) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mode = spaceOff
	s.enospc = false
}

// Status reports the effective available and used bytes for name (or the
// configured root when name is empty). Missing directories or filesystems
// without Statfs support report zero used bytes and the active override.
func (s *SpaceFS) Status(name string) (avail, used DiskBytes, err error) {
	if name == "" {
		s.mu.Lock()
		name = s.root
		mode := s.mode
		availOverride := s.avail
		capBytes := s.capBytes
		s.mu.Unlock()
		if name == "" {
			switch mode {
			case spaceAvail:
				return availOverride, 0, nil
			case spaceCap:
				return capBytes, 0, nil
			case spaceOff:
				return 0, 0, nil
			}
		}
	}
	ds, err := s.Statfs(name)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, errors.ErrUnsupported) {
		s.mu.Lock()
		defer s.mu.Unlock()
		switch s.mode {
		case spaceAvail:
			return s.avail, 0, nil
		case spaceCap:
			var rem uint64
			if uint64(s.capBytes) > s.used {
				rem = uint64(s.capBytes) - s.used
			}
			return DiskBytes(rem), DiskBytes(s.used), nil
		case spaceOff:
			return 0, 0, nil
		}
	}
	if err != nil {
		return 0, 0, err
	}
	return DiskBytes(ds.Avail), DiskBytes(ds.Used), nil
}

func (s *SpaceFS) inRootLocked(clean string) bool {
	if s.root == "" {
		return true
	}
	rel, err := filepath.Rel(s.root, clean)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func (s *SpaceFS) walkLocked(root string) error {
	root = filepath.Clean(root)
	if s.root == "" {
		s.root = root
	}
	byPath := map[string]*spaceInode{}
	byID := map[spaceFileID]*spaceInode{}
	var used uint64

	info, err := s.fs.Stat(root)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return err
	case !info.IsDir():
		ino := &spaceInode{size: info.Size(), links: 1}
		byPath[root] = ino
		used += uint64(max(info.Size(), 0))
	default:
		stack := []string{root}
		for len(stack) > 0 {
			dir := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			names, lerr := s.fs.List(dir)
			if lerr != nil {
				return lerr
			}
			for _, name := range names {
				child := filepath.Join(dir, name)
				ci, serr := s.fs.Stat(child)
				if errors.Is(serr, fs.ErrNotExist) {
					continue
				}
				if serr != nil {
					return serr
				}
				if ci.IsDir() {
					stack = append(stack, child)
					continue
				}
				if id, ok := spaceFileIDOf(ci); ok {
					if existing, seen := byID[id]; seen {
						existing.links++
						byPath[child] = existing
						continue
					}
					ino := &spaceInode{size: ci.Size(), links: 1}
					byID[id] = ino
					byPath[child] = ino
					used += uint64(max(ci.Size(), 0))
					continue
				}
				ino := &spaceInode{size: ci.Size(), links: 1}
				byPath[child] = ino
				used += uint64(max(ci.Size(), 0))
			}
		}
	}

	unlinkedIDs := map[spaceFileID]*spaceInode{}
	for sf := range s.preOpen {
		if sf.unlinked {
			fi, serr := sf.file.Stat()
			if serr != nil {
				if errors.Is(serr, fs.ErrNotExist) {
					continue
				}
				return serr
			}
			if id, ok := spaceFileIDOf(fi); ok {
				if existing, seen := unlinkedIDs[id]; seen {
					existing.open++
					sf.inode = existing
					continue
				}
				ino := &spaceInode{size: fi.Size(), open: 1}
				unlinkedIDs[id] = ino
				sf.inode = ino
				used += uint64(max(fi.Size(), 0))
				continue
			}
			ino := &spaceInode{size: fi.Size(), open: 1}
			sf.inode = ino
			used += uint64(max(fi.Size(), 0))
			continue
		}
		if !s.inRootLocked(sf.path) {
			continue
		}
		if ino, ok := byPath[sf.path]; ok {
			ino.open++
			sf.inode = ino
			continue
		}
		fi, serr := sf.file.Stat()
		if serr != nil {
			continue
		}
		ino := &spaceInode{size: fi.Size(), links: 1, open: 1}
		byPath[sf.path] = ino
		used += uint64(max(fi.Size(), 0))
		sf.inode = ino
	}

	s.byPath = byPath
	s.used = used
	s.walked = true
	clear(s.preOpen)
	clear(s.preByPath)
	return nil
}

func (s *SpaceFS) addPreOpenLocked(sf *spaceFile) {
	s.preOpen[sf] = struct{}{}
	m := s.preByPath[sf.path]
	if m == nil {
		m = map[*spaceFile]struct{}{}
		s.preByPath[sf.path] = m
	}
	m[sf] = struct{}{}
}

func (s *SpaceFS) removePreOpenLocked(sf *spaceFile) {
	delete(s.preOpen, sf)
	if !sf.unlinked {
		if m := s.preByPath[sf.path]; m != nil {
			delete(m, sf)
			if len(m) == 0 {
				delete(s.preByPath, sf.path)
			}
		}
	}
}

func (s *SpaceFS) addUsedLocked(delta int64) {
	if delta > 0 {
		s.used += uint64(delta)
		return
	}
	dec := uint64(-delta)
	if dec >= s.used {
		s.used = 0
		return
	}
	s.used -= dec
}

func (s *SpaceFS) unlinkInodeLocked(ino *spaceInode) {
	if ino.links > 0 {
		ino.links--
	}
	if ino.links == 0 && ino.open == 0 {
		s.addUsedLocked(-ino.size)
	}
}

func (s *SpaceFS) registerExistingLocked(clean string, file File) *spaceInode {
	if !s.inRootLocked(clean) {
		return nil
	}
	if ino, ok := s.byPath[clean]; ok {
		ino.open++
		return ino
	}
	var sz int64
	if file != nil {
		if fi, err := file.Stat(); err == nil {
			sz = fi.Size()
		}
	} else if fi, err := s.fs.Stat(clean); err == nil {
		sz = fi.Size()
	}
	ino := &spaceInode{size: sz, links: 1, open: 1}
	s.byPath[clean] = ino
	s.addUsedLocked(sz)
	return ino
}

func (s *SpaceFS) reserveLocked(delta int64) error {
	if delta <= 0 {
		return nil
	}
	if s.mode == spaceCap && s.enospc {
		capU := uint64(s.capBytes)
		if s.reserved > capU || s.used > capU-s.reserved || uint64(delta) > capU-s.used-s.reserved {
			return syscall.ENOSPC
		}
	}
	s.reserved += uint64(delta)
	return nil
}

func (s *SpaceFS) releaseReservedLocked(delta int64) {
	if delta <= 0 {
		return
	}
	dec := uint64(delta)
	if dec >= s.reserved {
		s.reserved = 0
		return
	}
	s.reserved -= dec
}

func (s *SpaceFS) Create(name string) (File, error) {
	file, err := s.fs.Create(name)
	if err != nil {
		return nil, err
	}
	clean := filepath.Clean(name)
	sf := &spaceFile{s: s, file: file, path: clean}
	s.mu.Lock()
	if s.walked {
		if s.inRootLocked(clean) {
			ino := &spaceInode{size: 0, links: 1, open: 1}
			s.byPath[clean] = ino
			sf.inode = ino
		}
	} else {
		s.addPreOpenLocked(sf)
	}
	s.mu.Unlock()
	return sf, nil
}

func (s *SpaceFS) Open(name string) (File, error) {
	file, err := s.fs.Open(name)
	if err != nil {
		return nil, err
	}
	clean := filepath.Clean(name)
	sf := &spaceFile{s: s, file: file, path: clean}
	s.mu.Lock()
	if s.walked {
		sf.inode = s.registerExistingLocked(clean, file)
	} else {
		s.addPreOpenLocked(sf)
	}
	s.mu.Unlock()
	return sf, nil
}

func (s *SpaceFS) OpenReadWrite(name string) (File, error) {
	file, err := s.fs.OpenReadWrite(name)
	if err != nil {
		return nil, err
	}
	clean := filepath.Clean(name)
	sf := &spaceFile{s: s, file: file, path: clean}
	s.mu.Lock()
	if s.walked {
		sf.inode = s.registerExistingLocked(clean, file)
	} else {
		s.addPreOpenLocked(sf)
	}
	s.mu.Unlock()
	return sf, nil
}

func (s *SpaceFS) OpenDir(name string) (Dir, error) { return s.fs.OpenDir(name) }

func (s *SpaceFS) Mkdir(name string) error { return s.fs.Mkdir(name) }

func (s *SpaceFS) Remove(name string) error {
	if err := s.fs.Remove(name); err != nil {
		return err
	}
	clean := filepath.Clean(name)
	s.mu.Lock()
	if s.walked {
		if ino, ok := s.byPath[clean]; ok {
			delete(s.byPath, clean)
			s.unlinkInodeLocked(ino)
		}
	} else if m := s.preByPath[clean]; m != nil {
		for sf := range m {
			sf.unlinked = true
		}
		delete(s.preByPath, clean)
	}
	s.mu.Unlock()
	return nil
}

func (s *SpaceFS) Rename(oldname, newname string) error {
	oldClean := filepath.Clean(oldname)
	newClean := filepath.Clean(newname)
	if err := s.fs.Rename(oldname, newname); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.walked {
		s.renamePreOpenLocked(oldClean, newClean)
		return nil
	}
	if ino, ok := s.byPath[oldClean]; ok {
		if dst, exists := s.byPath[newClean]; exists && dst == ino {
			return nil
		}
		if dst, exists := s.byPath[newClean]; exists && dst != ino {
			s.unlinkInodeLocked(dst)
		}
		delete(s.byPath, oldClean)
		if s.inRootLocked(newClean) {
			s.byPath[newClean] = ino
		} else {
			s.unlinkInodeLocked(ino)
		}
		return nil
	}
	// If oldname was not in byPath and newname is inside root, check whether a
	// file moved in from outside root or whether a directory subtree moved.
	prefix := oldClean + string(filepath.Separator)
	var moved []string
	for p := range s.byPath {
		if strings.HasPrefix(p, prefix) {
			moved = append(moved, p)
		}
	}
	if len(moved) > 0 {
		for _, p := range moved {
			ino := s.byPath[p]
			delete(s.byPath, p)
			dstPath := newClean + strings.TrimPrefix(p, oldClean)
			if dst, exists := s.byPath[dstPath]; exists && dst != ino {
				s.unlinkInodeLocked(dst)
			}
			if s.inRootLocked(dstPath) {
				s.byPath[dstPath] = ino
			} else {
				s.unlinkInodeLocked(ino)
			}
		}
		return nil
	}
	if s.inRootLocked(newClean) && !s.inRootLocked(oldClean) {
		if fi, err := s.fs.Stat(newClean); err == nil && !fi.IsDir() {
			if dst, exists := s.byPath[newClean]; exists {
				s.unlinkInodeLocked(dst)
			}
			ino := &spaceInode{size: fi.Size(), links: 1}
			s.byPath[newClean] = ino
			s.addUsedLocked(fi.Size())
		}
	}
	return nil
}

func (s *SpaceFS) renamePreOpenLocked(oldClean, newClean string) {
	if dst := s.preByPath[newClean]; dst != nil {
		for sf := range dst {
			sf.unlinked = true
		}
		delete(s.preByPath, newClean)
	}
	if src := s.preByPath[oldClean]; src != nil {
		delete(s.preByPath, oldClean)
		target := s.preByPath[newClean]
		if target == nil {
			target = map[*spaceFile]struct{}{}
			s.preByPath[newClean] = target
		}
		for sf := range src {
			sf.path = newClean
			target[sf] = struct{}{}
		}
		return
	}
	prefix := oldClean + string(filepath.Separator)
	var moved []string
	for p := range s.preByPath {
		if strings.HasPrefix(p, prefix) {
			moved = append(moved, p)
		}
	}
	for _, p := range moved {
		src := s.preByPath[p]
		delete(s.preByPath, p)
		dstPath := newClean + strings.TrimPrefix(p, oldClean)
		if dst := s.preByPath[dstPath]; dst != nil {
			for sf := range dst {
				sf.unlinked = true
			}
		}
		target := map[*spaceFile]struct{}{}
		for sf := range src {
			sf.path = dstPath
			target[sf] = struct{}{}
		}
		s.preByPath[dstPath] = target
	}
}

func (s *SpaceFS) Link(oldname, newname string) error {
	if err := s.fs.Link(oldname, newname); err != nil {
		return err
	}
	oldClean := filepath.Clean(oldname)
	newClean := filepath.Clean(newname)
	s.mu.Lock()
	if s.walked {
		if s.inRootLocked(newClean) {
			if ino, ok := s.byPath[oldClean]; ok {
				ino.links++
				s.byPath[newClean] = ino
			} else if fi, err := s.fs.Stat(newClean); err == nil && !fi.IsDir() {
				ino := &spaceInode{size: fi.Size(), links: 1}
				s.byPath[newClean] = ino
				s.addUsedLocked(fi.Size())
			}
		}
	}
	s.mu.Unlock()
	return nil
}

func (s *SpaceFS) List(name string) ([]string, error) { return s.fs.List(name) }

func (s *SpaceFS) Stat(name string) (fs.FileInfo, error) { return s.fs.Stat(name) }

func (s *SpaceFS) Lock(name string) (io.Closer, error) {
	c, err := s.fs.Lock(name)
	if err != nil {
		return nil, err
	}
	clean := filepath.Clean(name)
	s.mu.Lock()
	if s.walked && s.inRootLocked(clean) && s.byPath[clean] == nil {
		s.byPath[clean] = &spaceInode{size: 0, links: 1}
	}
	s.mu.Unlock()
	return c, nil
}

func (s *SpaceFS) Statfs(name string) (DiskSpace, error) {
	s.mu.Lock()
	mode := s.mode
	availOverride := s.avail
	capBytes := s.capBytes
	if mode == spaceCap {
		if !s.walked {
			root := s.root
			if root == "" {
				root = filepath.Clean(name)
			}
			if err := s.walkLocked(root); err != nil {
				s.mu.Unlock()
				return DiskSpace{}, err
			}
		}
		used := s.used
		s.mu.Unlock()
		var avail uint64
		if uint64(capBytes) > used {
			avail = uint64(capBytes) - used
		}
		return DiskSpace{Total: uint64(capBytes), Used: used, Avail: avail}, nil
	}
	s.mu.Unlock()

	base, err := s.fs.Statfs(name)
	if mode == spaceOff {
		return base, err
	}
	// mode == spaceAvail
	if err != nil && !errors.Is(err, errors.ErrUnsupported) {
		return DiskSpace{}, err
	}
	return DiskSpace{
		Total: max(base.Total, uint64(availOverride)),
		Used:  base.Used,
		Avail: uint64(availOverride),
	}, nil
}

type spaceFile struct {
	s        *SpaceFS
	file     File
	path     string
	inode    *spaceInode // guarded by s.mu
	unlinked bool        // guarded by s.mu while !s.walked
	closed   bool        // guarded by s.mu

	ioMu sync.Mutex
	pos  int64 // guarded by ioMu
}

func (f *spaceFile) Read(p []byte) (int, error) {
	f.ioMu.Lock()
	defer f.ioMu.Unlock()
	n, err := f.file.Read(p)
	f.pos += int64(n)
	return n, err
}

func (f *spaceFile) ReadAt(p []byte, off int64) (int, error) {
	return f.file.ReadAt(p, off)
}

func (f *spaceFile) prepareWriteLocked(end int64) (delta int64, tracked bool, err error) {
	s := f.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mode == spaceCap && !s.walked && s.root != "" {
		if werr := s.walkLocked(s.root); werr != nil {
			return 0, false, werr
		}
	}
	if f.inode == nil {
		return 0, false, nil
	}
	if end > f.inode.size {
		delta = end - f.inode.size
	}
	if err := s.reserveLocked(delta); err != nil {
		return 0, true, err
	}
	return delta, true, nil
}

func (f *spaceFile) finishWriteLocked(delta int64, actualEnd int64) {
	s := f.s
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseReservedLocked(delta)
	if f.inode != nil && actualEnd > f.inode.size {
		growth := actualEnd - f.inode.size
		f.inode.size = actualEnd
		s.addUsedLocked(growth)
	}
}

func (f *spaceFile) Write(p []byte) (int, error) {
	f.ioMu.Lock()
	defer f.ioMu.Unlock()
	var end int64
	if int64(len(p)) <= math.MaxInt64-f.pos {
		end = f.pos + int64(len(p))
	} else {
		end = math.MaxInt64
	}
	delta, tracked, err := f.prepareWriteLocked(end)
	if err != nil {
		return 0, pathError("write", f.path, err)
	}
	n, werr := f.file.Write(p)
	f.pos += int64(n)
	if tracked {
		f.finishWriteLocked(delta, f.pos)
	}
	return n, werr
}

func (f *spaceFile) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return f.file.WriteAt(p, off)
	}
	f.ioMu.Lock()
	defer f.ioMu.Unlock()
	var end int64
	if int64(len(p)) <= math.MaxInt64-off {
		end = off + int64(len(p))
	} else {
		end = math.MaxInt64
	}
	delta, tracked, err := f.prepareWriteLocked(end)
	if err != nil {
		return 0, pathError("write", f.path, err)
	}
	n, werr := f.file.WriteAt(p, off)
	if tracked {
		f.finishWriteLocked(delta, off+int64(n))
	}
	return n, werr
}

func (f *spaceFile) Truncate(size int64) error {
	if size < 0 {
		return f.file.Truncate(size)
	}
	f.ioMu.Lock()
	defer f.ioMu.Unlock()
	delta, tracked, err := f.prepareWriteLocked(size)
	if err != nil {
		return pathError("truncate", f.path, err)
	}
	terr := f.file.Truncate(size)
	if tracked {
		s := f.s
		s.mu.Lock()
		s.releaseReservedLocked(delta)
		if terr == nil && f.inode != nil {
			diff := size - f.inode.size
			f.inode.size = size
			s.addUsedLocked(diff)
		}
		s.mu.Unlock()
	}
	return terr
}

func (f *spaceFile) Sync() error { return f.file.Sync() }

func (f *spaceFile) Stat() (fs.FileInfo, error) { return f.file.Stat() }

func (f *spaceFile) Close() error {
	err := f.file.Close()
	s := f.s
	s.mu.Lock()
	if !f.closed {
		f.closed = true
		if f.inode != nil {
			if f.inode.open > 0 {
				f.inode.open--
			}
			if f.inode.links == 0 && f.inode.open == 0 {
				s.addUsedLocked(-f.inode.size)
			}
			f.inode = nil
		} else if !s.walked {
			s.removePreOpenLocked(f)
		}
	}
	s.mu.Unlock()
	return err
}
