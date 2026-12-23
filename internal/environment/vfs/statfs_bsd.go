//go:build darwin || dragonfly || freebsd

package vfs

import (
	"os"
	"syscall"
)

// statfs returns the space of the disk that holds name.
func statfs(name string) (DiskSpace, error) {
	var s syscall.Statfs_t
	if err := syscall.Statfs(name, &s); err != nil {
		return DiskSpace{}, err
	}
	return diskSpaceFromStatfs(s), nil
}

func fstatfs(f *os.File) (DiskSpace, error) {
	var s syscall.Statfs_t
	if err := syscall.Fstatfs(int(f.Fd()), &s); err != nil {
		return DiskSpace{}, err
	}
	return diskSpaceFromStatfs(s), nil
}

func diskSpaceFromStatfs(s syscall.Statfs_t) DiskSpace {
	size := uint64(s.Bsize)
	return DiskSpace{
		Total: uint64(s.Blocks) * size,
		Used:  (uint64(s.Blocks) - uint64(s.Bfree)) * size,
		Avail: uint64(s.Bavail) * size,
	}
}
