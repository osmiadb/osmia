package vfs

import (
	"os"
	"syscall"
)

// statfs returns the space of the disk that holds name. On Linux, the counts
// of blocks are in units of Frsize.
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
	size := uint64(s.Frsize)
	return DiskSpace{
		Total: s.Blocks * size,
		Used:  (s.Blocks - s.Bfree) * size,
		Avail: s.Bavail * size,
	}
}
