//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package vfs

import (
	"os"
	"syscall"
)

// lockOpenFlags returns the open flags for lock files, refusing symlinks at
// the final path component.
func lockOpenFlags(extra int) int {
	return os.O_RDWR | extra | syscall.O_NOFOLLOW
}

// flock takes an exclusive lock on f, and fails at once when another open
// file holds the lock.
func flock(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}
