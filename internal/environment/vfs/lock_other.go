//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package vfs

import (
	"errors"
	"os"
)

// lockOpenFlags returns the open flags for lock files.
func lockOpenFlags(extra int) int {
	return os.O_RDWR | extra
}

// flock fails, because this operating system has no flock(2).
func flock(*os.File) error { return errors.ErrUnsupported }

// unlockFlock fails, because this operating system has no flock(2).
func unlockFlock(*os.File) error { return errors.ErrUnsupported }
