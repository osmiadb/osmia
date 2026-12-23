//go:build !(darwin || dragonfly || freebsd || linux)

package vfs

import (
	"errors"
	"os"
)

// statfs fails, because the package does not read the space of the disk on
// this operating system.
func statfs(string) (DiskSpace, error) { return DiskSpace{}, errors.ErrUnsupported }

func fstatfs(*os.File) (DiskSpace, error) { return DiskSpace{}, errors.ErrUnsupported }
