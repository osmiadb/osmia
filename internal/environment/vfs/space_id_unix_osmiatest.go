//go:build osmiatest && (darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package vfs

import (
	"io/fs"
	"syscall"
)

type spaceFileID struct {
	dev uint64
	ino uint64
}

func spaceFileIDOf(info fs.FileInfo) (spaceFileID, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return spaceFileID{}, false
	}
	return spaceFileID{dev: uint64(st.Dev), ino: uint64(st.Ino)}, true
}
