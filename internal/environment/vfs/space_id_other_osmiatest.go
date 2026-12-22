//go:build osmiatest && !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package vfs

import "io/fs"

type spaceFileID struct {
	dev uint64
	ino uint64
}

func spaceFileIDOf(fs.FileInfo) (spaceFileID, bool) {
	return spaceFileID{}, false
}
