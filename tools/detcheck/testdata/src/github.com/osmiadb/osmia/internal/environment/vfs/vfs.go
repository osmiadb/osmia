// Package vfs is a package of the product that detcheck does not track: it
// reports its goroutines, and keeps no fact of it.
package vfs

func Watch() {
	go func() {}() // want `a go statement starts a goroutine outside internal/background`
}

func Allowed() {
	//detcheck:allow the watchdog of the disk, which must work when all else is stuck
	go func() {}()
}

func Ranges(m map[string]int) {
	for range m {
	}
}
