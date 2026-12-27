// Package vfs is not tracked for facts, and any //detcheck:allow is rejected.
package vfs

func Watch() {
	go func() {}()
}

func StrayAllow() {
	//detcheck:allow disallowed in environment/vfs // want `is not allowed in github.com/osmiadb/osmia/internal/environment/vfs`
	go func() {}()
}

func Ranges(m map[string]int) {
	for range m {
	}
}
