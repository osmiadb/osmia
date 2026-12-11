package node

// Test files are skipped by detcheck.
func testGoroutine() {
	go func() {}()
}
