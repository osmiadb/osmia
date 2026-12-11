package background

// SetOSClockMoves makes the goroutine of the timers take the moves of the
// clock of the operating system from moves, in place of the test-only build,
// until the test ends. The test calls each function that moves holds.
func SetOSClockMoves(cleanup func(func()), moves *[]func()) {
	before := osClockMoves
	osClockMoves = func(f func()) func() {
		*moves = append(*moves, f)
		return func() {}
	}
	cleanup(func() { osClockMoves = before })
}
