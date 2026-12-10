package harness

import (
	"bytes"
	"runtime"
	"sync"
)

// raceReport is the line with which the race detector begins each report of
// a data race. The detector writes the report to stderr when it finds the
// race, so a process that a kill ends has the report too.
const raceReport = "WARNING: DATA RACE"

// raceReported reports whether stderr, the standard error of a child
// process, holds a report of the race detector.
func raceReported(stderr []byte) bool {
	return bytes.Contains(stderr, []byte(raceReport))
}

// raceOnPurpose writes one variable from two goroutines, with no
// synchronization between the two writes. In a build with the race
// detector, the detector reports a data race. A child process does it when
// its spec asks, so that a test can check that the harness finds the
// report.
//
// The detector can miss a race in two ways, and the writes avoid both.
// First, two writes at the same time can each miss the other. So the second
// goroutine writes only after it reads the first write. The detector does
// not see that read, so it sees no order between the two writes. Second,
// the detector drops a report when it no longer has the history of the
// first write, and it can give the history of a goroutine that has ended to
// other goroutines. So the first goroutine does not end before the second
// write.
//
// When late is not nil, the second goroutine calls it before its write. A
// test makes that write late with it.
func raceOnPurpose(late func()) {
	var v int
	var second, ended sync.WaitGroup
	second.Add(1)
	ended.Add(2)
	//testcheck:allow the first of two goroutines that write one variable, so that the race detector reports a race
	go func() {
		defer ended.Done()
		v++
		second.Wait()
	}()
	//testcheck:allow the second of two goroutines that write one variable, so that the race detector reports a race
	go func() {
		defer ended.Done()
		for loadUnseen(&v) == 0 {
			runtime.Gosched()
		}
		if late != nil {
			late()
		}
		v++
		second.Done()
	}()
	ended.Wait()
}

// loadUnseen returns *p. The race detector does not see the read, so the
// read orders nothing for the detector.
//
//go:norace
func loadUnseen(p *int) int {
	return *p
}
