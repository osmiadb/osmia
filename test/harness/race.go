package harness

import (
	"bytes"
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

// raceOnPurpose writes one variable from two goroutines, with no order
// between the two writes. In a build with the race detector, the detector
// reports a data race. A child process does it when its spec asks, so that
// a test can check that the harness finds the report.
func raceOnPurpose() {
	var v int
	var wg sync.WaitGroup
	for range 2 {
		//testcheck:allow two goroutines that write one variable, so that the race detector reports a race
		wg.Go(func() { v++ })
	}
	wg.Wait()
}
