package sim

import "testing/synctest"

// Drive runs the steps of s on a goroutine of a bubble of testing/synctest.
// Before each step, it waits until every other goroutine of the bubble is
// durably blocked, so the goroutines that a step woke have run until they
// blocked again before the next step. It returns when s has no event left,
// or after limit steps, with the number of the steps that it ran, once the
// goroutines that the last step woke are blocked again. It panics when it
// does not run in a bubble.
func Drive(s *Scheduler, limit int) int {
	n := 0
	for n < limit {
		synctest.Wait()
		if !s.Step() {
			break
		}
		n++
	}
	synctest.Wait()
	return n
}
