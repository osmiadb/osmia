package procrunner

import (
	"strings"
	"sync"
	"testing"
)

// Admission bounds how many tests run their processes at the same time, so
// that the memory of the processes together fits in the memory of the
// machine. A test holds one slot from its admission to its end, for all of
// the processes that it and its subtests start. So a test that needs two
// processes at once never waits for a slot while it holds one, and the
// tests cannot wait for each other in a cycle.
type Admission struct {
	mu   sync.Mutex
	free *sync.Cond
	// slots is the number of tests that run at the same time, or 0 for no
	// bound. held holds the names of the top-level tests that hold a slot.
	slots int
	held  map[string]bool
}

// memoryShare is the share of the memory of the machine that the processes
// of the admitted tests may use together, in quarters. The rest is for the
// test binary, the build of the tests, and the operating system.
const memoryShare = 3

// NewAdmission returns an Admission with a slot for each perTest bytes in
// three quarters of the memory of the machine, and at least one slot. With
// perTest 0, or on an operating system that does not say the memory of the
// machine, it has no bound, and admits every test at once.
func NewAdmission(perTest uint64) *Admission {
	total, ok := totalMemory()
	if !ok || perTest == 0 {
		return newAdmission(0)
	}
	return newAdmission(max(1, int(total/4*memoryShare/perTest)))
}

// newAdmission returns an Admission with slots slots, or with no bound for
// 0.
func newAdmission(slots int) *Admission {
	a := &Admission{slots: slots, held: map[string]bool{}}
	a.free = sync.NewCond(&a.mu)
	return a
}

// Slots returns the number of tests that run at the same time, or 0 when
// the Admission has no bound.
func (a *Admission) Slots() int { return a.slots }

// Admit waits until a slot is free, and holds it for the top-level test of t
// until that test ends. A parallel top-level test calls it after
// t.Parallel, and before it starts a process: the processes of the test,
// and of its subtests, share the slot. Admit of a test whose top-level test
// holds a slot returns at once, so a subtest and a helper may call it again.
// Admit of an Admission with no bound returns at once.
//
// The test waits for its slot without a place among the tests that
// -parallel lets run at the same time. A test that held its place while it
// waited would keep the parallel subtests of an admitted test from running,
// and that test would never free its slot. The testing package gives a test
// no place while the test waits for its parallel subtests and runs its
// cleanups after them. So Admit runs the subtest "admit", which runs the
// parallel subtest "wait" and waits for the slot in a cleanup. A -run
// pattern that skips the subtest "admit" runs the test without a slot.
func (a *Admission) Admit(t *testing.T) {
	t.Helper()
	name, _, _ := strings.Cut(t.Name(), "/")
	a.admit(t, name)
}

// admit holds a slot for the test name, as Admit does for the top-level
// test of t.
func (a *Admission) admit(t *testing.T, name string) {
	t.Helper()
	if a.slots == 0 || a.holds(name) {
		return
	}
	acquired := false
	t.Run("admit", func(t *testing.T) {
		t.Run("wait", func(t *testing.T) { t.Parallel() })
		t.Cleanup(func() { acquired = a.acquire(name) })
	})
	if acquired {
		t.Cleanup(func() { a.release(name) })
	}
}

// holds reports whether the test name holds a slot.
func (a *Admission) holds(name string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.held[name]
}

// acquire waits until a slot is free, and gives it to the top-level test
// name. It reports false when name already holds a slot.
func (a *Admission) acquire(name string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.held[name] {
		return false
	}
	for a.slots > 0 && len(a.held) >= a.slots {
		a.free.Wait()
	}
	a.held[name] = true
	return true
}

// release frees the slot of the top-level test name.
func (a *Admission) release(name string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.held, name)
	a.free.Signal()
}
