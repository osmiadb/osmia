package procrunner

import (
	"strings"
	"sync"
	"testing"
)

// Admission bounds the total weight of the tests that run their processes at
// the same time, so that the memory of the processes together fits in the
// memory of the machine. Each leaf test reserves its full weight upfront from
// its admission to its end, for all of the processes that it and its subtests
// start. So a test that needs several processes at once never waits for more
// weight while it holds some, and the tests cannot wait for each other in a
// cycle.
//
// Reservations are clamped to the total budget, so a test whose requested
// weight exceeds the budget runs exclusively when no other test holds weight.
// Waiters receive monotonic FIFO tickets, so newcomers cannot bypass the oldest
// waiting reservation and starve heavy tests. Every release and every advance
// of the serving ticket broadcasts to all waiters, so no runnable waiter
// sleeps forever.
type Admission struct {
	mu   sync.Mutex
	free *sync.Cond
	// budget is the total weight that tests may hold at the same time, or 0
	// for no bound. used is the sum of the weights in held. held maps each
	// admitted test name to its clamped reserved weight. nextTicket and
	// serving order waiting reservations in strict FIFO order.
	budget     uint64
	used       uint64
	nextTicket uint64
	serving    uint64
	held       map[string]uint64
}

// memoryShare is the share of the memory of the machine that the processes
// of the admitted tests may use together, in quarters. The rest is for the
// test binary, the build of the tests, and the operating system.
const memoryShare = 3

// MachineMemoryBudget returns three quarters of the memory of the machine in
// bytes, and true, or false on an operating system that does not report it.
func MachineMemoryBudget() (uint64, bool) {
	total, ok := totalMemory()
	if !ok {
		return 0, false
	}
	return total / 4 * memoryShare, true
}

// NewAdmission returns an Admission whose admitted tests may hold at most
// budget weight together. With budget 0, it has no bound and admits every test
// at once.
func NewAdmission(budget uint64) *Admission {
	return newAdmission(budget)
}

// newAdmission returns an Admission with total weight budget, or with no bound
// for 0.
func newAdmission(budget uint64) *Admission {
	a := &Admission{budget: budget, held: map[string]uint64{}}
	a.free = sync.NewCond(&a.mu)
	return a
}

// Budget returns the total weight that tests may hold at the same time, or 0
// when the Admission has no bound.
func (a *Admission) Budget() uint64 { return a.budget }

// AdmitWeight waits until weight (clamped to the budget) can be reserved in
// FIFO order, and holds it for the leaf test t until t ends. A test whose
// name or any ancestor test already holds a reservation returns at once, so
// sequential restarts and subtests inside an admitted leaf test are re-entrant
// no-ops. Callers must reserve the full leaf weight upfront rather than
// acquiring more weight incrementally mid-test. AdmitWeight on an Admission
// with no bound returns at once. It panics if weight is 0 on a bounded
// Admission.
//
// The test waits for its reservation without a place among the tests that
// -parallel lets run at the same time. A test that held its place while it
// waited would keep the parallel subtests of an admitted test from running,
// and that test would never free its weight. The testing package gives a test
// no place while the test waits for its parallel subtests and runs its
// cleanups after them. So AdmitWeight runs the subtest "admit", which runs the
// parallel subtest "wait" and waits for the reservation in a cleanup. A -run
// pattern that skips the subtest "admit" runs the test without a reservation.
func (a *Admission) AdmitWeight(t *testing.T, weight uint64) {
	t.Helper()
	a.admit(t, t.Name(), weight)
}

// admit holds weight (clamped to the budget) for the test name, as AdmitWeight
// does for t.
func (a *Admission) admit(t *testing.T, name string, weight uint64) {
	t.Helper()
	if a.budget == 0 || a.holds(name) {
		return
	}
	if weight == 0 {
		panic("procrunner: admission weight must be positive")
	}
	acquired := false
	t.Run("admit", func(t *testing.T) {
		t.Run("wait", func(t *testing.T) { t.Parallel() })
		t.Cleanup(func() { acquired = a.acquire(name, weight) })
	})
	if acquired {
		t.Cleanup(func() { a.release(name) })
	}
}

// holds reports whether name or any ancestor of name holds a reservation.
func (a *Admission) holds(name string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.holdsLocked(name)
}

func (a *Admission) holdsLocked(name string) bool {
	for cur := name; ; {
		if _, ok := a.held[cur]; ok {
			return true
		}
		parent, _, ok := strings.CutLast(cur, "/")
		if !ok {
			return false
		}
		cur = parent
	}
}

// acquire waits in FIFO ticket order until weight (clamped to the budget) fits
// alongside currently held reservations, and records it for name. It reports
// false when name or an ancestor already holds a reservation.
func (a *Admission) acquire(name string, weight uint64) bool {
	if a.budget == 0 {
		return true
	}
	if weight == 0 {
		panic("procrunner: admission weight must be positive")
	}
	effective := min(weight, a.budget)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.holdsLocked(name) {
		return false
	}
	ticket := a.nextTicket
	a.nextTicket++
	// Compare as used > budget-effective to avoid uint64 overflow when
	// budget is large; both used and effective are <= budget.
	for ticket != a.serving || a.used > a.budget-effective {
		a.free.Wait()
	}
	a.used += effective
	a.held[name] = effective
	a.serving++
	if a.nextTicket > a.serving {
		a.free.Broadcast()
	}
	return true
}

// release frees the reservation of name, if held, and wakes all waiters.
func (a *Admission) release(name string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	w, ok := a.held[name]
	if !ok {
		return
	}
	delete(a.held, name)
	a.used -= w
	a.free.Broadcast()
}
