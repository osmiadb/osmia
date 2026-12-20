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
	budget     MemoryBytes
	used       MemoryBytes
	nextTicket uint64
	serving    uint64
	held       map[string]MemoryBytes
}

// MemoryBytes is a memory reservation weight in bytes for Admission.
type MemoryBytes uint64

// memoryShare is the share of the memory of the machine that the processes
// of the admitted tests may use together, in quarters. The rest is for the
// test binary, the build of the tests, and the operating system.
const memoryShare = 3

// MachineMemoryBudget returns three quarters of the memory of the machine in
// bytes, and true, or false on an operating system that does not report it.
func MachineMemoryBudget() (MemoryBytes, bool) {
	total, ok := totalMemory()
	if !ok {
		return 0, false
	}
	return MemoryBytes(total / 4 * memoryShare), true
}

// NewAdmission returns an Admission whose admitted tests may hold at most
// budget weight together. With budget 0, it has no bound and admits every test
// at once.
func NewAdmission(budget MemoryBytes) *Admission {
	a := &Admission{budget: budget, held: map[string]MemoryBytes{}}
	a.free = sync.NewCond(&a.mu)
	return a
}

// Budget returns the total weight that tests may hold at the same time, or 0
// when the Admission has no bound.
func (a *Admission) Budget() MemoryBytes { return a.budget }

// Holds reports whether a has no bound, or whether t or any ancestor of t
// holds a reservation on a.
func (a *Admission) Holds(t *testing.T) bool {
	if a.budget == 0 {
		return true
	}
	return a.holds(t.Name())
}

// AdmitWeight waits until weight (clamped to the budget) can be reserved in
// FIFO order, and holds it for the leaf test t until t ends. A test whose
// name or any ancestor test already holds a reservation returns at once, so
// sequential restarts and subtests inside an admitted leaf test are re-entrant
// no-ops. Callers must reserve the full leaf weight upfront rather than
// acquiring more weight incrementally mid-test. AdmitWeight on an Admission
// with no bound returns at once. It fails t if weight is 0 on a bounded
// Admission.
//
// The test waits for its reservation without a place among the tests that
// -parallel lets run at the same time. A test that held its place while it
// waited would keep the parallel subtests of an admitted test from running,
// and that test would never free its weight. The testing package gives a test
// no place while the test waits for its parallel subtests and runs its
// cleanups after them. So AdmitWeight runs the subtest "admit", which runs the
// parallel subtest "wait" and waits for the reservation in a cleanup. If a
// partial -run pattern filters out the subtest "admit", AdmitWeight reserves
// immediately only when no waiter is queued and the weight fits, releasing it
// in t.Cleanup; otherwise it fails t instead of waiting while holding a
// -parallel place.
func (a *Admission) AdmitWeight(t *testing.T, weight MemoryBytes) {
	t.Helper()
	a.admit(t, t.Name(), weight)
}

// admit holds weight (clamped to the budget) for the test name, as AdmitWeight
// does for t.
func (a *Admission) admit(t *testing.T, name string, weight MemoryBytes) {
	t.Helper()
	if a.budget == 0 || a.holds(name) {
		return
	}
	if weight == 0 {
		t.Fatalf("procrunner: admission weight must be positive for %s", name)
	}
	ran := false
	acquired := false
	t.Run("admit", func(t *testing.T) {
		ran = true
		t.Run("wait", func(t *testing.T) { t.Parallel() })
		t.Cleanup(func() { acquired = a.acquire(name, weight) })
	})
	if !ran {
		// A partial -run pattern filtered out the "admit" subtest, so waiting
		// here would hold a -parallel place and deadlock admitted tests'
		// parallel subtests. Reserve only if no waiter is queued and the weight
		// fits immediately.
		var ok bool
		acquired, ok = a.tryAcquire(name, weight)
		if !ok {
			t.Fatalf("procrunner: cannot wait for admission of %s because -run filtered out the \"admit\" subtest; include \"admit\" in -run or avoid running concurrent filtered tests exceeding the budget", name)
		}
	}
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

// tryAcquire reserves weight (clamped to the budget) for name without waiting
// if no waiter is queued and the weight fits immediately. It reports
// acquired=true when this call recorded a new reservation (so the caller must
// release it), and ok=false when acquiring would have to wait.
func (a *Admission) tryAcquire(name string, weight MemoryBytes) (acquired, ok bool) {
	if a.budget == 0 {
		return false, true
	}
	if weight == 0 {
		return false, false
	}
	effective := min(weight, a.budget)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.holdsLocked(name) {
		return false, true
	}
	if a.nextTicket != a.serving || a.used > a.budget-effective {
		return false, false
	}
	a.used += effective
	a.held[name] = effective
	return true, true
}

// acquire waits in FIFO ticket order until weight (clamped to the budget) fits
// alongside currently held reservations, and records it for name. It reports
// false when weight is 0 on a bounded Admission, or when name or an ancestor
// already holds a reservation.
func (a *Admission) acquire(name string, weight MemoryBytes) bool {
	if a.budget == 0 {
		return true
	}
	if weight == 0 {
		return false
	}
	effective := min(weight, a.budget)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.holdsLocked(name) {
		return false
	}
	ticket := a.nextTicket
	a.nextTicket++
	// Compare as used > budget-effective to avoid MemoryBytes overflow when
	// budget is large; both used and effective are <= budget. Re-check
	// holdsLocked once at the head of the queue so concurrent same-name or
	// ancestor callers never double-charge used.
	for ticket != a.serving || (!a.holdsLocked(name) && a.used > a.budget-effective) {
		a.free.Wait()
	}
	a.serving++
	if a.nextTicket > a.serving {
		a.free.Broadcast()
	}
	if a.holdsLocked(name) {
		return false
	}
	a.used += effective
	a.held[name] = effective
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
