// Package testworkers runs parts of a test on several goroutines.
//
// A test with many parts that do not depend on each other, such as a crash
// at each point of a recording, is slow when it runs them one after the
// other. And a test of code that many callers use at once needs the callers
// to run at the same time. A test that starts goroutines for them by hand
// goes wrong in two ways. It reports the failure that happens to come first,
// so the result differs from run to run. Or it fails the test from a
// goroutine that is not the goroutine of the test, which ends only that
// goroutine. The tests start such goroutines only through this package:
//
//   - Each and EachOn run the parts on a few goroutines, and return after
//     the last part.
//   - Start runs each part on a goroutine of its own, and returns while the
//     parts run. Wait of its result returns after the last part.
//
// The parts are the calls f(0) to f(n-1) of one function. A call runs on
// another goroutine than the caller, and several calls run at the same time.
// A call must return its failure. It must not call FailNow, Fatal, or Skip
// of the test, which end only the goroutine that calls them: such a call
// fails with an error of this package. A call that panics fails too.
//
// The caller gets the failure of the smallest i whose call failed. When that
// call returned an error, the caller gets the error. When it panicked, the
// caller panics on its own goroutine, with the value of the panic and the
// stack of the call.
package testworkers

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// Each calls f(i) for each i from 0 to n-1, on as many goroutines as
// GOMAXPROCS at the same time. It returns after every call that it started
// has ended, so no goroutine of Each runs after it.
//
// When a call fails, Each starts no more calls. Each gives out the values of
// i in their order, and calls f for every value that it gave out. So, when
// each f(i) passes or fails the same from run to run, Each returns the error
// that a loop from 0 to n-1 on one goroutine meets first.
func Each(n int, f func(i int) error) error {
	return EachOn(runtime.GOMAXPROCS(0), n, f)
}

// EachOn is Each on the given number of goroutines. It uses one goroutine
// when the number is less than 1.
func EachOn(workers, n int, f func(i int) error) error {
	var next atomic.Int64 // the next i to start
	c := newCalls(n)
	for range min(n, max(1, workers)) {
		//detcheck:allow the workers run the calls at the same time, which is what the helper is for
		c.wg.Go(func() {
			for !c.failed.Load() {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				c.call(f, i)
			}
		})
	}
	return c.Wait()
}

// Start calls f(i) for each i from 0 to n-1, each on a goroutine of its own,
// and returns while the calls run. So the n calls run at the same time, with
// any number of CPUs. The caller must call Wait of the result.
func Start(n int, f func(i int) error) *Calls {
	c := newCalls(n)
	for i := range n {
		//detcheck:allow Start runs each call on a goroutine of its own, so that the calls run at the same time
		c.wg.Go(func() { c.call(f, i) })
	}
	return c
}

// Calls are the calls of one Start.
type Calls struct {
	wg sync.WaitGroup
	// failed says that a call failed.
	failed atomic.Bool

	mu sync.Mutex
	// first is the failure with the smallest i. Its i is the number of the
	// parts while no call failed.
	first failure
}

// newCalls returns the Calls of n parts, with no call started.
func newCalls(n int) *Calls {
	return &Calls{first: failure{i: n}}
}

// Wait returns after every call has ended, so no goroutine of the calls runs
// after it. It returns the error of the smallest i whose call failed, and
// nil when no call failed.
func (c *Calls) Wait() error {
	c.wg.Wait()
	c.mu.Lock()
	first := c.first
	c.mu.Unlock()
	if first.panicked {
		panic(fmt.Sprintf("%v\n\nthe stack of the call for %d, which panicked:\n%s", first.value, first.i, first.stack))
	}
	return first.err
}

// fail records the failure fl of a call.
func (c *Calls) fail(fl failure) {
	c.failed.Store(true)
	c.mu.Lock()
	defer c.mu.Unlock()
	if fl.i < c.first.i {
		c.first = fl
	}
}

// call calls f(i), and records its failure. The deferred function runs also
// when f(i) panics, and when f(i) ends the goroutine.
func (c *Calls) call(f func(i int) error, i int) {
	returned := false
	defer func() {
		if returned {
			return
		}
		if v := recover(); v != nil {
			c.fail(failure{i: i, panicked: true, value: v, stack: debug.Stack()})
			return
		}
		c.fail(failure{i: i, err: fmt.Errorf("the call for %d ended its goroutine; it must return its failure, and not call FailNow, Fatal, or Skip", i)})
	}()
	if err := f(i); err != nil {
		c.fail(failure{i: i, err: err})
	}
	returned = true
}

// failure is the failure of the call for i: an error, or a panic with its
// value and the stack of the call.
type failure struct {
	i        int
	err      error
	panicked bool
	value    any
	stack    []byte
}
