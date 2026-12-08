package a

import (
	"context"
	. "context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sync/errgroup"
)

func TestGoroutine(t *testing.T) {
	go func() {}()      // want `starts no goroutine`
	go helper(nil, nil) // want `starts no goroutine`
}

// group has the methods of a WaitGroup.
type group struct{ sync.WaitGroup }

// other has a method Go that starts no goroutine.
type other struct{}

func (other) Go(f func()) { f() }

func TestWaitGroupGo(t *testing.T) {
	var wg sync.WaitGroup
	wg.Go(func() {})    // want `starts no goroutine`
	(&wg).Go(func() {}) // want `starts no goroutine`
	start := wg.Go      // want `starts no goroutine`
	start(func() {})
	var g group
	g.Go(func() {}) // want `starts no goroutine`
	// The other methods of a WaitGroup start no goroutine.
	wg.Add(1)
	wg.Done()
	wg.Wait()
	g.Wait()
	// Nor does a method Go of another type.
	other{}.Go(func() {})
}

type embeddedErrGroup struct{ errgroup.Group }

func TestErrGroup(t *testing.T) {
	var g errgroup.Group
	g.Go(func() error { return nil })    // want `starts no goroutine`
	g.TryGo(func() error { return nil }) // want `starts no goroutine`
	start := g.Go                        // want `starts no goroutine`
	start(func() error { return nil })
	var eg embeddedErrGroup
	eg.Go(func() error { return nil })    // want `starts no goroutine`
	eg.TryGo(func() error { return nil }) // want `starts no goroutine`
	_ = g.Wait()
	_ = eg.Wait()
}

func TestTimeWaits(t *testing.T) {
	time.Sleep(time.Millisecond)                        // want `waits on no real time`
	<-time.After(time.Millisecond)                      // want `waits on no real time`
	<-time.Tick(time.Millisecond)                       // want `waits on no real time`
	tm := time.NewTimer(time.Millisecond)               // want `waits on no real time`
	tm.Stop()
	tk := time.NewTicker(time.Millisecond)              // want `waits on no real time`
	tk.Stop()
	af := time.AfterFunc(time.Millisecond, func() {})   // want `waits on no real time`
	af.Stop()
	sleepFn := time.Sleep                               // want `waits on no real time`
	_ = sleepFn

	// Method Time.After is a timestamp comparison, not a real-time wait.
	var t1, t2 time.Time
	_ = t1.After(t2)
}

func TestSelect(t *testing.T) {
	a, b := make(chan int), make(chan int)
	select { // want `no select with two or more channel cases`
	case <-a:
	case <-b:
	}
	select { // want `no select with two or more channel cases`
	case <-a:
	case b <- 1:
	default:
	}
	// A select with one channel case does not choose between channels.
	select {
	case <-a:
	default:
	}
	select {
	case v := <-a:
		_ = v
	}
	select {}
}

func TestTimeLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second) // want `gives no context a time limit`
	defer cancel()
	ctx, cancel = context.WithTimeoutCause(ctx, time.Second, nil) // want `gives no context a time limit`
	defer cancel()
	ctx, cancel = context.WithDeadline(ctx, time.Time{}) // want `gives no context a time limit`
	defer cancel()
	ctx, cancel = context.WithDeadlineCause(ctx, time.Time{}, nil) // want `gives no context a time limit`
	defer cancel()
	ctx, cancel = WithTimeout(ctx, time.Second) // want `gives no context a time limit`
	defer cancel()
	limit := context.WithTimeout // want `gives no context a time limit`
	_ = limit
	// A context without a time limit is not reported.
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()
	<-ctx.Done()
}

func TestBubble(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// In a bubble, the test waits for its goroutines without a race, and
		// on virtual time.
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		done := make(chan int)
		go func() {
			<-ctx.Done()
			close(done)
		}()
		synctest.Wait()
		select { // want `no select with two or more channel cases`
		case <-done:
		case <-ctx.Done():
		}
		var wg sync.WaitGroup
		wg.Go(func() {})
		wg.Wait()
		var eg errgroup.Group
		eg.Go(func() error { return nil })
		eg.TryGo(func() error { return nil })
		_ = eg.Wait()
		time.Sleep(time.Millisecond)
		<-time.After(time.Millisecond)
		tm := time.NewTimer(time.Millisecond)
		tm.Stop()
		tk := time.NewTicker(time.Millisecond)
		tk.Stop()
		af := time.AfterFunc(time.Millisecond, func() {})
		af.Stop()
	})
	// A function literal that is no argument of synctest.Test is no bubble.
	func() {
		go func() {}() // want `starts no goroutine`
	}()
}

func TestAllowed(t *testing.T) {
	a, b := make(chan int), make(chan int)
	// A comment on the line above allows the place.
	//testcheck:allow the call does not return until the test ends it
	go func() {}()
	go func() {}() //testcheck:allow the call does not return until the test ends it
	var wg sync.WaitGroup
	//testcheck:allow the callers of the test run at the same time
	wg.Go(func() {})
	wg.Go(func() {}) //testcheck:allow the callers of the test run at the same time
	//testcheck:allow the test waits for a process outside the test
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var eg errgroup.Group
	//testcheck:allow the test starts a child helper
	eg.Go(func() error { return nil })
	eg.TryGo(func() error { return nil }) //testcheck:allow the test starts a child helper
	//testcheck:allow the test waits for a child process
	time.Sleep(time.Millisecond)
	<-time.After(time.Millisecond) //testcheck:allow the test waits for a child process
	//testcheck:allow the test wants the first of two answers
	select {
	case <-a:
	case <-b:
	case <-ctx.Done():
	}
}

func TestNotAllowed(t *testing.T) {
	// want +1 `needs the reason after it`
	//testcheck:allow
	go func() {}()

	//testcheck:allow the comment is two lines above the place // want `allows nothing here`

	go func() {}() // want `starts no goroutine`

	x := 1                //testcheck:allow the comment is at the end of another line // want `allows nothing here`
	go func() { _ = x }() // want `starts no goroutine`

	//testcheck:allowed is another word, and no comment of testcheck
	go func() {}() // want `starts no goroutine`

	// The comment allows only the line after it.
	//testcheck:allow the call does not return until the test ends it
	go func() {
		go func() {}() // want `starts no goroutine`
	}()
}
