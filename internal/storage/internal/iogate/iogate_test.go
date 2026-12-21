package iogate

import (
	"errors"
	"testing"
	"testing/synctest"
)

func TestRunReleasesOnPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		var seen error
		g := New(func(err error) {
			calls++
			seen = err
		})

		var panicked any
		func() {
			defer func() { panicked = recover() }()
			_ = g.Run(func() error {
				panic("boom")
			})
		}()
		if panicked != "boom" {
			t.Fatalf("panic = %v, want %q", panicked, "boom")
		}

		errBoom := errors.New("boom failure")
		if got := g.Fail(errBoom); !errors.Is(got, errBoom) {
			t.Fatalf("Fail = %v, want %v", got, errBoom)
		}
		if got := g.Err(); !errors.Is(got, errBoom) {
			t.Fatalf("Err = %v, want %v", got, errBoom)
		}
		if calls != 1 || !errors.Is(seen, errBoom) {
			t.Fatalf("onBroken called %d times with %v, want 1 call with %v", calls, seen, errBoom)
		}
	})
}

func TestFailDrainsInFlightAndRunsOnBrokenOnceOutsideLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		var seen, seenInErr error
		var g *Gate
		g = New(func(err error) {
			calls++
			seen = err
			// Calling Err inside onBroken deadlocks if Fail still holds mu.
			seenInErr = g.Err()
		})

		inFlightStarted := make(chan struct{})
		releaseInFlight := make(chan struct{})
		inFlightDone := make(chan error, 1)
		go func() {
			inFlightDone <- g.Run(func() error {
				close(inFlightStarted)
				<-releaseInFlight
				return nil
			})
		}()
		<-inFlightStarted

		err1 := errors.New("first")
		err2 := errors.New("second")
		fail1 := make(chan error, 1)
		fail2 := make(chan error, 1)
		go func() { fail1 <- g.Fail(err1) }()
		go func() { fail2 <- g.Fail(err2) }()
		synctest.Wait()

		select {
		case got := <-fail1:
			t.Fatalf("fail1 returned %v before in-flight operation finished", got)
		default:
		}
		select {
		case got := <-fail2:
			t.Fatalf("fail2 returned %v before in-flight operation finished", got)
		default:
		}

		blockedRan := false
		blockedBegin := make(chan error, 1)
		go func() {
			blockedBegin <- g.Run(func() error {
				blockedRan = true
				return nil
			})
		}()
		synctest.Wait()

		select {
		case got := <-blockedBegin:
			t.Fatalf("Run returned %v while breaking", got)
		default:
		}

		close(releaseInFlight)
		if err := <-inFlightDone; err != nil {
			t.Fatalf("in-flight Run = %v, want nil", err)
		}
		got1 := <-fail1
		got2 := <-fail2
		gotBegin := <-blockedBegin

		if got1 == nil || (!errors.Is(got1, err1) && !errors.Is(got1, err2)) {
			t.Fatalf("fail1 = %v, want err1 or err2", got1)
		}
		if !errors.Is(got2, got1) {
			t.Fatalf("fail2 = %v, want winning error %v", got2, got1)
		}
		if !errors.Is(gotBegin, got1) || blockedRan {
			t.Fatalf("blocked Run = %v (ran=%v), want %v (ran=false)", gotBegin, blockedRan, got1)
		}
		if calls != 1 || !errors.Is(seen, got1) || !errors.Is(seenInErr, got1) {
			t.Fatalf("onBroken calls=%d seen=%v seenInErr=%v, want 1 call with %v", calls, seen, seenInErr, got1)
		}
	})
}

func TestBeginAndRunRejectAfterFail(t *testing.T) {
	err1 := errors.New("broken")
	g := New(nil)
	if got := g.Fail(err1); !errors.Is(got, err1) {
		t.Fatalf("Fail = %v, want %v", got, err1)
	}
	if got := g.Begin(); !errors.Is(got, err1) {
		t.Fatalf("Begin = %v, want %v", got, err1)
	}
	called := false
	if got := g.Run(func() error {
		called = true
		return nil
	}); !errors.Is(got, err1) || called {
		t.Fatalf("Run = %v (called=%v), want %v (called=false)", got, called, err1)
	}
}

func TestFailWithNilErrorBreaksOnce(t *testing.T) {
	var calls int
	var seen error
	g := New(func(err error) {
		calls++
		seen = err
	})

	first := g.Fail(nil)
	if first == nil || !errors.Is(first, errNilFailure) {
		t.Fatalf("Fail(nil) = %v, want %v", first, errNilFailure)
	}
	if second := g.Fail(errors.New("later")); !errors.Is(second, first) {
		t.Fatalf("second Fail = %v, want %v", second, first)
	}
	if got := g.Begin(); !errors.Is(got, first) {
		t.Fatalf("Begin = %v, want %v", got, first)
	}
	if calls != 1 || !errors.Is(seen, first) {
		t.Fatalf("onBroken calls=%d seen=%v, want 1 call with %v", calls, seen, first)
	}
}
