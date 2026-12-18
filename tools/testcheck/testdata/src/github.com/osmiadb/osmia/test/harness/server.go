// Package harness is under test/, so every file of it is test code. The
// file server.go is a fault helper of test/harness, where the comment of
// testcheck may stand.
package harness

import (
	"context"
	"sync"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"
)

func allowed(t *testing.T) {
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

func notAllowed(t *testing.T) {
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
