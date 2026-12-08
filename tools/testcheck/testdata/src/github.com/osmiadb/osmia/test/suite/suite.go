// Package suite is under test/, so every file of it is test code.
package suite

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

func wait(a, b chan int) {
	go func() {}() // want `starts no goroutine`
	var wg sync.WaitGroup
	wg.Go(func() {}) // want `starts no goroutine`
	var eg errgroup.Group
	eg.Go(func() error { return nil })    // want `starts no goroutine`
	eg.TryGo(func() error { return nil }) // want `starts no goroutine`
	time.Sleep(time.Millisecond)          // want `waits on no real time`
	select {                              // want `no select with two or more channel cases`
	case <-a:
	case <-b:
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second) // want `gives no context a time limit`
	defer cancel()
	<-ctx.Done()
}
