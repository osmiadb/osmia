// Package node is tracked for transitive facts only: detcheck reports no
// rule locally and rejects //detcheck:allow.
package node

import (
	"sync"

	"golang.org/x/sync/errgroup"
)

func Bare() { // want Bare:"starts no goroutine"
	go func() {}()
}

func Joined(wg *sync.WaitGroup, g *errgroup.Group) { // want Joined:"starts no goroutine with sync.WaitGroup.Go"
	wg.Go(func() {})
	g.Go(func() error { return nil })
	g.TryGo(func() error { return nil })
}

func StrayAllowOnGoroutine() { // want StrayAllowOnGoroutine:"starts no goroutine"
	//detcheck:allow disallowed in node // want `is not allowed in github.com/osmiadb/osmia/internal/node`
	go func() {}()
}

// Ranges does what the other rules forbid. detcheck does not report it here,
// and keeps it in the fact of the function.
func Ranges(m map[string]int, c chan int) int { // want Ranges:"ranges over no map"
	sum := 0
	for _, v := range m {
		sum += v
	}
	select {
	case <-c:
	default:
	}
	return sum
}

func StrayAllowUnused() {
	//detcheck:allow disallowed in node // want `is not allowed in github.com/osmiadb/osmia/internal/node`
	_ = 1
}

func Probes(c chan int) {
	select {
	case c <- 1:
	default:
	}
}
