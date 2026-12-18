// Package node is a package of the product outside the trees of every rule:
// detcheck reports its goroutines, and no other rule.
package node

import (
	"sync"

	"golang.org/x/sync/errgroup"
)

func Bare() { // want Bare:"starts no goroutine"
	go func() {}() // want `a go statement starts a goroutine outside internal/background`
}

func Joined(wg *sync.WaitGroup, g *errgroup.Group) { // want Joined:"starts no goroutine with sync.WaitGroup.Go"
	wg.Go(func() {})                     // want `sync\.WaitGroup\.Go starts a goroutine outside internal/background`
	g.Go(func() error { return nil })    // want `errgroup\.Group\.Go starts a goroutine outside internal/background`
	g.TryGo(func() error { return nil }) // want `errgroup\.Group\.TryGo starts a goroutine outside internal/background`
}

func Allowed() {
	//detcheck:allow the goroutine of a request, which ends with the request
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

func Unused() {
	//detcheck:allow nothing starts here // want `allows nothing here`
	_ = 1
}

func Selects(c, d chan int) { // want Selects:"has no select"
	select {
	case <-c:
	case <-d:
	}
}

func Probes(c chan int) {
	select {
	case c <- 1:
	default:
	}
}

func StaleProbeAllowance(c chan int) {
	//detcheck:allow a probe needs no allowance // want `allows nothing here`
	select {
	case <-c:
	default:
	}
}
