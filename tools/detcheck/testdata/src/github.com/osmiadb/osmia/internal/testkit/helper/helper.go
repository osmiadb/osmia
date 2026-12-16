// Package helper is a test kit: detcheck reports its goroutines, its selects
// with two or more channel cases, and its unseeded randomness, unless a
// //detcheck:allow gives the reason.
package helper

import (
	crand "crypto/rand"
	"hash/maphash"
	"math/rand/v2"
	"sync"

	"golang.org/x/sync/errgroup"
)

func Start(m map[string]int, a, b chan int) {
	go func() {}() // want `a test helper starts a goroutine`
	//detcheck:allow the call runs beside the test, which waits for it
	go func() {}()
	go func() {}() //detcheck:allow the call runs beside the test, which waits for it

	// The order of a map is not reported: a helper collects and sorts.
	for range m {
	}

	select { // want `a test helper has a select with two or more channel cases`
	case <-a:
	case <-b:
	}
	select {
	case <-a:
	default:
	}

	var wg sync.WaitGroup
	wg.Go(func() {}) // want `a test helper starts a goroutine with sync.WaitGroup.Go`
	var eg errgroup.Group
	eg.Go(func() error { return nil }) // want `a test helper starts a goroutine with errgroup.Group.Go`
}

func Draw() {
	_ = rand.IntN(3) // want `a test helper calls math/rand/v2.IntN, whose result no seed of the test fixes`
	r := rand.New(rand.NewPCG(1, 2))
	_ = r.IntN(3)
	buf := make([]byte, 4)
	_, _ = crand.Read(buf) // want `a test helper calls crypto/rand.Read`
	_ = maphash.MakeSeed() // want `a test helper calls hash/maphash.MakeSeed`
	//detcheck:allow the token only names a file of the test
	_, _ = crand.Read(buf)
}

func Stale() {
	//detcheck:allow nothing starts here // want `//detcheck:allow allows nothing here`
	_ = 1

	// want +1 `//detcheck:allow needs the reason after it`
	//detcheck:allow
	go func() {}()
}
