// Package helper is a test kit: detcheck reports its goroutines, its selects
// with two or more channel cases, and its unseeded randomness, unless a
// //detcheck:allow gives the reason.
package helper

import (
	"context"
	crand "crypto/rand"
	"hash/maphash"
	"io"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
	"uuid"

	"golang.org/x/sync/errgroup"
)

func Start(m map[string]int, a, b chan int) {
	go func() {}() // want `a test helper starts a goroutine`
	//detcheck:allow the call runs beside the test, which waits for it
	go func() {}()
	go func() {}() //detcheck:allow the call runs beside the test, which waits for it

	for range m { // want `a test helper ranges over a map, which visits a map in map order`
	}
	//detcheck:allow no allow admits the order of a map // want `//detcheck:allow allows nothing here`
	for range m { // want `a test helper ranges over a map`
	}
	for range slices.Sorted(maps.Keys(m)) {
	}
	_ = slices.SortedFunc(maps.Keys(m), strings.Compare)
	_ = slices.Sorted(maps.Values(m))
	_ = slices.Collect(maps.Keys(m))   // want `a test helper uses maps.Keys other than as slices.Sorted`
	_ = slices.Collect(maps.Values(m)) // want `a test helper uses maps.Values other than as slices.Sorted`
	for range maps.All(m) {            // want `a test helper uses maps.All other than as slices.Sorted`
	}
	keys := maps.Keys[map[string]int] // want `a test helper uses maps.Keys other than as slices.Sorted`
	_ = keys
	maps.DeleteFunc(m, func(string, int) bool { return false })     // want `a test helper calls maps.DeleteFunc, which visits a map in map order`
	_ = maps.EqualFunc(m, m, func(a, b int) bool { return a == b }) // want `a test helper calls maps.EqualFunc`
	var sm sync.Map
	sm.Range(func(any, any) bool { return true }) // want `a test helper calls sync.Map.Range`
	rv := reflect.ValueOf(m)
	_ = rv.MapKeys()  // want `a test helper calls reflect.Value.MapKeys`
	_ = rv.MapRange() // want `a test helper calls reflect.Value.MapRange`
	_ = rv.Seq()      // want `a test helper calls reflect.Value.Seq`
	_ = rv.Seq2()     // want `a test helper calls reflect.Value.Seq2`
	f := rv.Seq       // want `a test helper uses reflect.Value.Seq`
	g := rv.MapKeys   // want `a test helper uses reflect.Value.MapKeys`
	_, _ = f, g
	_, _, _ = reflect.Select(nil) // want `a test helper calls reflect.Select, which picks among the ready cases at random`
	_, _, _ = reflect.Select(nil) //detcheck:allow the cases are never ready at once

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
	_, _ = crand.Read(buf)                // want `a test helper calls crypto/rand.Read`
	_, _ = io.ReadFull(crand.Reader, buf) // want `a test helper uses crypto/rand.Reader`
	_ = maphash.MakeSeed()                // want `a test helper calls hash/maphash.MakeSeed`
	_ = uuid.NewV4()                      // want `a test helper calls uuid.NewV4`
	//detcheck:allow the token only names a file of the test
	_, _ = crand.Read(buf)
	//detcheck:allow the token only names a file of the test
	_, _ = io.ReadFull(crand.Reader, buf)
}

func ClockAndDeadlines(ctx context.Context) {
	t := time.Now()                            // want `a test helper uses time.Now, which reads or waits on the clock`
	_ = time.Since(t)                          // want `a test helper uses time.Since, which reads or waits on the clock`
	_ = time.Until(t)                          // want `a test helper uses time.Until, which reads or waits on the clock`
	_ = time.After(time.Second)                // want `a test helper uses time.After, which reads or waits on the clock`
	_ = time.AfterFunc(time.Second, func() {}) // want `a test helper uses time.AfterFunc, which reads or waits on the clock`
	_ = time.NewTimer(time.Second)             // want `a test helper uses time.NewTimer, which reads or waits on the clock`
	_ = time.NewTicker(time.Second)            // want `a test helper uses time.NewTicker, which reads or waits on the clock`
	_ = time.Tick(time.Second)                 // want `a test helper uses time.Tick, which reads or waits on the clock`
	time.Sleep(time.Second)                    // want `a test helper uses time.Sleep, which reads or waits on the clock`
	nowFn := time.Now                          // want `a test helper uses time.Now, which reads or waits on the clock`
	_ = nowFn
	//detcheck:allow safety cap for a live run
	ctx, cancel := context.WithTimeoutCause(ctx, time.Second, nil)
	cancel()
	_, c1 := context.WithTimeoutCause(ctx, time.Second, nil) // want `a test helper uses context.WithTimeoutCause, which sets a deadline or timeout timer`
	c1()
	_, c2 := context.WithTimeout(ctx, time.Second) // want `a test helper uses context.WithTimeout, which sets a deadline or timeout timer`
	c2()
	_, c3 := context.WithDeadline(ctx, time.Time{}) // want `a test helper uses context.WithDeadline, which sets a deadline or timeout timer`
	c3()
	_, c4 := context.WithDeadlineCause(ctx, time.Time{}, nil) // want `a test helper uses context.WithDeadlineCause, which sets a deadline or timeout timer`
	c4()
	wtFn := context.WithTimeout // want `a test helper uses context.WithTimeout, which sets a deadline or timeout timer`
	_ = wtFn
}

func Stale() {
	//detcheck:allow nothing starts here // want `//detcheck:allow allows nothing here`
	_ = 1

	// want +1 `//detcheck:allow needs the reason after it`
	//detcheck:allow
	go func() {}()
}
