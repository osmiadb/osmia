// Package helper is a test kit: detcheck reports its goroutines, its selects
// with two or more channel cases, and its unseeded randomness, unless a
// //detcheck:allow gives the reason.
package helper

import (
	crand "crypto/rand"
	"hash/maphash"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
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
	_ = reflect.ValueOf(m).MapKeys()              // want `a test helper calls reflect.Value.MapKeys`
	_ = reflect.ValueOf(m).MapRange()             // want `a test helper calls reflect.Value.MapRange`
	_, _, _ = reflect.Select(nil)                 // want `a test helper calls reflect.Select, which picks among the ready cases at random`
	_, _, _ = reflect.Select(nil)                 //detcheck:allow the cases are never ready at once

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
	_ = uuid.NewV4()       // want `a test helper calls uuid.NewV4`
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
