package background

import "sync"

// ForkJoin calls f(i) for each i from 0 to n-1, at the same time, and
// returns after every call returned. It calls f(0) on the goroutine of the
// caller, and each other call on a goroutine of its own. So the calls never
// outlive the caller, also when f(0) panics. A request uses it for its own
// work, such as the reads of each shard. It does nothing when n is less than
// 1.
func ForkJoin(n int, f func(i int)) {
	if n < 1 {
		return
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	for i := 1; i < n; i++ {
		//detcheck:allow the parts of a request, which ForkJoin joins before it returns
		wg.Go(func() { f(i) })
	}
	f(0)
}
