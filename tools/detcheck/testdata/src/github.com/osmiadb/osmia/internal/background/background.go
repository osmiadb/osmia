// Package background may annotate async coordination goroutines and selects
// with //detcheck:allow so storage callers do not inherit non-determinism facts.
package background

func Allowed(ch, done chan struct{}) {
	//detcheck:allow background worker loop
	go func() {
		//detcheck:allow waits for work or stop
		select {
		case <-ch:
		case <-done:
		}
	}()
}

func UnallowedSelect(ch, done chan struct{}) { // want UnallowedSelect:"has no select"
	select {
	case <-ch:
	case <-done:
	}
}

func Unused() {
	//detcheck:allow nothing starts here // want `allows nothing here`
	_ = 1
}
