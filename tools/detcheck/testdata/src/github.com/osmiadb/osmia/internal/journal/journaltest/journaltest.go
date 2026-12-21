// Package journaltest is a *test helper package: its goroutines carry
// //detcheck:allow with the reason, as the product does.
package journaltest

func Start(m map[string]int) {
	//detcheck:allow Run runs beside the test until Stop
	go func() {}()
	go func() {}() // want `a test helper starts a goroutine`
	for range m {  // want `a test helper ranges over a map`
	}
}
