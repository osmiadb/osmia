// Package journaltest is a *test helper package: detcheck reports nothing in it.
package journaltest

func Start(m map[string]int) {
	go func() {}()
	for range m {
	}
}
