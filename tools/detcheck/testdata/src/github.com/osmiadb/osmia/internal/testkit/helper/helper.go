// Package helper is a test kit: detcheck reports nothing in it.
package helper

func Start(m map[string]int) {
	go func() {}()
	for range m {
	}
}
