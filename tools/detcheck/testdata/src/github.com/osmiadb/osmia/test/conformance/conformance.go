package conformance

import (
	"maps"
	"math/rand/v2"
)

// Conformance tests are outside the oracle profile.
func Allowed(m map[string]int) {
	for range m {
	}
	_ = maps.Keys(m)
	_ = rand.IntN(3)
}
