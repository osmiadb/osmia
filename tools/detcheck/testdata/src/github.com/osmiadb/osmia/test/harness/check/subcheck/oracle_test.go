package oracle

import (
	"maps"
	"math/rand/v2"
)

// Test files inside oracle packages are skipped by detcheck.
func helperInTest(m map[string]int) {
	for range m {
	}
	_ = maps.Keys(m)
	_ = rand.IntN(3)
}
