//go:build !osmiatest

package types

// HoleMemorySize always returns (0, false) when hole values are disabled.
func HoleMemorySize(Value) (int, bool) { return 0, false }

func (Value) rejectHole() {}
