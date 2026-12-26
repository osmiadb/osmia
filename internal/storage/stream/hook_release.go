//go:build !osmiatest

package stream

func breakRuns(error) {}

func stepStarts(string, string) {}

func stampBeforeDrain([]SegStamp) {}

func appendGapStarts() {}

func drainStarts() {}
