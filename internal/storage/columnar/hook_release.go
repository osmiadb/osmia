//go:build !osmiatest

package columnar

// writerStarts does nothing in the release build, which has no hook of the
// writers of the parts.
func writerStarts(string, string) {}

// breakRuns does nothing in the release build, which has no hook of breaks.
func breakRuns(error) {}
