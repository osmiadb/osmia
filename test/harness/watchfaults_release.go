//go:build !osmiatest

package harness

import (
	"context"
	"errors"
)

func watchDiskFullScenes() []string { return nil }
func watchClockScenes() []string    { return nil }

func watchDiskFullFaultRun(context.Context, string, Seed, []string) (*Result, int, error) {
	return nil, 0, errors.New("the Watch disk-full fault variant needs the test-only build; run the tests with -tags osmiatest")
}

func watchClockFaultRun(context.Context, string, Seed, []string) (*Result, int, error) {
	return nil, 0, errors.New("the Watch clock fault variant needs the test-only build; run the tests with -tags osmiatest")
}

func runWatchCrashPoints(context.Context, string, Seed, int, []string) (*Result, int, error) {
	return nil, 0, errors.New("the Watch crash points need the test-only build; run the tests with -tags osmiatest")
}
