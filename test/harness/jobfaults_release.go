//go:build !osmiatest

package harness

import (
	"context"
	"errors"
)

func jobKillScenes() []string              { return nil }
func jobClockScenes() []string             { return nil }
func jobDisconnectScenes() []string        { return nil }
func jobDiskFullScenes() []string          { return nil }
func jobBackupDestinationScenes() []string { return nil }

func jobKillFaultRun(context.Context, string, Seed, []string) (*Result, int, error) {
	return nil, 0, errors.New("the online DDL job kill fault variant needs the test-only build; run the tests with -tags osmiatest")
}

func jobClockFaultRun(context.Context, string, Seed, []string) (*Result, int, error) {
	return nil, 0, errors.New("the online DDL job clock fault variant needs the test-only build; run the tests with -tags osmiatest")
}

func jobDisconnectFaultRun(context.Context, string, Seed, []string) (*Result, int, error) {
	return nil, 0, errors.New("the online DDL job disconnect fault variant needs the test-only build; run the tests with -tags osmiatest")
}

func jobDiskFullFaultRun(context.Context, string, Seed, []string) (*Result, int, error) {
	return nil, 0, errors.New("the online DDL job disk-full fault variant needs the test-only build; run the tests with -tags osmiatest")
}

func jobBackupDestinationFaultRun(context.Context, string, Seed, []string, *Result) (int, error) {
	return 0, errors.New("the online DDL job backup destination fault variant needs the test-only build; run the tests with -tags osmiatest")
}
