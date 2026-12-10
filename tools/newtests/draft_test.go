package main

import (
	"runtime"
	"testing"
)

func TestDraftAddedTestFailsWithOneCPU(t *testing.T) {
	if runtime.GOMAXPROCS(0) == 1 {
		t.Fatal("fails with one CPU")
	}
}
