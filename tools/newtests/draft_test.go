package main

import "testing"

func TestDraftAddedTestPasses(t *testing.T) {
	if !isTestName("TestX") {
		t.Fatal("TestX is not a test name")
	}
}
