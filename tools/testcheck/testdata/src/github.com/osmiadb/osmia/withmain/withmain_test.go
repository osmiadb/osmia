package withmain

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) { // want `TestMain does not call`
	os.Exit(m.Run()) // want `runs the tests through`
}

func TestA(t *testing.T) {}
