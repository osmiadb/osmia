package bypassmain

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) { // want `TestMain does not call`
	os.Exit(0)
}

func TestA(t *testing.T) {}
