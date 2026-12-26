package main

import (
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) {
	code := leakcheck.Run(m)
	cleanupTier1Bundle()
	os.Exit(code)
}
