package leakcheck

import (
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestMain(m *testing.M) { os.Exit(Run(m)) }

const leaked = "goroutine 7 [chan receive]:\nexample.f(...)\n\t/x.go:1 +0x1\ncreated by example.start in goroutine 1\n\t/x.go:2 +0x2"

func TestCheckFailsWhenAGoroutineRemains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out strings.Builder
		code := check(&out, func() []string { return []string{leaked} }, nil, time.Second)
		if code != 1 {
			t.Fatalf("check = %d, want 1", code)
		}
		if !strings.Contains(out.String(), leaked) {
			t.Errorf("output %q does not contain leaked stack", out.String())
		}
	})
}

func TestCheckPassesWhenNoGoroutineRemains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out strings.Builder
		code := check(&out, func() []string { return nil }, nil, time.Second)
		if code != 0 || out.Len() != 0 {
			t.Fatalf("check = %d, out = %q, want 0 and empty", code, out.String())
		}
	})
}
