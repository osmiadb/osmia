package leakcheck

import (
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestMain(m *testing.M) { os.Exit(Run(m)) }

func TestStacksHaveAGoroutineThatRemains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stop := make(chan struct{})
		go blockUntil(stop)
		synctest.Wait()
		found := false
		for _, s := range stacks() {
			if strings.HasPrefix(creator(s), "github.com/osmiadb/osmia/internal/testkit/leakcheck.TestStacksHaveAGoroutineThatRemains") && strings.Contains(s, "leakcheck.blockUntil(") {
				found = true
			}
		}
		close(stop)
		if !found {
			t.Error("stacks has no goroutine that runs blockUntil")
		}
	})
}

func blockUntil(stop chan struct{}) { <-stop }

const leaked = "goroutine 7 [chan receive]:\nexample.f(...)\n\t/x.go:1 +0x1\ncreated by example.start in goroutine 1\n\t/x.go:2 +0x2"

func TestCheckFailsWhenAGoroutineRemains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out strings.Builder
		looks := 0
		code := check(&out, func() []string { looks++; return []string{leaked} }, nil, time.Second)
		if code != 1 {
			t.Errorf("check returned %d, want 1", code)
		}
		if !strings.Contains(out.String(), "1 goroutines remain") || !strings.Contains(out.String(), leaked) {
			t.Errorf("check wrote %q, want the count and the stack", out.String())
		}
		if want := int(time.Second/poll) + 1; looks != want {
			t.Errorf("check looked at the goroutines %d times in the wait, want %d", looks, want)
		}
	})
}

func TestCheckPassesWhenTheGoroutinesEndInTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out strings.Builder
		looks := 0
		code := check(&out, func() []string {
			looks++
			if looks < 3 {
				return []string{leaked}
			}
			return nil
		}, nil, time.Second)
		if code != 0 || out.Len() != 0 {
			t.Errorf("check returned %d and wrote %q, want 0 and nothing", code, out.String())
		}
	})
}

func TestCheckPassesWhenAnEntryAllowsTheGoroutine(t *testing.T) {
	var out strings.Builder
	entries := []entry{{creator: "example", reason: "a test of check"}}
	if code := check(&out, func() []string { return []string{leaked} }, entries, 0); code != 0 {
		t.Errorf("check returned %d and wrote %q, want 0", code, out.String())
	}
}

func TestAnEntryAllowsAGoroutineByItsCreator(t *testing.T) {
	entries := []entry{{creator: "net/http", reason: "a test of isAllowed"}}
	cases := []struct {
		stack string
		want  bool
	}{
		{"goroutine 9 [IO wait]:\nnet/http.(*persistConn).readLoop(0xc000123)\n\t/go/src/net/http/transport.go:2300 +0x1a\ncreated by net/http.(*Transport).dialConn in goroutine 8\n\t/go/src/net/http/transport.go:1800 +0x2b", true},
		{"goroutine 9 [select]:\nnet/http.(*Transport).f()\n\t/x.go:1 +0x1\ncreated by example.start in goroutine 1\n\t/x.go:2 +0x2", false},
		{"goroutine 9 [select]:\nexample.loop()\n\t/x.go:1 +0x1\ncreated by net/http/internal.start in goroutine 1\n\t/x.go:2 +0x2", true},
		{"goroutine 9 [select]:\nexample.loop()\n\t/x.go:1 +0x1\ncreated by net/httpx.start in goroutine 1\n\t/x.go:2 +0x2", false},
		{"goroutine 9 [select]:\nexample.loop()\n\t/x.go:1 +0x1", false},
	}
	for _, c := range cases {
		if got := isAllowed(c.stack, entries); got != c.want {
			t.Errorf("isAllowed(%q) = %v, want %v", c.stack, got, c.want)
		}
	}
}

// TestTheFuzzingEntryAllowsTheGoroutineOfTheFuzzingEngine checks the entry
// that Run adds with -test.fuzz against the stack of the goroutine that the
// fuzzing engine leaves.
func TestTheFuzzingEntryAllowsTheGoroutineOfTheFuzzingEngine(t *testing.T) {
	const stack = `goroutine 20 [syscall]:
os/signal.signal_recv()
	/go/src/runtime/sigqueue.go:152 +0x98
os/signal.loop()
	/go/src/os/signal/signal_unix.go:23 +0x13
created by os/signal.Notify.func2.1 in goroutine 33
	/go/src/os/signal/signal.go:164 +0x1f`
	if !isAllowed(stack, entries(true)) {
		t.Error("the entry of fuzzing does not allow the goroutine of os/signal")
	}
	if isAllowed(stack, entries(false)) {
		t.Error("the entries allow the goroutine of os/signal without -test.fuzz")
	}
}

// TestNoEntryAllowsAGoroutineOfTheStore checks the entries of a test binary,
// with and without -test.fuzz: none allows a goroutine of the executor of
// the background work, which runs the stage and the task of the store of the
// Table / State layer, or of its storage engine. They end at Close.
func TestNoEntryAllowsAGoroutineOfTheStore(t *testing.T) {
	created := func(fn string) string {
		return "goroutine 9 [select]:\nexample.loop()\n\t/x.go:1 +0x1\ncreated by " + fn + " in goroutine 1\n\t/x.go:2 +0x2"
	}
	for _, fn := range []string{
		"github.com/osmiadb/osmia/internal/background.(*Executor).Stage",
		"github.com/osmiadb/osmia/internal/background.(*Executor).startLocked",
		"github.com/osmiadb/osmia/internal/storage/kv/internal/engine.(*Engine).x",
	} {
		for _, fuzz := range []bool{false, true} {
			if isAllowed(created(fn), entries(fuzz)) {
				t.Errorf("with -test.fuzz %v, a goroutine created by %s is allowed", fuzz, fn)
			}
		}
	}
	if !isAllowed(created("os/signal.Notify.func2.1"), entries(true)) {
		t.Error("the check of the entries allows no goroutine at all")
	}
}
