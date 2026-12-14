//go:build linux

package conformance

import (
	"strings"
	"testing"
)

// On a terminal, osmia dlq redrive and osmia dlq delete show the target and
// ask before they change anything. An answer other than y, or the end of
// the input, changes nothing and exits with 1. The answer y runs the
// command on the events with no tenant and on the events of every tenant.
func TestDLQCLIAsksOnATerminal(t *testing.T) {
	parallel(t)
	runScenario(t, dlqCLIScenario(func(t *testing.T, c combination) {
		s, g, _ := dlqCLIServer(t, c)
		args := func(cmd string) []string {
			return []string{"dlq", cmd, "w", "--where", "type <> 'b1'", "--addr", s.addr}
		}
		for _, cmd := range []string{"redrive", "delete"} {
			for _, answer := range []string{"n\n", endOfInput} {
				r := runOnTerminal(t, args(cmd), answer, false)
				r.wantExit(t, 1)
				if !strings.Contains(r.stderr, "? [y/N]") {
					t.Errorf("osmia dlq %s on a terminal does not ask: %q", cmd, r.stderr)
				}
			}
		}
		checkDLQ(t, g, "a1", "a2", "b1", "e1", "e2")
		runOnTerminal(t, args("delete"), "y\n", false).wantExit(t, 0)
		checkDLQ(t, g, "b1")
	}))
}
