package conformance

import (
	"slices"
	"testing"
)

// The tests in this file run osmia dlq redrive and osmia dlq delete against
// a server whose DLQ holds events with no tenant and with two tenants. They
// check what the commands change, and their exit codes.

// dlqCLIScenario is a scenario of osmia dlq. The CLI sends its own requests
// on the gRPC entry point.
func dlqCLIScenario(run func(t *testing.T, c combination)) scenario {
	return scenario{
		entry:  GRPCOnly("osmia dlq sends its requests on the gRPC entry point"),
		config: AllConfigs(),
		send:   BatchOnly("osmia dlq sends each chunk as one ExecuteTx"),
		run:    run,
	}
}

// dlqCLIServer starts a server for c with the Stream jobs and the Consumer w,
// and moves the events e1, e2 with no tenant, a1, a2 of the tenant acme, and
// b1 of the tenant beta to the DLQ of w, one second apart, in the order e1,
// a1, b1, e2, a2. It returns the server, a client on the gRPC entry point,
// and the stream that consumes from w.
func dlqCLIServer(t *testing.T, c combination) (*osmiaServer, *client, *consumeStream) {
	t.Helper()
	s, _, g, advance := dlqOpsServer(t, c)
	g.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs"), sqlStep("CREATE CONSUMER w ON jobs"))
	g.emitIn(t, "", sqlStep("EMIT INTO jobs TYPE 'e1' PAYLOAD X'01'"), sqlStep("EMIT INTO jobs TYPE 'e2' PAYLOAD X'02'"))
	g.emitIn(t, "acme", sqlStep("EMIT INTO jobs TYPE 'a1' PAYLOAD X'03'"), sqlStep("EMIT INTO jobs TYPE 'a2' PAYLOAD X'04'"))
	g.emitIn(t, "beta", sqlStep("EMIT INTO jobs TYPE 'b1' PAYLOAD X'05'"))
	cs := g.consume(t, "w")
	termInOrder(t, g, advance, deliverByType(t, cs, 5), "e1", "a1", "b1", "e2", "a2")
	return s, g, cs
}

// dlqCLI runs osmia dlq with args against the server s, with an empty
// standard input that is not a terminal.
func dlqCLI(t *testing.T, s *osmiaServer, args ...string) cliRun {
	t.Helper()
	return runCLI(t, append(append([]string{"dlq"}, args...), "--addr", s.addr), nil, "")
}

// checkDLQ checks the types of the events of the DLQ of w, of every tenant.
func checkDLQ(t *testing.T, g *client, types ...string) {
	t.Helper()
	g.checkEveryEvent(t, "SELECT type FROM dead_letters(w)", typeColumn, typeRows(types...), false)
}

// osmia dlq redrive and osmia dlq delete take the events of the DLQ for
// which --where holds: with --tenant, the events of that tenant; without it,
// the events with no tenant and the events of every tenant. The summary
// names a tenant by the full name of its type and its tenant ID. --limit
// takes the events with no tenant first, then the tenants in order, and the
// oldest first in each. A second run takes the events that the first one
// left. --dry-run and a run on a standard input that is not a terminal
// without --yes change nothing, and the second fails with the exit code 3.
// Redriven events are delivered again.
func TestDLQCLIRedrivesAndDeletesTheEventsOfATenant(t *testing.T) {
	parallel(t)
	runScenario(t, dlqCLIScenario(func(t *testing.T, c combination) {
		s, g, cs := dlqCLIServer(t, c)
		all := []string{"a1", "a2", "b1", "e1", "e2"}

		for _, cmd := range []string{"redrive", "delete"} {
			for _, tc := range []struct {
				args    []string
				total   float64
				tenants []any
			}{
				{nil, 5, []any{nil, "public.tk_string:acme", "public.tk_string:beta"}},
				{[]string{"--tenant", "tk_string:beta"}, 1, []any{"public.tk_string:beta"}},
			} {
				r := dlqCLI(t, s, append([]string{cmd, "w", "--dry-run"}, tc.args...)...)
				r.wantExit(t, 0)
				recs := r.jsonRecords(t)
				if len(recs) != 1 || recs[0]["total"] != tc.total {
					t.Fatalf("osmia dlq %s --dry-run %v shows %v, want a total of %v", cmd, tc.args, recs, tc.total)
				}
				var tenants []any
				for _, b := range recs[0]["breakdown"].([]any) {
					tenants = append(tenants, b.(map[string]any)["tenant"])
				}
				if !slices.Equal(tenants, tc.tenants) {
					t.Errorf("osmia dlq %s --dry-run %v shows the tenants %v, want %v", cmd, tc.args, tenants, tc.tenants)
				}
			}
			dlqCLI(t, s, cmd, "w").wantExit(t, 3)
		}
		checkDLQ(t, g, all...)

		dlqCLI(t, s, "redrive", "w", "--yes", "--tenant", "tk_string:acme", "--limit", "1").wantExit(t, 0)
		checkDLQ(t, g, "a2", "b1", "e1", "e2")
		cs.credit(t, 1)
		if redriven := eventTypes(cs.take(t, 1)); !slices.Equal(redriven, []string{"a1"}) {
			t.Errorf("the deliveries after the redrive are %v, want a1", redriven)
		}

		dlqCLI(t, s, "redrive", "public.w", "--yes", "--where", "type <> 'e2'", "--limit", "2").wantExit(t, 0)
		checkDLQ(t, g, "b1", "e2")
		cs.credit(t, 2)
		redriven := eventTypes(cs.take(t, 2))
		slices.Sort(redriven)
		if !slices.Equal(redriven, []string{"a2", "e1"}) {
			t.Errorf("the deliveries after the redrive are %v, want a2 and e1", redriven)
		}

		dlqCLI(t, s, "delete", "w", "--yes", "--tenant", "tk_string:beta", "--format", "table").wantExit(t, 0)
		checkDLQ(t, g, "e2")
		dlqCLI(t, s, "delete", "w", "--yes", "--tenant", "tk_string:acme").wantExit(t, 0)
		checkDLQ(t, g, "e2")
		dlqCLI(t, s, "delete", "w", "--yes").wantExit(t, 0)
		checkDLQ(t, g)
	}))
}
