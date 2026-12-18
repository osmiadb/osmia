package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/proto"
)

// The tests in this file run osmia dlq redrive and osmia dlq delete against
// a server whose DLQ holds events of three tenants. They check what the
// commands change, and their exit codes.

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

// dlqCLIServer starts a server for c with the Stream jobs with TENANT KEY
// and the Consumer w, and moves the events e1, e2 of the tenant aaa, a1, a2
// of the tenant acme, and b1 of the tenant beta to the DLQ of w, one second
// apart, in the order e1, a1, b1, e2, a2. It returns the server, a client on the gRPC entry point,
// and the stream that consumes from w.
func dlqCLIServer(t *testing.T, c combination) (*osmiaServer, *client, *consumeStream) {
	t.Helper()
	s, _, g, advance := dlqOpsServer(t, c)
	g.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents), sqlStep("CREATE CONSUMER w ON jobs"))
	g.emitIn(t, "aaa", sqlStep("EMIT INTO jobs (type, payload) VALUES ('e1', X'01')"), sqlStep("EMIT INTO jobs (type, payload) VALUES ('e2', X'02')"))
	g.emitIn(t, "acme", sqlStep("EMIT INTO jobs (type, payload) VALUES ('a1', X'03')"), sqlStep("EMIT INTO jobs (type, payload) VALUES ('a2', X'04')"))
	g.emitIn(t, "beta", sqlStep("EMIT INTO jobs (type, payload) VALUES ('b1', X'05')"))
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

// checkDLQ checks the types of the events of the DLQ of the Consumer
// consumer of a Stream with TENANT KEY, of every tenant.
func checkDLQ(t *testing.T, g *client, consumer string, types ...string) {
	t.Helper()
	g.checkQueryIn(t, "", "CROSS TENANT SELECT type FROM dead_letters("+consumer+")", typeColumn, typeRows(types...), false)
}

// dlqFenceToken is a fence token in its canonical form.
const dlqFenceToken = "osmia_fence_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"

// osmia dlq redrive and osmia dlq delete take the events of the DLQ for
// which --where holds: with --tenant, the events of that tenant; without it,
// the events of every tenant. The summary names a tenant by the full name of
// its type and its tenant ID. --limit takes the tenants in order, and the
// oldest first in each. A second run takes the events that the first one
// left. --dry-run and a run on a standard input that is not a terminal
// without --yes change nothing, and the second fails with the exit code 3.
// --fence-token without --tenant, and a value of --fence-token or of
// OSMIA_FENCE_TOKEN that is not a fence token in its canonical form, fail
// with 3 and change nothing; the error does not show the value. An empty
// --tenant or OSMIA_TENANT names no tenant, and also fails with 3 and changes
// nothing: it does not take the events of every tenant.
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
				{nil, 5, []any{"public.tk_string:aaa", "public.tk_string:acme", "public.tk_string:beta"}},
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
			dlqCLI(t, s, cmd, "w", "--yes", "--fence-token", dlqFenceToken).wantExit(t, 3)
			dlqCLI(t, s, cmd, "w", "--dry-run", "--fence-token", dlqFenceToken).wantExit(t, 3)
			for _, bad := range []string{"osmia_fence_", dlqFenceToken[:54] + "B", "osmia_tok_" + dlqFenceToken[len("osmia_fence_"):]} {
				r := dlqCLI(t, s, cmd, "w", "--yes", "--tenant", "tk_string:acme", "--fence-token", bad)
				r.wantExit(t, 3)
				if len(bad) > len("osmia_fence_") && strings.Contains(r.stderr, bad) {
					t.Errorf("osmia dlq %s wrote the value of --fence-token: %q", cmd, r.stderr)
				}
			}
			r := runCLI(t, []string{"dlq", cmd, "w", "--yes", "--tenant", "tk_string:acme", "--addr", s.addr}, []string{"OSMIA_FENCE_TOKEN=osmia_fence_"}, "")
			r.wantExit(t, 3)
			dlqCLI(t, s, cmd, "w", "--yes", "--tenant", "").wantExit(t, 3)
			runCLI(t, []string{"dlq", cmd, "w", "--yes", "--addr", s.addr}, []string{"OSMIA_TENANT="}, "").wantExit(t, 3)
		}
		checkDLQ(t, g, "w", all...)

		dlqCLI(t, s, "redrive", "w", "--yes", "--tenant", "tk_string:acme", "--limit", "1").wantExit(t, 0)
		checkDLQ(t, g, "w", "a2", "b1", "e1", "e2")
		cs.credit(t, 1)
		if redriven := eventTypes(cs.take(t, 1)); !slices.Equal(redriven, []string{"a1"}) {
			t.Errorf("the deliveries after the redrive are %v, want a1", redriven)
		}

		dlqCLI(t, s, "redrive", "public.w", "--yes", "--where", "type <> 'e2'", "--limit", "2").wantExit(t, 0)
		checkDLQ(t, g, "w", "b1", "e2")
		cs.credit(t, 2)
		redriven := eventTypes(cs.take(t, 2))
		slices.Sort(redriven)
		if !slices.Equal(redriven, []string{"a2", "e1"}) {
			t.Errorf("the deliveries after the redrive are %v, want a2 and e1", redriven)
		}

		dlqCLI(t, s, "delete", "w", "--yes", "--tenant", "tk_string:beta", "--format", "table").wantExit(t, 0)
		checkDLQ(t, g, "w", "e2")
		dlqCLI(t, s, "delete", "w", "--yes", "--tenant", "tk_string:acme").wantExit(t, 0)
		checkDLQ(t, g, "w", "e2")
		dlqCLI(t, s, "delete", "w", "--yes").wantExit(t, 0)
		checkDLQ(t, g, "w")
	}))
}

// --tenant of osmia dlq names a tenant by its tenant type and its tenant
// ID, so the commands take the events of that tenant alone, and leave the
// events of the same tenant ID of another tenant type, which are the events
// of another Consumer. A tenant of another tenant type than the one of the
// Consumer fails. The summary names each tenant by the full name of its
// type and its tenant ID.
func TestDLQCLITakesTheTenantOfItsTenantType(t *testing.T) {
	parallel(t)
	runScenario(t, dlqCLIScenario(func(t *testing.T, c combination) {
		s, _, g, advance := dlqOpsServer(t, c)
		g.execDDL(t, sqlStep(createWorkspaceID), sqlStep(createCustomerID),
			sqlStep("CREATE STREAM wjobs (ws workspace_id, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (ws)"), sqlStep("CREATE CONSUMER w ON wjobs"),
			sqlStep("CREATE STREAM cjobs (cu customer_id, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (cu)"), sqlStep("CREATE CONSUMER cw ON cjobs"))
		g.emitIn(t, ofType("workspace_id", "42"), sqlStep("EMIT INTO wjobs (type, payload) VALUES ('ws', X'02')"))
		g.emitIn(t, ofType("customer_id", "42"), sqlStep("EMIT INTO cjobs (type, payload) VALUES ('cu', X'03')"))
		cs := g.consume(t, "w")
		termInOrder(t, g, advance, deliverByType(t, cs, 1), "ws")
		termInOrder(t, g, advance, deliverByType(t, g.consume(t, "cw"), 1), "cu")

		r := dlqCLI(t, s, "redrive", "w", "--dry-run")
		r.wantExit(t, 0)
		recs := r.jsonRecords(t)
		if len(recs) != 1 || recs[0]["total"] != float64(1) {
			t.Fatalf("osmia dlq redrive --dry-run shows %v, want a total of 1", recs)
		}
		var tenants []string
		for _, b := range recs[0]["breakdown"].([]any) {
			tenants = append(tenants, fmt.Sprint(b.(map[string]any)["tenant"]))
		}
		if want := []string{"public.workspace_id:42"}; !slices.Equal(tenants, want) {
			t.Errorf("osmia dlq redrive --dry-run shows the tenants %v, want %v", tenants, want)
		}

		dlqCLI(t, s, "delete", "cw", "--yes", "--tenant", "customer_id:42").wantExit(t, 0)
		checkDLQ(t, g, "cw")
		checkDLQ(t, g, "w", "ws")
		dlqCLI(t, s, "redrive", "w", "--yes", "--tenant", "customer_id:42").wantExit(t, 1)
		checkDLQ(t, g, "w", "ws")
		dlqCLI(t, s, "redrive", "w", "--yes", "--tenant", "workspace_id:42").wantExit(t, 0)
		checkDLQ(t, g, "w")
		cs.credit(t, 1)
		if m := cs.next(t); typeOf(m) != "ws" || !proto.Equal(m.GetTenant(), &osmiav1.TenantKey{Type: "public.workspace_id", Id: "42"}) {
			t.Errorf("the delivery after the redrive is %v, want ws of public.workspace_id:42", m)
		}
	}))
}

// osmia dlq takes the events of every tenant of a target whose TENANT KEY
// is of a tenant type over UUID, INT64, or UINT64, as of a tenant type over
// STRING: without --tenant, the summary names each tenant by the full name
// of its type and its tenant ID, and the run takes the events of each
// tenant.
func TestDLQCLITakesTheTenantsOfEachBaseType(t *testing.T) {
	parallel(t)
	runScenario(t, dlqCLIScenario(func(t *testing.T, c combination) {
		s, _, g, _ := dlqOpsServer(t, c)
		for _, tc := range []struct {
			typ, create string
			ids         []string
		}{
			{"tk_uuid", createTKUUID, []string{"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091", "f193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}},
			{"tk_int64", createTKInt64, []string{"-5", "42"}},
			{"tk_uint64", createTKUint64, []string{"18446744073709551615", "7"}},
		} {
			q := "q_" + tc.typ
			g.execDDL(t, sqlStep(tc.create), sqlStep("CREATE QUEUE "+q+" (tn "+tc.typ+", type Nullable(STRING)) TENANT KEY (tn)"))
			var want []string
			for _, id := range tc.ids {
				want = append(want, "public."+tc.typ+":"+id)
			}
			slices.Sort(want)
			for _, cmd := range []string{"redrive", "delete"} {
				for _, id := range tc.ids {
					g.emitIn(t, ofType(tc.typ, id), sqlStep("INSERT INTO dead_letters("+q+") (type) VALUES ('a'), ('b')"))
				}
				r := dlqCLI(t, s, cmd, q, "--dry-run")
				r.wantExit(t, 0)
				recs := r.jsonRecords(t)
				if len(recs) != 1 || recs[0]["total"] != float64(4) {
					t.Fatalf("osmia dlq %s %s --dry-run shows %v, want a total of 4", cmd, q, recs)
				}
				var tenants []string
				for _, b := range recs[0]["breakdown"].([]any) {
					if tn := fmt.Sprint(b.(map[string]any)["tenant"]); !slices.Contains(tenants, tn) {
						tenants = append(tenants, tn)
					}
				}
				slices.Sort(tenants)
				if !slices.Equal(tenants, want) {
					t.Errorf("osmia dlq %s %s --dry-run shows the tenants %v, want %v", cmd, q, tenants, want)
				}
				dlqCLI(t, s, cmd, q, "--yes").wantExit(t, 0)
				g.checkQueryIn(t, "", "CROSS TENANT SELECT type FROM dead_letters("+q+")", typeColumn, nil, false)
			}
		}
	}))
}

// osmia dlq takes a Queue as its target, as a Consumer: without --tenant,
// the events of every tenant of a Queue with TENANT KEY, and the events with
// no tenant of a Queue without it. The events of a TENANT KEY Queue with
// more than one column of a tenant type are those of the tenant of its
// TENANT KEY. Redriven events are delivered again by the Queue.
func TestDLQCLIRedrivesAndDeletesTheEventsOfAQueue(t *testing.T) {
	parallel(t)
	runScenario(t, dlqCLIScenario(func(t *testing.T, c combination) {
		s, _, g, _ := dlqOpsServer(t, c)
		g.execDDL(t, sqlStep(createTKString),
			sqlStep("CREATE QUEUE tq (ws tk_string, other tk_string, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (ws)"),
			sqlStep("CREATE QUEUE gq (type Nullable(STRING), payload Nullable(BYTES))"))
		g.emitIn(t, "acme", sqlStep("INSERT INTO dead_letters(tq) (other, type) VALUES ('beta', 'a1'), ('beta', 'a2')"))
		g.emitIn(t, "beta", sqlStep("INSERT INTO dead_letters(tq) (other, type) VALUES ('acme', 'b1')"))
		g.emitIn(t, "", sqlStep("INSERT INTO dead_letters(gq) (type) VALUES ('g1'), ('g2')"))

		for _, tc := range []struct {
			queue   string
			total   float64
			tenants []any
		}{
			{"tq", 3, []any{"public.tk_string:acme", "public.tk_string:beta"}},
			{"gq", 2, []any{nil}},
		} {
			r := dlqCLI(t, s, "redrive", tc.queue, "--dry-run")
			r.wantExit(t, 0)
			recs := r.jsonRecords(t)
			if len(recs) != 1 || recs[0]["total"] != tc.total {
				t.Fatalf("osmia dlq redrive %s --dry-run shows %v, want a total of %v", tc.queue, recs, tc.total)
			}
			var tenants []any
			for _, b := range recs[0]["breakdown"].([]any) {
				if tn := b.(map[string]any)["tenant"]; !slices.Contains(tenants, tn) {
					tenants = append(tenants, tn)
				}
			}
			if !slices.Equal(tenants, tc.tenants) {
				t.Errorf("osmia dlq redrive %s --dry-run shows the tenants %v, want %v", tc.queue, tenants, tc.tenants)
			}
		}

		dlqCLI(t, s, "redrive", "tq", "--yes", "--where", "type <> 'a2'").wantExit(t, 0)
		g.checkQueryIn(t, "", "CROSS TENANT SELECT type FROM dead_letters(tq)", typeColumn, typeRows("a2"), false)
		for _, tn := range []string{"acme", "beta"} {
			cs := g.consumeFor(t, "tq", tn)
			cs.credit(t, 1)
			if m := cs.next(t); m.GetRedriveCount() != 1 || m.GetTenant().GetId() != tn {
				t.Errorf("the delivery of tq after the redrive is %v, want an event of %s with one redrive", m, tn)
			}
			cs.close(t)
		}
		dlqCLI(t, s, "delete", "tq", "--yes", "--tenant", "tk_string:acme").wantExit(t, 0)
		g.checkQueryIn(t, "", "CROSS TENANT SELECT type FROM dead_letters(tq)", typeColumn, nil, false)

		dlqCLI(t, s, "delete", "public.gq", "--yes", "--limit", "1").wantExit(t, 0)
		g.checkQueryIn(t, "", "SELECT type FROM dead_letters(gq)", typeColumn, typeRows("g2"), false)
		dlqCLI(t, s, "redrive", "gq", "--yes").wantExit(t, 0)
		g.checkQueryIn(t, "", "SELECT type FROM dead_letters(gq)", typeColumn, nil, false)
		cs := g.consume(t, "gq")
		cs.credit(t, 1)
		if m := cs.next(t); typeOf(m) != "g2" {
			t.Errorf("the delivery of gq after the redrive is %s, want g2", typeOf(m))
		}
	}))
}
