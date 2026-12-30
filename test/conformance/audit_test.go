package conformance

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"google.golang.org/protobuf/types/known/durationpb"
)

// combinationAudit tracks runtime activity inside one combination subtest of
// runScenario / startReadOnlyIn and verifies in t.Cleanup that every declared
// axis was genuinely exercised (no bypassed startServer, no dead entryPoint,
// and no fake-interactive scenario that never opened a Transaction stream).
type combinationAudit struct {
	mu               sync.Mutex
	want             combination
	startedConfigs   map[configuration]int
	rpcEntryPoints   map[entryPoint]int
	txStreamsOpened  int
	bypassedStartSrv bool
}

var combinationAudits = &byTest[*combinationAudit]{values: map[string]*combinationAudit{}}

func startCombinationAudit(t *testing.T, c combination) *combinationAudit {
	t.Helper()
	a := &combinationAudit{
		want:           c,
		startedConfigs: map[configuration]int{},
		rpcEntryPoints: map[entryPoint]int{},
	}
	combinationAudits.set(t, a)
	t.Cleanup(func() { a.verify(t) })
	return a
}

func recordServerConfig(t *testing.T, cf configuration) {
	if a, ok := combinationAudits.nearest(t); ok {
		a.mu.Lock()
		a.startedConfigs[cf]++
		a.mu.Unlock()
	}
}

func recordStartServerCall(t *testing.T) {
	if a, ok := combinationAudits.nearest(t); ok {
		a.mu.Lock()
		if a.want.configuration != "" {
			a.bypassedStartSrv = true
		}
		a.mu.Unlock()
	}
}

// recordEntryPointTraffic records RPC activity on entryPoint e and counts
// interactive Transaction streams opened.
func recordEntryPointTraffic(t *testing.T, e entryPoint, procedure string) {
	if a, ok := combinationAudits.nearest(t); ok {
		a.mu.Lock()
		if e != "" {
			a.rpcEntryPoints[e]++
		}
		if strings.HasSuffix(procedure, "/Transaction") {
			a.txStreamsOpened++
		}
		a.mu.Unlock()
	}
}

func (a *combinationAudit) verify(t *testing.T) {
	t.Helper()
	if t.Failed() || t.Skipped() {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.bypassedStartSrv {
		t.Errorf("combinationAudit: scenario declared configuration %q but called startServer() directly instead of startIn(t, c.configuration)", a.want.configuration)
	}
	if a.want.configuration != "" && a.startedConfigs[a.want.configuration] == 0 {
		t.Errorf("combinationAudit: scenario declared configuration %q but never started a server in that configuration (started=%v)", a.want.configuration, a.startedConfigs)
	}
	if a.want.entryPoint != "" && a.rpcEntryPoints[a.want.entryPoint] == 0 {
		t.Errorf("combinationAudit: scenario declared entryPoint %q but sent 0 RPCs over it (seen=%v)", a.want.entryPoint, a.rpcEntryPoints)
	}
	if a.want.sendMode == sendInteractive && a.txStreamsOpened == 0 {
		t.Errorf("combinationAudit: scenario declared sendMode %q but opened 0 Transaction streams", a.want.sendMode)
	}
}

// auditInterceptor wraps Connect client streams to feed combinationAudit and
// enforce read-only RPC blocking inside startReadOnlyIn subtests.
func auditInterceptor(t *testing.T, e entryPoint, checkReadOnly bool) connect.ClientInterceptor {
	return func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			if checkReadOnly {
				if _, ro := readOnlyFixtures.nearest(t); ro {
					if isMutatingRPC(spec.Procedure) {
						t.Errorf("readOnlyGuard: mutating RPC %s is forbidden inside startReadOnlyIn", spec.Procedure)
						return nil, fmt.Errorf("readOnlyGuard: mutating RPC %s is forbidden", spec.Procedure)
					}
				}
			}
			recordEntryPointTraffic(t, e, spec.Procedure)
			return next(ctx, spec)
		}
	}
}

func isMutatingRPC(procedure string) bool {
	return strings.HasSuffix(procedure, "/Extend") ||
		strings.HasSuffix(procedure, "/Control") ||
		strings.HasSuffix(procedure, "/AdvanceClock")
}

// startClockControlledIn starts the test-only osmia binary for configuration cf
// with its clock stopped at clockStart, returning the server, its initial time,
// and a function that advances the clock by d (via TestService.AdvanceClock on
// --in-memory and via the os_clock control port on configSingleNode) and
// returns the new server time.
func startClockControlledIn(t *testing.T, cf configuration) (*osmiaServer, time.Time, func(time.Duration) time.Time) {
	t.Helper()
	recordServerConfig(t, cf)
	args := []string{"--listen", listenAnyPort}
	switch cf {
	case configInMemory:
		args = append(args, "--in-memory")
	case configSingleNode:
		args = append(args, "--data-dir", t.TempDir())
	case configHighAvailability:
		t.Fatalf("startClockControlledIn has no server for the configuration %q", cf)
	}
	p, control := startControlled(t, args)
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	now, err := time.Parse(time.RFC3339Nano, clockStart)
	if err != nil {
		t.Fatalf("parse clockStart %q: %v", clockStart, err)
	}
	var clockCl osmiav1connect.TestServiceClient
	if cf == configInMemory {
		var protocols http.Protocols
		protocols.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &protocols}
		t.Cleanup(tr.CloseIdleConnections)
		cc := connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: tr}, s.baseURL(), connecthttp.WithGRPC()))
		clockCl = osmiav1connect.NewTestServiceClient(cc)
	}
	return s, now, func(d time.Duration) time.Time {
		t.Helper()
		if cf != configInMemory {
			control(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + d.String() + `"}`)
			now = now.Add(d)
			return now
		}
		res, err := clockCl.AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(d)})
		if o := outcomeOf(t, "AdvanceClock", res, err); o.code != 0 {
			t.Fatalf("AdvanceClock by %s = %v, want a response", d, o)
		}
		now = res.GetNow().AsTime()
		return now
	}
}

// readOnlyFixture holds the shared server for one configuration inside
// startReadOnlyIn.
type readOnlyFixture struct {
	cf  configuration
	srv *osmiaServer
}

var readOnlyFixtures = &byTest[*readOnlyFixture]{values: map[string]*readOnlyFixture{}}

// readOnlyBaseline captures server write-state metrics immediately after setup.
type readOnlyBaseline struct {
	writeCommits uint64
	catalogVer   float64
	historyBytes float64
}

func scrapeReadOnlyBaseline(t *testing.T, s *osmiaServer) readOnlyBaseline {
	t.Helper()
	// Use context.Background because scrapeReadOnlyBaseline runs inside
	// t.Cleanup, after testing.T has canceled t.Context().
	families := endpointsScrapeCtx(t, context.Background(), s)
	var b readOnlyBaseline
	for _, m := range families["osmia_tx_commit_duration_seconds"].GetMetric() {
		if h := m.GetHistogram(); h != nil {
			b.writeCommits += h.GetSampleCount()
		}
	}
	for _, m := range families["osmia_catalog_version"].GetMetric() {
		if endpointsLabels(m)["role"] == "meta" && m.GetGauge() != nil {
			b.catalogVer = m.GetGauge().GetValue()
		}
	}
	for _, m := range families["osmia_tx_history_bytes"].GetMetric() {
		if m.GetGauge() != nil {
			b.historyBytes = m.GetGauge().GetValue()
		}
	}
	return b
}

// newReadOnlyAdminClient creates an unaudited batch-mode gRPC client used
// solely inside startReadOnlyIn's setup callback before read-only subtests run.
func newReadOnlyAdminClient(t *testing.T, s *osmiaServer) *client {
	t.Helper()
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	cc := newConnectClient(t, connecthttp.NewTransport(&http.Client{Transport: tr}, s.baseURL(), connecthttp.WithReadMaxBytes(clientReadMaxBytes), connecthttp.WithGRPC()))
	return &client{
		db:   osmiav1connect.NewDatabaseServiceClient(cc),
		test: osmiav1connect.NewTestServiceClient(cc),
		srv:  s,
		mode: sendBatch,
	}
}

// startReadOnlyIn runs a read-only scenario sharing ONE server per declared
// configuration: setup runs once per configuration, all (entryPoint, sendMode)
// subtests for that configuration run in parallel against the shared server
// (with Extend/Control/AdvanceClock blocked by the client interceptor), and
// t.Cleanup asserts via /metrics that zero writes or DDL committed after setup.
func startReadOnlyIn(t *testing.T, s scenario, setup func(t *testing.T, admin *client)) {
	t.Helper()
	validateScenario(t, s)
	cs := s.combinations()
	if len(cs) == 0 {
		t.Fatal("the scenario supports no combination that can run")
	}

	// Collect unique configurations in declaration order.
	var cfs []configuration
	for _, c := range cs {
		if !slices.Contains(cfs, c.configuration) {
			cfs = append(cfs, c.configuration)
		}
	}

	cc := compareCombinations(t)
	var only combination
	if s.large {
		only = largeCombination(cs)
	}
	activeConfigs := 0
	for _, cf := range cfs {
		if !largeOnce() || !s.large || cf == only.configuration {
			activeConfigs++
		}
	}
	// Reserve the full weight of all shared servers upfront before starting any
	// server; subtests inherit this reservation via ancestor matching.
	admission.AdmitWeight(t, serverWeight(s.large)*procrunner.MemoryBytes(activeConfigs))

	for _, cf := range cfs {
		if largeOnce() && s.large && cf != only.configuration {
			for _, c := range cs {
				if c.configuration == cf {
					t.Run(c.name(), func(t *testing.T) {
						t.Skip(largeSkip(only))
					})
				}
			}
			continue
		}
		var srv *osmiaServer
		if cf != "" {
			srv = startIn(t, cf)
		} else {
			srv = startInMemoryServer(t)
		}
		if setup != nil {
			admin := newReadOnlyAdminClient(t, srv)
			setup(t, admin)
		}
		base := scrapeReadOnlyBaseline(t, srv)
		// Registered after startIn so LIFO cleanup verifies metrics after all
		// parallel subtests complete and before srv.stop terminates the server.
		t.Cleanup(func() {
			if t.Failed() || t.Skipped() {
				return
			}
			after := scrapeReadOnlyBaseline(t, srv)
			if after != base {
				t.Errorf("startReadOnlyIn(%s): server state mutated after setup: before=%+v after=%+v", cf, base, after)
			}
		})
		fix := &readOnlyFixture{cf: cf, srv: srv}
		for _, c := range cs {
			if c.configuration != cf {
				continue
			}
			t.Run(c.name(), func(t *testing.T) {
				t.Parallel()
				if s.large && largeOnce() && c != only {
					t.Skip(largeSkip(only))
				}
				clientModes.set(t, c.sendMode)
				readOnlyFixtures.set(t, fix)
				if !s.skipAudit {
					startCombinationAudit(t, c)
				}
				cc.track(t, c)
				if s.large {
					markLargeValues(t)
				}
				s.run(t, c)
			})
		}
	}
	for _, c := range s.excluded() {
		t.Run(c.name(), func(t *testing.T) {
			t.Skip("the scenario runs only in the send modes " + fmt.Sprint(s.send.values) + ": " + s.send.reason)
		})
	}
}
