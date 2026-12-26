package conformance

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func newBearerEntryClient(t *testing.T, s *osmiaServer, e entryPoint, token string) *client {
	t.Helper()
	var protocols http.Protocols
	opts := []connecthttp.Option{connecthttp.WithReadMaxBytes(clientReadMaxBytes)}
	switch e {
	case entryGRPC:
		protocols.SetUnencryptedHTTP2(true)
		opts = append(opts, connecthttp.WithGRPC())
	case entryHTTPJSON:
		protocols.SetHTTP1(true)
		opts = append(opts, connecthttp.WithProtoJSON())
	default:
		t.Fatalf("no client for entry point %q", e)
	}
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: headerTransport{
		base:   tr,
		header: http.Header{"Authorization": {"Bearer " + token}},
	}}
	cc := connect.NewClient(connecthttp.NewTransport(hc, s.baseURL(), opts...))
	return &client{
		db:   osmiav1connect.NewDatabaseServiceClient(cc),
		test: osmiav1connect.NewTestServiceClient(cc),
		srv:  s,
		mode: modeOf(t),
	}
}

func startInMemoryAuth(t *testing.T) (s *osmiaServer, adminTok string) {
	t.Helper()
	recordServerConfig(t, configInMemory)
	dataDir := filepath.Join(t.TempDir(), "data")
	s = &osmiaServer{p: startOsmia(t, []string{"--in-memory", "--data-dir", dataDir, "--listen", listenAnyPort, "--auth"}, nil)}
	s.addr = s.p.awaitStarted(t)
	t.Cleanup(func() {
		if code := s.stop(t); code != 0 {
			t.Errorf("in-memory auth server exited with %d, want 0", code)
		}
	})
	raw, err := os.ReadFile(filepath.Join(dataDir, "admin-token"))
	if err != nil {
		t.Fatalf("read admin-token: %v", err)
	}
	return s, string(raw)
}

func addBoundaryRule(t *testing.T, cl *client, spec *osmiav1.BoundaryRuleSpec) *osmiav1.BoundaryRule {
	t.Helper()
	res, err := cl.test.AddBoundaryRule(t.Context(), &osmiav1.AddBoundaryRuleRequest{Spec: spec})
	if err != nil {
		t.Fatalf("AddBoundaryRule: %v", err)
	}
	return res.GetRule()
}

func getBoundaryRule(t *testing.T, cl *client, id uint64) *osmiav1.BoundaryRule {
	t.Helper()
	res, err := cl.test.ListBoundaryRules(t.Context(), &osmiav1.ListBoundaryRulesRequest{})
	if err != nil {
		t.Fatalf("ListBoundaryRules: %v", err)
	}
	for _, r := range res.GetRules() {
		if r.GetRuleId() == id {
			return r
		}
	}
	t.Fatalf("rule_id %d not found in ListBoundaryRules: %v", id, res.GetRules())
	return nil
}

func txConflictSpec(target osmiav1.TxTarget, tag string, count isCount, tenant *osmiav1.TenantKey, skip uint32) *osmiav1.BoundaryRuleSpec {
	s := &osmiav1.BoundaryRuleSpec{
		Tenant: tenant,
		Skip:   skip,
		Effect: &osmiav1.BoundaryRuleSpec_TxConflict{
			TxConflict: &osmiav1.TxConflictInjection{Target: target, Tag: tag},
		},
	}
	setCount(s, count)
	return s
}

func commitUnknownSpec(target osmiav1.TxTarget, stage osmiav1.CommitBoundaryStage, tag string, count isCount, tenant *osmiav1.TenantKey, skip uint32) *osmiav1.BoundaryRuleSpec {
	s := &osmiav1.BoundaryRuleSpec{
		Tenant: tenant,
		Skip:   skip,
		Effect: &osmiav1.BoundaryRuleSpec_CommitUnknown{
			CommitUnknown: &osmiav1.CommitUnknownInjection{Target: target, Stage: stage, Tag: tag},
		},
	}
	setCount(s, count)
	return s
}

func extendBlockSpec(delivery, scheduled string, count isCount, tenant *osmiav1.TenantKey) *osmiav1.BoundaryRuleSpec {
	ext := &osmiav1.ExtendBlockInjection{}
	if delivery != "" {
		ext.Target = &osmiav1.ExtendBlockInjection_Delivery{Delivery: delivery}
	} else {
		ext.Target = &osmiav1.ExtendBlockInjection_Scheduled{Scheduled: scheduled}
	}
	s := &osmiav1.BoundaryRuleSpec{
		Tenant: tenant,
		Effect: &osmiav1.BoundaryRuleSpec_ExtendBlock{ExtendBlock: ext},
	}
	setCount(s, count)
	return s
}

type isCount struct {
	times     uint32
	unlimited bool
}

func onceCount() isCount          { return isCount{times: 1} }
func timesCount(n uint32) isCount { return isCount{times: n} }
func unlimitedCount() isCount     { return isCount{unlimited: true} }

func setCount(s *osmiav1.BoundaryRuleSpec, c isCount) {
	if c.unlimited {
		s.Count = &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}
		return
	}
	s.Count = &osmiav1.BoundaryRuleSpec_Times{Times: c.times}
}

func scrapeBoundaryMetric(t *testing.T, s *osmiaServer) (float64, bool) {
	t.Helper()
	fams := endpointsScrape(t, s)
	m := consumerSeries(fams, "osmia_test_boundary_rules", nil)
	v, ok := m[""]
	return v, ok
}

// TestService boundary rule RPCs require --auth admin privileges across both
// gRPC and HTTP/JSON entry points. Unauthenticated callers receive
// UNAUTHENTICATED and non-admin callers receive PERMISSION_DENIED.
func TestBoundaryRulesAuthRequiresAdmin(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: InMemoryOnly("boundary rules exist only with --in-memory"),
		send:   NoTransactions("calls TestService and auth setup only"),
		run: func(t *testing.T, c combination) {
			s, adminTok := startInMemoryAuth(t)
			admin := newBearerEntryClient(t, s, c.entryPoint, adminTok)
			unauth := newClient(t, s, c.entryPoint)
			rawTok, tokHex := makeBearerToken(t)
			if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
				Statements: []*osmiav1.SqlStep{
					sqlStep("CREATE ROLE app_role"),
					sqlStep("CREATE TOKEN app_tok WITH (role = 'app_role', sha256 = '" + tokHex + "')"),
				},
			}); err != nil {
				t.Fatalf("create non-admin token: %v", err)
			}
			app := newBearerEntryClient(t, s, c.entryPoint, rawTok)

			spec := txConflictSpec(osmiav1.TxTarget_TX_TARGET_ANY, "", onceCount(), nil, 0)
			for _, tc := range []struct {
				name string
				call func(*client) error
			}{
				{"AddBoundaryRule", func(cl *client) error {
					_, err := cl.test.AddBoundaryRule(t.Context(), &osmiav1.AddBoundaryRuleRequest{Spec: spec})
					return err
				}},
				{"RemoveBoundaryRule", func(cl *client) error {
					_, err := cl.test.RemoveBoundaryRule(t.Context(), &osmiav1.RemoveBoundaryRuleRequest{RuleId: 1})
					return err
				}},
				{"ListBoundaryRules", func(cl *client) error {
					_, err := cl.test.ListBoundaryRules(t.Context(), &osmiav1.ListBoundaryRulesRequest{})
					return err
				}},
				{"ClearBoundaryRules", func(cl *client) error {
					_, err := cl.test.ClearBoundaryRules(t.Context(), &osmiav1.ClearBoundaryRulesRequest{})
					return err
				}},
			} {
				if err := tc.call(unauth); connect.CodeOf(err) != connect.CodeUnauthenticated {
					t.Errorf("unauth %s = %v, want UNAUTHENTICATED", tc.name, err)
				}
				if err := tc.call(app); connect.CodeOf(err) != connect.CodePermissionDenied {
					t.Errorf("non-admin %s = %v, want PERMISSION_DENIED", tc.name, err)
				}
			}

			r := addBoundaryRule(t, admin, spec)
			if _, err := admin.test.ListBoundaryRules(t.Context(), &osmiav1.ListBoundaryRulesRequest{}); err != nil {
				t.Fatalf("admin ListBoundaryRules: %v", err)
			}
			if _, err := admin.test.RemoveBoundaryRule(t.Context(), &osmiav1.RemoveBoundaryRuleRequest{RuleId: r.GetRuleId()}); err != nil {
				t.Fatalf("admin RemoveBoundaryRule: %v", err)
			}
			if _, err := admin.test.ClearBoundaryRules(t.Context(), &osmiav1.ClearBoundaryRulesRequest{}); err != nil {
				t.Fatalf("admin ClearBoundaryRules: %v", err)
			}
		},
	})
}

// Boundary rule validation enforces *_UNSPECIFIED, count, effect, syntax, and
// the 64-rule cap (SIZE_LIMIT_EXCEEDED with metadata.limit =
// "test_boundary_rules"). osmia_test_boundary_rules is exported on
// --in-memory servers and absent on disk servers.
func TestBoundaryRulesValidationLifecycleCapAndMetric(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: InMemoryOnly("boundary rules exist only with --in-memory"),
		send:   BatchOnly("verifies skip and priority counters via ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))

			if v, ok := scrapeBoundaryMetric(t, s); !ok || v != 0 {
				t.Fatalf("initial osmia_test_boundary_rules = (%v, %t), want (0, true)", v, ok)
			}

			// Validation rejections.
			for _, tc := range []struct {
				name   string
				req    *osmiav1.AddBoundaryRuleRequest
				reason string
			}{
				{"missing spec", &osmiav1.AddBoundaryRuleRequest{}, "INVALID_REQUEST"},
				{"unspecified tx target", &osmiav1.AddBoundaryRuleRequest{Spec: txConflictSpec(osmiav1.TxTarget_TX_TARGET_UNSPECIFIED, "", onceCount(), nil, 0)}, "INVALID_REQUEST"},
				{"unspecified stage", &osmiav1.AddBoundaryRuleRequest{Spec: commitUnknownSpec(osmiav1.TxTarget_TX_TARGET_BATCH, osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_UNSPECIFIED, "", onceCount(), nil, 0)}, "INVALID_REQUEST"},
				{"missing count", &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Effect: &osmiav1.BoundaryRuleSpec_TxConflict{TxConflict: &osmiav1.TxConflictInjection{Target: osmiav1.TxTarget_TX_TARGET_ANY}}}}, "INVALID_REQUEST"},
				{"missing effect", &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}}}, "INVALID_REQUEST"},
				{"times zero", &osmiav1.AddBoundaryRuleRequest{Spec: txConflictSpec(osmiav1.TxTarget_TX_TARGET_ANY, "", timesCount(0), nil, 0)}, "INVALID_VALUE"},
				{"unlimited false", &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: false}, Effect: &osmiav1.BoundaryRuleSpec_TxConflict{TxConflict: &osmiav1.TxConflictInjection{Target: osmiav1.TxTarget_TX_TARGET_ANY}}}}, "INVALID_VALUE"},
				{"invalid target syntax", &osmiav1.AddBoundaryRuleRequest{Spec: extendBlockSpec("BadName", "", onceCount(), nil)}, "INVALID_VALUE"},
				{"invalid tag syntax", &osmiav1.AddBoundaryRuleRequest{Spec: txConflictSpec(osmiav1.TxTarget_TX_TARGET_ANY, "UPPER", onceCount(), nil, 0)}, "INVALID_VALUE"},
			} {
				_, err := cl.test.AddBoundaryRule(t.Context(), tc.req)
				got := outcomeOf(t, tc.name, nil, err)
				if got.reason != tc.reason {
					t.Errorf("%s = %+v, want %s", tc.name, got, tc.reason)
				}
			}

			// Remove validation: 0 -> INVALID_VALUE, unknown -> OBJECT_NOT_FOUND without objectType.
			_, err := cl.test.RemoveBoundaryRule(t.Context(), &osmiav1.RemoveBoundaryRuleRequest{RuleId: 0})
			if got := outcomeOf(t, "RemoveBoundaryRule(0)", nil, err); got.reason != "INVALID_VALUE" {
				t.Errorf("RemoveBoundaryRule(0) = %+v, want INVALID_VALUE", got)
			}
			_, err = cl.test.RemoveBoundaryRule(t.Context(), &osmiav1.RemoveBoundaryRuleRequest{RuleId: 4242})
			if got := outcomeOf(t, "RemoveBoundaryRule(4242)", nil, err); got.reason != "OBJECT_NOT_FOUND" || len(got.metadata) != 0 {
				t.Errorf("RemoveBoundaryRule(4242) = %+v, want OBJECT_NOT_FOUND with empty metadata", got)
			}

			// Skip, times, exhaustion, ascending priority, and monotonic IDs across Clear.
			r1 := addBoundaryRule(t, cl, txConflictSpec(osmiav1.TxTarget_TX_TARGET_BATCH, "flow.a", onceCount(), nil, 1))
			r2 := addBoundaryRule(t, cl, txConflictSpec(osmiav1.TxTarget_TX_TARGET_BATCH, "flow.a", unlimitedCount(), nil, 0))
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tag: "flow.a", Steps: sqlSteps("INSERT INTO items (id) VALUES (1)")}); got.code != 0 {
				t.Fatalf("first tagged write (skipped by r1) = %+v, want OK", got)
			}
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tag: "flow.a", Steps: sqlSteps("INSERT INTO items (id) VALUES (2)")}); got.reason != "TX_CONFLICT" {
				t.Fatalf("second tagged write (r1 fires) = %+v, want TX_CONFLICT", got)
			}
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tag: "flow.a", Steps: sqlSteps("INSERT INTO items (id) VALUES (3)")}); got.reason != "TX_CONFLICT" {
				t.Fatalf("third tagged write (r2 fires) = %+v, want TX_CONFLICT", got)
			}
			g1, g2 := getBoundaryRule(t, cl, r1.GetRuleId()), getBoundaryRule(t, cl, r2.GetRuleId())
			if g1.GetSkippedCount() != 1 || g1.GetMatchedCount() != 1 || !g1.GetExhausted() {
				t.Errorf("r1 state = %+v, want skipped=1 matched=1 exhausted=true", g1)
			}
			if g2.GetSkippedCount() != 0 || g2.GetMatchedCount() != 1 || g2.GetExhausted() {
				t.Errorf("r2 state = %+v, want skipped=0 matched=1 exhausted=false", g2)
			}
			if v, ok := scrapeBoundaryMetric(t, s); !ok || v != 2 {
				t.Errorf("osmia_test_boundary_rules with exhausted rule = (%v, %t), want (2, true)", v, ok)
			}

			// Clear keeps rule_id monotonic.
			if _, err := cl.test.ClearBoundaryRules(t.Context(), &osmiav1.ClearBoundaryRulesRequest{}); err != nil {
				t.Fatalf("ClearBoundaryRules: %v", err)
			}
			r3 := addBoundaryRule(t, cl, extendBlockSpec("q", "", onceCount(), nil))
			if r3.GetRuleId() <= r2.GetRuleId() {
				t.Fatalf("rule_id after Clear = %d, want > %d", r3.GetRuleId(), r2.GetRuleId())
			}
			if r3.GetSpec().GetExtendBlock().GetDelivery() != "public.q" {
				t.Fatalf("normalized delivery = %q, want public.q", r3.GetSpec().GetExtendBlock().GetDelivery())
			}

			// Fill up to 64 rules (including exhausted rules) and verify 65th fails.
			for i := 1; i < 64; i++ {
				addBoundaryRule(t, cl, extendBlockSpec("q", "", onceCount(), nil))
			}
			if v, ok := scrapeBoundaryMetric(t, s); !ok || v != 64 {
				t.Fatalf("osmia_test_boundary_rules at cap = (%v, %t), want (64, true)", v, ok)
			}
			_, err = cl.test.AddBoundaryRule(t.Context(), &osmiav1.AddBoundaryRuleRequest{Spec: extendBlockSpec("q", "", onceCount(), nil)})
			if got := outcomeOf(t, "65th AddBoundaryRule", nil, err); got.code != connect.CodeResourceExhausted || got.reason != "SIZE_LIMIT_EXCEEDED" || got.metadata["limit"] != "test_boundary_rules" {
				t.Fatalf("65th AddBoundaryRule = %+v, want SIZE_LIMIT_EXCEEDED with limit=test_boundary_rules", got)
			}

			// Removing one rule allows adding one more.
			if _, err := cl.test.RemoveBoundaryRule(t.Context(), &osmiav1.RemoveBoundaryRuleRequest{RuleId: r3.GetRuleId()}); err != nil {
				t.Fatalf("RemoveBoundaryRule: %v", err)
			}
			if v, ok := scrapeBoundaryMetric(t, s); !ok || v != 63 {
				t.Fatalf("osmia_test_boundary_rules after remove = (%v, %t), want (63, true)", v, ok)
			}
			addBoundaryRule(t, cl, extendBlockSpec("q", "", onceCount(), nil))
		},
	})
}

// Disk servers never register or emit osmia_test_boundary_rules.
func TestBoundaryRulesMetricAbsentOnDiskServer(t *testing.T) {
	parallel(t)
	s := startDiskServer(t, []string{"--data-dir", t.TempDir()}, nil)
	if v, ok := scrapeBoundaryMetric(t, s); ok {
		t.Fatalf("disk server exposed osmia_test_boundary_rules = %v, want absent", v)
	}
}

// Transaction boundary rules never match read-only or dry_run transactions
// (including BeginTx.read_only = true), never match idempotency replays, and
// distinguish BEFORE_COMMIT rollback from AFTER_COMMIT COMMIT_RESULT_UNKNOWN
// durability and header semantics across both gRPC and HTTP/JSON.
func TestBoundaryRulesTxConflictAndCommitUnknown(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: InMemoryOnly("boundary rules exist only with --in-memory"),
		send:   BatchOnly("tests ExecuteTx directly and interactive Transaction on gRPC"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"))
			// Register a tenant rule BEFORE CREATE TENANT TYPE to confirm
			// unresolved tenant filters are non-matching until created.
			preRule := addBoundaryRule(t, cl, txConflictSpec(osmiav1.TxTarget_TX_TARGET_ANY, "", unlimitedCount(), &osmiav1.TenantKey{Type: "tk_uuid", Id: "AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE"}, 0))
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: sqlSteps("INSERT INTO items (id, v) VALUES (0, 'pre')")}); got.code != 0 {
				t.Fatalf("write before CREATE TENANT TYPE matched unresolved tenant rule: %+v", got)
			}
			if getBoundaryRule(t, cl, preRule.GetRuleId()).GetMatchedCount() != 0 {
				t.Fatalf("unresolved tenant rule matched before CREATE TENANT TYPE")
			}
			cl.execDDL(t,
				sqlStep("CREATE TENANT TYPE tk_uuid AS UUID"),
				sqlStep("CREATE TABLE titems (tn tk_uuid, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
				sqlStep("CREATE QUEUE q (type Nullable(STRING), payload Nullable(BYTES)) WITH (ack_wait = '10 seconds')"),
			)
			// Single-tenant-type shorthand + uppercase UUID match lowercase UUID tenant.
			const lowerUUID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant: &osmiav1.TenantKey{Type: "public.tk_uuid", Id: lowerUUID},
				Steps:  sqlSteps("INSERT INTO titems (id) VALUES (1)"),
			}); got.reason != "TX_CONFLICT" {
				t.Fatalf("tenant rule after CREATE TENANT TYPE = %+v, want TX_CONFLICT", got)
			}
			shorthand := addBoundaryRule(t, cl, txConflictSpec(osmiav1.TxTarget_TX_TARGET_BATCH, "short", onceCount(), &osmiav1.TenantKey{Id: "AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE"}, 0))
			if _, err := cl.test.RemoveBoundaryRule(t.Context(), &osmiav1.RemoveBoundaryRuleRequest{RuleId: preRule.GetRuleId()}); err != nil {
				t.Fatalf("RemoveBoundaryRule preRule: %v", err)
			}
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant: &osmiav1.TenantKey{Type: "public.tk_uuid", Id: lowerUUID},
				Tag:    "short",
				Steps:  sqlSteps("INSERT INTO titems (id) VALUES (2)"),
			}); got.reason != "TX_CONFLICT" {
				t.Fatalf("shorthand tenant rule = %+v, want TX_CONFLICT", got)
			}
			if !getBoundaryRule(t, cl, shorthand.GetRuleId()).GetExhausted() {
				t.Fatalf("shorthand rule was not exhausted")
			}

			// Read-only and dry_run transactions never match TX_TARGET_ANY rules
			// (neither pre-commit nor AFTER_COMMIT).
			anyConflict := addBoundaryRule(t, cl, txConflictSpec(osmiav1.TxTarget_TX_TARGET_ANY, "", onceCount(), nil, 0))
			anyAfter := addBoundaryRule(t, cl, commitUnknownSpec(osmiav1.TxTarget_TX_TARGET_ANY, osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_AFTER_COMMIT, "", unlimitedCount(), nil, 0))
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{ReadOnly: true, Steps: sqlSteps("SELECT id FROM items")}); got.code != 0 {
				t.Fatalf("read_only ExecuteTx matched boundary rule: %+v", got)
			}
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{DryRun: true, Steps: sqlSteps("INSERT INTO items (id, v) VALUES (99, 'dry')")}); got.code != 0 {
				t.Fatalf("dry_run ExecuteTx matched boundary rule: %+v", got)
			}
			if got := getBoundaryRule(t, cl, anyConflict.GetRuleId()); got.GetMatchedCount() != 0 || got.GetSkippedCount() != 0 {
				t.Fatalf("TX_TARGET_ANY pre-commit rule matched read_only/dry_run: %+v", got)
			}
			if got := getBoundaryRule(t, cl, anyAfter.GetRuleId()); got.GetMatchedCount() != 0 || got.GetSkippedCount() != 0 {
				t.Fatalf("TX_TARGET_ANY AFTER_COMMIT rule matched read_only/dry_run: %+v", got)
			}
			if _, err := cl.test.RemoveBoundaryRule(t.Context(), &osmiav1.RemoveBoundaryRuleRequest{RuleId: anyAfter.GetRuleId()}); err != nil {
				t.Fatalf("RemoveBoundaryRule anyAfter: %v", err)
			}
			// Real write matches TX_CONFLICT and does not commit.
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{IdempotencyKey: "k-conflict", Steps: sqlSteps("INSERT INTO items (id, v) VALUES (1, 'c')")}); got.reason != "TX_CONFLICT" {
				t.Fatalf("write ExecuteTx with TX_CONFLICT = %+v, want TX_CONFLICT", got)
			}
			cl.checkQueryIn(t, "", "SELECT id FROM items WHERE id = 1", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, true)

			// Batch BEFORE_COMMIT leaves idempotency_key unrecorded.
			addBoundaryRule(t, cl, commitUnknownSpec(osmiav1.TxTarget_TX_TARGET_BATCH, osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_BEFORE_COMMIT, "", onceCount(), nil, 0))
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{IdempotencyKey: "k-before", Steps: sqlSteps("INSERT INTO items (id, v) VALUES (1, 'before')")}); got.reason != "COMMIT_RESULT_UNKNOWN" {
				t.Fatalf("batch BEFORE_COMMIT = %+v, want COMMIT_RESULT_UNKNOWN", got)
			}
			cl.checkQueryIn(t, "", "SELECT id FROM items WHERE id = 1", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, true)
			resBefore, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{IdempotencyKey: "k-before", Steps: sqlSteps("INSERT INTO items (id, v) VALUES (1, 'before')")})
			if err != nil || resBefore.GetReplayed() {
				t.Fatalf("retry after BEFORE_COMMIT = (%v, %v), want committed with replayed=false", resBefore, err)
			}

			// Real SQL error does not fire AFTER_COMMIT.
			afterBatch := addBoundaryRule(t, cl, commitUnknownSpec(osmiav1.TxTarget_TX_TARGET_BATCH, osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_AFTER_COMMIT, "", onceCount(), nil, 0))
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: sqlSteps("INSERT INTO items (id, v) VALUES (1, 'dup')")}); got.reason != "UNIQUE_VIOLATION" {
				t.Fatalf("duplicate insert = %+v, want UNIQUE_VIOLATION", got)
			}
			if getBoundaryRule(t, cl, afterBatch.GetRuleId()).GetMatchedCount() != 0 {
				t.Fatalf("AFTER_COMMIT fired on failed batch")
			}

			// Batch AFTER_COMMIT suppresses x-osmia-catalog-version while commit + key are durable.
			ctxHdr, infoHdr := connect.NewClientContext(t.Context())
			_, err = cl.db.ExecuteTx(ctxHdr, &osmiav1.ExecuteTxRequest{IdempotencyKey: "k-after", Steps: sqlSteps("INSERT INTO items (id, v) VALUES (2, 'after')")})
			if got := outcomeOf(t, "batch AFTER_COMMIT", nil, err); got.reason != "COMMIT_RESULT_UNKNOWN" {
				t.Fatalf("batch AFTER_COMMIT = %+v, want COMMIT_RESULT_UNKNOWN", got)
			}
			if vals := infoHdr.ResponseHeader().Values(catalogVersionHeader); len(vals) != 0 {
				t.Fatalf("batch AFTER_COMMIT leaked %s=%v, want absent", catalogVersionHeader, vals)
			}
			afterBatchReplay := addBoundaryRule(t, cl, commitUnknownSpec(osmiav1.TxTarget_TX_TARGET_BATCH, osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_AFTER_COMMIT, "", onceCount(), nil, 0))
			resAfter, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{IdempotencyKey: "k-after", Steps: sqlSteps("INSERT INTO items (id, v) VALUES (2, 'after')")})
			if err != nil || !resAfter.GetReplayed() {
				t.Fatalf("retry after batch AFTER_COMMIT = (%v, %v), want replayed=true", resAfter, err)
			}
			if getBoundaryRule(t, cl, afterBatchReplay.GetRuleId()).GetMatchedCount() != 0 {
				t.Fatalf("AFTER_COMMIT fired on batch idempotency replay")
			}
			cl.checkQueryIn(t, "", "SELECT id, v FROM items WHERE id = 2", []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "v", Type: "STRING"}}, []*osmiav1.Row{values(int64Value(2), stringValue("after"))}, true)

			// A batch with EMIT calls fit more than once; preCommitEvaluated
			// ensures a skip=1 rule consumes only one match for the RPC.
			if _, err := cl.test.ClearBoundaryRules(t.Context(), &osmiav1.ClearBoundaryRulesRequest{}); err != nil {
				t.Fatalf("ClearBoundaryRules: %v", err)
			}
			emitRule := addBoundaryRule(t, cl, txConflictSpec(osmiav1.TxTarget_TX_TARGET_BATCH, "", onceCount(), nil, 1))
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: sqlSteps("EMIT INTO q (type, payload) VALUES ('x', X'01')")}); got.code != 0 {
				t.Fatalf("EMIT batch under skip=1 = %+v, want OK", got)
			}
			if g := getBoundaryRule(t, cl, emitRule.GetRuleId()); g.GetSkippedCount() != 1 || g.GetMatchedCount() != 0 {
				t.Fatalf("EMIT batch evaluated pre-commit rule more than once: %+v", g)
			}
		},
	})
}

func runInteractiveCommitUnknown(t *testing.T, cl *client, name string, begin *osmiav1.BeginTx, step *osmiav1.SqlStep, beforeCommit func()) {
	t.Helper()
	txCtx, txInfo := connect.NewClientContext(t.Context())
	stream, err := cl.db.Transaction(txCtx)
	if err != nil {
		t.Fatalf("open Transaction (%s): %v", name, err)
	}
	if err := stream.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: begin}}); err != nil {
		t.Fatalf("send BeginTx (%s): %v", name, err)
	}
	begun, err := stream.Receive()
	if err != nil || begun.GetBegun() == nil {
		t.Fatalf("receive BeginTxResult (%s) = (%v, %v)", name, begun, err)
	}
	if err := stream.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: step}}); err != nil {
		t.Fatalf("send SqlStep (%s): %v", name, err)
	}
	if stepRes, err := stream.Receive(); err != nil || stepRes.GetStep() == nil {
		t.Fatalf("receive StepResult (%s) = (%v, %v)", name, stepRes, err)
	}
	if beforeCommit != nil {
		beforeCommit()
	}
	if err := stream.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}}); err != nil {
		t.Fatalf("send CommitTx (%s): %v", name, err)
	}
	respAfter, err := stream.Receive()
	if respAfter != nil && respAfter.GetCommitted() != nil {
		t.Fatalf("%s unexpectedly sent CommitTxResult: %v", name, respAfter)
	}
	if got := outcomeOf(t, name, nil, err); got.reason != "COMMIT_RESULT_UNKNOWN" {
		t.Fatalf("%s = %+v, want COMMIT_RESULT_UNKNOWN", name, got)
	}
	parseCatalogVersionHeader(t, name, txInfo.ResponseHeader().Values(catalogVersionHeader))
	_ = stream.Close()
}

// Interactive Transaction boundary rules skip BeginTx.read_only = true and
// idempotency replays, roll back on TX_CONFLICT and BEFORE_COMMIT
// COMMIT_RESULT_UNKNOWN, and preserve the begin-snapshot catalog version
// header while durably committing on AFTER_COMMIT COMMIT_RESULT_UNKNOWN.
func TestBoundaryRulesInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Transaction requires bidirectional streaming over gRPC"),
		config: InMemoryOnly("boundary rules exist only with --in-memory"),
		send:   BatchOnly("tests interactive Transaction directly alongside setup DDL and Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE titems (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
			)

			// Read-only interactive transaction never matches TX_TARGET_ANY
			// (neither pre-commit nor AFTER_COMMIT).
			anyConflict := addBoundaryRule(t, cl, txConflictSpec(osmiav1.TxTarget_TX_TARGET_ANY, "", onceCount(), nil, 0))
			anyAfter := addBoundaryRule(t, cl, commitUnknownSpec(osmiav1.TxTarget_TX_TARGET_ANY, osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_AFTER_COMMIT, "", unlimitedCount(), nil, 0))
			roTx := cl.begin(t, &osmiav1.BeginTx{ReadOnly: true})
			roTx.run(t, sqlStep("SELECT id FROM items"))
			if got := roTx.commit(t); got.code != 0 {
				t.Fatalf("read_only interactive Transaction matched boundary rule: %+v", got)
			}
			if got := getBoundaryRule(t, cl, anyConflict.GetRuleId()); got.GetMatchedCount() != 0 || got.GetSkippedCount() != 0 {
				t.Fatalf("TX_TARGET_ANY pre-commit rule matched BeginTx.read_only=true: %+v", got)
			}
			if got := getBoundaryRule(t, cl, anyAfter.GetRuleId()); got.GetMatchedCount() != 0 || got.GetSkippedCount() != 0 {
				t.Fatalf("TX_TARGET_ANY AFTER_COMMIT rule matched BeginTx.read_only=true: %+v", got)
			}
			if _, err := cl.test.RemoveBoundaryRule(t.Context(), &osmiav1.RemoveBoundaryRuleRequest{RuleId: anyAfter.GetRuleId()}); err != nil {
				t.Fatalf("RemoveBoundaryRule anyAfter: %v", err)
			}
			// Real interactive write matches TX_CONFLICT and rolls back without recording key.
			txConflict := cl.begin(t, &osmiav1.BeginTx{IdempotencyKey: "it-conflict"})
			txConflict.run(t, sqlStep("INSERT INTO items (id, v) VALUES (1, 'c')"))
			if got := txConflict.commit(t); got.reason != "TX_CONFLICT" {
				t.Fatalf("interactive TX_CONFLICT = %+v, want TX_CONFLICT", got)
			}
			cl.checkQueryIn(t, "", "SELECT id FROM items WHERE id = 1", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, true)

			// Interactive BEFORE_COMMIT rolls back without recording idempotency_key.
			addBoundaryRule(t, cl, commitUnknownSpec(osmiav1.TxTarget_TX_TARGET_INTERACTIVE, osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_BEFORE_COMMIT, "", onceCount(), nil, 0))
			txBefore := cl.begin(t, &osmiav1.BeginTx{IdempotencyKey: "it-before"})
			txBefore.run(t, sqlStep("INSERT INTO items (id, v) VALUES (3, 'it-before')"))
			if got := txBefore.commit(t); got.reason != "COMMIT_RESULT_UNKNOWN" {
				t.Fatalf("interactive BEFORE_COMMIT = %+v, want COMMIT_RESULT_UNKNOWN", got)
			}
			cl.checkQueryIn(t, "", "SELECT id FROM items WHERE id = 3", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, true)

			// Interactive AFTER_COMMIT preserves begin-snapshot catalog version header and replays durably.
			addBoundaryRule(t, cl, commitUnknownSpec(osmiav1.TxTarget_TX_TARGET_INTERACTIVE, osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_AFTER_COMMIT, "", onceCount(), nil, 0))
			runInteractiveCommitUnknown(t, cl, "interactive AFTER_COMMIT", &osmiav1.BeginTx{IdempotencyKey: "it-after"}, sqlStep("INSERT INTO items (id, v) VALUES (4, 'it-after')"), nil)

			// Replay returns replayed=true without firing AFTER_COMMIT again.
			afterReplay := addBoundaryRule(t, cl, commitUnknownSpec(osmiav1.TxTarget_TX_TARGET_INTERACTIVE, osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_AFTER_COMMIT, "", onceCount(), nil, 0))
			txReplay, err := cl.db.Transaction(t.Context())
			if err != nil {
				t.Fatalf("open replay Transaction: %v", err)
			}
			if out, res := (&txStream{stream: txReplay}).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{IdempotencyKey: "it-after"})); out.code != 0 || !res.GetCommitted().GetReplayed() {
				t.Fatalf("interactive replay after AFTER_COMMIT = (%+v, %v), want replayed=true", out, res)
			}
			_ = txReplay.Close()
			if getBoundaryRule(t, cl, afterReplay.GetRuleId()).GetMatchedCount() != 0 {
				t.Fatalf("AFTER_COMMIT fired on interactive idempotency replay")
			}
			cl.checkQueryIn(t, "", "SELECT id, v FROM items WHERE id = 4", []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "v", Type: "STRING"}}, []*osmiav1.Row{values(int64Value(4), stringValue("it-after"))}, true)

			// Tenant- and tag-filtered rules added after BeginTx and before CommitTx
			// are resolved right before commit and reused by AFTER_COMMIT.
			if _, err := cl.test.ClearBoundaryRules(t.Context(), &osmiav1.ClearBoundaryRulesRequest{}); err != nil {
				t.Fatalf("ClearBoundaryRules: %v", err)
			}
			midTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a"), Tag: "pay"})
			midTx.run(t, sqlStep("INSERT INTO titems (id) VALUES (30)"))
			midConflict := addBoundaryRule(t, cl, txConflictSpec(osmiav1.TxTarget_TX_TARGET_INTERACTIVE, "pay", unlimitedCount(), &osmiav1.TenantKey{Type: "tk_string", Id: "a"}, 0))
			if got := midTx.commit(t); got.reason != "TX_CONFLICT" {
				t.Fatalf("mid-tx tenant/tag TX_CONFLICT = %+v, want TX_CONFLICT", got)
			}
			cl.checkQueryIn(t, "a", "SELECT id FROM titems WHERE id = 30", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, true)
			otherTenantTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("b"), Tag: "pay"})
			otherTenantTx.run(t, sqlStep("INSERT INTO titems (id) VALUES (31)"))
			if got := otherTenantTx.commit(t); got.code != 0 {
				t.Fatalf("interactive tenant=b tag=pay = %+v, want OK", got)
			}
			otherTagTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a"), Tag: "other"})
			otherTagTx.run(t, sqlStep("INSERT INTO titems (id) VALUES (32)"))
			if got := otherTagTx.commit(t); got.code != 0 {
				t.Fatalf("interactive tenant=a tag=other = %+v, want OK", got)
			}
			if _, err := cl.test.RemoveBoundaryRule(t.Context(), &osmiav1.RemoveBoundaryRuleRequest{RuleId: midConflict.GetRuleId()}); err != nil {
				t.Fatalf("RemoveBoundaryRule midConflict: %v", err)
			}

			var midAfterRule *osmiav1.BoundaryRule
			runInteractiveCommitUnknown(
				t,
				cl,
				"mid-tx interactive AFTER_COMMIT",
				&osmiav1.BeginTx{Tenant: tenantKey("a"), Tag: "mid.after", IdempotencyKey: "it-mid-after"},
				sqlStep("INSERT INTO titems (id) VALUES (40)"),
				func() {
					midAfterRule = addBoundaryRule(t, cl, commitUnknownSpec(osmiav1.TxTarget_TX_TARGET_INTERACTIVE, osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_AFTER_COMMIT, "mid.after", onceCount(), &osmiav1.TenantKey{Type: "tk_string", Id: "a"}, 0))
				},
			)
			if !getBoundaryRule(t, cl, midAfterRule.GetRuleId()).GetExhausted() {
				t.Fatalf("mid-tx AFTER_COMMIT rule was not exhausted")
			}
			midReplay, err := cl.db.Transaction(t.Context())
			if err != nil {
				t.Fatalf("open mid-tx replay Transaction: %v", err)
			}
			if out, res := (&txStream{stream: midReplay}).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tenant: tenantKey("a"), Tag: "mid.after", IdempotencyKey: "it-mid-after"})); out.code != 0 || !res.GetCommitted().GetReplayed() {
				t.Fatalf("interactive replay after mid-tx AFTER_COMMIT = (%+v, %v), want replayed=true", out, res)
			}
			_ = midReplay.Close()
			cl.checkQueryIn(t, "a", "SELECT id FROM titems WHERE id = 40", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(40))}, true)
		},
	})
}

// ExtendBlockInjection matches normalized (target, tenant) in Layer 1 before
// target existence or fence checks, blocks Extend with LEADER_UNAVAILABLE, and
// pairs with FreezeClock + two-step AdvanceClock to force delivery and
// scheduled lease expiry.
func TestBoundaryRulesExtendBlockAndLeaseExpiry(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: InMemoryOnly("boundary rules exist only with --in-memory"),
		send:   BatchOnly("Extend is unary and Consume runs on gRPC"),
		run: func(t *testing.T, c combination) {
			cl, g, advance := dlqServer(t, c)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE STREAM jobs "+tenantEvents),
				sqlStep("CREATE CONSUMER w ON jobs WITH (ack_wait = '10 seconds', max_deliver = 3, retry_delay_min = '4 seconds', retry_delay_max = '4 seconds')"),
				sqlStep("CREATE QUEUE q (type Nullable(STRING), payload Nullable(BYTES)) WITH (ack_wait = '10 seconds', max_deliver = 3)"),
			)

			// Refuses nonexistent target with LEADER_UNAVAILABLE before OBJECT_NOT_FOUND.
			missingRule := addBoundaryRule(t, cl, extendBlockSpec("no_such_consumer", "", onceCount(), nil))
			if got := cl.extend(t, &osmiav1.ExtendRequest{Receipt: "r1", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "public.no_such_consumer"}}); got.reason != "LEADER_UNAVAILABLE" {
				t.Fatalf("blocked nonexistent Extend = %+v, want LEADER_UNAVAILABLE", got)
			}
			if !getBoundaryRule(t, cl, missingRule.GetRuleId()).GetExhausted() {
				t.Fatalf("missingRule not exhausted")
			}

			// Tenant-scoped Extend block fires before TENANT_FENCED and isolates tenant B.
			cl.emitIn(t, "a", sqlStep("EMIT INTO jobs (type, payload) VALUES ('ea', X'01')"))
			cl.emitIn(t, "b", sqlStep("EMIT INTO jobs (type, payload) VALUES ('eb', X'02')"))
			cl.emitIn(t, "", sqlStep("EMIT INTO q (type, payload) VALUES ('sched', X'03') VISIBLE AFTER '10 seconds'"))
			schedRec := cl.queryNotRecorded(t, "", "SELECT _receipt FROM scheduled_events(q)")[0].GetValues()[0].GetStringValue()

			csA := g.consumeFor(t, "w", "a")
			csA.credit(t, 1)
			msgA := csA.next(t)
			csB := g.consumeFor(t, "w", "b")
			csB.credit(t, 1)
			msgB := csB.next(t)

			// Unqualified rule blocks qualified Extend for tenant "a" only.
			addBoundaryRule(t, cl, extendBlockSpec("w", "", unlimitedCount(), &osmiav1.TenantKey{Type: "tk_string", Id: "a"}))
			if got := cl.extend(t, &osmiav1.ExtendRequest{Tenant: tenantKey("a"), Receipt: msgA.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "public.w"}}); got.reason != "LEADER_UNAVAILABLE" {
				t.Fatalf("Extend for blocked tenant a = %+v, want LEADER_UNAVAILABLE", got)
			}
			if got := cl.extend(t, &osmiav1.ExtendRequest{Tenant: tenantKey("b"), Receipt: msgB.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "public.w"}}); got.code != 0 {
				t.Fatalf("Extend for unblocked tenant b = %+v, want OK", got)
			}

			// Scheduled Extend block matches qualified rule against unqualified request.
			addBoundaryRule(t, cl, extendBlockSpec("", "public.q", onceCount(), nil))
			if got := cl.extend(t, &osmiav1.ExtendRequest{Receipt: schedRec, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "q"}}); got.reason != "LEADER_UNAVAILABLE" {
				t.Fatalf("blocked scheduled Extend = %+v, want LEADER_UNAVAILABLE", got)
			}

			// Two-step AdvanceClock: first past ack_wait -> RETRY_WAITING (stale ACK fails),
			// second past retry_delay_max (+25% jitter) -> redelivery with deliver_count = 2.
			advance(11 * time.Second)
			var state string
			if !procrunner.Until(consumePatience, func() bool {
				rows := cl.queryNotRecorded(t, "a", "SELECT _state FROM unsettled_events(w)")
				if len(rows) == 1 {
					state = rows[0].GetValues()[0].GetStringValue()
				}
				return state == "RETRY_WAITING"
			}) {
				t.Fatalf("tenant a delivery state after ack_wait = %q, want RETRY_WAITING", state)
			}
			if r := cl.settleReasons(t, ackAction(msgA.GetReceipt()).onLease("w", "a")); r[0] != "RECEIPT_INVALID" {
				t.Fatalf("stale ACK after expiry = %q, want RECEIPT_INVALID", r[0])
			}
			// Scheduled event also became visible after VISIBLE AFTER expired.
			qcs := g.consume(t, "q")
			qcs.credit(t, 1)
			if got := qcs.next(t); typeOf(got) != "sched" {
				t.Fatalf("expired scheduled event = %v, want sched", got)
			}
			advance(6 * time.Second)
			csA.credit(t, 1)
			redel := csA.next(t)
			if redel.GetDeliverCount() != 2 {
				t.Fatalf("redelivered event deliver_count = %d, want 2", redel.GetDeliverCount())
			}

			// Layer-1 ExtendBlockInjection fires before TENANT_FENCED.
			cl.fenceOf(t, "FENCE TENANT", "a", fenceToken("a"), sqlStep("FENCE TENANT"))
			if got := cl.extend(t, &osmiav1.ExtendRequest{Tenant: tenantKey("a"), Receipt: redel.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "public.w"}}); got.reason != "LEADER_UNAVAILABLE" {
				t.Fatalf("Extend for blocked fenced tenant a = %+v, want LEADER_UNAVAILABLE before TENANT_FENCED", got)
			}
		},
	})
}
