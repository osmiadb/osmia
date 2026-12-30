package check

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func encodeCommit(t *testing.T, lsn logentry.LSN, at time.Time, muts ...logentry.Mutation) history.Commit {
	t.Helper()
	b, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(at), Mutations: muts})
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	return history.Commit{LSN: lsn, Data: b}
}

func mustParseStmt(t *testing.T, sql string) syntax.Statement {
	t.Helper()
	p, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	return p.Statement
}

func baseJWTCatalogMuts(t *testing.T, layout sqlmodel.TenantLayout) []logentry.Mutation {
	t.Helper()
	nsDesc, _ := catalog.EncodeDescriptor(&catalog.Namespace{ID: catalog.PublicID})
	nsTarget, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID})
	ttID := catalog.ObjectID(layout.Base())
	ttDesc, _ := catalog.EncodeDescriptor(&catalog.NominalType{ID: ttID, Base: types.Of(types.String), IsTenant: true})
	ttTarget, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindType, ID: ttID})
	return []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: nsDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, catalog.PublicName), Value: nsTarget},
		logentry.TablePut{Key: catalog.DescriptorKey(ttID), Value: ttDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "h_tenant"), Value: ttTarget},
	}
}

func jwtGrantPut(t *testing.T, role string, priv authz.Privilege, target catalog.GrantTarget) logentry.Mutation {
	t.Helper()
	rn, err := authz.ParseRoleName(role)
	if err != nil {
		t.Fatal(err)
	}
	rec := catalog.GrantRecord{Role: rn, Privilege: priv, Target: target}
	k, err := catalog.GrantKey(rec)
	if err != nil {
		t.Fatal(err)
	}
	v, err := catalog.EncodeGrantRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: v}
}

func buildTestAuthObs(t *testing.T, layout sqlmodel.TenantLayout, ops []history.Op, stmts [][]syntax.Statement, committed map[int][]logentry.LSN, commitOp map[logentry.LSN]int, lsns []logentry.LSN, lt map[logentry.LSN]time.Time, commits []history.Commit) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, authcheck.OpGrantFunc, authObsState) {
	t.Helper()
	hi := &checkcore.HistoryIndex{
		TenantLayout: layout,
		Ops:          ops,
		Statements:   stmts,
		Committed:    committed,
		CommitOp:     commitOp,
		LSNs:         lsns,
		LeaderTime:   lt,
	}
	idem := &checkcore.IdempotencyIndex{TenantLayout: layout, Group: make([]int, len(ops)), Marker: make([]int64, len(ops))}
	for i := range idem.Group {
		idem.Group[i] = -1
	}
	obs, opAllows, state, err := buildAuthObsState(hi, idem, commits)
	if err != nil {
		t.Fatalf("buildAuthObsState: %v", err)
	}
	hi.AuthObs = obs
	return hi, idem, opAllows, state
}

func hasInvariant(vs []history.Violation, inv, substr string) bool {
	for _, v := range vs {
		if v.Invariant == inv && (substr == "" || strings.Contains(v.Message, substr)) {
			return true
		}
	}
	return false
}

func TestBuildAuthObsJWTTracksIssuerLifecycleCacheAndCrashPrefix(t *testing.T) {
	t0 := time.Unix(2_000_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	muts := append(baseJWTCatalogMuts(t, layout),
		logentry.TablePut{Key: []byte(authRoleKey("r_jwt")), Value: []byte(authRoleVal(t, "r_jwt", false))},
		logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "osmia", "", []string{"r_jwt"}, "roles", "public.h_tenant", "tid", 1))},
	)
	commits := []history.Commit{
		encodeCommit(t, 1, t0, muts...),
		encodeCommit(t, 2, t0.Add(10*time.Second),
			logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "osmia", "", []string{"r_jwt"}, "roles", "public.h_tenant", "tid", 2))},
		),
	}

	jwtReq := history.Request{
		EntryPoint: history.EntryGRPC,
		Tenant:     opt.Some("t0"),
		RoleNames:  []string{"r_jwt"},
		JWTCredential: history.JWTCredential{
			TokenIssuerID:    opt.Some[uint64](30),
			IssuerGeneration: opt.Some[uint64](1),
			TokenIssuerName:  opt.Some("portal"),
			IssuerClaim:      opt.Some("https://idp.example"),
			Audience:         opt.Some("osmia"),
			Subject:          opt.Some("alice"),
			BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
			TenantClaim:      opt.Some(history.TenantClaimValue{Key: "tid", ID: "t0"}),
			RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r_jwt"}}),
			ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
			KeyID:            opt.Some("k1"),
		},
		Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
	}
	badReq := jwtReq
	badReq.Tenant = opt.Some("t1")
	events := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.ExecuteTxRequest{}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
		{Index: 2, Op: 1, Worker: 0, Kind: history.InvokeRequestEvent{Request: jwtReq}},
		{Index: 3, Op: 1, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
		{Index: 4, Op: 2, Worker: 0, Kind: history.InvokeRequestEvent{Request: jwtReq}},
		{Index: 5, Op: 2, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.Fail, Code: opt.Some("unavailable"), Reason: opt.Some("ISSUER_KEYS_UNAVAILABLE")}},
		{Index: 6, Op: 3, Worker: 0, Kind: history.InvokeRequestEvent{Request: badReq}},
	}
	var buf bytes.Buffer
	if err := history.WriteHistory(&buf, events); err != nil {
		t.Fatal(err)
	}
	rtEvents, err := history.ReadHistory(&buf)
	if err != nil {
		t.Fatal(err)
	}
	ops, err := history.Ops(rtEvents)
	if err != nil {
		t.Fatal(err)
	}
	sel := mustParseStmt(t, "SELECT 1")
	hi, idem, opAllows, state := buildTestAuthObs(t, layout, ops,
		[][]syntax.Statement{nil, {sel}, {sel}, {sel}},
		map[int][]logentry.LSN{0: {1}, 3: {2}},
		map[logentry.LSN]int{1: 0, 2: 3},
		[]logentry.LSN{1, 2},
		map[logentry.LSN]time.Time{1: t0, 2: t0.Add(10 * time.Second)},
		commits,
	)
	if len(state.snaps) != 2 || len(state.snaps[0].issuers) != 1 || state.snaps[0].issuers[0].ID != ids.ObjectID(30) {
		t.Fatalf("unexpected issuer snapshots: %+v", state.snaps)
	}
	var f checkcore.Findings
	authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
	if !hasInvariant(f.Violations(), "JWKS-CACHE-1", "ISSUER_KEYS_UNAVAILABLE") || !hasInvariant(f.Violations(), "TN-3", "outside bound tenant") {
		t.Fatalf("violations = %+v; want both JWKS-CACHE-1 and TN-3", f.Violations())
	}

	// Verify checkJWTConsumeAuth catches Consume outside BoundTenant.
	consumes := []history.ConsumeRecord{{
		Index:         0,
		At:            2,
		Kind:          history.ConsumeSubscribed,
		Consumer:      "public.c",
		OneTenant:     "t1",
		RoleNames:     []string{"r_jwt"},
		JWTCredential: jwtReq.JWTCredential,
		Subscribed:    &history.SubscribeRecord{SubscribedTarget: "public.c", Invoked: 0},
	}}
	var cf checkcore.Findings
	checkConsumeAuth(hi, idem, consumes, state, &cf)
	if !hasInvariant(cf.Violations(), "TN-3", "outside bound tenant") {
		t.Fatalf("checkConsumeAuth = %+v, want TN-3 violation", cf.Violations())
	}
}

func TestJWKSCache1EpochRestartWindowAndKidRotation(t *testing.T) {
	t0 := time.Unix(2_100_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	urlA := "http://127.0.0.1:8081/jwks.json"
	urlB := "http://127.0.0.1:8082/jwks.json"
	sel := mustParseStmt(t, "SELECT 1")

	makeReq := func(life int, kid string) *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			Life:       life,
			Tenant:     opt.Some("t0"),
			RoleNames:  []string{"r_jwt"},
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some[uint64](30),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("portal"),
				IssuerClaim:      opt.Some("https://idp.example"),
				Audience:         opt.Some("osmia"),
				Subject:          opt.Some("alice"),
				BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
				TenantClaim:      opt.Some(history.TenantClaimValue{Key: "tid", ID: "t0"}),
				RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r_jwt"}}),
				ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
				KeyID:            opt.Some(kid),
			},
			Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
		}
	}
	baseMuts := append(baseJWTCatalogMuts(t, layout),
		logentry.TablePut{Key: []byte(authRoleKey("r_jwt")), Value: []byte(authRoleVal(t, "r_jwt", false))},
		logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "osmia", "", []string{"r_jwt"}, "roles", "public.h_tenant", "tid", 1))},
	)

	t.Run("url_A_B_A_invalidates_cache", func(t *testing.T) {
		commits := []history.Commit{
			encodeCommit(t, 1, t0, baseMuts...),
			encodeCommit(t, 2, t0.Add(1*time.Second), logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlB, "osmia", "", []string{"r_jwt"}, "roles", "public.h_tenant", "tid", 2))}),
			encodeCommit(t, 3, t0.Add(2*time.Second), logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "osmia", "", []string{"r_jwt"}, "roles", "public.h_tenant", "tid", 3))}),
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1 (A)
			{ID: 1, Invoked: 2, Ended: 3, Request: makeReq(0, "k1"), Outcome: history.OK},
			{ID: 2, Invoked: 4, Ended: 5, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (B)
			{ID: 3, Invoked: 6, Ended: 7, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 3 (A again)
			{ID: 4, Invoked: 8, Ended: 9, Request: makeReq(0, "k1"), Outcome: history.Fail, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}, nil, nil, {sel}},
			map[int][]logentry.LSN{0: {1}, 2: {2}, 3: {3}},
			map[logentry.LSN]int{1: 0, 2: 2, 3: 3},
			[]logentry.LSN{1, 2, 3},
			map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second), 3: t0.Add(2 * time.Second)},
			commits,
		)
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		if hasInvariant(f.Violations(), "JWKS-CACHE-1", "") {
			t.Fatalf("URL A->B->A falsely reported JWKS-CACHE-1: %+v", f.Violations())
		}
	})

	t.Run("in_window_A_to_B_not_treated_as_cached", func(t *testing.T) {
		commits := []history.Commit{
			encodeCommit(t, 1, t0, baseMuts...),
			encodeCommit(t, 2, t0.Add(1*time.Second), logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlB, "osmia", "", []string{"r_jwt"}, "roles", "public.h_tenant", "tid", 2))}),
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1 (A)
			// op 1 (OK) spans LSN 1 (A) -> LSN 2 (B) and ends at 4: must NOT credit A or B.
			{ID: 1, Invoked: 2, Ended: 4, Request: makeReq(0, "k1"), Outcome: history.OK},
			{ID: 2, Invoked: 3, Ended: 8, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (B)
			// op 3 fails while spanning A -> B and starts strictly after op 1 ended (5 > 4).
			{ID: 3, Invoked: 5, Ended: 7, Request: makeReq(0, "k1"), Outcome: history.Fail, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
			// op 4 fails on B after op 2 ended.
			{ID: 4, Invoked: 9, Ended: 10, Request: makeReq(0, "k1"), Outcome: history.Fail, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}, nil, {sel}, {sel}},
			map[int][]logentry.LSN{0: {1}, 2: {2}},
			map[logentry.LSN]int{1: 0, 2: 2},
			[]logentry.LSN{1, 2},
			map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
			commits,
		)
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		if hasInvariant(f.Violations(), "JWKS-CACHE-1", "") {
			t.Fatalf("in-window URL A->B falsely reported JWKS-CACHE-1: %+v", f.Violations())
		}
	})

	t.Run("in_window_same_iss_aud_drop_recreate_not_cached", func(t *testing.T) {
		commits := []history.Commit{
			encodeCommit(t, 1, t0, baseMuts...),
			encodeCommit(t, 2, t0.Add(time.Second),
				logentry.TableDelete{Key: catalog.IssuerKey(30)},
				logentry.TablePut{Key: catalog.IssuerKey(31), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "osmia", "", []string{"r_jwt"}, "roles", "public.h_tenant", "tid", 1))},
			),
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1 (issuer 30, epoch 1)
			{ID: 1, Invoked: 2, Ended: 3, Request: makeReq(0, "k1"), Outcome: history.OK},                                   // caches (life=0, id=30, epoch=1)
			{ID: 2, Invoked: 4, Ended: 8, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (drop 30, create 31, same iss/aud/url, epoch 1)
			{ID: 3, Invoked: 5, Ended: 7, Request: makeReq(0, "k1"), Outcome: history.Fail, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}, nil, {sel}},
			map[int][]logentry.LSN{0: {1}, 2: {2}},
			map[logentry.LSN]int{1: 0, 2: 2},
			[]logentry.LSN{1, 2},
			map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
			commits,
		)
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("in-window drop+recreate with same iss/aud/url produced violations: %+v", vs)
		}
	})

	t.Run("invoked_before_first_fetch_ended_not_cached", func(t *testing.T) {
		commits := []history.Commit{encodeCommit(t, 1, t0, baseMuts...)}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
			{ID: 1, Invoked: 2, Ended: 5, Request: makeReq(0, "k1"), Outcome: history.OK},
			{ID: 2, Invoked: 3, Ended: 6, Request: makeReq(0, "k1"), Outcome: history.Fail, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
			{ID: 3, Invoked: 5, Ended: 6, Request: makeReq(0, "k1"), Outcome: history.Fail, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}, {sel}, {sel}},
			map[int][]logentry.LSN{0: {1}}, map[logentry.LSN]int{1: 0}, []logentry.LSN{1}, map[logentry.LSN]time.Time{1: t0}, commits,
		)
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		if hasInvariant(f.Violations(), "JWKS-CACHE-1", "") {
			t.Fatalf("op invoked at or before first fetch ended falsely reported JWKS-CACHE-1: %+v", f.Violations())
		}
	})

	t.Run("url_A_to_url_B_missing_kid_unauthenticated_no_AU1", func(t *testing.T) {
		commits := []history.Commit{
			encodeCommit(t, 1, t0, baseMuts...),
			encodeCommit(t, 2, t0.Add(time.Second), logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlB, "osmia", "", []string{"r_jwt"}, "roles", "public.h_tenant", "tid", 2))}),
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1 (A)
			{ID: 1, Invoked: 2, Ended: 3, Request: makeReq(0, "k1"), Outcome: history.OK},                                   // k1 OK on A
			{ID: 2, Invoked: 4, Ended: 5, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (B)
			{ID: 3, Invoked: 6, Ended: 7, Request: makeReq(0, "k1"), Outcome: history.Fail, Code: "unauthenticated"},        // k1 missing on B
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}, nil, {sel}},
			map[int][]logentry.LSN{0: {1}, 2: {2}}, map[logentry.LSN]int{1: 0, 2: 2}, []logentry.LSN{1, 2}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)}, commits,
		)
		var f checkcore.Findings
		denials := authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		if len(f.Violations()) != 0 {
			t.Fatalf("URL A->B missing kid UNAUTHENTICATED produced violations %+v, want none", f.Violations())
		}
		if denials[3].Basis != checkcore.DenialBasisKeyUnknown {
			t.Fatalf("denials[3].Basis = %v, want DenialBasisKeyUnknown", denials[3].Basis)
		}
	})

	t.Run("restart_life_change_invalidates_cache", func(t *testing.T) {
		commits := []history.Commit{encodeCommit(t, 1, t0, baseMuts...)}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1
			{ID: 1, Invoked: 2, Ended: 3, Request: makeReq(0, "k1"), Outcome: history.OK},
			{ID: 2, Invoked: 4, Ended: 5, Request: makeReq(1, "k1"), Outcome: history.Fail, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}, {sel}},
			map[int][]logentry.LSN{0: {1}}, map[logentry.LSN]int{1: 0}, []logentry.LSN{1}, map[logentry.LSN]time.Time{1: t0}, commits,
		)
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		if hasInvariant(f.Violations(), "JWKS-CACHE-1", "") {
			t.Fatalf("Life restart falsely reported JWKS-CACHE-1: %+v", f.Violations())
		}
	})

	t.Run("unwindowed_ISSUER_KEYS_UNAVAILABLE_allowed", func(t *testing.T) {
		commits := []history.Commit{encodeCommit(t, 1, t0, baseMuts...)}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: makeReq(0, "k1"), Outcome: history.Fail, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{{sel}},
			nil, nil, []logentry.LSN{1}, map[logentry.LSN]time.Time{1: t0}, commits,
		)
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		if hasInvariant(f.Violations(), "JWKS-CACHE-1", "") {
			t.Fatalf("unwindowed ISSUER_KEYS_UNAVAILABLE falsely reported JWKS-CACHE-1: %+v", f.Violations())
		}
	})

	t.Run("legitimate_kid_rotation_vs_published_and_unfetched_kid", func(t *testing.T) {
		commits := []history.Commit{encodeCommit(t, 1, t0, baseMuts...)}
		ops := []history.Op{
			// op 0: commits LSN 1 so subsequent ops have startIdx >= 0.
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
			// op 1: k1 OK.
			{ID: 1, Invoked: 2, Ended: 3, Request: makeReq(0, "k1"), Outcome: history.OK},
			// op 2: k2 (never fetched) UNAUTHENTICATED while k1 is published before and after -> 0 violations.
			{ID: 2, Invoked: 4, Ended: 5, Request: makeReq(0, "k2"), Outcome: history.Fail, Code: "unauthenticated"},
			// op 3: k1 UNAUTHENTICATED while k1 succeeds again at op 4 -> JWKS-CACHE-1.
			{ID: 3, Invoked: 6, Ended: 7, Request: makeReq(0, "k1"), Outcome: history.Fail, Code: "unauthenticated"},
			// op 4: k1 OK again.
			{ID: 4, Invoked: 8, Ended: 9, Request: makeReq(0, "k1"), Outcome: history.OK},
			// op 5: k1 UNAUTHENTICATED after op 4 with no later k1 OK (legitimate rotation) -> 0 violations.
			{ID: 5, Invoked: 10, Ended: 11, Request: makeReq(0, "k1"), Outcome: history.Fail, Code: "unauthenticated"},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops,
			[][]syntax.Statement{nil, {sel}, {sel}, {sel}, {sel}, {sel}},
			map[int][]logentry.LSN{0: {1}},
			map[logentry.LSN]int{1: 0},
			[]logentry.LSN{1},
			map[logentry.LSN]time.Time{1: t0},
			commits,
		)
		var f checkcore.Findings
		denials := authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		vs := f.Violations()
		if len(vs) != 1 || vs[0].Invariant != "JWKS-CACHE-1" || !strings.Contains(vs[0].Message, "operation 3") {
			t.Fatalf("violations = %+v, want single JWKS-CACHE-1 on op 3", vs)
		}
		if denials[2].Basis != checkcore.DenialBasisKeyUnknown || denials[5].Basis != checkcore.DenialBasisKeyUnknown {
			t.Fatalf("denials[2]=%v denials[5]=%v, want DenialBasisKeyUnknown", denials[2].Basis, denials[5].Basis)
		}
	})

	t.Run("unrelated_commit_in_window_preserves_cache_and_reports_JWKS_CACHE_1", func(t *testing.T) {
		// Unrelated auth mutation (r_other) creates a second snapshot inside
		// op 3's window (startIdx=0, endIdx=1) while issuer 30 and jwks_url
		// stay unchanged in the same epoch.
		commits := []history.Commit{
			encodeCommit(t, 1, t0, baseMuts...),
			encodeCommit(t, 2, t0.Add(time.Second), logentry.TablePut{Key: []byte(authRoleKey("r_other")), Value: []byte(authRoleVal(t, "r_other", false))}),
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1
			{ID: 1, Invoked: 2, Ended: 3, Request: makeReq(0, "k1"), Outcome: history.OK},                                   // caches k1 in epoch 1
			{ID: 2, Invoked: 5, Ended: 6, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (unrelated role)
			{ID: 3, Invoked: 4, Ended: 7, Request: makeReq(0, "k1"), Outcome: history.Fail, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		}
		hi, idem, opAllows, state := buildTestAuthObs(t, layout, ops,
			[][]syntax.Statement{nil, {sel}, nil, {sel}},
			map[int][]logentry.LSN{0: {1}, 2: {2}},
			map[logentry.LSN]int{1: 0, 2: 2},
			[]logentry.LSN{1, 2},
			map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
			commits,
		)
		if len(state.snaps) != 2 {
			t.Fatalf("len(state.snaps) = %d, want 2", len(state.snaps))
		}
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		vs := f.Violations()
		if len(vs) != 1 || vs[0].Invariant != "JWKS-CACHE-1" || !strings.Contains(vs[0].Message, "operation 3") {
			t.Fatalf("violations = %+v, want single JWKS-CACHE-1 on operation 3", vs)
		}
	})
}

func TestJWTAlterRolesWideningIncompatibleAlterEmptyRolesAndRecreatedIssuer(t *testing.T) {
	t0 := time.Unix(2_200_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	urlA := "http://127.0.0.1:8081/jwks.json"
	sel := mustParseStmt(t, "SELECT 1")
	createRole := mustParseStmt(t, "CREATE ROLE escalated")

	// Commit 1 (LSN 1): r1, r2, issuer 30 gen 1 (aud1, roles=[r1], role_claim=roles).
	// Commit 2 (LSN 2): ALTER widens roles to [r1, r2] (gen 2, same aud1).
	// Commit 3 (LSN 3): ALTER changes audience to aud2 (gen 3).
	// Commit 4 (LSN 4): DROP 30 + CREATE 31 same iss, same aud2, gen 1.
	// Commit 5 (LSN 5): DROP 31 + CREATE 33 same iss, changed aud3, gen 1.
	muts1 := append(baseJWTCatalogMuts(t, layout),
		logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
		logentry.TablePut{Key: []byte(authRoleKey("r2")), Value: []byte(authRoleVal(t, "r2", false))},
		logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "public.h_tenant", "tid", 1))},
		logentry.TablePut{Key: catalog.IssuerKey(32), Value: []byte(authIssuerVal(t, "unbound_portal", "https://idp-u.example", urlA, "aud1", "", []string{"r1"}, "roles", "", "", 1))},
	)
	commits := []history.Commit{
		encodeCommit(t, 1, t0, muts1...),
		encodeCommit(t, 2, t0.Add(1*time.Second), logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1", "r2"}, "roles", "public.h_tenant", "tid", 2))}),
		encodeCommit(t, 3, t0.Add(2*time.Second), logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud2", "", []string{"r1", "r2"}, "roles", "public.h_tenant", "tid", 3))}),
		encodeCommit(t, 4, t0.Add(3*time.Second),
			logentry.TableDelete{Key: catalog.IssuerKey(30)},
			logentry.TablePut{Key: catalog.IssuerKey(31), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud2", "", []string{"r1", "r2"}, "roles", "public.h_tenant", "tid", 1))},
		),
		encodeCommit(t, 5, t0.Add(4*time.Second),
			logentry.TableDelete{Key: catalog.IssuerKey(31)},
			logentry.TablePut{Key: catalog.IssuerKey(33), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud3", "", []string{"r1", "r2"}, "roles", "public.h_tenant", "tid", 1))},
		),
	}

	req := func(id uint64, aud string, claimed []string) *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			Tenant:     opt.Some("t0"),
			RoleNames:  claimed,
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some(id),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("portal"),
				IssuerClaim:      opt.Some("https://idp.example"),
				Audience:         opt.Some(aud),
				Subject:          opt.Some("alice"),
				BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
				TenantClaim:      opt.Some(history.TenantClaimValue{Key: "tid", ID: "t0"}),
				RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: claimed}),
				ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
				KeyID:            opt.Some("k1"),
			},
			Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
		}
	}

	unboundReq := func(claimed []string) *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			RoleNames:  claimed,
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some[uint64](32),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("unbound_portal"),
				IssuerClaim:      opt.Some("https://idp-u.example"),
				Audience:         opt.Some("aud1"),
				Subject:          opt.Some("alice"),
				RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: claimed}),
				ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
				KeyID:            opt.Some("k1"),
			},
			Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
		}
	}

	ops := []history.Op{
		{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1
		// op 1 seeds k1 fetch on URL A epoch 1 before gen 1 -> 2.
		{ID: 1, Invoked: 2, Ended: 3, Request: req(30, "aud1", []string{"r1"}), Outcome: history.OK},
		{ID: 2, Invoked: 4, Ended: 5, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (widened roles, gen 2)
		// op 3: invalid UNAUTHENTICATED on still-valid JWT across gen 1 -> 2 with k1 published before and after -> JWKS-CACHE-1!
		{ID: 3, Invoked: 6, Ended: 7, Request: req(30, "aud1", []string{"r1"}), Outcome: history.Fail, Code: "unauthenticated"},
		// op 4: role_claim intersection drops 'admin' so CREATE ROLE fails TN-3 even without BoundTenant.
		{ID: 4, Invoked: 8, Ended: 9, Request: unboundReq([]string{"r1", "admin"}), Outcome: history.OK},
		// op 5: still-valid JWT (gen 1, aud1) succeeds on gen 2 -> 0 violations!
		{ID: 5, Invoked: 10, Ended: 11, Request: req(30, "aud1", []string{"r1"}), Outcome: history.OK},
		// op 6: empty role_claim intersection (Stage 15 role_unknown) erroneously admitted -> AU-1!
		{ID: 6, Invoked: 12, Ended: 13, Request: req(30, "aud1", []string{"other"}), Outcome: history.OK},
		// op 7: empty role_claim intersection legitimately denied UNAUTHENTICATED -> 0 violations (no JWKS-CACHE-1 or AU-1)!
		{ID: 7, Invoked: 14, Ended: 15, Request: req(30, "aud1", []string{"other"}), Outcome: history.Fail, Code: "unauthenticated"},
		{ID: 8, Invoked: 16, Ended: 17, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 3 (aud2)
		// op 9: incompatible aud1 succeeds on aud2 -> AU-1!
		{ID: 9, Invoked: 18, Ended: 19, Request: req(30, "aud1", []string{"r1"}), Outcome: history.OK},
		// op 10: incompatible aud1 denied UNAUTHENTICATED -> 0 violations!
		{ID: 10, Invoked: 20, Ended: 21, Request: req(30, "aud1", []string{"r1"}), Outcome: history.Fail, Code: "unauthenticated"},
		// op 11 commits LSN 4 (recreated ID 31, same iss + aud2, gen 1).
		{ID: 11, Invoked: 22, Ended: 23, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
		// op 12: unexpired old JWT (minted against ID 30, aud2) resolves by (iss, aud, sub) to recreated ID 31 -> 0 violations!
		{ID: 12, Invoked: 24, Ended: 25, Request: req(30, "aud2", []string{"r1"}), Outcome: history.Fail, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		// op 13: first OK on recreated ID 31 (same iss + aud2, old ObjectID 30) -> 0 violations and seeds cache for ID 31!
		{ID: 13, Invoked: 26, Ended: 27, Request: req(30, "aud2", []string{"r1"}), Outcome: history.OK},
		// op 14: invalid UNAUTHENTICATED on ID 31 while k1 is proven published on ID 31 before and after -> JWKS-CACHE-1!
		{ID: 14, Invoked: 28, Ended: 29, Request: req(30, "aud2", []string{"r1"}), Outcome: history.Fail, Code: "unauthenticated"},
		// op 15: k1 succeeds again on ID 31.
		{ID: 15, Invoked: 30, Ended: 31, Request: req(30, "aud2", []string{"r1"}), Outcome: history.OK},
		// op 16 commits LSN 5 (recreated ID 33, same iss, changed aud3, gen 1).
		{ID: 16, Invoked: 32, Ended: 33, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
		// op 17: old aud2 admitted after aud-changed recreate (ID 33, aud3) -> AU-1!
		{ID: 17, Invoked: 34, Ended: 35, Request: req(30, "aud2", []string{"r1"}), Outcome: history.OK},
		// op 18: old aud2 denied UNAUTHENTICATED after aud-changed recreate -> 0 violations!
		{ID: 18, Invoked: 36, Ended: 37, Request: req(30, "aud2", []string{"r1"}), Outcome: history.Fail, Code: "unauthenticated"},
	}
	hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops,
		[][]syntax.Statement{nil, {sel}, nil, {sel}, {createRole}, {sel}, {sel}, {sel}, nil, {sel}, {sel}, nil, {sel}, {sel}, {sel}, {sel}, nil, {sel}, {sel}},
		map[int][]logentry.LSN{0: {1}, 2: {2}, 8: {3}, 11: {4}, 16: {5}},
		map[logentry.LSN]int{1: 0, 2: 2, 3: 8, 4: 11, 5: 16},
		[]logentry.LSN{1, 2, 3, 4, 5},
		map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second), 3: t0.Add(2 * time.Second), 4: t0.Add(3 * time.Second), 5: t0.Add(4 * time.Second)},
		commits,
	)
	var f checkcore.Findings
	denials := authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
	vs := f.Violations()
	for _, want := range []struct {
		inv string
		sub string
	}{
		{"JWKS-CACHE-1", "operation 3"},
		{"TN-3", "operation 4"},
		{"AU-1", "operation 6"},
		{"AU-1", "operation 9"},
		{"JWKS-CACHE-1", "operation 14"},
		{"AU-1", "operation 17"},
	} {
		if !hasInvariant(vs, want.inv, want.sub) {
			t.Errorf("missing %s containing %q in %+v", want.inv, want.sub, vs)
		}
	}
	if !hasInvariant(vs, "TN-3", "without required privilege") {
		t.Errorf("missing TN-3 without required privilege (role_claim intersection) in %+v", vs)
	}
	for _, forbidden := range []string{"operation 5", "operation 7", "operation 10", "operation 12", "operation 13", "operation 15", "operation 18"} {
		if hasInvariant(vs, "AU-1", forbidden) || hasInvariant(vs, "JWKS-CACHE-1", forbidden) || hasInvariant(vs, "TN-3", forbidden) {
			t.Errorf("unexpected violation for %s in %+v", forbidden, vs)
		}
	}
	if denials[7].Basis != checkcore.DenialBasisTokenNotLive || denials[10].Basis != checkcore.DenialBasisTokenNotLive || denials[18].Basis != checkcore.DenialBasisTokenNotLive {
		t.Errorf("denials[7]=%v denials[10]=%v denials[18]=%v, want DenialBasisTokenNotLive", denials[7].Basis, denials[10].Basis, denials[18].Basis)
	}
}

func TestJWTExpiryPrivilegeLinkOpAllowsAndTokenIssuerDDLPrivs(t *testing.T) {
	t0 := time.Unix(2_300_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	pubSchema, _ := types.ParseName("schema", "public")
	tblParent, _ := types.ParseName("table", "parent")
	tblChild, _ := types.ParseName("table", "child")
	linkP, _ := types.ParseName("link", "p")

	parent := catalog.NewTable(50)
	pid, _ := parent.AddColumn("id", types.Of(types.Int64))
	_ = parent.SetPrimaryKey("pk_p", []catalog.ColumnID{pid})
	parentDesc, _ := catalog.EncodeDescriptor(parent)
	parentNameVal, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: 50})

	child := catalog.NewTable(51)
	cid, _ := child.AddColumn("id", types.Of(types.Int64))
	cpid, _ := child.AddColumn("pid", types.Of(types.Int64))
	_ = child.SetPrimaryKey("pk_c", []catalog.ColumnID{cid})
	_, _ = child.AddLink(catalog.NewLink(linkP, []catalog.ColumnID{cpid}, 50, pubSchema, tblParent, true, 0))
	childDesc, _ := catalog.EncodeDescriptor(child)
	childNameVal, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: 51})

	muts := append(baseJWTCatalogMuts(t, layout),
		logentry.TablePut{Key: catalog.DescriptorKey(50), Value: parentDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "parent"), Value: parentNameVal},
		logentry.TablePut{Key: catalog.DescriptorKey(51), Value: childDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "child"), Value: childNameVal},
		logentry.TablePut{Key: []byte(authRoleKey("r_nop")), Value: []byte(authRoleVal(t, "r_nop", false))},
		logentry.TablePut{Key: []byte(authRoleKey("r_link")), Value: []byte(authRoleVal(t, "r_link", false))},
		jwtGrantPut(t, "r_link", authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblParent)),
		jwtGrantPut(t, "r_link", authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblChild)),
		logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8081/jwks.json", "aud1", "", []string{"r_link", "r_nop"}, "roles", "", "", 1))},
	)
	commits := []history.Commit{
		encodeCommit(t, 1, t0, muts...),
		encodeCommit(t, 2, t0.Add(30*time.Second), logentry.TableDelete{Key: catalog.IssuerKey(30)}),
	}

	req := func(role string, exp time.Time, sql string) *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			RoleNames:  []string{role},
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some[uint64](30),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("portal"),
				IssuerClaim:      opt.Some("https://idp.example"),
				Audience:         opt.Some("aud1"),
				Subject:          opt.Some("alice"),
				RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{role}}),
				ExpiresAtMicros:  opt.Some(exp.UnixMicro()),
				KeyID:            opt.Some("k1"),
			},
			Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}},
		}
	}
	insSQL := "INSERT INTO public.t (id) VALUES (1)"
	linkSQL := "SELECT c.p.id FROM public.child AS c"
	ops := []history.Op{
		{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1
		// op 1: expired JWT admitted (exp = t0-1s) -> AU-1.
		{ID: 1, Invoked: 2, Ended: 3, Request: req("r_nop", t0.Add(-time.Second), "SELECT 1"), Outcome: history.OK},
		// op 2: unauthorized INSERT admitted -> TN-3.
		{ID: 2, Invoked: 4, Ended: 5, Request: req("r_nop", t0.Add(time.Hour), insSQL), Outcome: history.OK},
		// op 3: unauthorized INSERT denied PERMISSION_DENIED -> verified denial, 0 violations.
		{ID: 3, Invoked: 6, Ended: 7, Request: req("r_nop", t0.Add(time.Hour), insSQL), Outcome: history.Fail, Code: "permission_denied"},
		// op 4: LINK query with r_link (has SELECT on parent) -> opAllows true.
		{ID: 4, Invoked: 8, Ended: 9, Request: req("r_link", t0.Add(time.Hour), linkSQL), Outcome: history.OK},
		// op 5: LINK query with r_nop (no SELECT on parent) -> opAllows false.
		{ID: 5, Invoked: 10, Ended: 11, Request: req("r_nop", t0.Add(time.Hour), linkSQL), Outcome: history.OK},
		// op 6: LINK query with empty effectiveJWTRoles -> opAllows false.
		{ID: 6, Invoked: 12, Ended: 13, Request: req("unlisted", t0.Add(time.Hour), linkSQL), Outcome: history.OK},
		// op 7: OK op with exp=t0+10s spanning LSN 1 (t0, valid) and LSN 2 (t0+30s, expired) -> must pick LSN 1 (0 violations).
		{ID: 7, Invoked: 14, Ended: 17, Request: req("r_nop", t0.Add(10*time.Second), "SELECT 1"), Outcome: history.OK},
		// op 8: commits LSN 2 (t0+30s) concurrently with op 7.
		{ID: 8, Invoked: 15, Ended: 16, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
	}
	// Replace LSN 2 commit with an issuer rewrite (keeping issuer 30 live at t0+30s) for op 7's window.
	commits[1] = encodeCommit(t, 2, t0.Add(30*time.Second),
		logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8081/jwks.json", "aud1", "", []string{"r_link", "r_nop"}, "roles", "", "", 2))},
	)
	hi, idem, opAllows, state := buildTestAuthObs(t, layout, ops,
		[][]syntax.Statement{nil, {mustParseStmt(t, "SELECT 1")}, {mustParseStmt(t, insSQL)}, {mustParseStmt(t, insSQL)}, {mustParseStmt(t, linkSQL)}, {mustParseStmt(t, linkSQL)}, {mustParseStmt(t, linkSQL)}, {mustParseStmt(t, "SELECT 1")}, nil},
		map[int][]logentry.LSN{0: {1}, 8: {2}},
		map[logentry.LSN]int{1: 0, 2: 8},
		[]logentry.LSN{1, 2},
		map[logentry.LSN]time.Time{1: t0, 2: t0.Add(30 * time.Second)},
		commits,
	)
	var f checkcore.Findings
	denials := authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
	vs := f.Violations()
	if hasInvariant(vs, "AU-1", "operation 7") {
		t.Errorf("op 7 spanning valid+expired snapshots falsely reported AU-1: %+v", vs)
	}
	if !hasInvariant(vs, "AU-1", "expired") {
		t.Errorf("missing AU-1 expired violation in %+v", vs)
	}
	if !hasInvariant(vs, "TN-3", "operation 2") {
		t.Errorf("missing TN-3 privilege violation on op 2 in %+v", vs)
	}
	if denials[3].Basis != checkcore.DenialBasisInsufficientPrivilege {
		t.Errorf("op 3 denial basis = %v, want DenialBasisInsufficientPrivilege", denials[3].Basis)
	}
	parentReq := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(pubSchema, tblParent)}
	if !opAllows(4, nil, parentReq) {
		t.Errorf("opAllows(op 4, r_link) = false, want true")
	}
	if opAllows(5, nil, parentReq) {
		t.Errorf("opAllows(op 5, r_nop) = true, want false")
	}
	if opAllows(6, nil, parentReq) {
		t.Errorf("opAllows(op 6, empty effectiveJWTRoles) = true, want false")
	}

	// TOKEN ISSUER DDL statements are modelled admin-only.
	for _, sql := range []string{
		"CREATE TOKEN ISSUER x FOR 'https://x.example' SET jwks_url = 'https://x.example/jwks', audience = 'a', roles = ARRAY['admin']",
		"ALTER TOKEN ISSUER x SET audience = 'b'",
		"DROP TOKEN ISSUER x",
	} {
		st := mustParseStmt(t, sql)
		if got := stmtPriv(state.snaps[0], []authz.RoleName{authz.RoleAdmin()}, true, st); got != checkcore.PrivilegeAllowed {
			t.Errorf("%s for admin = %v, want PrivilegeAllowed", sql, got)
		}
		if got := stmtPriv(state.snaps[0], nil, false, st); got != checkcore.PrivilegeDenied {
			t.Errorf("%s for non-admin = %v, want PrivilegeDenied", sql, got)
		}
	}
}

func TestCheckJWTConsumeAuthGlobalBoundExpiryGenAndSubscribeFailed(t *testing.T) {
	t0 := time.Unix(2_400_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	ttID := layout.Base()
	pubSchema, _ := types.ParseName("schema", "public")
	cTenName, _ := types.ParseName("consumer", "c_ten")
	cGlobName, _ := types.ParseName("consumer", "c_glob")

	mustEnc := func(d catalog.Descriptor) []byte {
		t.Helper()
		b, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatalf("EncodeDescriptor(%T): %v", d, err)
		}
		return b
	}
	policy := catalog.DeliveryPolicy{AckWait: catalog.ConsumerAckWaitMinMicros, MaxDeliver: 1, MaxDefer: 1, RetryDelayMin: catalog.ConsumerRetryDelayMinMicros, RetryDelayMax: catalog.ConsumerRetryDelayMinMicros}
	stTenDesc := mustEnc(&catalog.Stream{ID: 60, OnFull: catalog.OnFullReject, Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{{ID: 1, Name: "tn", Type: types.NominalOf(types.NominalTarget{ID: catalog.ObjectID(ttID), Schema: "public", Name: "h_tenant", IsTenant: true}, types.Of(types.String))}}, MaxColumnID: 1, TenantColumn: 1, TenantType: ttID}}})
	stTenName, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindStream, ID: 60})
	cTenDesc := mustEnc(&catalog.Consumer{ID: 61, Stream: 60, StreamSchema: "public", StreamName: "s_ten", Start: catalog.StartEarliest{}, DeliveryPolicy: policy, TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](1)}})
	cTenTarget, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindConsumer, ID: 61})

	stGlobDesc := mustEnc(&catalog.Stream{ID: 62, OnFull: catalog.OnFullReject})
	stGlobName, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindStream, ID: 62})
	globPolicy := policy
	globPolicy.MaxInflight = opt.Some[uint64](1)
	cGlobDesc := mustEnc(&catalog.Consumer{ID: 63, Stream: 62, StreamSchema: "public", StreamName: "s_glob", Start: catalog.StartEarliest{}, DeliveryPolicy: globPolicy})
	cGlobTarget, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindConsumer, ID: 63})

	muts := append(baseJWTCatalogMuts(t, layout),
		logentry.TablePut{Key: catalog.DescriptorKey(60), Value: stTenDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "s_ten"), Value: stTenName},
		logentry.TablePut{Key: catalog.DescriptorKey(61), Value: cTenDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "c_ten"), Value: cTenTarget},
		logentry.TablePut{Key: catalog.DescriptorKey(62), Value: stGlobDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "s_glob"), Value: stGlobName},
		logentry.TablePut{Key: catalog.DescriptorKey(63), Value: cGlobDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "c_glob"), Value: cGlobTarget},
		logentry.TablePut{Key: []byte(authRoleKey("r_cons")), Value: []byte(authRoleVal(t, "r_cons", false))},
		logentry.TablePut{Key: []byte(authRoleKey("r_nocons")), Value: []byte(authRoleVal(t, "r_nocons", false))},
		jwtGrantPut(t, "r_cons", authz.PrivConsume, catalog.ConsumerGrantTarget(pubSchema, cTenName)),
		jwtGrantPut(t, "r_cons", authz.PrivConsume, catalog.ConsumerGrantTarget(pubSchema, cGlobName)),
		logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8081/jwks.json", "aud1", "", []string{"r_cons", "r_nocons"}, "roles", "public.h_tenant", "tid", 1))},
	)
	commits := []history.Commit{
		encodeCommit(t, 1, t0, muts...),
		encodeCommit(t, 2, t0.Add(20*time.Second), logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8081/jwks.json", "aud1", "", []string{"r_cons", "r_nocons"}, "roles", "public.h_tenant", "tid", 2))}),
	}
	sel := mustParseStmt(t, "SELECT 1")
	k1Req := func(kid string) *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			Life:       0,
			Tenant:     opt.Some("t0"),
			RoleNames:  []string{"r_cons"},
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some[uint64](30),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("portal"),
				IssuerClaim:      opt.Some("https://idp.example"),
				Audience:         opt.Some("aud1"),
				Subject:          opt.Some("alice"),
				BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
				TenantClaim:      opt.Some(history.TenantClaimValue{Key: "tid", ID: "t0"}),
				RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r_cons"}}),
				ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
				KeyID:            opt.Some(kid),
			},
			Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
		}
	}
	ops := []history.Op{
		{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1 at t0
		{ID: 1, Invoked: 4, Ended: 5, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 at t0+20s
		{ID: 2, Invoked: 2, Ended: 3, Request: k1Req("k1"), Outcome: history.OK},                                        // k1 first fetch before Consume (firstEnd=3)
		{ID: 3, Invoked: 8, Ended: 9, Request: k1Req("k1"), Outcome: history.OK},                                        // k1 later fetch after Consume (lastInv=8)
		{ID: 4, Invoked: 1, Ended: 2, Request: k1Req("k0"), Outcome: history.OK},                                        // earlier k0 fetch (fetched.firstEnd=2 < k1.firstEnd=3)
	}
	hi, idem, _, state := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, nil, {sel}, {sel}, {sel}},
		map[int][]logentry.LSN{0: {1}, 1: {2}},
		map[logentry.LSN]int{1: 0, 2: 1},
		[]logentry.LSN{1, 2},
		map[logentry.LSN]time.Time{1: t0, 2: t0.Add(20 * time.Second)},
		commits,
	)

	cred := func(exp time.Time, gen uint64, role string) history.JWTCredential {
		return history.JWTCredential{
			TokenIssuerID:    opt.Some[uint64](30),
			IssuerGeneration: opt.Some(gen),
			TokenIssuerName:  opt.Some("portal"),
			IssuerClaim:      opt.Some("https://idp.example"),
			Audience:         opt.Some("aud1"),
			Subject:          opt.Some("alice"),
			BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
			TenantClaim:      opt.Some(history.TenantClaimValue{Key: "tid", ID: "t0"}),
			RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{role}}),
			ExpiresAtMicros:  opt.Some(exp.UnixMicro()),
		}
	}
	credWithKid := func(exp time.Time, gen uint64, role, kid string) history.JWTCredential {
		c := cred(exp, gen, role)
		c.KeyID = opt.Some(kid)
		return c
	}

	cases := []struct {
		name    string
		rec     history.ConsumeRecord
		wantInv string
	}{
		{
			name: "crash_truncated_subscribe_intent_clean",
			rec: history.ConsumeRecord{
				Index: 0, At: 2, Kind: history.ConsumeSubscribeIntent, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: cred(t0.Add(time.Hour), 1, "r_cons"),
				SubscribeIntent: &history.SubscribeIntentRecord{Invoked: 2},
			},
		},
		{
			name: "valid_bound_consume",
			rec: history.ConsumeRecord{
				Index: 1, At: 3, Kind: history.ConsumeSubscribed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: cred(t0.Add(time.Hour), 1, "r_cons"),
				Subscribed: &history.SubscribeRecord{Invoked: 2},
			},
		},
		{
			name: "global_target_bound_jwt_TN3",
			rec: history.ConsumeRecord{
				Index: 2, At: 3, Kind: history.ConsumeSubscribed, Consumer: "public.c_glob", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: cred(t0.Add(time.Hour), 1, "r_cons"),
				Subscribed: &history.SubscribeRecord{Invoked: 2},
			},
			wantInv: "TN-3",
		},
		{
			name: "missing_CONSUME_priv_TN3",
			rec: history.ConsumeRecord{
				Index: 3, At: 3, Kind: history.ConsumeSubscribed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_nocons"}, JWTCredential: cred(t0.Add(time.Hour), 1, "r_nocons"),
				Subscribed: &history.SubscribeRecord{Invoked: 2},
			},
			wantInv: "TN-3",
		},
		{
			name: "unauthorized_and_expired_AU1",
			rec: history.ConsumeRecord{
				Index: 4, At: 7, Kind: history.ConsumeSubscribed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_nocons"}, JWTCredential: cred(t0.Add(10*time.Second), 2, "r_nocons"),
				Subscribed: &history.SubscribeRecord{Invoked: 6},
			},
			wantInv: "AU-1",
		},
		{
			name: "expired_by_lowerTime_clamp_only_AU1",
			rec: history.ConsumeRecord{
				Index: 11, At: 7, Kind: history.ConsumeSubscribed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: cred(t0.Add(10*time.Second), 1, "r_cons"),
				Subscribed: &history.SubscribeRecord{Invoked: 6},
			},
			wantInv: "AU-1",
		},
		{
			name: "bumped_issuer_generation_allowed",
			rec: history.ConsumeRecord{
				Index: 5, At: 7, Kind: history.ConsumeSubscribed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: cred(t0.Add(time.Hour), 1, "r_cons"),
				Subscribed: &history.SubscribeRecord{Invoked: 6},
			},
		},
		{
			name: "subscribe_failed_internal_AU1",
			rec: history.ConsumeRecord{
				Index: 6, At: 3, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: cred(t0.Add(time.Hour), 1, "r_cons"),
				SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 2, Code: "internal", Error: "boom"},
			},
			wantInv: "AU-1",
		},
		{
			name: "subscribe_failed_invalid_unauthenticated_AU1",
			rec: history.ConsumeRecord{
				Index: 7, At: 3, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: cred(t0.Add(time.Hour), 1, "r_cons"),
				SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 2, Code: "unauthenticated"},
			},
			wantInv: "AU-1",
		},
		{
			name: "subscribe_failed_invalid_unauthenticated_gen_mismatch_JWKS_CACHE_1",
			rec: history.ConsumeRecord{
				Index: 8, At: 7, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: credWithKid(t0.Add(time.Hour), 1, "r_cons", "k1"),
				SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 6, Code: "unauthenticated"},
			},
			wantInv: "JWKS-CACHE-1",
		},
		{
			name: "subscribe_failed_keys_unavailable_after_fetch_JWKS_CACHE_1",
			rec: history.ConsumeRecord{
				Index: 12, At: 7, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: credWithKid(t0.Add(time.Hour), 2, "r_cons", "k1"),
				SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 6, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
			},
			wantInv: "JWKS-CACHE-1",
		},
		{
			name: "subscribe_failed_keys_unavailable_after_restart_allowed",
			rec: history.ConsumeRecord{
				Index: 16, At: 7, Life: 1, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: credWithKid(t0.Add(time.Hour), 2, "r_cons", "k1"),
				SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 6, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
			},
		},
		{
			name: "subscribe_failed_unauthenticated_kid_firstEnd_eq_invoked_allowed",
			rec: history.ConsumeRecord{
				Index: 17, At: 4, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: credWithKid(t0.Add(time.Hour), 1, "r_cons", "k1"),
				SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 3, Code: "unauthenticated"},
			},
		},
		{
			name: "subscribe_failed_unauthenticated_unknown_kid_allowed",
			rec: history.ConsumeRecord{
				Index: 13, At: 7, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: credWithKid(t0.Add(time.Hour), 2, "r_cons", "k_old"),
				SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 6, Code: "unauthenticated"},
			},
		},
		{
			name: "subscribe_failed_unauthenticated_expired_already_allowed",
			rec: history.ConsumeRecord{
				Index: 14, At: 7, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: credWithKid(t0.Add(-time.Second), 2, "r_cons", "k1"),
				SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 6, Code: "unauthenticated"},
			},
		},
		{
			name: "subscribe_failed_unauthenticated_expired_mid_window_allowed",
			rec: history.ConsumeRecord{
				Index: 15, At: 7, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: credWithKid(t0.Add(10*time.Second), 1, "r_cons", "k1"),
				SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 4, Code: "unauthenticated"},
			},
		},
		{
			name: "subscribe_failed_invalid_permission_denied_AU1",
			rec: history.ConsumeRecord{
				Index: 9, At: 3, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_ten", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: cred(t0.Add(time.Hour), 1, "r_cons"),
				SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 2, Code: "permission_denied"},
			},
			wantInv: "AU-1",
		},
		{
			name: "subscribe_failed_valid_permission_denied_global_target",
			rec: history.ConsumeRecord{
				Index: 10, At: 3, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_glob", OneTenant: "t0",
				RoleNames: []string{"r_cons"}, JWTCredential: cred(t0.Add(time.Hour), 1, "r_cons"),
				SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 2, Code: "permission_denied"},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runHI := hi
			runState := state
			if tc.name == "expired_by_lowerTime_clamp_only_AU1" {
				// Use only snaps[:1] (LSN 1 at t0 < exp=t0+10s) while lower=LSN 2 has LeaderTime=t0+20s >= exp.
				runState.snaps = state.snaps[:1]
				cp := *hi
				cp.LeaderTime = map[logentry.LSN]time.Time{1: t0, 2: t0.Add(20 * time.Second)}
				runHI = &cp
			}
			if tc.name == "subscribe_failed_unauthenticated_expired_mid_window_allowed" {
				// Use only snaps[:1] (LSN 1 at t0 < exp=t0+10s) while upper=LSN 2 has upperTime=t0+20s >= exp.
				runState.snaps = state.snaps[:1]
				runState.issuerEpochs = state.issuerEpochs[:1]
			}
			var cf checkcore.Findings
			checkConsumeAuth(runHI, idem, []history.ConsumeRecord{tc.rec}, runState, &cf)
			vs := cf.Violations()
			if tc.wantInv == "" {
				if len(vs) != 0 {
					t.Fatalf("got unexpected violations %+v, want none", vs)
				}
				return
			}
			if !hasInvariant(vs, tc.wantInv, "") {
				t.Fatalf("got violations %+v, want %s", vs, tc.wantInv)
			}
		})
	}
}

func TestJWTRoleWideningAndClearingTenantBinding(t *testing.T) {
	t0 := time.Unix(2_500_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	urlA := "http://127.0.0.1:8081/jwks.json"
	pubSchema, _ := types.ParseName("schema", "public")
	tblT, _ := types.ParseName("table", "t")
	insSQL := "INSERT INTO public.t (id) VALUES (1)"
	insStmt := mustParseStmt(t, insSQL)
	selStmt := mustParseStmt(t, "SELECT 1")

	t.Run("alter_widens_roles_uses_claimed_roles", func(t *testing.T) {
		muts1 := append(baseJWTCatalogMuts(t, layout),
			logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
			logentry.TablePut{Key: []byte(authRoleKey("r2")), Value: []byte(authRoleVal(t, "r2", false))},
			jwtGrantPut(t, "r2", authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblT)),
			logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "", "", 1))},
		)
		commits := []history.Commit{
			encodeCommit(t, 1, t0, muts1...),
			encodeCommit(t, 2, t0.Add(time.Second),
				logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1", "r2"}, "roles", "", "", 2))},
			),
		}
		// Mint-time RoleNames holds only [r1], while raw ClaimedRoles holds [r1, r2].
		req := &history.Request{
			EntryPoint: history.EntryGRPC,
			RoleNames:  []string{"r1"},
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some[uint64](30),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("portal"),
				IssuerClaim:      opt.Some("https://idp.example"),
				Audience:         opt.Some("aud1"),
				Subject:          opt.Some("alice"),
				RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1", "r2"}}),
				ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
				KeyID:            opt.Some("k1"),
			},
			Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: insSQL}}},
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1
			{ID: 1, Invoked: 2, Ended: 3, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (widened)
			{ID: 2, Invoked: 4, Ended: 5, Request: req, Outcome: history.OK},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, nil, {insStmt}},
			map[int][]logentry.LSN{0: {1}, 1: {2}}, map[logentry.LSN]int{1: 0, 2: 1},
			[]logentry.LSN{1, 2}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)}, commits,
		)
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		if len(f.Violations()) != 0 {
			t.Fatalf("widened role claimed in JWT produced violations %+v, want none", f.Violations())
		}
	})

	t.Run("alter_clears_tenant_binding_allows_omitted_tenant_and_catches_pre_alter_mismatch", func(t *testing.T) {
		muts1 := append(baseJWTCatalogMuts(t, layout),
			logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
			logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "public.h_tenant", "tid", 1))},
		)
		commits := []history.Commit{
			encodeCommit(t, 1, t0, muts1...),
			encodeCommit(t, 2, t0.Add(time.Second),
				logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "", "", 2))},
			),
		}
		makeReq := func(tn opt.Val[string]) *history.Request {
			return &history.Request{
				EntryPoint: history.EntryGRPC,
				Tenant:     tn,
				RoleNames:  []string{"r1"},
				JWTCredential: history.JWTCredential{
					TokenIssuerID:    opt.Some[uint64](30),
					IssuerGeneration: opt.Some[uint64](1),
					TokenIssuerName:  opt.Some("portal"),
					IssuerClaim:      opt.Some("https://idp.example"),
					Audience:         opt.Some("aud1"),
					Subject:          opt.Some("alice"),
					BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
					TenantClaim:      opt.Some(history.TenantClaimValue{Key: "tid", ID: "t0"}),
					RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}}),
					ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
					KeyID:            opt.Some("k1"),
				},
				Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
			}
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1 (bound)
			// op 1: mismatched tenant BEFORE ALTER -> TN-3.
			{ID: 1, Invoked: 2, Ended: 3, Request: makeReq(opt.Some("t1")), Outcome: history.OK},
			{ID: 2, Invoked: 4, Ended: 5, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (unbound)
			// op 3: omitted tenant AFTER ALTER clears tenant binding -> 0 violations!
			{ID: 3, Invoked: 6, Ended: 7, Request: makeReq(opt.None[string]()), Outcome: history.OK},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {selStmt}, nil, {selStmt}},
			map[int][]logentry.LSN{0: {1}, 2: {2}}, map[logentry.LSN]int{1: 0, 2: 2},
			[]logentry.LSN{1, 2}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)}, commits,
		)
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		vs := f.Violations()
		if !hasInvariant(vs, "TN-3", "operation 1") {
			t.Fatalf("missing TN-3 on pre-ALTER mismatched tenant op 1 in %+v", vs)
		}
		if hasInvariant(vs, "TN-3", "operation 3") || hasInvariant(vs, "AU-1", "operation 3") {
			t.Fatalf("unexpected violation on post-ALTER unbound op 3 in %+v", vs)
		}
	})
}

func TestJWTSubjectPinTenantBindingExpiryAndUnknownCommit(t *testing.T) {
	t0 := time.Unix(2_600_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	urlA := "http://127.0.0.1:8081/jwks.json"
	sel := mustParseStmt(t, "SELECT 1")

	t.Run("subject_pin_enforced", func(t *testing.T) {
		muts := append(baseJWTCatalogMuts(t, layout),
			logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
			logentry.TablePut{Key: catalog.IssuerKey(40), Value: []byte(authIssuerVal(t, "pinned", "https://idp.example", urlA, "aud1", "svc-a", []string{"r1"}, "roles", "", "", 1))},
		)
		reqSub := func(sub string, kid opt.Val[string]) *history.Request {
			return &history.Request{
				EntryPoint: history.EntryGRPC,
				RoleNames:  []string{"r1"},
				JWTCredential: history.JWTCredential{
					TokenIssuerID:    opt.Some[uint64](40),
					IssuerGeneration: opt.Some[uint64](1),
					TokenIssuerName:  opt.Some("pinned"),
					IssuerClaim:      opt.Some("https://idp.example"),
					Audience:         opt.Some("aud1"),
					Subject:          opt.Some(sub),
					RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}}),
					ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
					KeyID:            kid,
				},
				Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
			}
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
			{ID: 1, Invoked: 2, Ended: 3, Request: reqSub("svc-b", opt.Some("k1")), Outcome: history.OK},
			{ID: 2, Invoked: 4, Ended: 5, Request: reqSub("svc-b", opt.None[string]()), Outcome: history.Fail, Code: "unauthenticated"},
			{ID: 3, Invoked: 6, Ended: 7, Request: reqSub("svc-a", opt.Some("k1")), Outcome: history.OK},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}, {sel}, {sel}},
			map[int][]logentry.LSN{0: {1}}, map[logentry.LSN]int{1: 0}, []logentry.LSN{1}, map[logentry.LSN]time.Time{1: t0},
			[]history.Commit{encodeCommit(t, 1, t0, muts...)},
		)
		var f checkcore.Findings
		denials := authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		vs := f.Violations()
		if len(vs) != 1 || vs[0].Invariant != "AU-1" || !strings.Contains(vs[0].Message, "operation 1") {
			t.Fatalf("violations = %+v, want single AU-1 on op 1", vs)
		}
		if denials[2].Basis != checkcore.DenialBasisTokenNotLive {
			t.Fatalf("denials[2].Basis = %v, want DenialBasisTokenNotLive", denials[2].Basis)
		}
	})

	t.Run("tenant_binding_enforced", func(t *testing.T) {
		intTTID := catalog.ObjectID(layout.Base() + 2)
		intTTDesc, _ := catalog.EncodeDescriptor(&catalog.NominalType{ID: intTTID, Base: types.Of(types.Int64), IsTenant: true})
		intTTTarget, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindType, ID: intTTID})
		muts := append(baseJWTCatalogMuts(t, layout),
			logentry.TablePut{Key: catalog.DescriptorKey(intTTID), Value: intTTDesc},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "h_acct"), Value: intTTTarget},
			logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
			logentry.TablePut{Key: catalog.IssuerKey(41), Value: []byte(authIssuerVal(t, "bound_str", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "public.h_tenant", "tid", 1))},
			logentry.TablePut{Key: catalog.IssuerKey(42), Value: []byte(authIssuerVal(t, "bound_int", "https://idp2.example", urlA, "aud1", "", []string{"r1"}, "roles", "public.h_acct", "tid", 1))},
		)
		makeReq := func(id uint64, name, iss string, bt opt.Val[history.TenantRef], tc opt.Val[history.TenantClaimValue]) *history.Request {
			return &history.Request{
				EntryPoint: history.EntryGRPC,
				Tenant:     opt.Some("t0"),
				RoleNames:  []string{"r1"},
				JWTCredential: history.JWTCredential{
					TokenIssuerID:    opt.Some(id),
					IssuerGeneration: opt.Some[uint64](1),
					TokenIssuerName:  opt.Some(name),
					IssuerClaim:      opt.Some(iss),
					Audience:         opt.Some("aud1"),
					Subject:          opt.Some("alice"),
					BoundTenant:      bt,
					TenantClaim:      tc,
					RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}}),
					ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
					KeyID:            opt.Some("k1"),
				},
				Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
			}
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
			// op 1: missing TenantClaim even though mint-time BoundTenant is set (no fallback).
			{ID: 1, Invoked: 2, Ended: 3, Request: makeReq(41, "bound_str", "https://idp.example", opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}), opt.None[history.TenantClaimValue]()), Outcome: history.OK},
			// op 2: unparseable TenantClaim for INT64 tenant type.
			{ID: 2, Invoked: 4, Ended: 5, Request: makeReq(42, "bound_int", "https://idp2.example", opt.None[history.TenantRef](), opt.Some(history.TenantClaimValue{Key: "tid", ID: "not-an-int"})), Outcome: history.OK},
			// op 3: missing both TenantClaim and BoundTenant on bound issuer.
			{ID: 3, Invoked: 6, Ended: 7, Request: makeReq(41, "bound_str", "https://idp.example", opt.None[history.TenantRef](), opt.None[history.TenantClaimValue]()), Outcome: history.OK},
			// op 4: TenantClaim ID ("t1") governs over mint-time BoundTenant ("t0"): request targeting t0 violates TN-3.
			{ID: 4, Invoked: 8, Ended: 9, Request: makeReq(41, "bound_str", "https://idp.example", opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}), opt.Some(history.TenantClaimValue{Key: "tid", ID: "t1"})), Outcome: history.OK},
			// op 5: TenantClaim ID ("t1") governs over mint-time BoundTenant ("t0"): request targeting t1 succeeds with 0 violations.
			{ID: 5, Invoked: 10, Ended: 11, Outcome: history.OK, Request: &history.Request{
				EntryPoint: history.EntryGRPC,
				Tenant:     opt.Some("t1"),
				RoleNames:  []string{"r1"},
				JWTCredential: history.JWTCredential{
					TokenIssuerID:    opt.Some[uint64](41),
					IssuerGeneration: opt.Some[uint64](1),
					TokenIssuerName:  opt.Some("bound_str"),
					IssuerClaim:      opt.Some("https://idp.example"),
					Audience:         opt.Some("aud1"),
					Subject:          opt.Some("alice"),
					BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
					TenantClaim:      opt.Some(history.TenantClaimValue{Key: "tid", ID: "t1"}),
					RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}}),
					ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
					KeyID:            opt.Some("k1"),
				},
				Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
			}},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}, {sel}, {sel}, {sel}, {sel}},
			map[int][]logentry.LSN{0: {1}}, map[logentry.LSN]int{1: 0}, []logentry.LSN{1}, map[logentry.LSN]time.Time{1: t0},
			[]history.Commit{encodeCommit(t, 1, t0, muts...)},
		)
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		vs := f.Violations()
		for _, sub := range []string{"operation 1", "operation 2", "operation 3"} {
			if !hasInvariant(vs, "AU-1", sub) {
				t.Errorf("missing AU-1 for %s in %+v", sub, vs)
			}
		}
		if !hasInvariant(vs, "TN-3", "operation 4") {
			t.Errorf("missing TN-3 for operation 4 (TenantClaim governs over BoundTenant) in %+v", vs)
		}
		if hasInvariant(vs, "TN-3", "operation 5") || hasInvariant(vs, "AU-1", "operation 5") {
			t.Errorf("unexpected violation for operation 5 in %+v", vs)
		}
	})

	t.Run("unary_lowerTime_clamp_expiry", func(t *testing.T) {
		muts := append(baseJWTCatalogMuts(t, layout),
			logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
			logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "", "", 1))},
		)
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1 auth commit at t0
			{ID: 1, Invoked: 2, Ended: 3, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 non-auth commit at t0+20s
			{
				ID: 2, Invoked: 4, Ended: 5, Outcome: history.OK,
				Request: &history.Request{
					EntryPoint: history.EntryGRPC,
					RoleNames:  []string{"r1"},
					JWTCredential: history.JWTCredential{
						TokenIssuerID:    opt.Some[uint64](30),
						IssuerGeneration: opt.Some[uint64](1),
						TokenIssuerName:  opt.Some("portal"),
						IssuerClaim:      opt.Some("https://idp.example"),
						Audience:         opt.Some("aud1"),
						Subject:          opt.Some("alice"),
						RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}}),
						ExpiresAtMicros:  opt.Some(t0.Add(10 * time.Second).UnixMicro()),
						KeyID:            opt.Some("k1"),
					},
					Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
				},
			},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, nil, {sel}},
			map[int][]logentry.LSN{0: {1}, 1: {2}}, map[logentry.LSN]int{1: 0, 2: 1},
			[]logentry.LSN{1, 2}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(20 * time.Second)},
			[]history.Commit{encodeCommit(t, 1, t0, muts...)},
		)
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		if vs := f.Violations(); !hasInvariant(vs, "AU-1", "expired") {
			t.Fatalf("violations = %+v, want AU-1 expired via lowerTime clamp", vs)
		}
	})

	t.Run("observeJWTOp_unknown_committed", func(t *testing.T) {
		muts := append(baseJWTCatalogMuts(t, layout),
			logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
			logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "", "", 1))},
		)
		commits := []history.Commit{
			encodeCommit(t, 1, t0, muts...),
			encodeCommit(t, 2, t0.Add(5*time.Second), logentry.TableDelete{Key: catalog.IssuerKey(30)}),
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
			{
				ID: 1, Invoked: 2, Ended: -1, Outcome: history.Unknown,
				Request: &history.Request{
					EntryPoint: history.EntryGRPC,
					RoleNames:  []string{"r1"},
					JWTCredential: history.JWTCredential{
						TokenIssuerID:    opt.Some[uint64](30),
						IssuerGeneration: opt.Some[uint64](1),
						TokenIssuerName:  opt.Some("portal"),
						IssuerClaim:      opt.Some("https://idp.example"),
						Audience:         opt.Some("aud1"),
						Subject:          opt.Some("alice"),
						RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}}),
						ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
						KeyID:            opt.Some("k1"),
					},
					Body: history.ExecuteTxRequest{},
				},
			},
			{ID: 2, Invoked: 3, Ended: 4, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
		}
		hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}, nil},
			map[int][]logentry.LSN{0: {1}, 1: {3}, 2: {2}}, map[logentry.LSN]int{1: 0, 2: 2, 3: 1},
			[]logentry.LSN{1, 2, 3}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(5 * time.Second), 3: t0.Add(6 * time.Second)},
			commits,
		)
		if !hi.AuthObs[1].TokenLive {
			t.Fatalf("op 1 (Unknown + committed concurrent with DROP TOKEN ISSUER) TokenLive = false, want true: %+v", hi.AuthObs[1])
		}
		var f checkcore.Findings
		authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations: %+v", f.Violations())
		}
	})

	t.Run("bound_tenant_uuid_case_folding", func(t *testing.T) {
		uuidBound := history.TenantRef{Type: "public.h_dev", ID: "019512ef-0000-7000-8000-00000000000a"}
		if !checkcore.BoundTenantMatches(layout, uuidBound, opt.Some("h_dev/019512EF-0000-7000-8000-00000000000A")) {
			t.Fatal("BoundTenantMatches rejected uppercase UUID matching lowercase bound")
		}
		if checkcore.BoundTenantMatches(layout, uuidBound, opt.Some("h_dev/019512EF-0000-7000-8000-00000000000B")) {
			t.Fatal("BoundTenantMatches accepted differing UUID")
		}
		strBound := history.TenantRef{Type: "public.h_tenant", ID: "ws-a"}
		if checkcore.BoundTenantMatches(layout, strBound, opt.Some("WS-A")) {
			t.Fatal("BoundTenantMatches folded case on STRING tenant type")
		}
	})
}

func TestJWTKeyedClaimsNoMintTimeFallback(t *testing.T) {
	t0 := time.Unix(2_700_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	urlA := "http://127.0.0.1:8081/jwks.json"
	sel := mustParseStmt(t, "SELECT 1")

	makeReq := func(iss, aud string, bt opt.Val[history.TenantRef], tc opt.Val[history.TenantClaimValue], rc opt.Val[history.RoleClaimValue]) *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			Tenant:     opt.Some("t0"),
			RoleNames:  []string{"r1"},
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some[uint64](30),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("portal"),
				IssuerClaim:      opt.Some(iss),
				Audience:         opt.Some(aud),
				Subject:          opt.Some("alice"),
				BoundTenant:      bt,
				TenantClaim:      tc,
				RoleClaim:        rc,
				ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
				KeyID:            opt.Some("k1"),
			},
			Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
		}
	}
	baseMuts := func(roleClaim, tenantType, tenantClaim string) []logentry.Mutation {
		return append(baseJWTCatalogMuts(t, layout),
			logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
			logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, roleClaim, tenantType, tenantClaim, 1))},
		)
	}
	cases := []struct {
		name     string
		commits  []history.Commit
		staleReq *history.Request
		freshReq *history.Request
	}{
		{
			name: "alter_null_to_role_claim",
			commits: []history.Commit{
				encodeCommit(t, 1, t0, baseMuts("", "", "")...),
				encodeCommit(t, 2, t0.Add(time.Second),
					logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "", "", 2))},
				),
			},
			staleReq: makeReq("https://idp.example", "aud1", opt.None[history.TenantRef](), opt.None[history.TenantClaimValue](), opt.None[history.RoleClaimValue]()),
			freshReq: makeReq("https://idp.example", "aud1", opt.None[history.TenantRef](), opt.None[history.TenantClaimValue](), opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}})),
		},
		{
			name: "role_claim_rename",
			commits: []history.Commit{
				encodeCommit(t, 1, t0, baseMuts("roles", "", "")...),
				encodeCommit(t, 2, t0.Add(time.Second),
					logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "osmia_roles", "", "", 2))},
				),
			},
			staleReq: makeReq("https://idp.example", "aud1", opt.None[history.TenantRef](), opt.None[history.TenantClaimValue](), opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}})),
			freshReq: makeReq("https://idp.example", "aud1", opt.None[history.TenantRef](), opt.None[history.TenantClaimValue](), opt.Some(history.RoleClaimValue{Key: "osmia_roles", Values: []string{"r1"}})),
		},
		{
			name: "tenant_claim_rename",
			commits: []history.Commit{
				encodeCommit(t, 1, t0, baseMuts("roles", "public.h_tenant", "tid")...),
				encodeCommit(t, 2, t0.Add(time.Second),
					logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "public.h_tenant", "tenant_id", 2))},
				),
			},
			staleReq: makeReq("https://idp.example", "aud1", opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}), opt.Some(history.TenantClaimValue{Key: "tid", ID: "t0"}), opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}})),
			freshReq: makeReq("https://idp.example", "aud1", opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}), opt.Some(history.TenantClaimValue{Key: "tenant_id", ID: "t0"}), opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}})),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ops := []history.Op{
				{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1
				{ID: 1, Invoked: 2, Ended: 3, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (altered)
				// Another JWT with the same kid succeeds before and after the stale JWTs.
				{ID: 2, Invoked: 4, Ended: 5, Request: tc.freshReq, Outcome: history.OK},
				{ID: 3, Invoked: 6, Ended: 7, Request: tc.staleReq, Outcome: history.OK},
				{ID: 4, Invoked: 8, Ended: 9, Request: tc.staleReq, Outcome: history.Fail, Code: "unauthenticated"},
				{ID: 5, Invoked: 10, Ended: 11, Request: tc.freshReq, Outcome: history.OK},
			}
			hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops,
				[][]syntax.Statement{nil, nil, {sel}, {sel}, {sel}, {sel}},
				map[int][]logentry.LSN{0: {1}, 1: {2}},
				map[logentry.LSN]int{1: 0, 2: 1},
				[]logentry.LSN{1, 2},
				map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
				tc.commits,
			)
			var f checkcore.Findings
			denials := authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
			vs := f.Violations()
			if len(vs) != 1 || vs[0].Invariant != "AU-1" || !strings.Contains(vs[0].Message, "operation 3") {
				t.Fatalf("violations = %+v, want single AU-1 on operation 3", vs)
			}
			if denials[4].Basis != checkcore.DenialBasisTokenNotLive {
				t.Fatalf("denials[4].Basis = %v, want DenialBasisTokenNotLive", denials[4].Basis)
			}
		})
	}
}

func TestJWTLiveIssuerResolutionByClaims(t *testing.T) {
	t0 := time.Unix(2_750_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	urlA := "http://127.0.0.1:8081/jwks.json"
	sel := mustParseStmt(t, "SELECT 1")

	makeReq := func(iss, aud, sub string) *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			RoleNames:  []string{"r1"},
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some[uint64](999),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("ignored"),
				IssuerClaim:      opt.Some(iss),
				Audience:         opt.Some(aud),
				Subject:          opt.Some(sub),
				RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}}),
				ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
				KeyID:            opt.Some("k1"),
			},
			Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
		}
	}

	muts := append(baseJWTCatalogMuts(t, layout),
		logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
		// Two pinned issuers sharing (iss1, aud1) with distinct subjects.
		logentry.TablePut{Key: catalog.IssuerKey(50), Value: []byte(authIssuerVal(t, "pin_a", "https://idp1.example", urlA, "aud1", "svc-a", []string{"r1"}, "roles", "", "", 1))},
		logentry.TablePut{Key: catalog.IssuerKey(51), Value: []byte(authIssuerVal(t, "pin_b", "https://idp1.example", urlA, "aud1", "svc-b", []string{"r1"}, "roles", "", "", 1))},
		// Pinned + unpinned sharing (iss2, aud1): svc-a is ambiguous, svc-b matches unpinned uniquely.
		logentry.TablePut{Key: catalog.IssuerKey(52), Value: []byte(authIssuerVal(t, "mix_pin", "https://idp2.example", urlA, "aud1", "svc-a", []string{"r1"}, "roles", "", "", 1))},
		logentry.TablePut{Key: catalog.IssuerKey(53), Value: []byte(authIssuerVal(t, "mix_unpin", "https://idp2.example", urlA, "aud1", "", []string{"r1"}, "roles", "", "", 1))},
		// Two unpinned issuers sharing iss3 with distinct audiences.
		logentry.TablePut{Key: catalog.IssuerKey(54), Value: []byte(authIssuerVal(t, "aud_a", "https://idp3.example", urlA, "aud-a", "", []string{"r1"}, "roles", "", "", 1))},
		logentry.TablePut{Key: catalog.IssuerKey(55), Value: []byte(authIssuerVal(t, "aud_b", "https://idp3.example", urlA, "aud-b", "", []string{"r1"}, "roles", "", "", 1))},
	)
	ops := []history.Op{
		{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
		{ID: 1, Invoked: 2, Ended: 3, Request: makeReq("https://idp1.example", "aud1", "svc-a"), Outcome: history.OK},
		{ID: 2, Invoked: 4, Ended: 5, Request: makeReq("https://idp1.example", "aud1", "svc-b"), Outcome: history.OK},
		{ID: 3, Invoked: 6, Ended: 7, Request: makeReq("https://idp1.example", "aud1", "svc-c"), Outcome: history.OK},
		{ID: 4, Invoked: 8, Ended: 9, Request: makeReq("https://idp1.example", "aud1", "svc-c"), Outcome: history.Fail, Code: "unauthenticated"},
		{ID: 5, Invoked: 10, Ended: 11, Request: makeReq("https://idp2.example", "aud1", "svc-a"), Outcome: history.OK},
		{ID: 6, Invoked: 12, Ended: 13, Request: makeReq("https://idp2.example", "aud1", "svc-a"), Outcome: history.Fail, Code: "unauthenticated"},
		{ID: 7, Invoked: 14, Ended: 15, Request: makeReq("https://idp2.example", "aud1", "svc-b"), Outcome: history.OK},
		{ID: 8, Invoked: 16, Ended: 17, Request: makeReq("https://idp3.example", "aud-a", "alice"), Outcome: history.OK},
	}
	hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops,
		[][]syntax.Statement{nil, {sel}, {sel}, {sel}, {sel}, {sel}, {sel}, {sel}, {sel}},
		map[int][]logentry.LSN{0: {1}}, map[logentry.LSN]int{1: 0}, []logentry.LSN{1}, map[logentry.LSN]time.Time{1: t0},
		[]history.Commit{encodeCommit(t, 1, t0, muts...)},
	)
	var f checkcore.Findings
	denials := authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
	vs := f.Violations()
	if !hasInvariant(vs, "AU-1", "operation 3") || !hasInvariant(vs, "AU-1", "operation 5") || len(vs) != 2 {
		t.Fatalf("violations = %+v, want AU-1 on ops 3 and 5 only", vs)
	}
	if denials[4].Basis != checkcore.DenialBasisTokenNotLive || denials[6].Basis != checkcore.DenialBasisTokenNotLive {
		t.Fatalf("denials[4]=%v denials[6]=%v, want DenialBasisTokenNotLive", denials[4].Basis, denials[6].Basis)
	}
	if got := hi.AuthObs[1].Credential.IssuerID; got != opt.Some(ids.ObjectID(50)) {
		t.Errorf("op 1 resolved IssuerID = %v, want 50", got)
	}
	if got := hi.AuthObs[2].Credential.IssuerID; got != opt.Some(ids.ObjectID(51)) {
		t.Errorf("op 2 resolved IssuerID = %v, want 51", got)
	}
	if got := hi.AuthObs[7].Credential.IssuerID; got != opt.Some(ids.ObjectID(53)) {
		t.Errorf("op 7 resolved IssuerID = %v, want 53", got)
	}
	if got := hi.AuthObs[8].Credential.IssuerID; got != opt.Some(ids.ObjectID(54)) {
		t.Errorf("op 8 resolved IssuerID = %v, want 54", got)
	}
}

func TestJWTClearedTenantBindingAndWidenedRoles(t *testing.T) {
	t0 := time.Unix(2_800_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	ttID := layout.Base()
	urlA := "http://127.0.0.1:8081/jwks.json"
	pubSchema, _ := types.ParseName("schema", "public")
	ttName, _ := types.ParseName("type", "h_tenant")
	tblParent, _ := types.ParseName("table", "parent")
	tblChild, _ := types.ParseName("table", "child")
	cTenName, _ := types.ParseName("consumer", "c_ten")
	sel := mustParseStmt(t, "SELECT 1")
	sysIssStmt := mustParseStmt(t, "SELECT * FROM system.token_issuers")
	sysCrossStmt := mustParseStmt(t, "CROSS TENANT SELECT * FROM system.table_tenants")
	linkSQL := "SELECT c.p.id FROM public.child AS c"
	linkStmt := mustParseStmt(t, linkSQL)

	policy := catalog.DeliveryPolicy{AckWait: catalog.ConsumerAckWaitMinMicros, MaxDeliver: 1, MaxDefer: 1, RetryDelayMin: catalog.ConsumerRetryDelayMinMicros, RetryDelayMax: catalog.ConsumerRetryDelayMinMicros}
	stTenDesc, _ := catalog.EncodeDescriptor(&catalog.Stream{ID: 60, OnFull: catalog.OnFullReject, Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{{ID: 1, Name: "tn", Type: types.NominalOf(types.NominalTarget{ID: catalog.ObjectID(ttID), Schema: "public", Name: "h_tenant", IsTenant: true}, types.Of(types.String))}}, MaxColumnID: 1, TenantColumn: 1, TenantType: ttID}}})
	stTenName, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindStream, ID: 60})
	cTenDesc, _ := catalog.EncodeDescriptor(&catalog.Consumer{ID: 61, Stream: 60, StreamSchema: "public", StreamName: "s_ten", Start: catalog.StartEarliest{}, DeliveryPolicy: policy, TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](1)}})
	cTenTarget, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindConsumer, ID: 61})

	muts1 := append(baseJWTCatalogMuts(t, layout),
		logentry.TablePut{Key: catalog.DescriptorKey(60), Value: stTenDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "s_ten"), Value: stTenName},
		logentry.TablePut{Key: catalog.DescriptorKey(61), Value: cTenDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "c_ten"), Value: cTenTarget},
		logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
		logentry.TablePut{Key: []byte(authRoleKey("r_any")), Value: []byte(authRoleVal(t, "r_any", false))},
		logentry.TablePut{Key: []byte(authRoleKey("r_link")), Value: []byte(authRoleVal(t, "r_link", false))},
		jwtGrantPut(t, "r_any", authz.PrivAnyTenant, catalog.TenantTypeGrantTarget(pubSchema, ttName)),
		jwtGrantPut(t, "r_any", authz.PrivConsume, catalog.ConsumerGrantTarget(pubSchema, cTenName)),
		jwtGrantPut(t, "r1", authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblChild)),
		jwtGrantPut(t, "r_link", authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblChild)),
		jwtGrantPut(t, "r_link", authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblParent)),
		logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "bound_clear", "https://idp-b.example", urlA, "aud1", "", []string{"admin", "r_any"}, "roles", "public.h_tenant", "tid", 1))},
		logentry.TablePut{Key: catalog.IssuerKey(31), Value: []byte(authIssuerVal(t, "widen", "https://idp-w.example", urlA, "aud1", "", []string{"r1"}, "roles", "", "", 1))},
	)
	// Commit 2 clears tenant binding on issuer 30 and widens roles on issuer 31 to include monitor and r_link.
	commits := []history.Commit{
		encodeCommit(t, 1, t0, muts1...),
		encodeCommit(t, 2, t0.Add(time.Second),
			logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "bound_clear", "https://idp-b.example", urlA, "aud1", "", []string{"admin", "r_any"}, "roles", "", "", 2))},
			logentry.TablePut{Key: catalog.IssuerKey(31), Value: []byte(authIssuerVal(t, "widen", "https://idp-w.example", urlA, "aud1", "", []string{"monitor", "r1", "r_link"}, "roles", "", "", 2))},
		),
	}

	clearedReq := func(tn opt.Val[string], role string, sql string) *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			Tenant:     tn,
			RoleNames:  []string{role},
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some[uint64](30),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("bound_clear"),
				IssuerClaim:      opt.Some("https://idp-b.example"),
				Audience:         opt.Some("aud1"),
				Subject:          opt.Some("alice"),
				BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
				TenantClaim:      opt.Some(history.TenantClaimValue{Key: "tid", ID: "t0"}),
				RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{role}}),
				ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
				KeyID:            opt.Some("k1"),
			},
			Body: history.QueryRequest{Step: history.Step{SQL: sql}},
		}
	}
	widenReq := func(mintRoles, claimedRoles []string, sql string) *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			RoleNames:  mintRoles,
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some[uint64](31),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("widen"),
				IssuerClaim:      opt.Some("https://idp-w.example"),
				Audience:         opt.Some("aud1"),
				Subject:          opt.Some("alice"),
				RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: claimedRoles}),
				ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
				KeyID:            opt.Some("k1"),
			},
			Body: history.QueryRequest{Step: history.Step{SQL: sql}},
		}
	}

	ops := []history.Op{
		{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1
		{ID: 1, Invoked: 2, Ended: 3, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2
		// op 2: unary permission_denied on foreign tenant t1 after clearing binding for non-admin r_any reports AU-1.
		{ID: 2, Invoked: 4, Ended: 5, Request: clearedReq(opt.Some("t1"), "r_any", "SELECT 1"), Outcome: history.Fail, Code: "permission_denied"},
		// op 3: admitted Mode-2 system.token_issuers read after clearing binding succeeds cleanly.
		{ID: 3, Invoked: 6, Ended: 7, Request: clearedReq(opt.None[string](), "admin", "SELECT * FROM system.token_issuers"), Outcome: history.OK},
		// op 4: admitted CROSS TENANT system.table_tenants with widened monitor role succeeds cleanly.
		{ID: 4, Invoked: 8, Ended: 9, Request: widenReq([]string{"r1"}, []string{"r1", "monitor"}, "CROSS TENANT SELECT * FROM system.table_tenants"), Outcome: history.OK},
		// op 5: LINK SELECT with widened r_link present in RoleClaim (absent from mint-time RoleNames) is allowed.
		{ID: 5, Invoked: 10, Ended: 11, Request: widenReq([]string{"r1"}, []string{"r1", "r_link"}, linkSQL), Outcome: history.OK},
		// op 6: LINK SELECT with mint-time RoleNames=["r_link"] but RoleClaim=["r1"] is denied.
		{ID: 6, Invoked: 12, Ended: 13, Request: widenReq([]string{"r_link"}, []string{"r1"}, linkSQL), Outcome: history.OK},
	}
	hi, idem, opAllows, state := buildTestAuthObs(t, layout, ops,
		[][]syntax.Statement{nil, nil, {sel}, {sysIssStmt}, {sysCrossStmt}, {linkStmt}, {linkStmt}},
		map[int][]logentry.LSN{0: {1}, 1: {2}}, map[logentry.LSN]int{1: 0, 2: 1},
		[]logentry.LSN{1, 2}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
		commits,
	)
	var f checkcore.Findings
	authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
	vs := f.Violations()
	if !hasInvariant(vs, "AU-1", "operation 2") {
		t.Fatalf("missing AU-1 on op 2 (cleared tenant binding unary permission_denied) in %+v", vs)
	}
	for _, forbidden := range []string{"operation 3", "operation 4", "operation 5"} {
		if hasInvariant(vs, "TN-3", forbidden) || hasInvariant(vs, "AU-1", forbidden) {
			t.Errorf("unexpected violation on %s in %+v", forbidden, vs)
		}
	}
	parentReq := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(pubSchema, tblParent)}
	if !opAllows(5, nil, parentReq) {
		t.Errorf("opAllows(op 5, widened r_link in RoleClaim) = false, want true")
	}
	if opAllows(6, nil, parentReq) {
		t.Errorf("opAllows(op 6, mint-time r_link absent from RoleClaim) = true, want false")
	}

	// Cleared tenant binding applies to ConsumeSubscribed (allowed) and ConsumeSubscribeFailed permission_denied (AU-1).
	clearedCred := clearedReq(opt.Some("t1"), "r_any", "SELECT 1").JWTCredential
	consumes := []history.ConsumeRecord{
		{
			Index: 0, At: 5, Kind: history.ConsumeSubscribed, Consumer: "public.c_ten", OneTenant: "t1",
			RoleNames: []string{"r_any"}, JWTCredential: clearedCred,
			Subscribed: &history.SubscribeRecord{Invoked: 4},
		},
		{
			Index: 1, At: 5, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_ten", OneTenant: "t1",
			RoleNames: []string{"r_any"}, JWTCredential: clearedCred,
			SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 4, Code: "permission_denied"},
		},
	}
	var cf checkcore.Findings
	checkConsumeAuth(hi, idem, consumes, state, &cf)
	cvs := cf.Violations()
	if hasInvariant(cvs, "TN-3", "consume 0") || hasInvariant(cvs, "AU-1", "consume 0") {
		t.Errorf("unexpected violation on consume 0 (cleared binding ConsumeSubscribed) in %+v", cvs)
	}
	if !hasInvariant(cvs, "AU-1", "consume 1") {
		t.Errorf("missing AU-1 on consume 1 (cleared binding ConsumeSubscribeFailed permission_denied) in %+v", cvs)
	}
}

func TestJWTUnresolvedIssuerForeignTenantPermDeniedReportsAU1(t *testing.T) {
	t0 := time.Unix(2_900_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	urlA := "http://127.0.0.1:8081/jwks.json"
	sel := mustParseStmt(t, "SELECT 1")

	cases := []struct {
		name    string
		commit2 logentry.Mutation
	}{
		{
			name:    "issuer_dropped",
			commit2: logentry.TableDelete{Key: catalog.IssuerKey(30)},
		},
		{
			name:    "audience_changed",
			commit2: logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud2", "", []string{"r1"}, "roles", "public.h_tenant", "tid", 2))},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			muts1 := append(baseJWTCatalogMuts(t, layout),
				logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
				logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "public.h_tenant", "tid", 1))},
			)
			commits := []history.Commit{
				encodeCommit(t, 1, t0, muts1...),
				encodeCommit(t, 2, t0.Add(time.Second), tc.commit2),
			}
			req := &history.Request{
				EntryPoint: history.EntryGRPC,
				Tenant:     opt.Some("t1"),
				RoleNames:  []string{"r1"},
				JWTCredential: history.JWTCredential{
					TokenIssuerID:    opt.Some[uint64](30),
					IssuerGeneration: opt.Some[uint64](1),
					TokenIssuerName:  opt.Some("portal"),
					IssuerClaim:      opt.Some("https://idp.example"),
					Audience:         opt.Some("aud1"),
					Subject:          opt.Some("alice"),
					BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
					TenantClaim:      opt.Some(history.TenantClaimValue{Key: "tid", ID: "t0"}),
					RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}}),
					ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
					KeyID:            opt.Some("k1"),
				},
				Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
			}
			ops := []history.Op{
				{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1
				{ID: 1, Invoked: 2, Ended: 3, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2
				{ID: 2, Invoked: 4, Ended: 5, Request: req, Outcome: history.Fail, Code: "permission_denied"},
			}
			hi, idem, opAllows, _ := buildTestAuthObs(t, layout, ops,
				[][]syntax.Statement{nil, nil, {sel}},
				map[int][]logentry.LSN{0: {1}, 1: {2}}, map[logentry.LSN]int{1: 0, 2: 1},
				[]logentry.LSN{1, 2}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
				commits,
			)
			obs := hi.AuthObs[2]
			if obs.TokenLive {
				t.Fatalf("op 2 TokenLive = true, want false")
			}
			if obs.Credential.BoundTenant.IsSome() {
				t.Fatalf("op 2 Credential.BoundTenant = %+v, want none when live issuer is unresolved", obs.Credential.BoundTenant)
			}
			var f checkcore.Findings
			denials := authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
			if !hasInvariant(f.Violations(), "AU-1", "operation 2") {
				t.Fatalf("violations = %+v, want AU-1 on operation 2", f.Violations())
			}
			if d, has := denials[2]; has {
				t.Fatalf("denials[2] = %+v, want no denial recorded for unresolved issuer PERMISSION_DENIED", d)
			}
		})
	}
}

func TestConsumeISSUERKeysUnavailableWindowAndTiming(t *testing.T) {
	t0 := time.Unix(2_950_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	urlA := "http://127.0.0.1:8081/jwks.json"
	urlB := "http://127.0.0.1:8082/jwks.json"
	sel := mustParseStmt(t, "SELECT 1")

	makeCred := func(aud string, kid string) history.JWTCredential {
		return history.JWTCredential{
			TokenIssuerID:    opt.Some[uint64](30),
			IssuerGeneration: opt.Some[uint64](1),
			TokenIssuerName:  opt.Some("portal"),
			IssuerClaim:      opt.Some("https://idp.example"),
			Audience:         opt.Some(aud),
			Subject:          opt.Some("alice"),
			RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}}),
			ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
			KeyID:            opt.Some(kid),
		}
	}
	makeReq := func(aud, kid string) *history.Request {
		return &history.Request{
			EntryPoint:    history.EntryGRPC,
			Life:          0,
			RoleNames:     []string{"r1"},
			JWTCredential: makeCred(aud, kid),
			Body:          history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
		}
	}
	baseMuts := append(baseJWTCatalogMuts(t, layout),
		logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
		logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "", "", 1))},
	)

	t.Run("in_window_jwks_url_change_clean", func(t *testing.T) {
		commits := []history.Commit{
			encodeCommit(t, 1, t0, baseMuts...),
			encodeCommit(t, 2, t0.Add(time.Second), logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlB, "aud1", "", []string{"r1"}, "roles", "", "", 2))}),
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1 (urlA)
			{ID: 1, Invoked: 2, Ended: 3, Request: makeReq("aud1", "k1"), Outcome: history.OK},                              // caches urlA epoch 1
			{ID: 2, Invoked: 4, Ended: 8, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (urlB)
		}
		hi, idem, _, state := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}, nil},
			map[int][]logentry.LSN{0: {1}, 2: {2}}, map[logentry.LSN]int{1: 0, 2: 2},
			[]logentry.LSN{1, 2}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
			commits,
		)
		rc := history.ConsumeRecord{
			Index: 0, At: 7, Life: 0, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_glob",
			RoleNames: []string{"r1"}, JWTCredential: makeCred("aud1", "k1"),
			SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 5, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		}
		var cf checkcore.Findings
		checkConsumeAuth(hi, idem, []history.ConsumeRecord{rc}, state, &cf)
		if vs := cf.Violations(); len(vs) != 0 {
			t.Fatalf("in-window jwks_url change produced violations %+v, want none", vs)
		}
	})

	t.Run("post_url_change_cached_subscribe_reports_JWKS_CACHE_1", func(t *testing.T) {
		commits := []history.Commit{
			encodeCommit(t, 1, t0, baseMuts...),
			encodeCommit(t, 2, t0.Add(time.Second), logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlB, "aud1", "", []string{"r1"}, "roles", "", "", 2))}),
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1 (urlA)
			{ID: 1, Invoked: 2, Ended: 3, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (urlB)
			{ID: 2, Invoked: 4, Ended: 5, Request: makeReq("aud1", "k1"), Outcome: history.OK},                              // caches urlB epoch 2
		}
		hi, idem, _, state := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, nil, {sel}},
			map[int][]logentry.LSN{0: {1}, 1: {2}}, map[logentry.LSN]int{1: 0, 2: 1},
			[]logentry.LSN{1, 2}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
			commits,
		)
		rc := history.ConsumeRecord{
			Index: 0, At: 8, Life: 0, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_glob",
			RoleNames: []string{"r1"}, JWTCredential: makeCred("aud1", "k1"),
			SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 6, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		}
		var cf checkcore.Findings
		checkConsumeAuth(hi, idem, []history.ConsumeRecord{rc}, state, &cf)
		if vs := cf.Violations(); !hasInvariant(vs, "JWKS-CACHE-1", "") {
			t.Fatalf("post-url-change cached subscribe violations = %+v, want JWKS-CACHE-1", vs)
		}
	})

	t.Run("in_window_audience_change_same_url_clean", func(t *testing.T) {
		commits := []history.Commit{
			encodeCommit(t, 1, t0, baseMuts...),
			encodeCommit(t, 2, t0.Add(time.Second), logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud2", "", []string{"r1"}, "roles", "", "", 2))}),
			encodeCommit(t, 3, t0.Add(2*time.Second), logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "", "", 3))}),
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},  // LSN 1 (aud1, urlA, epoch 1)
			{ID: 1, Invoked: 2, Ended: 3, Request: makeReq("aud1", "k1"), Outcome: history.OK},                               // caches (0, 30, 1)
			{ID: 2, Invoked: 4, Ended: 10, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2 (aud2, urlA, epoch 1)
			{ID: 3, Invoked: 5, Ended: 11, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 3 (aud1, urlA, epoch 1)
		}
		hi, idem, _, state := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}, nil, nil},
			map[int][]logentry.LSN{0: {1}, 2: {2}, 3: {3}}, map[logentry.LSN]int{1: 0, 2: 2, 3: 3},
			[]logentry.LSN{1, 2, 3}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second), 3: t0.Add(2 * time.Second)},
			commits,
		)
		rc := history.ConsumeRecord{
			Index: 0, At: 9, Life: 0, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_glob",
			RoleNames: []string{"r1"}, JWTCredential: makeCred("aud1", "k1"),
			SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 6, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		}
		var cf checkcore.Findings
		checkConsumeAuth(hi, idem, []history.ConsumeRecord{rc}, state, &cf)
		if vs := cf.Violations(); len(vs) != 0 {
			t.Fatalf("in-window audience change on same jwks_url produced violations %+v, want none", vs)
		}
	})

	t.Run("first_fetch_finishes_after_invoked_clean", func(t *testing.T) {
		commits := []history.Commit{encodeCommit(t, 1, t0, baseMuts...)}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1
			{ID: 1, Invoked: 2, Ended: 5, Request: makeReq("aud1", "k1"), Outcome: history.OK},                              // firstEnd = 5 (after Invoked=4, before At=6)
		}
		hi, idem, _, state := buildTestAuthObs(t, layout, ops, [][]syntax.Statement{nil, {sel}},
			map[int][]logentry.LSN{0: {1}}, map[logentry.LSN]int{1: 0},
			[]logentry.LSN{1}, map[logentry.LSN]time.Time{1: t0},
			commits,
		)
		rc := history.ConsumeRecord{
			Index: 0, At: 6, Life: 0, Kind: history.ConsumeSubscribeFailed, Consumer: "public.c_glob",
			RoleNames: []string{"r1"}, JWTCredential: makeCred("aud1", "k1"),
			SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 4, Code: "unavailable", Reason: "ISSUER_KEYS_UNAVAILABLE"},
		}
		var cf checkcore.Findings
		checkConsumeAuth(hi, idem, []history.ConsumeRecord{rc}, state, &cf)
		if vs := cf.Violations(); len(vs) != 0 {
			t.Fatalf("subscribe invoked before first fetch ended produced violations %+v, want none", vs)
		}
	})
}

func TestJWTOpAllowsFiltersInvalidTenantClaimInWindow(t *testing.T) {
	t0 := time.Unix(2_980_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	urlA := "http://127.0.0.1:8081/jwks.json"
	pubSchema, _ := types.ParseName("schema", "public")
	tblParent, _ := types.ParseName("table", "parent")

	parent := catalog.NewTable(50)
	pid, _ := parent.AddColumn("id", types.Of(types.Int64))
	_ = parent.SetPrimaryKey("pk_p", []catalog.ColumnID{pid})
	parentDesc, _ := catalog.EncodeDescriptor(parent)
	parentNameVal, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: 50})

	// Snapshot 0 (LSN 1): tenant_claim is "tid" and r1 has no SELECT on public.parent.
	// Snapshot 1 (LSN 2): tenant_claim changes to "tenant_id" and r1 receives SELECT on public.parent.
	muts1 := append(baseJWTCatalogMuts(t, layout),
		logentry.TablePut{Key: catalog.DescriptorKey(50), Value: parentDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "parent"), Value: parentNameVal},
		logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
		logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "public.h_tenant", "tid", 1))},
	)
	commits := []history.Commit{
		encodeCommit(t, 1, t0, muts1...),
		encodeCommit(t, 2, t0.Add(time.Second),
			logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "public.h_tenant", "tenant_id", 2))},
			jwtGrantPut(t, "r1", authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblParent)),
		),
	}
	makeReq := func(claimKey string) *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			Tenant:     opt.Some("t0"),
			RoleNames:  []string{"r1"},
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some[uint64](30),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("portal"),
				IssuerClaim:      opt.Some("https://idp.example"),
				Audience:         opt.Some("aud1"),
				Subject:          opt.Some("alice"),
				BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
				TenantClaim:      opt.Some(history.TenantClaimValue{Key: claimKey, ID: "t0"}),
				RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}}),
				ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
				KeyID:            opt.Some("k1"),
			},
			Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
		}
	}
	sel := mustParseStmt(t, "SELECT 1")
	ops := []history.Op{
		{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 1
		{ID: 1, Invoked: 3, Ended: 4, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK}, // LSN 2
		// op 2: valid tenant_claim only in snapshot 0 (lacks SELECT); invalid in snapshot 1 (has SELECT).
		{ID: 2, Invoked: 2, Ended: 5, Request: makeReq("tid"), Outcome: history.OK},
		// op 3: valid tenant_claim only in snapshot 1 (has SELECT), confirming the grant satisfies parentReq.
		{ID: 3, Invoked: 2, Ended: 6, Request: makeReq("tenant_id"), Outcome: history.OK},
	}
	_, _, opAllows, state := buildTestAuthObs(t, layout, ops,
		[][]syntax.Statement{nil, nil, {sel}, {sel}},
		map[int][]logentry.LSN{0: {1}, 1: {2}},
		map[logentry.LSN]int{1: 0, 2: 1},
		[]logentry.LSN{1, 2},
		map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
		commits,
	)
	if len(state.snaps) != 2 {
		t.Fatalf("len(state.snaps) = %d, want 2", len(state.snaps))
	}
	parentReq := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(pubSchema, tblParent)}
	if opAllows(2, nil, parentReq) {
		t.Fatalf("opAllows(op 2, tenant_claim=tid) = true, want false because snapshot 1 fails tenant_claim validation")
	}
	if !opAllows(3, nil, parentReq) {
		t.Fatalf("opAllows(op 3, tenant_claim=tenant_id) = false, want true because snapshot 1 grants SELECT")
	}
}

func TestObserveJWTOpSharedMarkerCommitAfterDropIssuer(t *testing.T) {
	t0 := time.Unix(3_000_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	urlA := "http://127.0.0.1:8081/jwks.json"
	markerSQL := "INSERT INTO marker (id) VALUES ($p1)"
	markerStep := history.Step{SQL: markerSQL, Params: []history.Value{{Int64: new(int64(201))}}}
	parsedMarker := mustParseStmt(t, markerSQL)
	pubSchema, _ := types.ParseName("schema", "public")
	markerTblName, _ := types.ParseName("table", "marker")
	baseMuts := append(baseJWTCatalogMuts(t, layout),
		logentry.TablePut{Key: []byte(authRoleKey("r1")), Value: []byte(authRoleVal(t, "r1", false))},
		jwtGrantPut(t, "r1", authz.PrivInsert, catalog.TableGrantTarget(pubSchema, markerTblName)),
		logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(authIssuerVal(t, "portal", "https://idp.example", urlA, "aud1", "", []string{"r1"}, "roles", "", "", 1))},
	)
	jwtMarkerReq := func(kid opt.Val[string]) *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			RoleNames:  []string{"r1"},
			JWTCredential: history.JWTCredential{
				TokenIssuerID:    opt.Some[uint64](30),
				IssuerGeneration: opt.Some[uint64](1),
				TokenIssuerName:  opt.Some("portal"),
				IssuerClaim:      opt.Some("https://idp.example"),
				Audience:         opt.Some("aud1"),
				Subject:          opt.Some("alice"),
				RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r1"}}),
				ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
				KeyID:            kid,
			},
			Body: history.ExecuteTxRequest{
				Key:        opt.Some("jk1"),
				TTLSeconds: opt.Some[int64](3600),
				Steps:      []history.Step{markerStep},
			},
		}
	}
	plainMarkerReq := func() *history.Request {
		return &history.Request{
			EntryPoint: history.EntryGRPC,
			Body: history.ExecuteTxRequest{
				Key:        opt.Some("jk1"),
				TTLSeconds: opt.Some[int64](3600),
				Steps:      []history.Step{markerStep},
			},
		}
	}
	plainReq := func(sql string) *history.Request {
		return &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}}
	}

	cases := []struct {
		name     string
		setup    func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit)
		wantInv  string
		wantObs  bool
		wantLive bool
	}{
		{
			name: "unknown_concurrent_with_drop_issuer",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit) {
				commits := []history.Commit{
					encodeCommit(t, 1, t0, baseMuts...),
					encodeCommit(t, 2, t0.Add(500*time.Millisecond)),
					encodeCommit(t, 3, t0.Add(time.Second), logentry.TableDelete{Key: catalog.IssuerKey(30)}),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN ISSUER portal"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: jwtMarkerReq(opt.Some("k1")), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: 7, Request: plainReq("DROP TOKEN ISSUER portal"), Outcome: history.OK},
					{ID: 3, Invoked: 5, Ended: -1, Request: jwtMarkerReq(opt.Some("k1")), Outcome: history.Unknown},
				}
				hi := &checkcore.HistoryIndex{
					TenantLayout: layout,
					Ops:          ops,
					Statements:   [][]syntax.Statement{nil, {parsedMarker}, nil, {parsedMarker}},
					Committed:    map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}, 3: {2}},
					CommitOp:     map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:         []logentry.LSN{1, 2, 3},
					LeaderTime:   map[logentry.LSN]time.Time{1: t0, 2: t0.Add(500 * time.Millisecond), 3: t0.Add(time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{TenantLayout: layout, Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits
			},
			wantObs:  true,
			wantLive: false,
		},
		{
			name: "unavailable_after_drop_issuer",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit) {
				commits := []history.Commit{
					encodeCommit(t, 1, t0, baseMuts...),
					encodeCommit(t, 2, t0.Add(500*time.Millisecond)),
					encodeCommit(t, 3, t0.Add(time.Second), logentry.TableDelete{Key: catalog.IssuerKey(30)}),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN ISSUER portal"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: jwtMarkerReq(opt.Some("k1")), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: 5, Request: plainReq("DROP TOKEN ISSUER portal"), Outcome: history.OK},
					{ID: 3, Invoked: 6, Ended: 7, Request: jwtMarkerReq(opt.Some("k1")), Outcome: history.Fail, Code: "unavailable"},
				}
				hi := &checkcore.HistoryIndex{
					TenantLayout: layout,
					Ops:          ops,
					Statements:   [][]syntax.Statement{nil, {parsedMarker}, nil, {parsedMarker}},
					Committed:    map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}, 3: {2}},
					CommitOp:     map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:         []logentry.LSN{1, 2, 3},
					LeaderTime:   map[logentry.LSN]time.Time{1: t0, 2: t0.Add(500 * time.Millisecond), 3: t0.Add(time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{TenantLayout: layout, Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits
			},
		},
		{
			name: "lone_unknown_in_group_after_drop_issuer_reports_AU1",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit) {
				commits := []history.Commit{
					encodeCommit(t, 1, t0, baseMuts...),
					encodeCommit(t, 2, t0.Add(time.Second), logentry.TableDelete{Key: catalog.IssuerKey(30)}),
					encodeCommit(t, 3, t0.Add(2*time.Second)),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN ISSUER portal"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: plainReq("DROP TOKEN ISSUER portal"), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: -1, Request: jwtMarkerReq(opt.Some("k1")), Outcome: history.Unknown},
				}
				hi := &checkcore.HistoryIndex{
					TenantLayout: layout,
					Ops:          ops,
					Statements:   [][]syntax.Statement{nil, nil, {parsedMarker}},
					Committed:    map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}},
					CommitOp:     map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:         []logentry.LSN{1, 2, 3},
					LeaderTime:   map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second), 3: t0.Add(2 * time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{TenantLayout: layout, Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits
			},
			wantInv: "AU-1",
		},
		{
			name: "ok_after_drop_issuer_reports_AU1",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit) {
				commits := []history.Commit{
					encodeCommit(t, 1, t0, baseMuts...),
					encodeCommit(t, 2, t0.Add(500*time.Millisecond)),
					encodeCommit(t, 3, t0.Add(time.Second), logentry.TableDelete{Key: catalog.IssuerKey(30)}),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN ISSUER portal"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: jwtMarkerReq(opt.Some("k1")), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: 5, Request: plainReq("DROP TOKEN ISSUER portal"), Outcome: history.OK},
					{ID: 3, Invoked: 6, Ended: 7, Request: jwtMarkerReq(opt.Some("k1")), Outcome: history.OK},
				}
				hi := &checkcore.HistoryIndex{
					TenantLayout: layout,
					Ops:          ops,
					Statements:   [][]syntax.Statement{nil, {parsedMarker}, nil, {parsedMarker}},
					Committed:    map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}, 3: {2}},
					CommitOp:     map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:         []logentry.LSN{1, 2, 3},
					LeaderTime:   map[logentry.LSN]time.Time{1: t0, 2: t0.Add(500 * time.Millisecond), 3: t0.Add(time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{TenantLayout: layout, Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits
			},
			wantInv: "AU-1",
		},
		{
			name: "unauth_live_issuer_no_kid_reports_AU1",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit) {
				commits := []history.Commit{
					encodeCommit(t, 1, t0, baseMuts...),
					encodeCommit(t, 2, t0.Add(500*time.Millisecond)),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN ISSUER portal"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: plainMarkerReq(), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: 5, Request: jwtMarkerReq(opt.None[string]()), Outcome: history.Fail, Code: "unauthenticated"},
				}
				hi := &checkcore.HistoryIndex{
					TenantLayout: layout,
					Ops:          ops,
					Statements:   [][]syntax.Statement{nil, {parsedMarker}, {parsedMarker}},
					Committed:    map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {2}},
					CommitOp:     map[logentry.LSN]int{1: 0, 2: 1},
					LSNs:         []logentry.LSN{1, 2},
					LeaderTime:   map[logentry.LSN]time.Time{1: t0, 2: t0.Add(500 * time.Millisecond)},
				}
				idem := &checkcore.IdempotencyIndex{TenantLayout: layout, Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits
			},
			wantInv: "AU-1",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hi, idem, commits := tc.setup(t)
			for i, op := range hi.Ops {
				if i >= len(hi.Statements) || op.Request == nil {
					continue
				}
				steps := op.Request.Steps()
				for j, st := range hi.Statements[i] {
					if m, ok, err := checkcore.MarkerOf(st, steps[j].Params); err == nil && ok {
						idem.Marker[i] = m
					}
				}
			}
			target := len(hi.Ops) - 1
			if idem.Marker[target] == 0 {
				t.Fatalf("expected non-zero marker on target op %d", target)
			}
			if err := idempotency.GroupKeys(hi.Ops, hi.Statements, idem); err != nil {
				t.Fatalf("GroupKeys: %v", err)
			}
			obs, opAllows, _, err := buildAuthObsState(hi, idem, commits)
			if err != nil {
				t.Fatalf("buildAuthObsState: %v", err)
			}
			hi.AuthObs = obs
			if tc.wantObs {
				o, has := obs[target]
				if !has || o.TokenLive != tc.wantLive {
					t.Fatalf("obs[%d] = (%+v, %v), want present with TokenLive=%v", target, o, has, tc.wantLive)
				}
			}
			var f checkcore.Findings
			authcheck.CheckWithOpDenials(hi, idem, nil, &f, opAllows)
			vs := f.Violations()
			if tc.wantInv == "" {
				if len(vs) != 0 {
					t.Fatalf("got unexpected violations: %+v", vs)
				}
			} else if len(vs) != 1 || vs[0].Invariant != tc.wantInv {
				t.Fatalf("got violations %+v, want single %s", vs, tc.wantInv)
			}
		})
	}
}
