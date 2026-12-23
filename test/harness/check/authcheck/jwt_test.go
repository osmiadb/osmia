package authcheck

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func roundTripCrashPrefix(t *testing.T, req history.Request, stepSQL string) []history.Op {
	t.Helper()
	events := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: req}},
	}
	if _, isTx := req.Transaction(); isTx && stepSQL != "" {
		events = append(events, history.Event{Index: 1, Op: 0, Worker: 0, Kind: history.StepEvent{Step: history.Step{SQL: stepSQL}}})
	}
	var buf bytes.Buffer
	if err := history.WriteHistory(&buf, events); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	decoded, err := history.ReadHistory(&buf)
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	ops, err := history.Ops(decoded)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	return ops
}

func TestBoundTenantTN3AcrossCrashTruncatedPrefix(t *testing.T) {
	layout := sqlmodel.AuthTenantLayout()
	now := time.Unix(2_000_000_000, 0).UTC()
	jwtBase := history.JWTCredential{
		TokenIssuerID:    opt.Some[uint64](20),
		IssuerGeneration: opt.Some[uint64](1),
		TokenIssuerName:  opt.Some("portal_jwt"),
		IssuerClaim:      opt.Some("https://idp.example"),
		Subject:          opt.Some("user-1"),
		BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
		TenantClaim:      opt.Some(history.TenantClaimValue{Key: "tid", ID: "t0"}),
		RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"admin", "monitor"}}),
		ExpiresAtMicros:  opt.Some(now.Add(time.Hour).UnixMicro()),
		KeyID:            opt.Some("k1"),
	}
	cases := []struct {
		name    string
		tenant  opt.Val[string]
		sql     string
		wantInv string
		wantSub string
	}{
		{"allowed own tenant SELECT", opt.Some("t0"), "SELECT * FROM system.table_tenants", "", ""},
		{"admitted omitted tenant", opt.None[string](), "SELECT 1", "TN-3", "omitted tenant"},
		{"admitted foreign tenant id", opt.Some("t1"), "INSERT INTO items (id) VALUES (1)", "TN-3", "outside bound tenant"},
		{"admitted foreign tenant type", opt.Some("h_int/42"), "INSERT INTO items (id) VALUES (1)", "TN-3", "outside bound tenant"},
		{"admitted CROSS TENANT query", opt.Some("t0"), "CROSS TENANT SELECT id FROM items", "TN-3", "CROSS TENANT"},
		{"admitted forbidden category 1B view", opt.Some("t0"), "SELECT * FROM system.token_issuers", "TN-3", "forbidden mode"},
		{"admitted unscoped DDL", opt.Some("t0"), "CREATE ROLE sneaky", "TN-3", "unscoped statement"},
		{"allowed own tenant START JOB INSERT", opt.Some("t0"), "START JOB INSERT INTO items (id) SELECT id FROM items", "", ""},
		{"allowed own tenant EXPLAIN SELECT", opt.Some("t0"), "EXPLAIN SELECT id FROM items", "", ""},
		{"admitted START JOB CROSS TENANT", opt.Some("t0"), "START JOB CROSS TENANT INSERT INTO items (id) SELECT id FROM items", "TN-3", "CROSS TENANT START JOB"},
		{"admitted START JOB ALTER TABLE", opt.Some("t0"), "START JOB ALTER TABLE items ADD COLUMN x INT64", "TN-3", "unscoped statement"},
		{"admitted EXPLAIN CREATE ROLE", opt.Some("t0"), "EXPLAIN CREATE ROLE sneaky", "TN-3", "unscoped statement"},
		{"admitted EXPLAIN START JOB CROSS TENANT", opt.Some("t0"), "EXPLAIN START JOB CROSS TENANT INSERT INTO items (id) SELECT id FROM items", "TN-3", "CROSS TENANT START JOB"},
		{"admitted EXPLAIN START JOB ALTER TABLE", opt.Some("t0"), "EXPLAIN START JOB ALTER TABLE items ADD COLUMN x INT64", "TN-3", "unscoped statement"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var body history.RequestBody = history.QueryRequest{Step: history.Step{SQL: tc.sql}}
			if strings.HasPrefix(tc.sql, "INSERT") || strings.HasPrefix(tc.sql, "CREATE") {
				body = history.TransactionRequest{}
			}
			req := history.Request{
				EntryPoint:    history.EntryGRPC,
				Tenant:        tc.tenant,
				RoleNames:     []string{"admin", "monitor"},
				JWTCredential: jwtBase,
				Body:          body,
			}
			ops := roundTripCrashPrefix(t, req, tc.sql)
			p, perr := syntax.Parse(tc.sql)
			if perr != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, perr)
			}
			h := &checkcore.HistoryIndex{
				TenantLayout: layout,
				Ops:          ops,
				Statements:   [][]syntax.Statement{{p.Statement}},
				// Mark entry committed on disk even though EndRequest was lost in crash.
				Committed: map[int][]logentry.LSN{0: {1}},
				AuthObs: map[int]checkcore.AuthObservation{
					0: {
						Credential: checkcore.CredentialIncarnation{
							IssuerID:         opt.Some(ids.ObjectID(20)),
							IssuerGeneration: opt.Some(authz.IssuerGeneration(1)),
							IssuerName:       opt.Some("portal_jwt"),
							Subject:          opt.Some("user-1"),
							BoundTenant:      jwtBase.BoundTenant,
							ExpiresAt:        opt.Some(now.Add(time.Hour)),
							RoleNames:        []string{"admin", "monitor"},
						},
						ObservedAt: now,
						TokenLive:  true,
						Privilege:  checkcore.PrivilegeAllowed,
					},
				},
			}
			var f checkcore.Findings
			CheckWithOpDenials(h, nil, &f, nil)
			if tc.wantInv == "" {
				if len(f.Violations()) != 0 {
					t.Fatalf("got unexpected violations: %+v", f.Violations())
				}
				return
			}
			for _, v := range f.Violations() {
				if v.Invariant == tc.wantInv && strings.Contains(v.Message, tc.wantSub) {
					return
				}
			}
			t.Fatalf("got violations %+v, want %s containing %q", f.Violations(), tc.wantInv, tc.wantSub)
		})
	}
}

func TestJWTIncarnationAndJWKSCache1AndBoundAdminDenial(t *testing.T) {
	layout := sqlmodel.AuthTenantLayout()
	now := time.Unix(2_000_000_000, 0).UTC()
	baseJWT := history.JWTCredential{
		TokenIssuerID:    opt.Some[uint64](20),
		IssuerGeneration: opt.Some[uint64](2),
		TokenIssuerName:  opt.Some("portal_jwt"),
		IssuerClaim:      opt.Some("https://idp.example"),
		Audience:         opt.Some("aud-v1"),
		Subject:          opt.Some("user-1"),
		BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
		TenantClaim:      opt.Some(history.TenantClaimValue{Key: "tid", ID: "t0"}),
		RoleClaim:        opt.Some(history.RoleClaimValue{Key: "roles", Values: []string{"r_app"}}),
		ExpiresAtMicros:  opt.Some(now.Add(time.Hour).UnixMicro()),
		KeyID:            opt.Some("k1"),
	}

	// 1. JWKS-CACHE-1: sealed IssuerKeyCacheState semantics.
	for _, tc := range []struct {
		name      string
		code      string
		reason    string
		noKid     bool
		cache     checkcore.IssuerKeyCacheState
		wantViol  string
		wantBasis checkcore.DenialBasis
	}{
		{"cached kid ISSUER_KEYS_UNAVAILABLE violates", "unavailable", "ISSUER_KEYS_UNAVAILABLE", false, checkcore.IssuerKeysKidCached(), "JWKS-CACHE-1", checkcore.DenialBasisInvalid},
		{"published kid ISSUER_KEYS_UNAVAILABLE violates", "unavailable", "ISSUER_KEYS_UNAVAILABLE", false, checkcore.IssuerKeysKidPublished(), "JWKS-CACHE-1", checkcore.DenialBasisInvalid},
		{"fetched other kid ISSUER_KEYS_UNAVAILABLE violates", "unavailable", "ISSUER_KEYS_UNAVAILABLE", false, checkcore.IssuerKeysFetchedOtherKid(), "JWKS-CACHE-1", checkcore.DenialBasisInvalid},
		{"never fetched ISSUER_KEYS_UNAVAILABLE allowed", "unavailable", "ISSUER_KEYS_UNAVAILABLE", false, checkcore.IssuerKeysNotFetched(), "", checkcore.DenialBasisInvalid},
		{"still-published kid UNAUTHENTICATED violates", "unauthenticated", "", false, checkcore.IssuerKeysKidPublished(), "JWKS-CACHE-1", checkcore.DenialBasisInvalid},
		{"rotated-out cached kid UNAUTHENTICATED allowed", "unauthenticated", "", false, checkcore.IssuerKeysKidCached(), "", checkcore.DenialBasisKeyUnknown},
		{"unknown kid during outage UNAUTHENTICATED allowed", "unauthenticated", "", false, checkcore.IssuerKeysFetchedOtherKid(), "", checkcore.DenialBasisKeyUnknown},
		{"not-fetched live UNAUTHENTICATED with kid allowed", "unauthenticated", "", false, checkcore.IssuerKeysNotFetched(), "", checkcore.DenialBasisKeyUnknown},
		{"not-fetched live UNAUTHENTICATED without kid reports AU-1", "unauthenticated", "", true, checkcore.IssuerKeysNotFetched(), "AU-1", checkcore.DenialBasisInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jwt := baseJWT
			if tc.noKid {
				jwt.KeyID = opt.None[string]()
			}
			h := &checkcore.HistoryIndex{
				TenantLayout: layout,
				Ops: []history.Op{{
					ID:      0,
					Outcome: history.Fail,
					Code:    tc.code,
					Reason:  tc.reason,
					Request: &history.Request{
						Tenant:        opt.Some("t0"),
						RoleNames:     []string{"r_app"},
						JWTCredential: jwt,
						Body:          history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
					},
				}},
				AuthObs: map[int]checkcore.AuthObservation{
					0: {
						Credential: checkcore.CredentialIncarnation{
							IssuerID:         opt.Some(ids.ObjectID(20)),
							IssuerGeneration: opt.Some(authz.IssuerGeneration(2)),
							IssuerName:       opt.Some("portal_jwt"),
							Audience:         opt.Some("aud-v1"),
							Subject:          opt.Some("user-1"),
							BoundTenant:      baseJWT.BoundTenant,
							ExpiresAt:        opt.Some(now.Add(time.Hour)),
							RoleNames:        []string{"r_app"},
						},
						ObservedAt:     now,
						TokenLive:      true,
						IssuerKeyCache: opt.Some(tc.cache),
					},
				},
			}
			var f checkcore.Findings
			denials := CheckWithOpDenials(h, nil, &f, nil)
			if tc.wantViol == "" {
				if len(f.Violations()) != 0 {
					t.Fatalf("got unexpected violations: %+v", f.Violations())
				}
			} else if len(f.Violations()) != 1 || f.Violations()[0].Invariant != tc.wantViol {
				t.Fatalf("got violations %+v, want single %s", f.Violations(), tc.wantViol)
			}
			if tc.wantBasis != checkcore.DenialBasisInvalid && denials[0].Basis != tc.wantBasis {
				t.Fatalf("denial basis = %v, want %v", denials[0].Basis, tc.wantBasis)
			}
		})
	}

	// 2. Unary JWT checks live Audience (not catalog IssuerID or
	//    IssuerGeneration); bound admin PERMISSION_DENIED on foreign tenant
	//    records DenialBasisBoundTenantMismatch.
	hAlt := &checkcore.HistoryIndex{
		TenantLayout: layout,
		Ops: []history.Op{
			{
				ID:      0,
				Outcome: history.OK,
				Request: &history.Request{Tenant: opt.Some("t0"), RoleNames: []string{"r_app"}, JWTCredential: baseJWT, Body: history.QueryRequest{}},
			},
			{
				ID:      1,
				Outcome: history.OK,
				Request: &history.Request{Tenant: opt.Some("t0"), RoleNames: []string{"r_app"}, JWTCredential: baseJWT, Body: history.QueryRequest{}},
			},
			{
				ID:      2,
				Outcome: history.Fail,
				Code:    "unauthenticated",
				Request: &history.Request{Tenant: opt.Some("t0"), RoleNames: []string{"r_app"}, JWTCredential: baseJWT, Body: history.QueryRequest{}},
			},
			{
				ID:      3,
				Outcome: history.Fail,
				Code:    "unauthenticated",
				Request: &history.Request{Tenant: opt.Some("t0"), RoleNames: []string{"r_app"}, JWTCredential: baseJWT, Body: history.QueryRequest{}},
			},
			{
				ID:      4,
				Outcome: history.Fail,
				Code:    "permission_denied",
				Request: &history.Request{Tenant: opt.Some("t1"), RoleNames: []string{"admin"}, JWTCredential: baseJWT, Body: history.QueryRequest{}},
			},
			{
				ID:      5,
				Outcome: history.Fail,
				Code:    "unauthenticated",
				Request: &history.Request{Tenant: opt.Some("t0"), RoleNames: []string{"r_app"}, JWTCredential: baseJWT, Body: history.QueryRequest{}},
			},
		},
		AuthObs: map[int]checkcore.AuthObservation{
			// op 0: generation bumped 2 -> 3, same audience -> allowed (0 violations).
			0: {
				Credential: checkcore.CredentialIncarnation{
					IssuerID:         opt.Some(ids.ObjectID(20)),
					IssuerGeneration: opt.Some(authz.IssuerGeneration(3)),
					IssuerName:       opt.Some("portal_jwt"),
					Audience:         opt.Some("aud-v1"),
					ExpiresAt:        opt.Some(now.Add(time.Hour)),
					RoleNames:        []string{"r_app"},
				},
				ObservedAt: now,
				TokenLive:  true,
			},
			// op 1: audience changed -> AU-1 on admitted op.
			1: {
				Credential: checkcore.CredentialIncarnation{
					IssuerID:         opt.Some(ids.ObjectID(20)),
					IssuerGeneration: opt.Some(authz.IssuerGeneration(3)),
					IssuerName:       opt.Some("portal_jwt"),
					Audience:         opt.Some("aud-v2"),
					ExpiresAt:        opt.Some(now.Add(time.Hour)),
					RoleNames:        []string{"r_app"},
				},
				ObservedAt: now,
				TokenLive:  true,
			},
			// op 2: generation bumped 2 -> 3 with same audience -> invalid UNAUTHENTICATED (AU-1).
			2: {
				Credential: checkcore.CredentialIncarnation{
					IssuerID:         opt.Some(ids.ObjectID(20)),
					IssuerGeneration: opt.Some(authz.IssuerGeneration(3)),
					IssuerName:       opt.Some("portal_jwt"),
					Audience:         opt.Some("aud-v1"),
					ExpiresAt:        opt.Some(now.Add(time.Hour)),
					RoleNames:        []string{"r_app"},
				},
				ObservedAt: now,
				TokenLive:  true,
			},
			// op 3: IssuerID changed (drop+recreate, same audience) -> NOT rotated, invalid UNAUTHENTICATED (AU-1).
			3: {
				Credential: checkcore.CredentialIncarnation{
					IssuerID:         opt.Some(ids.ObjectID(21)),
					IssuerGeneration: opt.Some(authz.IssuerGeneration(1)),
					IssuerName:       opt.Some("portal_jwt"),
					Audience:         opt.Some("aud-v1"),
					ExpiresAt:        opt.Some(now.Add(time.Hour)),
					RoleNames:        []string{"r_app"},
				},
				ObservedAt: now,
				TokenLive:  true,
			},
			// op 4: bound admin denied on foreign tenant.
			4: {
				Credential: checkcore.CredentialIncarnation{
					IssuerID:         opt.Some(ids.ObjectID(20)),
					IssuerGeneration: opt.Some(authz.IssuerGeneration(2)),
					IssuerName:       opt.Some("portal_jwt"),
					Audience:         opt.Some("aud-v1"),
					BoundTenant:      baseJWT.BoundTenant,
					ExpiresAt:        opt.Some(now.Add(time.Hour)),
					RoleNames:        []string{"admin"},
				},
				ObservedAt: now,
				TokenLive:  true,
				Privilege:  checkcore.PrivilegeDenied,
			},
			// op 5: audience changed -> valid DenialBasisTokenRotated.
			5: {
				Credential: checkcore.CredentialIncarnation{
					IssuerID:         opt.Some(ids.ObjectID(21)),
					IssuerGeneration: opt.Some(authz.IssuerGeneration(1)),
					IssuerName:       opt.Some("portal_jwt"),
					Audience:         opt.Some("aud-v2"),
					ExpiresAt:        opt.Some(now.Add(time.Hour)),
					RoleNames:        []string{"r_app"},
				},
				ObservedAt: now,
				TokenLive:  true,
			},
		},
	}
	var f checkcore.Findings
	denials := CheckWithOpDenials(hAlt, nil, &f, nil)
	if len(f.Violations()) != 3 {
		t.Fatalf("got %d violations %+v, want 3 (op 1 audience AU-1, op 2 invalid UNAUTHENTICATED AU-1, op 3 same-aud recreate UNAUTHENTICATED AU-1)", len(f.Violations()), f.Violations())
	}
	if f.Violations()[0].Invariant != "AU-1" || !strings.Contains(f.Violations()[0].Message, "audience") {
		t.Errorf("violation 0 = %+v, want AU-1 audience mismatch", f.Violations()[0])
	}
	if f.Violations()[1].Invariant != "AU-1" || !strings.Contains(f.Violations()[1].Message, "operation 2") {
		t.Errorf("violation 1 = %+v, want AU-1 on op 2", f.Violations()[1])
	}
	if f.Violations()[2].Invariant != "AU-1" || !strings.Contains(f.Violations()[2].Message, "operation 3") {
		t.Errorf("violation 2 = %+v, want AU-1 on op 3", f.Violations()[2])
	}
	if denials[4].Basis != checkcore.DenialBasisBoundTenantMismatch {
		t.Errorf("op 4 denial basis = %v, want DenialBasisBoundTenantMismatch", denials[4].Basis)
	}
	if denials[5].Basis != checkcore.DenialBasisTokenRotated {
		t.Errorf("op 5 denial basis = %v, want DenialBasisTokenRotated", denials[5].Basis)
	}
}
