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
		Subject:          opt.Some("user-1"),
		BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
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
		Subject:          opt.Some("user-1"),
		BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
		ExpiresAtMicros:  opt.Some(now.Add(time.Hour).UnixMicro()),
		KeyID:            opt.Some("k1"),
	}

	// 1. JWKS-CACHE-1: previously fetched issuer with unchanged jwks_url and cached kid
	//    must NOT fail with ISSUER_KEYS_UNAVAILABLE or UNAUTHENTICATED.
	for _, tc := range []struct {
		name     string
		code     string
		reason   string
		cache    checkcore.IssuerKeyCacheObs
		wantViol bool
	}{
		{"cached kid ISSUER_KEYS_UNAVAILABLE violates", "unavailable", "ISSUER_KEYS_UNAVAILABLE", checkcore.IssuerKeyCacheObs{PreviouslyFetched: true, JWKSURLUnchanged: true, CachedKeyValid: true}, true},
		{"cached kid UNAUTHENTICATED violates", "unauthenticated", "", checkcore.IssuerKeyCacheObs{PreviouslyFetched: true, JWKSURLUnchanged: true, CachedKeyValid: true}, true},
		{"unknown kid during outage allowed", "unauthenticated", "", checkcore.IssuerKeyCacheObs{PreviouslyFetched: true, JWKSURLUnchanged: true, CachedKeyValid: false}, false},
		{"never fetched ISSUER_KEYS_UNAVAILABLE allowed", "unavailable", "ISSUER_KEYS_UNAVAILABLE", checkcore.IssuerKeyCacheObs{PreviouslyFetched: false, JWKSURLUnchanged: false, CachedKeyValid: false}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
						JWTCredential: baseJWT,
						Body:          history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
					},
				}},
				AuthObs: map[int]checkcore.AuthObservation{
					0: {
						Credential: checkcore.CredentialIncarnation{
							IssuerID:         opt.Some(ids.ObjectID(20)),
							IssuerGeneration: opt.Some(authz.IssuerGeneration(2)),
							IssuerName:       opt.Some("portal_jwt"),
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
			CheckWithOpDenials(h, nil, &f, nil)
			found := false
			for _, v := range f.Violations() {
				if v.Invariant == "JWKS-CACHE-1" {
					found = true
				}
			}
			if found != tc.wantViol {
				t.Fatalf("JWKS-CACHE-1 found=%t, want %t (violations=%+v)", found, tc.wantViol, f.Violations())
			}
		})
	}

	// 2. Altered issuer generation on admitted op reports AU-1, and on UNAUTHENTICATED records DenialBasisTokenRotated.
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
				Outcome: history.Fail,
				Code:    "unauthenticated",
				Request: &history.Request{Tenant: opt.Some("t0"), RoleNames: []string{"r_app"}, JWTCredential: baseJWT, Body: history.QueryRequest{}},
			},
			{
				ID:      2,
				Outcome: history.Fail,
				Code:    "permission_denied",
				Request: &history.Request{Tenant: opt.Some("t1"), RoleNames: []string{"admin"}, JWTCredential: baseJWT, Body: history.QueryRequest{}},
			},
		},
		AuthObs: map[int]checkcore.AuthObservation{
			0: {
				Credential: checkcore.CredentialIncarnation{
					IssuerID:         opt.Some(ids.ObjectID(20)),
					IssuerGeneration: opt.Some(authz.IssuerGeneration(3)),
					IssuerName:       opt.Some("portal_jwt"),
					ExpiresAt:        opt.Some(now.Add(time.Hour)),
					RoleNames:        []string{"r_app"},
				},
				ObservedAt: now,
				TokenLive:  true,
			},
			1: {
				Credential: checkcore.CredentialIncarnation{
					IssuerID:         opt.Some(ids.ObjectID(20)),
					IssuerGeneration: opt.Some(authz.IssuerGeneration(3)),
					IssuerName:       opt.Some("portal_jwt"),
					ExpiresAt:        opt.Some(now.Add(time.Hour)),
					RoleNames:        []string{"r_app"},
				},
				ObservedAt: now,
				TokenLive:  true,
			},
			2: {
				Credential: checkcore.CredentialIncarnation{
					IssuerID:         opt.Some(ids.ObjectID(20)),
					IssuerGeneration: opt.Some(authz.IssuerGeneration(2)),
					IssuerName:       opt.Some("portal_jwt"),
					BoundTenant:      baseJWT.BoundTenant,
					ExpiresAt:        opt.Some(now.Add(time.Hour)),
					RoleNames:        []string{"admin"},
				},
				ObservedAt: now,
				TokenLive:  true,
				Privilege:  checkcore.PrivilegeDenied,
			},
		},
	}
	var f checkcore.Findings
	denials := CheckWithOpDenials(hAlt, nil, &f, nil)
	if len(f.Violations()) != 1 || f.Violations()[0].Invariant != "AU-1" || !strings.Contains(f.Violations()[0].Message, "altered issuer") {
		t.Fatalf("got violations %+v, want single AU-1 altered issuer on op 0", f.Violations())
	}
	if denials[1].Basis != checkcore.DenialBasisTokenRotated {
		t.Errorf("op 1 denial basis = %v, want DenialBasisTokenRotated", denials[1].Basis)
	}
	if denials[2].Basis != checkcore.DenialBasisBoundTenantMismatch {
		t.Errorf("op 2 denial basis = %v, want DenialBasisBoundTenantMismatch", denials[2].Basis)
	}
}
