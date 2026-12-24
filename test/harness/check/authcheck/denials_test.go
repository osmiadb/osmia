package authcheck_test

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestCheckWithDenialsSeparatesVerifiedFromUnverified(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	h := &checkcore.HistoryIndex{
		Ops: []history.Op{
			{
				ID:      0,
				Request: &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_app"), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "permission_denied",
			},
			{
				ID:      1,
				Request: &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_exp"), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "unauthenticated",
			},
			{
				ID:      2,
				Request: &history.Request{Body: history.ExecuteTxRequest{}},
				Outcome: history.Fail,
				Code:    "permission_denied",
			},
			{
				ID:      3,
				Request: &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_live"), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "unauthenticated",
			},
			{
				ID:      4,
				Request: &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_admin"), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "permission_denied",
			},
			{
				ID:      5,
				Request: &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_no_obs"), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "permission_denied",
			},
			{
				ID:      6,
				Invoked: 10,
				Ended:   12,
				Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k_unique_first_use")}, TokenName: opt.Some("tok_first_use_keyed"), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "permission_denied",
			},
			{
				ID:      7,
				Invoked: 1,
				Ended:   2,
				Request: &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_rot"), TokenGen: opt.Some(history.TokenGeneration(1)), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "unauthenticated",
			},
			{
				ID:      8,
				Invoked: 1,
				Ended:   2,
				Request: &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_same_gen"), TokenGen: opt.Some(history.TokenGeneration(2)), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "unauthenticated",
			},
			{
				ID:      9,
				Invoked: 1,
				Ended:   2,
				Request: &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_unkeyed_allowed"), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "permission_denied",
			},
			{
				ID:      10,
				Invoked: 3,
				Ended:   4,
				Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k_shared")}, TokenName: opt.Some("tok_seed"), RoleNames: []string{"app"}},
				Outcome: history.OK,
			},
			{
				ID:      11,
				Invoked: 5,
				Ended:   6,
				Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k_shared")}, TokenName: opt.Some("tok_reuse_probe"), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "permission_denied",
			},
		},
		AuthObs: map[int]checkcore.AuthObservation{
			0:  {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(1)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true, Privilege: checkcore.PrivilegeDenied},
			1:  {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(2)), Generation: opt.Some(authz.TokenGeneration(1)), ExpiresAt: opt.Some(now), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
			3:  {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(3)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
			4:  {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(4)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"admin"}}, ObservedAt: now, TokenLive: true},
			6:  {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(6)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true, Privilege: checkcore.PrivilegeAllowed},
			7:  {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(7)), Generation: opt.Some(authz.TokenGeneration(2)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
			8:  {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(8)), Generation: opt.Some(authz.TokenGeneration(2)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
			9:  {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(9)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true, Privilege: checkcore.PrivilegeAllowed},
			10: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(10)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true, Privilege: checkcore.PrivilegeAllowed},
			11: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(11)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true, Privilege: checkcore.PrivilegeAllowed},
		},
	}
	f := checkcore.NewFindings(nil, checkcore.Scenes{})
	denials := authcheck.CheckWithDenials(h, &checkcore.IdempotencyIndex{}, nil, f, nil)
	if denials[0].Basis != checkcore.DenialBasisInsufficientPrivilege || !denials[0].IsVerified() {
		t.Fatalf("expected op 0 verified with insufficient privilege, got %+v", denials[0])
	}
	if denials[1].Basis != checkcore.DenialBasisTokenExpired || !denials[1].IsVerified() {
		t.Fatalf("expected op 1 verified with token expired, got %+v", denials[1])
	}
	if denials[7].Basis != checkcore.DenialBasisTokenRotated || !denials[7].IsVerified() {
		t.Fatalf("expected op 7 verified with token rotated, got %+v", denials[7])
	}
	for _, id := range []int{2, 3, 4, 5, 6, 8, 9, 11} {
		if denials[id].IsVerified() {
			t.Fatalf("expected op %d NOT to be verified, got %+v", id, denials[id])
		}
	}
	if len(f.Violations()) != 6 {
		t.Fatalf("got %d violations %v, want 6 AU-1 violations (ops 2, 3, 4, 6, 8, 9)", len(f.Violations()), f.Violations())
	}
}

func TestCheckWithOpDenialsRejectsSucceededInvalidCredentials(t *testing.T) {
	now := time.Unix(200, 0).UTC()
	cases := []struct {
		name string
		req  *history.Request
		obs  checkcore.AuthObservation
	}{
		{
			name: "rotated_generation",
			req:  &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_rot"), TokenGen: opt.Some(history.TokenGeneration(1)), RoleNames: []string{"app"}},
			obs:  checkcore.AuthObservation{Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(1)), Generation: opt.Some(authz.TokenGeneration(2)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
		},
		{
			name: "dropped_token",
			req:  &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_drop"), TokenGen: opt.Some(history.TokenGeneration(1)), RoleNames: []string{"app"}},
			obs:  checkcore.AuthObservation{Credential: checkcore.CredentialIncarnation{RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: false},
		},
		{
			name: "expired_token",
			req:  &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_exp"), TokenGen: opt.Some(history.TokenGeneration(1)), RoleNames: []string{"app"}},
			obs:  checkcore.AuthObservation{Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(3)), Generation: opt.Some(authz.TokenGeneration(1)), ExpiresAt: opt.Some(now), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := &checkcore.HistoryIndex{
				Ops:     []history.Op{{ID: 1, Request: tc.req, Outcome: history.OK}},
				AuthObs: map[int]checkcore.AuthObservation{0: tc.obs},
			}
			f := checkcore.NewFindings(nil, checkcore.Scenes{})
			authcheck.CheckWithOpDenials(h, &checkcore.IdempotencyIndex{}, nil, f, nil)
			vs := f.Violations()
			if len(vs) != 1 || vs[0].Invariant != "AU-1" {
				t.Fatalf("%s: got violations %+v, want 1 AU-1 violation", tc.name, vs)
			}
		})
	}
}

func TestCheckWithOpDenialsRejectsUnauthorizedOKOp(t *testing.T) {
	now := time.Unix(300, 0).UTC()
	h := &checkcore.HistoryIndex{
		Ops: []history.Op{{
			ID:      42,
			Request: &history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT id FROM public.t"}}, TokenName: opt.Some("tok_no_sel"), TokenGen: opt.Some(history.TokenGeneration(1)), RoleNames: []string{"app"}},
			Outcome: history.OK,
		}},
		AuthObs: map[int]checkcore.AuthObservation{
			0: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(7)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true, Privilege: checkcore.PrivilegeDenied},
		},
	}
	f := checkcore.NewFindings(nil, checkcore.Scenes{})
	authcheck.CheckWithOpDenials(h, &checkcore.IdempotencyIndex{}, nil, f, nil)
	vs := f.Violations()
	if len(vs) != 1 || vs[0].Invariant != "TN-3" {
		t.Fatalf("got violations %+v, want 1 TN-3 violation", vs)
	}
}
