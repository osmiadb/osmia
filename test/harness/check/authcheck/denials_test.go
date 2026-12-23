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
				Request: &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_unproven"), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "permission_denied",
			},
			{
				ID:      7,
				Request: &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_rot"), TokenGen: opt.Some[uint64](1), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "unauthenticated",
			},
			{
				ID:      8,
				Request: &history.Request{Body: history.ExecuteTxRequest{}, TokenName: opt.Some("tok_same_gen"), TokenGen: opt.Some[uint64](2), RoleNames: []string{"app"}},
				Outcome: history.Fail,
				Code:    "unauthenticated",
			},
		},
		AuthObs: map[int]checkcore.AuthObservation{
			0: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(1)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true, Privilege: checkcore.PrivilegeDenied},
			1: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(2)), Generation: opt.Some(authz.TokenGeneration(1)), ExpiresAt: opt.Some(now), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
			3: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(3)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
			4: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(4)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"admin"}}, ObservedAt: now, TokenLive: true},
			6: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(6)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true, Privilege: checkcore.PrivilegeAllowed},
			7: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(7)), Generation: opt.Some(authz.TokenGeneration(2)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
			8: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(8)), Generation: opt.Some(authz.TokenGeneration(2)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
		},
	}
	f := checkcore.NewFindings(nil, checkcore.Scenes{})
	denials := authcheck.CheckWithDenials(h, nil, f, nil)
	if denials[0].Basis != checkcore.DenialBasisInsufficientPrivilege || !denials[0].IsVerified() {
		t.Fatalf("expected op 0 verified with insufficient privilege, got %+v", denials[0])
	}
	if denials[1].Basis != checkcore.DenialBasisTokenExpired || !denials[1].IsVerified() {
		t.Fatalf("expected op 1 verified with token expired, got %+v", denials[1])
	}
	if denials[7].Basis != checkcore.DenialBasisTokenRotated || !denials[7].IsVerified() {
		t.Fatalf("expected op 7 verified with token rotated, got %+v", denials[7])
	}
	for _, id := range []int{2, 3, 4, 5, 6, 8} {
		if denials[id].IsVerified() {
			t.Fatalf("expected op %d NOT to be verified, got %+v", id, denials[id])
		}
	}
	if len(f.Violations()) != 4 {
		t.Fatalf("got %d violations %v, want 4 AU-1 violations", len(f.Violations()), f.Violations())
	}
}
