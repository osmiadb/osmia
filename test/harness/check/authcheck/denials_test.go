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
		},
		AuthObs: map[int]checkcore.AuthObservation{
			0: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(1)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
			1: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(2)), Generation: opt.Some(authz.TokenGeneration(1)), ExpiresAt: opt.Some(now), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
			3: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(3)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"app"}}, ObservedAt: now, TokenLive: true},
			4: {Credential: checkcore.CredentialIncarnation{TokenID: opt.Some(ids.ObjectID(4)), Generation: opt.Some(authz.TokenGeneration(1)), RoleNames: []string{"admin"}}, ObservedAt: now, TokenLive: true},
		},
	}
	f := checkcore.NewFindings(nil, checkcore.Scenes{})
	denials := authcheck.CheckWithDenials(h, nil, f, nil)
	if !denials[0].Verified || !denials[1].Verified {
		t.Fatalf("expected ops 0 and 1 to be verified denials, got %+v", denials)
	}
	if denials[2].Verified || denials[3].Verified || denials[4].Verified {
		t.Fatalf("expected ops 2, 3, and 4 NOT to be verified denials, got %+v", denials)
	}
	if len(f.Violations()) != 3 {
		t.Fatalf("got %d violations %v, want 3 AU-1 violations", len(f.Violations()), f.Violations())
	}
}
