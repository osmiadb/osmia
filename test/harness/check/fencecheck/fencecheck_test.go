package fencecheck

import (
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestFenceRefusesFollowsTheRulesOfTheFences(t *testing.T) {
	mine, other := sha256.Sum256([]byte("mine")), sha256.Sum256([]byte("other"))
	fence := opt.Some(keyspace.TenantFence{FenceID: [16]byte{1}, TokenDigest: mine})
	foreign := opt.Some(keyspace.TenantFence{FenceID: [16]byte{2}, TokenDigest: other})
	none := opt.None[keyspace.TenantFence]()
	with := func(kind fenceKind) fenceRequest { return fenceRequest{kind: kind, digest: mine, token: true} }
	without := func(kind fenceKind) fenceRequest { return fenceRequest{kind: kind} }
	replace := with(fenceReplace)
	replace.replaceID, replace.hasID = [16]byte{2}, true
	cases := []struct {
		name     string
		r        fenceRequest
		f        opt.Val[keyspace.TenantFence]
		replayed bool
		want     bool
	}{
		{"a request without a token of a tenant without a fence", without(fenceNone), none, false, false},
		{"a request with a token of a tenant without a fence", with(fenceNone), none, false, true},
		{"a request with the token of the fence", with(fenceNone), fence, false, false},
		{"a request with another token", with(fenceNone), foreign, false, true},
		{"a request without a token of a fenced tenant", without(fenceNone), fence, false, true},
		{"a replay with the token of a tenant without a fence", with(fenceNone), none, true, false},
		{"a replay with another token than the fence", with(fenceNone), foreign, true, true},
		{"FENCE TENANT of a tenant without a fence", with(fenceSet), none, false, false},
		{"FENCE TENANT with the token of the fence", with(fenceSet), fence, false, false},
		{"FENCE TENANT with another token than the fence", with(fenceSet), foreign, false, true},
		{"FENCE TENANT REPLACE of the fence ID of the fence", replace, foreign, false, false},
		{"FENCE TENANT REPLACE of another fence ID", replace, fence, false, true},
		{"FENCE TENANT REPLACE of a tenant without a fence", replace, none, false, true},
		{"FENCE TENANT FORCE", with(fenceForce), foreign, false, false},
		{"UNFENCE TENANT with the token of the fence", with(fenceUnset), fence, false, false},
		{"UNFENCE TENANT with another token", with(fenceUnset), foreign, false, true},
		{"UNFENCE TENANT of a tenant without a fence", with(fenceUnset), none, false, true},
		{"UNFENCE TENANT FORCE without a token", without(fenceUnsetForce), foreign, false, false},
		{"UNFENCE TENANT FORCE with another token", with(fenceUnsetForce), foreign, false, true},
	}
	for _, tc := range cases {
		if got := fenceRefuses(tc.r, tc.f, tc.replayed); got != tc.want {
			t.Errorf("fenceRefuses of %s returned %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestFenceCallerTokenNameValidation(t *testing.T) {
	digest := sha256.Sum256([]byte("tok"))
	adminCaller, err := keyspace.NewFenceCaller(opt.Some("admin"), opt.None[string](), opt.None[string]())
	if err != nil {
		t.Fatal(err)
	}
	opsCaller, err := keyspace.NewFenceCaller(opt.Some("ops"), opt.None[string](), opt.None[string]())
	if err != nil {
		t.Fatal(err)
	}
	makeFence := func(caller keyspace.FenceCaller) opt.Val[keyspace.TenantFence] {
		return opt.Some(keyspace.TenantFence{FenceID: [16]byte{1}, TokenDigest: digest, Caller: caller})
	}
	cases := []struct {
		name     string
		reqTok   opt.Val[string]
		caller   keyspace.FenceCaller
		wantFail bool
	}{
		{"both admin", opt.Some("admin"), adminCaller, false},
		{"both absent", opt.None[string](), keyspace.FenceCaller{}, false},
		{"mismatched name", opt.Some("admin"), opsCaller, true},
		{"missing when authenticated", opt.Some("admin"), keyspace.FenceCaller{}, true},
		{"present when unauthenticated", opt.None[string](), adminCaller, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := &checkcore.HistoryIndex{
				Ops: []history.Op{{
					ID:      0,
					Outcome: history.OK,
					Request: &history.Request{
						Tenant:     opt.Some("t0"),
						FenceToken: opt.Some("tok"),
						TokenName:  tc.reqTok,
						Body:       history.ExecuteTxRequest{Steps: []history.Step{{SQL: "FENCE TENANT FORCE"}}},
					},
				}},
			}
			// Exercise checkFenceWrite directly.
			c := NewChecker(sqlmodel.DefaultTenantLayout())
			var f checkcore.Findings
			fr := fenceRequest{kind: fenceForce, digest: digest, token: true, tokenName: tc.reqTok}
			c.checkFenceWrite(h, &f, 1, 0, "t0", fr, "t0", opt.None[keyspace.TenantFence](), makeFence(tc.caller))
			hasViol := len(f.Violations()) > 0
			if hasViol != tc.wantFail {
				t.Errorf("checkFenceWrite(%s) violations=%v, wantFail=%t", tc.name, f.Violations(), tc.wantFail)
			}
			if tc.wantFail && !strings.Contains(f.Violations()[0].Message, "token_name") {
				t.Errorf("checkFenceWrite(%s) message=%q, want token_name", tc.name, f.Violations()[0].Message)
			}

			// Exercise claimFenceWrite with unmarked entry matching.
			// Populate parsed statement for fenceRequestOf.
			c2 := NewChecker(sqlmodel.DefaultTenantLayout())
			var f2 checkcore.Findings
			idem := &checkcore.IdempotencyIndex{Marker: []int64{0}}
			p, err := syntax.Parse("FENCE TENANT FORCE")
			if err != nil {
				t.Fatal(err)
			}
			h.Statements = [][]syntax.Statement{{p.Statement}}
			c2.claimFenceWrite(h, idem, &f2, 1, "t0", opt.None[keyspace.TenantFence](), makeFence(tc.caller))
			if (len(f2.Violations()) > 0) != tc.wantFail {
				t.Errorf("claimFenceWrite(%s) violations=%v, wantFail=%t", tc.name, f2.Violations(), tc.wantFail)
			}
		})
	}
}
