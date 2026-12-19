package fencecheck

import (
	"crypto/sha256"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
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
