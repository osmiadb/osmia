package commitrequest_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestFenceTransitionCallerDoesNotMarkChange(t *testing.T) {
	caller, err := keyspace.NewFenceCaller(opt.Some("ops"), opt.None[string](), opt.None[string]())
	if err != nil {
		t.Fatal(err)
	}
	tr := commitrequest.FenceTransition{Caller: caller}
	if tr.Changes() {
		t.Fatalf("FenceTransition{Caller: %+v}.Changes() = true, want false", caller)
	}
}

// digest returns the digest of the fence token made of 32 bytes of b.
func digest(t *testing.T, b byte) fencetoken.Digest {
	t.Helper()
	raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{b}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	d, err := fencetoken.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// DecideFence keeps the rules of FENCE TENANT, UNFENCE TENANT, and the
// fence_token of a transaction, for each form of the statements, each
// token, and a tenant that is fenced or not.
func TestDecideFenceKeepsTheRulesOfTheFence(t *testing.T) {
	a, b := digest(t, 1), digest(t, 2)
	var none fencetoken.Digest
	fenceID, otherID := [16]byte{9}, [16]byte{8}
	fencedA := keyspace.TenantFence{FenceID: fenceID, TokenDigest: a.Sum()}
	type want int
	const (
		ok want = iota
		fenced
		unfenced
		both
		rejectedFenced
		rejectedUnfenced
		invalidState
	)
	plain := commitrequest.FenceTransition{}
	fence := func(s commitrequest.FenceStep) commitrequest.FenceTransition {
		return commitrequest.FenceTransition{Fence: s, Replace: fenceID}
	}
	unfence := func(u commitrequest.UnfenceStep, alone bool) commitrequest.FenceTransition {
		return commitrequest.FenceTransition{Unfence: u, UnfenceAlone: alone}
	}
	for _, c := range []struct {
		name    string
		isFence bool
		token   fencetoken.Digest
		t       commitrequest.FenceTransition
		want    want
	}{
		{"a write without a token on a tenant that is not fenced", false, none, plain, ok},
		{"a write with a token on a tenant that is not fenced", false, a, plain, rejectedUnfenced},
		{"a write without a token on a fenced tenant", true, none, plain, rejectedFenced},
		{"a write with the token of the fence", true, a, plain, ok},
		{"a write with another token", true, b, plain, rejectedFenced},
		{"FENCE TENANT on a tenant that is not fenced", false, a, fence(commitrequest.FencePlain), fenced},
		{"FENCE TENANT with the token of the fence", true, a, fence(commitrequest.FencePlain), ok},
		{"FENCE TENANT with another token", true, b, fence(commitrequest.FencePlain), rejectedFenced},
		{"FENCE TENANT REPLACE on a tenant that is not fenced", false, a, fence(commitrequest.FenceReplace), rejectedUnfenced},
		{"FENCE TENANT REPLACE of the fence ID", true, b, fence(commitrequest.FenceReplace), fenced},
		{"FENCE TENANT REPLACE of the fence ID with the token of the fence", true, a, fence(commitrequest.FenceReplace), ok},
		{"FENCE TENANT REPLACE of another fence ID", true, b, commitrequest.FenceTransition{Fence: commitrequest.FenceReplace, Replace: otherID}, rejectedFenced},
		{"FENCE TENANT FORCE on a tenant that is not fenced", false, a, fence(commitrequest.FenceForce), fenced},
		{"FENCE TENANT FORCE with another token", true, b, fence(commitrequest.FenceForce), fenced},
		{"FENCE TENANT FORCE with the token of the fence", true, a, fence(commitrequest.FenceForce), ok},
		{"UNFENCE TENANT without a token on a tenant that is not fenced", false, none, unfence(commitrequest.UnfencePlain, true), invalidState},
		{"UNFENCE TENANT with a token on a tenant that is not fenced", false, a, unfence(commitrequest.UnfencePlain, true), rejectedUnfenced},
		{"UNFENCE TENANT without a token", true, none, unfence(commitrequest.UnfencePlain, true), rejectedFenced},
		{"UNFENCE TENANT with the token of the fence", true, a, unfence(commitrequest.UnfencePlain, true), unfenced},
		{"UNFENCE TENANT with another token", true, b, unfence(commitrequest.UnfencePlain, true), rejectedFenced},
		{"UNFENCE TENANT FORCE without a token on a tenant that is not fenced", false, none, unfence(commitrequest.UnfenceForce, true), invalidState},
		{"UNFENCE TENANT FORCE with a token on a tenant that is not fenced", false, a, unfence(commitrequest.UnfenceForce, true), rejectedUnfenced},
		{"UNFENCE TENANT FORCE alone without a token", true, none, unfence(commitrequest.UnfenceForce, true), unfenced},
		{"UNFENCE TENANT FORCE after a write without a token", true, none, unfence(commitrequest.UnfenceForce, false), rejectedFenced},
		{"UNFENCE TENANT FORCE with the token of the fence", true, a, unfence(commitrequest.UnfenceForce, false), unfenced},
		{"UNFENCE TENANT FORCE with another token", true, b, unfence(commitrequest.UnfenceForce, true), rejectedFenced},
		{"FENCE TENANT and UNFENCE TENANT on a tenant that is not fenced", false, a, commitrequest.FenceTransition{Fence: commitrequest.FencePlain, Unfence: commitrequest.UnfencePlain}, both},
		{"FENCE TENANT and UNFENCE TENANT with the token of the fence", true, a, commitrequest.FenceTransition{Fence: commitrequest.FencePlain, Unfence: commitrequest.UnfencePlain}, unfenced},
		{"FENCE TENANT and UNFENCE TENANT with another token", true, b, commitrequest.FenceTransition{Fence: commitrequest.FencePlain, Unfence: commitrequest.UnfencePlain}, rejectedFenced},
		{"FENCE TENANT FORCE and UNFENCE TENANT with another token", true, b, commitrequest.FenceTransition{Fence: commitrequest.FenceForce, Unfence: commitrequest.UnfencePlain}, both},
	} {
		cur := keyspace.TenantFence{}
		if c.isFence {
			cur = fencedA
		}
		out, err := commitrequest.DecideFence(cur, c.isFence, commitrequest.FencePrecondition{Token: c.token}, c.t)
		var got want
		var r *commitrequest.FenceRejected
		switch {
		case errors.As(err, &r) && r.InvalidState:
			got = invalidState
		case errors.As(err, &r) && r.Fenced:
			got = rejectedFenced
			if r.FenceID != fenceID {
				t.Errorf("%s: the rejection has the fence ID %x, want %x", c.name, r.FenceID, fenceID)
			}
		case errors.As(err, &r):
			got = rejectedUnfenced
		case err != nil:
			t.Fatalf("%s: %v", c.name, err)
		case out.Fenced && out.Unfenced:
			got = both
		case out.Fenced:
			got = fenced
		case out.Unfenced:
			got = unfenced
		}
		if got != c.want {
			t.Errorf("%s: got the outcome %d, want %d", c.name, got, c.want)
		}
	}
}
