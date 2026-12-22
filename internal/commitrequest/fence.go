package commitrequest

import (
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/keyspace"
)

// FenceStep is what the first statement of a transaction does to the fence
// of its tenant: nothing, or one of the forms of FENCE TENANT.
type FenceStep uint8

// The forms of FENCE TENANT.
const (
	// NoFenceStep is a transaction whose first statement is not FENCE
	// TENANT.
	NoFenceStep FenceStep = iota
	// FencePlain is FENCE TENANT: it fences a tenant that is not fenced,
	// and keeps the fence of the same token.
	FencePlain
	// FenceReplace is FENCE TENANT REPLACE <expr>: it takes over the fence
	// whose fence ID is the value of the expression.
	FenceReplace
	// FenceForce is FENCE TENANT FORCE: it takes over any fence, or fences
	// a tenant that is not fenced.
	FenceForce
)

// UnfenceStep is what the last statement of a transaction does to the
// fence of its tenant: nothing, or one of the forms of UNFENCE TENANT.
type UnfenceStep uint8

// The forms of UNFENCE TENANT.
const (
	// NoUnfenceStep is a transaction without UNFENCE TENANT.
	NoUnfenceStep UnfenceStep = iota
	// UnfencePlain is UNFENCE TENANT: it needs the token of the fence.
	UnfencePlain
	// UnfenceForce is UNFENCE TENANT FORCE: it needs no token.
	UnfenceForce
)

// FencePrecondition is what the commit of a transaction of a tenant needs
// of the fence of the tenant: the fence token of its request. Without a
// FENCE TENANT, a transaction with a token commits only while the tenant is
// fenced with that token, and a transaction without one only while the
// tenant is not fenced.
type FencePrecondition struct {
	// Token is the digest of the fence_token of the request, or the zero
	// Digest when the request has none.
	Token fencetoken.Digest
}

// FenceTransition is what the statements of a transaction do to the fence
// of its tenant.
type FenceTransition struct {
	// Fence is the FENCE TENANT of the first statement, or NoFenceStep.
	// Replace is the fence ID of FenceReplace.
	Fence   FenceStep
	Replace [16]byte
	// Unfence is the UNFENCE TENANT of the last statement, or
	// NoUnfenceStep. UnfenceAlone is true when it is also the first
	// statement: only such an UNFENCE TENANT FORCE runs without a token on
	// a fenced tenant.
	Unfence      UnfenceStep
	UnfenceAlone bool
	// Caller is the validated caller identity recorded when the transaction
	// sets or replaces a fence.
	Caller keyspace.FenceCaller
}

// Changes reports whether the statements can change the fence: the
// transaction has FENCE TENANT or UNFENCE TENANT.
func (t FenceTransition) Changes() bool {
	return t.Fence != NoFenceStep || t.Unfence != NoUnfenceStep
}

// HasUnfence reports whether the transaction includes UNFENCE TENANT.
func (t FenceTransition) HasUnfence() bool {
	return t.Unfence != NoUnfenceStep
}

// FenceOutcome is what the commit of a transaction does to the fence of
// its tenant.
type FenceOutcome struct {
	// Fenced is true when the transaction sets a new fence: on a tenant
	// that was not fenced, or in place of the fence of another token. The
	// new fence has a new fence ID. A FENCE TENANT with the token of the
	// fence keeps the fence, its fence ID, and its time.
	Fenced bool
	// Unfenced is true when the transaction ends with no fence.
	Unfenced bool
}

// Writes reports whether the outcome changes the fence.
func (o FenceOutcome) Writes() bool { return o.Fenced || o.Unfenced }

// FenceRejected is the failure of a transaction or a request of a tenant
// whose fence does not let it run. Fenced is true when the tenant is
// fenced, and FenceID is then the ID of the fence. InvalidState is true for
// an UNFENCE TENANT without a token on a tenant that is not fenced: there
// is no fence to remove.
type FenceRejected struct {
	Fenced       bool
	FenceID      [16]byte
	InvalidState bool
}

func (e *FenceRejected) Error() string {
	switch {
	case e.InvalidState:
		return "the tenant is not fenced, so UNFENCE TENANT has no fence to remove"
	case e.Fenced:
		return "the tenant is fenced, and the fence_token of the request does not match the fence"
	}
	return "the tenant is not fenced with the fence_token of the request"
}

// DecideFence decides the fence check of a transaction of one tenant whose
// request has the precondition p, and whose statements make the
// transition t, on the fence cur of the tenant, which fenced tells: it
// returns what the transaction does to the fence, or a FenceRejected. The
// Adjudicator decides with it at the commit, on the fence of the last
// entry. The Query Processor checks with it before the statements, on the
// fence of the snapshot, so a transaction that cannot commit runs no
// statement.
func DecideFence(cur keyspace.TenantFence, fenced bool, p FencePrecondition, t FenceTransition) (FenceOutcome, error) {
	match := fenced && p.Token.Has() && cur.TokenDigest == p.Token.Sum()
	rejected := func(fenced bool) error {
		if !fenced {
			return &FenceRejected{}
		}
		return &FenceRejected{Fenced: true, FenceID: cur.FenceID}
	}
	var out FenceOutcome
	switch t.Fence {
	case FencePlain:
		if fenced && !match {
			return FenceOutcome{}, rejected(true)
		}
		out.Fenced = !fenced
	case FenceReplace:
		if !fenced || cur.FenceID != t.Replace {
			return FenceOutcome{}, rejected(fenced)
		}
		out.Fenced = !match
	case FenceForce:
		out.Fenced = !match
	case NoFenceStep:
		switch {
		case p.Token.Has() && !match:
			return FenceOutcome{}, rejected(fenced)
		case !p.Token.Has() && fenced && (t.Unfence != UnfenceForce || !t.UnfenceAlone):
			return FenceOutcome{}, rejected(true)
		}
	}
	if t.Unfence != NoUnfenceStep {
		if !fenced && t.Fence == NoFenceStep {
			return FenceOutcome{}, &FenceRejected{InvalidState: true}
		}
		out.Unfenced = true
	}
	return out, nil
}
