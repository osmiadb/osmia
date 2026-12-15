package txn

import (
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// A transaction of a tenant checks the fence of its tenant (FENCE TENANT).
// CheckFence gives it the fence_token of its request, and the commit
// request of the transaction then has a FencePrecondition with it, which
// the Adjudicator decides on the fence of the last entry. FENCE TENANT and
// UNFENCE TENANT record the transition of the fence in the transaction:
// FENCE TENANT runs only as the first statement, and nothing runs after
// UNFENCE TENANT, which makes it the last.

// CheckFence makes the commit of t check the fence of its tenant, with the
// digest token of the fence_token of its request, or the zero Digest when
// the request has none.
func (t *Tx) CheckFence(token fencetoken.Digest) {
	t.fence = &commitrequest.FencePrecondition{Token: token}
}

// FencePrecondition returns what the commit of t needs of the fence of its
// tenant, and ok is false when t checks no fence. FenceTransition returns
// what the statements of t did to the fence.
func (t *Tx) FencePrecondition() (p commitrequest.FencePrecondition, ok bool) {
	if t.fence == nil {
		return commitrequest.FencePrecondition{}, false
	}
	return *t.fence, true
}

// FenceTransition returns what the statements of t did to the fence of its
// tenant.
func (t *Tx) FenceTransition() commitrequest.FenceTransition { return t.fenceTr }

// Unfenced reports whether a statement of t was UNFENCE TENANT: no
// statement runs after it.
func (t *Tx) Unfenced() bool { return t.fenceTr.Unfence != commitrequest.NoUnfenceStep }

// FenceTenant records the FENCE TENANT of the first statement of t, in the
// form step with the fence ID replace of REPLACE.
func (t *Tx) FenceTenant(step commitrequest.FenceStep, replace [16]byte) error {
	if t.fence == nil {
		return errors.New("FENCE TENANT runs in a transaction that checks no fence")
	}
	if t.step != 0 {
		return dberr.New(reasons.InvalidRequest, "FENCE TENANT is not the first statement of the transaction; send it as the first statement")
	}
	if !t.fence.Token.Has() {
		return dberr.New(reasons.InvalidRequest, "FENCE TENANT runs in a request without a fence_token; make a fence token with osmia auth keygen --fence, and send it in the field fence_token of the request")
	}
	t.fenceTr.Fence, t.fenceTr.Replace = step, replace
	return nil
}

// UnfenceTenant records the UNFENCE TENANT of the statement of t that runs,
// in the form step. It is the last statement of t.
func (t *Tx) UnfenceTenant(step commitrequest.UnfenceStep) error {
	if t.fence == nil {
		return errors.New("UNFENCE TENANT runs in a transaction that checks no fence")
	}
	t.fenceTr.Unfence, t.fenceTr.UnfenceAlone = step, t.step == 0
	return nil
}
