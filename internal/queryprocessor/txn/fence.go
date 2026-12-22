package txn

import (
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// fenceState holds the fence precondition required at commit, the lazy
// resolver for the validated caller identity of FENCE TENANT, and the fence
// transition recorded by FENCE TENANT / UNFENCE TENANT statements.
type fenceState struct {
	precondition  opt.Val[commitrequest.FencePrecondition]
	resolveCaller func() (keyspace.FenceCaller, error)
	transition    commitrequest.FenceTransition
}

// A transaction of a tenant checks the fence of its tenant (FENCE TENANT).
// RequireFence gives it the fence_token of its request, and the commit
// request of the transaction then has a FencePrecondition with it, which
// the Adjudicator decides on the fence of the last entry. FENCE TENANT and
// UNFENCE TENANT record the transition of the fence in the transaction:
// FENCE TENANT runs only as the first statement, and nothing runs after
// UNFENCE TENANT, which makes it the last.

// RequireFence makes the commit of t check the fence of its tenant, with the
// digest token of the fence_token of its request, or the zero Digest when
// the request has none. resolveCaller is called only when FENCE TENANT runs
// to obtain the validated caller identity recorded on the fence; a nil
// resolveCaller fails FENCE TENANT with INTERNAL.
func (t *Tx) RequireFence(token fencetoken.Digest, resolveCaller func() (keyspace.FenceCaller, error)) {
	t.fence.precondition = opt.Some(commitrequest.FencePrecondition{Token: token})
	t.fence.resolveCaller = resolveCaller
}

// FencePrecondition returns what the commit of t needs of the fence of its
// tenant, and ok is false when t checks no fence. FenceTransition returns
// what the statements of t did to the fence.
func (t *Tx) FencePrecondition() (p commitrequest.FencePrecondition, ok bool) {
	return t.fence.precondition.Get()
}

// FenceTransition returns what the statements of t did to the fence of its
// tenant.
func (t *Tx) FenceTransition() commitrequest.FenceTransition { return t.fence.transition }

// FenceTenant records the FENCE TENANT of the first statement of t, in the
// form step with the fence ID replace of REPLACE.
func (t *Tx) FenceTenant(step commitrequest.FenceStep, replace [16]byte) error {
	pre, ok := t.fence.precondition.Get()
	if !ok {
		return errors.New("FENCE TENANT runs in a transaction that checks no fence")
	}
	if t.step != 0 {
		return dberr.New(reasons.InvalidRequest, "FENCE TENANT is not the first statement of the transaction; send it as the first statement")
	}
	if !pre.Token.Has() {
		return dberr.New(reasons.InvalidRequest, "FENCE TENANT runs in a request without a fence_token; make a fence token with osmia auth keygen --fence, and send it in the field fence_token of the request")
	}
	if t.fence.resolveCaller == nil {
		return dberr.Internal(errors.New("fence caller resolver is required"))
	}
	caller, err := t.fence.resolveCaller()
	if err != nil {
		return err
	}
	t.fence.transition.Fence, t.fence.transition.Replace, t.fence.transition.Caller = step, replace, caller
	return nil
}

// UnfenceTenant records the UNFENCE TENANT of the statement of t that runs,
// in the form step. It is the last statement of t.
func (t *Tx) UnfenceTenant(step commitrequest.UnfenceStep) error {
	if _, ok := t.fence.precondition.Get(); !ok {
		return errors.New("UNFENCE TENANT runs in a transaction that checks no fence")
	}
	t.fence.transition.Unfence, t.fence.transition.UnfenceAlone = step, t.step == 0
	return nil
}
