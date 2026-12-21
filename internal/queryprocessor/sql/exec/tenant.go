package exec

import (
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/drain"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// tenantAdmin executes tenant purge and fence administration statements using
// only TenantAdminContext and read-only drain checking capabilities.
//
//exhaustruct:enforce
type tenantAdmin struct {
	tx          TenantAdminContext
	drainReader drain.Reader
	catalog     catalog.Reader
	tenant      tenant.Key
}

func newTenantAdmin(tx Txn) tenantAdmin {
	return tenantAdmin{
		tx:          tx,
		drainReader: tx,
		catalog:     tx.Catalog(),
		tenant:      tx.Tenant(),
	}
}

// fenceTenant runs the plan p of a FENCE TENANT: it records the form of the
// statement, and the fence ID of REPLACE, in the transaction. The commit
// decides the fence on the state at the commit, and the statement returns
// no row.
func (ta tenantAdmin) fenceTenant(p *plan.FenceTenant, env *bind.Env) (Result, error) {
	step, replace := commitrequest.FencePlain, [16]byte{}
	switch {
	case p.Force:
		step = commitrequest.FenceForce
	case p.Replace.IsSome():
		rep, _ := p.Replace.Get()
		v, err := rep.Eval(nil, env)
		if err != nil {
			return Result{}, err
		}
		if v.IsNull() {
			return Result{}, dberr.New(reasons.InvalidValue, "the fence ID of FENCE TENANT REPLACE is NULL; write the fence_id of the fence to take over, which system.tenant_fences and the metadata fenceId of TENANT_FENCED show")
		}
		step, replace = commitrequest.FenceReplace, [16]byte(v.AsUUID())
	}
	return Result{}, ta.tx.FenceTenant(step, replace)
}

// unfenceTenant runs the plan p of an UNFENCE TENANT: it records the form of
// the statement in the transaction, which removes the fence at the commit.
// The statement returns no row.
func (ta tenantAdmin) unfenceTenant(p *plan.UnfenceTenant) (Result, error) {
	step := commitrequest.UnfencePlain
	if p.Force {
		step = commitrequest.UnfenceForce
	}
	return Result{}, ta.tx.UnfenceTenant(step)
}
