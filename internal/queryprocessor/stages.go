package queryprocessor

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A statement passes through four stages: the parser turns the text into a
// syntax tree, bind turns the names into objects with the catalog of the
// transaction, the planner chooses the reads, and the executor runs the
// plan with the values of the parameters and the tenant of the transaction.
// Only the executor reads the values of the parameters and the tenant ID,
// and only bind reads names. So the plan of bind and the planner serves
// each request with the same text, catalog version, TenantScope, and kind,
// and the cache of plans keeps it (plancache.go).

// bindSource is what bind reads of the transaction in which a statement
// runs: the catalog from which the statement takes the names and the
// definitions that it only uses, the catalog at the snapshot without the
// writes of the transaction, the reads of the keys of the catalog for the
// statements that change the definitions, the catalog version of the
// snapshot, whether the transaction wrote the catalog, and the tenant,
// whose TenantScope bind takes.
type bindSource interface {
	Get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	Catalog() catalog.Reader
	SnapshotCatalog() catalog.Reader
	CatalogVersion() logentry.LSN
	WroteCatalog() bool
	Tenant() tenant.Key
}

// prepared is a statement ready for one run: its plan, its bound parameter
// table, and the values of its parameters with the OPTIONAL items that its
// request omits. A run with crossed true runs in the tenant filler, as the
// defect defectCrossesTenants says.
type prepared struct {
	plan    plan.Plan
	params  bind.ParamTable
	values  *bind.ParamValues
	crossed bool
	filler  tenant.Key
}

// lookupPlan returns the cachedPlan for parsed in tx, reusing reuse when tx
// has the same catalog version and has not written the catalog.
func (c *planCache) lookupPlan(tx bindSource, parsed *syntax.Parsed, req bind.Request, reuse *reusedPlan) (cachedPlan, error) {
	if reuse != nil && reuse.cp.cached && reuse.version == tx.CatalogVersion() && !tx.WroteCatalog() {
		c.reuses.Add(1)
		return reuse.cp, nil
	}
	cp, err := c.lookup(tx, parsed, req)
	if err != nil {
		return cachedPlan{}, err
	}
	if reuse != nil {
		*reuse = reusedPlan{version: tx.CatalogVersion(), cp: cp}
	}
	return cp, nil
}

// prepare returns the parsed statement ready to run in tx, with its plan
// from the cache c, or from a bind of the request req in the catalog of tx
// that uses only static SQL and schema context. The Scope of req is the
// TenantScope of the tenant of tx. It checks the named parameters params of
// the request against the parameters of the statement, as
// CachedBound.values says. A batch passes the plan of the statement in
// its run before in reuse, which it takes when tx has the same catalog
// version: the plan is the one that the cache gives, without the lookup.
// prepare then sets reuse to the plan of this run. reuse is nil outside a
// batch.
func (c *planCache) prepare(tx bindSource, parsed *syntax.Parsed, params ParamMap, req bind.Request, reuse *reusedPlan) (prepared, error) {
	cp, err := c.lookupPlan(tx, parsed, req, reuse)
	if err != nil {
		return prepared{}, err
	}
	values, err := cp.bound.values(params)
	if err != nil {
		return prepared{}, err
	}
	return prepared{plan: cp.bound.Plan, params: cp.bound.Params, values: values, crossed: cp.crossed, filler: cp.filler}, nil
}

// reusedPlan is the plan of a step of a batch in a run of the batch, with
// the catalog version of the snapshot of the run.
type reusedPlan struct {
	version logentry.LSN
	cp      cachedPlan
}
