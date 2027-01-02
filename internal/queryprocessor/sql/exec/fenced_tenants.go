package exec

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Each read of every tenant of a CROSS TENANT query checks the fences of
// its tenant type before it reads, at each run: the read of a correlated
// subquery runs for each row of the query that encloses it, with the
// tenant of that row. The fences are those of the transaction of the
// statement, which holds the snapshot of each Data Shard that the read
// reads (access.ReadFencedTenants). A read that reads the tenants of a list
// alone reads the fence of each of them, on its Data Shard, and another
// read reads the fences of every tenant of its type, which the statement
// then keeps. A scan of the events of every tenant is such another read
// even when WHERE lists the tenants: it reads the events of each tenant
// that is not fenced, and the terms of WHERE then leave out the tenants
// that the list does not hold. A
// query without EXCLUDING FENCED fails with TENANT_FENCED when a fenced
// tenant is in the TenantRange of the read: the tenants that the terms of
// WHERE on the tenant column leave, which a fenced tenant without rows or
// events is in too. Then each read, of each mode, leaves the fenced tenants
// out, so a read with EXCLUDING FENCED gives no row and no event of a
// fenced tenant: an inner read of a fenced tenant gives no row, so EXISTS
// is FALSE and count(*) is 0.
//
// A path that follows a link into a TENANT KEY table across tenants reads
// the tenant of the row that it starts from, which a read of every tenant
// gave, so the tenant passed that read's check of the fences: the path
// checks no fence.

// fenceState owns what a statement knows of the fences of the tenants:
// whether it leaves the fenced tenants out, and the fenced tenants of each
// tenant type that it read, which it holds in the account acct of the
// statement.
//
// # Invariants
//
//   - Full-type fenced sets are cached once per tenant type in sets and held in
//     acct; listed-tenant checks are never cached across reads.
//
//exhaustruct:enforce
type fenceState struct {
	tx        ReadContext
	acct      *account.Statement
	excluding bool
	sets      map[ids.TenantTypeID]access.FencedSet
}

// fencedSet returns the fenced tenants of the tenant type typeID among the
// tenants of ts at the snapshot of the transaction of the statement. For a
// ts that lists its tenants, it reads the fence of each tenant of the list,
// on the Data Shard of the tenant alone, and holds what it read in the
// account that acct gives. Otherwise it returns every fenced tenant of the
// type, which the statement reads once.
func (f *fenceState) fencedSet(typeID ids.TenantTypeID, ts tenantSet, acct func() *account.Statement) (access.FencedSet, error) {
	if set, ok := f.sets[typeID]; ok {
		return set, nil
	}
	if ts.listed {
		ids := make([]string, len(ts.ids))
		for i, id := range ts.ids {
			ids[i], _ = id.Get()
		}
		return access.ReadFencedTenants(f.tx.scanSource(), acct(), typeID, ids)
	}
	set, err := access.ReadFencedTenants(f.tx.scanSource(), f.acct, typeID, nil)
	if err != nil {
		return access.FencedSet{}, err
	}
	if f.sets == nil {
		f.sets = map[ids.TenantTypeID]access.FencedSet{}
	}
	f.sets[typeID] = set
	return set, nil
}

// tenantColumn is the tenant column of a target of a read of every tenant:
// the tenant type, its name, and the kind of the values of the column.
type tenantColumn struct {
	typeID    ids.TenantTypeID
	typeIdent dberr.Ident
	kind      types.Kind
}

// tenantColumnOf returns the tenantColumn of the column c, whose type is a
// tenant type.
func tenantColumnOf(c catalog.Column) tenantColumn {
	typeID, _ := c.Type.NominalTarget().TenantType()
	return tenantColumn{typeID: typeID, typeIdent: c.Type.NominalIdent(), kind: c.Type.ValueType().Kind()}
}

// tenantSet is a TenantRange that a run evaluated: the tenants that a read
// reads. When listed is true, the read reads the tenants of ids alone. A
// tenant is in the set when it is after each bound of lower and before each
// bound of upper too. none is true when the read reads no tenant.
type tenantSet struct {
	none   bool
	listed bool
	ids    []tenant.Key
	lower  []scanplan.Bound[types.Value]
	upper  []scanplan.Bound[types.Value]
}

// evalTenantRange returns the tenants of the TenantRange tr for the row
// left, in env, of a read whose tenant column is col. A value whose
// evaluation fails narrows nothing, as it narrows no range of a scan: the
// statement then evaluates its term on each row. A NULL value, and a value
// that is no tenant ID, such as a STRING that breaks the rule of tenant
// IDs, equal no tenant. It counts a list of tenants in the account that
// acct gives.
func (f *fenceState) evalTenantRange(tr *plan.TenantRange, col tenantColumn, left []types.Value, env *bind.Env, acct func() *account.Statement) (tenantSet, error) {
	var ts tenantSet
	if tr == nil {
		return ts, nil
	}
	list := func(vs []types.Value) error {
		var ids []tenant.Key
		for _, v := range vs {
			if v.IsNull() {
				continue
			}
			if id, err := tenant.Of(col.typeID, v, "a value of the tenant column"); err == nil {
				ids = append(ids, id)
			}
		}
		if ts.listed {
			ids = intersectTenants(ts.ids, ids)
		}
		ts.listed, ts.ids = true, ids
		ts.none = ts.none || len(ids) == 0
		if len(ids) > 1 {
			return acct().Hold(len(ids) * tenantKeySize)
		}
		return nil
	}
	eval := func(x bind.EvalExpr) (types.Value, bool, error) {
		v, err := x.Eval(left, env)
		if err != nil {
			return types.Value{}, false, f.acct.Pass(0)
		}
		return v, true, nil
	}
	for _, xs := range tr.Equal {
		vs := make([]types.Value, 0, len(xs))
		failed := false
		for _, x := range xs {
			v, ok, err := eval(x)
			if err != nil {
				return tenantSet{}, err
			}
			if !ok {
				failed = true
				break
			}
			vs = append(vs, v)
		}
		if failed {
			continue
		}
		if err := list(vs); err != nil {
			return tenantSet{}, err
		}
	}
	for _, x := range tr.Arrays {
		v, ok, err := eval(x)
		if err != nil {
			return tenantSet{}, err
		}
		if !ok {
			continue
		}
		var vs []types.Value
		if !v.IsNull() {
			vs = v.Elems()
		}
		if err := list(vs); err != nil {
			return tenantSet{}, err
		}
	}
	bound := func(bs []scanplan.Bound[bind.EvalExpr]) ([]scanplan.Bound[types.Value], error) {
		var out []scanplan.Bound[types.Value]
		for _, b := range bs {
			v, ok, err := eval(b.Value)
			switch {
			case err != nil:
				return nil, err
			case !ok:
				continue
			case v.IsNull():
				ts.none = true
			}
			out = append(out, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
		}
		return out, nil
	}
	var err error
	if ts.lower, err = bound(tr.Lower); err != nil {
		return tenantSet{}, err
	}
	if ts.upper, err = bound(tr.Upper); err != nil {
		return tenantSet{}, err
	}
	return ts, nil
}

// holds reports whether the tenant id, whose tenant column holds values of
// the kind kind, is in ts.
func (ts tenantSet) holds(id tenant.Key, kind types.Kind) bool {
	if ts.none {
		return false
	}
	if ts.listed && !containsTenant(ts.ids, id) {
		return false
	}
	if len(ts.lower)+len(ts.upper) == 0 {
		return true
	}
	v, ok := id.Value(kind)
	return ok && inBounds(v, ts.lower, ts.upper)
}

// containsTenant reports whether ids holds id.
func containsTenant(ids []tenant.Key, id tenant.Key) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// admitTenants checks the fences of the tenants ts of a read of every
// tenant whose tenant column is col, as admit does, and returns the fenced
// tenants of its tenant type among ts, which the read leaves out.
func (f *fenceState) admitTenants(col tenantColumn, ts tenantSet, acct func() *account.Statement) (access.FencedSet, error) {
	set, err := f.fencedSet(col.typeID, ts, acct)
	if err != nil {
		return access.FencedSet{}, err
	}
	if err := f.admit(col, ts, set); err != nil {
		return access.FencedSet{}, err
	}
	return set, nil
}

// admit checks the tenants ts of a read of every tenant whose tenant column
// is col against the fenced tenants set of its tenant type, which holds the
// fenced tenants among ts at least. Without EXCLUDING FENCED, it fails with
// TENANT_FENCED when ts holds a fenced tenant: for a list of tenants, the
// first fenced tenant of the list, and otherwise the first in the order of
// the keys.
func (f *fenceState) admit(col tenantColumn, ts tenantSet, set access.FencedSet) error {
	if f.excluding || set.Len() == 0 {
		return nil
	}
	if ts.listed {
		for _, id := range ts.ids {
			raw, _ := id.Get()
			if f, fenced := set.Fence(raw); fenced && ts.holds(id, col.kind) {
				return fencedError(col, id, f)
			}
		}
		return nil
	}
	for _, f := range set.Tenants() {
		raw, _ := f.Tenant.ID()
		id, err := tenant.ParseOfKind(col.typeID, col.kind, raw, "the tenant ID of the key of a fence")
		if err != nil {
			return err
		}
		if ts.holds(id, col.kind) {
			return fencedError(col, id, f)
		}
	}
	return nil
}

// fencedError returns the TENANT_FENCED of a CROSS TENANT query that would
// read the tenant id of the tenant column col, which the fence f fences.
func fencedError(col tenantColumn, id tenant.Key, f access.FencedTenant) error {
	return dberr.New(reasons.TenantFenced, "the CROSS TENANT query reads a fenced tenant; narrow the tenant column in WHERE to leave the tenant out, or send the query with CROSS TENANT EXCLUDING FENCED",
		dberr.FieldIdent(reasons.MetadataTenantType, col.typeIdent),
		dberr.FieldIdent(reasons.MetadataTenant, dberr.IdentOf(id)),
		dberr.FieldIdent(reasons.MetadataFenceId, dberr.IdentOf(fencetoken.NewFenceID(f.FenceID))))
}

// eventTenants checks the fences of a read of every tenant of the events e
// of a Stream, a Queue, or a DLQ, whose TenantRange is tr, for the row left,
// in env, as admitTenants does. every and kt are the tenants that the read
// scans: every tenant when every is true, and else the tenant kt alone,
// which a term = on the tenant column gives. Only that term narrows the
// keys of the scan, so a scan of every tenant leaves out every fenced
// tenant of the type, whatever tenants tr leaves: eventTenants then returns
// every fenced tenant of the type. A scan of kt alone leaves out nothing:
// eventTenants then returns no tenant, and ok false when kt is fenced. ok
// is false when the read reads no tenant too.
func (f *fenceState) eventTenants(e *catalog.EventSchema, tr *plan.TenantRange, left []types.Value, env *bind.Env, every bool, kt keyspace.Tenant) (fenced access.FencedSet, ok bool, err error) {
	if !e.HasTenant() {
		return access.FencedSet{}, true, nil
	}
	pos, _ := e.ColumnIndex(e.TenantColumn)
	return f.eventTenantsFor(e.Columns[pos], tr, left, env, every, kt)
}

func (f *fenceState) eventLogTenants(def *catalog.Event, tr *plan.TenantRange, left []types.Value, env *bind.Env, every bool, kt keyspace.Tenant) (fenced access.FencedSet, ok bool, err error) {
	spec, has := def.TenantKey.Get()
	if !has {
		return access.FencedSet{}, true, nil
	}
	pos, _ := def.ColumnIndex(spec.Column)
	return f.eventTenantsFor(def.Columns[pos], tr, left, env, every, kt)
}

func (f *fenceState) eventTenantsFor(colDef catalog.Column, tr *plan.TenantRange, left []types.Value, env *bind.Env, every bool, kt keyspace.Tenant) (fenced access.FencedSet, ok bool, err error) {
	col := tenantColumnOf(colDef)
	scope := f.acct.Scope()
	defer scope.Release()
	acct := func() *account.Statement { return scope }
	set, err := f.evalTenantRange(tr, col, left, env, acct)
	if err != nil || set.none {
		return access.FencedSet{}, false, err
	}
	if !every {
		some, err := f.admitTenants(col, set, acct)
		return access.FencedSet{}, err == nil && !some.Fenced(kt), err
	}
	fenced, err = f.fencedSet(col.typeID, tenantSet{}, nil)
	if err == nil {
		err = f.admit(col, set, fenced)
	}
	if err != nil {
		return access.FencedSet{}, false, err
	}
	return fenced, true, nil
}

// ownerFences checks the fences of a read of the events of the Consumer or
// the Queue o whose TenantRange is tr, as eventTenants does, when the read
// reads every tenant. A read of one tenant checks no fence: the Query of
// its tenant does.
func (f *fenceState) ownerFences(o bind.EventOwner, tr *plan.TenantRange, left []types.Value, env *bind.Env, every bool, kt keyspace.Tenant) (fenced access.FencedSet, ok bool, err error) {
	if !o.Every {
		return access.FencedSet{}, true, nil
	}
	return f.eventTenants(o.Events, tr, left, env, every, kt)
}
