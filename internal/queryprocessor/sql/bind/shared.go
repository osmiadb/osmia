package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// checkTableAccess enforces the tables that a statement of each mode of a
// request reads and writes:
//
//   - A request with a tenant accesses the TENANT KEY tables of the tenant
//     type of its tenant, and reads the SHARED tables. It cannot access a
//     TENANT KEY table of another tenant type, or a GLOBAL table.
//   - A CROSS TENANT query reads the TENANT KEY tables of every tenant type,
//     and the SHARED tables. It cannot read a GLOBAL table. Each TENANT KEY
//     table is a target of the query across tenants.
//   - Any other request, without a tenant, accesses the GLOBAL and SHARED
//     tables. It cannot access a TENANT KEY table.
//
// The checks are static: they depend on the definition of t alone, and not
// on the rows. across reports whether t is a target of a CROSS TENANT
// query, which the caller records with readsAcross.
func (b stmtBinder) checkTableAccess(t *catalog.Table, full string) (across bool, err error) {
	fullID := qualifiedIdent(full)
	if typeID, has := b.s.cfg.scope.TenantType.Get(); has {
		switch {
		case t.HasTenant() && t.TenantTypeID() != typeID:
			return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the TENANT KEY table %s has the tenant type %s, and the tenant of the request has another tenant type; a request with a tenant accesses only the TENANT KEY tables of its tenant type", fullID, tenantTypeIdent(t)))
		case !t.HasTenant() && !t.Shared:
			return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a request with a tenant ID cannot access the non-tenant table %s; send it without a tenant ID", fullID))
		}
		return false, nil
	}
	if b.s.ec.cross {
		if !t.HasTenant() && !t.Shared && !b.s.ec.job {
			return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a CROSS TENANT query cannot read the GLOBAL table %s; read it with a query without CROSS TENANT", fullID))
		}
		return t.HasTenant(), nil
	}
	if t.HasTenant() {
		return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a request without a tenant cannot access the TENANT KEY table %s; specify the tenant on the request, or read the rows of every tenant with CROSS TENANT on Query", fullID))
	}
	return false, nil
}

// readsAcross records that the statement reads a target of a CROSS TENANT
// query when across is true.
func (o *stmtOutput) readsAcross(across bool) {
	if across {
		o.crossTargets++
	}
}

// tenantTypeIdent returns the name of the tenant type of t, which has a
// tenant column, with its namespace.
func tenantTypeIdent(t *catalog.Table) dberr.Ident {
	pos, _ := t.ColumnIndex(t.TenantColumn)
	target := t.Columns[pos].Type.NominalTarget()
	return dberr.Qualified(nameIdent("schema", target.Schema), nameIdent("type", target.Name))
}

// checkTableWriteTarget rejects writes and TRUNCATE TABLE against a SHARED
// table from a request with a tenant ID, while leaving reads of SHARED tables
// inside subqueries or INSERT ... SELECT allowed.
func (b dmlBinder) checkTableWriteTarget(name *syntax.ObjectName) error {
	if !b.s.cfg.scope.TenantType.IsSome() {
		return nil
	}
	t, schema, err := table(name, b.s.cfg.catalog.Uses)
	if err != nil {
		return err
	}
	if t.Shared {
		fullID := dberr.Qualified(nameIdent("schema", schema), dberr.IdentOf(name.Name))
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a request with a tenant ID cannot write to the SHARED table %s; send it without a tenant ID", fullID))
	}
	return nil
}

func (b dmlBinder) bindInsertAccess(s *syntax.Insert) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindInsert(s)
}

func (b dmlBinder) bindUpdateAccess(s *syntax.Update) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindUpdate(s)
}

func (b dmlBinder) bindDeleteAccess(s *syntax.Delete) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindDelete(s)
}

func (b dmlBinder) bindTruncateTableAccess(s *syntax.TruncateTable) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindTruncateTable(s)
}
