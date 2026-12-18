package bind

import (
	"fmt"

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
func (b binder) checkTableAccess(t *catalog.Table, full string) (across bool, err error) {
	if b.scope.HasTenant {
		switch {
		case t.HasTenant() && t.TenantTypeID() != b.scope.TenantTypeID:
			//msgcheck:allow the message holds the names of a table and of its tenant type, which the rule allows
			return false, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the TENANT KEY table %s has the tenant type %s, and the tenant of the request has another tenant type; a request with a tenant accesses only the TENANT KEY tables of its tenant type", full, tenantTypeName(t)))
		case !t.HasTenant() && !t.Shared:
			//msgcheck:allow full is the qualified name of the table
			return false, dberr.New(reasons.InvalidRequest, fmt.Sprintf("a request with a tenant ID cannot access the non-tenant table %s; send it without a tenant ID", full))
		}
		return false, nil
	}
	if b.cross {
		if !t.HasTenant() && !t.Shared {
			//msgcheck:allow full is the qualified name of the table
			return false, dberr.New(reasons.InvalidRequest, fmt.Sprintf("a CROSS TENANT query cannot read the GLOBAL table %s; read it with a query without CROSS TENANT", full))
		}
		return t.HasTenant(), nil
	}
	if t.HasTenant() {
		//msgcheck:allow full is the qualified name of the table
		return false, dberr.New(reasons.InvalidRequest, fmt.Sprintf("a request without a tenant cannot access the TENANT KEY table %s; specify the tenant on the request, or read the rows of every tenant with CROSS TENANT on Query", full))
	}
	return false, nil
}

// readsAcross records that the statement reads a target of a CROSS TENANT
// query when across is true.
func (b binder) readsAcross(across bool) {
	if across {
		b.crossTargets++
	}
}

// tenantTypeName returns the name of the tenant type of t, which has a
// tenant column, with its namespace.
func tenantTypeName(t *catalog.Table) string {
	pos, _ := t.ColumnIndex(t.TenantColumn)
	target := t.Columns[pos].Type.NominalTarget()
	return target.Schema + "." + target.Name
}

// checkTableWriteTarget rejects writes and TRUNCATE TABLE against a SHARED
// table from a request with a tenant ID, while leaving reads of SHARED tables
// inside subqueries or INSERT ... SELECT allowed.
func (b binder) checkTableWriteTarget(name *syntax.ObjectName) error {
	if !b.scope.HasTenant {
		return nil
	}
	t, schema, err := table(name, b.catalog.Uses)
	if err != nil {
		return err
	}
	if t.Shared {
		full := schema + "." + name.Name.Name
		//msgcheck:allow full is the qualified name of the table
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("a request with a tenant ID cannot write to the SHARED table %s; send it without a tenant ID", full))
	}
	return nil
}

func (b binder) bindInsertAccess(s *syntax.Insert) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindInsert(s)
}

func (b binder) bindUpdateAccess(s *syntax.Update) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindUpdate(s)
}

func (b binder) bindDeleteAccess(s *syntax.Delete) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindDelete(s)
}

func (b binder) bindTruncateTableAccess(s *syntax.TruncateTable) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindTruncateTable(s)
}
