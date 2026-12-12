package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// bindSharedTable validates SHARED clauses in CREATE TABLE and sets t.Shared.
// Duplicate SHARED declarations, SHARED with TENANT KEY, and SHARED on an
// Append-Only table fail with INVALID_REQUEST.
func bindSharedTable(t *catalog.Table, s *syntax.CreateTable, full string) error {
	if len(s.Shares) == 0 {
		return nil
	}
	if len(s.Shares) > 1 {
		//msgcheck:allow full is the qualified name of the table
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s declares SHARED more than once; declare SHARED once", full))
	}
	if s.AppendOnly {
		//msgcheck:allow full is the qualified name of the table
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the Append-Only table %s declares SHARED; only a standard table can be SHARED", full))
	}
	if len(s.TenantKeys) > 0 {
		//msgcheck:allow full is the qualified name of the table
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s declares both TENANT KEY and SHARED; a table cannot declare both", full))
	}
	t.Shared = true
	return nil
}

// checkTableAccess enforces table access boundaries for non-DDL statements:
// a request with a tenant ID accesses TENANT KEY tables and reads SHARED
// standard tables (while rejecting non-SHARED non-tenant tables), and a
// transaction without a tenant ID accesses only non-tenant tables. A Query
// without a tenant ID reads all tables.
func (b *binder) checkTableAccess(t *catalog.Table, full string) error {
	if _, ok := b.tenant.Get(); ok {
		if !t.HasTenant() && !t.Shared {
			//msgcheck:allow full is the qualified name of the table
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("a request with a tenant ID cannot access the non-tenant table %s; send it without a tenant ID", full))
		}
		return nil
	}
	if !b.query && t.HasTenant() {
		//msgcheck:allow full is the qualified name of the table
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("a transaction without a tenant ID cannot access the TENANT KEY table %s; specify a tenant ID on the request or read it with Query", full))
	}
	return nil
}

// checkTableWriteTarget rejects writes and TRUNCATE TABLE against a SHARED
// table from a request with a tenant ID, while leaving reads of SHARED tables
// inside subqueries or INSERT ... SELECT allowed.
func (b *binder) checkTableWriteTarget(name *syntax.ObjectName) error {
	if _, ok := b.tenant.Get(); !ok {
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

func (b *binder) bindInsertAccess(s *syntax.Insert) (Statement, error) {
	if s.DeadLetters != nil {
		return nil, notBuilt("this server does not build INSERT INTO dead_letters()")
	}
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindInsert(s)
}

func (b *binder) bindUpdateAccess(s *syntax.Update) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindUpdate(s)
}

func (b *binder) bindDeleteAccess(s *syntax.Delete) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindDelete(s)
}

func (b *binder) bindTruncateTableAccess(s *syntax.TruncateTable) (Statement, error) {
	if s.Trail {
		return nil, notBuilt("this server does not build TRUNCATE TRAIL")
	}
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	return b.bindTruncateTable(s)
}
