package bind

import (
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// BindAppend binds a structured AppendBatch of a transaction with the
// tenant ID tn: the rows of the columns columns, in that order, to append to
// the Append-Only table table, a name with or without its namespace. It
// binds them as INSERT INTO <table> (<columns>) VALUES binds them, without
// the rows: a column that the batch does not name gets its DEFAULT, or else
// NULL, and the tenant column gets the tenant ID of the transaction when it
// has one. A generated column gets the value of its expression.
//
// It fails with INVALID_REQUEST when the table is a standard table, or when
// columns names a column twice or names a generated column, and with
// OBJECT_NOT_FOUND when the table or a column does not exist.
func BindAppend(c Catalog, tn tenant.ID, table string, columns []string) (*Insert, error) {
	if table == "" {
		return nil, dberr.New(reasons.InvalidRequest, "the AppendBatch names no table; set the field table to the name of an Append-Only table")
	}
	name := &syntax.ObjectName{Name: &syntax.Ident{Name: table}}
	if i := strings.LastIndexByte(table, '.'); i >= 0 {
		name = &syntax.ObjectName{Schema: &syntax.Ident{Name: table[:i]}, Name: &syntax.Ident{Name: table[i+1:]}}
	}
	b := &binder{catalog: c, tenant: tn}
	t, err := b.writtenTable(name)
	if err != nil {
		return nil, err
	}
	if !t.Def.AppendOnly {
		//msgcheck:allow the name of a table is allowed in an error
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s is a standard table, and a structured AppendBatch appends to an Append-Only table; write the rows with INSERT", t.Name))
	}
	if t.Checks, err = b.rowChecks(t); err != nil {
		return nil, err
	}
	idents := make([]*syntax.Ident, len(columns))
	for i, c := range columns {
		idents[i] = &syntax.Ident{Name: c}
	}
	targets, err := insertColumns(idents, t)
	if err != nil {
		return nil, err
	}
	out := &Insert{Table: t}
	if out.Targets, out.Tenant, err = b.fillTenant(t, targets); err != nil {
		return nil, err
	}
	if out.Defaults, err = b.insertDefaults(t, out.Targets); err != nil {
		return nil, err
	}
	if out.Generated, err = b.generatedColumns(t); err != nil {
		return nil, err
	}
	return out, nil
}
