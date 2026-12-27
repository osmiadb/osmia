package queryprocessor

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type preparedCheckValidation struct {
	check bind.Check
	reads codec.Need
}

func (p preparedCheckValidation) need() codec.Need { return p.reads }

func (p preparedCheckValidation) applyRow(_ *txn.Tx, ct *codec.Table, _, _ []byte, row codec.KVRow, _ keyspace.Tenant, _ []byte, _ dberr.Msg, _ *bind.Env) (bool, int, error) {
	return false, 0, bind.EvalCheck(ct.NameIdent, p.check, row.Values())
}

type preparedColumnValidation struct {
	colPos    catalog.ColPos
	writeType types.Type
	reads     codec.Need
}

func (p preparedColumnValidation) need() codec.Need { return p.reads }

func (p preparedColumnValidation) applyRow(_ *txn.Tx, ct *codec.Table, _, _ []byte, row codec.KVRow, _ keyspace.Tenant, _ []byte, _ dberr.Msg, _ *bind.Env) (bool, int, error) {
	col := ct.Def.Columns[p.colPos]
	return false, 0, codec.CheckWriteValue(*ct, col, p.writeType, row.Values()[p.colPos])
}

type preparedOnDeleteValidation struct {
	table bind.Table
	reads codec.Need
}

func (p preparedOnDeleteValidation) need() codec.Need { return p.reads }

func (p preparedOnDeleteValidation) applyRow(tx *txn.Tx, ct *codec.Table, _, _ []byte, row codec.KVRow, kt keyspace.Tenant, _ []byte, _ dberr.Msg, env *bind.Env) (bool, int, error) {
	var tn tenant.Key
	if id, has := kt.ID(); has {
		var err error
		tn, err = tenant.Parse(kt.TypeID(), id, "the tenant ID of the delete hook validation")
		if err != nil {
			return false, 0, err
		}
	}
	return false, 0, exec.ValidateRowDeleteHooks(tx.Account().Statement(), p.table, *ct, row.Row(), tn, env)
}

func prepareCheckValidation(cat catalog.Reader, tbl *catalog.Table, tableName string, constraintID ids.ConstraintID) (preparedBackfill, error) {
	i := slices.IndexFunc(tbl.Checks, func(c catalog.Check) bool { return c.ID == constraintID })
	if i < 0 {
		return nil, fmt.Errorf("the table %d has no CHECK constraint with ID %d", tbl.ID, constraintID)
	}
	compiled, err := bind.CompileCheck(cat, tbl, tableName, tbl.Checks[i])
	if err != nil {
		return nil, err
	}
	cols, err := bind.CheckReads(cat, tbl, tableName, tbl.Checks[i])
	if err != nil {
		return nil, err
	}
	return preparedCheckValidation{check: compiled, reads: codec.NewNeed(len(tbl.Columns)).Values(cols).Build()}, nil
}

func prepareColumnValidation(tbl *catalog.Table, colID catalog.ColumnID) (preparedBackfill, error) {
	pos, found := tbl.ColumnIndex(colID)
	if !found {
		return nil, fmt.Errorf("the table %d has no column with ID %d", tbl.ID, colID)
	}
	writeType, err := catalog.WriteColumnType(tbl, colID)
	if err != nil {
		return nil, err
	}
	return preparedColumnValidation{colPos: pos, writeType: writeType, reads: codec.NewNeed(len(tbl.Columns)).Value(int(pos)).Build()}, nil
}

func prepareOnDeleteValidation(cat catalog.Reader, scan catalog.Scan, tbl *catalog.Table, tableName string, tableIdent dberr.Ident, hookID ids.DeleteHookID) (preparedBackfill, error) {
	if !slices.ContainsFunc(tbl.OnDeleteEmits, func(h catalog.OnDeleteEmit) bool { return h.ID == hookID }) {
		return nil, fmt.Errorf("the table %d has no delete hook with ID %d", tbl.ID, hookID)
	}
	bc := bind.Catalog{Uses: cat, Reads: cat, Snapshot: cat, Scan: scan}
	hooks, err := bind.CompileDeleteHooks(bc, tbl, tableName, false)
	if err != nil {
		return nil, err
	}
	nb := codec.NewNeed(len(tbl.Columns))
	rowwrite.AddWriteOldColumns(nb, codec.Table{Def: tbl})
	for _, h := range hooks {
		if tf, ok := h.TenantFill.Get(); ok {
			nb.Value(int(tf.Src))
		}
		for _, cid := range h.SourceReads {
			if pos, ok := tbl.ColumnIndex(cid); ok {
				nb.Value(int(pos))
			}
		}
	}
	schema, object := catalog.SplitName(tableName)
	return preparedOnDeleteValidation{
		table: bind.Table{
			TableRef: catalog.TableRef{
				Def:       tbl,
				Name:      tableName,
				NameIdent: tableIdent,
			},
			Schema:      schema,
			Object:      object,
			DeleteHooks: hooks,
		},
		reads: nb.Build(),
	}, nil
}
