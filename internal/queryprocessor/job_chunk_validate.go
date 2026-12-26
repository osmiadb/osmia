package queryprocessor

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
