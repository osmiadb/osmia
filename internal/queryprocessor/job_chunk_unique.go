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
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type preparedBackfill interface {
	applyRow(tx *txn.Tx, ct *codec.Table, rowKey, rawVal []byte, values []types.Value, rowID ids.RowID, kt keyspace.Tenant, pkBytes []byte, which dberr.Msg) (rewroteRow bool, writeBytes int, err error)
}

type preparedIndexBackfill struct {
	spec codec.BitmapIndexSpec
}

func (p preparedIndexBackfill) applyRow(tx *txn.Tx, ct *codec.Table, rowKey, rawVal []byte, values []types.Value, rowID ids.RowID, kt keyspace.Tenant, pkBytes []byte, which dberr.Msg) (bool, int, error) {
	return rowwrite.WriteBackfillIndexRow(tx, func(k []byte) ([]byte, bool, error) {
		return tx.Get(nil, k)
	}, ct, p.spec, rowKey, rawVal, values, rowID, kt, pkBytes, which)
}

type preparedUniqueBackfill struct {
	unique catalog.Unique
}

func (p preparedUniqueBackfill) applyRow(tx *txn.Tx, ct *codec.Table, _, _ []byte, values []types.Value, _ ids.RowID, _ keyspace.Tenant, _ []byte, which dberr.Msg) (bool, int, error) {
	wb, err := rowwrite.WriteBackfillUniqueRow(tx, func(k []byte) ([]byte, bool, error) {
		return tx.Get(nil, k)
	}, ct, p.unique, values, which)
	return false, wb, err
}

func prepareBackfillTarget(cat catalog.Reader, tbl *catalog.Table, tableName string, target PendingDDLTarget) (preparedBackfill, error) {
	switch t := target.(type) {
	case BackfillIndexTarget:
		spec, err := codec.BitmapIndexByID(tbl, t.IndexID)
		if err != nil {
			return nil, err
		}
		return preparedIndexBackfill{spec: spec}, nil
	case BackfillUniqueTarget:
		i := slices.IndexFunc(tbl.Uniques, func(u catalog.Unique) bool { return u.ID == t.ConstraintID })
		if i < 0 {
			return nil, fmt.Errorf("the table %d has no unique constraint with ID %d", tbl.ID, t.ConstraintID)
		}
		return preparedUniqueBackfill{unique: tbl.Uniques[i]}, nil
	case ValidateCheckTarget:
		return prepareCheckValidation(cat, tbl, tableName, t.ConstraintID)
	case ValidateNotNullTarget:
		return prepareColumnValidation(tbl, t.ColumnID)
	case ValidateColumnTenantTypeTarget:
		return prepareColumnValidation(tbl, t.ColumnID)
	default:
		return nil, fmt.Errorf("unknown backfill target %T", target)
	}
}
