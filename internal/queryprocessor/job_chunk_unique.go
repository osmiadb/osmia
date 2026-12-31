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
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

type preparedBackfill interface {
	need() codec.Need
	applyRow(tx *txn.Tx, ct *codec.Table, rowKey, rawVal []byte, row codec.KVRow, kt keyspace.Tenant, pkBytes []byte, which dberr.Msg, env *bind.Env) (rewroteRow bool, writeBytes int, err error)
}

type preparedIndexBackfill struct {
	spec  codec.BitmapIndexSpec
	reads codec.Need
}

func (p preparedIndexBackfill) need() codec.Need { return p.reads }

func (p preparedIndexBackfill) applyRow(tx *txn.Tx, ct *codec.Table, rowKey, rawVal []byte, row codec.KVRow, kt keyspace.Tenant, pkBytes []byte, which dberr.Msg, _ *bind.Env) (bool, int, error) {
	return rowwrite.WriteBackfillIndexRow(tx, func(k []byte) ([]byte, bool, error) {
		return tx.Get(nil, k)
	}, ct, p.spec, rowKey, rawVal, row.Values(), row.RowID(), kt, pkBytes, which)
}

type preparedUniqueBackfill struct {
	unique catalog.Unique
	reads  codec.Need
}

func (p preparedUniqueBackfill) need() codec.Need { return p.reads }

func (p preparedUniqueBackfill) applyRow(tx *txn.Tx, ct *codec.Table, _, _ []byte, row codec.KVRow, _ keyspace.Tenant, _ []byte, which dberr.Msg, _ *bind.Env) (bool, int, error) {
	wb, err := rowwrite.WriteBackfillUniqueRow(tx, func(k []byte) ([]byte, bool, error) {
		return tx.Get(nil, k)
	}, ct, p.unique, row.Values(), which)
	return false, wb, err
}

func prepareBackfillTarget(shardID ids.ShardID, cat catalog.Reader, scan catalog.Scan, tbl *catalog.Table, tableName string, tableIdent dberr.Ident, target PendingDDLTarget) (preparedBackfill, error) {
	switch t := target.(type) {
	case BackfillIndexTarget:
		spec, err := codec.BitmapIndexByID(tbl, t.IndexID)
		if err != nil {
			return nil, err
		}
		return preparedIndexBackfill{spec: spec, reads: codec.NewNeed(len(tbl.Columns)).Value(spec.ColPos).Build()}, nil
	case BackfillUniqueTarget:
		i := slices.IndexFunc(tbl.Uniques, func(u catalog.Unique) bool { return u.ID == t.ConstraintID })
		if i < 0 {
			return nil, fmt.Errorf("the table %d has no unique constraint with ID %d", tbl.ID, t.ConstraintID)
		}
		nb := codec.NewNeed(len(tbl.Columns))
		for _, cid := range tbl.Uniques[i].Columns {
			if pos, ok := tbl.ColumnIndex(cid); ok {
				nb.Value(int(pos))
			}
		}
		return preparedUniqueBackfill{unique: tbl.Uniques[i], reads: nb.Build()}, nil
	case ValidateCheckTarget:
		return prepareCheckValidation(cat, tbl, tableName, t.ConstraintID)
	case ValidateNotNullTarget:
		return prepareColumnValidation(tbl, t.ColumnID)
	case ValidateColumnTenantTypeTarget:
		return prepareColumnValidation(tbl, t.ColumnID)
	case BackfillColumnTarget:
		return prepareColumnBackfill(cat, tbl, tableName, t.ColumnID)
	case ValidateLinkTarget:
		return prepareLinkValidation(shardID, cat, tbl, t.LinkID)
	case ValidateOnDeleteTarget:
		return prepareOnDeleteValidation(cat, scan, tbl, tableName, tableIdent, t.HookID)
	default:
		return nil, fmt.Errorf("unknown backfill target %T", target)
	}
}
