package queryprocessor

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type preparedDefaultBackfill struct {
	colID  catalog.ColumnID
	colPos catalog.ColPos
	expr   bind.EvalExpr
}

type preparedGeneratedBackfill struct {
	colID  catalog.ColumnID
	colPos catalog.ColPos
	expr   bind.EvalExpr
	reads  codec.Need
}

type preparedAutoIncrementBackfill struct {
	colID  catalog.ColumnID
	colPos catalog.ColPos
}

func (p preparedDefaultBackfill) need() codec.Need       { return codec.None() }
func (p preparedGeneratedBackfill) need() codec.Need     { return p.reads }
func (p preparedAutoIncrementBackfill) need() codec.Need { return codec.None() }

func prepareColumnBackfill(cat catalog.Reader, tbl *catalog.Table, tableName string, colID catalog.ColumnID) (preparedBackfill, error) {
	pos, found := tbl.ColumnIndex(colID)
	if !found {
		return nil, fmt.Errorf("the table %d has no column with ID %d", tbl.ID, colID)
	}
	col := tbl.Columns[pos]
	switch {
	case col.Default != nil:
		expr, err := bind.CompileDefault(cat, tbl, tableName, col)
		if err != nil {
			return nil, err
		}
		return preparedDefaultBackfill{colID: colID, colPos: pos, expr: expr}, nil
	case col.Generated != nil:
		expr, err := bind.CompileGenerated(cat, tbl, tableName, col)
		if err != nil {
			return nil, err
		}
		cols, err := bind.GeneratedReads(cat, tbl, tableName, col)
		if err != nil {
			return nil, err
		}
		return preparedGeneratedBackfill{colID: colID, colPos: pos, expr: expr, reads: codec.NewNeed(len(tbl.Columns)).Values(cols).Build()}, nil
	case col.AutoIncrement:
		return preparedAutoIncrementBackfill{colID: colID, colPos: pos}, nil
	default:
		return nil, fmt.Errorf("the column %d of table %d has no DEFAULT, generated expression, or AUTO_INCREMENT", colID, tbl.ID)
	}
}

func (p preparedDefaultBackfill) applyRow(tx *txn.Tx, ct *codec.Table, _, _ []byte, row codec.KVRow, _ keyspace.Tenant, _ []byte, _ dberr.Msg, env *bind.Env) (bool, int, error) {
	return applyColumnBackfill(tx, ct, row, p.colID, p.colPos, func(col catalog.Column, _ []types.Value) (types.Value, error) {
		return bind.EvalDefault(ct.NameIdent, col, p.expr, env.Now, env.IDs)
	})
}

func (p preparedGeneratedBackfill) applyRow(tx *txn.Tx, ct *codec.Table, _, _ []byte, row codec.KVRow, _ keyspace.Tenant, _ []byte, _ dberr.Msg, env *bind.Env) (bool, int, error) {
	return applyColumnBackfill(tx, ct, row, p.colID, p.colPos, func(col catalog.Column, values []types.Value) (types.Value, error) {
		return bind.EvalGenerated(ct.NameIdent, col, p.expr, values, env.Now, env.IDs)
	})
}

func (p preparedAutoIncrementBackfill) applyRow(tx *txn.Tx, ct *codec.Table, _, _ []byte, row codec.KVRow, _ keyspace.Tenant, _ []byte, _ dberr.Msg, _ *bind.Env) (bool, int, error) {
	return applyColumnBackfill(tx, ct, row, p.colID, p.colPos, func(col catalog.Column, values []types.Value) (types.Value, error) {
		mk, err := rowwrite.Counter(*ct, col, values)
		if err != nil {
			return types.Value{}, err
		}
		limit := rowwrite.CounterLimit(col)
		n, err := tx.TakeNumber(mk, limit)
		if err != nil {
			return types.Value{}, err
		}
		if n == 0 {
			return types.Value{}, rowwrite.CounterFull(*ct, col)
		}
		return rowwrite.Number(col, n), nil
	})
}

type txCellLookup struct{ tx *txn.Tx }

func (l txCellLookup) Lookup(key []byte) ([]byte, bool, error) {
	val, found, err := l.tx.Get(nil, key)
	if err != nil {
		return nil, false, err
	}
	if err := l.tx.Account().Pass(len(key) + len(val)); err != nil {
		return nil, false, err
	}
	return val, found, nil
}

func applyColumnBackfill(tx *txn.Tx, ct *codec.Table, row codec.KVRow, colID catalog.ColumnID, colPos catalog.ColPos, compute func(catalog.Column, []types.Value) (types.Value, error)) (bool, int, error) {
	if !row.IsMissing(colID) {
		return false, 0, nil
	}
	values := slices.Clone(row.Values())
	col := ct.Def.Columns[colPos]
	val, err := compute(col, values)
	if err != nil {
		return false, 0, err
	}
	values[colPos] = val
	written := make([]bool, len(ct.Def.Columns))
	written[colPos] = true
	encoded, err := codec.EncodeFrom(*ct, row, values, written, nil, txCellLookup{tx: tx})
	if err != nil {
		return false, 0, err
	}
	wb, err := rowwrite.WriteBackfillColumnRow(tx, ct, row, &encoded)
	if err != nil {
		return false, 0, err
	}
	return true, wb, nil
}

var errLinkTargetFound = errors.New("link target row found")

type preparedLinkValidation struct {
	link        catalog.Link
	cols        []catalog.ColPos
	reads       codec.Need
	targetDef   *catalog.Table
	targetIdent dberr.Ident
}

func (p preparedLinkValidation) need() codec.Need { return p.reads }

func prepareLinkValidation(shardID ids.ShardID, cat catalog.Reader, tbl *catalog.Table, linkID ids.LinkID) (preparedBackfill, error) {
	l, found := tbl.LinkByID(linkID)
	if !found {
		return nil, fmt.Errorf("the table %d has no link with ID %d", tbl.ID, linkID)
	}
	d, dfound, err := readJobDescriptor(shardID, cat, l.TargetTable)
	if err != nil {
		return nil, err
	}
	targetDef, isTbl := d.(*catalog.Table)
	if !dfound || !isTbl {
		return nil, fmt.Errorf("target table %d for link %d on table %d not found", l.TargetTable, linkID, tbl.ID)
	}
	cols := make([]catalog.ColPos, len(l.Columns))
	for i, cid := range l.Columns {
		pos, ok := tbl.ColumnIndex(cid)
		if !ok {
			return nil, fmt.Errorf("link %d on table %d references missing column %d", linkID, tbl.ID, cid)
		}
		cols[i] = pos
	}
	nb := codec.NewNeed(len(tbl.Columns))
	for _, pos := range cols {
		nb.Value(int(pos))
	}
	return preparedLinkValidation{
		link:        l,
		cols:        cols,
		reads:       nb.Build(),
		targetDef:   targetDef,
		targetIdent: dberr.Qualified(l.TargetSchemaIdent(), l.TargetNameIdent()),
	}, nil
}

func (p preparedLinkValidation) applyRow(tx *txn.Tx, ct *codec.Table, _, _ []byte, row codec.KVRow, kt keyspace.Tenant, _ []byte, _ dberr.Msg, _ *bind.Env) (bool, int, error) {
	vals := make([]types.Value, len(p.cols))
	rowVals := row.Values()
	for i, pos := range p.cols {
		v := rowVals[pos]
		if v.IsNull() {
			return false, 0, nil
		}
		vals[i] = v
	}
	targetKT := keyspace.NoTenant()
	if p.targetDef.HasTenant() {
		targetKT = kt
	}
	var found bool
	if p.link.TargetUnique == 0 {
		key, err := codec.BuildRowKey(p.targetDef, targetKT, vals)
		if err != nil {
			return false, 0, err
		}
		_, found, err = tx.Get(nil, key)
		if err != nil {
			return false, 0, err
		}
	} else {
		span, err := codec.BuildUniqueSpan(p.targetDef, p.link.TargetUnique, targetKT, vals)
		if err != nil {
			return false, 0, err
		}
		err = tx.Scan(nil, span.Start, span.End, func(_, _ []byte) error {
			found = true
			return errLinkTargetFound
		})
		if err != nil && !errors.Is(err, errLinkTargetFound) {
			return false, 0, err
		}
	}
	if !found {
		return false, 0, dberr.NewMsg(reasons.ReferenceViolation,
			dberr.Sprintf("a row of the table %s has values of the link %s that match no row of the table %s", ct.NameIdent, dberr.IdentOf(p.link), p.targetIdent),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
			dberr.FieldIdent(reasons.MetadataObjectName, ct.NameIdent),
			dberr.FieldIdent(reasons.MetadataLink, dberr.IdentOf(p.link)))
	}
	return false, 0, nil
}
