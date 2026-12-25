package queryprocessor

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type preparedCheckValidation struct {
	check bind.Check
}

func (p preparedCheckValidation) applyRow(_ *txn.Tx, ct *codec.Table, _, _ []byte, values []types.Value, _ ids.RowID, _ keyspace.Tenant, _ []byte, _ dberr.Msg) (bool, int, error) {
	return false, 0, bind.EvalCheck(ct.NameIdent, p.check, values)
}

type preparedColumnValidation struct {
	colPos    catalog.ColPos
	writeType types.Type
}

func (p preparedColumnValidation) applyRow(_ *txn.Tx, ct *codec.Table, _, _ []byte, values []types.Value, _ ids.RowID, _ keyspace.Tenant, _ []byte, _ dberr.Msg) (bool, int, error) {
	col := ct.Def.Columns[p.colPos]
	return false, 0, codec.CheckWriteValue(*ct, col, p.writeType, values[p.colPos])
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
	return preparedCheckValidation{check: compiled}, nil
}

func prepareColumnValidation(tbl *catalog.Table, colID catalog.ColumnID) (preparedBackfill, error) {
	pos, found := tbl.ColumnIndex(colID)
	if !found {
		return nil, fmt.Errorf("the table %d has no column with ID %d", tbl.ID, colID)
	}
	writeType, err := catalog.WriteColumnType(tbl, colID, opt.None[types.NominalTarget]())
	if err != nil {
		return nil, err
	}
	return preparedColumnValidation{colPos: pos, writeType: writeType}, nil
}

func loadPendingTenantTargetInTx(tx interface {
	Get(catalog.ReadSource, []byte) ([]byte, bool, error)
}, t *catalog.Table, jobID ids.JobID) (opt.Val[types.NominalTarget], error) {
	for _, p := range t.PendingDDL {
		if p == nil || p.DDLHeader().JobID != jobID {
			continue
		}
		op, ok := p.(catalog.PendingSetColumnTenantType)
		if !ok {
			return opt.None[types.NominalTarget](), nil
		}
		id := catalog.ObjectID(op.TenantTypeID)
		raw, found, err := tx.Get(nil, catalog.DescriptorKey(id))
		if err != nil {
			return opt.None[types.NominalTarget](), err
		}
		if !found {
			return opt.None[types.NominalTarget](), dberr.Internal(fmt.Errorf("nominal type %d for pending DDL job %s on table %d not found", id, jobID, t.ID))
		}
		desc, err := catalog.DecodeDescriptor(id, raw)
		if err != nil {
			return opt.None[types.NominalTarget](), err
		}
		nt, isNT := desc.(*catalog.NominalType)
		if !isNT || !nt.IsTenant || nt.Base.Kind() != types.String {
			return opt.None[types.NominalTarget](), dberr.Internal(fmt.Errorf("descriptor %d for pending DDL job %s is not a STRING tenant type", id, jobID))
		}
		return opt.Some(op.Target()), nil
	}
	return opt.None[types.NominalTarget](), nil
}
