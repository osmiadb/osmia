package rowwrite

import (
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// DeleteWriteSize returns the conservative write bytes charged when deleting
// row from t: the row key, every row_cell delete key for marks carried by row,
// every removed UNIQUE entry key, and (when t has row IDs) the row ID map key,
// bitmap reverse keys, and forward bitmap chunk bytes for each indexed value.
// When row carries RowID 0 on a table with row IDs,
// ids.RowID(math.MaxUint64) is used so variable-width varint row ID keys are
// sized conservatively (matching lastBitmapChunk).
func DeleteWriteSize(acct *account.Statement, t codec.Table, row codec.Row) (int64, error) {
	total := int64(len(row.Key()))
	if marks := row.Marks(); len(marks) > 0 {
		total += int64(len(marks)) * int64(len(row.Key())+rowvalue.CellColumnIDBytes)
	}
	sets, err := uniqueEntrySets(t.Def)
	if err != nil {
		return 0, err
	}
	if len(sets) > 0 {
		var held *account.Statement
		if acct != nil {
			held = acct.Scope()
			defer held.Release()
		}
		ec, err := entryChangesRows(t, sets, &row, nil, acct, held)
		if err != nil {
			return 0, err
		}
		for _, ch := range ec {
			for _, e := range ch.gone {
				total += int64(len(e.key))
			}
		}
	}
	if !catalog.HasRowIDs(t.Def) {
		return total, nil
	}
	kt, _, err := codec.RowKeyTenantAndPK(t.Def, &row)
	if err != nil {
		return 0, err
	}
	rid := row.RowID()
	if rid == 0 {
		rid = ids.RowID(math.MaxUint64)
	}
	mapKey, err := tablekey.RowIdMapKey(t.Def.ID, kt, rid)
	if err != nil {
		return 0, err
	}
	total += int64(len(mapKey))
	if !catalog.HasMaintenanceBitmapIndexes(t.Def) {
		return total, nil
	}
	specs, err := codec.MaintenanceBitmapIndexSpecs(t.Def)
	if err != nil {
		return 0, err
	}
	for _, spec := range specs {
		revKey, err := tablekey.BitmapReverseKey(t.Def.ID, spec.ID, kt, rid)
		if err != nil {
			return 0, err
		}
		total += int64(len(revKey))
		enc, err := spec.Encode(row.Values)
		if err != nil {
			return 0, err
		}
		for _, fwdVal := range enc.FwdVals {
			fwdKey, err := tablekey.BitmapForwardKeyEncoded(t.Def.ID, spec.ID, kt, fwdVal, lastBitmapChunk)
			if err != nil {
				return 0, err
			}
			if len(fwdKey) <= codec.KeyMaxBytes {
				total += txn.BitmapChunkWriteSize(len(fwdKey))
			}
		}
	}
	return total, nil
}
