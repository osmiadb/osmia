package colscan

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/access/cells"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Materialize reads the values of the columns at the positions late of the
// row row of t from the KV Store, through tx, accounting fetched cell work
// through acct, without recording a read.
func Materialize(tx source.ScanSource, acct *account.Statement, t codec.Table, row []types.Value, late []int) error {
	def := t.Def
	if !slices.ContainsFunc(late, func(pos int) bool { return row[pos].IsNull() }) {
		return nil
	}
	id, err := codec.RowTenant(def, t.NameIdent, row)
	if err != nil {
		return err
	}
	kt, err := codec.KeyTenant(def, id)
	if err != nil {
		return err
	}
	pk := make([]types.Value, len(def.PrimaryKey.Columns))
	for i, cid := range def.PrimaryKey.Columns {
		pos, _ := def.ColumnIndex(cid)
		pk[i] = row[pos]
	}
	key, err := codec.BuildRowKey(def, kt, pk)
	if err != nil {
		return err
	}
	value, found, err := tx.Lookup(key)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("read the late columns of a row of the table %d: the key of %d bytes has no row", def.ID, len(key))
	}
	need := codec.NewNeed(len(def.Columns)).Values(late).Build()
	kv, err := cells.New(tx, acct).DecodeRead(t, key, value, need)
	if err != nil {
		return err
	}
	for _, pos := range late {
		row[pos] = kv.Values[pos]
	}
	return nil
}
