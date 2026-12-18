package access

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// RowIDTxn extends Txn with the internal row IDs that a write to a table
// with row IDs takes.
type RowIDTxn interface {
	Txn
	// TakeRowID allocates the next monotonic uint64 row ID (1..math.MaxUint64)
	// for tableID and ten, failing with VALUE_OUT_OF_RANGE past math.MaxUint64.
	TakeRowID(tableID catalog.ObjectID, ten keyspace.Tenant) (uint64, error)
}

// BitmapTxn extends ReverseTxn with internal row ID allocation and forward
// bitmap chunk bit mutations used by single-column bitmap indexes.
type BitmapTxn interface {
	ReverseTxn
	RowIDTxn
	// SetBitmapBit buffers setting bit offset (0..4095) in the 4,096-bit
	// forward bitmap chunk at chunkKey.
	SetBitmapBit(chunkKey []byte, offset uint16) error
	// ClearBitmapBit buffers clearing bit offset (0..4095) in the 4,096-bit
	// forward bitmap chunk at chunkKey.
	ClearBitmapBit(chunkKey []byte, offset uint16) error
}

var _ BitmapTxn = (*txn.Tx)(nil)

// bitmapIndexSpec describes one single-column bitmap index on a table.
type bitmapIndexSpec struct {
	id      ids.IndexID
	what    string
	colPos  int
	colType types.Type
	isArray bool
}

// bitmapIndexSpecs builds the bitmap index descriptors for def.
func bitmapIndexSpecs(def *catalog.Table) ([]bitmapIndexSpec, error) {
	n := len(def.Indexes)
	if n == 0 {
		return nil, nil
	}
	specs := make([]bitmapIndexSpec, 0, n)
	for _, ix := range def.Indexes {
		pos, found := def.ColumnIndex(ix.Column)
		if !found {
			return nil, fmt.Errorf("bitmap index %d of the table %d references missing column ID %d", ix.ID, def.ID, ix.Column)
		}
		col := def.Columns[pos]
		specs = append(specs, bitmapIndexSpec{
			id:      ix.ID,
			what:    "the index " + col.Name,
			colPos:  pos,
			colType: col.Type,
			isArray: col.Type.Kind() == types.Array,
		})
	}
	return specs, nil
}

// bitmapIndexByID finds a single-column bitmap index specification on def by
// its index ID.
func bitmapIndexByID(def *catalog.Table, indexID uint32) (bitmapIndexSpec, error) {
	specs, err := bitmapIndexSpecs(def)
	if err != nil {
		return bitmapIndexSpec{}, err
	}
	for _, s := range specs {
		if s.id == ids.IndexID(indexID) {
			return s, nil
		}
	}
	return bitmapIndexSpec{}, fmt.Errorf("the table %d has no bitmap index with ID %d", def.ID, indexID)
}

// uniqueEntrySets builds entrySet descriptors for the UNIQUE constraints of def
// alone (excluding Indexes, which use single-column bitmaps).
func uniqueEntrySets(def *catalog.Table) ([]entrySet, error) {
	if len(def.Uniques) == 0 {
		return nil, nil
	}
	sets := make([]entrySet, 0, len(def.Uniques))
	for _, u := range def.Uniques {
		s, err := uniqueEntries(def, u)
		if err != nil {
			return nil, err
		}
		sets = append(sets, s)
	}
	return sets, nil
}

// bitmapEncodedValue holds the forward 0x00 value encodings (sorted distinct) and
// the reverse 0x01 payload for one column of one row.
type bitmapEncodedValue struct {
	fwdVals [][]byte
	revVal  []byte
}

var bitmapNullEncoded = []byte{0x01}

// encodeRowBitmapValue encodes the value of spec's column in row into its
// forward (0x00) value encodings and reverse (0x01) payload.
func (spec bitmapIndexSpec) encode(row []types.Value) (bitmapEncodedValue, error) {
	v := row[spec.colPos]
	if !spec.isArray {
		if v.IsNull() {
			return bitmapEncodedValue{
				fwdVals: [][]byte{bitmapNullEncoded},
				revVal:  bitmapNullEncoded,
			}, nil
		}
		kv, err := keyValue(spec.colType, v)
		if err != nil {
			return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
		}
		enc, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
		if err != nil {
			return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
		}
		return bitmapEncodedValue{
			fwdVals: [][]byte{enc},
			revVal:  enc,
		}, nil
	}

	if v.IsNull() {
		return bitmapEncodedValue{
			fwdVals: [][]byte{bitmapNullEncoded},
			revVal:  bitmapNullEncoded,
		}, nil
	}
	elems := v.Elems()
	if len(elems) == 0 {
		rev, err := tablekey.EncodeBitmapReverseArrayValues(nil)
		if err != nil {
			return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
		}
		return bitmapEncodedValue{fwdVals: nil, revVal: rev}, nil
	}
	elemType := spec.colType.Elem()
	kvs := make([]tablekey.Value, len(elems))
	fwd := make([][]byte, len(elems))
	for i, e := range elems {
		kv, err := keyValue(elemType, e)
		if err != nil {
			return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
		}
		kvs[i] = kv
		enc, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
		if err != nil {
			return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
		}
		fwd[i] = enc
	}
	slices.SortFunc(fwd, bytes.Compare)
	fwd = slices.CompactFunc(fwd, bytes.Equal)
	rev, err := tablekey.EncodeBitmapReverseArrayValues(kvs)
	if err != nil {
		return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
	}
	return bitmapEncodedValue{fwdVals: fwd, revVal: rev}, nil
}

// diffSortedBytes returns elements of a not present in b. Both slices must be
// strictly ascending and deduplicated.
func diffSortedBytes(a, b [][]byte) [][]byte {
	var out [][]byte
	j := 0
	for _, x := range a {
		for j < len(b) && bytes.Compare(b[j], x) < 0 {
			j++
		}
		if j < len(b) && bytes.Equal(b[j], x) {
			continue
		}
		out = append(out, x)
	}
	return out
}

func checkBitmapKeySize(t Table, what string, key []byte, which string) error {
	if len(key) <= KeyMaxBytes {
		return nil
	}
	//msgcheck:allow the message holds the names of an index and a table, and sizes, which the rule allows; which is built from constants and numbers
	return dberr.New(reasons.InvalidValue, fmt.Sprintf("%s of the table %s has an entry of %d bytes for %s, more than the limit of %d bytes of a key", what, t.Name, len(key), which, KeyMaxBytes))
}

// BitmapReverseKV is one 0x01 reverse bitmap entry (row_id -> encoded value).
type BitmapReverseKV struct {
	Key   []byte
	Value []byte
}

// BitmapRowEntries holds the row ID entries of one row with its assigned
// rowID: its row_id_map key and primary-key payload, and the forward (0x00)
// chunk keys and the reverse (0x01) key-value pairs of its single-column
// bitmap indexes.
type BitmapRowEntries struct {
	RowIDMapKey []byte
	PKBytes     []byte
	ForwardKeys [][]byte
	Reverse     []BitmapReverseKV
}

// BitmapRowEntries returns the row ID entries of the row with values and
// assigned rowID. When the table has no row IDs, it returns a zero
// BitmapRowEntries.
func (t Table) BitmapRowEntries(values []types.Value, rowID uint64) (BitmapRowEntries, error) {
	if !catalog.HasRowIDs(t.Def) {
		return BitmapRowEntries{}, nil
	}
	specs, err := bitmapIndexSpecs(t.Def)
	if err != nil {
		return BitmapRowEntries{}, err
	}
	rowKey, _, err := t.EncodeRow(values)
	if err != nil {
		return BitmapRowEntries{}, err
	}
	_, kt, pkBytes, err := tablekey.DecodeTableRowPrefix(rowKey, ids.TenantTypeID(t.Def.TenantTypeID()))
	if err != nil {
		return BitmapRowEntries{}, err
	}
	tableID := t.Def.ID
	mapKey, err := tablekey.RowIdMapKey(tableID, kt, ids.RowID(rowID))
	if err != nil {
		return BitmapRowEntries{}, err
	}
	out := BitmapRowEntries{
		RowIDMapKey: mapKey,
		PKBytes:     pkBytes,
	}
	chunkID := tablekey.BitmapChunkID(ids.RowID(rowID))
	for _, spec := range specs {
		enc, err := spec.encode(values)
		if err != nil {
			return BitmapRowEntries{}, err
		}
		for _, fwdVal := range enc.fwdVals {
			fk, err := tablekey.BitmapForwardKeyEncoded(tableID, spec.id, kt, fwdVal, chunkID)
			if err != nil {
				return BitmapRowEntries{}, err
			}
			out.ForwardKeys = append(out.ForwardKeys, fk)
		}
		rk, err := tablekey.BitmapReverseKey(tableID, spec.id, kt, ids.RowID(rowID))
		if err != nil {
			return BitmapRowEntries{}, err
		}
		out.Reverse = append(out.Reverse, BitmapReverseKV{Key: rk, Value: enc.revVal})
	}
	return out, nil
}

func rowKeyTenantAndPK(def *catalog.Table, row *Row) (keyspace.Tenant, []byte, error) {
	_, kt, pkBytes, err := tablekey.DecodeTableRowPrefix(row.key, ids.TenantTypeID(def.TenantTypeID()))
	if err != nil {
		return keyspace.Tenant{}, nil, err
	}
	return kt, pkBytes, nil
}
