package codec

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
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// bitmapNullByte is the single-byte encoding of NULL in forward and reverse
// single-column bitmap index entries.
const bitmapNullByte = 0x01

// BitmapNullEncoded returns a fresh single-byte slice encoding NULL in a
// single-column bitmap index.
func BitmapNullEncoded() []byte { return []byte{bitmapNullByte} }

// BitmapIndexSpec describes one single-column bitmap index on a table.
type BitmapIndexSpec struct {
	ID      ids.IndexID
	What    dberr.Msg
	ColPos  int
	ColType types.Type
	Stage   catalog.SchemaStage
}

// IsArray reports whether the indexed column has an ARRAY type.
func (spec BitmapIndexSpec) IsArray() bool { return spec.ColType.Kind() == types.Array }

// MaintenanceBitmapIndexSpecs builds the bitmap index descriptors for all
// indexes of def, including non-public staged indexes maintained by writes.
// Read paths must call PublicBitmapIndexSpecs instead.
func MaintenanceBitmapIndexSpecs(def *catalog.Table) ([]BitmapIndexSpec, error) {
	return bitmapIndexSpecs(def, false)
}

// PublicBitmapIndexSpecs builds the bitmap index descriptors for def's
// StagePublic indexes only, for read paths.
func PublicBitmapIndexSpecs(def *catalog.Table) ([]BitmapIndexSpec, error) {
	return bitmapIndexSpecs(def, true)
}

func bitmapIndexSpecs(def *catalog.Table, publicOnly bool) ([]BitmapIndexSpec, error) {
	n := len(def.Indexes)
	if n == 0 {
		return nil, nil
	}
	specs := make([]BitmapIndexSpec, 0, n)
	for _, ix := range def.Indexes {
		if publicOnly && ix.Stage != catalog.StagePublic {
			continue
		}
		pos, found := def.ColumnIndex(ix.Column)
		if !found {
			return nil, fmt.Errorf("bitmap index %d of the table %d references missing column ID %d", ix.ID, def.ID, ix.Column)
		}
		col := def.Columns[pos]
		specs = append(specs, BitmapIndexSpec{
			ID:      ix.ID,
			What:    dberr.Sprintf("the index %s", dberr.IdentOf(col)),
			ColPos:  int(pos),
			ColType: col.Type,
			Stage:   ix.Stage,
		})
	}
	return specs, nil
}

// BitmapIndexByID finds a single-column bitmap index specification on def by
// its index ID.
func BitmapIndexByID(def *catalog.Table, indexID ids.IndexID) (BitmapIndexSpec, error) {
	specs, err := MaintenanceBitmapIndexSpecs(def)
	if err != nil {
		return BitmapIndexSpec{}, err
	}
	for _, s := range specs {
		if s.ID == indexID {
			return s, nil
		}
	}
	return BitmapIndexSpec{}, fmt.Errorf("the table %d has no bitmap index with ID %d", def.ID, indexID)
}

// BitmapEncodedValue holds the forward 0x00 value encodings (sorted distinct)
// and the reverse 0x01 payload for one column of one row.
type BitmapEncodedValue struct {
	FwdVals [][]byte
	RevVal  []byte
}

// Encode encodes the value of spec's column in row into its forward (0x00)
// value encodings and reverse (0x01) payload.
func (spec BitmapIndexSpec) Encode(row []types.Value) (BitmapEncodedValue, error) {
	v := row[spec.ColPos]
	if !spec.IsArray() {
		if v.IsNull() {
			nullEnc := BitmapNullEncoded()
			return BitmapEncodedValue{
				FwdVals: [][]byte{nullEnc},
				RevVal:  nullEnc,
			}, nil
		}
		kv, err := KeyValue(spec.ColType, v)
		if err != nil {
			return BitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.What, err)
		}
		enc, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
		if err != nil {
			return BitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.What, err)
		}
		return BitmapEncodedValue{
			FwdVals: [][]byte{enc},
			RevVal:  enc,
		}, nil
	}

	if v.IsNull() {
		nullEnc := BitmapNullEncoded()
		return BitmapEncodedValue{
			FwdVals: [][]byte{nullEnc},
			RevVal:  nullEnc,
		}, nil
	}
	elems := v.Elems()
	if len(elems) == 0 {
		rev, err := tablekey.EncodeBitmapReverseArrayValues(nil)
		if err != nil {
			return BitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.What, err)
		}
		return BitmapEncodedValue{FwdVals: nil, RevVal: rev}, nil
	}
	elemType := spec.ColType.Elem()
	kvs := make([]tablekey.Value, len(elems))
	fwd := make([][]byte, len(elems))
	for i, e := range elems {
		kv, err := KeyValue(elemType, e)
		if err != nil {
			return BitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.What, err)
		}
		kvs[i] = kv
		enc, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
		if err != nil {
			return BitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.What, err)
		}
		fwd[i] = enc
	}
	slices.SortFunc(fwd, bytes.Compare)
	fwd = slices.CompactFunc(fwd, bytes.Equal)
	rev, err := tablekey.EncodeBitmapReverseArrayValues(kvs)
	if err != nil {
		return BitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.What, err)
	}
	return BitmapEncodedValue{FwdVals: fwd, RevVal: rev}, nil
}

// DiffSortedBytes returns elements of a not present in b. Both slices must be
// strictly ascending and deduplicated.
func DiffSortedBytes(a, b [][]byte) [][]byte {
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

// CheckBitmapKeySize fails with INVALID_VALUE when key exceeds KeyMaxBytes.
func CheckBitmapKeySize(t Table, what dberr.Msg, key []byte, which dberr.Msg) error {
	if len(key) <= KeyMaxBytes {
		return nil
	}
	return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s of the table %s has an entry of %d bytes for %s, more than the limit of %d bytes of a key", what, t.NameIdent, len(key), which, KeyMaxBytes))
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
func (t Table) BitmapRowEntries(values []types.Value, rowID ids.RowID) (BitmapRowEntries, error) {
	if !catalog.HasRowIDs(t.Def) {
		return BitmapRowEntries{}, nil
	}
	specs, err := MaintenanceBitmapIndexSpecs(t.Def)
	if err != nil {
		return BitmapRowEntries{}, err
	}
	if len(values) != len(t.Def.Columns) {
		return BitmapRowEntries{}, fmt.Errorf("encode a row of the table %d: the row has %d values, and the table has %d columns", t.Def.ID, len(values), len(t.Def.Columns))
	}
	id, err := RowTenant(t.Def, t.NameIdent, values)
	if err != nil {
		return BitmapRowEntries{}, err
	}
	kt, err := KeyTenant(t.Def, id)
	if err != nil {
		return BitmapRowEntries{}, err
	}
	pk, err := primaryKeyOf(t.Def, values)
	if err != nil {
		return BitmapRowEntries{}, err
	}
	rowKey, err := BuildRowKey(t.Def, kt, pk)
	if err != nil {
		return BitmapRowEntries{}, err
	}
	_, kt, pkBytes, err := tablekey.DecodeTableRowPrefix(rowKey, t.Def.TenantTypeID())
	if err != nil {
		return BitmapRowEntries{}, err
	}
	tableID := t.Def.ID
	mapKey, err := tablekey.RowIdMapKey(tableID, kt, rowID)
	if err != nil {
		return BitmapRowEntries{}, err
	}
	out := BitmapRowEntries{
		RowIDMapKey: mapKey,
		PKBytes:     pkBytes,
	}
	chunkID := tablekey.BitmapChunkID(rowID)
	for _, spec := range specs {
		enc, err := spec.Encode(values)
		if err != nil {
			return BitmapRowEntries{}, err
		}
		for _, fwdVal := range enc.FwdVals {
			fk, err := tablekey.BitmapForwardKeyEncoded(tableID, spec.ID, kt, fwdVal, chunkID)
			if err != nil {
				return BitmapRowEntries{}, err
			}
			out.ForwardKeys = append(out.ForwardKeys, fk)
		}
		rk, err := tablekey.BitmapReverseKey(tableID, spec.ID, kt, rowID)
		if err != nil {
			return BitmapRowEntries{}, err
		}
		out.Reverse = append(out.Reverse, BitmapReverseKV{Key: rk, Value: enc.RevVal})
	}
	return out, nil
}

// RowKeyTenantAndPK decodes the tenant part and raw primary key bytes from
// row.Key().
func RowKeyTenantAndPK(def *catalog.Table, row *Row) (keyspace.Tenant, []byte, error) {
	_, kt, pkBytes, err := tablekey.DecodeTableRowPrefix(row.Key(), def.TenantTypeID())
	if err != nil {
		return keyspace.Tenant{}, nil, err
	}
	return kt, pkBytes, nil
}

// TableRowKeyFromPK reconstructs the full table row key from tableID, tenant
// key kt, and encoded primary key bytes pkBytes.
func TableRowKeyFromPK(tableID ids.ObjectID, kt keyspace.Tenant, pkBytes []byte) ([]byte, error) {
	prefix, err := tablekey.TableRowPrefix(tableID, kt)
	if err != nil {
		return nil, err
	}
	out := make([]byte, len(prefix)+len(pkBytes))
	copy(out, prefix)
	copy(out[len(prefix):], pkBytes)
	return out, nil
}
