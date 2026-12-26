package codec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// CellMinimum is the minimum encoded column payload length stored out-of-line
// in a row_cell entry when cell splitting is enabled.
const CellMinimum = storagefixed.LargeValueThreshold

// Compile-time invariants tying mark headers and external cell thresholds to
// rowMaxBytes and the KV engine's large-value threshold.
const _ = uint(rowvalue.MarkHeaderBase - (rowMaxBytes + 2))
const _ = uint(CellMinimum - storagefixed.LargeValueThreshold)

// valueSlotBytes matches account.ValueSlotBytes for computing the exact
// in-memory size carried by holes without creating a codec -> account cycle.
const valueSlotBytes = 64

// Cell is one out-of-line column payload produced by Encode or EncodeFrom.
type Cell struct {
	ColumnID catalog.ColumnID
	Payload  []byte
	Mark     rowvalue.Mark
}

// ColumnMark pairs a column ID with its decoded external cell mark.
type ColumnMark struct {
	ColumnID catalog.ColumnID
	Mark     rowvalue.Mark
}

// HasDroppedStructFields reports whether column c holds (directly or nested in
// an Array or Map) a Struct type whose live field count is smaller than
// c.MaxFieldID, meaning stored bytes may retain dropped struct field IDs.
func HasDroppedStructFields(c catalog.Column) bool {
	return hasStructType(c.Type) && liveFieldCount(c.Type) != int(c.MaxFieldID)
}

func makeCellMark(c catalog.Column, payload []byte, memSize int) rowvalue.Mark {
	m := rowvalue.Mark{
		EncodedLength: uint64(len(payload)),
		MemorySize:    uint64(memSize),
		SHA256:        sha256.Sum256(payload),
	}
	if c.Type.ValueType().Kind() == types.String {
		copy(m.StringPrefix[:], payload[:rowvalue.MarkStringPrefixBytes])
		m.HasPrefix = true
	}
	return m
}

// LoadCell fetches cellKey from look and verifies existence, mark length, and
// (in osmiatest builds) SHA-256 digest, returning diskerr.ErrDataCorrupted on
// mismatch.
func LoadCell(look Lookup, cellKey []byte, m rowvalue.Mark) ([]byte, error) {
	return loadCell(look, cellKey, m)
}

func loadCell(look Lookup, cellKey []byte, m rowvalue.Mark) ([]byte, error) {
	if look == nil {
		return nil, fmt.Errorf("read external row_cell %x: no cell lookup provided", cellKey)
	}
	payload, found, err := look.Lookup(cellKey)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, diskerr.Corrupted(fmt.Errorf("external row_cell %x is missing (mark expects %d bytes)", cellKey, m.EncodedLength))
	}
	if uint64(len(payload)) != m.EncodedLength {
		return nil, diskerr.Corrupted(fmt.Errorf("external row_cell %x has %d bytes, mark expects %d", cellKey, len(payload), m.EncodedLength))
	}
	if err := verifyCellDigest(cellKey, payload, m); err != nil {
		return nil, err
	}
	return payload, nil
}

// SameStoredColumn reports whether column pos holds the same canonical stored
// value in old (a KVRow from Stored.Row) and next (a Row from EncodeFrom). For
// marked columns it compares mark length and SHA-256 without loading the cell,
// reading the old cell once only when the raw bytes differ on a column whose
// definition has dropped struct fields.
func SameStoredColumn(old KVRow, next Row, pos int, look Lookup) (bool, error) {
	if old.def == nil || pos < 0 || pos >= len(old.def.Columns) {
		return false, fmt.Errorf("compare stored column %d: invalid KVRow or column index", pos)
	}
	c := old.def.Columns[pos]
	oldMark, hasOldMark := old.Mark(c.ID)
	if !hasOldMark {
		return types.SameStoredValue(old.Values()[pos], next.Values[pos]), nil
	}
	if next.Values[pos].IsNull() {
		return false, nil
	}
	if newMark, hasNewMark := next.Mark(c.ID); hasNewMark {
		if oldMark.EncodedLength == newMark.EncodedLength && oldMark.SHA256 == newMark.SHA256 {
			return true, nil
		}
	}
	if !HasDroppedStructFields(c) {
		return false, nil
	}
	cellKey, err := rowvalue.CellKey(old.Key(), uint32(c.ID))
	if err != nil {
		return false, err
	}
	payload, err := loadCell(look, cellKey, oldMark)
	if err != nil {
		return false, err
	}
	oldVal, err := decodeField(c, false, payload)
	if err != nil {
		return false, fmt.Errorf("compare stored column %q of table %d: %w", c.Name, old.def.ID, err)
	}
	return types.SameStoredValue(oldVal, next.Values[pos]), nil
}

// VerifyRowCells verifies every table_row and row_cell entry pair without a
// catalog: every mark in a table_row has a matching row_cell with exact length,
// SHA-256, and (when present) STRING prefix; every row_cell belongs to an
// existing table_row field holding a matching mark. It returns
// diskerr.ErrDataCorrupted on any mismatch.
func VerifyRowCells(
	scan func(lower, upper []byte, fn func(key, value []byte) error) error,
	get func(key []byte) ([]byte, bool, error),
) error {
	var markCount uint64
	if err := scan(keys.TableRow.Tag(), keys.TableRow.End(), func(key, value []byte) error {
		return rowvalue.WalkMarks(value, func(colID uint32, m rowvalue.Mark) error {
			cellKey, err := rowvalue.CellKey(key, colID)
			if err != nil {
				return diskerr.Corrupted(err)
			}
			cellVal, found, err := get(cellKey)
			if err != nil {
				return err
			}
			if !found {
				return diskerr.Corrupted(fmt.Errorf("table_row %x column %d references missing row_cell %x", key, colID, cellKey))
			}
			if uint64(len(cellVal)) != m.EncodedLength {
				return diskerr.Corrupted(fmt.Errorf("row_cell %x has %d bytes, mark on table_row %x column %d expects %d", cellKey, len(cellVal), key, colID, m.EncodedLength))
			}
			if sum := sha256.Sum256(cellVal); sum != m.SHA256 {
				return diskerr.Corrupted(fmt.Errorf("row_cell %x SHA-256 mismatch against mark on table_row %x column %d", cellKey, key, colID))
			}
			if m.HasPrefix && !bytes.Equal(cellVal[:rowvalue.MarkStringPrefixBytes], m.StringPrefix[:]) {
				return diskerr.Corrupted(fmt.Errorf("row_cell %x string prefix mismatch against mark on table_row %x column %d", cellKey, key, colID))
			}
			markCount++
			return nil
		})
	}); err != nil {
		return err
	}

	var cellCount uint64
	var rowKeyBuf []byte
	if err := scan(keys.RowCell.Tag(), keys.RowCell.End(), func(cellKey, cellVal []byte) error {
		var colID uint32
		var err error
		rowKeyBuf, colID, err = rowvalue.WriteRowKeyFromCellKey(rowKeyBuf, cellKey)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		rowVal, found, err := get(rowKeyBuf)
		if err != nil {
			return err
		}
		if !found {
			return diskerr.Corrupted(fmt.Errorf("orphan row_cell %x has no table_row %x", cellKey, rowKeyBuf))
		}
		_, rest, err := rowvalue.DecodeRowIDPrefix(rowVal)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		var last uint64
		matched := false
		for len(rest) > 0 {
			f, after, ferr := rowvalue.CutField(rowVal, rest, last)
			if ferr != nil {
				return diskerr.Corrupted(ferr)
			}
			last, rest = f.ID, after
			if f.ID != uint64(colID) {
				continue
			}
			if !f.IsMark() {
				return diskerr.Corrupted(fmt.Errorf("orphan row_cell %x: table_row %x column %d is stored inline or NULL", cellKey, rowKeyBuf, colID))
			}
			m, merr := rowvalue.DecodeMark(f.Payload)
			if merr != nil {
				return diskerr.Corrupted(merr)
			}
			if uint64(len(cellVal)) != m.EncodedLength {
				return diskerr.Corrupted(fmt.Errorf("row_cell %x has %d bytes, mark expects %d", cellKey, len(cellVal), m.EncodedLength))
			}
			if sum := sha256.Sum256(cellVal); sum != m.SHA256 {
				return diskerr.Corrupted(fmt.Errorf("row_cell %x SHA-256 mismatch against mark", cellKey))
			}
			if m.HasPrefix && !bytes.Equal(cellVal[:rowvalue.MarkStringPrefixBytes], m.StringPrefix[:]) {
				return diskerr.Corrupted(fmt.Errorf("row_cell %x string prefix mismatch against mark", cellKey))
			}
			matched = true
			break
		}
		if !matched {
			return diskerr.Corrupted(fmt.Errorf("orphan row_cell %x: table_row %x has no column %d", cellKey, rowKeyBuf, colID))
		}
		cellCount++
		return nil
	}); err != nil {
		return err
	}
	if markCount != cellCount {
		return diskerr.Corrupted(fmt.Errorf("row_cell count mismatch: %d marks in table_row entries, %d row_cell entries", markCount, cellCount))
	}
	return nil
}

func payloadMemorySize(t types.Type, maxField types.FieldID, b []byte) (int, error) {
	t = t.ValueType()
	switch t.Kind() {
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.Decimal,
		types.UUID, types.Timestamp, types.Date, types.Interval:
		return valueSlotBytes, nil
	case types.String, types.Bytes, types.JSON:
		return valueSlotBytes + len(b), nil
	case types.Array:
		n, rest, err := count(b, "elements of the Array")
		if err != nil {
			return 0, err
		}
		sum := valueSlotBytes
		elem := t.Elem()
		for i := range n {
			var ep []byte
			if ep, rest, err = sized(rest); err != nil {
				return 0, fmt.Errorf("the element %d of the Array: %w", i+1, err)
			}
			m, err := payloadMemorySize(elem, maxField, ep)
			if err != nil {
				return 0, fmt.Errorf("the element %d of the Array: %w", i+1, err)
			}
			sum += m
		}
		if len(rest) != 0 {
			return 0, fmt.Errorf("the Array value has %d bytes after its elements", len(rest))
		}
		return sum, nil
	case types.Map:
		n, rest, err := count(b, "entries of the Map")
		if err != nil {
			return 0, err
		}
		sum := valueSlotBytes
		kt, vt := t.Key(), t.Value()
		for i := range n {
			var kp, vp []byte
			if kp, rest, err = sized(rest); err != nil {
				return 0, fmt.Errorf("the key of the entry %d of the Map: %w", i+1, err)
			}
			km, err := payloadMemorySize(kt, maxField, kp)
			if err != nil {
				return 0, fmt.Errorf("the key of the entry %d of the Map: %w", i+1, err)
			}
			if vp, rest, err = sized(rest); err != nil {
				return 0, fmt.Errorf("the value of the entry %d of the Map: %w", i+1, err)
			}
			vm, err := payloadMemorySize(vt, maxField, vp)
			if err != nil {
				return 0, fmt.Errorf("the value of the entry %d of the Map: %w", i+1, err)
			}
			sum += km + vm
		}
		if len(rest) != 0 {
			return 0, fmt.Errorf("the Map value has %d bytes after its entries", len(rest))
		}
		return sum, nil
	case types.Struct:
		fields := t.Fields()
		sum := valueSlotBytes + len(fields)*valueSlotBytes
		var last uint64
		for rest := b; len(rest) > 0; {
			id, n := rowvalue.Uvarint(rest)
			switch {
			case n == 0:
				return 0, fmt.Errorf("the field ID at the position %d of the Struct is not a varint in its shortest form", len(b)-len(rest))
			case id == 0 || id > uint64(maxField):
				return 0, fmt.Errorf("the Struct has the field ID %d, which is not from 1 to the highest field ID %d", id, maxField)
			case id <= last:
				return 0, fmt.Errorf("the Struct has the field ID %d after the field ID %d", id, last)
			}
			last = id
			i := slices.IndexFunc(fields, func(f types.Field) bool { return uint64(f.ID) == id })
			if i < 0 {
				var err error
				if rest, err = skipSized(rest[n:]); err != nil {
					return 0, fmt.Errorf("the field ID %d of the Struct: %w", id, err)
				}
				continue
			}
			var fp []byte
			var err error
			if fp, rest, err = sized(rest[n:]); err != nil {
				return 0, fmt.Errorf("the field %s of the Struct: %w", fields[i].Name, err)
			}
			fm, err := payloadMemorySize(fields[i].Type.NonNull(), maxField, fp)
			if err != nil {
				return 0, fmt.Errorf("the field %s of the Struct: %w", fields[i].Name, err)
			}
			sum += fm - valueSlotBytes
		}
		return sum, nil
	case types.Nominal:
	}
	return 0, fmt.Errorf("the type %s has no payload", t)
}

func valueMemorySize(v types.Value) int {
	n := valueSlotBytes
	if v.IsNull() {
		return n
	}
	switch v.Kind() {
	case types.String:
		n += len(v.AsString())
	case types.Bytes:
		n += len(v.AsBytes())
	case types.JSON:
		n += len(v.AsJSON())
	case types.Array:
		for _, e := range v.Elems() {
			n += valueMemorySize(e)
		}
	case types.Map:
		for i := range v.Entries() {
			k, e := v.Entry(i)
			n += valueMemorySize(k) + valueMemorySize(e)
		}
	case types.Struct:
		for _, f := range v.Fields() {
			n += valueMemorySize(f)
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.UUID, types.Timestamp, types.Date, types.Interval, types.Nominal:
	}
	return n
}

func appendRawPayload(dst []byte, c catalog.Column, payload []byte, split bool, cells *[]Cell) (out []byte, err error) {
	if split {
		if thr := cellSplitThreshold(); thr > 0 && len(payload) >= thr {
			memSize, merr := payloadMemorySize(c.Type, c.MaxFieldID, payload)
			if merr != nil {
				return nil, merr
			}
			m := makeCellMark(c, payload, memSize)
			*cells = append(*cells, Cell{ColumnID: c.ID, Payload: payload, Mark: m})
			return rowvalue.EncodeMarkField(dst, uint32(c.ID), m), nil
		}
	}
	dst = binary.AppendUvarint(dst, uint64(c.ID))
	dst = binary.AppendUvarint(dst, uint64(len(payload))+1)
	return append(dst, payload...), nil
}
