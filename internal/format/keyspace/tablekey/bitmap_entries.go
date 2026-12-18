package tablekey

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"

	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// Single-column bitmap index entries share the index_entry key kind (tag 0x02)
// and separate forward value-to-row-ID bitmap chunks from reverse row-ID-to-value
// entries by a single direction byte immediately after the tenant ID:
//
//   - Forward (0x00): prefix || 0x00 || encoded_val || keyenc.AppendID(chunk_id)
//     where chunk_id = row_id >> 12, NULL encodes as 0x01, and non-NULL values
//     encode as 0x00 || order_preserving_bytes in ascending order (never inverted).
//   - Reverse (0x01): prefix || 0x01 || keyenc.AppendID(row_id)
//     whose value holds encoded_val for scalar columns, or a count-prefixed
//     sorted distinct list of element encoded_val slices for Array(T) columns.

const (
	bitmapForwardMark byte = 0x00
	bitmapReverseMark byte = 0x01

	// BitmapChunkShift is the bit shift mapping a row ID to its 4,096-bit
	// forward bitmap chunk ID (chunk_id = row_id >> 12).
	BitmapChunkShift = 12
	// BitmapChunkBits is the number of row IDs covered by one forward bitmap chunk.
	BitmapChunkBits = 1 << BitmapChunkShift
	// BitmapChunkMask extracts the 0..4095 bit offset of a row ID within its chunk.
	BitmapChunkMask = BitmapChunkBits - 1
)

// BitmapChunkID returns the 4,096-bit chunk ID that holds rowID.
func BitmapChunkID(rowID ids.RowID) ids.ChunkID { return ids.ChunkID(rowID >> BitmapChunkShift) }

// BitmapChunkOffset returns the 0..4095 bit offset of rowID within its chunk.
func BitmapChunkOffset(rowID ids.RowID) uint16 { return uint16(rowID & BitmapChunkMask) }

// BitmapRowID reconstructs the row ID from chunkID and bit offset (0..4095).
func BitmapRowID(chunkID ids.ChunkID, offset uint16) ids.RowID {
	return ids.RowID(chunkID<<BitmapChunkShift) | ids.RowID(offset)
}

// BitmapValue is one column value of a single-column bitmap index: either a
// non-NULL Value or NULL. Values are always ordered ascending with NULL last.
type BitmapValue struct {
	v    Value
	null bool
}

// BitmapOf returns a non-NULL BitmapValue holding v.
func BitmapOf(v Value) BitmapValue { return BitmapValue{v: v} }

// BitmapNull returns the NULL BitmapValue.
func BitmapNull() BitmapValue { return BitmapValue{null: true} }

// IsNull reports whether b is NULL.
func (b BitmapValue) IsNull() bool { return b.null }

// Value returns the non-NULL Value of b.
func (b BitmapValue) Value() Value { return b.v }

// EncodeBitmapValue encodes one single-column bitmap index value in ascending
// order: 0x01 for NULL, or 0x00 || order_preserving_bytes for a non-NULL value.
func EncodeBitmapValue(v BitmapValue) ([]byte, error) {
	if v.null {
		return []byte{entryNullMark}, nil
	}
	out, err := appendValues([]byte{entryValueMark}, []Value{v.v})
	if err != nil {
		return nil, fmt.Errorf("encode a bitmap index value: %w", err)
	}
	return out, nil
}

// DecodeBitmapValue decodes one ascending encoded_val from the start of src.
func DecodeBitmapValue(src []byte, kind ValueKind) (v BitmapValue, rest []byte, err error) {
	if len(src) == 0 {
		return BitmapValue{}, nil, fmt.Errorf("decode a bitmap index value: the bytes end before the value")
	}
	switch src[0] {
	case entryNullMark:
		return BitmapNull(), src[1:], nil
	case entryValueMark:
		val, after, err := decodeValue(src[1:], kind)
		if err != nil {
			return BitmapValue{}, nil, fmt.Errorf("decode a bitmap index value: %w", err)
		}
		return BitmapOf(val), after, nil
	default:
		return BitmapValue{}, nil, fmt.Errorf("decode a bitmap index value: the value has the mark %02x, which is no mark of a value", src[0])
	}
}

// DecodeBitmapScalarValue decodes a complete reverse-entry scalar value,
// rejecting any trailing bytes.
func DecodeBitmapScalarValue(src []byte, kind ValueKind) (BitmapValue, error) {
	v, rest, err := DecodeBitmapValue(src, kind)
	if err != nil {
		return BitmapValue{}, err
	}
	if len(rest) != 0 {
		return BitmapValue{}, fmt.Errorf("decode a bitmap index value: %d trailing bytes after the value", len(rest))
	}
	return v, nil
}

// BitmapForwardKey builds the forward bitmap chunk key (0x00) for one value
// and 4,096-bit chunk ID.
func BitmapForwardKey(tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant, val BitmapValue, chunkID ids.ChunkID) ([]byte, error) {
	encoded, err := EncodeBitmapValue(val)
	if err != nil {
		return nil, fmt.Errorf("encode a key of the kind index_entry: %w", err)
	}
	return BitmapForwardKeyEncoded(tableID, indexID, tenant, encoded, chunkID)
}

// BitmapForwardKeyEncoded builds the forward bitmap chunk key (0x00) from a
// pre-encoded value slice (0x01 for NULL, or 0x00 || order_preserving_bytes).
func BitmapForwardKeyEncoded(tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant, encodedVal []byte, chunkID ids.ChunkID) ([]byte, error) {
	if err := checkEncodedBitmapValue(encodedVal); err != nil {
		return nil, fmt.Errorf("encode a key of the kind index_entry: %w", err)
	}
	prefix, err := IndexEntryPrefix(tableID, indexID, tenant)
	if err != nil {
		return nil, err
	}
	key := make([]byte, 0, len(prefix)+1+len(encodedVal)+9)
	key = append(key, prefix...)
	key = append(key, bitmapForwardMark)
	key = append(key, encodedVal...)
	key = keyenc.AppendID(key, chunkID)
	return key, nil
}

func checkEncodedBitmapValue(encodedVal []byte) error {
	if len(encodedVal) == 0 {
		return fmt.Errorf("the encoded bitmap value is empty")
	}
	switch encodedVal[0] {
	case entryNullMark:
		if len(encodedVal) != 1 {
			return fmt.Errorf("the NULL bitmap value has %d bytes, want 1", len(encodedVal))
		}
		return nil
	case entryValueMark:
		if len(encodedVal) < 2 {
			return fmt.Errorf("the non-NULL bitmap value has no payload bytes")
		}
		return nil
	default:
		return fmt.Errorf("the encoded bitmap value has mark %02x, want 00 or 01", encodedVal[0])
	}
}

// DecodeBitmapForwardKey decodes a forward bitmap chunk key (0x00) into its
// table ID, index ID, tenant, indexed value, and chunk ID.
func DecodeBitmapForwardKey(key []byte, tenantTypeID ids.TenantTypeID, kind ValueKind) (tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant, val BitmapValue, chunkID ids.ChunkID, err error) {
	tableID, indexID, tenant, rest, err := DecodeIndexEntryPrefix(key, tenantTypeID)
	if err != nil {
		return 0, 0, keyspace.Tenant{}, BitmapValue{}, 0, err
	}
	if len(rest) == 0 {
		return 0, 0, keyspace.Tenant{}, BitmapValue{}, 0, fmt.Errorf("decode a forward index_entry key: the key ends before the entry direction mark")
	}
	if rest[0] != bitmapForwardMark {
		return 0, 0, keyspace.Tenant{}, BitmapValue{}, 0, fmt.Errorf("decode a forward index_entry key: the direction mark is %02x, want %02x", rest[0], bitmapForwardMark)
	}
	val, rest, err = DecodeBitmapValue(rest[1:], kind)
	if err != nil {
		return 0, 0, keyspace.Tenant{}, BitmapValue{}, 0, fmt.Errorf("decode a forward index_entry key: %w", err)
	}
	chunkID, rest, err = keyenc.DecodeChunkID(rest)
	if err != nil {
		return 0, 0, keyspace.Tenant{}, BitmapValue{}, 0, fmt.Errorf("decode a forward index_entry key: the chunk ID: %w", err)
	}
	if len(rest) != 0 {
		return 0, 0, keyspace.Tenant{}, BitmapValue{}, 0, fmt.Errorf("decode a forward index_entry key: the key has %d bytes after the chunk ID", len(rest))
	}
	return tableID, indexID, tenant, val, chunkID, nil
}

// MayBeBitmapForwardKey reports whether key can be a forward bitmap chunk
// key (0x00) of a table with a tenant column or of a table without one. A
// key does not say whether its table has a tenant column, so the answer is
// true for every forward key, and also for a few other keys of the kind
// index_entry, such as the reverse keys of the tenants in the bucket 0. It
// is false for each key of another kind.
func MayBeBitmapForwardKey(key []byte) bool {
	if k, ok := keys.KindOf(key); !ok || k != keys.IndexEntry {
		return false
	}
	rest := key[len(keys.IndexEntry.Tag()):]
	var err error
	for range 2 {
		if _, rest, err = keyenc.DecodeUint(rest); err != nil {
			return false
		}
	}
	if forwardSuffix(rest) {
		return true
	}
	if len(rest) < 2 || binary.BigEndian.Uint16(rest[:2]) >= keyspace.BucketCount {
		return false
	}
	_, rest, err = keyenc.DecodeTenantID(rest[2:])
	return err == nil && forwardSuffix(rest)
}

// forwardSuffix reports whether suffix can be the bytes of a forward key
// after its tenant: the forward mark, an encoded value, and a chunk ID.
func forwardSuffix(suffix []byte) bool {
	if len(suffix) < 2 || suffix[0] != bitmapForwardMark {
		return false
	}
	val := suffix[1:]
	isChunkID := func(b []byte) bool {
		_, rest, err := keyenc.DecodeUint(b)
		return err == nil && len(rest) == 0
	}
	switch val[0] {
	case entryNullMark:
		return isChunkID(val[1:])
	case entryValueMark:
		// The value has at least one byte after its mark, and the chunk ID
		// takes at most 9 bytes at the end.
		for i := max(2, len(val)-9); i < len(val); i++ {
			if isChunkID(val[i:]) {
				return true
			}
		}
	}
	return false
}

// BitmapForwardSpan returns the range of all forward (0x00) bitmap index keys
// (including NULL) for one table, index, and tenant.
func BitmapForwardSpan(tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant) (keyspace.Span, error) {
	prefix, err := IndexEntryPrefix(tableID, indexID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(append(prefix, bitmapForwardMark)), nil
}

// BitmapForwardValueSpan returns the range of all forward (0x00) bitmap chunks
// for one exact value (or NULL).
func BitmapForwardValueSpan(tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant, val BitmapValue) (keyspace.Span, error) {
	encoded, err := EncodeBitmapValue(val)
	if err != nil {
		return keyspace.Span{}, fmt.Errorf("encode a key of the kind index_entry: %w", err)
	}
	return BitmapForwardValueEncodedSpan(tableID, indexID, tenant, encoded)
}

// BitmapForwardValueEncodedSpan returns the range of all forward (0x00) bitmap
// chunks for one pre-encoded value.
func BitmapForwardValueEncodedSpan(tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant, encodedVal []byte) (keyspace.Span, error) {
	if err := checkEncodedBitmapValue(encodedVal); err != nil {
		return keyspace.Span{}, fmt.Errorf("encode a key of the kind index_entry: %w", err)
	}
	prefix, err := IndexEntryPrefix(tableID, indexID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	key := make([]byte, 0, len(prefix)+1+len(encodedVal))
	key = append(key, prefix...)
	key = append(key, bitmapForwardMark)
	key = append(key, encodedVal...)
	return keyenc.PrefixSpan(key), nil
}

// BitmapForwardRangeSpan returns the range of forward (0x00) bitmap chunk keys
// whose value is non-NULL and satisfies every lower and upper bound. The range
// is empty (End <= Start) when no value satisfies the bounds.
func BitmapForwardRangeSpan(tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant, lower, upper []EntryBound) (keyspace.Span, error) {
	prefix, err := IndexEntryPrefix(tableID, indexID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	base := make([]byte, 0, len(prefix)+2)
	base = append(base, prefix...)
	base = append(base, bitmapForwardMark, entryValueMark)
	s := keyenc.PrefixSpan(base)

	valueSpan := func(v Value) (keyspace.Span, error) {
		encoded, err := EncodeBitmapValue(BitmapOf(v))
		if err != nil {
			return keyspace.Span{}, fmt.Errorf("encode a key of the kind index_entry: %w", err)
		}
		key := make([]byte, 0, len(prefix)+1+len(encoded))
		key = append(key, prefix...)
		key = append(key, bitmapForwardMark)
		key = append(key, encoded...)
		return keyenc.PrefixSpan(key), nil
	}
	for _, b := range lower {
		vs, err := valueSpan(b.Value)
		if err != nil {
			return keyspace.Span{}, err
		}
		s.Start = maxKey(s.Start, pick(b.Inclusive, vs.Start, vs.End))
	}
	for _, b := range upper {
		vs, err := valueSpan(b.Value)
		if err != nil {
			return keyspace.Span{}, err
		}
		s.End = minKey(s.End, pick(b.Inclusive, vs.End, vs.Start))
	}
	return s, nil
}

// BitmapReverseKey builds the reverse row-value key (0x01) for one row ID.
func BitmapReverseKey(tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant, rowID ids.RowID) ([]byte, error) {
	prefix, err := IndexEntryPrefix(tableID, indexID, tenant)
	if err != nil {
		return nil, err
	}
	key := make([]byte, 0, len(prefix)+1+9)
	key = append(key, prefix...)
	key = append(key, bitmapReverseMark)
	key = keyenc.AppendID(key, rowID)
	return key, nil
}

// DecodeBitmapReverseKey decodes a reverse row-value key (0x01) into its table
// ID, index ID, tenant, and row ID.
func DecodeBitmapReverseKey(key []byte, tenantTypeID ids.TenantTypeID) (tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant, rowID ids.RowID, err error) {
	tableID, indexID, tenant, rest, err := DecodeIndexEntryPrefix(key, tenantTypeID)
	if err != nil {
		return 0, 0, keyspace.Tenant{}, 0, err
	}
	if len(rest) == 0 {
		return 0, 0, keyspace.Tenant{}, 0, fmt.Errorf("decode a reverse index_entry key: the key ends before the entry direction mark")
	}
	if rest[0] != bitmapReverseMark {
		return 0, 0, keyspace.Tenant{}, 0, fmt.Errorf("decode a reverse index_entry key: the direction mark is %02x, want %02x", rest[0], bitmapReverseMark)
	}
	rowID, rest, err = keyenc.DecodeRowID(rest[1:])
	if err != nil {
		return 0, 0, keyspace.Tenant{}, 0, fmt.Errorf("decode a reverse index_entry key: the row ID: %w", err)
	}
	if len(rest) != 0 {
		return 0, 0, keyspace.Tenant{}, 0, fmt.Errorf("decode a reverse index_entry key: the key has %d bytes after the row ID", len(rest))
	}
	return tableID, indexID, tenant, rowID, nil
}

// BitmapReverseSpan returns the range of all reverse (0x01) row-value keys for
// one table, index, and tenant.
func BitmapReverseSpan(tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant) (keyspace.Span, error) {
	prefix, err := IndexEntryPrefix(tableID, indexID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(append(prefix, bitmapReverseMark)), nil
}

// BitmapReversePrefix returns the bytes at the start of each reverse (0x01)
// row-value key of one table, index, and tenant: the index_entry prefix and
// the reverse direction mark.
func BitmapReversePrefix(tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant) ([]byte, error) {
	prefix, err := IndexEntryPrefix(tableID, indexID, tenant)
	if err != nil {
		return nil, err
	}
	return append(prefix, bitmapReverseMark), nil
}

// BitmapReverseRowSpan returns the range of the reverse keys under
// reversePrefix, which BitmapReversePrefix gives, from the key of minRowID up
// to and including the key of maxRowID.
func BitmapReverseRowSpan(reversePrefix []byte, minRowID, maxRowID ids.RowID) keyspace.Span {
	start := keyenc.AppendID(slices.Clip(reversePrefix), minRowID)
	end := keyenc.AppendID(slices.Clip(reversePrefix), maxRowID)
	return keyspace.Span{Start: start, End: append(end, 0)}
}

// DecodeBitmapReverseSuffix decodes the row ID of a reverse key from the bytes
// of the key after its reverse prefix. ok is false when suffix is not the
// encoding of one row ID alone.
func DecodeBitmapReverseSuffix(suffix []byte) (rowID ids.RowID, ok bool) {
	rowID, rest, err := keyenc.DecodeRowID(suffix)
	if err != nil || len(rest) != 0 {
		return 0, false
	}
	return rowID, true
}

// BitmapReverseRowRange returns the row IDs whose reverse keys under
// reversePrefix are in the range from lower up to upper: lower is in the
// range, upper is not, and a nil upper is after every key. The row IDs are
// the ones from lo up to and including hi, because the encoding of the row
// IDs keeps their order. ok is false when the range holds the reverse key of
// no row ID. lower and upper can be any bytes, not only keys of rows.
func BitmapReverseRowRange(reversePrefix, lower, upper []byte) (lo, hi ids.RowID, ok bool) {
	if bytes.Compare(lower, reversePrefix) > 0 {
		if !bytes.HasPrefix(lower, reversePrefix) {
			return 0, 0, false
		}
		if lo, ok = firstRowIDAtOrAfter(lower[len(reversePrefix):]); !ok {
			return 0, 0, false
		}
	}
	hi = math.MaxUint64
	if upper != nil {
		if bytes.Compare(upper, reversePrefix) <= 0 {
			return 0, 0, false
		}
		if bytes.HasPrefix(upper, reversePrefix) {
			if first, found := firstRowIDAtOrAfter(upper[len(reversePrefix):]); found {
				if first == 0 {
					return 0, 0, false
				}
				hi = first - 1
			}
		}
	}
	return lo, hi, lo <= hi
}

// firstRowIDAtOrAfter returns the smallest row ID whose encoding is at or
// after suffix in the order of the bytes, and false when every encoding is
// before suffix. It searches the row IDs by halves, which keeps the order of
// their encodings.
func firstRowIDAtOrAfter(suffix []byte) (ids.RowID, bool) {
	var buf [9]byte
	atOrAfter := func(rowID ids.RowID) bool {
		return bytes.Compare(keyenc.AppendID(buf[:0], rowID), suffix) >= 0
	}
	if !atOrAfter(math.MaxUint64) {
		return 0, false
	}
	lo, hi := ids.RowID(0), ids.RowID(math.MaxUint64)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if atOrAfter(mid) {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo, true
}

// EncodeBitmapReverseArrayValues encodes the sorted distinct element encodings
// of an Array(T) column for the value of a reverse (0x01) key.
//
// Format: keyenc.AppendID(count) followed by count length-prefixed
// non-NULL encoded_val slices (keyenc.AppendID(len(e)) || e) in strict
// ascending byte order.
func EncodeBitmapReverseArrayValues(values []Value) ([]byte, error) {
	if len(values) == 0 {
		return keyenc.AppendUint(nil, 0), nil
	}
	encoded := make([][]byte, len(values))
	for i, v := range values {
		e, err := EncodeBitmapValue(BitmapOf(v))
		if err != nil {
			return nil, fmt.Errorf("encode an Array bitmap reverse value: element %d: %w", i, err)
		}
		encoded[i] = e
	}
	slices.SortFunc(encoded, bytes.Compare)
	encoded = slices.CompactFunc(encoded, bytes.Equal)

	total := 9
	for _, e := range encoded {
		total += 9 + len(e)
	}
	out := make([]byte, 0, total)
	out = keyenc.AppendID(out, uint64(len(encoded)))
	for _, e := range encoded {
		out = keyenc.AppendID(out, uint64(len(e)))
		out = append(out, e...)
	}
	return out, nil
}

// DecodeBitmapReverseArrayEncoded decodes the raw sorted distinct element
// encoded_val slices from the value of an Array(T) reverse (0x01) key.
func DecodeBitmapReverseArrayEncoded(data []byte) ([][]byte, error) {
	count, rest, err := keyenc.DecodeUint(data)
	if err != nil {
		return nil, fmt.Errorf("decode an Array bitmap reverse value: the element count: %w", err)
	}
	if count == 0 {
		if len(rest) != 0 {
			return nil, fmt.Errorf("decode an Array bitmap reverse value: %d trailing bytes after empty array", len(rest))
		}
		return nil, nil
	}
	// Each element takes at least 3 bytes (1B len + 1B value mark + 1B payload).
	if count > uint64(len(rest))/3 {
		return nil, fmt.Errorf("decode an Array bitmap reverse value: element count %d exceeds remaining %d bytes", count, len(rest))
	}
	out := make([][]byte, 0, int(count))
	for i := range int(count) {
		n, after, err := keyenc.DecodeUint(rest)
		if err != nil {
			return nil, fmt.Errorf("decode an Array bitmap reverse value: length of element %d: %w", i, err)
		}
		if n < 2 || n > uint64(len(after)) {
			return nil, fmt.Errorf("decode an Array bitmap reverse value: invalid length %d for element %d with %d bytes remaining", n, i, len(after))
		}
		elem := after[:n]
		if elem[0] != entryValueMark {
			return nil, fmt.Errorf("decode an Array bitmap reverse value: element %d has mark %02x, want %02x", i, elem[0], entryValueMark)
		}
		if i > 0 && bytes.Compare(out[i-1], elem) >= 0 {
			return nil, fmt.Errorf("decode an Array bitmap reverse value: element %d is not strictly greater than the previous element", i)
		}
		out = append(out, elem)
		rest = after[n:]
	}
	if len(rest) != 0 {
		return nil, fmt.Errorf("decode an Array bitmap reverse value: %d trailing bytes after %d elements", len(rest), count)
	}
	return out, nil
}

// DecodeBitmapReverseArrayValues decodes and type-checks the sorted distinct
// elements of an Array(T) reverse (0x01) key value.
func DecodeBitmapReverseArrayValues(data []byte, kind ValueKind) ([]Value, error) {
	raw, err := DecodeBitmapReverseArrayEncoded(data)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]Value, len(raw))
	for i, elem := range raw {
		bv, err := DecodeBitmapScalarValue(elem, kind)
		if err != nil {
			return nil, fmt.Errorf("decode an Array bitmap reverse value: element %d: %w", i, err)
		}
		if bv.IsNull() {
			return nil, fmt.Errorf("decode an Array bitmap reverse value: element %d is NULL", i)
		}
		out[i] = bv.Value()
	}
	return out, nil
}

// DecodeRowIdMapPrefix decodes the table ID and optional tenant ID of a
// row_id_map key or span start, returning any trailing bytes (such as the
// encoded row ID).
func DecodeRowIdMapPrefix(key []byte, tenantTypeID ids.TenantTypeID) (tableID ids.ObjectID, tenant keyspace.Tenant, rest []byte, err error) {
	rest, err = keyenc.CutTag(key, keys.RowIdMap)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, err
	}
	tableID, rest, err = keyenc.DecodeObjectID(rest)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode a row_id_map key: %w", err)
	}
	tenant, rest, err = keyenc.DecodeTableTenant(rest, tenantTypeID)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode a row_id_map key: %w", err)
	}
	return tableID, tenant, rest, nil
}
