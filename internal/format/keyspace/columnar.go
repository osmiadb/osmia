package keyspace

import (
	"crypto/sha256"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// The key of a columnar_part names one .cpart file of an Append-Only table.
// After the prefix of the table, it has the UTC day of the rows of the file
// and the SHA-256 hash of the content of the file:
//
//	ColumnarPartPrefix(tableID) || AppendInt64(int64(day)) || hash (32 bytes)
//
// The day keeps the order of its value, so the files of one table are in the
// order of their days, and the files of one day are one range.

// ColumnarPartKey returns the key of the kind columnar_part of the .cpart
// file of the table tableID whose rows are in the UTC day day, and whose
// content has the SHA-256 hash hash. The day is the number of days since
// 1970-01-01.
func ColumnarPartKey(tableID uint64, day int32, hash [sha256.Size]byte) []byte {
	key := keyenc.AppendInt64(ColumnarPartPrefix(tableID), int64(day))
	return append(key, hash[:]...)
}

// DecodeColumnarPartKey reads the table ID, the day, and the hash of a key
// that ColumnarPartKey made. It fails when the key is of another kind, when
// the day is outside the range of an int32, and when the key does not end
// right after the hash.
func DecodeColumnarPartKey(key []byte) (tableID uint64, day int32, hash [sha256.Size]byte, err error) {
	tableID, rest, err := DecodeColumnarPartPrefix(key)
	if err != nil {
		return 0, 0, hash, err
	}
	d, rest, err := keyenc.DecodeInt64(rest)
	if err != nil {
		return 0, 0, hash, fmt.Errorf("decode a columnar_part key: %w", err)
	}
	if d < math.MinInt32 || d > math.MaxInt32 {
		return 0, 0, hash, fmt.Errorf("decode a columnar_part key: the day %d is outside the range of a 32-bit day", d)
	}
	if len(rest) != sha256.Size {
		return 0, 0, hash, fmt.Errorf("decode a columnar_part key: the key has %d bytes after the day, want the %d bytes of the hash", len(rest), sha256.Size)
	}
	copy(hash[:], rest)
	return tableID, int32(d), hash, nil
}

// ColumnarPartDaySpan returns the range of the keys of the kind columnar_part
// of the files of the table tableID whose rows are in the UTC day day.
func ColumnarPartDaySpan(tableID uint64, day int32) Span {
	return prefixSpan(keyenc.AppendInt64(ColumnarPartPrefix(tableID), int64(day)))
}

// DecodeColumnarTombstoneTenant reads the table ID and the tenant at the
// start of a key of the kind columnar_tombstone, or of the start of the range
// of the tombstones of one tenant, which ColumnarTombstoneSpan gives and
// which ends before the LSN. rest is the bytes of key after the tenant.
func DecodeColumnarTombstoneTenant(key []byte) (tableID uint64, tenant Tenant, rest []byte, err error) {
	rest, err = cutTag(key, keys.ColumnarTombstone)
	if err != nil {
		return 0, Tenant{}, nil, err
	}
	tableID, rest, err = keyenc.DecodeUint(rest)
	if err != nil {
		return 0, Tenant{}, nil, fmt.Errorf("decode a columnar_tombstone key: %w", err)
	}
	tenant, rest, err = decodeTenant(rest)
	if err != nil {
		return 0, Tenant{}, nil, fmt.Errorf("decode a columnar_tombstone key: %w", err)
	}
	return tableID, tenant, rest, nil
}
