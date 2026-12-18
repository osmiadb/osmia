package tablekey

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"

	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// ColumnarPartKey returns the key of the manifest record of one .cpart file
// of the table tableID: [tag][table ID][32B SHA-256 digest of the file].
func ColumnarPartKey(tableID ids.ObjectID, digest [sha256.Size]byte) []byte {
	return append(ColumnarPartPrefix(tableID), digest[:]...)
}

// DecodeColumnarPartKey reads the table ID and the SHA-256 digest of a key of
// the kind columnar_part. It fails when the key does not end with exactly 32
// bytes after the table ID.
func DecodeColumnarPartKey(key []byte) (tableID ids.ObjectID, digest [sha256.Size]byte, err error) {
	tableID, rest, err := DecodeColumnarPartPrefix(key)
	if err != nil {
		return 0, digest, err
	}
	if len(rest) != sha256.Size {
		return 0, digest, fmt.Errorf("decode a columnar_part key: the part hash has %d bytes, want %d", len(rest), sha256.Size)
	}
	copy(digest[:], rest)
	return tableID, digest, nil
}

// columnarMarkVersion is the first byte of each value of the kind
// columnar_mark.
const columnarMarkVersion byte = 1

// columnarMarkHeader is the length of the bytes before the chunk in a value of
// the kind columnar_mark: the version and the time of the oldest mark.
const columnarMarkHeader = 1 + 8

// EncodeColumnarMarkValue returns the value of a key of the kind
// columnar_mark: [1B version 1][8B big-endian time of the oldest mark in
// microseconds][the canonical encoding of the chunk]. It returns nil when the
// chunk has no mark, so the caller deletes the key.
func EncodeColumnarMarkValue(oldestMarkedAtMicros ids.EpochMicros, chunk bitmap.Chunk) []byte {
	enc := chunk.Encode()
	if enc == nil {
		return nil
	}
	val := make([]byte, columnarMarkHeader, columnarMarkHeader+len(enc))
	val[0] = columnarMarkVersion
	binary.BigEndian.PutUint64(val[1:], uint64(oldestMarkedAtMicros))
	return append(val, enc...)
}

// DecodeColumnarMarkValue reads a value of the kind columnar_mark. It fails
// when the version is not 1, when the value ends before the chunk, and when
// the chunk is empty or not in its canonical encoding, so each value has one
// encoding.
func DecodeColumnarMarkValue(val []byte) (oldestMarkedAtMicros ids.EpochMicros, chunk bitmap.Chunk, err error) {
	if len(val) <= columnarMarkHeader {
		return 0, bitmap.Chunk{}, fmt.Errorf("decode a columnar_mark value: the value has %d bytes, want more than %d", len(val), columnarMarkHeader)
	}
	if val[0] != columnarMarkVersion {
		return 0, bitmap.Chunk{}, fmt.Errorf("decode a columnar_mark value: the version is %d, want %d", val[0], columnarMarkVersion)
	}
	chunk, err = bitmap.DecodeChunk(val[columnarMarkHeader:])
	if err != nil {
		return 0, bitmap.Chunk{}, fmt.Errorf("decode a columnar_mark value: %w", err)
	}
	return ids.EpochMicros(binary.BigEndian.Uint64(val[1:])), chunk, nil
}

// DecodeColumnarMarkPrefix reads the table ID and the tenant of a key of
// the kind columnar_mark, or of the start of a span of its keys, and returns
// the bytes after them: the encoded chunk ID of a key, and nothing for the
// start of the span of one tenant.
func DecodeColumnarMarkPrefix(key []byte, tenantTypeID ids.TenantTypeID) (tableID ids.ObjectID, tenant keyspace.Tenant, rest []byte, err error) {
	rest, err = keyenc.CutTag(key, keys.ColumnarMark)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, err
	}
	tableID, rest, err = keyenc.DecodeObjectID(rest)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode a columnar_mark key: %w", err)
	}
	tenant, rest, err = keyenc.DecodeTableTenant(rest, tenantTypeID)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode a columnar_mark key: %w", err)
	}
	return tableID, tenant, rest, nil
}
