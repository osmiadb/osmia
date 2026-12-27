// Package watermark encodes and decodes opaque causal watermark tokens.
//
// Wire format v1 is a fixed-order big-endian binary payload wrapped in strict
// unpadded URL-safe base64 (base64.RawURLEncoding.Strict()):
//
//	[1B version = 1]
//	[40B DatabaseHistory: 16B DatabaseID, 8B big-endian HistoryNumber, 16B HistoryID]
//	[1B partitionFlag: 0x00 (NoTenant) | 0x01 (Tenant)]
//	  when 0x01: [8B TenantTypeID][1B tenantIDLen (1..128)][ASCII tenant ID]
//	[8B LSN]
//	[1B hasRef: 0x00 | 0x01][8B RefLSN (must be 0 when hasRef == 0x00)]
//	[8B CatalogVersion]
//	[8B ShardMapEpoch]
//	[4B Castagnoli CRC-32C over all preceding bytes]
//
// The binary length ranges from 79 bytes (NoTenant) to 216 bytes (Tenant with
// a 128-byte ID), so the encoded string length never exceeds MaxEncodedBytes
// (288 bytes).
//
// # Invariants
//
//   - Encode and Decode validate every field symmetrically: valid
//     DatabaseHistory (non-zero DatabaseID, HistoryNumber >= 1, and non-zero
//     HistoryID), partitionFlag in {0x00, 0x01}, TenantTypeID in
//     1..keyspace.MaxTenantTypeID-1 when Tenant is set, tenant ID length in
//     1..128 with ASCII bytes in [a-zA-Z0-9._:-], hasRef in {0x00, 0x01} with
//     RefLSN == 0 when hasRef == 0x00, exact payload length with no trailing
//     bytes, strict base64 padding bits, and matching CRC-32C.
//   - Decode rejects len(s) == 0 or len(s) > MaxEncodedBytes in O(1) time with
//     zero heap allocations.
//   - Token and Pos never implement dberr.Named, and errors returned by Encode
//     and Decode never echo raw token or tenant ID bytes.
package watermark

import (
	"encoding/base64"
	"encoding/binary"
	"hash/crc32"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	// Version is the binary wire format version emitted by Encode and accepted
	// by Decode.
	Version byte = 1

	// MaxTenantIDBytes is the maximum length of an encoded tenant ID.
	MaxTenantIDBytes = 128

	// MinBinaryBytes is the decoded length of a NoTenant watermark token.
	MinBinaryBytes = 79

	// MaxBinaryBytes is the decoded length of a Tenant watermark token with a
	// MaxTenantIDBytes tenant ID.
	MaxBinaryBytes = 216

	// MaxEncodedBytes is the maximum base64 length of a watermark token.
	MaxEncodedBytes = 288

	partitionOffset = 1 + ids.DatabaseHistorySize
	tenantHeaderLen = 8 + 1 // TenantTypeID + tenantIDLen
	fixedTailBytes  = 8 + 1 + 8 + 8 + 8 + 4

	partitionNone   byte = 0x00
	partitionTenant byte = 0x01

	refNone byte = 0x00
	refSome byte = 0x01

	minEncodedBytes = (MinBinaryBytes*8 + 5) / 6
)

var (
	crc32cTable = crc32.MakeTable(crc32.Castagnoli)
	strictB64   = base64.RawURLEncoding.Strict()
)

type decodeError string

func (e decodeError) Error() string { return string(e) }

const (
	errInvalidDatabaseHistory decodeError = "watermark has invalid database history"
	errInvalidPartitionFlag   decodeError = "watermark has invalid partition flag"
	errInvalidTenantTypeID    decodeError = "watermark has invalid tenant type ID"
	errInvalidTenantIDLen     decodeError = "watermark has invalid tenant ID length"
	errInvalidTenantIDByte    decodeError = "watermark has invalid tenant ID byte"
	errInvalidLength          decodeError = "watermark has invalid encoded length"
	errInvalidBase64          decodeError = "watermark has invalid base64 encoding"
	errInvalidChecksum        decodeError = "watermark checksum mismatch"
	errInvalidVersion         decodeError = "watermark has unsupported version"
	errInvalidTrailingBytes   decodeError = "watermark has unexpected binary length"
	errInvalidRefFlag         decodeError = "watermark has invalid reference LSN flag"
	errNonZeroAbsentRefLSN    decodeError = "watermark has non-zero reference LSN with absent flag"
)

// Pos is the shard, optional RefKV, catalog, and ShardMap position carried by
// a watermark token.
//
//exhaustruct:enforce
type Pos struct {
	LSN            logentry.LSN
	RefLSN         opt.Val[logentry.LSN]
	CatalogVersion ids.CatalogVersion
	ShardMapEpoch  ids.ShardMapEpoch
}

// Token holds the database history identity, partition, and causal position
// encoded in an opaque watermark string.
//
//exhaustruct:enforce
type Token struct {
	DatabaseHistory ids.DatabaseHistory
	Partition       keyspace.Tenant
	Pos             Pos
}

// Encode serializes tok into a canonical strict base64.RawURLEncoding string
// of at most MaxEncodedBytes bytes.
func Encode(tok Token) (string, error) {
	if err := tok.DatabaseHistory.Validate(); err != nil {
		return "", errInvalidDatabaseHistory
	}
	histBytes := tok.DatabaseHistory.Bytes()

	var raw [MaxBinaryBytes]byte
	raw[0] = Version
	copy(raw[1:partitionOffset], histBytes[:])
	off := partitionOffset

	if tok.Partition.HasTenant() {
		typeID := tok.Partition.TypeID()
		if typeID == ids.NoTenantType || typeID >= keyspace.MaxTenantTypeID {
			return "", errInvalidTenantTypeID
		}
		id, _ := tok.Partition.ID()
		if len(id) == 0 || len(id) > MaxTenantIDBytes {
			return "", errInvalidTenantIDLen
		}
		for i := range len(id) {
			if !isTenantIDByte(id[i]) {
				return "", errInvalidTenantIDByte
			}
		}
		raw[off] = partitionTenant
		off++
		binary.BigEndian.PutUint64(raw[off:off+8], uint64(typeID))
		off += 8
		raw[off] = byte(len(id))
		off++
		off += copy(raw[off:], id)
	} else {
		raw[off] = partitionNone
		off++
	}

	binary.BigEndian.PutUint64(raw[off:off+8], uint64(tok.Pos.LSN))
	off += 8
	if ref, ok := tok.Pos.RefLSN.Get(); ok {
		raw[off] = refSome
		off++
		binary.BigEndian.PutUint64(raw[off:off+8], uint64(ref))
	} else {
		raw[off] = refNone
		off++
		binary.BigEndian.PutUint64(raw[off:off+8], 0)
	}
	off += 8
	binary.BigEndian.PutUint64(raw[off:off+8], uint64(tok.Pos.CatalogVersion))
	off += 8
	binary.BigEndian.PutUint64(raw[off:off+8], uint64(tok.Pos.ShardMapEpoch))
	off += 8

	sum := checksumCRC32C(raw[:off])
	binary.BigEndian.PutUint32(raw[off:off+4], sum)
	off += 4

	var enc [MaxEncodedBytes]byte
	encLen := strictB64.EncodedLen(off)
	strictB64.Encode(enc[:encLen], raw[:off])
	return string(enc[:encLen]), nil
}

// Decode parses and validates a watermark token encoded by Encode. Inputs
// outside 1..MaxEncodedBytes bytes are rejected in O(1) time with zero heap
// allocations.
func Decode(s string) (Token, error) {
	if len(s) == 0 || len(s) > MaxEncodedBytes || len(s) < minEncodedBytes {
		return Token{}, errInvalidLength
	}
	var enc [MaxEncodedBytes]byte
	n := copy(enc[:], s)
	// encoding/base64 ignores '\r' and '\n' even in Strict mode, so restrict
	// every byte to the unpadded URL-safe base64 alphabet first.
	for i := range n {
		if !isBase64URLByte(enc[i]) {
			return Token{}, errInvalidBase64
		}
	}

	var raw [MaxBinaryBytes]byte
	decodedLen, err := strictB64.Decode(raw[:], enc[:n])
	if err != nil {
		return Token{}, errInvalidBase64
	}
	if decodedLen < MinBinaryBytes || decodedLen > MaxBinaryBytes {
		return Token{}, errInvalidTrailingBytes
	}

	payloadLen := decodedLen - 4
	wantSum := binary.BigEndian.Uint32(raw[payloadLen:decodedLen])
	if checksumCRC32C(raw[:payloadLen]) != wantSum {
		return Token{}, errInvalidChecksum
	}

	if raw[0] != Version {
		return Token{}, errInvalidVersion
	}
	dbHistory, err := ids.DatabaseHistoryFromBytes(raw[1:partitionOffset])
	if err != nil {
		return Token{}, errInvalidDatabaseHistory
	}

	off := partitionOffset
	var part keyspace.Tenant
	switch raw[off] {
	case partitionNone:
		off++
		part = keyspace.NoTenant()
	case partitionTenant:
		off++
		if off+tenantHeaderLen+fixedTailBytes > decodedLen {
			return Token{}, errInvalidTrailingBytes
		}
		typeID := ids.TenantTypeID(binary.BigEndian.Uint64(raw[off : off+8]))
		off += 8
		if typeID == ids.NoTenantType || typeID >= keyspace.MaxTenantTypeID {
			return Token{}, errInvalidTenantTypeID
		}
		idLen := int(raw[off])
		off++
		if idLen == 0 || idLen > MaxTenantIDBytes {
			return Token{}, errInvalidTenantIDLen
		}
		if off+idLen+fixedTailBytes != decodedLen {
			return Token{}, errInvalidTrailingBytes
		}
		idBytes := raw[off : off+idLen]
		for i := range len(idBytes) {
			if !isTenantIDByte(idBytes[i]) {
				return Token{}, errInvalidTenantIDByte
			}
		}
		part = keyspace.ForTenant(typeID, string(idBytes))
		off += idLen
	default:
		return Token{}, errInvalidPartitionFlag
	}

	if off+fixedTailBytes != decodedLen {
		return Token{}, errInvalidTrailingBytes
	}

	lsn := logentry.LSN(binary.BigEndian.Uint64(raw[off : off+8]))
	off += 8

	hasRef := raw[off]
	off++
	rawRef := binary.BigEndian.Uint64(raw[off : off+8])
	off += 8
	var refLSN opt.Val[logentry.LSN]
	switch hasRef {
	case refNone:
		if rawRef != 0 {
			return Token{}, errNonZeroAbsentRefLSN
		}
	case refSome:
		refLSN = opt.Some(logentry.LSN(rawRef))
	default:
		return Token{}, errInvalidRefFlag
	}

	catVer := ids.CatalogVersion(binary.BigEndian.Uint64(raw[off : off+8]))
	off += 8
	epoch := ids.ShardMapEpoch(binary.BigEndian.Uint64(raw[off : off+8]))

	return Token{
		DatabaseHistory: dbHistory,
		Partition:       part,
		Pos: Pos{
			LSN:            lsn,
			RefLSN:         refLSN,
			CatalogVersion: catVer,
			ShardMapEpoch:  epoch,
		},
	}, nil
}

// checksumCRC32C computes Castagnoli CRC-32C without letting p escape through
// hash/crc32's assembly dispatch.
func checksumCRC32C(p []byte) uint32 {
	crc := ^uint32(0)
	for _, b := range p {
		crc = crc32cTable[byte(crc)^b] ^ (crc >> 8)
	}
	return ^crc
}

// isBase64URLByte reports whether c belongs to the base64.RawURLEncoding
// alphabet [A-Za-z0-9_-].
func isBase64URLByte(c byte) bool {
	return ('A' <= c && c <= 'Z') || ('a' <= c && c <= 'z') || ('0' <= c && c <= '9') || c == '-' || c == '_'
}

// isTenantIDByte matches the ASCII tenant ID grammar: letters, digits, '.',
// '_', ':', and '-'.
func isTenantIDByte(c byte) bool {
	return ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9') ||
		c == '.' || c == '_' || c == ':' || c == '-'
}
