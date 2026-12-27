// Package backupfmt defines the backup object key layout, object framing
// envelope, and deterministic Protobuf codecs shared by backup writers,
// restore readers, and tests.
//
// Invariants:
//   - Every stored backup object is framed as a 32-byte header ("OSMIABKP",
//     little-endian envelope_version = 1, 16-byte non-zero database_id,
//     little-endian CRC-32C of the first 28 bytes), followed by the payload
//     bytes, followed by a 4-byte little-endian CRC-32C of the payload.
//   - Content-addressed object keys hash the payload bytes without the 32-byte
//     envelope header or 4-byte trailer.
//   - BaseManifest logical paths are relative slash-separated paths with no
//     empty, ".", or ".." segments, no backslashes, and no duplicates.
//   - Every decoder enforces the current format version, rejects zero
//     DatabaseID values, and stays within linear allocation bounds.
package backupfmt

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
)

const (
	// EnvelopeHeaderSize is the fixed byte length of an object envelope header.
	EnvelopeHeaderSize = 32
	// EnvelopeTrailerSize is the fixed byte length of the trailing payload
	// CRC-32C checksum.
	EnvelopeTrailerSize = 4
	// EnvelopeVersion is the current object envelope version.
	EnvelopeVersion uint32 = 1
	// ManifestVersion is the current BaseManifest format version.
	ManifestVersion uint32 = 1
)

var (
	envelopeMagic = [8]byte{'O', 'S', 'M', 'I', 'A', 'B', 'K', 'P'}
	crc32cTable   = crc32.MakeTable(crc32.Castagnoli)
)

// EnvelopeHeader holds the validated metadata decoded from a 32-byte object
// envelope header.
type EnvelopeHeader struct {
	Version    uint32
	DatabaseID ids.DatabaseID
}

// EncodeEnvelopeHeader writes the 32-byte envelope header for dbID.
func EncodeEnvelopeHeader(dbID ids.DatabaseID) ([EnvelopeHeaderSize]byte, error) {
	if dbID == (ids.DatabaseID{}) {
		return [EnvelopeHeaderSize]byte{}, errors.New("encode backup envelope header: database ID is zero")
	}
	var hdr [EnvelopeHeaderSize]byte
	copy(hdr[0:8], envelopeMagic[:])
	binary.LittleEndian.PutUint32(hdr[8:12], EnvelopeVersion)
	idBytes := dbID.Bytes()
	copy(hdr[12:28], idBytes[:])
	binary.LittleEndian.PutUint32(hdr[28:32], crc32.Checksum(hdr[0:28], crc32cTable))
	return hdr, nil
}

// HeaderError reports a malformed or unsupported backup envelope header and
// the byte offset of the offending field within the 32-byte header.
type HeaderError struct {
	Offset int64
	Msg    string
	Err    error
}

func (e *HeaderError) Error() string {
	return "decode backup envelope header: " + e.Msg
}

func (e *HeaderError) Unwrap() error { return e.Err }

// DecodeEnvelopeHeader validates and decodes a 32-byte envelope header.
func DecodeEnvelopeHeader(b []byte) (EnvelopeHeader, error) {
	if len(b) != EnvelopeHeaderSize {
		return EnvelopeHeader{}, &HeaderError{Offset: 0, Msg: fmt.Sprintf("got %d bytes, want %d", len(b), EnvelopeHeaderSize)}
	}
	if !bytes.Equal(b[0:8], envelopeMagic[:]) {
		return EnvelopeHeader{}, &HeaderError{Offset: 0, Msg: "invalid magic"}
	}
	wantCRC := binary.LittleEndian.Uint32(b[28:32])
	gotCRC := crc32.Checksum(b[0:28], crc32cTable)
	if gotCRC != wantCRC {
		return EnvelopeHeader{}, &HeaderError{Offset: 28, Msg: fmt.Sprintf("crc32c mismatch: got %08x, want %08x", gotCRC, wantCRC)}
	}
	ver := binary.LittleEndian.Uint32(b[8:12])
	if ver != EnvelopeVersion {
		return EnvelopeHeader{}, &HeaderError{Offset: 8, Msg: fmt.Sprintf("unsupported version %d, want %d", ver, EnvelopeVersion)}
	}
	dbID, err := ids.DatabaseIDFromBytes(b[12:28])
	if err != nil {
		return EnvelopeHeader{}, &HeaderError{Offset: 12, Msg: err.Error(), Err: err}
	}
	return EnvelopeHeader{Version: ver, DatabaseID: dbID}, nil
}

// EncodeEnvelope wraps payload in a 32-byte header and 4-byte trailing CRC-32C
// checksum.
func EncodeEnvelope(dbID ids.DatabaseID, payload []byte) ([]byte, error) {
	hdr, err := EncodeEnvelopeHeader(dbID)
	if err != nil {
		return nil, err
	}
	if len(payload) > math.MaxInt-EnvelopeHeaderSize-EnvelopeTrailerSize {
		return nil, fmt.Errorf("encode backup envelope: payload of %d bytes overflows the object size", len(payload))
	}
	out := make([]byte, EnvelopeHeaderSize+len(payload)+EnvelopeTrailerSize)
	copy(out[:EnvelopeHeaderSize], hdr[:])
	copy(out[EnvelopeHeaderSize:EnvelopeHeaderSize+len(payload)], payload)
	binary.LittleEndian.PutUint32(out[EnvelopeHeaderSize+len(payload):], crc32.Checksum(payload, crc32cTable))
	return out, nil
}

// DecodeEnvelope validates the header and payload CRC-32C checksum of data and
// returns the decoded header and the payload subslice of data. The caller must
// not mutate data while using the returned payload slice.
func DecodeEnvelope(data []byte) (EnvelopeHeader, []byte, error) {
	if len(data) < EnvelopeHeaderSize+EnvelopeTrailerSize {
		return EnvelopeHeader{}, nil, fmt.Errorf("decode backup envelope: got %d bytes, want at least %d", len(data), EnvelopeHeaderSize+EnvelopeTrailerSize)
	}
	hdr, err := DecodeEnvelopeHeader(data[:EnvelopeHeaderSize])
	if err != nil {
		return EnvelopeHeader{}, nil, err
	}
	payloadEnd := len(data) - EnvelopeTrailerSize
	payload := data[EnvelopeHeaderSize:payloadEnd]
	wantCRC := binary.LittleEndian.Uint32(data[payloadEnd:])
	gotCRC := crc32.Checksum(payload, crc32cTable)
	if gotCRC != wantCRC {
		return EnvelopeHeader{}, nil, fmt.Errorf("decode backup envelope: payload crc32c mismatch: got %08x, want %08x", gotCRC, wantCRC)
	}
	return hdr, payload, nil
}
