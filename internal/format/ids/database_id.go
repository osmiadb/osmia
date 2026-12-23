package ids

import (
	"errors"
	"fmt"
	"io"
	"uuid"
)

// DatabaseIDSize is the encoded length of a DatabaseID in bytes.
const DatabaseIDSize = 16

// DatabaseID identifies one database instance. Every constructor rejects 16
// zero bytes; use opt.Val[DatabaseID] when a database ID may be absent.
type DatabaseID struct {
	b [DatabaseIDSize]byte
}

// NewDatabaseID reads 16 bytes from r (typically crypto/rand.Reader) and
// returns them as a non-zero DatabaseID.
func NewDatabaseID(r io.Reader) (DatabaseID, error) {
	if r == nil {
		return DatabaseID{}, errors.New("generate database ID: reader is nil")
	}
	var b [DatabaseIDSize]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return DatabaseID{}, fmt.Errorf("generate database ID: %w", err)
	}
	return DatabaseIDFromBytes(b[:])
}

// DatabaseIDFromBytes decodes a 16-byte non-zero DatabaseID.
func DatabaseIDFromBytes(b []byte) (DatabaseID, error) {
	if len(b) != DatabaseIDSize {
		return DatabaseID{}, fmt.Errorf("decode database ID: got %d bytes, want %d", len(b), DatabaseIDSize)
	}
	var out [DatabaseIDSize]byte
	copy(out[:], b)
	if out == ([DatabaseIDSize]byte{}) {
		return DatabaseID{}, errors.New("decode database ID: value is all zeros")
	}
	return DatabaseID{b: out}, nil
}

// ParseDatabaseID parses a canonical hyphenated non-zero UUID string as a
// DatabaseID. Uppercase hex digits are accepted and formatted as lowercase by
// String.
func ParseDatabaseID(s string) (DatabaseID, error) {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return DatabaseID{}, errors.New("parse database ID: value is not a canonical hyphenated UUID")
	}
	u, err := uuid.Parse(s)
	if err != nil {
		return DatabaseID{}, fmt.Errorf("parse database ID: %w", err)
	}
	if u == uuid.Nil() {
		return DatabaseID{}, errors.New("parse database ID: value is all zeros")
	}
	return DatabaseID{b: u}, nil
}

// Bytes returns a copy of the 16-byte representation of id.
func (id DatabaseID) Bytes() [DatabaseIDSize]byte { return id.b }

// String returns id as a lowercase canonical hyphenated UUID.
func (id DatabaseID) String() string { return uuid.UUID(id.b).String() }

// IdentName implements dberr.Named.
func (id DatabaseID) IdentName() string { return id.String() }

// MarshalText encodes id as a canonical lowercase hyphenated UUID.
func (id DatabaseID) MarshalText() ([]byte, error) {
	if id.b == ([DatabaseIDSize]byte{}) {
		return nil, errors.New("marshal database ID: value is all zeros")
	}
	return []byte(id.String()), nil
}

// UnmarshalText decodes a canonical hyphenated non-zero UUID into id.
func (id *DatabaseID) UnmarshalText(text []byte) error {
	parsed, err := ParseDatabaseID(string(text))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}
