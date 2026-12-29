package ids

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
)

// HistoryIDSize is the encoded length of a HistoryID in bytes.
const HistoryIDSize = 16

// DatabaseHistorySize is the encoded length of a DatabaseHistory in bytes:
// 16-byte database UUID, 8-byte big-endian history number, and 16-byte history
// UUID.
const DatabaseHistorySize = DatabaseIDSize + 8 + HistoryIDSize

// HistoryNumber is the 1-based generation number of a database history.
// Each takeover increases it by 1.
type HistoryNumber uint64

// HistoryID identifies one history of a database. Every constructor rejects 16
// zero bytes; use opt.Val[HistoryID] when a history ID may be absent.
type HistoryID struct {
	b [HistoryIDSize]byte
}

// NewHistoryID reads 16 bytes from r (typically crypto/rand.Reader) and
// returns them as a non-zero HistoryID.
func NewHistoryID(r io.Reader) (HistoryID, error) {
	if r == nil {
		return HistoryID{}, errors.New("generate history ID: reader is nil")
	}
	var b [HistoryIDSize]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return HistoryID{}, fmt.Errorf("generate history ID: %w", err)
	}
	return HistoryIDFromBytes(b[:])
}

// HistoryIDFromBytes decodes a 16-byte non-zero HistoryID.
func HistoryIDFromBytes(b []byte) (HistoryID, error) {
	if len(b) != HistoryIDSize {
		return HistoryID{}, fmt.Errorf("decode history ID: got %d bytes, want %d", len(b), HistoryIDSize)
	}
	var out [HistoryIDSize]byte
	copy(out[:], b)
	if out == ([HistoryIDSize]byte{}) {
		return HistoryID{}, errors.New("decode history ID: value is all zeros")
	}
	return HistoryID{b: out}, nil
}

// ParseHistoryID parses a 32-character lowercase hexadecimal non-zero
// HistoryID.
func ParseHistoryID(s string) (HistoryID, error) {
	if len(s) != HistoryIDSize*2 {
		return HistoryID{}, fmt.Errorf("parse history ID: got %d chars, want %d", len(s), HistoryIDSize*2)
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return HistoryID{}, fmt.Errorf("parse history ID: invalid hex char at byte %d", i)
		}
	}
	var out [HistoryIDSize]byte
	if _, err := hex.Decode(out[:], []byte(s)); err != nil {
		return HistoryID{}, fmt.Errorf("parse history ID: %w", err)
	}
	if out == ([HistoryIDSize]byte{}) {
		return HistoryID{}, errors.New("parse history ID: value is all zeros")
	}
	return HistoryID{b: out}, nil
}

// Bytes returns a copy of the 16-byte representation of id.
func (id HistoryID) Bytes() [HistoryIDSize]byte { return id.b }

// String returns id as 32 lowercase hexadecimal characters.
func (id HistoryID) String() string { return hex.EncodeToString(id.b[:]) }

// IdentName implements dberr.Named.
func (id HistoryID) IdentName() string { return id.String() }

// MarshalText encodes id as 32 lowercase hexadecimal characters.
func (id HistoryID) MarshalText() ([]byte, error) {
	if id.b == ([HistoryIDSize]byte{}) {
		return nil, errors.New("marshal history ID: value is all zeros")
	}
	return []byte(id.String()), nil
}

// UnmarshalText decodes 32 lowercase hexadecimal characters for a non-zero
// HistoryID into id.
func (id *HistoryID) UnmarshalText(text []byte) error {
	parsed, err := ParseHistoryID(string(text))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// DatabaseHistory identifies a database instance at one history generation:
// its non-zero database ID, its 1-based history number, and its non-zero
// history ID.
type DatabaseHistory struct {
	dbID      DatabaseID
	number    HistoryNumber
	historyID HistoryID
}

// NewDatabaseHistory validates and returns a DatabaseHistory value.
func NewDatabaseHistory(dbID DatabaseID, number HistoryNumber, historyID HistoryID) (DatabaseHistory, error) {
	h := DatabaseHistory{dbID: dbID, number: number, historyID: historyID}
	if err := h.Validate(); err != nil {
		return DatabaseHistory{}, err
	}
	return h, nil
}

// NewInitialDatabaseHistory reads random database and history IDs from r
// (typically crypto/rand.Reader) and returns a DatabaseHistory with history
// number 1.
func NewInitialDatabaseHistory(r io.Reader) (DatabaseHistory, error) {
	dbID, err := NewDatabaseID(r)
	if err != nil {
		return DatabaseHistory{}, fmt.Errorf("create initial database ID: %w", err)
	}
	histID, err := NewHistoryID(r)
	if err != nil {
		return DatabaseHistory{}, fmt.Errorf("create initial history ID: %w", err)
	}
	id, err := NewDatabaseHistory(dbID, 1, histID)
	if err != nil {
		return DatabaseHistory{}, fmt.Errorf("create initial database history: %w", err)
	}
	return id, nil
}

// Validate reports whether h holds a non-zero database ID, a history number
// of at least 1, and a non-zero history ID.
func (h DatabaseHistory) Validate() error {
	if h.dbID == (DatabaseID{}) {
		return errors.New("database history: database ID is zero")
	}
	if h.number == 0 {
		return errors.New("database history: history number is 0")
	}
	if h.historyID == (HistoryID{}) {
		return errors.New("database history: history ID is zero")
	}
	return nil
}

// DatabaseHistoryFromBytes decodes a 40-byte DatabaseHistory whose database ID,
// history number, and history ID are all non-zero.
func DatabaseHistoryFromBytes(b []byte) (DatabaseHistory, error) {
	if len(b) != DatabaseHistorySize {
		return DatabaseHistory{}, fmt.Errorf("decode database history: got %d bytes, want %d", len(b), DatabaseHistorySize)
	}
	dbID, err := DatabaseIDFromBytes(b[:DatabaseIDSize])
	if err != nil {
		return DatabaseHistory{}, fmt.Errorf("decode database history: %w", err)
	}
	num := HistoryNumber(binary.BigEndian.Uint64(b[DatabaseIDSize : DatabaseIDSize+8]))
	hid, err := HistoryIDFromBytes(b[DatabaseIDSize+8:])
	if err != nil {
		return DatabaseHistory{}, fmt.Errorf("decode database history: %w", err)
	}
	return NewDatabaseHistory(dbID, num, hid)
}

// Bytes returns a copy of the 40-byte big-endian representation of h.
func (h DatabaseHistory) Bytes() [DatabaseHistorySize]byte {
	var out [DatabaseHistorySize]byte
	dbBytes := h.dbID.Bytes()
	copy(out[:DatabaseIDSize], dbBytes[:])
	binary.BigEndian.PutUint64(out[DatabaseIDSize:DatabaseIDSize+8], uint64(h.number))
	histBytes := h.historyID.Bytes()
	copy(out[DatabaseIDSize+8:], histBytes[:])
	return out
}

// DatabaseID returns the database ID of h.
func (h DatabaseHistory) DatabaseID() DatabaseID { return h.dbID }

// Number returns the 1-based history number of h.
func (h DatabaseHistory) Number() HistoryNumber { return h.number }

// HistoryID returns the history ID of h.
func (h DatabaseHistory) HistoryID() HistoryID { return h.historyID }

// String returns a compact human-readable form of h.
func (h DatabaseHistory) String() string {
	return fmt.Sprintf("%s#%d-%s", h.dbID, h.number, h.historyID)
}
