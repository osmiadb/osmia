package ids

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
)

// HistoryIDSize is the encoded length of a HistoryID in bytes.
const HistoryIDSize = 16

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
