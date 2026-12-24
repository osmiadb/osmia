package ids

import (
	"errors"
	"fmt"
	"io"
	"uuid"
)

// WatchIDSize is the encoded length of a WatchID in bytes.
const WatchIDSize = 16

// WatchID identifies one Watch stream in system.watches, KILL WATCH, and audit
// events. Every constructor rejects 16 zero bytes; use opt.Val[WatchID] when a
// watch ID may be absent.
type WatchID struct {
	b [WatchIDSize]byte
}

// NewWatchID reads 16 bytes from r (typically crypto/rand.Reader) and returns
// them as a non-zero WatchID.
func NewWatchID(r io.Reader) (WatchID, error) {
	if r == nil {
		return WatchID{}, errors.New("generate watch ID: reader is nil")
	}
	var b [WatchIDSize]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return WatchID{}, fmt.Errorf("generate watch ID: %w", err)
	}
	return WatchIDFromBytes(b[:])
}

// WatchIDFromBytes decodes a 16-byte non-zero WatchID.
func WatchIDFromBytes(b []byte) (WatchID, error) {
	if len(b) != WatchIDSize {
		return WatchID{}, fmt.Errorf("decode watch ID: got %d bytes, want %d", len(b), WatchIDSize)
	}
	var out [WatchIDSize]byte
	copy(out[:], b)
	if out == ([WatchIDSize]byte{}) {
		return WatchID{}, errors.New("decode watch ID: value is all zeros")
	}
	return WatchID{b: out}, nil
}

// ParseWatchID parses a canonical hyphenated non-zero UUID string as a
// WatchID. Uppercase hex digits are accepted and formatted as lowercase by
// String.
func ParseWatchID(s string) (WatchID, error) {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return WatchID{}, errors.New("parse watch ID: value is not a canonical hyphenated UUID")
	}
	u, err := uuid.Parse(s)
	if err != nil {
		return WatchID{}, fmt.Errorf("parse watch ID: %w", err)
	}
	if u == uuid.Nil() {
		return WatchID{}, errors.New("parse watch ID: value is all zeros")
	}
	return WatchID{b: u}, nil
}

// UUID returns id as a standard library uuid.UUID.
func (id WatchID) UUID() uuid.UUID { return uuid.UUID(id.b) }

// Bytes returns a copy of the 16-byte representation of id.
func (id WatchID) Bytes() [WatchIDSize]byte { return id.b }

// QueryID returns the QueryID sharing the 16-byte identifier of id.
func (id WatchID) QueryID() QueryID { return QueryID(id) }

// String returns id as a lowercase canonical hyphenated UUID.
func (id WatchID) String() string { return uuid.UUID(id.b).String() }

// IdentName implements dberr.Named.
func (id WatchID) IdentName() string { return id.String() }

// MarshalText encodes id as a canonical lowercase hyphenated UUID.
func (id WatchID) MarshalText() ([]byte, error) {
	if id.b == ([WatchIDSize]byte{}) {
		return nil, errors.New("marshal watch ID: value is all zeros")
	}
	return []byte(id.String()), nil
}

// UnmarshalText decodes a canonical hyphenated non-zero UUID into id.
func (id *WatchID) UnmarshalText(text []byte) error {
	parsed, err := ParseWatchID(string(text))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}
