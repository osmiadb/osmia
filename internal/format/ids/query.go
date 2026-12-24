package ids

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"uuid"
)

// QueryIDSize is the encoded length of a QueryID in bytes.
const QueryIDSize = 16

// QueryID identifies one running query or transaction in system.queries and
// audit events. Every constructor rejects 16 zero bytes; use opt.Val[QueryID]
// when a query ID may be absent.
type QueryID struct {
	b [QueryIDSize]byte
}

// NewQueryID reads 16 bytes from r (typically crypto/rand.Reader) and returns
// them as a non-zero QueryID.
func NewQueryID(r io.Reader) (QueryID, error) {
	if r == nil {
		return QueryID{}, errors.New("generate query ID: reader is nil")
	}
	var b [QueryIDSize]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return QueryID{}, fmt.Errorf("generate query ID: %w", err)
	}
	return QueryIDFromBytes(b[:])
}

// QueryIDFromBytes decodes a 16-byte non-zero QueryID.
func QueryIDFromBytes(b []byte) (QueryID, error) {
	if len(b) != QueryIDSize {
		return QueryID{}, fmt.Errorf("decode query ID: got %d bytes, want %d", len(b), QueryIDSize)
	}
	var out [QueryIDSize]byte
	copy(out[:], b)
	if out == ([QueryIDSize]byte{}) {
		return QueryID{}, errors.New("decode query ID: value is all zeros")
	}
	return QueryID{b: out}, nil
}

// ParseQueryID parses a canonical hyphenated non-zero UUID string as a
// QueryID. Uppercase hex digits are accepted and formatted as lowercase by
// String.
func ParseQueryID(s string) (QueryID, error) {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return QueryID{}, errors.New("parse query ID: value is not a canonical hyphenated UUID")
	}
	u, err := uuid.Parse(s)
	if err != nil {
		return QueryID{}, fmt.Errorf("parse query ID: %w", err)
	}
	if u == uuid.Nil() {
		return QueryID{}, errors.New("parse query ID: value is all zeros")
	}
	return QueryID{b: u}, nil
}

// Bytes returns a copy of the 16-byte representation of id.
func (id QueryID) Bytes() [QueryIDSize]byte { return id.b }

// String returns id as a lowercase canonical hyphenated UUID.
func (id QueryID) String() string { return uuid.UUID(id.b).String() }

// IdentName implements dberr.Named.
func (id QueryID) IdentName() string { return id.String() }

// MarshalText encodes id as a canonical lowercase hyphenated UUID.
func (id QueryID) MarshalText() ([]byte, error) {
	if id.b == ([QueryIDSize]byte{}) {
		return nil, errors.New("marshal query ID: value is all zeros")
	}
	return []byte(id.String()), nil
}

// UnmarshalText decodes a canonical hyphenated non-zero UUID into id.
func (id *QueryID) UnmarshalText(text []byte) error {
	parsed, err := ParseQueryID(string(text))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// StatementFingerprintSize is the byte length of a StatementFingerprint.
const StatementFingerprintSize = 32

// StatementFingerprint is the SHA-256 digest of a full untruncated normalized
// SQL statement shape.
type StatementFingerprint [StatementFingerprintSize]byte

// String returns the fingerprint as 64 lowercase hexadecimal digits.
func (f StatementFingerprint) String() string { return hex.EncodeToString(f[:]) }

// StatsPeriodMicros is the width of one statistics aggregation period (10
// minutes in UTC).
const StatsPeriodMicros int64 = 10 * 60 * 1_000_000

// StatsPeriodStart is the start of a 10-minute UTC statistics aggregation
// period, in microseconds since the Unix epoch.
type StatsPeriodStart int64

// StatsPeriodStartOf floors t down to the start of its 10-minute UTC period.
func StatsPeriodStartOf(t EpochMicros) StatsPeriodStart {
	v := int64(t)
	rem := v % StatsPeriodMicros
	if rem < 0 {
		rem += StatsPeriodMicros
	}
	return StatsPeriodStart(v - rem)
}

// EpochMicros returns p as an EpochMicros timestamp.
func (p StatsPeriodStart) EpochMicros() EpochMicros { return EpochMicros(p) }

// IsAligned reports whether p lies on a 10-minute UTC boundary.
func (p StatsPeriodStart) IsAligned() bool { return int64(p)%StatsPeriodMicros == 0 }
