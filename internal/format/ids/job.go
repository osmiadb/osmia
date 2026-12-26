package ids

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"uuid"
)

// JobIDSize is the encoded length of a JobID in bytes.
const JobIDSize = 16

// JobID identifies one background job. Every constructor rejects 16 zero
// bytes; use opt.Val[JobID] when a job ID may be absent.
type JobID struct {
	b [JobIDSize]byte
}

// NewJobID reads 16 bytes from r (typically crypto/rand.Reader) and returns
// them as a non-zero JobID.
func NewJobID(r io.Reader) (JobID, error) {
	if r == nil {
		return JobID{}, errors.New("generate job ID: reader is nil")
	}
	var b [JobIDSize]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return JobID{}, fmt.Errorf("generate job ID: %w", err)
	}
	return JobIDFromBytes(b[:])
}

// JobIDFromBytes decodes a 16-byte non-zero JobID.
func JobIDFromBytes(b []byte) (JobID, error) {
	if len(b) != JobIDSize {
		return JobID{}, fmt.Errorf("decode job ID: got %d bytes, want %d", len(b), JobIDSize)
	}
	var out [JobIDSize]byte
	copy(out[:], b)
	if out == ([JobIDSize]byte{}) {
		return JobID{}, errors.New("decode job ID: value is all zeros")
	}
	return JobID{b: out}, nil
}

// ParseJobID parses a canonical hyphenated non-zero UUID string as a JobID.
// Uppercase hex digits are accepted and formatted as lowercase by String.
func ParseJobID(s string) (JobID, error) {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return JobID{}, errors.New("parse job ID: value is not a canonical hyphenated UUID")
	}
	u, err := uuid.Parse(s)
	if err != nil {
		return JobID{}, fmt.Errorf("parse job ID: %w", err)
	}
	if u == uuid.Nil() {
		return JobID{}, errors.New("parse job ID: value is all zeros")
	}
	return JobID{b: u}, nil
}

// UUID returns id as a standard library uuid.UUID.
func (id JobID) UUID() uuid.UUID { return uuid.UUID(id.b) }

// Bytes returns a copy of the 16-byte representation of id.
func (id JobID) Bytes() [JobIDSize]byte { return id.b }

// IsZero reports whether id is the unset all-zero value.
func (id JobID) IsZero() bool { return id.b == ([JobIDSize]byte{}) }

// Compare orders id and other by their 16-byte representation.
func (id JobID) Compare(other JobID) int { return bytes.Compare(id.b[:], other.b[:]) }

// MinJobID returns the strictly smallest non-zero JobID across all values in
// lists, or (JobID{}, false) when none is present.
func MinJobID(lists ...[]JobID) (JobID, bool) {
	var best JobID
	found := false
	for _, list := range lists {
		for _, id := range list {
			if id.IsZero() {
				continue
			}
			if !found || id.Compare(best) < 0 {
				best = id
				found = true
			}
		}
	}
	return best, found
}

// String returns id as a lowercase canonical hyphenated UUID.
func (id JobID) String() string { return uuid.UUID(id.b).String() }

// IdentName implements dberr.Named.
func (id JobID) IdentName() string { return id.String() }

// MarshalText encodes id as a canonical lowercase hyphenated UUID.
func (id JobID) MarshalText() ([]byte, error) {
	if id.IsZero() {
		return nil, errors.New("marshal job ID: value is all zeros")
	}
	return []byte(id.String()), nil
}

// UnmarshalText decodes a canonical hyphenated non-zero UUID into id.
func (id *JobID) UnmarshalText(text []byte) error {
	parsed, err := ParseJobID(string(text))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}
