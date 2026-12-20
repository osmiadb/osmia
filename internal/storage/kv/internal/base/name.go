package base

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// FileKind is the kind of a file that a FileName names.
type FileKind uint8

// The kinds of a file. The zero FileKind is not a kind.
const (
	// DataFile is a data file.
	DataFile FileKind = 1
	// ValueFile is a value file.
	ValueFile FileKind = 2
)

// Extension returns the extension of the names of the files of the kind,
// with its dot, or "" for a number that is not a kind.
func (k FileKind) Extension() string {
	switch k {
	case DataFile:
		return ".data"
	case ValueFile:
		return ".value"
	}
	return ""
}

func (k FileKind) String() string {
	switch k {
	case DataFile:
		return "data file"
	case ValueFile:
		return "value file"
	}
	return fmt.Sprintf("file kind %d", uint8(k))
}

// FileName is the name of a data file or a value file: the SHA-256 of all
// the bytes of the file, and the kind of the file. The zero FileName names no
// file.
type FileName struct {
	kind FileKind
	sum  [sha256.Size]byte
}

// NewFileName returns the name of a file of the kind whose bytes have the
// SHA-256 sum. It panics when kind is not a kind, because only the code of
// the storage engine picks the kind.
func NewFileName(kind FileKind, sum [sha256.Size]byte) FileName {
	if kind.Extension() == "" {
		// Precondition: callers pass DataFile or ValueFile.
		panic(fmt.Sprintf("base: %s is not a kind of a file", kind))
	}
	return FileName{kind: kind, sum: sum}
}

// FileNameOf returns the name of a file of the kind with the bytes data.
func FileNameOf(kind FileKind, data []byte) FileName {
	return NewFileName(kind, sha256.Sum256(data))
}

// Kind returns the kind of the file.
func (n FileName) Kind() FileKind { return n.kind }

// Sum returns the SHA-256 of the bytes of the file.
func (n FileName) Sum() [sha256.Size]byte { return n.sum }

// IsZero reports whether n is the zero FileName.
func (n FileName) IsZero() bool { return n.kind == 0 }

// String returns the name as the directory holds it: the sum in lowercase
// hexadecimal, and the extension of the kind.
func (n FileName) String() string {
	return hex.EncodeToString(n.sum[:]) + n.kind.Extension()
}

// Compare returns -1, 0, or 1 when the name a is before, the same as, or
// after b, in the order of their strings.
func (a FileName) Compare(b FileName) int { return strings.Compare(a.String(), b.String()) }

// ParseFileName returns the FileName that s writes. ok is false when s is
// not the name of a data file or a value file, such as the name of a
// manifest or of a temporary file.
func ParseFileName(s string) (n FileName, ok bool) {
	const hexLen = 2 * sha256.Size
	if len(s) <= hexLen {
		return FileName{}, false
	}
	var kind FileKind
	for _, k := range []FileKind{DataFile, ValueFile} {
		if s[hexLen:] == k.Extension() {
			kind = k
		}
	}
	if kind == 0 {
		return FileName{}, false
	}
	var sum [sha256.Size]byte
	for i := range hexLen {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return FileName{}, false
		}
	}
	if _, err := hex.Decode(sum[:], []byte(s[:hexLen])); err != nil {
		return FileName{}, false
	}
	return FileName{kind: kind, sum: sum}, true
}
