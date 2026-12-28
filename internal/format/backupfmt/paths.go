package backupfmt

import (
	"errors"
	"fmt"
	"math"
	"strings"
)

// MaxBaseGen is the largest generation number formatted in a fixed 10-digit
// base directory name.
const MaxBaseGen BaseGen = 9_999_999_999

// BaseGen is the monotonically increasing generation number of a base
// checkpoint at one checkpoint LSN.
type BaseGen uint64

// ObjectKey is a validated logical key inside a backup destination.
type ObjectKey struct {
	s string
}

// String returns the canonical slash-separated key string.
func (k ObjectKey) String() string { return k.s }

// IdentName implements dberr.Named.
func (k ObjectKey) IdentName() string { return k.s }

// MarkerKey returns the key of the legacy destination ownership marker object
// checked only to refuse old-format destinations.
func MarkerKey() ObjectKey { return ObjectKey{s: "marker"} }

// CreateCheckKey returns the key of the object that shows whether the destination
// refuses to create an object that exists. No reader of a backup reads it.
func CreateCheckKey() ObjectKey { return ObjectKey{s: "create-check"} }

// ParseObjectKey parses a canonical backup object key produced by MarkerKey,
// CreateCheckKey, FirstItemKey, ItemKey, CommitKey, WALKey, or FileKey.
func ParseObjectKey(s string) (ObjectKey, error) {
	switch s {
	case "marker":
		return MarkerKey(), nil
	case "create-check":
		return CreateCheckKey(), nil
	}
	if key, ok := parseLedgerKey(s); ok {
		return key, nil
	}
	return ObjectKey{}, errors.New("backup object key: unrecognized format")
}

func parseFixedUint(s string) (uint64, bool) {
	var val uint64
	for i := range len(s) {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if val > (math.MaxUint64-d)/10 {
			return 0, false
		}
		val = val*10 + d
	}
	return val, true
}

func validateBaseFilePath(p string) error {
	if len(p) == 0 {
		return errors.New("backup file path is empty")
	}
	if p[0] == '/' || p[len(p)-1] == '/' {
		return fmt.Errorf("backup file path %q must be relative without leading or trailing slash", p)
	}
	for i := range len(p) {
		c := p[i]
		if c == '\\' || c < 0x20 || c == 0x7f {
			return fmt.Errorf("backup file path %q contains forbidden byte at %d", p, i)
		}
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("backup file path %q contains invalid segment %q", p, seg)
		}
	}
	return nil
}
