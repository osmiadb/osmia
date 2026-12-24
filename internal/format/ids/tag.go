package ids

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/opt"
)

// TagMaxBytes and TagMaxSegments bound the UTF-8 byte length and dot-separated
// segment count of a request Tag.
const (
	TagMaxBytes    = 255
	TagMaxSegments = 16
)

// Tag identifies the application operation that sent a request (for example,
// "checkout.create_order"). Its unexported field holds only validated text
// containing lowercase ASCII letters, digits, '_', and '-' in 1..16 non-empty
// dot-separated segments totaling at most 255 bytes.
type Tag struct {
	s string
}

// ParseTag validates s as a non-empty request Tag.
func ParseTag(s string) (Tag, error) {
	if s == "" {
		return Tag{}, errors.New("parse tag: value is empty")
	}
	if len(s) > TagMaxBytes {
		return Tag{}, fmt.Errorf("parse tag: value has %d bytes, over the limit of %d bytes", len(s), TagMaxBytes)
	}
	segments := 1
	segLen := 0
	for i := range len(s) {
		c := s[i]
		if c == '.' {
			if segLen == 0 {
				return Tag{}, fmt.Errorf("parse tag: empty segment at byte %d", i)
			}
			segments++
			if segments > TagMaxSegments {
				return Tag{}, fmt.Errorf("parse tag: value exceeds the limit of %d segments", TagMaxSegments)
			}
			segLen = 0
			continue
		}
		if !isTagChar(c) {
			return Tag{}, fmt.Errorf("parse tag: invalid byte %#02x at position %d", c, i)
		}
		segLen++
	}
	if segLen == 0 {
		return Tag{}, fmt.Errorf("parse tag: empty segment at byte %d", len(s)-1)
	}
	return Tag{s: s}, nil
}

// ParseOptionalTag validates s as an optional request Tag, returning
// opt.None[Tag]() when s is empty.
func ParseOptionalTag(s string) (opt.Val[Tag], error) {
	if s == "" {
		return opt.None[Tag](), nil
	}
	t, err := ParseTag(s)
	if err != nil {
		return opt.None[Tag](), err
	}
	return opt.Some(t), nil
}

func isTagChar(c byte) bool {
	return ('a' <= c && c <= 'z') || ('0' <= c && c <= '9') || c == '_' || c == '-'
}

// String returns the validated tag text.
func (t Tag) String() string { return t.s }

// IdentName implements dberr.Named.
func (t Tag) IdentName() string { return t.s }
