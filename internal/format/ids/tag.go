package ids

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/opt"
)

// TagMaxBytes and TagMaxSegments bound the UTF-8 byte length and dot-separated
// segment count of a request Tag.
const (
	TagMaxBytes    = 255
	TagMaxSegments = 16
)

// TagErrorKind classifies why a request Tag failed validation.
type TagErrorKind uint8

const (
	TagErrEmpty TagErrorKind = iota + 1
	TagErrTooLong
	TagErrEmptySegment
	TagErrTooManySegments
	TagErrUppercase
	TagErrInvalidByte
)

// TagError describes why a request Tag failed ParseTag without retaining any
// raw bytes from the input.
type TagError struct {
	Kind TagErrorKind
	Pos  opt.Val[int] // the byte position of the failure, when it has one
	Size int
}

// Error returns a message describing the validation failure without echoing raw
// input bytes.
func (e *TagError) Error() string {
	switch e.Kind {
	case TagErrEmpty:
		return "parse tag: value is empty"
	case TagErrTooLong:
		return fmt.Sprintf("parse tag: value has %d bytes, over the limit of %d bytes", e.Size, TagMaxBytes)
	case TagErrEmptySegment:
		if pos, ok := e.Pos.Get(); ok {
			return fmt.Sprintf("parse tag: empty segment at byte %d", pos)
		}
	case TagErrTooManySegments:
		return fmt.Sprintf("parse tag: value exceeds the limit of %d segments", TagMaxSegments)
	case TagErrUppercase:
		if pos, ok := e.Pos.Get(); ok {
			return fmt.Sprintf("parse tag: uppercase letter at position %d", pos)
		}
	case TagErrInvalidByte:
		if pos, ok := e.Pos.Get(); ok {
			return fmt.Sprintf("parse tag: invalid byte at position %d", pos)
		}
	}
	return fmt.Sprintf("parse tag: invalid value of %d bytes", e.Size)
}

// Tag identifies the application operation that sent a request (for example,
// "checkout.create_order"). Its unexported field holds only validated text
// containing lowercase ASCII letters, digits, '_', and '-' in 1..16 non-empty
// dot-separated segments totaling at most 255 bytes.
type Tag struct {
	s string
}

// ParseTag validates s as a non-empty request Tag. On failure it returns a
// *TagError containing only the failure kind, byte position, and byte length.
func ParseTag(s string) (Tag, error) {
	if s == "" {
		return Tag{}, &TagError{Kind: TagErrEmpty}
	}
	if len(s) > TagMaxBytes {
		return Tag{}, &TagError{Kind: TagErrTooLong, Size: len(s)}
	}
	segments := 1
	segLen := 0
	for i := range len(s) {
		c := s[i]
		if c == '.' {
			if segLen == 0 {
				return Tag{}, &TagError{Kind: TagErrEmptySegment, Pos: opt.Some(i), Size: len(s)}
			}
			segments++
			if segments > TagMaxSegments {
				return Tag{}, &TagError{Kind: TagErrTooManySegments, Pos: opt.Some(i), Size: len(s)}
			}
			segLen = 0
			continue
		}
		if 'A' <= c && c <= 'Z' {
			return Tag{}, &TagError{Kind: TagErrUppercase, Pos: opt.Some(i), Size: len(s)}
		}
		if !isTagChar(c) {
			return Tag{}, &TagError{Kind: TagErrInvalidByte, Pos: opt.Some(i), Size: len(s)}
		}
		segLen++
	}
	if segLen == 0 {
		return Tag{}, &TagError{Kind: TagErrEmptySegment, Pos: opt.Some(len(s) - 1), Size: len(s)}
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
