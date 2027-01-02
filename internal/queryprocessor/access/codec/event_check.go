package codec

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The limits of an event's columns and headers.
const (
	// eventMaxBytes is the most bytes of the typed columns and of the names
	// and the values of the headers of one event.
	eventMaxBytes = 1 << 20
	// headersMax is the most headers of an event.
	headersMax = 64
	// headerNameMaxBytes is the longest name of a header.
	headerNameMaxBytes = 64
	// headersMaxBytes is the most bytes of the names and the values of the
	// headers of an event.
	headersMaxBytes = 16 << 10
)

// CheckEventColumns checks values, the values of the columns of an event of
// s in the order of s.Events.Columns, against their columns. It fails with
// NOT_NULL_VIOLATION when a column that does not allow NULL has NULL, and
// with INVALID_VALUE or VALUE_OUT_OF_RANGE when a value breaks the rule of
// its type.
func CheckEventColumns(s catalog.StreamRef, values []types.Value) error {
	return checkTypedEventColumns(s.Kind, s.ID, s.Name, s.NameIdent, s.Events.Columns, values)
}

// CheckEventLogColumns checks values against the declared columns of an EVENT
// log, returning the same errors as CheckEventColumns with objectType = EVENT.
func CheckEventLogColumns(s catalog.EventRef, values []types.Value) error {
	return checkTypedEventColumns(catalog.KindEvent, s.ID, s.Name, s.NameIdent, s.Def.Columns, values)
}

func checkTypedEventColumns(kind catalog.ObjectKind, id catalog.ObjectID, name string, nameIdent dberr.Ident, cols []catalog.Column, values []types.Value) error {
	objType := kind.ObjectType()
	if len(values) != len(cols) {
		return fmt.Errorf("an event of the %s %s has %d values, and its definition has %d columns", strings.ToLower(objType), name, len(values), len(cols))
	}
	for j, c := range cols {
		v := values[j]
		if v.IsNull() {
			if !allowsNull(c) {
				fields := []dberr.FieldValue{
					dberr.FieldIdent(reasons.MetadataObjectName, nameIdent),
					dberr.FieldIdent(reasons.MetadataColumn, dberr.IdentOf(c)),
				}
				if fv, ok := catalog.ObjectTypeField(objType); ok {
					fields = append(fields, fv)
				}
				return dberr.NewMsg(reasons.NotNullViolation, dberr.Sprintf("the column %s of the %s %s does not allow NULL", dberr.IdentOf(c), dberr.IdentOf(kind), nameIdent), fields...)
			}
			continue
		}
		if err := c.Type.Check(v); err != nil {
			var de *dberr.Error
			if !errors.As(err, &de) {
				return fmt.Errorf("an event of the %s %d: the column %q: %w", strings.ToLower(objType), id, c.Name, err)
			}
			return de.WithinMsg(dberr.Sprintf("the value of the column %s of the %s %s", dberr.IdentOf(c), dberr.IdentOf(kind), nameIdent))
		}
	}
	return nil
}

// CheckEventSize fails with SIZE_LIMIT_EXCEEDED when size, the bytes of the
// typed columns and of the headers of an event of s, is over eventMaxBytes.
func CheckEventSize(s catalog.StreamRef, size int) error {
	return checkEventSizeLimit(s.Kind, s.NameIdent, size)
}

// CheckEventLogSize fails with SIZE_LIMIT_EXCEEDED when size exceeds
// eventMaxBytes for an EVENT log.
func CheckEventLogSize(s catalog.EventRef, size int) error {
	return checkEventSizeLimit(catalog.KindEvent, s.NameIdent, size)
}

func checkEventSizeLimit(kind catalog.ObjectKind, nameIdent dberr.Ident, size int) error {
	if size > eventMaxBytes {
		return dberr.NewMsg(reasons.SizeLimitExceeded, dberr.Sprintf("an event of the %s %s has %d bytes of columns and headers, more than the limit of %d bytes of an event", dberr.IdentOf(kind), nameIdent, size, eventMaxBytes),
			dberr.Field(reasons.MetadataLimit, "event"))
	}
	return nil
}

func nameChar(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-'
}

// headerName is a validated event header name (1..headerNameMaxBytes bytes of
// [a-z0-9_-]) that an error message may hold.
type headerName struct {
	s string
}

func (h headerName) IdentName() string { return h.s }

func parseHeaderName(s string) (headerName, bool) {
	if s == "" || len(s) > headerNameMaxBytes {
		return headerName{}, false
	}
	if strings.IndexFunc(s, func(r rune) bool { return !nameChar(r) }) >= 0 {
		return headerName{}, false
	}
	return headerName{s: s}, true
}

// CheckHeaders checks the headers of an event, which are in the order of
// their names, and returns the bytes of their names and values. Two headers
// of one name fail with INVALID_REQUEST, and the other rules with
// INVALID_VALUE: at most headersMax headers, each name of 1 to
// headerNameMaxBytes bytes of [a-z0-9_-], and at most headersMaxBytes bytes in
// all.
func CheckHeaders(headers []logentry.StreamHeader) (int, error) {
	if len(headers) > headersMax {
		return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the event has %d headers, more than the limit of %d headers", len(headers), headersMax))
	}
	n := 0
	for i, h := range headers {
		hn, valid := parseHeaderName(h.Name)
		switch {
		case i > 0 && h.Name == headers[i-1].Name:
			return 0, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the event has two headers of the name %s; a header has one value", dberr.IdentOf(hn)))
		case h.Name == "":
			return 0, dberr.New(reasons.InvalidValue, "the event has a header with an empty name")
		case len(h.Name) > headerNameMaxBytes:
			return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the event has a header whose name has %d bytes, more than the limit of %d bytes", len(h.Name), headerNameMaxBytes))
		case !valid:
			return 0, dberr.New(reasons.InvalidValue, "the event has a header whose name has a character that a name of a header does not take; a name has the lower case letters, the digits, _, and -")
		case !utf8.ValidString(h.Value.Raw()):
			return 0, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the value of the header %s is not valid UTF-8", dberr.IdentOf(hn)))
		}
		n += len(h.Name) + h.Value.Len()
	}
	if n > headersMaxBytes {
		return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the headers of the event have %d bytes, more than the limit of %d bytes", n, headersMaxBytes))
	}
	return n, nil
}

// CheckEventLogHeaders checks the sorted _headers entries of an EVENT log and
// returns the sum of key and value byte lengths. Duplicate keys fail with
// INVALID_REQUEST; empty keys, invalid UTF-8 keys or values, and control
// characters in keys fail with INVALID_VALUE; exceeding headersMax entries,
// headerNameMaxBytes per key, or headersMaxBytes total fails with
// SIZE_LIMIT_EXCEEDED.
func CheckEventLogHeaders(headers []logentry.StreamHeader) (int, error) {
	if len(headers) > headersMax {
		return 0, dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("the event has %d headers, more than the limit of %d headers", len(headers), headersMax),
			dberr.Field(reasons.MetadataLimit, "event"))
	}
	n := 0
	for i, h := range headers {
		switch {
		case i > 0 && h.Name == headers[i-1].Name:
			return 0, dberr.New(reasons.InvalidRequest, "the event has two headers with the same key; a header has one value")
		case h.Name == "":
			return 0, dberr.New(reasons.InvalidValue, "the event has a header with an empty key")
		case len(h.Name) > headerNameMaxBytes:
			return 0, dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("the event has a header whose key has %d bytes, more than the limit of %d bytes", len(h.Name), headerNameMaxBytes),
				dberr.Field(reasons.MetadataLimit, "event"))
		case !utf8.ValidString(h.Name):
			return 0, dberr.New(reasons.InvalidValue, "the event has a header whose key is not valid UTF-8")
		case strings.IndexFunc(h.Name, unicode.IsControl) >= 0:
			return 0, dberr.New(reasons.InvalidValue, "the event has a header whose key has a control character, which a header key does not take")
		case !utf8.ValidString(h.Value.Raw()):
			return 0, dberr.New(reasons.InvalidValue, "the event has a header whose value is not valid UTF-8")
		}
		n += len(h.Name) + h.Value.Len()
	}
	if n > headersMaxBytes {
		return 0, dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("the headers of the event have %d bytes, more than the limit of %d bytes", n, headersMaxBytes),
			dberr.Field(reasons.MetadataLimit, "event"))
	}
	return n, nil
}
