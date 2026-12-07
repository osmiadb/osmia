// Package ddlsettings checks the settings of a DDL statement, such as the
// (max_age = '7 days', ...) of CREATE STREAM and ALTER STREAM, against the
// settings that the kind of object has.
//
// A Schema lists the settings of a kind of object. Each Setting has a kind
// of value, and says whether it takes NULL and whether ALTER can change it.
// Check reads the settings of one statement, and returns their values:
//
//   - A setting that the schema does not have, a setting that ALTER cannot
//     change, a setting that the statement writes twice, a value that is not
//     a literal, and NULL for a setting that does not take NULL fail with
//     INVALID_REQUEST.
//   - A literal of the wrong kind, such as 5 for an interval, '5' for an
//     integer, or INTERVAL '5 days', fails with TYPE_MISMATCH, with the offset of the literal in
//     sqlOffset.
//   - A value that breaks the form of its kind, or the bounds of its
//     setting, fails with INVALID_VALUE.
//
// An integer is an integer literal, with an optional '-' before it. Every
// other value is a string literal: an interval in the form of the text of
// an INTERVAL, a size such as '1.5 GiB', a time in the form of the text of a
// TIMESTAMP with its offset or one of the choices of the setting, one of the
// choices of an enum, in the case of the choice, or a text that the check of
// its setting accepts. A size is a decimal number and a unit, with one space
// between them. The unit is B, KiB, MiB, GiB, or TiB, in this case. The
// parser computes the size exactly, and fails when it is not a whole number
// of bytes or does not fit in a uint64.
//
// The name of a setting written without quotes matches in any case, as a
// keyword does. A name in double quotes matches only in its case.
package ddlsettings

import (
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// Kind is the kind of the value of a setting.
type Kind uint8

// The kinds of values.
const (
	// Integer is an integer literal.
	Integer Kind = iota + 1
	// Interval is a string literal in the form of the text of an INTERVAL.
	Interval
	// Size is a string literal of a number of bytes, such as '10 GiB'.
	Size
	// Timestamp is a string literal in the form of the text of a TIMESTAMP,
	// with its offset, or one of the choices of the setting.
	Timestamp
	// Enum is a string literal that is one of the choices of the setting.
	Enum
	// Text is a string literal that the check of the setting accepts.
	Text
)

// Setting is a setting that a kind of object has.
type Setting struct {
	// Name is the name of the setting, in lower case.
	Name string
	Kind Kind
	// Nullable says that the setting takes NULL, which means no limit.
	Nullable bool
	// Mutable says that ALTER can change the setting.
	Mutable bool
	// Choices are the values of an Enum, and the words that a Timestamp
	// takes besides a time.
	Choices []string
	// Text checks the value of a Text. It returns INVALID_VALUE for a text
	// that the setting does not take.
	Text func(string) error
	// Min and Max bound the value: the value of an Integer, the
	// microseconds of an Interval, and the bytes of a Size. Max 0 means no
	// upper bound.
	Min, Max int64
	// Default is the value of the setting when CREATE does not write it.
	Default Value
}

// Value is the value of a setting. Only the field of the kind of the
// setting is set, and none when Null is true.
type Value struct {
	Null      bool
	Int       int64
	Interval  timeval.Interval
	Size      uint64
	Timestamp timeval.Timestamp
	// Enum is the choice of an Enum, or of a Timestamp that is not a time.
	Enum string
	Text string
}

// Schema is the settings of a kind of object.
type Schema struct {
	// Object is the kind of the object, as the messages name it, such as
	// "stream".
	Object   string
	Settings []Setting
}

// Op is the kind of the statement that writes the settings.
type Op uint8

// The kinds of statements that write settings.
const (
	// Create creates the object. A setting that the statement does not
	// write has its default.
	Create Op = iota + 1
	// Alter changes the object. It writes only the settings that it
	// changes, and each of them is Mutable.
	Alter
)

// Check checks the settings list of a statement of the kind op, and returns
// the value of each setting by its name. For Create, the result has every
// setting of the schema; for Alter, only the settings of the list.
func (s *Schema) Check(op Op, list []*syntax.Setting) (map[string]Value, error) {
	out := make(map[string]Value, len(s.Settings))
	for _, written := range list {
		st := s.lookup(written.Name)
		if st == nil {
			//msgcheck:allow the names are the kind of the object and the name of a setting, which name no data
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("a %s has no setting %s", s.Object, written.Name.Name))
		}
		if _, dup := out[st.Name]; dup {
			//msgcheck:allow the name of a setting names no data
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the setting %s is written more than once", st.Name))
		}
		if op == Alter && !st.Mutable {
			//msgcheck:allow the names are the kind of the object and the name of a setting, which name no data
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the setting %s of a %s cannot change after the %s is created", st.Name, s.Object, s.Object))
		}
		v, err := st.value(written.Value)
		if err != nil {
			return nil, err
		}
		out[st.Name] = v
	}
	if op == Create {
		for _, st := range s.Settings {
			if _, ok := out[st.Name]; !ok {
				out[st.Name] = st.Default
			}
		}
	}
	return out, nil
}

// lookup returns the setting of the name, or nil.
func (s *Schema) lookup(name *syntax.Ident) *Setting {
	for i := range s.Settings {
		st := &s.Settings[i]
		if st.Name == name.Name || !name.Quoted && strings.EqualFold(st.Name, name.Name) {
			return st
		}
	}
	return nil
}

// value checks the expression of the setting, and returns its value.
func (st *Setting) value(e syntax.Expr) (Value, error) {
	if _, typed := e.(*syntax.TypedLiteral); typed {
		return Value{}, st.mismatch(e)
	}
	lit, negative, ok := literal(e)
	if !ok {
		//msgcheck:allow the name of a setting and the form of a literal name no data
		return Value{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the value of the setting %s is not a literal; write %s", st.Name, st.form()))
	}
	if lit.Kind == syntax.LiteralNull {
		if !st.Nullable {
			//msgcheck:allow the name of a setting names no data
			return Value{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the setting %s does not take NULL", st.Name))
		}
		return Value{Null: true}, nil
	}
	want := syntax.LiteralString
	if st.Kind == Integer {
		want = syntax.LiteralInt
	}
	if lit.Kind != want || negative && st.Kind != Integer {
		return Value{}, st.mismatch(e)
	}
	switch st.Kind {
	case Integer:
		return st.integer(lit.Text, negative)
	case Interval:
		return st.interval(lit.Text)
	case Size:
		return st.size(lit.Text)
	case Timestamp:
		if slices.Contains(st.Choices, lit.Text) {
			return Value{Enum: lit.Text}, nil
		}
		ts, err := timeval.ParseTimestamp(lit.Text, timeval.Zone{})
		if err != nil {
			return Value{}, st.within(err)
		}
		return Value{Timestamp: ts}, nil
	case Enum:
		for _, c := range st.Choices {
			if lit.Text == c {
				return Value{Enum: c}, nil
			}
		}
		//msgcheck:allow the name of a setting and its choices, which are constants, name no data
		return Value{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the setting %s takes one of %s", st.Name, st.choices()))
	case Text:
		if err := st.Text(lit.Text); err != nil {
			return Value{}, st.within(err)
		}
		return Value{Text: lit.Text}, nil
	}
	panic(fmt.Sprintf("ddlsettings: the setting %s has no kind", st.Name))
}

// mismatch returns the TYPE_MISMATCH error of the literal e, which is not of
// the kind of the setting.
func (st *Setting) mismatch(e syntax.Expr) error {
	msg := fmt.Sprintf("the setting %s takes %s", st.Name, st.form())
	//msgcheck:allow the message holds the name of a setting and the form of a literal, and the field holds the digits of an offset
	return dberr.New(reasons.TypeMismatch, msg, dberr.Field(reasons.MetadataSqlOffset, strconv.Itoa(e.Pos())))
}

// literal returns the literal of e, and whether a '-' comes before it. ok
// is false when e is not a literal.
func literal(e syntax.Expr) (lit *syntax.Literal, negative, ok bool) {
	if u, isUnary := e.(*syntax.Unary); isUnary && u.Op == syntax.OpNeg {
		lit, ok = u.X.(*syntax.Literal)
		return lit, true, ok && lit.Kind != syntax.LiteralNull
	}
	lit, ok = e.(*syntax.Literal)
	return lit, false, ok
}

// form says how a statement writes the value of the setting.
func (st *Setting) form() string {
	switch st.Kind {
	case Integer:
		return "an integer literal such as 5"
	case Interval:
		return "a string literal of an interval such as '30 seconds'"
	case Size:
		return "a string literal of a size such as '100 MiB'"
	case Timestamp:
		if len(st.Choices) > 0 {
			return "a string literal of one of " + st.choices() + ", or of a time such as '2026-01-15T09:00:00+09:00'"
		}
		return "a string literal of a time such as '2026-01-15T09:00:00+09:00'"
	case Enum:
		return "a string literal of one of " + st.choices()
	case Text:
		return "a string literal"
	}
	return "a literal"
}

// choices returns the choices of an Enum, in quotes, joined by commas.
func (st *Setting) choices() string {
	q := make([]string, len(st.Choices))
	for i, c := range st.Choices {
		q[i] = "'" + c + "'"
	}
	return strings.Join(q, ", ")
}

// within returns err with the name of the setting before its message. It
// keeps the reason of err.
func (st *Setting) within(err error) error {
	var e *dberr.Error
	if errors.As(err, &e) {
		//msgcheck:allow the name of a setting names no data
		return e.Within("the setting " + st.Name)
	}
	return err
}

// integer parses the digits of an integer literal.
func (st *Setting) integer(digits string, negative bool) (Value, error) {
	if negative {
		digits = "-" + digits
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || n < st.Min || st.Max != 0 && n > st.Max {
		return Value{}, st.outOfBounds(strconv.FormatInt(st.Min, 10), strconv.FormatInt(st.Max, 10))
	}
	return Value{Int: n}, nil
}

// interval parses the text of an interval.
func (st *Setting) interval(text string) (Value, error) {
	i, err := timeval.ParseInterval(text)
	if err != nil {
		return Value{}, st.within(err)
	}
	if m := i.Micros(); m < st.Min || st.Max != 0 && m > st.Max {
		return Value{}, st.outOfBounds(formatMicros(st.Min), formatMicros(st.Max))
	}
	return Value{Interval: i}, nil
}

// size parses the text of a size.
func (st *Setting) size(text string) (Value, error) {
	n, err := parseSize(text)
	if err != nil {
		return Value{}, st.within(err)
	}
	if n < uint64(st.Min) || st.Max != 0 && n > uint64(st.Max) {
		return Value{}, st.outOfBounds(formatSize(uint64(st.Min)), formatSize(uint64(st.Max)))
	}
	return Value{Size: n}, nil
}

// outOfBounds returns the INVALID_VALUE error of a value outside the bounds
// of the setting, whose text are min and max.
func (st *Setting) outOfBounds(min, max string) error {
	if st.Max == 0 {
		//msgcheck:allow the name of a setting and its bound, which is a constant, name no data
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the setting %s is below the minimum of %s", st.Name, min))
	}
	//msgcheck:allow the name of a setting and its bounds, which are constants, name no data
	return dberr.New(reasons.InvalidValue, fmt.Sprintf("the setting %s is outside the range from %s to %s", st.Name, min, max))
}

// formatMicros returns the text of the interval of micros microseconds.
func formatMicros(micros int64) string {
	i, _ := timeval.IntervalFromMicros(micros)
	return i.Format()
}

// The units of a size, by their names.
var sizeUnits = map[string]uint{"B": 0, "KiB": 10, "MiB": 20, "GiB": 30, "TiB": 40}

// sizeNames are the names of the units of a size, from the largest.
var sizeNames = []string{"TiB", "GiB", "MiB", "KiB", "B"}

// formatSize returns the text of n bytes in the largest unit that holds it
// as a whole number.
func formatSize(n uint64) string {
	for _, u := range sizeNames {
		if shift := sizeUnits[u]; n>>shift<<shift == n {
			return strconv.FormatUint(n>>shift, 10) + " " + u
		}
	}
	return strconv.FormatUint(n, 10) + " B"
}

// sizeForm says how a statement writes a size.
const sizeForm = "write a number and a unit with one space between them, such as '1.5 GiB'; the unit is B, KiB, MiB, GiB, or TiB"

// parseSize parses the text of a size: decimal digits with an optional
// fraction after '.', one space, and a unit.
func parseSize(text string) (uint64, error) {
	num, unit, ok := strings.Cut(text, " ")
	shift, known := sizeUnits[unit]
	if !ok || !known {
		return 0, dberr.New(reasons.InvalidValue, "the size has no unit that follows the number after one space; "+sizeForm)
	}
	whole, frac, _ := strings.Cut(num, ".")
	if whole == "" || !digits(whole) || !digits(frac) || strings.Contains(num, ".") && frac == "" {
		return 0, dberr.New(reasons.InvalidValue, "the number of the size is not decimal digits with an optional fraction; "+sizeForm)
	}
	// The size is (whole + frac / 10^len(frac)) * 2^shift. The trailing
	// zeros of the fraction do not change it. A fraction with more digits
	// than shift is not a whole number of bytes: frac / 10^n * 2^shift has
	// the factor 5^n in its denominator, which no frac without the factor
	// 10 cancels when n > shift.
	frac = strings.TrimRight(frac, "0")
	whole = strings.TrimLeft(whole, "0")
	if uint(len(frac)) > shift {
		return 0, notWholeBytes()
	}
	// A whole part of more than 20 digits exceeds the largest uint64.
	if len(whole) > 20 {
		return 0, sizeOverflow()
	}
	n, _ := new(big.Int).SetString("0"+whole+frac, 10)
	n.Lsh(n, shift)
	pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(len(frac))), nil)
	q, r := new(big.Int).QuoRem(n, pow, new(big.Int))
	if r.Sign() != 0 {
		return 0, notWholeBytes()
	}
	if !q.IsUint64() {
		return 0, sizeOverflow()
	}
	return q.Uint64(), nil
}

func notWholeBytes() error {
	return dberr.New(reasons.InvalidValue, "the size is not a whole number of bytes")
}

func sizeOverflow() error {
	return dberr.New(reasons.InvalidValue, "the size exceeds the largest size, 18446744073709551615 B")
}

// digits says whether s has only the digits 0 to 9.
func digits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
