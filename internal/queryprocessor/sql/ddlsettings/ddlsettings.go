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
//     integer, INTERVAL '5 days', or a non-array scalar literal for a string
//     array, fails with TYPE_MISMATCH, with the offset of the literal in
//     sqlOffset.
//   - A value that breaks the form of its kind, or the bounds of its
//     setting, fails with INVALID_VALUE. For a string array, an empty array,
//     an element that is not a string literal (including NULL, an integer, a
//     negative literal, or a non-literal expression), an element rejected by
//     the check of its setting, or a duplicate element fails with
//     INVALID_VALUE.
//
// An integer is an integer literal, with an optional '-' before it. A string
// array is an ARRAY[...] literal of one or more distinct string literals,
// each checked by the check of its setting when set. Every other value is a
// string literal: an interval in the form of the text of an INTERVAL, a size
// such as '1.5 GiB', a time in the form of the text of a TIMESTAMP with its
// offset or one of the choices of the setting, one of the choices of an enum,
// in the case of the choice, or a text that the check of its setting accepts. A size is a decimal number and a unit, with one space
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
	// StringArray is an ARRAY[...] literal of one or more distinct string
	// literals. If Text is non-nil, it validates each element.
	StringArray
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
	// Strings holds the validated elements of a StringArray setting.
	Strings []string
}

// Equal reports whether v and other hold the same value.
func (v Value) Equal(other Value) bool {
	return v.Null == other.Null &&
		v.Int == other.Int &&
		v.Interval == other.Interval &&
		v.Size == other.Size &&
		v.Timestamp == other.Timestamp &&
		v.Enum == other.Enum &&
		v.Text == other.Text &&
		slices.Equal(v.Strings, other.Strings)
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
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a %s has no setting %s", objectMsg(s.Object), dberr.IdentOf(written.Name)))
		}
		if _, dup := out[st.Name]; dup {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the setting %s is written more than once", settingMsg(st.Name)))
		}
		if op == Alter && !st.Mutable {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the setting %s of a %s cannot change after the %s is created", settingMsg(st.Name), objectMsg(s.Object), objectMsg(s.Object)))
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
	if st.Kind == StringArray {
		return st.stringArray(e)
	}
	if _, typed := e.(*syntax.TypedLiteral); typed {
		return Value{}, st.mismatch(e)
	}
	lit, negative, ok := literal(e)
	if !ok {
		return Value{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the value of the setting %s is not a literal; write %s", settingMsg(st.Name), st.form()))
	}
	if lit.Kind == syntax.LiteralNull {
		if !st.Nullable {
			return Value{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the setting %s does not take NULL", settingMsg(st.Name)))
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
	raw := lit.Text.Raw()
	switch st.Kind {
	case Integer:
		return st.integer(raw, negative)
	case Interval:
		return st.interval(raw)
	case Size:
		return st.size(raw)
	case Timestamp:
		if slices.Contains(st.Choices, raw) {
			return Value{Enum: raw}, nil
		}
		ts, err := timeval.ParseTimestamp(raw)
		if err != nil {
			return Value{}, st.within(err)
		}
		return Value{Timestamp: ts}, nil
	case Enum:
		for _, c := range st.Choices {
			if raw == c {
				return Value{Enum: c}, nil
			}
		}
		return Value{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the setting %s takes one of %s", settingMsg(st.Name), st.choices()))
	case Text:
		if err := st.Text(raw); err != nil {
			return Value{}, st.within(err)
		}
		return Value{Text: raw}, nil
	case StringArray:
	}
	// Precondition: every Setting in a Schema uses one of the seven Kind constants above.
	panic(fmt.Sprintf("ddlsettings: the setting %s has no kind", st.Name))
}

func (st *Setting) stringArray(e syntax.Expr) (Value, error) {
	arr, isArr := e.(*syntax.ArrayLit)
	if !isArr {
		if _, typed := e.(*syntax.TypedLiteral); typed {
			return Value{}, st.mismatch(e)
		}
		lit, _, ok := literal(e)
		if !ok {
			return Value{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the value of the setting %s is not a literal; write %s", settingMsg(st.Name), st.form()))
		}
		if lit.Kind == syntax.LiteralNull {
			if !st.Nullable {
				return Value{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the setting %s does not take NULL", settingMsg(st.Name)))
			}
			return Value{Null: true}, nil
		}
		return Value{}, st.mismatch(e)
	}
	if len(arr.Elems) == 0 {
		return Value{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the setting %s must not be an empty array", settingMsg(st.Name)))
	}
	out := make([]string, 0, len(arr.Elems))
	seen := make(map[string]struct{}, len(arr.Elems))
	for i, elem := range arr.Elems {
		lit, negative, ok := literal(elem)
		if !ok || negative || lit.Kind != syntax.LiteralString {
			return Value{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("element %d of the setting %s must be a string literal", i+1, settingMsg(st.Name)))
		}
		raw := lit.Text.Raw()
		if st.Text != nil {
			if err := st.Text(raw); err != nil {
				return Value{}, st.within(err)
			}
		}
		if _, dup := seen[raw]; dup {
			return Value{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the setting %s has a duplicate value at element %d", settingMsg(st.Name), i+1))
		}
		seen[raw] = struct{}{}
		out = append(out, raw)
	}
	return Value{Strings: out}, nil
}

// mismatch returns the TYPE_MISMATCH error of the literal e, which is not of
// the kind of the setting.
func (st *Setting) mismatch(e syntax.Expr) error {
	return dberr.NewMsg(reasons.TypeMismatch, dberr.Sprintf("the setting %s takes %s", settingMsg(st.Name), st.form()), dberr.FieldInt(reasons.MetadataSqlOffset, int64(e.Pos())))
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
func (st *Setting) form() dberr.Msg {
	switch st.Kind {
	case Integer:
		return dberr.Sprintf("an integer literal such as 5")
	case Interval:
		return dberr.Sprintf("a string literal of an interval such as '30 seconds'")
	case Size:
		return dberr.Sprintf("a string literal of a size such as '100 MiB'")
	case Timestamp:
		if len(st.Choices) > 0 {
			return dberr.Sprintf("a string literal of one of %s, or of a time such as '2026-01-15T09:00:00+09:00'", st.choices())
		}
		return dberr.Sprintf("a string literal of a time such as '2026-01-15T09:00:00+09:00'")
	case Enum:
		return dberr.Sprintf("a string literal of one of %s", st.choices())
	case Text:
		return dberr.Sprintf("a string literal")
	case StringArray:
		return dberr.Sprintf("an array of string literals such as ARRAY['app_user', 'viewer']")
	}
	return dberr.Sprintf("a literal")
}

// choices returns the choices of an Enum, in quotes, joined by commas.
func (st *Setting) choices() dberr.Msg {
	var out dberr.Msg
	for i, c := range st.Choices {
		part := choiceMsg(c)
		if i == 0 {
			out = dberr.Sprintf("'%s'", part)
		} else {
			out = dberr.Sprintf("%s, '%s'", out, part)
		}
	}
	return out
}

func choiceMsg(c string) dberr.Msg {
	switch c {
	case "REJECT":
		return dberr.Sprintf("REJECT")
	case "DROP_OLDEST":
		return dberr.Sprintf("DROP_OLDEST")
	}
	return dberr.Sprintf("unknown")
}

func objectMsg(object string) dberr.Msg {
	switch object {
	case "stream":
		return dberr.Sprintf("stream")
	case "queue":
		return dberr.Sprintf("queue")
	case "consumer":
		return dberr.Sprintf("consumer")
	case "schedule":
		return dberr.Sprintf("schedule")
	case "token":
		return dberr.Sprintf("token")
	case "token issuer":
		return dberr.Sprintf("token issuer")
	}
	return dberr.Sprintf("object")
}

func settingMsg(name string) dberr.Msg {
	switch name {
	case "max_age":
		return dberr.Sprintf("max_age")
	case "max_size":
		return dberr.Sprintf("max_size")
	case "max_size_per_tenant":
		return dberr.Sprintf("max_size_per_tenant")
	case "on_full":
		return dberr.Sprintf("on_full")
	case "max_inflight_per_tenant":
		return dberr.Sprintf("max_inflight_per_tenant")
	case "max_inflight":
		return dberr.Sprintf("max_inflight")
	case "ack_wait":
		return dberr.Sprintf("ack_wait")
	case "max_deliver":
		return dberr.Sprintf("max_deliver")
	case "max_defer":
		return dberr.Sprintf("max_defer")
	case "retry_delay_min":
		return dberr.Sprintf("retry_delay_min")
	case "retry_delay_max":
		return dberr.Sprintf("retry_delay_max")
	case "dead_letter_max_age":
		return dberr.Sprintf("dead_letter_max_age")
	case "dead_letter_max_size":
		return dberr.Sprintf("dead_letter_max_size")
	case "dead_letter_max_size_per_tenant":
		return dberr.Sprintf("dead_letter_max_size_per_tenant")
	case "completed_max_age":
		return dberr.Sprintf("completed_max_age")
	case "completed_max_size":
		return dberr.Sprintf("completed_max_size")
	case "cron":
		return dberr.Sprintf("cron")
	case "time_zone":
		return dberr.Sprintf("time_zone")
	case "role":
		return dberr.Sprintf("role")
	case "sha256":
		return dberr.Sprintf("sha256")
	case "expires_at":
		return dberr.Sprintf("expires_at")
	case "jwks_url":
		return dberr.Sprintf("jwks_url")
	case "audience":
		return dberr.Sprintf("audience")
	case "roles":
		return dberr.Sprintf("roles")
	case "subject":
		return dberr.Sprintf("subject")
	case "role_claim":
		return dberr.Sprintf("role_claim")
	case "tenant_type":
		return dberr.Sprintf("tenant_type")
	case "tenant_claim":
		return dberr.Sprintf("tenant_claim")
	}
	return dberr.Sprintf("setting")
}

// within returns err with the name of the setting before its message. It
// keeps the reason of err.
func (st *Setting) within(err error) error {
	var e *dberr.Error
	if errors.As(err, &e) {
		return e.WithinMsg(dberr.Sprintf("the setting %s", settingMsg(st.Name)))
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
		return Value{}, st.outOfBounds(dberr.Sprintf("%d", st.Min), dberr.Sprintf("%d", st.Max))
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
		return Value{}, st.outOfBounds(formatMicrosMsg(st.Min), formatMicrosMsg(st.Max))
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
		return Value{}, st.outOfBounds(formatSizeMsg(uint64(st.Min)), formatSizeMsg(uint64(st.Max)))
	}
	return Value{Size: n}, nil
}

// outOfBounds returns the INVALID_VALUE error of a value outside the bounds
// of the setting, whose text are min and max.
func (st *Setting) outOfBounds(min, max dberr.Msg) error {
	if st.Max == 0 {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the setting %s is below the minimum of %s", settingMsg(st.Name), min))
	}
	return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the setting %s is outside the range from %s to %s", settingMsg(st.Name), min, max))
}

// formatMicrosMsg returns the text of the interval of micros microseconds.
func formatMicrosMsg(micros int64) dberr.Msg {
	if micros == 0 {
		return dberr.Sprintf("0 seconds")
	}
	const (
		usPerSec  = uint64(1_000_000)
		usPerMin  = 60 * usPerSec
		usPerHour = 60 * usPerMin
		usPerDay  = 24 * usPerHour
	)
	m := uint64(micros)
	sign := dberr.Sprintf("")
	if micros < 0 {
		m = uint64(-micros)
		sign = dberr.Sprintf("-")
	}
	var out dberr.Msg
	first := true
	term := func(n, frac uint64, unit dberr.Msg) {
		if n == 0 && frac == 0 {
			return
		}
		plural := dberr.Sprintf("")
		if n != 1 || frac != 0 {
			plural = dberr.Sprintf("s")
		}
		var part dberr.Msg
		if frac == 0 {
			part = dberr.Sprintf("%s%d %s%s", sign, n, unit, plural)
		} else {
			width := 6
			for frac%10 == 0 {
				frac /= 10
				width--
			}
			part = dberr.Sprintf("%s%d.%0*d %s%s", sign, n, width, frac, unit, plural)
		}
		if first {
			out = part
			first = false
		} else {
			out = dberr.Sprintf("%s %s", out, part)
		}
	}
	term(m/usPerDay, 0, dberr.Sprintf("day"))
	term(m%usPerDay/usPerHour, 0, dberr.Sprintf("hour"))
	term(m%usPerHour/usPerMin, 0, dberr.Sprintf("minute"))
	sec := m % usPerMin
	term(sec/usPerSec, sec%usPerSec, dberr.Sprintf("second"))
	return out
}

// The units of a size, by their names.
var sizeUnits = map[string]uint{"B": 0, "KiB": 10, "MiB": 20, "GiB": 30, "TiB": 40}

// sizeNames are the names of the units of a size, from the largest.
var sizeNames = []string{"TiB", "GiB", "MiB", "KiB", "B"}

func unitMsg(u string) dberr.Msg {
	switch u {
	case "TiB":
		return dberr.Sprintf("TiB")
	case "GiB":
		return dberr.Sprintf("GiB")
	case "MiB":
		return dberr.Sprintf("MiB")
	case "KiB":
		return dberr.Sprintf("KiB")
	}
	return dberr.Sprintf("B")
}

// formatSizeMsg returns the text of n bytes in the largest unit that holds it
// as a whole number.
func formatSizeMsg(n uint64) dberr.Msg {
	for _, u := range sizeNames {
		if shift := sizeUnits[u]; n>>shift<<shift == n {
			return dberr.Sprintf("%d %s", n>>shift, unitMsg(u))
		}
	}
	return dberr.Sprintf("%d B", n)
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
