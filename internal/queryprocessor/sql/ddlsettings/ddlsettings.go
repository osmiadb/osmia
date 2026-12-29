// Package ddlsettings checks the settings of a DDL statement, such as the
// SET max_age = 7d, ... of CREATE STREAM and ALTER STREAM, against the
// settings that the kind of object has.
//
// A Schema lists the settings of a kind of object, constructed from the
// generated systemviews.<View>Settings struct for that object. Each Setting
// has a kind of value, says whether it takes NULL (and whether NULL fails with
// INVALID_VALUE instead of INVALID_REQUEST), and says whether ALTER can change
// it. Check reads the settings of one statement and its syntax.SettingsForm,
// and returns their values keyed by the unified setting names:
//
//   - A setting that the schema does not have, a setting that ALTER cannot
//     change, a setting that the statement writes twice, a value that is not
//     a literal (other than TableTTL), and NULL for a non-nullable setting
//     without NullIsInvalidValue fail with INVALID_REQUEST.
//   - NULL for a non-nullable setting with NullIsInvalidValue fails with
//     INVALID_VALUE.
//   - A literal of the wrong kind, such as 5 for an interval, 1048576 or
//     '1MiB' for a byte size, 1KiB for a count, '5' for a count, or
//     INTERVAL '5 days' for an interval in a SET clause, fails with
//     TYPE_MISMATCH, with the offset of the literal in sqlOffset.
//   - A value that breaks the form of its kind, or the bounds of its
//     setting, fails with INVALID_VALUE. For a string array, an empty array,
//     an element that is not a string literal (including NULL, an integer, a
//     negative literal, or a non-literal expression), an element rejected by
//     the check of its setting, or a duplicate element fails with
//     INVALID_VALUE.
//
// In a parenthesless SET clause:
//   - Uint64Count takes an integer literal (with optional leading '-').
//   - Interval takes a unit interval literal such as 30s or 7d (with optional leading '-').
//   - ByteSize takes a binary size literal such as 10GiB or 1.5MiB.
//   - Timestamp takes TIMESTAMP '...', an RFC 3339 string literal, or one of
//     the setting's Choices.
//   - Enum takes a string literal matching one of the setting's Choices.
//   - Text takes a string literal accepted by the setting's Text validator.
//   - StringArray takes an ARRAY[...] literal of one or more distinct string
//     literals.
//   - TableTTL passes any expression through for table TTL binding.
//
// The name of a setting written without quotes matches with ASCII case
// folding. A name in double quotes matches only in its exact case.
package ddlsettings

import (
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// Kind is the kind of the value of a setting.
type Kind uint8

// The kinds of values.
const (
	// Uint64Count is an integer count literal.
	Uint64Count Kind = iota + 1
	// Interval is a unit duration literal such as 30s or 7d.
	Interval
	// ByteSize is a binary size literal such as 10GiB or 1.5MiB.
	ByteSize
	// Timestamp is a TIMESTAMP typed literal, an RFC 3339 string literal, or
	// one of the choices of the setting.
	Timestamp
	// Enum is a string literal that is one of the choices of the setting.
	Enum
	// Text is a string literal that the check of the setting accepts.
	Text
	// StringArray is an ARRAY[...] literal of one or more distinct string
	// literals. If Text is non-nil, it validates each element.
	StringArray
	// TableTTL is a row TTL expression passed through for table TTL binding.
	TableTTL
)

// Setting is a setting that a kind of object has.
type Setting struct {
	// Name is the unified name of the setting, in lower case.
	Name string
	Kind Kind
	// Nullable says that the setting takes NULL.
	Nullable bool
	// NullIsInvalidValue reports whether NULL on a non-nullable setting fails
	// with INVALID_VALUE instead of INVALID_REQUEST.
	NullIsInvalidValue bool
	// Mutable says that ALTER can change the setting.
	Mutable bool
	// Choices are the values of an Enum, and the words that a Timestamp
	// takes besides a time.
	Choices []string
	// Text checks the value of a Text or each element of a StringArray. It
	// returns INVALID_VALUE for a text that the setting does not take.
	Text func(string) error
	// Min and Max bound the value: the value of a Uint64Count, the
	// microseconds of an Interval, and the bytes of a ByteSize. Max 0 means
	// no upper bound.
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

// Check checks the settings list of a statement of kind op written in form,
// and returns the value of each setting by its unified name. For Create, the
// result has every setting of the schema; for Alter, only the written
// settings.
func (s *Schema) Check(op Op, list []*syntax.Setting, form syntax.SettingsForm) (map[string]Value, error) {
	switch form {
	case syntax.SettingsClauseNone:
		if len(list) > 0 {
			return nil, dberr.Internal(errors.New("ddlsettings: non-empty settings list with SettingsClauseNone"))
		}
	case syntax.SettingsClauseSet, syntax.SettingsClauseLegacyParen:
	default:
		return nil, dberr.Internal(fmt.Errorf("ddlsettings: unknown SettingsForm %d", form))
	}
	out := make(map[string]Value, len(s.Settings))
	for _, written := range list {
		st, usedLegacySizeAlias := s.lookupForForm(written.Name, form)
		if st == nil {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a %s has no setting %s", objectMsg(s.Object), dberr.IdentOf(written.Name)))
		}
		if _, dup := out[st.Name]; dup {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the setting %s is written more than once", settingMsg(st.Name)))
		}
		if op == Alter && !st.Mutable {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the setting %s of a %s cannot change after the %s is created", settingMsg(st.Name), objectMsg(s.Object), objectMsg(s.Object)))
		}
		v, err := st.value(s.Object, written.Value, form, usedLegacySizeAlias)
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

// lookup returns the setting matching name using exact case when quoted and
// ASCII case-insensitive matching when unquoted.
func (s *Schema) lookup(name *syntax.Ident) *Setting {
	for i := range s.Settings {
		st := &s.Settings[i]
		if st.Name == name.Name || !name.Quoted && asciiEqualFold(name.Name, st.Name) {
			return st
		}
	}
	return nil
}

// lookupExactName returns the setting with exact unified name.
func (s *Schema) lookupExactName(name string) *Setting {
	for i := range s.Settings {
		st := &s.Settings[i]
		if st.Name == name {
			return st
		}
	}
	return nil
}

func (s *Schema) lookupForForm(name *syntax.Ident, form syntax.SettingsForm) (st *Setting, usedLegacySizeAlias bool) {
	if form == syntax.SettingsClauseLegacyParen {
		return legacyLookup(s, name)
	}
	return s.lookup(name), false
}

// asciiEqualFold reports whether a matches the lowercase ASCII string lower
// when ASCII uppercase letters in a are folded to lowercase.
func asciiEqualFold(a, lower string) bool {
	if len(a) != len(lower) {
		return false
	}
	for i := range len(a) {
		c := a[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lower[i] {
			return false
		}
	}
	return true
}

func (st *Setting) nullError(object string) error {
	if st.NullIsInvalidValue {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the setting %s of a %s does not take NULL", settingMsg(st.Name), objectMsg(object)))
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the setting %s does not take NULL", settingMsg(st.Name)))
}

// value checks the expression of the setting, and returns its value.
func (st *Setting) value(object string, e syntax.Expr, form syntax.SettingsForm, usedLegacySizeAlias bool) (Value, error) {
	if st.Kind == TableTTL {
		if isNull(e) {
			return Value{Null: true}, nil
		}
		return Value{}, nil
	}
	if st.Kind == StringArray {
		return st.stringArray(object, e, form)
	}
	if form == syntax.SettingsClauseLegacyParen {
		if v, handled, err := legacySettingValue(st, e, usedLegacySizeAlias); handled {
			return v, err
		}
	}
	if typed, isTyped := e.(*syntax.TypedLiteral); isTyped {
		if st.Kind == Timestamp && typed.Type == syntax.TypeTimestamp {
			return st.timestamp(typed.Text.Raw())
		}
		return Value{}, st.mismatch(e, form, usedLegacySizeAlias)
	}
	lit, negative, ok := literal(e)
	if !ok {
		return Value{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the value of the setting %s is not a literal; write %s", settingMsg(st.Name), st.form(form, usedLegacySizeAlias)))
	}
	if lit.Kind == syntax.LiteralNull {
		if !st.Nullable {
			return Value{}, st.nullError(object)
		}
		return Value{Null: true}, nil
	}
	raw := lit.Text.Raw()
	switch st.Kind {
	case Uint64Count:
		if lit.Kind != syntax.LiteralInt {
			return Value{}, st.mismatch(e, form, usedLegacySizeAlias)
		}
		return st.integer(raw, negative)
	case Interval:
		if lit.Kind != syntax.LiteralInterval {
			return Value{}, st.mismatch(e, form, usedLegacySizeAlias)
		}
		return st.intervalLiteral(raw, negative)
	case ByteSize:
		if lit.Kind != syntax.LiteralSize || negative {
			return Value{}, st.mismatch(e, form, usedLegacySizeAlias)
		}
		return st.sizeLiteral(raw)
	case Timestamp:
		if lit.Kind != syntax.LiteralString || negative {
			return Value{}, st.mismatch(e, form, usedLegacySizeAlias)
		}
		return st.timestamp(raw)
	case Enum:
		if lit.Kind != syntax.LiteralString || negative {
			return Value{}, st.mismatch(e, form, usedLegacySizeAlias)
		}
		for _, c := range st.Choices {
			if raw == c {
				return Value{Enum: c}, nil
			}
		}
		return Value{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the setting %s takes one of %s", settingMsg(st.Name), st.choices()))
	case Text:
		if lit.Kind != syntax.LiteralString || negative {
			return Value{}, st.mismatch(e, form, usedLegacySizeAlias)
		}
		if err := st.Text(raw); err != nil {
			return Value{}, st.within(err)
		}
		return Value{Text: raw}, nil
	case StringArray, TableTTL:
	}
	// Precondition: every Setting in a Schema uses one of the defined Kind constants.
	panic(fmt.Sprintf("ddlsettings: the setting %s has no kind", st.Name))
}

func (st *Setting) timestamp(raw string) (Value, error) {
	if slices.Contains(st.Choices, raw) {
		return Value{Enum: raw}, nil
	}
	ts, err := timeval.ParseTimestamp(raw)
	if err != nil {
		return Value{}, st.within(err)
	}
	return Value{Timestamp: ts}, nil
}

func (st *Setting) stringArray(object string, e syntax.Expr, form syntax.SettingsForm) (Value, error) {
	arr, isArr := e.(*syntax.ArrayLit)
	if !isArr {
		if _, typed := e.(*syntax.TypedLiteral); typed {
			return Value{}, st.mismatch(e, form, false)
		}
		lit, _, ok := literal(e)
		if !ok {
			return Value{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the value of the setting %s is not a literal; write %s", settingMsg(st.Name), st.form(form, false)))
		}
		if lit.Kind == syntax.LiteralNull {
			if !st.Nullable {
				return Value{}, st.nullError(object)
			}
			return Value{Null: true}, nil
		}
		return Value{}, st.mismatch(e, form, false)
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
func (st *Setting) mismatch(e syntax.Expr, form syntax.SettingsForm, usedLegacySizeAlias bool) error {
	return dberr.NewMsg(reasons.TypeMismatch, dberr.Sprintf("the setting %s takes %s", settingMsg(st.Name), st.form(form, usedLegacySizeAlias)), dberr.FieldInt(reasons.MetadataSqlOffset, int64(e.Pos())))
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
func (st *Setting) form(form syntax.SettingsForm, usedLegacySizeAlias bool) dberr.Msg {
	if form == syntax.SettingsClauseLegacyParen {
		if msg, ok := legacyForm(st, usedLegacySizeAlias); ok {
			return msg
		}
	}
	switch st.Kind {
	case Uint64Count:
		return dberr.Sprintf("an integer literal such as 5")
	case Interval:
		return dberr.Sprintf("an interval literal such as 30s")
	case ByteSize:
		return dberr.Sprintf("a size literal such as 100MiB")
	case Timestamp:
		if len(st.Choices) > 0 {
			return dberr.Sprintf("a TIMESTAMP literal, an RFC 3339 string literal, or one of %s", st.choices())
		}
		return dberr.Sprintf("a TIMESTAMP literal or an RFC 3339 string literal such as '2026-01-15T09:00:00+09:00'")
	case Enum:
		return dberr.Sprintf("a string literal of one of %s", st.choices())
	case Text:
		return dberr.Sprintf("a string literal")
	case StringArray:
		return dberr.Sprintf("an array of string literals such as ARRAY['app_user', 'viewer']")
	case TableTTL:
		return dberr.Sprintf("a timestamp expression")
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
	case "table":
		return dberr.Sprintf("table")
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
	case "ttl":
		return dberr.Sprintf("ttl")
	case "max_age":
		return dberr.Sprintf("max_age")
	case "max_bytes":
		return dberr.Sprintf("max_bytes")
	case "max_bytes_per_tenant":
		return dberr.Sprintf("max_bytes_per_tenant")
	case "on_full":
		return dberr.Sprintf("on_full")
	case "max_delivering_per_tenant":
		return dberr.Sprintf("max_delivering_per_tenant")
	case "max_delivering":
		return dberr.Sprintf("max_delivering")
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
	case "dead_letter_max_bytes":
		return dberr.Sprintf("dead_letter_max_bytes")
	case "dead_letter_max_bytes_per_tenant":
		return dberr.Sprintf("dead_letter_max_bytes_per_tenant")
	case "completed_max_age":
		return dberr.Sprintf("completed_max_age")
	case "completed_max_bytes":
		return dberr.Sprintf("completed_max_bytes")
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
	if e, ok := errors.AsType[*dberr.Error](err); ok {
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

// intervalLiteral parses a unit interval literal such as 30s, 7d, or -1s.
func (st *Setting) intervalLiteral(raw string, negative bool) (Value, error) {
	if negative {
		raw = "-" + raw
	}
	i, err := timeval.ParseUnitInterval(raw)
	if err != nil {
		return Value{}, st.within(err)
	}
	return st.checkIntervalBounds(i)
}

func (st *Setting) checkIntervalBounds(i timeval.Interval) (Value, error) {
	if m := i.Micros(); m < st.Min || st.Max != 0 && m > st.Max {
		return Value{}, st.outOfBounds(formatMicrosMsg(st.Min), formatMicrosMsg(st.Max))
	}
	return Value{Interval: i}, nil
}

// sizeLiteral parses a binary size literal such as 10GiB or 1.5MiB.
func (st *Setting) sizeLiteral(raw string) (Value, error) {
	whole, frac, shift, ok := syntax.SplitSizeLiteral(raw)
	if !ok {
		return Value{}, st.within(dberr.New(reasons.InvalidValue, "the size literal is malformed"))
	}
	n, err := computeSizeBytes(whole, frac, shift)
	if err != nil {
		return Value{}, st.within(err)
	}
	return st.checkSizeBounds(n)
}

func (st *Setting) checkSizeBounds(n uint64) (Value, error) {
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

// formatMicrosMsg returns the canonical unit text of the interval of micros
// microseconds.
func formatMicrosMsg(micros int64) dberr.Msg {
	if micros == 0 {
		return dberr.Sprintf("0s")
	}
	const (
		usPerMs   = uint64(1_000)
		usPerSec  = uint64(1_000_000)
		usPerMin  = 60 * usPerSec
		usPerHour = 60 * usPerMin
		usPerDay  = 24 * usPerHour
	)
	m := uint64(micros)
	out := dberr.Sprintf("")
	if micros < 0 {
		m = uint64(-micros)
		out = dberr.Sprintf("-")
	}
	term := func(unit uint64, suffix dberr.Msg) {
		if q := m / unit; q != 0 {
			out = dberr.Sprintf("%s%d%s", out, q, suffix)
			m %= unit
		}
	}
	term(usPerDay, dberr.Sprintf("d"))
	term(usPerHour, dberr.Sprintf("h"))
	term(usPerMin, dberr.Sprintf("m"))
	term(usPerSec, dberr.Sprintf("s"))
	term(usPerMs, dberr.Sprintf("ms"))
	term(1, dberr.Sprintf("us"))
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

// computeSizeBytes evaluates (whole + frac/10^len(frac)) * 2^shift exactly and
// rejects fractional bytes and uint64 overflow with INVALID_VALUE.
func computeSizeBytes(whole, frac string, shift uint) (uint64, error) {
	// Since 2^shift and 5^len(frac) are coprime, len(frac) > shift after
	// trimming trailing zeros always leaves a fraction of a byte.
	frac = trimRightByte(frac, '0')
	whole = trimLeftByte(whole, '0')
	if uint(len(frac)) > shift {
		return 0, notWholeBytes()
	}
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

func trimLeftByte(s string, b byte) string {
	i := 0
	for i < len(s) && s[i] == b {
		i++
	}
	return s[i:]
}

func trimRightByte(s string, b byte) string {
	i := len(s)
	for i > 0 && s[i-1] == b {
		i--
	}
	return s[:i]
}

func notWholeBytes() error {
	return dberr.New(reasons.InvalidValue, "the size is not a whole number of bytes")
}

func sizeOverflow() error {
	return dberr.New(reasons.InvalidValue, "the size exceeds the largest size, 18446744073709551615 B")
}

// isNull reports whether e is the literal NULL.
func isNull(e syntax.Expr) bool {
	lit, ok := e.(*syntax.Literal)
	return ok && lit.Kind == syntax.LiteralNull
}
