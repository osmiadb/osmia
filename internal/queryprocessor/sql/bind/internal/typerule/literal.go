package typerule

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// LiteralResult is the sealed outcome of parsing a scalar literal.
type LiteralResult interface {
	literalResult()
	accept(v literalResultVisitor)
}

// LiteralOK holds a successfully parsed literal value and static type.
//
//exhaustruct:enforce
type LiteralOK struct {
	Value types.Value
	Type  types.Type
}

// LiteralValueErr holds a value-level failure for a literal with a known type,
// which ON ROW ERROR SKIP defers until row evaluation.
//
//exhaustruct:enforce
type LiteralValueErr struct {
	Type types.Type
	Err  error
}

// LiteralFatalErr holds a failure with no deferrable typed expression.
//
//exhaustruct:enforce
type LiteralFatalErr struct {
	Err error
}

func (LiteralOK) literalResult()       {}
func (LiteralValueErr) literalResult() {}
func (LiteralFatalErr) literalResult() {}

func (r LiteralOK) accept(v literalResultVisitor)       { v.ok(r) }
func (r LiteralValueErr) accept(v literalResultVisitor) { v.valueErr(r) }
func (r LiteralFatalErr) accept(v literalResultVisitor) { v.fatalErr(r) }

type literalResultVisitor interface {
	ok(LiteralOK)
	valueErr(LiteralValueErr)
	fatalErr(LiteralFatalErr)
}

type literalResultMatcher[R any] struct {
	cases LiteralResultCases[R]
	out   R
}

func (m *literalResultMatcher[R]) ok(r LiteralOK)             { m.out = m.cases.OK(r) }
func (m *literalResultMatcher[R]) valueErr(r LiteralValueErr) { m.out = m.cases.ValueErr(r) }
func (m *literalResultMatcher[R]) fatalErr(r LiteralFatalErr) { m.out = m.cases.FatalErr(r) }

// LiteralResultCases holds one handler for each LiteralResult variant.
//
//exhaustruct:enforce
type LiteralResultCases[R any] struct {
	OK       func(LiteralOK) R
	ValueErr func(LiteralValueErr) R
	FatalErr func(LiteralFatalErr) R
}

// MatchLiteralResult runs the handler in c matching r.
func MatchLiteralResult[R any](r LiteralResult, c LiteralResultCases[R]) R {
	m := &literalResultMatcher[R]{cases: c}
	r.accept(m)
	return m.out
}

const hexDigits = "0123456789abcdefABCDEF"

// typedLiterals holds the kind of each type of a typed literal.
var typedLiterals = map[syntax.TypeKind]types.Kind{
	syntax.TypeUUID:      types.UUID,
	syntax.TypeTimestamp: types.Timestamp,
	syntax.TypeDate:      types.Date,
	syntax.TypeInterval:  types.Interval,
	syntax.TypeJSON:      types.JSON,
}

// TypedLiteralKind returns the types.Kind of typed-literal syntax kind k.
func TypedLiteralKind(k syntax.TypeKind) (types.Kind, bool) {
	kind, ok := typedLiterals[k]
	return kind, ok
}

var textTypes = map[types.Kind]bool{
	types.UUID: true, types.Timestamp: true, types.Date: true, types.Interval: true, types.JSON: true,
}

// ParseLiteral parses the literal l, where its place expects want. negative is
// true when l is a number after a unary '-', so that the value is the negative
// of the number that l writes.
//
// It returns one of three sealed LiteralResult values:
//   - LiteralOK holds the parsed value and its static type.
//   - LiteralValueErr holds a known type and an error when the literal has a
//     type and no value of it, such as '2024-13-01' where the place expects a
//     DATE, or -1 where it expects a UINT64.
//   - LiteralFatalErr holds an error with no deferrable typed expression, such
//     as a numeric literal whose value fails where the place expects no
//     numeric type, a DECIMAL with too many digits, or an unreadable literal.
func ParseLiteral(l *syntax.Literal, negative bool, want Expect) LiteralResult {
	switch l.Kind {
	case syntax.LiteralNull:
		return LiteralOK{Value: types.Null(), Type: types.Type{}}
	case syntax.LiteralBool:
		t := types.Of(types.Bool)
		if w := want.T.NonNull(); w.Kind() == types.Nominal {
			if base, ok := w.BaseType(); ok && base.Kind() == types.Bool {
				t = w
			}
		}
		return LiteralOK{Value: types.BoolValue(l.Text.Raw() == "TRUE"), Type: t}
	case syntax.LiteralString:
		return ParseTextLiteral(l.At, l.Text.Raw(), types.String, want)
	case syntax.LiteralBytes:
		t := types.Of(types.Bytes)
		if w := want.T.NonNull(); w.Kind() == types.Nominal {
			if base, ok := w.BaseType(); ok && base.Kind() == types.Bytes {
				t = w
			}
		}
		b, err := hex.DecodeString(l.Text.Raw())
		if err != nil {
			return LiteralValueErr{Type: t, Err: badBytes(l)}
		}
		return LiteralOK{Value: types.BytesValue(string(b)), Type: t}
	case syntax.LiteralInterval:
		return parseIntervalLiteral(l, want)
	case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat, syntax.LiteralSize:
		return parseNumberLiteral(l, negative, want)
	}
	return LiteralFatalErr{Err: fmt.Errorf("the literal at the offset %d has the kind %d, which bind does not know", l.At, l.Kind)}
}

func parseIntervalLiteral(l *syntax.Literal, want Expect) LiteralResult {
	resType := types.Of(types.Interval)
	if w := want.T.NonNull(); w.Kind() == types.Nominal {
		if base, ok := w.BaseType(); ok && base.Kind() == types.Interval {
			resType = w
		}
	}
	iv, err := timeval.ParseUnitInterval(l.Text.Raw())
	if err != nil {
		return LiteralValueErr{Type: resType, Err: literalError(err, l.At)}
	}
	return LiteralOK{Value: types.IntervalValue(iv), Type: resType}
}

var sizeShifts = map[string]uint{
	"B":   0,
	"KiB": 10,
	"MiB": 20,
	"GiB": 30,
	"TiB": 40,
}

func parseSizeBytes(raw string) (string, error) {
	i := len(raw)
	for i > 0 && ('a' <= raw[i-1] && raw[i-1] <= 'z' || 'A' <= raw[i-1] && raw[i-1] <= 'Z') {
		i--
	}
	mant, unit := raw[:i], raw[i:]
	shift, ok := sizeShifts[unit]
	if !ok || mant == "" {
		return "", dberr.New(reasons.InvalidValue, "the size literal is malformed; write digits with an optional fraction followed by B, KiB, MiB, GiB, or TiB")
	}
	whole, frac, hasDot := strings.Cut(mant, ".")
	if whole == "" || hasDot && frac == "" {
		return "", dberr.New(reasons.InvalidValue, "the size literal is malformed; write digits with an optional fraction followed by B, KiB, MiB, GiB, or TiB")
	}
	for j := range len(whole) {
		if whole[j] < '0' || whole[j] > '9' {
			return "", dberr.New(reasons.InvalidValue, "the size literal is malformed; write digits with an optional fraction followed by B, KiB, MiB, GiB, or TiB")
		}
	}
	for j := range len(frac) {
		if frac[j] < '0' || frac[j] > '9' {
			return "", dberr.New(reasons.InvalidValue, "the size literal is malformed; write digits with an optional fraction followed by B, KiB, MiB, GiB, or TiB")
		}
	}
	// Trim trailing zeros in frac and leading zeros in whole. Since 2^shift
	// and 5^len(frac) are coprime, len(frac) > shift always leaves a fraction
	// of a byte.
	frac = strings.TrimRight(frac, "0")
	whole = strings.TrimLeft(whole, "0")
	if uint(len(frac)) > shift {
		return "", dberr.New(reasons.InvalidValue, "the size literal is not a whole number of bytes")
	}
	if whole == "" && frac == "" {
		return "0", nil
	}
	n, _ := new(big.Int).SetString("0"+whole+frac, 10)
	n.Lsh(n, shift)
	if len(frac) > 0 {
		pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(len(frac))), nil)
		q, r := new(big.Int).QuoRem(n, pow, new(big.Int))
		if r.Sign() != 0 {
			return "", dberr.New(reasons.InvalidValue, "the size literal is not a whole number of bytes")
		}
		return q.String(), nil
	}
	return n.String(), nil
}

// badBytes returns the INVALID_VALUE error of the bytes literal l, whose
// digits hex.DecodeString refuses: a character that is not a hexadecimal
// digit, or an odd number of digits.
func badBytes(l *syntax.Literal) error {
	raw := l.Text.Raw()
	for i := range len(raw) {
		if !strings.ContainsRune(hexDigits, rune(raw[i])) {
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the bytes literal at the offset %d has a character at the position %d of its digits that is not a hexadecimal digit", l.At, i))
		}
	}
	return dberr.New(reasons.InvalidValue, fmt.Sprintf("the bytes literal at the offset %d has an odd number of hexadecimal digits; each byte has two", l.At))
}

// ParseTextLiteral parses a string or typed literal under want.
func ParseTextLiteral(at int, text string, kind types.Kind, want Expect) LiteralResult {
	w := want.T.NonNull()
	var nom types.Type
	if w.Kind() == types.Nominal {
		if base, ok := w.BaseType(); ok {
			nom, w = w, base
		}
	}
	if kind == types.String && textTypes[w.Kind()] {
		kind = w.Kind()
	}
	if kind == types.String {
		resType := types.Of(types.String)
		if nom.Kind() == types.Nominal && w.Kind() == types.String {
			resType = nom
		}
		v := types.StringValue(text)
		if err := types.CheckTenantValue(resType, v); err != nil {
			return LiteralValueErr{Type: resType, Err: literalError(err, at)}
		}
		return LiteralOK{Value: v, Type: resType}
	}
	resType := types.Of(kind)
	if nom.Kind() == types.Nominal && w.Kind() == kind {
		resType = nom
	}
	v, err := cast.Parse(text, types.Of(kind))
	if err != nil {
		return LiteralValueErr{Type: resType, Err: literalError(err, at)}
	}
	return LiteralOK{Value: v, Type: resType}
}

// parseNumberLiteral parses the numeric literal l, where its place expects
// want. negative is true when l follows a unary '-'. It returns LiteralOK,
// LiteralValueErr, or LiteralFatalErr as ParseLiteral says.
func parseNumberLiteral(l *syntax.Literal, negative bool, want Expect) LiteralResult {
	w := want.T.NonNull()
	var nom types.Type
	if w.Kind() == types.Nominal {
		if base, ok := w.BaseType(); ok {
			nom, w = w, base
		}
	}
	wrapNominal := func(res LiteralResult) LiteralResult {
		if nom.Kind() != types.Nominal {
			return res
		}
		return MatchLiteralResult(res, LiteralResultCases[LiteralResult]{
			OK:       func(r LiteralOK) LiteralResult { r.Type = nom; return r },
			ValueErr: func(r LiteralValueErr) LiteralResult { r.Type = nom; return r },
			FatalErr: func(r LiteralFatalErr) LiteralResult { return r },
		})
	}
	text := l.Text.Raw()
	if l.Kind == syntax.LiteralSize {
		sizeText, err := parseSizeBytes(text)
		if err != nil {
			err = literalError(err, l.At)
			switch w.Kind() {
			case types.Int64, types.Uint64, types.Float64:
				return wrapNominal(LiteralValueErr{Type: types.Of(w.Kind()), Err: err})
			case types.Decimal:
				return wrapNominal(LiteralValueErr{Type: w, Err: err})
			case types.Bool, types.String, types.Bytes, types.UUID, types.Timestamp,
				types.Date, types.Interval, types.JSON, types.Array, types.Struct,
				types.Map, types.Nominal:
			}
			return LiteralFatalErr{Err: err}
		}
		text = sizeText
	}
	if negative {
		text = "-" + text
	}
	n, err := numeric.ParseNumber(text)
	if err != nil {
		return LiteralFatalErr{Err: fmt.Errorf("read the numeric literal at the offset %d: %w", l.At, err)}
	}
	switch w.Kind() {
	case types.Int64:
		return wrapNominal(int64Literal(n, l.At))
	case types.Uint64:
		u, err := n.Uint64()
		if err != nil {
			return wrapNominal(LiteralValueErr{Type: types.Of(types.Uint64), Err: literalError(types.ValueError(err), l.At)})
		}
		return wrapNominal(LiteralOK{Value: types.Uint64Value(u), Type: types.Of(types.Uint64)})
	case types.Float64:
		return wrapNominal(float64Literal(n, l.At))
	case types.Decimal:
		if want.Compare {
			if l.Kind == syntax.LiteralDecimal {
				return wrapNominal(decimalLiteral(text, l.At))
			}
			integer, scale := n.Digits()
			return wrapNominal(decimalOf(n, max(integer+scale, 1), scale, l.At))
		}
		return wrapNominal(decimalOf(n, int64(w.Precision()), int64(w.Scale()), l.At))
	case types.Bool, types.String, types.Bytes, types.UUID, types.Timestamp,
		types.Date, types.Interval, types.JSON, types.Array, types.Struct,
		types.Map, types.Nominal:
	}
	var res LiteralResult
	switch l.Kind {
	case syntax.LiteralDecimal:
		res = decimalLiteral(text, l.At)
	case syntax.LiteralFloat:
		res = float64Literal(n, l.At)
	case syntax.LiteralInt, syntax.LiteralSize, syntax.LiteralString, syntax.LiteralBytes, syntax.LiteralBool, syntax.LiteralNull, syntax.LiteralInterval:
		res = int64Literal(n, l.At)
	}
	return MatchLiteralResult(res, LiteralResultCases[LiteralResult]{
		OK:       func(r LiteralOK) LiteralResult { return r },
		ValueErr: func(r LiteralValueErr) LiteralResult { return LiteralFatalErr{Err: r.Err} },
		FatalErr: func(r LiteralFatalErr) LiteralResult { return r },
	})
}

func int64Literal(n numeric.Number, at int) LiteralResult {
	i, err := n.Int64()
	if err != nil {
		return LiteralValueErr{Type: types.Of(types.Int64), Err: literalError(types.ValueError(err), at)}
	}
	return LiteralOK{Value: types.Int64Value(i), Type: types.Of(types.Int64)}
}

func float64Literal(n numeric.Number, at int) LiteralResult {
	f, err := n.Float64()
	if err != nil {
		return LiteralValueErr{Type: types.Of(types.Float64), Err: literalError(types.ValueError(err), at)}
	}
	return LiteralOK{Value: types.Float64Value(f), Type: types.Of(types.Float64)}
}

// decimalOf returns the literal of the number n, at the offset at, as a
// value of DECIMAL(precision, scale). It returns LiteralValueErr when the type
// does not hold n, and LiteralFatalErr when the DB has no such type.
func decimalOf(n numeric.Number, precision, scale int64, at int) LiteralResult {
	if precision > decimal.MaxDigits {
		return LiteralFatalErr{Err: dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the numeric literal at the offset %d has more than the %d digits of DECIMAL", at, decimal.MaxDigits))}
	}
	t, err := types.DecimalOf(int(precision), int(scale))
	if err != nil {
		return LiteralFatalErr{Err: err}
	}
	d, err := n.Decimal(int(precision), int(scale))
	if err != nil {
		return LiteralValueErr{Type: t, Err: literalError(types.ValueError(err), at)}
	}
	return LiteralOK{Value: types.DecimalValue(d), Type: t}
}

// decimalLiteral returns the literal text, the digits of a number with a
// point and an optional sign, at the offset at, as a DECIMAL. Its scale is
// the number of the digits that it writes after the point, and its precision
// the digits of its integer part and its scale.
func decimalLiteral(text string, at int) LiteralResult {
	n, err := numeric.ParseNumber(text)
	if err != nil {
		return LiteralFatalErr{Err: fmt.Errorf("read the decimal literal at the offset %d: %w", at, err)}
	}
	integer, _ := n.Digits()
	scale := int64(0)
	for i := len(text) - 1; i >= 0 && text[i] != '.'; i-- {
		scale++
	}
	return decimalOf(n, max(integer+scale, 1), scale, at)
}

// literalError returns err, the failure of the value of the literal at the
// offset at, with the offset in its message. It keeps the reason and the
// metadata of err.
func literalError(err error, at int) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return fmt.Errorf("the literal at the offset %d: %w", at, err)
	}
	return e.Within(fmt.Sprintf("the literal at the offset %d", at))
}

// InLiteral returns err, an error of the value of the literal what at the
// offset at, with the literal in front of its message. It keeps the reason
// and the metadata of err.
func InLiteral(err error, what dberr.ConstMsg, at int) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return fmt.Errorf("the %s at the offset %d: %w", what, at, err)
	}
	return e.WithinMsg(dberr.Sprintf("the %s at the offset %d", dberr.Const(what), at))
}

func notRowValueReason(*dberr.Error) bool { return false }

var rowValueReasonChecks = reasons.NewTable(reasons.Cases[func(*dberr.Error) bool]{
	InvalidValue:    func(*dberr.Error) bool { return true },
	ValueOutOfRange: func(*dberr.Error) bool { return true },
	SizeLimitExceeded: func(e *dberr.Error) bool {
		limit, _ := e.Value(reasons.MetadataLimit)
		return limit == "computed_value"
	},
	TxConflict:            notRowValueReason,
	LeaderUnavailable:     notRowValueReason,
	IssuerKeysUnavailable: notRowValueReason,
	CommitResultUnknown:   notRowValueReason,
	QueryKilled:           notRowValueReason,
	AssertionFailed:       notRowValueReason,
	ReceiptInvalid:        notRowValueReason,
	WatermarkInvalid:      notRowValueReason,
	IdempotencyKeyReused:  notRowValueReason,
	CheckViolation:        notRowValueReason,
	NotNullViolation:      notRowValueReason,
	ReferenceViolation:    notRowValueReason,
	DependentsExist:       notRowValueReason,
	JobInProgress:         notRowValueReason,
	InvalidState:          notRowValueReason,
	TenantNotDrained:      notRowValueReason,
	TenantFenced:          notRowValueReason,
	UniqueViolation:       notRowValueReason,
	NamedEventExists:      notRowValueReason,
	ObjectAlreadyExists:   notRowValueReason,
	ObjectNotFound:        notRowValueReason,
	SqlSyntax:             notRowValueReason,
	TypeMismatch:          notRowValueReason,
	TenantMismatch:        notRowValueReason,
	InvalidRequest:        notRowValueReason,
	DivisionByZero:        notRowValueReason,
	BufferFull:            notRowValueReason,
	TenantQuotaExceeded:   notRowValueReason,
	DiskFull:              notRowValueReason,
	TxTooLarge:            notRowValueReason,
	SnapshotExpired:       notRowValueReason,
	ServerBusy:            notRowValueReason,
	DeadlineExceeded:      notRowValueReason,
	Cancelled:             notRowValueReason,
	PermissionDenied:      notRowValueReason,
	Unauthenticated:       notRowValueReason,
	Unimplemented:         notRowValueReason,
	Internal:              notRowValueReason,
})

// RowValueError reports whether err is a per-row value failure:
// INVALID_VALUE, VALUE_OUT_OF_RANGE, or computed_value SIZE_LIMIT_EXCEEDED.
func RowValueError(err error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return false
	}
	return rowValueReasonChecks.Get(e.Reason())(e)
}
