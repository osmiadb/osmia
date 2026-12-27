package exec

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"io"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

const (
	pageTokenVersion byte = 1
	flagIsPrev       byte = 1 << 0
	flagInclusive    byte = 1 << 1
	flagSkipValue    byte = 1 << 2
)

// Value tags for logical boundary and fingerprint parameter encoding.
const (
	valTagNull byte = iota
	valTagBool
	valTagInt64
	valTagUint64
	valTagFloat64
	valTagDecimal
	valTagString
	valTagBytes
	valTagUUID
	valTagTimestamp
	valTagDate
	valTagInterval
	valTagJSON
	valTagArray
	valTagStruct
	valTagMap
	// valTagOmitted is a named parameter that the request omits, apart from
	// NULL and from the empty STRING.
	valTagOmitted
)

// PageRequest holds the pagination options of a statement execution.
// Size == 0 disables pagination.
type PageRequest struct {
	Size        uint32
	Token       string
	Fingerprint [sha256.Size]byte
	// ScanLimit configures the per-page scanned-byte cutoff policy; its zero
	// value applies access.PageScanMaxBytes.
	ScanLimit access.PageScanLimit
}

// PageTokens holds the opaque pagination tokens emitted by a paginated SELECT.
type PageTokens struct {
	Next string
	Prev string
}

// decodedPageToken holds the validated logical contents of a page_token.
type decodedPageToken struct {
	isPrev    bool
	inclusive bool
	skipValue bool
	values    []types.Value
}

// QueryFingerprint computes the 32-byte SHA-256 fingerprint of a SELECT (or
// EXPLAIN <SELECT>, stripping the leading EXPLAIN) that
// syntax.ParseCanonical parsed, from the database history identity, its
// canonical token stream, the named parameters params of the request, and its
// tenant scope tn. It takes each parameter of the statement with its state
// and value in params, in the UTF-8 byte order of the names, so the order of
// the map does not count. A parameter that params does not have is omitted,
// as a parameter with the state ParamOmitted is, so the two give the same
// bytes. An omitted parameter, NULL, and the empty STRING each give other
// bytes.
func QueryFingerprint(history ids.DatabaseHistory, parsed *syntax.Parsed, params map[string]bind.ParamSlot, tn tenant.Key) [sha256.Size]byte {
	names := slices.Sorted(slices.Values(parsed.ParamNames))
	buf := []byte{0xfe}
	buf = binary.AppendUvarint(buf, uint64(len(names)))
	for _, name := range names {
		buf = binary.AppendUvarint(buf, uint64(len(name)))
		buf = append(buf, name...)
		switch slot := params[name]; slot.State {
		case bind.ParamOmitted:
			buf = append(buf, valTagOmitted)
		case bind.ParamNull:
			buf = append(buf, valTagNull)
		case bind.ParamValue:
			buf = appendTypedValue(buf, slot.Value)
		}
	}
	return fingerprint(history, parsed, buf, tn)
}

// fingerprint returns the SHA-256 of the database history identity, the
// canonical token stream of the query of parsed, the encoded parameters
// params, and the tenant scope tn.
func fingerprint(history ids.DatabaseHistory, parsed *syntax.Parsed, params []byte, tn tenant.Key) [sha256.Size]byte {
	h := sha256.New()
	_, _ = io.WriteString(h, "osmia.page.v1\x00")
	histBytes := history.Bytes()
	_, _ = h.Write(histBytes[:])
	_, _ = h.Write(parsed.Canonical)
	buf := params
	if id, ok := tn.Get(); ok {
		buf = append(buf, 1)
		buf = binary.BigEndian.AppendUint64(buf, uint64(tn.TypeID()))
		buf = binary.AppendUvarint(buf, uint64(len(id)))
		buf = append(buf, id...)
	} else {
		buf = append(buf, 0)
	}
	_, _ = h.Write(buf)
	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func appendTypedValue(dst []byte, v types.Value) []byte {
	if v.IsNull() {
		return append(dst, valTagNull)
	}
	switch v.Kind() {
	case types.Bool:
		if v.AsBool() {
			return append(dst, valTagBool, 1)
		}
		return append(dst, valTagBool, 0)
	case types.Int64:
		dst = append(dst, valTagInt64)
		return binary.BigEndian.AppendUint64(dst, uint64(v.AsInt64()))
	case types.Uint64:
		dst = append(dst, valTagUint64)
		return binary.BigEndian.AppendUint64(dst, v.AsUint64())
	case types.Float64:
		dst = append(dst, valTagFloat64)
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(v.AsFloat64()))
	case types.Decimal:
		d := v.AsDecimal()
		hi, lo, _ := d.Unscaled(d.Scale())
		dst = append(dst, valTagDecimal, byte(d.Scale()))
		dst = binary.BigEndian.AppendUint64(dst, uint64(hi))
		return binary.BigEndian.AppendUint64(dst, lo)
	case types.String:
		s := v.AsString()
		dst = append(dst, valTagString)
		dst = binary.AppendUvarint(dst, uint64(len(s)))
		return append(dst, s...)
	case types.Bytes:
		s := v.AsBytes()
		dst = append(dst, valTagBytes)
		dst = binary.AppendUvarint(dst, uint64(len(s)))
		return append(dst, s...)
	case types.UUID:
		u := v.AsUUID()
		dst = append(dst, valTagUUID)
		return append(dst, u[:]...)
	case types.Timestamp:
		dst = append(dst, valTagTimestamp)
		return binary.BigEndian.AppendUint64(dst, uint64(v.AsTimestamp().Micros()))
	case types.Date:
		dst = append(dst, valTagDate)
		return binary.BigEndian.AppendUint64(dst, uint64(v.AsDate().Days()))
	case types.Interval:
		dst = append(dst, valTagInterval)
		return binary.BigEndian.AppendUint64(dst, uint64(v.AsInterval().Micros()))
	case types.JSON:
		s := v.AsJSON()
		dst = append(dst, valTagJSON)
		dst = binary.AppendUvarint(dst, uint64(len(s)))
		return append(dst, s...)
	case types.Array:
		elems := v.Elems()
		dst = append(dst, valTagArray)
		dst = binary.AppendUvarint(dst, uint64(len(elems)))
		for _, e := range elems {
			dst = appendTypedValue(dst, e)
		}
		return dst
	case types.Struct:
		fields := v.Fields()
		dst = append(dst, valTagStruct)
		dst = binary.AppendUvarint(dst, uint64(len(fields)))
		for _, f := range fields {
			dst = appendTypedValue(dst, f)
		}
		return dst
	case types.Map:
		n := v.Entries()
		dst = append(dst, valTagMap)
		dst = binary.AppendUvarint(dst, uint64(n))
		for i := range n {
			k, e := v.Entry(i)
			dst = appendTypedValue(dst, k)
			dst = appendTypedValue(dst, e)
		}
		return dst
	case types.Nominal:
	}
	return append(dst, valTagNull)
}

func decodeOrderedValue(src []byte) (types.Value, []byte, bool) {
	if len(src) == 0 {
		return types.Value{}, nil, false
	}
	tag := src[0]
	src = src[1:]
	switch tag {
	case valTagNull:
		return types.Null(), src, true
	case valTagBool:
		if len(src) < 1 || (src[0] != 0 && src[0] != 1) {
			return types.Value{}, nil, false
		}
		return types.BoolValue(src[0] == 1), src[1:], true
	case valTagInt64:
		if len(src) < 8 {
			return types.Value{}, nil, false
		}
		return types.Int64Value(int64(binary.BigEndian.Uint64(src[:8]))), src[8:], true
	case valTagUint64:
		if len(src) < 8 {
			return types.Value{}, nil, false
		}
		return types.Uint64Value(binary.BigEndian.Uint64(src[:8])), src[8:], true
	case valTagFloat64:
		if len(src) < 8 {
			return types.Value{}, nil, false
		}
		f := math.Float64frombits(binary.BigEndian.Uint64(src[:8]))
		if math.IsNaN(f) || math.IsInf(f, 0) || (f == 0 && math.Signbit(f)) {
			return types.Value{}, nil, false
		}
		return types.Float64Value(f), src[8:], true
	case valTagDecimal:
		if len(src) < 17 {
			return types.Value{}, nil, false
		}
		scale := int(src[0])
		if scale > decimal.MaxDigits {
			return types.Value{}, nil, false
		}
		hi := int64(binary.BigEndian.Uint64(src[1:9]))
		lo := binary.BigEndian.Uint64(src[9:17])
		d, ok := decimal.FromUnscaled(hi, lo, scale)
		if !ok {
			return types.Value{}, nil, false
		}
		return types.DecimalValue(d), src[17:], true
	case valTagString:
		n, m := binary.Uvarint(src)
		if m <= 0 || n > uint64(len(src)-m) {
			return types.Value{}, nil, false
		}
		s := string(src[m : m+int(n)])
		if !utf8.ValidString(s) {
			return types.Value{}, nil, false
		}
		return types.StringValue(s), src[m+int(n):], true
	case valTagBytes:
		n, m := binary.Uvarint(src)
		if m <= 0 || n > uint64(len(src)-m) {
			return types.Value{}, nil, false
		}
		return types.BytesValue(string(src[m : m+int(n)])), src[m+int(n):], true
	case valTagUUID:
		if len(src) < 16 {
			return types.Value{}, nil, false
		}
		var u [16]byte
		copy(u[:], src[:16])
		return types.UUIDValue(u), src[16:], true
	case valTagTimestamp:
		if len(src) < 8 {
			return types.Value{}, nil, false
		}
		ts, ok := timeval.TimestampFromMicros(int64(binary.BigEndian.Uint64(src[:8])))
		if !ok {
			return types.Value{}, nil, false
		}
		return types.TimestampValue(ts), src[8:], true
	case valTagDate:
		if len(src) < 8 {
			return types.Value{}, nil, false
		}
		d, ok := timeval.DateFromDays(int64(binary.BigEndian.Uint64(src[:8])))
		if !ok {
			return types.Value{}, nil, false
		}
		return types.DateValue(d), src[8:], true
	case valTagInterval:
		if len(src) < 8 {
			return types.Value{}, nil, false
		}
		iv, ok := timeval.IntervalFromMicros(int64(binary.BigEndian.Uint64(src[:8])))
		if !ok {
			return types.Value{}, nil, false
		}
		return types.IntervalValue(iv), src[8:], true
	}
	return types.Value{}, nil, false
}

// encodePageToken encodes logical boundary values into an opaque unpadded
// Base64url string: [version=1 (1B)][flags (1B)][fp (32B)][numValues uvarint][values...].
func encodePageToken(isPrev, inclusive bool, fp [sha256.Size]byte, values []types.Value) string {
	var flags byte
	if isPrev {
		flags |= flagIsPrev
	}
	if inclusive {
		flags |= flagInclusive
	}
	buf := make([]byte, 0, 2+sha256.Size+1+len(values)*9)
	buf = append(buf, pageTokenVersion, flags)
	buf = append(buf, fp[:]...)
	buf = binary.AppendUvarint(buf, uint64(len(values)))
	for _, v := range values {
		buf = appendTypedValue(buf, v)
	}
	return base64.RawURLEncoding.EncodeToString(buf)
}

// encodeSkipPageToken encodes a single leading ORDER BY value boundary with
// flagSkipValue set: the boundary is past the whole group of orderVal in
// the direction of the token, or before the group when inclusive is true.
// ScanBitmapPage gives the first when it hits a scanned-byte cutoff after
// discarding every row of that value group, and a page with no row that
// read from such a token gives the second back.
func encodeSkipPageToken(isPrev, inclusive bool, fp [sha256.Size]byte, orderVal types.Value) string {
	flags := flagSkipValue
	if isPrev {
		flags |= flagIsPrev
	}
	if inclusive {
		flags |= flagInclusive
	}
	buf := make([]byte, 0, 2+sha256.Size+10)
	buf = append(buf, pageTokenVersion, flags)
	buf = append(buf, fp[:]...)
	buf = binary.AppendUvarint(buf, 1)
	buf = appendTypedValue(buf, orderVal)
	return base64.RawURLEncoding.EncodeToString(buf)
}

// maxEncodedPageTokenBytes is the most bytes of a page_token. No page
// gives a longer token: a token holds the values of ORDER BY on a row, and
// the row is a row of WHERE, whose key the account keeps within
// account.PageOrderKeyMax, or a row that a page in the order of a key passes
// over, whose values are values of keys of at most codec.KeyMaxBytes. The
// test of the size of the largest token of each pageKind derives the limit.
// decodePageToken refuses a longer token before it decodes Base64, so a
// request cannot make the server allocate the decoded bytes of a large
// string.
const maxEncodedPageTokenBytes = 384 << 10

func invalidPageToken() error {
	return dberr.New(reasons.InvalidValue, "the page_token is not valid")
}

func mismatchedPageToken() error {
	return dberr.New(reasons.InvalidValue, "the page_token does not match the query")
}

// decodePageToken validates and decodes tok against wantFP and the completed
// ORDER BY sort keys. Never includes raw token bytes or decoded values in any
// error message or metadata.
func decodePageToken(tok string, wantFP [sha256.Size]byte, order []plan.OrderKey) (decodedPageToken, error) {
	if len(tok) > maxEncodedPageTokenBytes {
		return decodedPageToken{}, invalidPageToken()
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(tok)
	if err != nil {
		return decodedPageToken{}, invalidPageToken()
	}
	const minHeader = 2 + sha256.Size
	if len(raw) < minHeader+1 {
		return decodedPageToken{}, invalidPageToken()
	}
	if raw[0] != pageTokenVersion {
		return decodedPageToken{}, invalidPageToken()
	}
	flags := raw[1]
	if flags&^(flagIsPrev|flagInclusive|flagSkipValue) != 0 {
		return decodedPageToken{}, invalidPageToken()
	}
	skipValue := flags&flagSkipValue != 0
	if !bytes.Equal(raw[2:2+sha256.Size], wantFP[:]) {
		return decodedPageToken{}, mismatchedPageToken()
	}
	rest := raw[minHeader:]
	numValues, n := binary.Uvarint(rest)
	wantValues := uint64(len(order))
	if skipValue {
		if len(order) == 0 {
			return decodedPageToken{}, invalidPageToken()
		}
		wantValues = 1
	}
	if n <= 0 || numValues != wantValues {
		return decodedPageToken{}, invalidPageToken()
	}
	rest = rest[n:]
	vals := make([]types.Value, int(wantValues))
	for i := range vals {
		k := order[i]
		v, next, ok := decodeOrderedValue(rest)
		if !ok {
			return decodedPageToken{}, invalidPageToken()
		}
		rest = next
		wantTyp := k.Expr.Type()
		if v.IsNull() {
			if wantTyp.Kind() != 0 && !wantTyp.Nullable() {
				return decodedPageToken{}, invalidPageToken()
			}
		} else {
			if wantTyp.Kind() == 0 || v.Kind() != wantTyp.ValueType().Kind() {
				return decodedPageToken{}, invalidPageToken()
			}
		}
		vals[i] = v
	}
	if len(rest) != 0 {
		return decodedPageToken{}, invalidPageToken()
	}
	return decodedPageToken{
		isPrev:    flags&flagIsPrev != 0,
		inclusive: flags&flagInclusive != 0,
		skipValue: skipValue,
		values:    vals,
	}, nil
}
