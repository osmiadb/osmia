package typestest

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// KeyKinds are the kinds that a key can hold: the kinds with an order.
var KeyKinds = []types.Kind{types.Bool, types.Int64, types.Uint64, types.Float64, types.Decimal, types.String, types.Bytes, types.UUID, types.Timestamp, types.Date, types.Interval}

// scalarKinds are the kinds that hold no other value.
var scalarKinds = append(append([]types.Kind{}, KeyKinds...), types.JSON)

// KeyType returns a type that a key can hold, of the kind k: k itself, or
// for DECIMAL, one with arguments from r.
func KeyType(r *rand.Rand, k types.Kind) types.Type {
	// The other kinds have no argument.
	switch k {
	case types.Decimal:
		p := 1 + r.IntN(decimal.MaxDigits)
		return Must(types.DecimalOf(p, r.IntN(p+1)))
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.String,
		types.Bytes, types.UUID, types.Timestamp, types.Date, types.Interval,
		types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
	}
	return types.Of(k)
}

// Type returns a type from r with at most depth levels of Array, Map, and
// Struct. About one of three types allows NULL, where the type can.
func Type(r *rand.Rand, depth int) types.Type { return randomType(r, depth, false) }

// ColumnType returns a type from r, as Type does, that a column can have:
// no part of it is Nullable(Array(T)) or Nullable(Map(K, V)).
func ColumnType(r *rand.Rand, depth int) types.Type { return randomType(r, depth, true) }

// randomType returns a type from r, as Type does, and as ColumnType does
// when column is true.
func randomType(r *rand.Rand, depth int, column bool) types.Type {
	var t types.Type
	switch n := r.IntN(10); {
	case depth > 0 && n == 0:
		elem := randomType(r, depth-1, column).NonNull()
		for types.CheckElement(elem) != nil {
			elem = randomType(r, depth-1, column).NonNull()
		}
		t = Must(types.ArrayOf(elem))
	case depth > 0 && n == 1:
		key := KeyType(r, KeyKinds[r.IntN(len(KeyKinds))])
		t = Must(types.MapOf(key, randomType(r, depth-1, column).NonNull()))
	case depth > 0 && n == 2:
		fields := make([]types.Field, 1+r.IntN(3))
		for i := range fields {
			fields[i] = types.Field{Name: fmt.Sprintf("f%d", i), Type: randomType(r, depth-1, column)}
		}
		t = Must(types.StructOf(fields))
	default:
		k := scalarKinds[r.IntN(len(scalarKinds))]
		if k == types.JSON {
			t = types.Of(types.JSON)
		} else {
			t = KeyType(r, k)
		}
	}
	if r.IntN(3) == 0 && types.CheckNullable(t) == nil && (!column || t.Kind() != types.Array && t.Kind() != types.Map) {
		return Nullable(t)
	}
	return t
}

// Value returns a value of the type t from r. It returns NULL for one of
// four values of a type that allows NULL. The values are often at the edges
// of their ranges and of the encodings.
func Value(r *rand.Rand, t types.Type) types.Value {
	if t.Nullable() && r.IntN(4) == 0 {
		return types.Null()
	}
	switch t.Kind() {
	case types.Nominal:
		base, ok := t.BaseType()
		if !ok {
			panic(fmt.Sprintf("typestest: unresolved nominal type %s", t))
		}
		return Value(r, base)
	case types.Bool:
		return types.BoolValue(r.IntN(2) == 0)
	case types.Int64:
		return types.Int64Value(int64(edgeOr(r, []uint64{1 << 63, 1<<63 - 1, 0, 1, 1<<64 - 1, 63, 64, 1<<64 - 64, 1<<64 - 65}, r.Uint64()>>r.IntN(64))))
	case types.Uint64:
		return types.Uint64Value(edgeOr(r, []uint64{0, 1, 127, 128, 1<<64 - 1, 1 << 63}, r.Uint64()>>r.IntN(64)))
	case types.Float64:
		f := math.Float64frombits(r.Uint64())
		if math.IsNaN(f) || math.IsInf(f, 0) || r.IntN(3) == 0 {
			f = []float64{0, 1, -1, 0.1, -1.5, math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, math.MaxFloat64, -math.MaxFloat64, 1e21}[r.IntN(10)]
		}
		return types.Float64Value(f)
	case types.Decimal:
		return types.DecimalValue(decimalOf(r, t.Precision(), t.Scale()))
	case types.String:
		return types.StringValue(someString(r))
	case types.Bytes:
		b := make([]byte, r.IntN(5))
		for i := range b {
			b[i] = []byte{0, 1, 0x7f, 0x80, 0xff}[r.IntN(5)]
		}
		return types.BytesValue(string(b))
	case types.UUID:
		var u [16]byte
		switch r.IntN(4) {
		case 0:
		case 1:
			for i := range u {
				u[i] = 0xff
			}
		default:
			for i := range u {
				u[i] = byte(r.Uint32())
			}
		}
		return types.UUIDValue(u)
	case types.Timestamp:
		lo, hi := timestamp("0001-01-01T00:00:00Z"), timestamp("9999-12-31T23:59:59.999999Z")
		m := []int64{lo, hi, 0, -1, 1}[r.IntN(5)]
		if r.IntN(2) == 0 {
			m = lo + r.Int64N(hi-lo+1)
		}
		ts, _ := timeval.TimestampFromMicros(m)
		return types.TimestampValue(ts)
	case types.Date:
		lo, hi := date("0001-01-01"), date("9999-12-31")
		n := []int64{lo, hi, 0, -1, 1}[r.IntN(5)]
		if r.IntN(2) == 0 {
			n = lo + r.Int64N(hi-lo+1)
		}
		d, _ := timeval.DateFromDays(n)
		return types.DateValue(d)
	case types.Interval:
		const limit = timeval.MaxIntervalMicros
		m := []int64{-limit, limit, 0, -1, 1}[r.IntN(5)]
		if r.IntN(2) == 0 {
			m = r.Int64N(2*limit+1) - limit
		}
		iv, _ := timeval.IntervalFromMicros(m)
		return types.IntervalValue(iv)
	case types.JSON:
		return JSON(jsonDocs[r.IntN(len(jsonDocs))])
	case types.Array:
		elems := make([]types.Value, r.IntN(4))
		for i := range elems {
			elems[i] = Value(r, t.Elem())
		}
		return types.ArrayValue(elems)
	case types.Map:
		var keys, values []types.Value
		for range r.IntN(4) {
			k := Value(r, t.Key())
			if !containsValue(keys, k) {
				keys = append(keys, k)
				values = append(values, Value(r, t.Value()))
			}
		}
		m, err := types.MapValue(keys, values)
		if err != nil {
			panic(err)
		}
		return m
	case types.Struct:
		fields := make([]types.Value, len(t.Fields()))
		for i, f := range t.Fields() {
			fields[i] = Value(r, f.Type)
		}
		return types.StructValue(fields)
	}
	panic(fmt.Sprintf("typestest: a value of the type %s", t))
}

// edgeOr returns one of edges, or else v.
func edgeOr(r *rand.Rand, edges []uint64, v uint64) uint64 {
	if r.IntN(2) == 0 {
		return edges[r.IntN(len(edges))]
	}
	return v
}

// decimalOf returns a value of DECIMAL(p, s) from r.
func decimalOf(r *rand.Rand, p, s int) decimal.Decimal {
	var b strings.Builder
	if r.IntN(2) == 0 {
		b.WriteByte('-')
	}
	all9 := r.IntN(4) == 0
	digit := func() byte {
		if all9 {
			return '9'
		}
		return byte('0' + r.IntN(10))
	}
	intDigits := p - s
	if !all9 {
		intDigits = r.IntN(intDigits + 1)
	}
	b.WriteByte('0')
	for range intDigits {
		b.WriteByte(digit())
	}
	if s > 0 {
		b.WriteByte('.')
		frac := s
		if !all9 {
			frac = r.IntN(s + 1)
		}
		for range frac {
			b.WriteByte(digit())
		}
	}
	d, err := decimal.Parse(b.String())
	if err != nil {
		panic(err)
	}
	return d
}

// someStrings are pieces of STRING values with the bytes 00 and 01, which
// the encoding of a string in a key treats apart, and with characters of
// more than one byte.
var someStrings = []string{"", "\x00", "\x00\x00", "\x01", "a", "a\x00", "a\x00b", "a\x01", "ab", "b", "é", "ÿ", "\U0010ffff"}

// someString returns a STRING value from r.
func someString(r *rand.Rand) string {
	s := ""
	for range r.IntN(4) {
		s += someStrings[r.IntN(len(someStrings))]
	}
	return s
}

// jsonDocs are documents of JSON for the values of JSON.
var jsonDocs = []string{`null`, `true`, `1`, `1.0`, `-0.5e3`, `"a\u0000"`, `[]`, `{}`, `{"b":[1,{"a":null}],"a":"x"}`, `[1,"é",false]`}

// containsValue reports whether values has a value equal to v.
func containsValue(values []types.Value, v types.Value) bool {
	for _, w := range values {
		if types.Equal(w, v) {
			return true
		}
	}
	return false
}

// timestamp returns the microseconds of the instant s.
func timestamp(s string) int64 {
	ts, err := timeval.ParseTimestamp(s)
	if err != nil {
		panic(err)
	}
	return ts.Micros()
}

// date returns the days of the date s.
func date(s string) int64 {
	d, err := timeval.ParseDate(s)
	if err != nil {
		panic(err)
	}
	return int64(d.Days())
}
