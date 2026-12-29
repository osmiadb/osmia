package sqlmodel

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"math/big"
	"math/bits"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cespare/xxhash/v2"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The model runs GROUP BY ... FILL, approx_count_distinct, and
// approx_percentile with the functions of this file, from the rules of the
// clauses and the functions, and not with the code of the server.
//
// FILL gives a group for each bucket of the key of GROUP BY from the bucket
// of FROM up to TO, also for a bucket without rows, and then the groups
// whose keys are in no bucket, such as the group of NULL. The buckets of
// date_trunc are the distinct values of date_trunc over the instants from
// the start of the bucket of FROM up to TO, from that start on, in their
// order: where the clock goes back by less than the unit, date_trunc of a
// later instant can be an earlier start, which is no new bucket.
// fillPlan.starts finds them by the instants at which the value of date_trunc
// can change: where the clock reaches the start of a unit, and where the
// offset of the time zone changes. A statement makes at most MaxFillBuckets
// buckets.
//
// approx_count_distinct is the estimate of a HyperLogLog of 2^14 registers
// over the hash xxHash64, with the seed 0, of the canonical bytes of each
// distinct value (canonicalBytes). Its sparse and dense forms keep the same
// registers, so the estimate depends only on the set of the values.
// approx_percentile maps each value, as a FLOAT64, to a bucket of its sign,
// its exponent, and the 6 high bits of its mantissa, and gives the
// geometric midpoint of the bucket of the value at the rank of p, within
// the exact minimum and maximum. Both give the same value bit for bit for
// each order and split of the rows, so a check compares them exactly. The
// rules leave open the bytes of each value that the hash takes, the order
// of the terms of the estimate, and the rank of p; the model takes the
// choices of the server, so that a defect of the merge of the sketches,
// of their forms, or of the equality of the values changes the result.

// MaxFillBuckets is the most buckets that GROUP BY ... FILL makes in one
// statement.
const MaxFillBuckets = 100_000

// fillPlan is FILL of a SELECT, whose key is a call of date_trunc of the
// unit unit in the time zone loc, or of time_bucket of the width width, in
// microseconds, from the origin origin.
type fillPlan struct {
	unit   string
	loc    *time.Location
	width  int64
	origin int64
}

// fillKey returns the call of the key of GROUP BY of a SELECT with FILL,
// whose keys are keys, and its name, or INVALID_REQUEST when the rules of
// FILL refuse its form.
func fillKey(keys []syntax.Expr) (*syntax.Call, string, Failures) {
	if len(keys) != 1 {
		return nil, "", FailRequest
	}
	c, ok := keys[0].(*syntax.Call)
	if !ok {
		return nil, "", FailRequest
	}
	name := strings.ToLower(c.Name.Name)
	if name != "date_trunc" && name != "time_bucket" {
		return nil, "", FailRequest
	}
	return c, name, 0
}

// fillStep checks STEP and TIME ZONE of f, FILL of a key that calls name
// with the arguments args: the rules of the clause that do not depend on
// the values of a run. It returns the unit of date_trunc, or the width of
// time_bucket in microseconds. A STEP that is no unit or no positive
// INTERVAL fails with INVALID_VALUE, and the other rules refuse the
// statement with INVALID_REQUEST.
func fillStep(f *syntax.Fill, name string, args []syntax.Expr) (unit string, width int64, fails Failures, err error) {
	if name == "time_bucket" {
		var text string
		var unitStep bool
		switch s := f.Step.(type) {
		case *syntax.Literal:
			switch s.Kind {
			case syntax.LiteralInterval:
				text, unitStep = s.Text.Raw(), true
			case syntax.LiteralString:
				text = s.Text.Raw()
			case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat,
				syntax.LiteralBytes, syntax.LiteralBool, syntax.LiteralNull, syntax.LiteralSize:
				return "", 0, 0, NotRunForm("a STEP of FILL that is no interval or string literal")
			}
		case *syntax.Unary:
			lit, ok := s.X.(*syntax.Literal)
			if !ok || s.Op != syntax.OpNeg || lit.Kind != syntax.LiteralInterval {
				return "", 0, 0, NotRunForm("a STEP of FILL that is no interval or string literal")
			}
			text, unitStep = "-"+lit.Text.Raw(), true
		default:
			return "", 0, 0, NotRunForm("a STEP of FILL that is no interval or string literal")
		}
		if f.TimeZone != nil {
			return "", 0, FailRequest, nil
		}
		var iv timeval.Interval
		var perr error
		if unitStep {
			iv, perr = timeval.ParseUnitInterval(text)
		} else {
			iv, perr = timeval.ParseInterval(text)
		}
		if perr != nil {
			if de, ok := errors.AsType[*dberr.Error](perr); ok {
				if f := FailureOf(de.Reason().Reason()); f != 0 {
					return "", 0, f, nil
				}
			}
			return "", 0, 0, perr
		}
		if iv.Micros() <= 0 {
			return "", 0, FailInvalid, nil
		}
		return "", iv.Micros(), 0, nil
	}
	step, ok := f.Step.(*syntax.Literal)
	if !ok || step.Kind != syntax.LiteralString {
		return "", 0, 0, NotRunForm("a STEP of FILL that is no string literal")
	}
	n, u, found := strings.Cut(step.Text.Raw(), " ")
	u = strings.TrimSuffix(u, "s")
	if !found || n != "1" || !slices.Contains(truncUnits, u) {
		return "", 0, FailInvalid, nil
	}
	keyUnit, err := stringLiteral(args[0])
	if err != nil {
		return "", 0, 0, err
	}
	if u != strings.ToLower(keyUnit) || f.TimeZone == nil || len(args) != 3 || !sameSyntax(args[2], f.TimeZone) {
		return "", 0, FailRequest, nil
	}
	return u, 0, 0, nil
}

// truncUnits are the units of date_trunc of a TIMESTAMP.
var truncUnits = []string{"second", "minute", "hour", "day", "week", "month", "quarter", "year"}

// Fill returns the outcome of the FILL of the SELECT part s with the
// parameters params, which the server checks before it reads a row: ok is
// false when the rules of FILL refuse it, with the reasons fails, such as
// FailRequest for a rule of the clause and FailSize for more than
// MaxFillBuckets buckets. A key of GROUP BY that names an item of s by its
// alias is the expression of the item.
func Fill(s *syntax.Select, params []Value) (fails Failures, ok bool, err error) {
	if s.Fill == nil {
		return 0, true, nil
	}
	keys := make([]syntax.Expr, len(s.GroupBy))
	for i, e := range s.GroupBy {
		keys[i] = e
		ref, isRef := e.(*syntax.ColumnRef)
		if !isRef || len(ref.Parts) != 1 {
			continue
		}
		for _, it := range s.Items {
			if it.Alias != nil && it.Alias.Name == ref.Parts[0].Name {
				keys[i] = it.Expr
			}
		}
	}
	bd := newBinder(NewCatalog(DefaultTenantLayout()), nil, params)
	bound := []syntax.Expr{s.Fill.From, s.Fill.To, s.Fill.TimeZone}
	if key, _, f := fillKey(keys); f == 0 {
		for k, a := range key.Args {
			if k != 1 {
				bound = append(bound, a)
			}
		}
	}
	for _, e := range bound {
		if err := bd.bindExpr(e, nil); err != nil {
			return 0, false, err
		}
	}
	_, o, err := fillStarts(evaluator{b: bd.b, params: params, ids: AnyVolatile{}}, s.Fill, keys)
	if err != nil {
		return 0, false, err
	}
	return o.fails, o.ok, nil
}

// fillStarts returns the starts of the buckets of FILL f of the SELECT
// whose key of GROUP BY is key, in their order, for the expressions of f
// that ev evaluates, and the outcome of their evaluation: an error of the
// bounds or of the arguments of the key, or SIZE_LIMIT_EXCEEDED for more
// than MaxFillBuckets buckets. A NULL bound, a TO before FROM, a NULL
// argument, and a name of no time zone fail with INVALID_VALUE. The server
// checks FILL before it reads a row, so its errors are certain.
func fillStarts(ev evaluator, f *syntax.Fill, keys []syntax.Expr) ([]int64, outcome, error) {
	key, name, fails := fillKey(keys)
	if fails != 0 {
		return nil, fail(types.Type{}, fails), nil
	}
	unit, width, fails, err := fillStep(f, name, key.Args)
	if err != nil || fails != 0 {
		return nil, fail(types.Type{}, fails), err
	}
	bound := func(e syntax.Expr) (int64, outcome, error) {
		o, err := ev.eval(e, types.Of(types.Timestamp))
		if err != nil || !o.ok {
			return 0, o, err
		}
		if o.v.IsNull() {
			return 0, fail(o.t, FailInvalid), nil
		}
		return timestampMicros(o.v), o, nil
	}
	from, fo, err := bound(f.From)
	if err != nil || !fo.ok {
		return nil, fo, err
	}
	to, to2, err := bound(f.To)
	if err != nil || !to2.ok {
		return nil, fo.then(to2), err
	}
	got := fo.then(to2)
	if to < from {
		return nil, got.then(fail(got.t, FailInvalid)), nil
	}
	plan := fillPlan{unit: unit, width: width}
	if name == "date_trunc" {
		tz, err := ev.eval(f.TimeZone, types.Of(types.String))
		if err != nil || !tz.ok {
			return nil, got.then(tz), err
		}
		if tz.v.String == nil {
			return nil, got.then(fail(got.t, FailInvalid)), nil
		}
		if plan.loc, err = time.LoadLocation(*tz.v.String); err != nil {
			return nil, got.then(fail(got.t, FailInvalid)), nil
		}
	} else {
		w, err := ev.eval(key.Args[0], types.Of(types.Interval))
		if err != nil || !w.ok {
			return nil, got.then(w), err
		}
		if w.v.IsNull() || intervalMicros(w.v) != width {
			return nil, got.then(fail(got.t, FailRequest)), nil
		}
		if len(key.Args) == 3 {
			o, origin, err := bound(key.Args[2])
			if err != nil || !origin.ok {
				return nil, got.then(origin), err
			}
			plan.origin = o
		}
	}
	starts, bf := plan.starts(from, to, MaxFillBuckets)
	if bf != 0 {
		return nil, got.then(fail(got.t, bf)), nil
	}
	return starts, got, nil
}

// starts returns the starts of the buckets of p from the bucket of from up
// to to, in their order, or the failure of their count beyond limit or of a
// first start outside the range of TIMESTAMP.
func (p fillPlan) starts(from, to int64, limit int) ([]int64, Failures) {
	if p.loc == nil {
		d := new(big.Int).Sub(big.NewInt(from), big.NewInt(p.origin))
		first := new(big.Int).Add(new(big.Int).Mul(new(big.Int).Div(d, big.NewInt(p.width)), big.NewInt(p.width)), big.NewInt(p.origin))
		if !first.IsInt64() || first.Int64() < minTimestampMicros {
			return nil, FailRange
		}
		n := (to - first.Int64() + p.width - 1) / p.width
		if n > int64(limit) {
			return nil, FailSize
		}
		out := make([]int64, n)
		for i := range out {
			out[i] = first.Int64() + int64(i)*p.width
		}
		return out, 0
	}
	first := truncInstant(p.unit, p.loc, from)
	if first < minTimestampMicros {
		return nil, FailRange
	}
	seen := map[int64]bool{}
	var out []int64
	for x := FloorDiv(first, 1_000_000); x*1_000_000 < to && len(out) <= limit; x = nextTruncChange(p.unit, p.loc, x) {
		if s := truncInstant(p.unit, p.loc, x*1_000_000); s >= first && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	if len(out) > limit {
		return nil, FailSize
	}
	slices.Sort(out)
	return out, 0
}

// nextTruncChange returns the first instant, in Unix seconds, after the
// second x at which date_trunc of unit in loc can change: where the clock
// reaches the start of the next unit, or where the offset of loc changes.
func nextTruncChange(unit string, loc *time.Location, x int64) int64 {
	l := time.Unix(x, 0).In(loc)
	_, off := l.Zone()
	wall := x + int64(off)
	var next int64
	switch unit {
	case "second":
		next = x + 1
	case "minute":
		next = x + 60 - floorMod(wall, 60)
	case "hour":
		next = x + 3600 - floorMod(wall, 3600)
	default:
		y, m, d := l.Date()
		switch unit {
		case "day":
			d++
		case "week":
			d += 7 - (int(l.Weekday())+6)%7
		case "month":
			m, d = m+1, 1
		case "quarter":
			m, d = (m-1)/3*3+4, 1
		case "year":
			y, m, d = y+1, time.January, 1
		}
		next = time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Unix() - int64(off)
	}
	if _, end := l.ZoneBounds(); !end.IsZero() && end.Unix() < next {
		next = end.Unix()
	}
	return next
}

// sameSyntax reports whether a and b are the same expression, as the
// statement writes them: the same nodes, wherever they are, with names in
// quotes the same as names without them, and a parameter the same as each
// other place of the parameter.
func sameSyntax(a, b syntax.Expr) bool {
	return sameNodes(reflect.ValueOf(a), reflect.ValueOf(b))
}

// sameNodes reports whether a and b are the same nodes of syntax, or the
// same values of their fields, but for the places of the nodes in the
// text: At, Depth, and the Index of a parameter.
func sameNodes(a, b reflect.Value) bool {
	if a.Kind() != b.Kind() {
		return false
	}
	switch a.Kind() {
	case reflect.Interface, reflect.Pointer:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		if a.Elem().Type() != b.Elem().Type() {
			return false
		}
		switch x := a.Interface().(type) {
		case *syntax.Ident:
			return x.Name == b.Interface().(*syntax.Ident).Name
		case *syntax.Param:
			return x.Name == b.Interface().(*syntax.Param).Name
		}
		return sameNodes(a.Elem(), b.Elem())
	case reflect.Struct:
		for i := range a.NumField() {
			if name := a.Type().Field(i).Name; name != "At" && name != "Depth" && !sameNodes(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	case reflect.Slice, reflect.Array:
		if a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !sameNodes(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Invalid, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128, reflect.String,
		reflect.Chan, reflect.Func, reflect.Map, reflect.UnsafePointer:
	}
	return a.Equal(b)
}

// The functions of the sketches.

// The HyperLogLog of approx_count_distinct: hllBits of the hash choose a
// register of hllRegisters, and the rank of a value is 1 plus the number of
// the leading zeros of the other 64 - hllBits bits, at most hllMaxRank.
const (
	hllBits      = 14
	hllRegisters = 1 << hllBits
	hllMaxRank   = 64 - hllBits + 1
)

// distinctEstimate returns approx_count_distinct of the values vs, none of
// them NULL: the estimate of the registers of their hashes. It adds the
// terms 2^-rank of the registers by rank, from the largest, so that the
// sum is the same bit for bit for any order of the values. Below 2.5 times
// the number of the registers, while a register is 0, it is the estimate
// of linear counting. An estimate of 2^63 or more is math.MaxInt64.
func distinctEstimate(vs []Value) (int64, error) {
	var regs [hllRegisters]uint8
	for _, v := range vs {
		b, err := canonicalBytes(nil, v)
		if err != nil {
			return 0, err
		}
		h := xxhash.Sum64(b)
		reg := h >> (64 - hllBits)
		rank := uint8(min(bits.LeadingZeros64(h<<hllBits)+1, hllMaxRank))
		regs[reg] = max(regs[reg], rank)
	}
	return registerEstimate(regs[:]), nil
}

// registerEstimate returns the estimate of the HyperLogLog registers regs.
func registerEstimate(regs []uint8) int64 {
	var counts [hllMaxRank + 1]int
	for _, r := range regs {
		counts[r]++
	}
	if counts[0] == len(regs) {
		return 0
	}
	var sum float64
	for rank := hllMaxRank; rank >= 0; rank-- {
		sum += float64(counts[rank]) * math.Ldexp(1, -rank)
	}
	m := float64(len(regs))
	alpha := 0.7213 / (1 + 1.079/m)
	e := alpha * m * m / sum
	if e <= 2.5*m && counts[0] > 0 {
		e = m * math.Log(m/float64(counts[0]))
	}
	if e = math.Round(e); e >= math.Ldexp(1, 63) {
		return math.MaxInt64
	}
	return int64(e)
}

// canonicalBytes appends to dst the bytes of v that approx_count_distinct
// hashes: the kind of v, and then its value, so that two values that =
// finds equal have the same bytes. A FLOAT64 -0.0 is 0.0, a DECIMAL has no
// zeros at the end of its fraction, and JSON has the canonical bytes of its
// package. An Array, a Struct, and a Map have the number of their
// elements, fields, or entries, and then the bytes of each, and a Map has
// its entries in the order of their keys.
func canonicalBytes(dst []byte, v Value) ([]byte, error) {
	k := KindOf(v)
	dst = append(dst, byte(k))
	typ, ok := k.SQLType()
	if !ok {
		return dst, nil
	}
	return typ.Match(sqltypes.Cases[func() ([]byte, error)]{
		Bool: func() ([]byte, error) {
			if *v.Bool {
				return append(dst, 1), nil
			}
			return append(dst, 0), nil
		},
		Int64: func() ([]byte, error) {
			return binary.BigEndian.AppendUint64(dst, uint64(*v.Int64)), nil
		},
		Uint64: func() ([]byte, error) {
			return binary.BigEndian.AppendUint64(dst, *v.Uint64), nil
		},
		Decimal: func() ([]byte, error) {
			r := ratOf(*v.Decimal)
			scale := 0
			for !r.IsInt() {
				r.Mul(r, big.NewRat(10, 1))
				scale++
			}
			u := new(big.Int).Set(r.Num())
			if u.Sign() < 0 {
				u.Add(u, new(big.Int).Lsh(big.NewInt(1), 128))
			}
			dst = append(dst, byte(scale))
			var b [16]byte
			u.FillBytes(b[:])
			return append(dst, b[:]...), nil
		},
		Float64: func() ([]byte, error) {
			return binary.BigEndian.AppendUint64(dst, math.Float64bits(*v.Float64+0)), nil
		},
		String: func() ([]byte, error) {
			return appendSized(dst, *v.String), nil
		},
		Bytes: func() ([]byte, error) {
			b, err := hex.DecodeString(*v.Bytes)
			if err != nil {
				return nil, err
			}
			return appendSized(dst, string(b)), nil
		},
		Uuid: func() ([]byte, error) {
			u, err := uuidvalue.Parse(*v.UUID)
			if err != nil {
				return nil, err
			}
			return append(dst, u[:]...), nil
		},
		Timestamp: func() ([]byte, error) {
			return binary.BigEndian.AppendUint64(dst, uint64(timestampMicros(v))), nil
		},
		Date: func() ([]byte, error) {
			return binary.BigEndian.AppendUint64(dst, uint64(dateDays(v))), nil
		},
		Interval: func() ([]byte, error) {
			return binary.BigEndian.AppendUint64(dst, uint64(intervalMicros(v))), nil
		},
		Json: func() ([]byte, error) {
			doc, err := jsonvalue.Parse(*v.JSON)
			if err != nil {
				return nil, err
			}
			return jsonvalue.AppendCanonical(dst, doc.Text()), nil
		},
		Array: func() ([]byte, error) {
			return canonicalElems(dst, *v.Array)
		},
		Struct: func() ([]byte, error) {
			return canonicalElems(dst, *v.Struct)
		},
		Map: func() ([]byte, error) {
			entries := *v.Map
			dst = binary.AppendUvarint(dst, uint64(len(entries)))
			for _, e := range entries {
				var err error
				if dst, err = canonicalBytes(dst, e.Key); err != nil {
					return nil, err
				}
				if dst, err = canonicalBytes(dst, e.Value); err != nil {
					return nil, err
				}
			}
			return dst, nil
		},
	})()
}

// canonicalElems appends to dst the number of the elements or the fields
// elems, and then the bytes of each.
func canonicalElems(dst []byte, elems []Value) ([]byte, error) {
	dst = binary.AppendUvarint(dst, uint64(len(elems)))
	for _, e := range elems {
		var err error
		if dst, err = canonicalBytes(dst, e); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

// appendSized appends the length of s, as an unsigned varint, and then s.
func appendSized(dst []byte, s string) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(s))), s...)
}

// sketchFloat returns the FLOAT64 that approx_percentile takes for the
// value v: the nearest FLOAT64, with ties to the even one, and 0.0 for
// -0.0.
func sketchFloat(v Value) (float64, error) {
	notNumber := func() (float64, error) { return 0, NotRunForm("approx_percentile of a value of %s", KindOf(v)) }
	typ, ok := KindOf(v).SQLType()
	if !ok {
		return notNumber()
	}
	return typ.Match(sqltypes.Cases[func() (float64, error)]{
		Bool: notNumber,
		Int64: func() (float64, error) {
			return float64(*v.Int64), nil
		},
		Uint64: func() (float64, error) {
			return float64(*v.Uint64), nil
		},
		Decimal: func() (float64, error) {
			f, _ := ratOf(*v.Decimal).Float64()
			return f + 0, nil
		},
		Float64: func() (float64, error) {
			return *v.Float64 + 0, nil
		},
		String:    notNumber,
		Bytes:     notNumber,
		Uuid:      notNumber,
		Timestamp: notNumber,
		Date:      notNumber,
		Interval:  notNumber,
		Json:      notNumber,
		Array:     notNumber,
		Struct:    notNumber,
		Map:       notNumber,
	})()
}

// approxQuantile returns approx_percentile(x, p) of the values xs, which
// are not empty: the exact minimum for p = 0 or for values all equal, the
// exact maximum for p = 1, and else the geometric midpoint of the bucket
// of the value at the rank p * (len(xs) - 1), cut to a whole number,
// within the minimum and the maximum.
func approxQuantile(xs []float64, p float64) float64 {
	xs = slices.Clone(xs)
	slices.Sort(xs)
	lo, hi := xs[0], xs[len(xs)-1]
	switch {
	case p <= 0 || lo == hi:
		return lo
	case p >= 1:
		return hi
	}
	rank := uint64(p * float64(len(xs)-1))
	return min(max(bucketMidpoint(quantileBucket(xs[rank])), lo), hi)
}

// quantileBucket returns the bucket of the finite value f of
// approx_percentile: 0 for 0, and else with the sign of f, 1 plus the 11
// bits of its exponent and the 6 high bits of its mantissa, which keeps the
// order of the values.
func quantileBucket(f float64) int32 {
	if f == 0 {
		return 0
	}
	b := math.Float64bits(math.Abs(f))
	id := 1 + int32(b>>46)
	if f < 0 {
		return -id
	}
	return id
}

// bucketMidpoint returns the geometric midpoint of the bucket id: the
// square root of the product of its least value and the least value of the
// next bucket, with the sign of the bucket, computed as the least value
// times the square root of the ratio of the two. The lowest bucket of each
// sign holds the subnormal values below 2^-1028, from 2^-1074.
func bucketMidpoint(id int32) float64 {
	if id == 0 {
		return 0
	}
	raw := uint64(id - 1)
	if id < 0 {
		raw = uint64(-id - 1)
	}
	exp, mant := raw>>6, raw&0x3f
	least := math.Float64frombits(raw << 46)
	var mid float64
	switch {
	case exp > 0:
		mid = least * math.Sqrt(float64(64+mant+1)/float64(64+mant))
	case mant > 0:
		mid = least * math.Sqrt(float64(mant+1)/float64(mant))
	default:
		mid = math.Ldexp(1, -1051)
	}
	if id < 0 {
		return -mid
	}
	return mid
}

// quantileLiteral returns p of a call of approx_percentile, a numeric
// literal or its negation, as the FLOAT64 nearest to it, and the failure of
// a p outside 0 to 1, which the server finds before it reads a row.
func quantileLiteral(e syntax.Expr) (float64, Failures, error) {
	neg := false
	for {
		u, ok := e.(*syntax.Unary)
		if !ok || u.Op != syntax.OpNeg {
			break
		}
		neg, e = !neg, u.X
	}
	lit, ok := e.(*syntax.Literal)
	if !ok || !isNumber(lit.Kind) {
		return 0, 0, NotRunForm("approx_percentile with a p that is not a numeric literal")
	}
	raw := lit.Text.Raw()
	if lit.Kind == syntax.LiteralSize {
		var perr error
		if raw, perr = sizeBytes(raw); perr != nil {
			if errors.Is(perr, errFractionalByte) {
				return 0, FailInvalid, nil
			}
			return 0, 0, perr
		}
	}
	p, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, 0, err
	}
	if neg {
		p = -p + 0
	}
	if p < 0 || p > 1 {
		return 0, FailRange, nil
	}
	return p, 0, nil
}

// sketchOf returns the outcome of the sketch aggregate name over the
// values vs of a group, none of them NULL: approx_count_distinct, 0 for no
// value, or approx_percentile, NULL for no value, with the literal p.
func sketchOf(name string, vs []Value, pArg syntax.Expr) (outcome, error) {
	if name == "approx_count_distinct" {
		n, err := distinctEstimate(vs)
		return give(history.Int64Value(n), int64Type), err
	}
	t := orNull(float64Type)
	p, fails, err := quantileLiteral(pArg)
	if err != nil || fails != 0 {
		return fail(t, fails), err
	}
	if len(vs) == 0 {
		return give(history.NullValue(), t), nil
	}
	xs := make([]float64, len(vs))
	for i, v := range vs {
		if xs[i], err = sketchFloat(v); err != nil {
			return outcome{}, err
		}
	}
	return give(history.Float64Value(approxQuantile(xs, p)), t), nil
}
