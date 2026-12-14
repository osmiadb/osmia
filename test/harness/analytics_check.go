package harness

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cespare/xxhash/v2"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The checks run GROUP BY ... FILL, approx_count_distinct, and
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
// offset of the time zone changes. A statement makes at most maxFillBuckets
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
// each order and split of the rows, so the checks compare them exactly. The
// rules leave open the bytes of each value that the hash takes, the order
// of the terms of the estimate, and the rank of p; the checks take the
// choices of the server, so that a defect of the merge of the sketches,
// of their forms, or of the equality of the values changes the result.

// maxFillBuckets is the most buckets that GROUP BY ... FILL makes in one
// statement.
const maxFillBuckets = 100_000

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
func fillKey(keys []syntax.Expr) (*syntax.Call, string, failures) {
	if len(keys) != 1 {
		return nil, "", failRequest
	}
	c, ok := keys[0].(*syntax.Call)
	if !ok {
		return nil, "", failRequest
	}
	name := strings.ToLower(c.Name.Name)
	if name != "date_trunc" && name != "time_bucket" {
		return nil, "", failRequest
	}
	return c, name, 0
}

// fillStep checks STEP and TIME ZONE of f, FILL of a key that calls name
// with the arguments args: the rules of the clause that do not depend on
// the values of a run. It returns the unit of date_trunc, or the width of
// time_bucket in microseconds. A STEP that is no unit or no positive
// INTERVAL fails with INVALID_VALUE, and the other rules refuse the
// statement with INVALID_REQUEST.
func fillStep(f *syntax.Fill, name string, args []syntax.Expr) (unit string, width int64, fails failures, err error) {
	step, ok := f.Step.(*syntax.Literal)
	if !ok || step.Kind != syntax.LiteralString {
		return "", 0, 0, notRunForm("a STEP of FILL that is no string literal")
	}
	if name == "time_bucket" {
		if f.TimeZone != nil {
			return "", 0, failRequest, nil
		}
		iv, err := timeval.ParseInterval(step.Text)
		if err != nil || iv.Micros() <= 0 {
			return "", 0, failInvalid, nil
		}
		return "", iv.Micros(), 0, nil
	}
	n, u, found := strings.Cut(step.Text, " ")
	u = strings.TrimSuffix(u, "s")
	if !found || n != "1" || !slices.Contains(truncUnits, u) {
		return "", 0, failInvalid, nil
	}
	keyUnit, err := stringLiteral(args[0])
	if err != nil {
		return "", 0, 0, err
	}
	if u != strings.ToLower(keyUnit) || f.TimeZone == nil || len(args) != 3 || !sameSyntax(args[2], f.TimeZone) {
		return "", 0, failRequest, nil
	}
	return u, 0, 0, nil
}

// truncUnits are the units of date_trunc of a TIMESTAMP.
var truncUnits = []string{"second", "minute", "hour", "day", "week", "month", "quarter", "year"}

// fillStarts returns the starts of the buckets of FILL f of the SELECT
// whose key of GROUP BY is key, in their order, for the expressions of f
// that ev evaluates, and the outcome of their evaluation: an error of the
// bounds or of the arguments of the key, or SIZE_LIMIT_EXCEEDED for more
// than maxFillBuckets buckets. A NULL bound, a TO before FROM, a NULL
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
		if o.v.isNull() {
			return 0, fail(o.t, failInvalid), nil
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
		return nil, got.then(fail(got.t, failInvalid)), nil
	}
	plan := fillPlan{unit: unit, width: width}
	if name == "date_trunc" {
		tz, err := ev.eval(f.TimeZone, types.Of(types.String))
		if err != nil || !tz.ok {
			return nil, got.then(tz), err
		}
		if tz.v.String == nil {
			return nil, got.then(fail(got.t, failInvalid)), nil
		}
		if plan.loc, err = time.LoadLocation(*tz.v.String); err != nil {
			return nil, got.then(fail(got.t, failInvalid)), nil
		}
	} else {
		w, err := ev.eval(key.Args[0], types.Of(types.Interval))
		if err != nil || !w.ok {
			return nil, got.then(w), err
		}
		if w.v.isNull() || intervalMicros(w.v) != width {
			return nil, got.then(fail(got.t, failRequest)), nil
		}
		if len(key.Args) == 3 {
			o, origin, err := bound(key.Args[2])
			if err != nil || !origin.ok {
				return nil, got.then(origin), err
			}
			plan.origin = o
		}
	}
	starts, bf := plan.starts(from, to, maxFillBuckets)
	if bf != 0 {
		return nil, got.then(fail(got.t, bf)), nil
	}
	return starts, got, nil
}

// starts returns the starts of the buckets of p from the bucket of from up
// to to, in their order, or the failure of their count beyond limit or of a
// first start outside the range of TIMESTAMP.
func (p fillPlan) starts(from, to int64, limit int) ([]int64, failures) {
	if p.loc == nil {
		d := new(big.Int).Sub(big.NewInt(from), big.NewInt(p.origin))
		first := new(big.Int).Add(new(big.Int).Mul(new(big.Int).Div(d, big.NewInt(p.width)), big.NewInt(p.width)), big.NewInt(p.origin))
		if !first.IsInt64() || first.Int64() < minTimestampMicros {
			return nil, failRange
		}
		n := (to - first.Int64() + p.width - 1) / p.width
		if n > int64(limit) {
			return nil, failSize
		}
		out := make([]int64, n)
		for i := range out {
			out[i] = first.Int64() + int64(i)*p.width
		}
		return out, 0
	}
	first := truncInstant(p.unit, p.loc, from)
	if first < minTimestampMicros {
		return nil, failRange
	}
	seen := map[int64]bool{}
	var out []int64
	for x := floorDiv(first, 1_000_000); x*1_000_000 < to && len(out) <= limit; x = nextTruncChange(p.unit, p.loc, x) {
		if s := truncInstant(p.unit, p.loc, x*1_000_000); s >= first && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	if len(out) > limit {
		return nil, failSize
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
	//exhaustive:ignore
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
	case reflect.Slice:
		if a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !sameNodes(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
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
	k := v.kind()
	dst = append(dst, byte(k))
	//exhaustive:ignore
	switch k {
	case 0:
		return dst, nil
	case types.Bool:
		if *v.Bool {
			return append(dst, 1), nil
		}
		return append(dst, 0), nil
	case types.Int64:
		return binary.BigEndian.AppendUint64(dst, uint64(*v.Int64)), nil
	case types.Uint64:
		return binary.BigEndian.AppendUint64(dst, *v.Uint64), nil
	case types.Float64:
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(*v.Float64+0)), nil
	case types.Decimal:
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
	case types.String:
		return appendSized(dst, *v.String), nil
	case types.Bytes:
		b, err := hex.DecodeString(*v.Bytes)
		if err != nil {
			return nil, err
		}
		return appendSized(dst, string(b)), nil
	case types.UUID:
		u, err := uuidvalue.Parse(*v.UUID)
		if err != nil {
			return nil, err
		}
		return append(dst, u[:]...), nil
	case types.Timestamp:
		return binary.BigEndian.AppendUint64(dst, uint64(timestampMicros(v))), nil
	case types.Date:
		return binary.BigEndian.AppendUint64(dst, uint64(dateDays(v))), nil
	case types.Interval:
		return binary.BigEndian.AppendUint64(dst, uint64(intervalMicros(v))), nil
	case types.JSON:
		doc, err := jsonvalue.Parse(*v.JSON)
		if err != nil {
			return nil, err
		}
		return jsonvalue.AppendCanonical(dst, doc), nil
	case types.Array, types.Struct:
		elems := v.Struct
		if k == types.Array {
			elems = v.Array
		}
		dst = binary.AppendUvarint(dst, uint64(len(*elems)))
		for _, e := range *elems {
			var err error
			if dst, err = canonicalBytes(dst, e); err != nil {
				return nil, err
			}
		}
		return dst, nil
	case types.Map:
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
	}
	return nil, notRunForm("approx_count_distinct of a value of %s", k)
}

// appendSized appends the length of s, as an unsigned varint, and then s.
func appendSized(dst []byte, s string) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(s))), s...)
}

// sketchFloat returns the FLOAT64 that approx_percentile takes for the
// value v: the nearest FLOAT64, with ties to the even one, and 0.0 for
// -0.0.
func sketchFloat(v Value) (float64, error) {
	//exhaustive:ignore
	switch v.kind() {
	case types.Int64:
		return float64(*v.Int64), nil
	case types.Uint64:
		return float64(*v.Uint64), nil
	case types.Decimal:
		f, _ := ratOf(*v.Decimal).Float64()
		return f + 0, nil
	case types.Float64:
		return *v.Float64 + 0, nil
	}
	return 0, notRunForm("approx_percentile of a value of %s", v.kind())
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
func quantileLiteral(e syntax.Expr) (float64, failures, error) {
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
		return 0, 0, notRunForm("approx_percentile with a p that is not a numeric literal")
	}
	p, err := strconv.ParseFloat(lit.Text, 64)
	if err != nil {
		return 0, 0, err
	}
	if neg {
		p = -p + 0
	}
	if p < 0 || p > 1 {
		return 0, failRange, nil
	}
	return p, 0, nil
}

// sketchOf returns the outcome of the sketch aggregate name over the
// values vs of a group, none of them NULL: approx_count_distinct, 0 for no
// value, or approx_percentile, NULL for no value, with the literal p.
func sketchOf(name string, vs []Value, pArg syntax.Expr) (outcome, error) {
	if name == "approx_count_distinct" {
		n, err := distinctEstimate(vs)
		return give(Int64Value(n), int64Type), err
	}
	t := orNull(float64Type)
	p, fails, err := quantileLiteral(pArg)
	if err != nil || fails != 0 {
		return fail(t, fails), err
	}
	if len(vs) == 0 {
		return give(NullValue(), t), nil
	}
	xs := make([]float64, len(vs))
	for i, v := range vs {
		if xs[i], err = sketchFloat(v); err != nil {
			return outcome{}, err
		}
	}
	return give(Float64Value(approxQuantile(xs, p)), t), nil
}

// The check of the analytic queries of a history.

// foldPairTag begins each statement of a pair of reads that the load of
// the analytic queries sends in one read-only batch: one whose condition
// the server can fold for each tenant, and one that computes the same
// condition in another form. The two read one snapshot, so they return the
// same rows.
const foldPairTag = "/* fold pair */ "

// CheckAnalytics checks the analytic queries of the history ops: a
// statement that the rules of FILL refuse with INVALID_REQUEST, or whose
// FILL makes more than maxFillBuckets buckets, fails with that reason, and
// the two reads of a pair of foldPairTag return the same rows. The other
// checks run the rows and the other errors of the queries with the model
// of the expressions and of GROUP BY.
func CheckAnalytics(ops []Op) []Violation {
	var vs []Violation
	add := func(invariant, format string, args ...any) {
		vs = append(vs, Violation{Check: CheckNameHistory, Invariant: invariant, Message: fmt.Sprintf(format, args...)})
	}
	for _, op := range ops {
		if op.Request == nil || replayed(op) {
			continue
		}
		if foldPair(op) {
			res := results(op)
			if op.Outcome == OK && len(res) == 2 && !slices.Equal(resultSet(res[0].Rows), resultSet(res[1].Rows)) {
				add("TX-5", "operation %d reads the same rows with a condition that the server folds for each tenant and with the condition in another form, and they return %d and %d rows: %s", op.ID, len(res[0].Rows), len(res[1].Rows), describeRowDiff("the folded read", resultSet(res[0].Rows), "the other read", resultSet(res[1].Rows)))
			}
			continue
		}
		for j, st := range op.Request.Steps {
			want, counted := fillRefusal(st)
			switch {
			case want != "" && op.Outcome == OK:
				add("TX-3", "operation %d succeeded, and the rules of FILL refuse its statement %d with %s", op.ID, j, want)
			case want != "" && op.Outcome == Fail && op.Reason != want && statementReason(op.Reason):
				add("TX-4", "operation %d failed with %q, and the rules of FILL refuse its statement %d with %s", op.ID, describeError(op), j, want)
			case want == "" && counted && op.Outcome == Fail && op.Reason == reasons.SizeLimitExceeded.Reason():
				add("TX-4", "operation %d failed with SIZE_LIMIT_EXCEEDED, and the FILL of its statement %d makes %d buckets or fewer", op.ID, j, maxFillBuckets)
			}
		}
	}
	return vs
}

// foldPair reports whether op is a pair of reads of foldPairTag.
func foldPair(op Op) bool {
	steps := op.Request.Steps
	return len(steps) == 2 && strings.HasPrefix(steps[0].SQL, foldPairTag) && strings.HasPrefix(steps[1].SQL, foldPairTag)
}

// statementReason reports whether reason is the reason of an error of a
// statement, which the server gives after it reads the statement, and not
// of an error before, such as of a leader.
func statementReason(reason string) bool {
	switch reason {
	case reasons.SqlSyntax.Reason():
		return true
	}
	return failureOf(reason) != 0
}

// fillRefusal returns the reason with which the server refuses the
// statement of st for its FILL: INVALID_REQUEST of a rule of the clause,
// and SIZE_LIMIT_EXCEEDED of more than maxFillBuckets buckets. It returns
// "" when the statement has no FILL, or when the rules of FILL do not
// refuse it, and then counted says whether its FILL makes maxFillBuckets
// buckets or fewer.
func fillRefusal(st Step) (reason string, counted bool) {
	if !strings.Contains(st.SQL, " FILL ") {
		return "", false
	}
	p, perr := syntax.Parse(st.SQL)
	if perr != nil {
		return "", false
	}
	q, ok := p.Statement.(*syntax.Query)
	if !ok || len(q.Selects) != 1 || q.Selects[0].Fill == nil {
		return "", false
	}
	s := q.Selects[0]
	var keys []syntax.Expr
	for _, k := range groupKeys(s, nil, nil) {
		keys = append(keys, k.expr)
	}
	_, o, err := fillStarts(evaluator{params: st.Params}, s.Fill, keys)
	switch {
	case err != nil:
		return "", false
	case o.fails&failRequest != 0:
		return reasons.InvalidRequest.Reason(), false
	case o.fails&failSize != 0:
		return reasons.SizeLimitExceeded.Reason(), false
	}
	return "", o.ok
}
