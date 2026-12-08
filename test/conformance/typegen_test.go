package conformance

import (
	"bytes"
	"cmp"
	"flag"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The generator of the property tests: types of the DB, and values of them
// from a source of random numbers. The generator knows the rules of the
// types from the specification, and shares no code with the server.

// seedFlag is the seed of the generated values. The fixed seed runs when it
// is 0.
var seedFlag = flag.Uint64("seed", 0, "the seed of the generated types and values of the property tests, in decimal; 0 runs the fixed seed")

// fixedSeed is the seed that the property tests run with by default.
const fixedSeed = 549

// kind is a kind of type of the DB.
type kind int

const (
	kindBool kind = iota
	kindInt64
	kindUint64
	kindDecimal
	kindFloat64
	kindString
	kindBytes
	kindUUID
	kindTimestamp
	kindDate
	kindInterval
	kindJSON
	kindArray
	kindStruct
	kindMap
)

// kinds holds, for each kind, the name of its types, whether it has an
// order, and whether its values have a text form that CAST writes as
// STRING and reads back. A composite kind has the text form of JSON when
// its parts have one.
var kinds = [...]struct {
	name          string
	ordered, text bool
}{
	kindBool:      {"BOOL", true, true},
	kindInt64:     {"INT64", true, true},
	kindUint64:    {"UINT64", true, true},
	kindDecimal:   {"DECIMAL", true, true},
	kindFloat64:   {"FLOAT64", true, true},
	kindString:    {"STRING", true, true},
	kindBytes:     {"BYTES", true, false},
	kindUUID:      {"UUID", true, true},
	kindTimestamp: {"TIMESTAMP", true, true},
	kindDate:      {"DATE", true, true},
	kindInterval:  {"INTERVAL", true, true},
	kindJSON:      {"JSON", false, true},
	kindArray:     {"Array", false, false},
	kindStruct:    {"Struct", false, false},
	kindMap:       {"Map", false, false},
}

// orderedKinds are the kinds with an order: the kinds of a primary key and
// of the keys of a Map.
var orderedKinds = []kind{kindBool, kindInt64, kindUint64, kindDecimal, kindFloat64, kindString, kindBytes, kindUUID, kindTimestamp, kindDate, kindInterval}

// scalarKinds are the kinds whose values hold no other value.
var scalarKinds = append(slices.Clone(orderedKinds), kindJSON)

// sqlType is a type of the DB.
type sqlType struct {
	kind     kind
	nullable bool
	// precision and scale are the arguments of a DECIMAL.
	precision, scale int
	// zone is the time zone of a TIMESTAMP, or "" for UTC.
	zone string
	// elem is the type of the elements of an Array.
	elem *sqlType
	// key and value are the types of a Map.
	key, value *sqlType
	// fields are the types of the fields of a Struct. The name of the field
	// i is f followed by i.
	fields []*sqlType
}

// String returns the name of the type, as SQL writes it and as Column.type
// returns it.
func (t *sqlType) String() string {
	if t.nullable {
		return "Nullable(" + t.nonNull().String() + ")"
	}
	// The other kinds have no argument.
	//exhaustive:ignore
	switch t.kind {
	case kindDecimal:
		return fmt.Sprintf("DECIMAL(%d, %d)", t.precision, t.scale)
	case kindTimestamp:
		if t.zone != "" {
			return "TIMESTAMP('" + t.zone + "')"
		}
	case kindArray:
		return "Array(" + t.elem.String() + ")"
	case kindMap:
		return "Map(" + t.key.String() + ", " + t.value.String() + ")"
	case kindStruct:
		fields := make([]string, len(t.fields))
		for i, f := range t.fields {
			fields[i] = "f" + strconv.Itoa(i) + " " + f.String()
		}
		return "Struct(" + strings.Join(fields, ", ") + ")"
	}
	return kinds[t.kind].name
}

// nonNull returns t without NULL.
func (t *sqlType) nonNull() *sqlType {
	u := *t
	u.nullable = false
	return &u
}

// composite reports whether t is an Array, a Map, or a Struct.
func (t *sqlType) composite() bool {
	return t.kind == kindArray || t.kind == kindMap || t.kind == kindStruct
}

// canBeNullable reports whether Nullable(t) is a type: Array and Map have
// no NULL.
func (t *sqlType) canBeNullable() bool {
	return !t.nullable && t.kind != kindArray && t.kind != kindMap
}

// hasText reports whether a value of t has a text form that CAST writes as
// STRING and reads back: a scalar of a kind with a text form, or a
// composite type that has a value of JSON. In a composite value, BYTES are
// Base64 in the JSON.
func (t *sqlType) hasText() bool {
	if t.composite() {
		return t.hasJSON()
	}
	return kinds[t.kind].text
}

// hasJSON reports whether a value of t has a value of JSON: whether every
// Map in t has STRING keys.
func (t *sqlType) hasJSON() bool {
	// The other kinds have no part.
	//exhaustive:ignore
	switch t.kind {
	case kindArray:
		return t.elem.hasJSON()
	case kindMap:
		return t.key.kind == kindString && t.value.hasJSON()
	case kindStruct:
		for _, f := range t.fields {
			if !f.hasJSON() {
				return false
			}
		}
	}
	return true
}

// genValue is a value of a type: as a client sends it, and as the server
// returns it. The two differ where many forms give one value, such as the
// digits of a DECIMAL, the order of the entries of a Map, and the text of a
// JSON.
type genValue struct {
	sent, want *osmiav1.Value
}

// same returns a genValue that the server returns as it is sent.
func same(v *osmiav1.Value) genValue { return genValue{v, v} }

// generator makes types and values from a source of random numbers.
type generator struct {
	r *rand.Rand
}

// newGenerator returns a generator for the test t. Each call for the same
// seed makes the same types and values, in each combination of a scenario.
// When t fails, it writes the seed, which the flag -seed runs again.
func newGenerator(t *testing.T) *generator {
	t.Helper()
	seed := uint64(fixedSeed)
	if *seedFlag != 0 {
		seed = *seedFlag
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the generated types and values come from the seed %d; the flag -seed %d makes them again", seed, seed)
		}
	})
	return &generator{r: rand.New(rand.NewPCG(seed, seed))}
}

// zones are the time zones of the TIMESTAMP types that the generator makes,
// and "" for UTC. They have offsets ahead of UTC and behind it, offsets of
// minutes and seconds, gaps and repeats of daylight saving time, and a day
// that the clock skips.
var zones = []string{
	"",
	"Asia/Tokyo",          // the year 10000 at the end of the range
	"Pacific/Kiritimati",  // UTC+14, and a skipped day
	"Etc/GMT+12",          // UTC-12, the year 0 at the start of the range
	"America/New_York",    // gaps and repeats, and an offset with seconds before 1883
	"Pacific/Apia",        // the day 2011-12-30 that the clock skips
	"Africa/Monrovia",     // the offset -0:44:30 before 1972
	"Australia/Lord_Howe", // daylight saving time of 30 minutes
	"Europe/Dublin",       // daylight saving time below the standard offset
	"Asia/Kathmandu",      // UTC+5:45
}

// The ends of the ranges of TIMESTAMP, in microseconds, of DATE, in days,
// and of INTERVAL, in microseconds.
const (
	minTimestamp = -62135596800 * 1e6
	maxTimestamp = 253402300800*1e6 - 1
	minDate      = -719162
	maxDate      = 2932896
	maxInterval  = 315576000000 * 1e6
)

// zoneChanges returns the instants, in Unix seconds, at which the offsets
// of each time zone of zones change up to the year 2100, from the source
// files of the IANA release.
var zoneChanges = sync.OnceValues(func() (map[string][]int64, error) {
	src, err := loadTZRef()
	if err != nil {
		return nil, err
	}
	changes := map[string][]int64{}
	for _, name := range zones[1:] {
		z, err := src.Zone(name, 2100)
		if err != nil {
			return nil, err
		}
		for _, c := range z.Changes {
			changes[name] = append(changes[name], c.At)
		}
	}
	return changes, nil
})

// keyType returns a type of the kind k: k itself, or for DECIMAL and
// TIMESTAMP, with arguments from g.
func (g *generator) keyType(k kind) *sqlType {
	t := &sqlType{kind: k}
	// The other kinds have no argument.
	//exhaustive:ignore
	switch k {
	case kindDecimal:
		t.precision = 1 + g.r.IntN(38)
		t.scale = g.r.IntN(t.precision + 1)
	case kindTimestamp:
		t.zone = zones[g.r.IntN(len(zones))]
	}
	return t
}

// edgeDecimals are DECIMAL types at the ends of the ranges of their
// arguments.
var edgeDecimals = [][2]int{{38, 0}, {38, 38}, {1, 0}, {1, 1}, {19, 4}}

// scalarTypes returns a type of each scalar kind: DECIMAL with arguments at
// their ends and from g, and TIMESTAMP in each zone of zones.
func (g *generator) scalarTypes() []*sqlType {
	var out []*sqlType
	for _, k := range scalarKinds {
		// The other kinds have no argument.
		//exhaustive:ignore
		switch k {
		case kindDecimal:
			for _, ps := range edgeDecimals {
				out = append(out, &sqlType{kind: k, precision: ps[0], scale: ps[1]})
			}
			out = append(out, g.keyType(k))
		case kindTimestamp:
			for _, z := range zones {
				out = append(out, &sqlType{kind: k, zone: z})
			}
		default:
			out = append(out, &sqlType{kind: k})
		}
	}
	return out
}

// randomType returns a type from g with at most depth levels of Array, Map,
// and Struct. About one of three types allows NULL, where the type can.
func (g *generator) randomType(depth int) *sqlType {
	var t *sqlType
	switch n := g.r.IntN(10); {
	case depth > 0 && n < 2:
		elem := g.randomType(depth - 1).nonNull()
		for elem.kind == kindArray || elem.kind == kindJSON {
			elem = g.randomType(depth - 1).nonNull()
		}
		t = &sqlType{kind: kindArray, elem: elem}
	case depth > 0 && n < 4:
		key := g.keyType(orderedKinds[g.r.IntN(len(orderedKinds))])
		if g.r.IntN(2) == 0 {
			key = &sqlType{kind: kindString}
		}
		t = &sqlType{kind: kindMap, key: key, value: g.randomType(depth - 1).nonNull()}
	case depth > 0 && n < 6:
		t = &sqlType{kind: kindStruct}
		for range 1 + g.r.IntN(3) {
			t.fields = append(t.fields, g.randomType(depth-1))
		}
	default:
		t = g.keyType(scalarKinds[g.r.IntN(len(scalarKinds))])
	}
	if t.canBeNullable() && g.r.IntN(3) == 0 {
		t.nullable = true
	}
	return t
}

// compositeTypes returns n types from g with Array, Map, or Struct at the
// top, each with a text form when text is true.
func (g *generator) compositeTypes(n int, text bool) []*sqlType {
	var out []*sqlType
	for len(out) < n {
		t := g.randomType(3)
		if t.composite() && (!text || t.hasText()) {
			out = append(out, t)
		}
	}
	return out
}

// value returns a value of the type t from g. It returns NULL for one of
// four values of a type that allows NULL. Half of the scalar values are at
// an edge: an end of a range, a change of the offset of a time zone, or a
// form of the text that the server writes in another way.
func (g *generator) value(t *sqlType) genValue {
	if t.nullable && g.r.IntN(4) == 0 {
		return same(nullValue())
	}
	edge := g.r.IntN(2) == 0
	switch t.kind {
	case kindBool:
		return same(boolValue(g.r.IntN(2) == 0))
	case kindInt64:
		v := int64(g.r.Uint64() >> g.r.IntN(64))
		if edge {
			v = []int64{math.MinInt64, math.MaxInt64, 0, 1, -1, math.MinInt64 + 1}[g.r.IntN(6)]
		}
		return same(int64Value(v))
	case kindUint64:
		v := g.r.Uint64() >> g.r.IntN(64)
		if edge {
			v = []uint64{0, 1, math.MaxUint64, 1 << 63, 1<<63 - 1}[g.r.IntN(5)]
		}
		return same(uint64Value(v))
	case kindDecimal:
		return g.decimal(t, edge)
	case kindFloat64:
		f := math.Float64frombits(g.r.Uint64())
		if edge || math.IsNaN(f) || math.IsInf(f, 0) {
			f = []float64{math.Copysign(0, -1), 0, 1, -1, 0.1, 1e21, 1e-7, math.MaxFloat64, -math.MaxFloat64,
				math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, 0x1p-1022, 4503599627370496.5}[g.r.IntN(13)]
		}
		// FLOAT64 keeps -0.0 as 0.0.
		return genValue{float64Value(f), float64Value(f + 0)}
	case kindString:
		return same(stringValue(g.text()))
	case kindBytes:
		b := make([]byte, g.r.IntN(6))
		for i := range b {
			b[i] = []byte{0, 1, 0x7f, 0x80, 0xff, byte(g.r.Uint32())}[g.r.IntN(6)]
		}
		return same(bytesValue(b...))
	case kindUUID:
		var u [16]byte
		for i := range u {
			u[i] = byte(g.r.Uint32())
		}
		if edge {
			fill := byte(0xff * g.r.IntN(2))
			for i := range u {
				u[i] = fill
			}
		}
		return same(uuidValue(fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16])))
	case kindTimestamp:
		return g.timestamp(t, edge)
	case kindDate:
		days := minDate + g.r.Int64N(maxDate-minDate+1)
		if edge {
			// 11016 is 2000-02-29.
			days = []int64{minDate, maxDate, 0, -1, 11016}[g.r.IntN(5)]
		}
		y, m, d := time.Unix(days*86400, 0).UTC().Date()
		return same(dateValue(int32(y), int32(m), int32(d)))
	case kindInterval:
		us := g.r.Int64N(2*maxInterval+1) - maxInterval
		if edge {
			us = []int64{-maxInterval, maxInterval, 0, 1, -1, 999999, -999999, -500000}[g.r.IntN(8)]
		}
		return same(intervalValue(us/1e6, int32(us%1e6)*1000))
	case kindJSON:
		doc := g.json(3)
		if edge && g.r.IntN(2) == 0 {
			// The JSON null is a value, and not the NULL of a Nullable(JSON).
			doc = jsonNode{kind: 'n', text: "null"}
		}
		return genValue{jsonValue(doc.written(g)), jsonValue(doc.form())}
	case kindArray:
		var sent, want []*osmiav1.Value
		for range g.r.IntN(4) {
			e := g.value(t.elem)
			sent, want = append(sent, e.sent), append(want, e.want)
		}
		return genValue{arrayValue(sent...), arrayValue(want...)}
	case kindMap:
		var keys, vals []genValue
		for range g.r.IntN(4) {
			k := g.value(t.key)
			if !slices.ContainsFunc(keys, func(e genValue) bool { return compareKeys(t.key.kind, e.want, k.want) == 0 }) {
				keys, vals = append(keys, k), append(vals, g.value(t.value))
			}
		}
		var sent []*osmiav1.Value
		for i := range keys {
			sent = append(sent, keys[i].sent, vals[i].sent)
		}
		// The server returns the entries in the order of the keys.
		order := make([]int, len(keys))
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(i, j int) int { return compareKeys(t.key.kind, keys[i].want, keys[j].want) })
		var want []*osmiav1.Value
		for _, i := range order {
			want = append(want, keys[i].want, vals[i].want)
		}
		return genValue{mapValue(sent...), mapValue(want...)}
	case kindStruct:
		sent, want := make([]*osmiav1.Value, len(t.fields)), make([]*osmiav1.Value, len(t.fields))
		for i, f := range t.fields {
			v := g.value(f)
			sent[i], want[i] = v.sent, v.want
		}
		return genValue{structValue(sent...), structValue(want...)}
	}
	panic(fmt.Sprintf("no value of the kind %d", t.kind))
}

// decimal returns a value of the DECIMAL type t from g: all nines, the
// smallest step, or digits from g. The server returns it with the digits
// of the scale of t. The sent text has other forms of the same value: a
// sign +, zeros at the start, zeros at the end, and -0.
func (g *generator) decimal(t *sqlType, edge bool) genValue {
	intDigits, fracDigits := g.r.IntN(t.precision-t.scale+1), g.r.IntN(t.scale+1)
	nines := edge && g.r.IntN(2) == 0
	if nines {
		intDigits, fracDigits = t.precision-t.scale, t.scale
	}
	digit := func() byte {
		if nines {
			return '9'
		}
		return byte('0' + g.r.IntN(10))
	}
	intPart, frac := make([]byte, intDigits), make([]byte, t.scale)
	for i := range intPart {
		intPart[i] = digit()
	}
	for i := range frac {
		frac[i] = '0'
		if i < fracDigits {
			frac[i] = digit()
		}
	}
	if edge && !nines && t.scale > 0 {
		// The smallest step of the scale.
		intPart = nil
		for i := range frac {
			frac[i] = '0'
		}
		frac[len(frac)-1] = '1'
	}
	negative := g.r.IntN(2) == 0
	// The text that the server returns: no zero at the start but one before
	// the point, the digits of the scale, and - only for a value below 0.
	whole := strings.TrimLeft(string(intPart), "0")
	if whole == "" {
		whole = "0"
	}
	want := whole
	if t.scale > 0 {
		want += "." + string(frac)
	}
	zero := strings.Trim(want, "0.") == ""
	if negative && !zero {
		want = "-" + want
	}
	// The sent text keeps at most 38 digits, the limit of the digits of a
	// DECIMAL text.
	sent := whole
	if room := 38 - len(whole) - t.scale; room > 0 && g.r.IntN(3) == 0 {
		sent = strings.Repeat("0", 1+g.r.IntN(min(room, 3))) + sent
	}
	fracSent := strings.TrimRight(string(frac), "0")
	if g.r.IntN(2) == 0 {
		fracSent = string(frac)
		if room := 38 - len(sent) - len(frac); room > 0 && g.r.IntN(2) == 0 {
			fracSent += strings.Repeat("0", 1+g.r.IntN(min(room, 2)))
		}
	}
	if fracSent != "" {
		sent += "." + fracSent
	}
	switch {
	case negative:
		sent = "-" + sent
	case g.r.IntN(4) == 0:
		sent = "+" + sent
	}
	return genValue{decimalValue(sent), decimalValue(want)}
}

// timestamp returns a value of the TIMESTAMP type t from g: an end of the
// range, a change of the offset of the zone of t or the microsecond before
// it, or an instant from g. The sent value can have nanoseconds, which the
// server cuts to microseconds.
func (g *generator) timestamp(t *sqlType, edge bool) genValue {
	us := minTimestamp + g.r.Int64N(maxTimestamp-minTimestamp+1)
	if edge {
		changes, err := zoneChanges()
		if err != nil {
			panic(err)
		}
		if cs := changes[t.zone]; len(cs) > 0 && g.r.IntN(2) == 0 {
			us = cs[g.r.IntN(len(cs))]*1e6 - int64(g.r.IntN(2))
		} else {
			us = []int64{minTimestamp, maxTimestamp, 0, -1}[g.r.IntN(4)]
		}
	}
	sec, us6 := floorDiv(us, 1e6), floorMod(us, 1e6)
	nanos := int32(us6) * 1000
	sentNanos := nanos
	if g.r.IntN(2) == 0 {
		sentNanos += int32(g.r.IntN(1000))
	}
	return genValue{timestampValue(sec, sentNanos), timestampValue(sec, nanos)}
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b < 0 {
		q--
	}
	return q
}

func floorMod(a, b int64) int64 { return a - floorDiv(a, b)*b }

// textPieces are pieces of the STRING values: the bytes 00 and 01, which
// the encoding of a key treats apart, quotes and backslashes, control
// characters, and characters of two, three, and four bytes.
var textPieces = []string{"", "\x00", "\x01", "a", "a\x00", "ab", "Z", "'", "\"", "\\", "\n", "\t", "\x1f", " ", "é", "ÿ", "あ", "￿", "😀", "\U0010ffff"}

// text returns a STRING value from g.
func (g *generator) text() string {
	var b strings.Builder
	for range g.r.IntN(4) {
		b.WriteString(textPieces[g.r.IntN(len(textPieces))])
	}
	return b.String()
}

// compareKeys compares a and b, values of the kind k with an order, as the
// server returns them, in the order of the specification. It returns a
// negative number when a is before b, and 0 when they are equal.
func compareKeys(k kind, a, b *osmiav1.Value) int {
	// The other kinds have no order.
	//exhaustive:ignore
	switch k {
	case kindBool:
		return cmp.Compare(b2i(a.GetBoolValue()), b2i(b.GetBoolValue()))
	case kindInt64:
		return cmp.Compare(a.GetInt64Value(), b.GetInt64Value())
	case kindUint64:
		return cmp.Compare(a.GetUint64Value(), b.GetUint64Value())
	case kindDecimal:
		// math/big is the independent reference of the decimal numbers.
		x, okx := new(big.Rat).SetString(a.GetDecimalValue())
		y, oky := new(big.Rat).SetString(b.GetDecimalValue())
		if !okx || !oky {
			panic(fmt.Sprintf("the DECIMAL texts %q and %q", a.GetDecimalValue(), b.GetDecimalValue()))
		}
		return x.Cmp(y)
	case kindFloat64:
		return cmp.Compare(a.GetFloat64Value(), b.GetFloat64Value())
	case kindString:
		return strings.Compare(a.GetStringValue(), b.GetStringValue())
	case kindBytes:
		return bytes.Compare(a.GetBytesValue(), b.GetBytesValue())
	case kindUUID:
		// The lowercase standard form has the bytes in their order, each in
		// two hexadecimal digits.
		return strings.Compare(a.GetUuidValue(), b.GetUuidValue())
	case kindTimestamp:
		x, y := a.GetTimestampValue(), b.GetTimestampValue()
		return cmp.Or(cmp.Compare(x.GetSeconds(), y.GetSeconds()), cmp.Compare(x.GetNanos(), y.GetNanos()))
	case kindDate:
		x, y := a.GetDateValue(), b.GetDateValue()
		return cmp.Or(cmp.Compare(x.GetYear(), y.GetYear()), cmp.Compare(x.GetMonth(), y.GetMonth()), cmp.Compare(x.GetDay(), y.GetDay()))
	case kindInterval:
		// The seconds and the nanos of a Duration have the same sign.
		x, y := a.GetIntervalValue(), b.GetIntervalValue()
		return cmp.Or(cmp.Compare(x.GetSeconds(), y.GetSeconds()), cmp.Compare(x.GetNanos(), y.GetNanos()))
	}
	panic(fmt.Sprintf("the kind %s has no order", kinds[k].name))
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// jsonNode is a JSON value.
type jsonNode struct {
	// kind is 'n' for null, true, false, and a number, 's' for a string,
	// '[' for an array, and '{' for an object.
	kind byte
	// text is the literal of null, true, false, or the number, as the
	// document writes it, or the content of the string.
	text string
	// elems are the elements of an array, or the values of the members of
	// an object.
	elems []jsonNode
	// keys are the keys of the members of an object.
	keys []string
}

// jsonNumbers are numbers of JSON, as a document can write them. The type
// JSON keeps each as it is written.
var jsonNumbers = []string{"0", "-0", "1", "-1", "1.10", "0.5", "-0.0", "1.0", "1E2", "-2.5e+3", "1e-7", "1e400", "5e-324", "123456789012345678901234567890"}

// json returns a JSON value from g with at most depth levels of arrays and
// objects.
func (g *generator) json(depth int) jsonNode {
	switch n := g.r.IntN(10); {
	case depth > 0 && n < 2:
		node := jsonNode{kind: '['}
		for range g.r.IntN(4) {
			node.elems = append(node.elems, g.json(depth-1))
		}
		return node
	case depth > 0 && n < 4:
		node := jsonNode{kind: '{'}
		for range g.r.IntN(4) {
			if k := g.text(); !slices.Contains(node.keys, k) {
				node.keys = append(node.keys, k)
				node.elems = append(node.elems, g.json(depth-1))
			}
		}
		return node
	case n < 6:
		return jsonNode{kind: 's', text: g.text()}
	case n < 8:
		return jsonNode{kind: 'n', text: jsonNumbers[g.r.IntN(len(jsonNumbers))]}
	}
	return jsonNode{kind: 'n', text: []string{"null", "true", "false"}[g.r.IntN(3)]}
}

// form returns the text form of the JSON value: no whitespace, the keys in
// the order of their UTF-8 bytes, each number as it is written, and only
// the escapes of '"', '\', and the control characters.
func (n jsonNode) form() string { return string(n.appendForm(nil)) }

func (n jsonNode) appendForm(b []byte) []byte {
	switch n.kind {
	case 's':
		return appendJSONString(b, n.text)
	case '[':
		b = append(b, '[')
		for i, e := range n.elems {
			if i > 0 {
				b = append(b, ',')
			}
			b = e.appendForm(b)
		}
		return append(b, ']')
	case '{':
		order := make([]int, len(n.keys))
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(i, j int) int { return strings.Compare(n.keys[i], n.keys[j]) })
		b = append(b, '{')
		for i, m := range order {
			if i > 0 {
				b = append(b, ',')
			}
			b = appendJSONString(b, n.keys[m])
			b = append(b, ':')
			b = n.elems[m].appendForm(b)
		}
		return append(b, '}')
	}
	return append(b, n.text...)
}

// appendJSONString appends s as a string of JSON in the text form.
func appendJSONString(b []byte, s string) []byte {
	b = append(b, '"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"' || c == '\\':
			b = append(b, '\\', c)
		case c == '\b':
			b = append(b, `\b`...)
		case c == '\t':
			b = append(b, `\t`...)
		case c == '\n':
			b = append(b, `\n`...)
		case c == '\f':
			b = append(b, `\f`...)
		case c == '\r':
			b = append(b, `\r`...)
		case c < 0x20:
			b = fmt.Appendf(b, `\u%04x`, c)
		default:
			b = append(b, c)
		}
	}
	return append(b, '"')
}

// written returns a text of the JSON value in another form from g: with
// whitespace, the members of objects in the order of g, and escapes of any
// character, in uppercase and in lowercase.
func (n jsonNode) written(g *generator) string { return string(n.appendWritten(nil, g)) }

// jsonSpaces are runs of the whitespace of JSON.
var jsonSpaces = []string{"", "", " ", "\n", "\t ", "\r\n  "}

func (n jsonNode) appendWritten(b []byte, g *generator) []byte {
	space := func(b []byte) []byte { return append(b, jsonSpaces[g.r.IntN(len(jsonSpaces))]...) }
	b = space(b)
	switch n.kind {
	case 's':
		b = appendWrittenString(b, n.text, g)
	case '[':
		b = append(b, '[')
		for i, e := range n.elems {
			if i > 0 {
				b = append(b, ',')
			}
			b = e.appendWritten(b, g)
		}
		b = append(space(b), ']')
	case '{':
		b = append(b, '{')
		for i, k := range n.keys {
			if i > 0 {
				b = append(b, ',')
			}
			b = appendWrittenString(space(b), k, g)
			b = append(space(b), ':')
			b = n.elems[i].appendWritten(b, g)
		}
		b = append(space(b), '}')
	default:
		b = append(b, n.text...)
	}
	return space(b)
}

// appendWrittenString appends s as a string of JSON, with some of its
// characters escaped as g chooses.
func appendWrittenString(b []byte, s string, g *generator) []byte {
	b = append(b, '"')
	for _, r := range s {
		switch {
		case g.r.IntN(3) == 0:
			hexDigits := "%04x"
			if g.r.IntN(2) == 0 {
				hexDigits = "%04X"
			}
			if r > 0xffff {
				hi, lo := 0xd800+(r-0x10000)>>10, 0xdc00+(r-0x10000)&0x3ff
				b = fmt.Appendf(b, `\u`+hexDigits+`\u`+hexDigits, hi, lo)
			} else {
				b = fmt.Appendf(b, `\u`+hexDigits, r)
			}
		case r == '/' && g.r.IntN(2) == 0:
			b = append(b, `\/`...)
		case r == '"' || r == '\\' || r < 0x20:
			esc := appendJSONString(nil, string(r))
			b = append(b, esc[1:len(esc)-1]...)
		default:
			b = utf8.AppendRune(b, r)
		}
	}
	return append(b, '"')
}
