// Package rangegen generates relational multi-index schemas, gapped seed data,
// adversarial tenant clusters, statements, uncommitted transaction overlays,
// boundary-mutation probes, and an independent dual oracle (SoundnessOracle +
// PrecisionOracle) verifying the duality between EXPLAIN contracts, physical
// read-sets, and serializable minimal OCC conflict boundaries.
//
// It shares no implementation code with the server. Besides the Go
// standard library, it imports only the packages that tools/archcheck allows
// test/rangegen: internal/format/keyspace/bitmap, internal/gen/defs/sqltypes,
// internal/testkit/choice, internal/testkit/testport, the passive SQL
// definitions (syntax, catalog, types), test/harness/history, and
// test/harness/sqlmodel. It delegates 3-valued predicate evaluation to
// pre-bound sqlmodel expression trees.
//
// Each generated scenario draws every random choice, of its statement and
// then of its probes, from one choice.Source. A test that finds a scenario
// and a probe that disagree with the node shrinks the recorded choices with
// choice.Shrink to the smallest statement and probe that still disagree.
// Lists, such as the terms of a WHERE, the values of an IN, and the
// branches of ORDER BY SWITCH, come from Repeat, so that the shrinker can
// drop one part and keep the others.
package rangegen

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The types of the generated columns are four types of the list of the
// types of SQL: INT64, STRING, sqltypes.Decimal for DECIMAL(4, 1), and
// sqltypes.Array for Array(STRING), which is not Nullable. A Value of
// DECIMAL holds hundredths, so that a constant can carry a second digit
// after the point (an out-of-scale probe).

// keyTypes are the types that a key and an index of a generated table can
// have, in the order in which NewCluster rotates them.
var keyTypes = [...]sqltypes.Type{sqltypes.Int64, sqltypes.String, sqltypes.Decimal}

// keyTypeOf returns the type of keyTypes that the number n chooses.
func keyTypeOf(n uint64) sqltypes.Type { return keyTypes[n%uint64(len(keyTypes))] }

// TypeName returns the SQL type name of a generated column of the type k.
func TypeName(k sqltypes.Type) string {
	name := func(n string) func() string { return func() string { return n } }
	none := func() string { panic("rangegen: no generated column has the type " + k.Name()) }
	return k.Match(sqltypes.Cases[func() string]{
		Bool:      none,
		Int64:     name("INT64"),
		Uint64:    none,
		Decimal:   name("DECIMAL(4, 1)"),
		Float64:   none,
		String:    name("STRING"),
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array:     name("Array(STRING)"),
		Struct:    none,
		Map:       none,
	})()
}

// Value is a column value or SQL NULL. For Decimal, Int holds hundredths
// (scale 2) so out-of-scale constants like 0.55 (Int=55) can be represented
// alongside column values of DECIMAL(4, 1) (multiples of 10).
type Value struct {
	Kind  sqltypes.Type
	Null  bool
	Int   int64
	Str   string
	Elems []string
}

// IntVal constructs a non-null Int64 Value.
func IntVal(n int64) Value { return Value{Kind: sqltypes.Int64, Int: n} }

// StrVal constructs a non-null String Value.
func StrVal(s string) Value { return Value{Kind: sqltypes.String, Str: s} }

// DecVal constructs a non-null Decimal Value from hundredths (e.g. 150 = 1.5).
func DecVal(hundredths int64) Value { return Value{Kind: sqltypes.Decimal, Int: hundredths} }

// NullVal constructs a typed SQL NULL Value.
func NullVal(k sqltypes.Type) Value { return Value{Kind: k, Null: true} }

// ArrVal constructs a non-null StringArray Value.
func ArrVal(elems ...string) Value {
	return Value{Kind: sqltypes.Array, Elems: slices.Clone(elems)}
}

func formatIntSQL(v Value) string { return strconv.FormatInt(v.Int, 10) }

var valueSQLFormatters = sqltypes.NewTable(sqltypes.Cases[func(Value) string]{
	String: func(v Value) string {
		return "'" + strings.ReplaceAll(v.Str, "'", "''") + "'"
	},
	Decimal: func(v Value) string {
		return v.Text()
	},
	Array: func(v Value) string {
		if len(v.Elems) == 0 {
			return "CAST(ARRAY[] AS Array(STRING))"
		}
		parts := make([]string, len(v.Elems))
		for i, s := range v.Elems {
			parts[i] = "'" + strings.ReplaceAll(s, "'", "''") + "'"
		}
		return "ARRAY[" + strings.Join(parts, ", ") + "]"
	},
	Bool:      formatIntSQL,
	Int64:     formatIntSQL,
	Uint64:    formatIntSQL,
	Float64:   formatIntSQL,
	Bytes:     formatIntSQL,
	Uuid:      formatIntSQL,
	Timestamp: formatIntSQL,
	Date:      formatIntSQL,
	Interval:  formatIntSQL,
	Json:      formatIntSQL,
	Struct:    formatIntSQL,
	Map:       formatIntSQL,
})

// SQL formats v as a SQL literal.
func (v Value) SQL() string {
	if v.Null {
		return "NULL"
	}
	return valueSQLFormatters.Get(v.Kind)(v)
}

// Text formats a Decimal value with one digit after the decimal point, or two
// when the hundredths digit is non-zero.
func (v Value) Text() string {
	n, sign := v.Int, ""
	if n < 0 {
		n, sign = -n, "-"
	}
	if n%10 == 0 {
		return fmt.Sprintf("%s%d.%d", sign, n/100, (n%100)/10)
	}
	return fmt.Sprintf("%s%d.%02d", sign, n/100, n%100)
}

func mustOrder(c int, err error) int {
	if err != nil {
		panic(fmt.Sprintf("rangegen: compare values: %v", err))
	}
	return c
}

// Compare compares two non-null scalar values of the same Kind using
// sqlmodel's canonical value order.
func Compare(a, b Value) int {
	return mustOrder(sqlmodel.CompareValues(a.toHistory(), b.toHistory()))
}

// CompareNullable orders two values of the same Kind with NULL ordered
// according to nullsFirst and non-nulls ordered ascending (or descending when
// desc is true), delegating to sqlmodel.SortOrder. Non-null values must have
// a generated scalar Kind (INT64, STRING, or DECIMAL).
func CompareNullable(a, b Value, desc, nullsFirst bool) int {
	return mustOrder(sqlmodel.SortOrder(a.toHistory(), b.toHistory(), desc, nullsFirst))
}

// Equal reports whether a and b represent the same value (treating two NULLs
// as equal for state comparison and change detection), delegating to
// sqlmodel.SameStoredValue.
func (a Value) Equal(b Value) bool {
	if a.Null || b.Null {
		return a.Null == b.Null
	}
	if a.Kind != b.Kind {
		return false
	}
	return sqlmodel.SameStoredValue(a.toHistory(), b.toHistory())
}

// KeyHolds reports whether a DECIMAL(4, 1) (or other scalar) column key can
// store v exactly. Out-of-scale decimals (hundredths % 10 != 0) or values
// outside [-999.9, 999.9] cannot be stored in a DECIMAL(4, 1) key.
func KeyHolds(v Value) bool {
	if v.Null {
		return true
	}
	if v.Kind != sqltypes.Decimal {
		return true
	}
	if v.Int%10 != 0 {
		return false
	}
	return v.Int >= -99990 && v.Int <= 99990
}

// NormalizeDecimalBound adjusts a Decimal bound v to the closest DECIMAL(4, 1)
// value inside the bound, matching OsmiaDB's keyBound rounding rule.
// ok=false means the bound imposes no restriction; past=true means the bound
// is unsatisfiable by any DECIMAL(4, 1) column value.
func NormalizeDecimalBound(v Value, upper, inclusive bool) (out Value, outIncl, ok, past bool) {
	if v.Kind != sqltypes.Decimal || KeyHolds(v) {
		return v, inclusive, true, false
	}
	// Nearest multiple of 10 in hundredths inside the bound.
	var r int64
	if !upper {
		// Lower bound: smallest multiple of 10 >= v.Int (strictly > since v.Int%10 != 0).
		if v.Int >= 0 {
			r = ((v.Int + 9) / 10) * 10
		} else {
			r = (v.Int / 10) * 10
		}
	} else {
		// Upper bound: largest multiple of 10 <= v.Int.
		if v.Int >= 0 {
			r = (v.Int / 10) * 10
		} else {
			r = ((v.Int - 9) / 10) * 10
		}
	}
	if r < -99990 {
		if upper {
			return Value{}, false, false, true
		}
		return Value{}, false, false, false
	}
	if r > 99990 {
		if !upper {
			return Value{}, false, false, true
		}
		return Value{}, false, false, false
	}
	return DecVal(r), true, true, false
}

// DistinctElems returns sorted deduplicated elements of a StringArray Value.
func DistinctElems(v Value) []string {
	if len(v.Elems) == 0 {
		return nil
	}
	out := slices.Clone(v.Elems)
	slices.Sort(out)
	return slices.Compact(out)
}

// ChangedArrayElems returns the symmetric difference (sorted distinct elements
// present in exactly one of old and next).
func ChangedArrayElems(old, next Value) []string {
	a, b := DistinctElems(old), DistinctElems(next)
	var out []string
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch strings.Compare(a[i], b[j]) {
		case 0:
			i++
			j++
		case -1:
			out = append(out, a[i])
			i++
		default:
			out = append(out, b[j])
			j++
		}
	}
	out = append(out, a[i:]...)
	out = append(out, b[j:]...)
	return out
}

// Gapped seed domains leave wide room between every consecutive pair of seed
// values so boundary probes can always synthesize valid keys 1 step before
// start, strictly inside a window, at lookahead/cutoff, and 1 step past stop.
// A type that no key has has no values.
var (
	SeedDomains = sqltypes.NewTable(sqltypes.Cases[[]Value]{
		Bool:      nil,
		Int64:     []Value{IntVal(-10), IntVal(0), IntVal(10), IntVal(20), IntVal(30)},
		Uint64:    nil,
		Decimal:   []Value{DecVal(-100), DecVal(0), DecVal(100), DecVal(200), DecVal(300)},
		Float64:   nil,
		String:    []Value{StrVal("b0"), StrVal("d0"), StrVal("f0"), StrVal("h0")},
		Bytes:     nil,
		Uuid:      nil,
		Timestamp: nil,
		Date:      nil,
		Interval:  nil,
		Json:      nil,
		Array:     nil,
		Struct:    nil,
		Map:       nil,
	})
	ProbeConstants = sqltypes.NewTable(sqltypes.Cases[[]Value]{
		Bool:      nil,
		Int64:     []Value{IntVal(-15), IntVal(-5), IntVal(5), IntVal(15), IntVal(25), IntVal(35)},
		Uint64:    nil,
		Decimal:   []Value{DecVal(-150), DecVal(-15), DecVal(5), DecVal(55), DecVal(105), DecVal(205), DecVal(350)},
		Float64:   nil,
		String:    []Value{StrVal("a0"), StrVal("c0"), StrVal("e0"), StrVal("g0"), StrVal("i0")},
		Bytes:     nil,
		Uuid:      nil,
		Timestamp: nil,
		Date:      nil,
		Interval:  nil,
		Json:      nil,
		Array:     nil,
		Struct:    nil,
		Map:       nil,
	})
	TagDomain    = []string{"p", "q", "r"}
	TagConstants = []string{"p", "q", "r", "s"}
)

// PrevValue returns a valid column value strictly smaller than v by one dense
// step (Int64: -1, String: preceding 2-char ASCII token, Decimal(4,1): -0.1).
func PrevValue(v Value) Value {
	same := func() Value { return v }
	return v.Kind.Match(sqltypes.Cases[func() Value]{
		Bool: same,
		Int64: func() Value {
			return IntVal(v.Int - 1)
		},
		Uint64: same,
		Decimal: func() Value {
			return DecVal(v.Int - 10)
		},
		Float64: same,
		String: func() Value {
			if len(v.Str) == 0 {
				return StrVal("a0")
			}
			bs := []byte(v.Str)
			last := len(bs) - 1
			if bs[last] > '0' {
				bs[last]--
				return StrVal(string(bs))
			}
			if last > 0 && bs[last-1] > 'a' {
				bs[last-1]--
				bs[last] = '9'
				return StrVal(string(bs))
			}
			return StrVal("a0")
		},
		Bytes:     same,
		Uuid:      same,
		Timestamp: same,
		Date:      same,
		Interval:  same,
		Json:      same,
		Array:     same,
		Struct:    same,
		Map:       same,
	})()
}

// NextValue returns a valid column value strictly larger than v by one dense
// step (Int64: +1, String: following 2-char ASCII token, Decimal(4,1): +0.1).
func NextValue(v Value) Value {
	same := func() Value { return v }
	return v.Kind.Match(sqltypes.Cases[func() Value]{
		Bool: same,
		Int64: func() Value {
			return IntVal(v.Int + 1)
		},
		Uint64: same,
		Decimal: func() Value {
			return DecVal(v.Int + 10)
		},
		Float64: same,
		String: func() Value {
			if len(v.Str) == 0 {
				return StrVal("a1")
			}
			bs := []byte(v.Str)
			last := len(bs) - 1
			if bs[last] < '9' {
				bs[last]++
				return StrVal(string(bs))
			}
			if last > 0 && bs[last-1] < 'z' {
				bs[last-1]++
				bs[last] = '0'
				return StrVal(string(bs))
			}
			return StrVal(v.Str + "1")
		},
		Bytes:     same,
		Uuid:      same,
		Timestamp: same,
		Date:      same,
		Interval:  same,
		Json:      same,
		Array:     same,
		Struct:    same,
		Map:       same,
	})()
}

// MidValue returns a valid column value strictly between lo and hi when one
// exists, or (zero, false) when none exists.
func MidValue(lo, hi Value) (Value, bool) {
	if Compare(lo, hi) >= 0 {
		return Value{}, false
	}
	none := func() (Value, bool) { return Value{}, false }
	return lo.Kind.Match(sqltypes.Cases[func() (Value, bool)]{
		Bool: none,
		Int64: func() (Value, bool) {
			if hi.Int-lo.Int >= 2 {
				return IntVal(lo.Int + (hi.Int-lo.Int)/2), true
			}
			return Value{}, false
		},
		Uint64: none,
		Decimal: func() (Value, bool) {
			if hi.Int-lo.Int >= 20 {
				mid := ((lo.Int + hi.Int) / 20) * 10
				if mid <= lo.Int {
					mid = lo.Int + 10
				}
				if mid < hi.Int {
					return DecVal(mid), true
				}
			}
			return Value{}, false
		},
		Float64: none,
		String: func() (Value, bool) {
			cand := NextValue(lo)
			if Compare(cand, hi) < 0 {
				return cand, true
			}
			cand2 := StrVal(lo.Str + "5")
			if Compare(lo, cand2) < 0 && Compare(cand2, hi) < 0 {
				return cand2, true
			}
			return Value{}, false
		},
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array:     none,
		Struct:    none,
		Map:       none,
	})()
}

// OutOfDomainValue returns a valid column value strictly outside all values in
// SeedDomains.Get(k) (larger than the max seed value).
func OutOfDomainValue(k sqltypes.Type, offset int) Value {
	array := func() Value { return ArrVal("s") }
	return k.Match(sqltypes.Cases[func() Value]{
		Bool: array,
		Int64: func() Value {
			return IntVal(100 + int64(offset)*10)
		},
		Uint64: array,
		Decimal: func() Value {
			return DecVal(500 + int64(offset)*100)
		},
		Float64: array,
		String: func() Value {
			return StrVal(fmt.Sprintf("w%d", offset))
		},
		Bytes:     array,
		Uuid:      array,
		Timestamp: array,
		Date:      array,
		Interval:  array,
		Json:      array,
		Array:     array,
		Struct:    array,
		Map:       array,
	})()
}

// randomTagArray picks an Array(STRING) value from alphabet.
func randomTagArray(r *rand.Rand, alphabet []string) Value {
	if r.IntN(4) == 0 {
		return Value{Kind: sqltypes.Array}
	}
	n := 1 + r.IntN(3)
	elems := make([]string, n)
	for i := range n {
		elems[i] = alphabet[r.IntN(len(alphabet))]
	}
	return Value{Kind: sqltypes.Array, Elems: elems}
}

// TenantBucketCount is the number of virtual tenant buckets (10-bit SHA-256).
const TenantBucketCount = 1024

// TenantBucket computes the deterministic 10-bit virtual bucket of the
// tenant ID tenantID of the tenant type typeID: the low 10 bits of the first
// two big-endian bytes of SHA-256 of the 8-byte big-endian typeID followed by
// tenantID. It allocates nothing for a tenant ID of up to 1016 bytes.
func TenantBucket(typeID uint64, tenantID string) uint16 {
	var sum [sha256.Size]byte
	if 8+len(tenantID) <= 1024 {
		var buf [1024]byte
		binary.BigEndian.PutUint64(buf[:8], typeID)
		n := copy(buf[8:], tenantID)
		sum = sha256.Sum256(buf[:8+n])
	} else {
		sum = sha256.Sum256(append(binary.BigEndian.AppendUint64(nil, typeID), tenantID...))
	}
	return binary.BigEndian.Uint16(sum[:2]) & (TenantBucketCount - 1)
}

// TenantCluster holds a Target tenant together with 5 adversarial adjacent
// tenants in KV byte order ([2B bucket][tenant_id][0x00]):
//   - PrevBucket:          bucket B-1
//   - SameBucketPrev:      bucket B, lexicographically < Target
//   - SameBucketPrefixExt: bucket B, Target + non-empty suffix (catches missing 0x00 terminator)
//   - SameBucketNext:      bucket B, lexicographically > SameBucketPrefixExt
//   - NextBucket:          bucket B+1
type TenantCluster struct {
	Target              string
	Bucket              uint16
	PrevBucket          string
	SameBucketPrev      string
	SameBucketPrefixExt string
	SameBucketNext      string
	NextBucket          string
}

// NamedTenant pairs a neighbor role name with its tenant ID.
type NamedTenant struct {
	Role BoundaryRole
	ID   string
}

// Neighbors returns all 5 adversarial neighbor tenants in KV key order.
func (tc TenantCluster) Neighbors() []NamedTenant {
	return []NamedTenant{
		{Role: RoleTenantPrevBucket, ID: tc.PrevBucket},
		{Role: RoleTenantSameBucketPrev, ID: tc.SameBucketPrev},
		{Role: RoleTenantSameBucketPrefixExt, ID: tc.SameBucketPrefixExt},
		{Role: RoleTenantSameBucketNext, ID: tc.SameBucketNext},
		{Role: RoleTenantNextBucket, ID: tc.NextBucket},
	}
}

// All returns Target followed by all 5 adversarial neighbors.
func (tc TenantCluster) All() []string {
	return []string{
		tc.Target,
		tc.PrevBucket,
		tc.SameBucketPrev,
		tc.SameBucketPrefixExt,
		tc.SameBucketNext,
		tc.NextBucket,
	}
}

// SynthesizeTenantCluster deterministically synthesizes a Target tenant in
// bucket B (1 <= B <= 1022) and all 5 adversarial neighbors from SHA-256
// 10-bit bucket hashing, as tenants of the tenant type typeID.
func SynthesizeTenantCluster(seed, typeID uint64) TenantCluster {
	var target string
	var bucket uint16
	for i := uint64(0); ; i++ {
		cand := fmt.Sprintf("m%d_%d", seed, i)
		b := TenantBucket(typeID, cand)
		if b >= 1 && b <= TenantBucketCount-2 {
			target, bucket = cand, b
			break
		}
	}
	find := func(prefix string, want uint16, extra func(string) bool) string {
		for i := 0; ; i++ {
			cand := prefix + strconv.Itoa(i)
			if TenantBucket(typeID, cand) == want && (extra == nil || extra(cand)) {
				return cand
			}
		}
	}
	prefixExt := find(target+"_x", bucket, nil)
	return TenantCluster{
		Target:              target,
		Bucket:              bucket,
		PrevBucket:          find(fmt.Sprintf("pb%d_", seed), bucket-1, nil),
		SameBucketPrev:      find(fmt.Sprintf("a%d_", seed), bucket, func(s string) bool { return s < target }),
		SameBucketPrefixExt: prefixExt,
		SameBucketNext:      find(fmt.Sprintf("z%d_", seed), bucket, func(s string) bool { return s > prefixExt }),
		NextBucket:          find(fmt.Sprintf("nb%d_", seed), bucket+1, nil),
	}
}
