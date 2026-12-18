package keyenc_test

import (
	"bytes"
	"cmp"
	"encoding/hex"
	"math"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// part is the encoding of one kind of part: its Append and Decode functions,
// and the order of its values.
type part[T any] struct {
	name    string
	append  func([]byte, T) []byte
	decode  func([]byte) (T, []byte, error)
	compare func(a, b T) int
}

var (
	uintPart         = part[uint64]{"unsigned integer", keyenc.AppendUint, keyenc.DecodeUint, cmp.Compare[uint64]}
	int64Part        = part[int64]{"INT64", keyenc.AppendInt64, keyenc.DecodeInt64, cmp.Compare[int64]}
	boolPart         = part[bool]{"BOOL", keyenc.AppendBool, keyenc.DecodeBool, compareBool}
	stringPart       = part[string]{"string", keyenc.AppendString, keyenc.DecodeString, strings.Compare}
	tenantPart       = part[string]{"tenant ID", appendTenantID, keyenc.DecodeTenantID, strings.Compare}
	floatPart        = part[float64]{"FLOAT64", keyenc.AppendFloat64, keyenc.DecodeFloat64, cmp.Compare[float64]}
	int128Part       = part[int128]{"128-bit integer", appendInt128, decodeInt128Part, compareInt128}
	bytesPart        = part[[16]byte]{"16 bytes", keyenc.AppendBytes16, keyenc.DecodeBytes16, func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }}
	objectIDPart     = part[ids.ObjectID]{"object ID", keyenc.AppendID[ids.ObjectID], keyenc.DecodeObjectID, cmp.Compare[ids.ObjectID]}
	rowIDPart        = part[ids.RowID]{"row ID", keyenc.AppendID[ids.RowID], keyenc.DecodeRowID, cmp.Compare[ids.RowID]}
	chunkIDPart      = part[ids.ChunkID]{"chunk ID", keyenc.AppendID[ids.ChunkID], keyenc.DecodeChunkID, cmp.Compare[ids.ChunkID]}
	jobIDPart        = part[ids.JobID]{"job ID", keyenc.AppendID[ids.JobID], keyenc.DecodeJobID, cmp.Compare[ids.JobID]}
	indexIDPart      = part[ids.IndexID]{"index ID", keyenc.AppendID[ids.IndexID], keyenc.DecodeIndexID, cmp.Compare[ids.IndexID]}
	constraintIDPart = part[ids.ConstraintID]{"constraint ID", keyenc.AppendID[ids.ConstraintID], keyenc.DecodeConstraintID, cmp.Compare[ids.ConstraintID]}
	columnIDPart     = part[ids.ColumnID]{"column ID", keyenc.AppendID[ids.ColumnID], keyenc.DecodeColumnID, cmp.Compare[ids.ColumnID]}
	epochMicrosPart  = part[ids.EpochMicros]{"time", keyenc.AppendInt64Of[ids.EpochMicros], keyenc.DecodeEpochMicros, cmp.Compare[ids.EpochMicros]}
)

// int128 is a signed 128-bit integer: the upper 64 bits with the sign, and
// the lower 64 bits.
type int128 struct {
	hi int64
	lo uint64
}

func appendInt128(dst []byte, v int128) []byte { return keyenc.AppendInt128(dst, v.hi, v.lo) }

func decodeInt128Part(src []byte) (int128, []byte, error) {
	hi, lo, rest, err := keyenc.DecodeInt128(src)
	return int128{hi, lo}, rest, err
}

func compareInt128(a, b int128) int {
	if c := cmp.Compare(a.hi, b.hi); c != 0 {
		return c
	}
	return cmp.Compare(a.lo, b.lo)
}

func compareBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case b:
		return -1
	}
	return 1
}

// appendTenantID is keyenc.AppendTenantID for a tenant ID that it takes.
func appendTenantID(dst []byte, id string) []byte {
	b, err := keyenc.AppendTenantID(dst, id)
	if err != nil {
		panic(err)
	}
	return b
}

// check checks the rules of the encoding of p on each pair of values: the
// order of the encodings is the order of the values, no encoding begins the
// encoding of another value, and Decode returns the value and the bytes
// after its encoding.
func check[T comparable](t *testing.T, p part[T], values []T) {
	t.Helper()
	tail := []byte{0x00, 0x01, 0xff}
	for _, a := range values {
		ea := p.append([]byte{0xab}, a)[1:]
		got, rest, err := p.decode(append(append([]byte{}, ea...), tail...))
		if err != nil || got != a || !bytes.Equal(rest, tail) {
			t.Errorf("%s: Decode(encoding of %#v + %x) = %#v, %x, %v, want %#v, %x", p.name, a, tail, got, rest, err, a, tail)
		}
		for _, b := range values {
			eb := p.append(nil, b)
			if got, want := bytes.Compare(ea, eb), p.compare(a, b); got != want {
				t.Errorf("%s: the encodings of %#v and %#v compare as %d, and the values as %d", p.name, a, b, got, want)
			}
			if a != b && bytes.HasPrefix(eb, ea) {
				t.Errorf("%s: the encoding %x of %#v begins the encoding %x of %#v", p.name, ea, a, eb, b)
			}
		}
	}
}

// seed is the seed of the values that the tests choose, so that each run
// checks the same values.
const seed = 0x6b657973

func TestUnsignedIntegersKeepTheirOrderAndNoEncodingBeginsAnother(t *testing.T) {
	values := []uint64{0, 1, 0xf6, 0xf7, 0xf8, 0xfe, 0xff, 0x100, 0x101, 0xffff, 0x10000, 1<<56 - 1, 1 << 56, math.MaxUint64 - 1, math.MaxUint64}
	r := rand.New(rand.NewPCG(seed, 1))
	for range 200 {
		values = append(values, r.Uint64()>>r.IntN(64))
	}
	check(t, uintPart, values)
}

func TestIDsHaveTheEncodingOfTheirUnsignedIntegers(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 3))
	values := []uint64{0, 1, 0xf7, 0xf8, math.MaxUint32, math.MaxUint32 + 1, math.MaxUint64}
	for range 200 {
		values = append(values, r.Uint64()>>r.IntN(64))
	}
	for _, v := range values {
		want := keyenc.AppendUint(nil, v)
		if got := keyenc.AppendID(nil, v); !bytes.Equal(got, want) {
			t.Errorf("AppendID(uint64 %d) = %x, want %x", v, got, want)
		}
		if got, rest, err := keyenc.DecodeRowID(want); err != nil || uint64(got) != v || len(rest) != 0 {
			t.Errorf("DecodeRowID(%x) = %d, %x, %v; want %d", want, got, rest, err, v)
		}
		got, rest, err := keyenc.DecodeColumnID(want)
		switch {
		case v > math.MaxUint32 && err == nil:
			t.Errorf("DecodeColumnID(%x) = %d, want an error above the largest uint32", want, got)
		case v <= math.MaxUint32 && (err != nil || uint64(got) != v || len(rest) != 0):
			t.Errorf("DecodeColumnID(%x) = %d, %x, %v; want %d", want, got, rest, err, v)
		case v <= math.MaxUint32:
			if enc := keyenc.AppendID(nil, ids.ColumnID(v)); !bytes.Equal(enc, want) {
				t.Errorf("AppendID(ids.ColumnID %d) = %x, want %x", v, enc, want)
			}
		}
	}
	check(t, columnIDPart, []ids.ColumnID{0, 1, 0xf7, 0xf8, 0xffff, 0x10000, math.MaxUint32 - 1, math.MaxUint32})
}

func TestUnsignedIntegersUpToF7AreOneByte(t *testing.T) {
	for v := range uint64(0xf8) {
		if got := keyenc.AppendUint(nil, v); !bytes.Equal(got, []byte{byte(v)}) {
			t.Errorf("AppendUint(%d) = %x, want %02x", v, got, v)
		}
	}
	for v, want := range map[uint64]string{0xf8: "f8f8", 0xff: "f8ff", 0x100: "f90100", math.MaxUint64: "ffffffffffffffffff"} {
		if got := keyenc.AppendUint(nil, v); string(got) != string(mustHex(t, want)) {
			t.Errorf("AppendUint(%d) = %x, want %s", v, got, want)
		}
	}
}

func TestInt64ValuesKeepTheirOrderAndNoEncodingBeginsAnother(t *testing.T) {
	values := []int64{math.MinInt64, math.MinInt64 + 1, -256, -1, 0, 1, 255, 256, math.MaxInt64 - 1, math.MaxInt64}
	r := rand.New(rand.NewPCG(seed, 2))
	for range 200 {
		values = append(values, int64(r.Uint64())>>r.IntN(64))
	}
	check(t, int64Part, values)
}

func TestFloatValuesKeepTheirOrderAndNoEncodingBeginsAnother(t *testing.T) {
	values := []float64{math.Inf(-1), -math.MaxFloat64, -1.5, -1, -math.SmallestNonzeroFloat64, 0, math.SmallestNonzeroFloat64, 0.1, 1, 1e300, math.MaxFloat64, math.Inf(1)}
	r := rand.New(rand.NewPCG(seed, 4))
	for range 200 {
		f := math.Float64frombits(r.Uint64())
		if !math.IsNaN(f) && f != 0 {
			values = append(values, f)
		}
	}
	check(t, floatPart, values)
}

func TestInt128ValuesKeepTheirOrderAndNoEncodingBeginsAnother(t *testing.T) {
	values := []int128{{math.MinInt64, 0}, {-1, 0}, {-1, math.MaxUint64}, {0, 0}, {0, 1}, {0, math.MaxUint64}, {1, 0}, {math.MaxInt64, math.MaxUint64}}
	r := rand.New(rand.NewPCG(seed, 5))
	for range 200 {
		values = append(values, int128{int64(r.Uint64()) >> r.IntN(64), r.Uint64()})
	}
	check(t, int128Part, values)
}

func TestBytes16ValuesKeepTheirOrderAndNoEncodingBeginsAnother(t *testing.T) {
	values := [][16]byte{{}, {15: 1}, {0: 1}, {0: 0xff, 15: 0xff}}
	r := rand.New(rand.NewPCG(seed, 6))
	for range 200 {
		var b [16]byte
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		values = append(values, b)
	}
	check(t, bytesPart, values)
}

func TestBoolValuesKeepTheirOrderAndNoEncodingBeginsAnother(t *testing.T) {
	check(t, boolPart, []bool{false, true})
}

// someStrings returns every string of up to n bytes from alphabet, and more
// strings of random lengths from r.
func someStrings(r *rand.Rand, alphabet string, n int) []string {
	values := []string{""}
	for i := 0; i < len(values); i++ {
		if s := values[i]; len(s) < n {
			for j := range len(alphabet) {
				values = append(values, s+alphabet[j:j+1])
			}
		}
	}
	for range 100 {
		b := make([]byte, r.IntN(12))
		for i := range b {
			b[i] = alphabet[r.IntN(len(alphabet))]
		}
		values = append(values, string(b))
	}
	return values
}

func TestStringsKeepTheirOrderAndNoEncodingBeginsAnother(t *testing.T) {
	// The bytes 00, 01, and ff are the bytes of the escape and of the end of
	// the encoding.
	check(t, stringPart, someStrings(rand.New(rand.NewPCG(seed, 3)), "\x00\x01\xffa", 4))
}

func TestTenantIDsKeepTheirOrderAndNoEncodingBeginsAnother(t *testing.T) {
	check(t, tenantPart, someStrings(rand.New(rand.NewPCG(seed, 4)), ".-0:A_az", 3))
}

func TestAppendTenantIDRefusesTheEndMark(t *testing.T) {
	for _, id := range []string{"\x00", "a\x00", "\x00a", "a\x00b"} {
		if got, err := keyenc.AppendTenantID([]byte{1}, id); err == nil {
			t.Errorf("AppendTenantID(%q) = %x, want an error", id, got)
		}
	}
}

func TestPrefixEndIsTheFirstKeyAfterTheKeysOfThePrefix(t *testing.T) {
	for prefix, want := range map[string]string{"01": "02", "01ff": "02", "0102": "0103", "01fffe": "01ffff", "ff": "", "ffff": ""} {
		if got := keyenc.PrefixEnd(mustHex(t, prefix)); string(got) != string(mustHex(t, want)) {
			t.Errorf("PrefixEnd(%s) = %x, want %s", prefix, got, want)
		}
	}
	keys := someStrings(rand.New(rand.NewPCG(seed, 5)), "\x00\x01\xfe\xff", 4)
	for _, p := range keys {
		end := keyenc.PrefixEnd([]byte(p))
		for _, k := range keys {
			inRange := k >= p && (end == nil || k < string(end))
			if inRange != strings.HasPrefix(k, p) {
				t.Errorf("the key %x is in [%x, %x) = %v, and begins with %x = %v", k, p, end, inRange, p, !inRange)
			}
		}
	}
}

func TestDecodeRefusesBytesThatNoEncodingWrites(t *testing.T) {
	for _, c := range []struct {
		name   string
		decode func([]byte) error
		data   string
	}{
		{"an unsigned integer of no bytes", decodeUint, ""},
		{"an unsigned integer with too few bytes", decodeUint, "f901"},
		{"an unsigned integer of one byte up to f7 in two bytes", decodeUint, "f8f7"},
		{"an unsigned integer with a zero byte at the start", decodeUint, "f900ff"},
		{"an INT64 value of 7 bytes", decodeInt64, "80000000000000"},
		{"a BOOL value of no bytes", decodeBool, ""},
		{"a BOOL value of 02", decodeBool, "02"},
		{"a string with no end", decodeString, "6161"},
		{"a string that ends at 00", decodeString, "6100"},
		{"a string with 00 02", decodeString, "610002"},
		{"a string with 00 00", decodeString, "61000001"},
		{"a tenant ID with no end", decodeTenantID, "6161"},
		{"a FLOAT64 value of 7 bytes", decodeFloat64, "80000000000000"},
		{"a FLOAT64 value of NaN", decodeFloat64, "fff8000000000000"},
		{"a FLOAT64 value of -0.0", decodeFloat64, "7fffffffffffffff"},
		{"a 128-bit integer of 15 bytes", decodeInt128, "800000000000000000000000000000"},
		{"16 bytes of 15 bytes", decodeBytes16, "000000000000000000000000000000"},
		{"an index ID above the largest uint32", decodeIndexID, "fc0100000000"},
		{"an object ID with too few bytes", decodeObjectID, "f901"},
	} {
		if err := c.decode(mustHex(t, c.data)); err == nil {
			t.Errorf("%s: no error", c.name)
		}
	}
}

func decodeUint(b []byte) error     { _, _, err := keyenc.DecodeUint(b); return err }
func decodeInt64(b []byte) error    { _, _, err := keyenc.DecodeInt64(b); return err }
func decodeBool(b []byte) error     { _, _, err := keyenc.DecodeBool(b); return err }
func decodeString(b []byte) error   { _, _, err := keyenc.DecodeString(b); return err }
func decodeTenantID(b []byte) error { _, _, err := keyenc.DecodeTenantID(b); return err }
func decodeFloat64(b []byte) error  { _, _, err := keyenc.DecodeFloat64(b); return err }
func decodeInt128(b []byte) error   { _, _, _, err := keyenc.DecodeInt128(b); return err }
func decodeBytes16(b []byte) error  { _, _, err := keyenc.DecodeBytes16(b); return err }
func decodeIndexID(b []byte) error  { _, _, err := keyenc.DecodeIndexID(b); return err }
func decodeObjectID(b []byte) error { _, _, err := keyenc.DecodeObjectID(b); return err }

// FuzzDecode decodes the bytes as each kind of part. When a Decode function
// takes a value, the encoding of the value is the bytes that it read.
func FuzzDecode(f *testing.F) {
	for _, s := range []string{"", "00", "f7", "f8f8", "ffffffffffffffffff", "8000000000000000", "01", "610001", "6100ff0001", "612d00"} {
		f.Add(mustHexF(f, s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzPart(t, uintPart, data)
		fuzzPart(t, int64Part, data)
		fuzzPart(t, boolPart, data)
		fuzzPart(t, stringPart, data)
		fuzzPart(t, tenantPart, data)
		fuzzPart(t, floatPart, data)
		fuzzPart(t, int128Part, data)
		fuzzPart(t, bytesPart, data)
		fuzzPart(t, objectIDPart, data)
		fuzzPart(t, rowIDPart, data)
		fuzzPart(t, chunkIDPart, data)
		fuzzPart(t, jobIDPart, data)
		fuzzPart(t, indexIDPart, data)
		fuzzPart(t, constraintIDPart, data)
		fuzzPart(t, columnIDPart, data)
		fuzzPart(t, epochMicrosPart, data)
	})
}

func fuzzPart[T any](t *testing.T, p part[T], data []byte) {
	var v T
	var rest []byte
	var err error
	fuzzcheck.Alloc(t, len(data), func() {
		v, rest, err = p.decode(data)
	})
	if err != nil {
		return
	}
	read := data[:len(data)-len(rest)]
	fuzzcheck.SameBytes(t, p.name, read, p.append(nil, v))
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustHexF(f *testing.F, s string) []byte {
	f.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		f.Fatal(err)
	}
	return b
}
