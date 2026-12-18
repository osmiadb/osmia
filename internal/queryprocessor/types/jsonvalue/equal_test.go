package jsonvalue

import (
	"hash/maphash"
	"math/big"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
)

// mustParse returns the text form of the document text.
func mustParse(t *testing.T, text string) string {
	t.Helper()
	form, err := Parse(text)
	if err != nil {
		t.Fatalf("Parse(%q): %v", text, err)
	}
	return form.Text()
}

// = ignores the order of the keys, and compares numbers by their value and
// strings by their characters. Two equal documents write the same hash and
// append the same canonical bytes, and two documents that are not equal
// write different hashes and append different bytes.
func TestEqualComparesTheContent(t *testing.T) {
	seed := maphash.MakeSeed()
	hash := func(doc string) uint64 {
		var h maphash.Hash
		h.SetSeed(seed)
		WriteHash(&h, doc)
		return h.Sum64()
	}
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{`{"a":1,"b":2}`, `{"b":2,"a":1}`, true},
		{`{"a":1}`, `{ "a" : 1.0 }`, true},
		// The numbers of the type JSON.
		{`1`, `1.0`, true},
		{`1`, `1e0`, true},
		{`1`, `10e-1`, true},
		{`1`, `0.1E1`, true},
		{`1`, `100e-2`, true},
		{`1`, `0.00100e+3`, true},
		{`0`, `-0`, true},
		{`0`, `0.000`, true},
		{`0`, `0e999999999999999999999999`, true},
		{`-0.0e-5`, `0`, true},
		{`123.456`, `123456e-3`, true},
		{`-1.5`, `-15E-1`, true},
		{`"A"`, `"\u0041"`, true},
		{`"\ud83d\ude00"`, `"\uD83D\uDE00"`, true},
		{`[1,{"b":[2.0],"a":null}]`, `[1.00,{"a":null,"b":[2]}]`, true},
		{`{"a":{"c":1,"b":2},"d":[]}`, `{"d":[],"a":{"b":2,"c":1}}`, true},
		{`1`, `-1`, false},
		{`1`, `1.01`, false},
		{`1`, `10`, false},
		{`1`, `0.1`, false},
		{`1`, `"1"`, false},
		{`1`, `true`, false},
		{`[1,2]`, `[2,1]`, false},
		{`[1,2]`, `[1,2,3]`, false},
		{`[1]`, `[[1]]`, false},
		{`{"a":1}`, `{"a":1,"b":2}`, false},
		{`{"a":1}`, `{"b":1}`, false},
		{`{"a":"b"}`, `{"b":"a"}`, false},
		{`["a","b"]`, `{"a":"b"}`, false},
		{`{}`, `[]`, false},
		{`null`, `false`, false},
		{`true`, `false`, false},
		{`""`, `null`, false},
		{`"a"`, `"A"`, false},
		{`"a"`, `"a "`, false},
		{`{"a":[1,2]}`, `{"a":[1,2],"b":[]}`, false},
	} {
		a, b := mustParse(t, c.a), mustParse(t, c.b)
		if got := Equal(a, b); got != c.want {
			t.Errorf("Equal(%s, %s) = %t, want %t", a, b, got, c.want)
		}
		if got := Equal(b, a); got != c.want {
			t.Errorf("Equal(%s, %s) = %t, want %t", b, a, got, c.want)
		}
		if got := hash(a) == hash(b); got != c.want {
			t.Errorf("the hashes of %s and %s are equal: %t, want %t", a, b, got, c.want)
		}
		if got := string(AppendCanonical(nil, a)) == string(AppendCanonical(nil, b)); got != c.want {
			t.Errorf("the canonical bytes of %s and %s are equal: %t, want %t", a, b, got, c.want)
		}
	}
}

// Numbers with exponents of any size compare by their value. The work grows
// with the length of the numbers, and not with their exponents.
func TestEqualComparesNumbersWithLargeExponents(t *testing.T) {
	nines := strings.Repeat("9", 100000)
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{`1e1000000000`, `10e999999999`, true},
		{`1e1000000000`, `1e999999999`, false},
		{`1e1000000000`, `-1e1000000000`, false},
		{`1e10000000000000000000`, `0.1e10000000000000000001`, true},
		{`1e10000000000000000000`, `10e9999999999999999999`, true},
		{`1e10000000000000000000`, `1e9999999999999999999`, false},
		{`1e-10000000000000000000`, `0.1e-9999999999999999999`, true},
		{`1e-10000000000000000000`, `10e-10000000000000000001`, true},
		{`1e-10000000000000000000`, `1e-9999999999999999999`, false},
		{`1e100000000000000000000000000000`, `100e99999999999999999999999999998`, true},
		{`1e99999999999999999999999999999999999999`, `1e99999999999999999999999999999999999998`, false},
		{`10`, `1e+0000000000000000000000000000000000001`, true},
		{`0.1`, `1e-0000000000000000000000000000000000001`, true},
		{`1e9223372036854775807`, `10e9223372036854775806`, true},
		{`1e9223372036854775808`, `10e9223372036854775807`, true},
		{`-1e-9223372036854775809`, `-0.1e-9223372036854775808`, true},
		{`0e` + nines, `-0.0E-` + nines, true},
		{`1e1` + strings.Repeat("0", 100000), `10e` + nines, true},
		{`1e1` + strings.Repeat("0", 100000), `1e` + nines, false},
		// 10^-100000 × 10^(10^100000) is 10^(10^100000 - 100000).
		{`0.` + strings.Repeat("0", 99999) + `1e1` + strings.Repeat("0", 100000), `1e` + strings.Repeat("9", 99995) + `00000`, true},
		{`0.` + strings.Repeat("0", 99999) + `1e1` + strings.Repeat("0", 100000), `1e` + strings.Repeat("9", 99995) + `00001`, false},
	} {
		a, b := mustParse(t, c.a), mustParse(t, c.b)
		if got := Equal(a, b); got != c.want {
			t.Errorf("Equal(%.60s, %.60s) = %t, want %t", a, b, got, c.want)
		}
		if got := Equal(b, a); got != c.want {
			t.Errorf("Equal(%.60s, %.60s) = %t, want %t", b, a, got, c.want)
		}
	}
}

// Equal compares numbers as math/big.Rat does, for numbers written in many
// forms: with the decimal point in each place, with zeros after the last
// digit, and with each way to write the exponent.
func TestEqualComparesNumbersAsRationals(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 11))
	for range 20000 {
		neg := rng.IntN(2) == 0
		digits := strconv.FormatUint(rng.Uint64N(1_000_000)*uint64(pow10(rng.IntN(4))), 10)
		exp := rng.IntN(41) - 20
		a := writeNumber(rng, neg, digits, exp)
		switch rng.IntN(4) {
		case 0:
			neg = !neg
		case 1:
			exp += rng.IntN(3) - 1
		case 2:
			digits += strconv.Itoa(rng.IntN(10))
		}
		b := writeNumber(rng, neg, digits, exp)
		want := rat(t, a).Cmp(rat(t, b)) == 0
		if got := Equal(mustParse(t, a), mustParse(t, b)); got != want {
			t.Fatalf("Equal(%s, %s) = %t, want %t", a, b, got, want)
		}
	}
}

// pow10 returns 10^n.
func pow10(n int) int {
	p := 1
	for range n {
		p *= 10
	}
	return p
}

// writeNumber returns a number of JSON whose value is digits × 10^exp,
// negative when neg is true, in a form that rng picks.
func writeNumber(rng *rand.Rand, neg bool, digits string, exp int) string {
	zeros := rng.IntN(3)
	m := digits + strings.Repeat("0", zeros)
	exp -= zeros
	point := rng.IntN(len(m) + 3)
	if point >= len(m) {
		m = strings.Repeat("0", point-len(m)+1) + m
	}
	whole := strings.TrimLeft(m[:len(m)-point], "0")
	if whole == "" {
		whole = "0"
	}
	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	b.WriteString(whole)
	if point > 0 {
		b.WriteByte('.')
		b.WriteString(m[len(m)-point:])
	}
	if x := exp + point; x != 0 || rng.IntN(2) == 0 {
		b.WriteByte("eE"[rng.IntN(2)])
		switch {
		case x < 0:
			b.WriteByte('-')
		case rng.IntN(2) == 0:
			b.WriteByte('+')
		}
		b.WriteString(strings.Repeat("0", rng.IntN(3)))
		b.WriteString(strconv.Itoa(max(x, -x)))
	}
	return b.String()
}

// rat returns the value of the number s.
func rat(t *testing.T, s string) *big.Rat {
	t.Helper()
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		t.Fatalf("big.Rat does not read %q", s)
	}
	return r
}

// Equal compares two numbers as math/big.Rat does.
func FuzzEqualNumbers(f *testing.F) {
	for _, c := range [][2]string{{"1", "1.0"}, {"10e-1", "1e0"}, {"-0", "0e5"}, {"1.5", "15e-1"}, {"2", "1"}, {"1e400", "10e399"}} {
		f.Add(c[0], c[1])
	}
	f.Fuzz(func(t *testing.T, a, b string) {
		var forms [2]string
		for i, s := range []string{a, b} {
			doc, err := Parse(s)
			if err != nil {
				return
			}
			form := doc.Text()
			if form[0] != '-' && (form[0] < '0' || form[0] > '9') {
				return
			}
			// big.Rat holds 10^exponent in full: keep the exponents small.
			if e := strings.IndexAny(form, "eE"); e >= 0 && len(strings.TrimLeft(form[e+1:], "+-0")) > 4 {
				return
			}
			forms[i] = form
		}
		want := rat(t, forms[0]).Cmp(rat(t, forms[1])) == 0
		if got := Equal(forms[0], forms[1]); got != want {
			t.Fatalf("Equal(%s, %s) = %t, want %t", forms[0], forms[1], got, want)
		}
	})
}
