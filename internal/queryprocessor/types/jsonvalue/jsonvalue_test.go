package jsonvalue

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The text form has no whitespace, the keys in the order of their UTF-8
// bytes, each number as the document writes it, and only the escapes of '"',
// '\', and the control characters.
func TestParseReturnsTheTextForm(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		// The example of the type JSON.
		{`{ "b": 1.10, "a": "\u0041" }`, `{"a":"A","b":1.10}`},
		{" \t\n\r[ 1 , 2 ]\r\n\t ", `[1,2]`},
		{`{}`, `{}`},
		{`[]`, `[]`},
		{`{ "a" : { } , "b" : [ ] }`, `{"a":{},"b":[]}`},
		{`null`, `null`},
		{`true`, `true`},
		{`false`, `false`},
		{`""`, `""`},
		// Numbers.
		{`[1.10, 1E5, 1e+05, -0, 0.000, 1e-0005, -1.5E-3]`, `[1.10,1E5,1e+05,-0,0.000,1e-0005,-1.5E-3]`},
		{`123456789012345678901234567890.123456789012345678901234567890`, `123456789012345678901234567890.123456789012345678901234567890`},
		{`1e1000000000`, `1e1000000000`},
		// Keys in the order of their UTF-8 bytes: U+FF61 is before U+1F600,
		// although UTF-16 puts U+1F600 (D83D DE00) first.
		{`{"😀":1,"ｱ":2,"b":3,"aa":4,"a":5,"":6,"A":7}`, `{"":6,"A":7,"a":5,"aa":4,"b":3,"ｱ":2,"😀":1}`},
		{`{"\uD83D\uDE00":1,"\uff61":2}`, `{"｡":2,"😀":1}`},
		{`{"b":{"d":[{"f":1,"e":2}],"c":3},"a":[{"h":1,"g":2}]}`, `{"a":[{"g":2,"h":1}],"b":{"c":3,"d":[{"e":2,"f":1}]}}`},
		{`{"b":1,"a":2,"c":3}`, `{"a":2,"b":1,"c":3}`},
		// Escapes: '"', '\', and the control characters only. Five control
		// characters have a short escape, and the others \u00XX in
		// lowercase.
		{`"\"\\\/\b\f\n\r\t"`, `"\"\\/\b\f\n\r\t"`},
		{`"\u0000\u0001\u0007\u000B\u000e\u001F "`, `"\u0000\u0001\u0007\u000b\u000e\u001f "`},
		{`"\u0041\u00e9\u00E9\u2028\u2029\u007f\u0080\uFEFF\uD834\uDD1E"`, "\"Aéé\u2028\u2029\u007f\u0080\ufeff𝄞\""},
		{`"<>&'"`, `"<>&'"`},
		{"\"é\u2028\U0001F600\"", "\"é\u2028\U0001F600\""},
		// A key is written as a string.
		{`{"\u0041\n":1}`, `{"A\n":1}`},
	} {
		got, err := Parse(c.in)
		if err != nil || got.Text() != c.want {
			t.Errorf("Parse(%q) = %q, %v, want %q", c.in, got, err, c.want)
		}
	}
	// Every control character, by its escape and by a short escape.
	for c := range 0x20 {
		want := `"\u00` + strconv.FormatUint(uint64(c)>>4, 16) + strconv.FormatUint(uint64(c)&0xf, 16) + `"`
		switch c {
		case '\b':
			want = `"\b"`
		case '\t':
			want = `"\t"`
		case '\n':
			want = `"\n"`
		case '\f':
			want = `"\f"`
		case '\r':
			want = `"\r"`
		}
		in := `"\u` + strings.ToUpper(strconv.FormatUint(uint64(c)+0x10000, 16)[1:]) + `"`
		if got, err := Parse(in); err != nil || got.Text() != want {
			t.Errorf("Parse(%q) = %q, %v, want %q", in, got, err, want)
		}
	}
}

// A text form is a document whose text form is itself.
func TestATextFormIsItsOwnTextForm(t *testing.T) {
	for _, in := range []string{`{ "b": 1.10, "a": "\u0041" }`, `[{"b":"\u001f\n","a":[1e5,{"d":null,"c":true}]}]`, `"\ud83d\ude00\""`} {
		form, err := Parse(in)
		if err != nil {
			t.Fatalf("Parse(%q): %v", in, err)
		}
		if again, err := Parse(form.Text()); err != nil || again != form {
			t.Errorf("Parse(%q) = %q, %v, want the text form itself", form, again, err)
		}
	}
}

// Parse refuses a text that is not a document with INVALID_VALUE, and the
// message says why and where, without a part of the text.
func TestParseRefusesATextThatIsNotADocument(t *testing.T) {
	const of = "the parameter 1 of the statement 1"
	for _, c := range []struct{ in, problem string }{
		{"[\"secret\xff\"]", "has a byte that is not valid UTF-8 at the byte offset 8"},
		{"", "has no value"},
		{" \n\t", "has no value"},
		{`[1, {"secret": `, "ends before its value is complete"},
		{`"secret`, "ends before its value is complete"},
		{`[1, secret]`, "has a syntax error at the byte offset 4"},
		{`{"secret" 1}`, "has a syntax error at the byte offset 10"},
		{"[\"secret\x01\"]", "has a syntax error at the byte offset 8"},
		{"\ufeff{}", "has a syntax error at the byte offset 0"},
		{`{"secret": 1} {}`, "has text after its value, at the byte offset 14"},
		{`01`, "has text after its value, at the byte offset 1"},
		{`{"secret": 1, "b": {"secret": 2, "secret": 3}}`, "has the same key twice in one object, at the byte offset 33"},
		{`{"secret": 1, "\u0073ecret": 2}`, "has the same key twice in one object, at the byte offset 14"},
		{`["secret\ud800"]`, "has a surrogate that is not part of a surrogate pair, at the byte offset 8"},
		{`["secret\uDC00\uD800"]`, "has a surrogate that is not part of a surrogate pair, at the byte offset 8"},
		{`{"secret\ud800\u0041": 1}`, "has a surrogate that is not part of a surrogate pair, at the byte offset 8"},
		{`["\ud83d\ude00\ud83d"]`, "has a surrogate that is not part of a surrogate pair, at the byte offset 14"},
		{strings.Repeat(`{"secret":`, MaxDepth+1) + "1" + strings.Repeat("}", MaxDepth+1), "nests objects and arrays more than the limit of 100 levels, at the byte offset 1000"},
	} {
		got, err := Parse(c.in)
		if err == nil {
			t.Errorf("Parse(%q) = %q, want an error", c.in, got)
			continue
		}
		e := err.DBError(dberr.Sprintf(of))
		if want := of + " is not a valid JSON document: it " + c.problem; e.Reason() != reasons.InvalidValue || e.Error() != want {
			t.Errorf("Parse(%q) fails with %v %q, want INVALID_VALUE %q", c.in, e.Reason(), e.Error(), want)
		}
		if want := "the text is not a valid JSON document: it " + c.problem; err.Error() != want {
			t.Errorf("the error of Parse(%q) is %q, want %q", c.in, err.Error(), want)
		}
	}
}

// Objects and arrays nest up to MaxDepth levels. Values that are not objects
// or arrays add no level.
func TestADocumentNestsUpToTheLimit(t *testing.T) {
	arrays := func(n int) string { return strings.Repeat("[", n) + strings.Repeat("]", n) }
	nest := func(levels int) []string {
		var mixed, end strings.Builder
		for i := range levels {
			if i%2 == 0 {
				mixed.WriteString(`[1,`)
				end.WriteString(`]`)
			} else {
				mixed.WriteString(`{"a":`)
				end.WriteString(`}`)
			}
		}
		closing := []byte(end.String())
		slices.Reverse(closing)
		return []string{
			arrays(levels),
			strings.Repeat("[", levels) + `"a"` + strings.Repeat("]", levels),
			strings.Repeat(`{"a":`, levels-1) + "{}" + strings.Repeat("}", levels-1),
			mixed.String() + "null" + string(closing),
			`[1,` + arrays(levels-1) + `,{"a":` + arrays(levels-2) + `},"b"]`,
		}
	}
	for _, in := range nest(MaxDepth) {
		if _, err := Parse(in); err != nil {
			t.Errorf("Parse of %d levels: %v", MaxDepth, err)
		}
	}
	for _, in := range nest(MaxDepth + 1) {
		if _, err := Parse(in); err == nil || !strings.Contains(err.Error(), "more than the limit of 100 levels") {
			t.Errorf("Parse of %d levels = %v, want the error of the limit", MaxDepth+1, err)
		}
	}
	if _, err := Parse(strings.Repeat("[", 100000)); err == nil || !strings.HasSuffix(err.Error(), "at the byte offset 100") {
		t.Errorf("Parse of 100000 levels = %v, want the error of the limit at the 101st level", err)
	}
}

// suiteDecisions returns the decisions of testdata/decisions.txt: for each
// file of JSONTestSuite that it names, whether the type JSON accepts it.
func suiteDecisions(t *testing.T) map[string]bool {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "decisions.txt"))
	if err != nil {
		t.Fatal(err)
	}
	decisions := map[string]bool{}
	for line := range strings.Lines(string(b)) {
		fields := strings.Fields(line)
		if len(fields) == 0 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		if len(fields) != 2 || (fields[1] != "accept" && fields[1] != "refuse") {
			t.Fatalf("decisions.txt has the line %q, want a name and accept or refuse", line)
		}
		decisions[fields[0]] = fields[1] == "accept"
	}
	return decisions
}

// Parse accepts the files of JSONTestSuite that a parser accepts, refuses
// those that a parser refuses, and decides the others by the rules of the
// type JSON. The text form of each accepted file is the one that an
// independent encoder writes.
func TestParseFollowsJSONTestSuite(t *testing.T) {
	dir := filepath.Join("testdata", "JSONTestSuite", "test_parsing")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) < 300 {
		t.Fatalf("%s has %d files, want the whole suite", dir, len(entries))
	}
	decisions := suiteDecisions(t)
	decided := map[string]bool{}
	for _, entry := range entries {
		name := entry.Name()
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		accept, ok := decisions[name]
		decided[name] = ok
		switch {
		case ok:
		case strings.HasPrefix(name, "y_"):
			accept = true
		case strings.HasPrefix(name, "n_"):
			accept = false
		default:
			t.Errorf("%s has no decision in decisions.txt", name)
			continue
		}
		got, perr := Parse(string(b))
		switch {
		case accept && perr != nil:
			t.Errorf("Parse of %s: %v, want the document", name, perr)
		case !accept && perr == nil:
			t.Errorf("Parse of %s = %q, want an error", name, got)
		case !accept:
			if e := perr.DBError(dberr.Sprintf("the file")); e.Reason() != reasons.InvalidValue {
				t.Errorf("Parse of %s fails with %v, want INVALID_VALUE", name, e.Reason())
			}
		case got.Text() != independentTextForm(t, string(b)):
			t.Errorf("Parse of %s = %q, want %q", name, got, independentTextForm(t, string(b)))
		}
	}
	for name := range decisions {
		if !decided[name] {
			t.Errorf("decisions.txt decides %s, which the suite does not have", name)
		}
	}
}

// independentTextForm returns the text form of the document text, as an
// encoder that shares no code with Parse writes it: encoding/json reads the
// document, and the encoder writes the keys in the order of their bytes, the
// numbers as the document writes them, and the escapes of the text form.
func independentTextForm(t *testing.T, text string) string {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("encoding/json reads %q: %v", text, err)
	}
	var b strings.Builder
	writeIndependent(&b, v)
	return b.String()
}

func writeIndependent(b *strings.Builder, v any) {
	switch v := v.(type) {
	case nil:
		b.WriteString("null")
	case bool:
		b.WriteString(strconv.FormatBool(v))
	case json.Number:
		b.WriteString(string(v))
	case string:
		b.WriteByte('"')
		for _, c := range []byte(v) {
			switch {
			case c == '"' || c == '\\':
				b.WriteByte('\\')
				b.WriteByte(c)
			case c == '\b':
				b.WriteString(`\b`)
			case c == '\t':
				b.WriteString(`\t`)
			case c == '\n':
				b.WriteString(`\n`)
			case c == '\f':
				b.WriteString(`\f`)
			case c == '\r':
				b.WriteString(`\r`)
			case c < 0x20:
				b.WriteString(`\u00`)
				b.WriteString(strconv.FormatUint(uint64(c)>>4, 16))
				b.WriteString(strconv.FormatUint(uint64(c)&0xf, 16))
			default:
				b.WriteByte(c)
			}
		}
		b.WriteByte('"')
	case []any:
		b.WriteByte('[')
		for i, e := range v {
			if i > 0 {
				b.WriteByte(',')
			}
			writeIndependent(b, e)
		}
		b.WriteByte(']')
	case map[string]any:
		b.WriteByte('{')
		for i, k := range slices.Sorted(maps.Keys(v)) {
			if i > 0 {
				b.WriteByte(',')
			}
			writeIndependent(b, k)
			b.WriteByte(':')
			writeIndependent(b, v[k])
		}
		b.WriteByte('}')
	default:
		panic("writeIndependent: a value of an unknown type")
	}
}

// When Parse accepts a text, the text form is the one that the independent
// encoder writes, it is its own text form, and it equals itself.
func FuzzParse(f *testing.F) {
	for _, s := range []string{`{ "b": 1.10, "a": "\u0041" }`, `[1,"\u001f",{"😀":1,"ｱ":2}]`, `{"a":1,"a":2}`, `"\ud800"`, `[[[]]]`, `-0.0e-0`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		form, err := Parse(text)
		if err != nil {
			return
		}
		if want := independentTextForm(t, text); form.Text() != want {
			t.Fatalf("Parse(%q) = %q, want %q", text, form, want)
		}
		if again, err := Parse(form.Text()); err != nil || again != form {
			t.Fatalf("Parse(%q) = %q, %v, want the text form itself", form, again, err)
		}
		if !Equal(form.Text(), form.Text()) {
			t.Fatalf("Equal(%q, itself) = false", form)
		}
	})
}
