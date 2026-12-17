package conformance

import (
	"bufio"
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// lower and upper map each character on its own, char_length counts the
// characters and byte_length the bytes, trim removes the ASCII whitespace
// or the characters of its second argument from both ends, and substring
// takes the characters from start, counted from 1. Each returns NULL for a
// NULL argument. A start below 1 and a negative length fail with
// INVALID_VALUE, an argument of another type with TYPE_MISMATCH at the
// argument, and a call with a wrong number of arguments with SQL_SYNTAX at
// the name of the function. A failed batch writes nothing.
func TestStringAndByteFunctions(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			type item struct {
				expr, typ string
				want      *osmiav1.Value
			}
			check := func(from string, params []*osmiav1.Value, items []item) {
				t.Helper()
				var exprs []string
				var columns []*osmiav1.Column
				var row []*osmiav1.Value
				next := 0
				for i, it := range items {
					name := "v" + strconv.Itoa(i)
					expr, n := numbered(it.expr, next)
					next += n
					exprs = append(exprs, expr+" AS "+name)
					columns = append(columns, &osmiav1.Column{Name: name, Type: it.typ})
					row = append(row, it.want)
				}
				cl.checkBoth(t, "SELECT "+strings.Join(exprs, ", ")+from, params, columns, []*osmiav1.Row{values(row...)}, true)
			}
			null := nullValue()
			check(" FROM texts WHERE id = 1", nil, []item{
				// The simple case mappings map ß, İ, and ı to one
				// character each, and use no rule of a language: Σ maps
				// to σ at the end of a word too. Ǆ has a title case,
				// and lower and upper do not use it.
				{"lower(trim(s))", "STRING", stringValue("straße ǆ σασ iı")},
				{"upper(trim(s))", "STRING", stringValue("STRAßE Ǆ ΣΑΣ İI")},
				{"char_length(s)", "INT64", int64Value(22)},
				{"byte_length(s)", "INT64", int64Value(29)},
				{"byte_length(b)", "INT64", int64Value(3)},
				{"trim(s)", "STRING", stringValue("Straße Ǆ ΣΑΣ İı")},
				{"substring(s, 4)", "STRING", stringValue("Straße Ǆ ΣΑΣ İı\v\f\r ")},
				{"substring(trim(s), 5, 3)", "STRING", stringValue("ße ")},
				{"lower(n)", "Nullable(STRING)", null},
				{"upper(n)", "Nullable(STRING)", null},
				{"char_length(n)", "Nullable(INT64)", null},
				{"byte_length(n)", "Nullable(INT64)", null},
				{"trim(n)", "Nullable(STRING)", null},
				{"trim(s, n)", "Nullable(STRING)", null},
				{"substring(n, 1)", "Nullable(STRING)", null},
			})
			check("", []*osmiav1.Value{stringValue("日本語"), int64Value(2), null}, []item{
				{"char_length($p1)", "Nullable(INT64)", int64Value(3)},
				{"substring('日本語', $p1)", "Nullable(STRING)", stringValue("本語")},
				{"substring('abc', 1, $p1)", "Nullable(STRING)", null},
			})
			check("", nil, []item{
				{"lower('ABC Ǆ')", "STRING", stringValue("abc ǆ")},
				{"upper('abc ǆ ß')", "STRING", stringValue("ABC Ǆ ß")},
				{"char_length('')", "INT64", int64Value(0)},
				{"byte_length('é')", "INT64", int64Value(2)},
				{"byte_length(x'')", "INT64", int64Value(0)},
				{"trim('xxaxbxx', 'x')", "STRING", stringValue("axb")},
				{"trim('éaé', 'éz')", "STRING", stringValue("a")},
				{"trim(' a ', '')", "STRING", stringValue(" a ")},
				{"trim('\u3000a\u3000')", "STRING", stringValue("\u3000a\u3000")},
				{"substring('abc', 1, 0)", "STRING", stringValue("")},
				{"substring('abc', 4)", "STRING", stringValue("")},
				{"substring('abc', 9, 1)", "STRING", stringValue("")},
				{"substring('abc', 2, 9)", "STRING", stringValue("bc")},
				{"LOWER(NULL)", "Nullable(STRING)", null},
				{"substring(NULL, 0)", "Nullable(STRING)", null},
				{"substring('abc', NULL, -1)", "Nullable(STRING)", null},
			})

			// update comes before each failing statement of a batch: the
			// failed batch writes nothing.
			update := sqlStep("UPDATE texts SET s = 'changed'")
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			for _, sql := range []string{
				"SELECT substring(s, 0) AS v FROM texts",
				"SELECT substring(s, -1, 1) AS v FROM texts",
				"SELECT substring(s, 1, -1) AS v FROM texts",
				"UPDATE texts SET s = substring(s, id - 1)",
			} {
				cl.fails(t, invalid, update, sqlStep(sql))
			}
			const prefix = "SELECT "
			for _, cs := range []struct{ expr, at string }{
				{"lower(b)", "b"},
				{"upper(1)", "1"},
				{"char_length(b)", "b"},
				{"byte_length(id)", "id"},
				{"trim(s, b)", "b"},
				{"trim(TRUE)", "TRUE"},
				{"substring(b, 1)", "b, 1"},
				{"substring(s, '1')", "'1'"},
				{"substring(s, 1, CAST(1 AS UINT64))", "CAST"},
			} {
				at := len(prefix) + strings.Index(cs.expr, cs.at)
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(at)}},
					update, sqlStep(prefix+cs.expr+" AS v FROM texts"))
			}
			for _, expr := range []string{"lower()", "upper(s, s)", "char_length()", "byte_length(s, b)", "trim()", "trim(s, s, s)", "substring(s)", "substring(s, 1, 1, 1)"} {
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": strconv.Itoa(len(prefix))}},
					update, sqlStep(prefix+expr+" AS v FROM texts"))
			}
			cl.checkBoth(t, "SELECT s FROM texts", nil, []*osmiav1.Column{{Name: "s", Type: "STRING"}},
				[]*osmiav1.Row{values(stringValue(" \t\nStraße Ǆ ΣΑΣ İı\v\f\r "))}, true)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep("CREATE TABLE texts (id INT64, s STRING, n Nullable(STRING), b BYTES, PRIMARY KEY (id))"))
		admin.batch(t, sqlStep("INSERT INTO texts (id, s, n, b) VALUES (1, $p1, NULL, x'00ff10')", stringValue(" \t\nStraße Ǆ ΣΑΣ İı\v\f\r ")))
	})
}

// computedMaxBytes is the limit of the size of a value that an expression
// computes, in the bytes that a STRING takes in a row.
const computedMaxBytes = 32 << 20

// lower and upper can make a string longer: U+023A has two bytes, and its
// lower case U+2C65 has three; U+0250 has two, and its upper case U+2C6F
// has three. A result of exactly 32 MiB is returned, and
// a result one byte larger fails with SIZE_LIMIT_EXCEEDED and
// limit=computed_value, though the argument is smaller than the limit.
func TestACaseMappingOverTheComputedValueLimitFails(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			// Probe the exact computed_value string byte limit black-box, then
			// build k characters U+2C65 and pad letters whose mapped result has
			// 3k + pad == maxStr bytes.
			maxStr := maxComputedStrBytes(t, cl)
			k := maxStr / 3
			pad := maxStr - 3*k
			lowerArg := strings.Repeat("\u023a", k) + strings.Repeat("A", pad)
			upperArg := strings.Repeat("\u0250", k) + strings.Repeat("a", pad)
			size := []*osmiav1.Column{{Name: "n", Type: "Nullable(INT64)"}}
			want := []*osmiav1.Row{values(int64Value(int64(3*k + pad)))}
			cl.checkBoth(t, "SELECT byte_length(lower($p1)) AS n", []*osmiav1.Value{stringValue(lowerArg)}, size, want, true)
			cl.checkBoth(t, "SELECT byte_length(upper($p1)) AS n", []*osmiav1.Value{stringValue(upperArg)}, size, want, true)
			over := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "computed_value"}}
			cl.fails(t, over, sqlStep("SELECT byte_length(lower($p1)) AS n", stringValue(lowerArg+"A")))
			cl.fails(t, over, sqlStep("SELECT byte_length(upper($p1)) AS n", stringValue(upperArg+"a")))
		},
	}, nil)
}

// ucdDir is the directory of the files of the Unicode Character Database,
// of the version that the binary carries.
var ucdDir = []string{"..", "testdata", "ucd"}

// ucdVersion matches the line of ReadMe.txt of the Unicode Character
// Database that names its version.
var ucdVersion = regexp.MustCompile(`for Version ([0-9.]+) of the Unicode Standard`)

// caseMappings returns the simple lower case and upper case mappings of
// UnicodeData.txt: the code point of each character that has one, and the
// code point that it maps to.
func caseMappings(t *testing.T) (lower, upper map[rune]rune) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(append(ucdDir, "UnicodeData.txt")...))
	if err != nil {
		t.Fatalf("read the Unicode data: %v", err)
	}
	lower, upper = map[rune]rune{}, map[rune]rune{}
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		f := strings.Split(sc.Text(), ";")
		if len(f) != 15 {
			t.Fatalf("UnicodeData.txt has the line %q, which does not have 15 fields", sc.Text())
		}
		c := codePoint(t, f[0])
		if f[12] != "" {
			upper[c] = codePoint(t, f[12])
		}
		if f[13] != "" {
			lower[c] = codePoint(t, f[13])
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return lower, upper
}

// codePoint returns the code point written in hexadecimal digits as h.
func codePoint(t *testing.T, h string) rune {
	t.Helper()
	n, err := strconv.ParseUint(h, 16, 32)
	if err != nil {
		t.Fatalf("UnicodeData.txt has the code point %q: %v", h, err)
	}
	return rune(n)
}

// ucdVersionFromTestdata reads the Unicode version named in test/testdata/ucd/ReadMe.txt.
func ucdVersionFromTestdata(t *testing.T) string {
	t.Helper()
	readMe, err := os.ReadFile(filepath.Join(append(ucdDir, "ReadMe.txt")...))
	if err != nil {
		t.Fatalf("read the Unicode data: %v", err)
	}
	m := ucdVersion.FindSubmatch(readMe)
	if m == nil {
		t.Fatal("ReadMe.txt of the Unicode data names no version")
	}
	return string(m[1])
}

// The Unicode Character Database in the testdata is of the version of the
// data that the binary carries. lower and upper map every character, each
// code point other than the surrogates, as the simple case mappings of
// UnicodeData.txt say. A character without a mapping stays as it is.
func TestLowerAndUpperFollowTheUnicodeData(t *testing.T) {
	parallel(t)
	testdataVer := ucdVersionFromTestdata(t)
	lower, upper := caseMappings(t)
	// Each chunk holds the characters from a code point, in their order.
	// A simple case mapping maps one character to one, so the character
	// at a position of the result is the mapping of the character at the
	// same position of the argument.
	const chunkSize = 0x10000
	type chunk struct {
		arg, lower, upper []rune
	}
	var chunks []chunk
	for first := rune(0); first <= utf8.MaxRune; first += chunkSize {
		var ch chunk
		for r := first; r < first+chunkSize; r++ {
			if !utf8.ValidRune(r) {
				continue
			}
			l, ok := lower[r]
			if !ok {
				l = r
			}
			u, ok := upper[r]
			if !ok {
				u = r
			}
			ch.arg, ch.lower, ch.upper = append(ch.arg, r), append(ch.lower, l), append(ch.upper, u)
		}
		chunks = append(chunks, ch)
	}
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			verRows := cl.queryNotRecorded(t, "", "SELECT unicode_version FROM system.server")
			if len(verRows) != 1 || verRows[0].GetValues()[0].GetStringValue() != testdataVer {
				t.Fatalf("system.server unicode_version = %v, want %s", verRows, testdataVer)
			}
			const sql = "SELECT lower($p1) AS l, upper($p2) AS u"
			for _, ch := range chunks {
				arg := stringValue(string(ch.arg))
				params := []*osmiav1.Value{arg, arg}
				r := cl.batch(t, sqlStep(sql, params...))[0]
				checkMapped(t, "ExecuteTx", ch.arg, r.GetRows().GetRows(), ch.lower, ch.upper)
				got, res := cl.query(t, &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(params...)})
				if got.code != 0 {
					t.Fatalf("Query of %s from %U = %v, want the row", sql, ch.arg[0], got)
				}
				checkMapped(t, "Query", ch.arg, res.GetRows(), ch.lower, ch.upper)
			}
		},
	}, nil)
}

// checkMapped fails the test when rows, the result that what returns for
// the characters arg, is not one row of the characters lower and upper.
func checkMapped(t *testing.T, what string, arg []rune, rows []*osmiav1.Row, lower, upper []rune) {
	t.Helper()
	if len(rows) != 1 || len(rows[0].GetValues()) != 2 {
		t.Fatalf("%s of the characters from %U returns %d rows, want one row of two values", what, arg[0], len(rows))
	}
	for i, want := range [][]rune{lower, upper} {
		name := [...]string{"lower", "upper"}[i]
		got := []rune(rows[0].GetValues()[i].GetStringValue())
		if len(got) != len(want) {
			t.Errorf("%s of %s of the characters from %U has %d characters, want %d", what, name, arg[0], len(got), len(want))
			continue
		}
		bad := 0
		for j := range want {
			if got[j] != want[j] {
				if bad < 10 {
					t.Errorf("%s: %s maps %U to %U, want %U", what, name, arg[j], got[j], want[j])
				}
				bad++
			}
		}
		if bad > 10 {
			t.Errorf("%s: %s maps %d more characters wrongly", what, name, bad-10)
		}
	}
}
