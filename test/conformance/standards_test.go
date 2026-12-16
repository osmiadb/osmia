package conformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file run CAST through the server on the test vectors of
// the external standards. The vectors are in the testdata of the packages of
// the values, whose tests read the same files. These tests run a
// representative part of each.

// vectorFile returns the content of the file of test vectors at path, under
// the directory internal of the repository.
func vectorFile(t *testing.T, path ...string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(append([]string{"..", "..", "internal"}, path...)...))
	if err != nil {
		t.Fatalf("read the test vectors: %v", err)
	}
	return b
}

// vectorLines returns the lines of the file of test vectors at path that are
// not empty and are not comments, without their ends.
func vectorLines(t *testing.T, path ...string) []string {
	t.Helper()
	var out []string
	for line := range strings.Lines(string(vectorFile(t, path...))) {
		line = strings.TrimSuffix(line, "\n")
		if line != "" && !strings.HasPrefix(line, "#") {
			out = append(out, line)
		}
	}
	return out
}

// selection is a SELECT of items, each with the value that it returns.
type selection struct {
	// what names the SELECT in the messages of the test.
	what    string
	items   []string
	params  []*osmiav1.Value
	columns []*osmiav1.Column
	row     []*osmiav1.Value
}

// add adds the item expr, whose type is typ and whose value is want, and
// the values of the parameters of expr.
func (s *selection) add(expr, typ string, want *osmiav1.Value, params ...*osmiav1.Value) {
	name := "v" + strconv.Itoa(len(s.items))
	expr, _ = numbered(expr, len(s.params))
	s.items = append(s.items, expr+" AS "+name)
	s.columns = append(s.columns, &osmiav1.Column{Name: name, Type: typ})
	s.row = append(s.row, want)
	s.params = append(s.params, params...)
}

// check runs the SELECT, and fails the test when it does not return its
// values.
func (s *selection) check(t *testing.T, cl *client) {
	t.Helper()
	cl.checkValues(t, "SELECT "+strings.Join(s.items, ", "), s.params, s.columns, []*osmiav1.Row{values(s.row...)})
}

// checkSelections runs the SELECT of each selection in one batch, and fails
// the test when one does not return its values.
func checkSelections(t *testing.T, cl *client, sels []*selection) {
	t.Helper()
	var steps []*osmiav1.SqlStep
	for _, s := range sels {
		steps = append(steps, sqlStep("SELECT "+strings.Join(s.items, ", "), s.params...))
	}
	for i, r := range cl.batch(t, steps...) {
		compareValues(t, "ExecuteTx of "+sels[i].what, r.GetRows().GetColumns(), r.GetRows().GetRows(), sels[i].columns, []*osmiav1.Row{values(sels[i].row...)})
	}
}

// The failures of the checks of the values.
var (
	invalidValue = failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
	outOfRange   = failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
)

// CAST reads each example of RFC 3339 as the instant that the RFC describes,
// and refuses a leap second with INVALID_VALUE.
func TestCastReadsTheTimestampsOfRFC3339(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			var sel selection
			var refused []string
			for _, line := range vectorLines(t, "queryprocessor", "types", "timeval", "testdata", "rfc3339.txt") {
				text, want, _ := strings.Cut(line, "\t")
				if want == "INVALID_VALUE" {
					refused = append(refused, text)
					continue
				}
				sel.add("CAST(CAST('"+text+"' AS TIMESTAMP) AS STRING)", "STRING", stringValue(want))
			}
			if len(sel.items) != 3 || len(refused) != 2 {
				t.Fatalf("rfc3339.txt has %d instants and %d errors, want 3 and 2", len(sel.items), len(refused))
			}
			sel.check(t, cl)
			for _, text := range refused {
				cl.fails(t, invalidValue, sqlStep("SELECT CAST('"+text+"' AS TIMESTAMP) AS v"))
			}
		},
	}, nil)
}

// CAST reads each UUID of RFC 9562 in the standard form, in lowercase and in
// the uppercase form that the RFC writes for some of them, and writes it
// back in lowercase. A parameter reads the uppercase form as the same UUID.
// A UUID without hyphens fails with INVALID_VALUE.
func TestCastReadsTheUUIDsOfRFC9562(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			var sel selection
			upper := 0
			for _, line := range vectorLines(t, "queryprocessor", "types", "uuidvalue", "testdata", "rfc9562.txt") {
				written := strings.Fields(line)[2]
				lower := strings.ToLower(written)
				for _, text := range []string{lower, written, strings.ToUpper(written)} {
					sel.add("CAST('"+text+"' AS UUID)", "UUID", uuidValue(lower))
					sel.add("CAST(CAST('"+text+"' AS UUID) AS STRING)", "STRING", stringValue(lower))
					sel.add("$p1 = UUID '"+lower+"'", "Nullable(BOOL)", boolValue(true), uuidValue(text))
				}
				if written != lower {
					upper++
				}
			}
			if len(sel.items) != 99 || upper == 0 {
				t.Fatalf("rfc9562.txt has %d UUIDs and %d in uppercase, want 11 and some", len(sel.items)/9, upper)
			}
			sel.check(t, cl)
			cl.fails(t, invalidValue, sqlStep("SELECT CAST('0193a4b27c1e7d3f9a2b4c5d6e7f8091' AS UUID) AS v"))
		},
	}, nil)
}

// es6Lines is the number of the lines of the ES6 number test set that the
// test checks: the doubles of es6-static.txt, and then the doubles from
// 0x0010000000000000 up. The published hash of the first 1000 lines covers
// them.
const es6Lines = 1000

// CAST writes a FLOAT64 as STRING in the text of RFC 8785: each sample of
// the RFC, and the first lines of the ES6 number test set of its reference
// implementation, whose SHA-256 hash is published. CAST reads each text back
// as the same FLOAT64. A parameter of NaN or an infinity, which the samples
// have and FLOAT64 does not, fails with VALUE_OUT_OF_RANGE.
func TestCastWritesFloat64InTheTextOfRFC8785(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			dir := []string{"queryprocessor", "types", "numeric", "testdata"}
			bits := func(s string) float64 {
				b, err := strconv.ParseUint(s, 16, 64)
				if err != nil {
					t.Fatalf("the bits %q: %v", s, err)
				}
				return math.Float64frombits(b)
			}
			// back adds the CAST of f to STRING, whose value is text, and
			// the CAST of that text back to FLOAT64.
			back := func(sel *selection, f float64, text string) {
				sel.add("CAST(CAST($p1 AS FLOAT64) AS STRING)", "STRING", stringValue(text), float64Value(f))
				sel.add("CAST(CAST(CAST($p1 AS FLOAT64) AS STRING) AS FLOAT64)", "FLOAT64", float64Value(f+0), float64Value(f))
			}
			var samples selection
			var notNumbers []float64
			for _, line := range vectorLines(t, append(dir, "rfc8785-samples.txt")...) {
				fields := strings.Fields(line)
				if len(fields) == 1 {
					notNumbers = append(notNumbers, bits(fields[0]))
					continue
				}
				back(&samples, bits(fields[0]), fields[1])
			}
			samples.check(t, cl)
			for _, f := range notNumbers {
				cl.fails(t, outOfRange, sqlStep("SELECT CAST(CAST($p1 AS FLOAT64) AS STRING) AS v", float64Value(f)))
			}

			// The first lines of the ES6 number test set: each line is the
			// bits of the double in hexadecimal, a comma, its text, and a
			// newline.
			var doubles []float64
			for _, line := range vectorLines(t, append(dir, "es6-static.txt")...) {
				doubles = append(doubles, bits(line))
			}
			for i := uint64(0); len(doubles) < es6Lines; i++ {
				doubles = append(doubles, math.Float64frombits(0x0010000000000000+i))
			}
			var es6 selection
			for _, f := range doubles {
				es6.items = append(es6.items, "CAST(CAST("+marks(len(es6.params), 1)+" AS FLOAT64) AS STRING) AS v"+strconv.Itoa(len(es6.items)))
				es6.params = append(es6.params, float64Value(f))
			}
			res := cl.batch(t, sqlStep("SELECT "+strings.Join(es6.items, ", "), es6.params...))
			texts := res[0].GetRows().GetRows()[0].GetValues()
			h := sha256.New()
			var check selection
			for i, f := range doubles {
				text := texts[i].GetStringValue()
				h.Write([]byte(strconv.FormatUint(math.Float64bits(f), 16) + "," + text + "\n"))
				check.add("CAST(CAST($p1 AS STRING) AS FLOAT64)", "FLOAT64", float64Value(f+0), stringValue(text))
			}
			want := ""
			for _, line := range vectorLines(t, append(dir, "es6-sha256.txt")...) {
				if fields := strings.Fields(line); fields[1] == strconv.Itoa(es6Lines) {
					want = fields[0]
				}
			}
			if got := hex.EncodeToString(h.Sum(nil)); got != want {
				t.Errorf("the SHA-256 hash of the first %d lines of the ES6 number test set is %s, want %s", es6Lines, got, want)
			}
			check.check(t, cl)
		},
	}, nil)
}

// A BYTES in JSON is its Base64 text, with the standard alphabet and the
// padding = of RFC 4648: CAST of a Struct with a BYTES field to JSON writes
// the text of each example of the RFC, and CAST of the JSON to the Struct
// reads the bytes back. A text with the alphabet of base64url, or without
// its padding, fails with INVALID_VALUE.
func TestCastWritesBytesInJSONInTheBase64OfRFC4648(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			var sel selection
			var refused []string
			for _, line := range vectorLines(t, "queryprocessor", "types", "cast", "testdata", "rfc4648.txt") {
				fields := strings.Split(line, "\t")
				b, err := hex.DecodeString(fields[1])
				if err != nil {
					t.Fatalf("the bytes of %q: %v", line, err)
				}
				doc := `{"b":"` + fields[2] + `"}`
				sel.add("CAST(STRUCT(CAST($p1 AS BYTES) AS b) AS JSON)", "JSON", jsonValue(doc), bytesValue(b...))
				sel.add("CAST(CAST(CAST($p1 AS STRING) AS JSON) AS Struct(b BYTES))", "Struct(b BYTES)", structValue(bytesValue(b...)), stringValue(doc))
				if url := strings.NewReplacer("+", "-", "/", "_").Replace(fields[2]); url != fields[2] {
					refused = append(refused, url)
				}
				if bare := strings.TrimRight(fields[2], "="); bare != fields[2] {
					refused = append(refused, bare)
				}
			}
			if len(sel.items) != 20 || len(refused) < 2 {
				t.Fatalf("rfc4648.txt has %d examples and gives %d refused texts, want 10 and some", len(sel.items)/2, len(refused))
			}
			sel.check(t, cl)
			for _, text := range refused {
				cl.fails(t, invalidValue, sqlStep("SELECT CAST(CAST(CAST($p1 AS STRING) AS JSON) AS Struct(b BYTES)) AS v", stringValue(`{"b":"`+text+`"}`)))
			}
		},
	}, nil)
}

// CAST of BYTES to JSON accepts each file of JSONTestSuite that a parser
// must accept, and refuses each file that a parser must refuse with
// INVALID_VALUE. The files that a parser may accept or refuse, and the
// files with a key twice, follow the decisions of the type JSON. The JSON of
// each accepted file is written in the text form.
func TestCastToJSONFollowsJSONTestSuite(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			decisions := map[string]bool{}
			for _, line := range vectorLines(t, "queryprocessor", "types", "jsonvalue", "testdata", "decisions.txt") {
				fields := strings.Fields(line)
				decisions[fields[0]] = fields[1] == "accept"
			}
			dir := filepath.Join("..", "..", "internal", "queryprocessor", "types", "jsonvalue", "testdata", "JSONTestSuite", "test_parsing")
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			var accepted selection
			var refused [][]byte
			for _, e := range entries {
				name := e.Name()
				doc, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil {
					t.Fatal(err)
				}
				accept, ok := decisions[name]
				if !ok {
					accept = strings.HasPrefix(name, "y_")
				}
				if !accept {
					refused = append(refused, doc)
					continue
				}
				accepted.add("CAST(CAST(CAST($p1 AS BYTES) AS JSON) AS STRING)", "STRING", stringValue(textForm(t, name, doc)), bytesValue(doc...))
			}
			if len(accepted.items)+len(refused) < 300 {
				t.Fatalf("%s has %d files, want the whole suite", dir, len(accepted.items)+len(refused))
			}
			accepted.check(t, cl)
			for _, doc := range refused {
				cl.fails(t, invalidValue, sqlStep("SELECT CAST(CAST($p1 AS BYTES) AS JSON) AS v", bytesValue(doc...)))
			}
		},
	}, nil)
}

// textForm returns the text form of the document doc of the file name, as
// a reader that shares no code with the server reads it.
func textForm(t *testing.T, name string, doc []byte) string {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("encoding/json reads %s: %v", name, err)
	}
	return jsonNodeOf(v).form()
}

// jsonNodeOf returns the JSON value that encoding/json read as v.
func jsonNodeOf(v any) jsonNode {
	switch v := v.(type) {
	case nil:
		return jsonNode{kind: 'n', text: "null"}
	case bool:
		return jsonNode{kind: 'n', text: strconv.FormatBool(v)}
	case json.Number:
		return jsonNode{kind: 'n', text: string(v)}
	case string:
		return jsonNode{kind: 's', text: v}
	case []any:
		n := jsonNode{kind: '['}
		for _, e := range v {
			n.elems = append(n.elems, jsonNodeOf(e))
		}
		return n
	case map[string]any:
		n := jsonNode{kind: '{'}
		for k, e := range v {
			n.keys = append(n.keys, k)
			n.elems = append(n.elems, jsonNodeOf(e))
		}
		return n
	}
	panic(fmt.Sprintf("encoding/json read a value of the type %T", v))
}

// zoneChangesPerZone is the number of the changes of the offset of each
// zone that the test of the time zones checks, at most.
const zoneChangesPerZone = 2

// zoneRefusals is the number of the times of a clock without an offset
// that the test of the time zones sends to be refused, in gaps and in
// repeats.
const zoneRefusals = 40

// The calendar functions follow the time zones of the IANA Time Zone
// Database, as a second reading of the source files of its release computes
// them. For each zone, and for changes of its offset that the seed picks,
// to_date gives the DATE of the zone at the instant of the change and at the
// microsecond before it, and date_part the hour, the minute, and the second
// of its clock, with the whole offset, also an offset with seconds.
// parse_timestamp reads a time of the clock without an offset as the one
// instant at which the clock of the zone reads it, and refuses a time that
// the clock skips or repeats with INVALID_VALUE. to_timestamp gives the start
// of a day: the instant of its 00:00:00, or the instant at which the clock
// jumps over it. At the ends of the range of TIMESTAMP, a date of a zone
// outside the range of DATE fails with VALUE_OUT_OF_RANGE, and CAST writes
// each instant in UTC with a year of four digits.
func TestTheCalendarFunctionsFollowTheTimeZoneDatabase(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			g := newGenerator(t)
			src, err := loadTZRef()
			if err != nil {
				t.Fatal(err)
			}
			var sels []*selection
			var refused []*osmiav1.SqlStep
			for _, name := range src.Names() {
				z, err := src.Zone(name, 2100)
				if err != nil {
					t.Fatal(err)
				}
				tz := "'" + name + "'"
				sel := &selection{what: name}
				// instant adds the checks of the instant us, in microseconds.
				instant := func(us int64) {
					sec := floorDiv(us, 1e6)
					wall := sec + z.OffsetAt(sec)
					ts := timestampValue(sec, int32(floorMod(us, 1e6))*1000)
					date := civil(wall)
					sel.add("to_date($p1, "+tz+")", "Nullable(DATE)", dateValue(date.y, date.m, date.d), ts)
					sod := floorMod(wall, 86400)
					sel.add("date_part('hour', $p1, "+tz+")", "Nullable(INT64)", int64Value(sod/3600), ts)
					sel.add("date_part('minute', $p1, "+tz+")", "Nullable(INT64)", int64Value(sod/60%60), ts)
					sel.add("date_part('second', $p1, "+tz+")", "Nullable(INT64)", int64Value(sod%60), ts)
				}
				// wall adds the check of the time w of the clock, in seconds.
				wall := func(w int64) {
					text := "'" + civilText(w) + "'"
					switch at := z.Instants(w); len(at) {
					case 1:
						sel.add("parse_timestamp("+text+", "+tz+")", "TIMESTAMP", timestampValue(at[0], 0))
					default:
						if len(refused) < zoneRefusals {
							refused = append(refused, sqlStep("SELECT parse_timestamp("+text+", "+tz+") AS v"))
						}
					}
				}
				// startOfDay adds the check of the start of the day of the
				// time w of the clock.
				startOfDay := func(w int64) {
					midnight := floorDiv(w, 86400) * 86400
					d := civil(midnight)
					var start int64
					switch at := z.Instants(midnight); len(at) {
					case 0:
						jump, ok := z.Jump(midnight)
						if !ok || civil(jump+z.OffsetAt(jump)) != d {
							// The clock skips the whole day.
							return
						}
						start = jump
					default:
						start = at[0]
					}
					sel.add(fmt.Sprintf("to_timestamp(DATE '%04d-%02d-%02d', %s)", d.y, d.m, d.d, tz), "TIMESTAMP", timestampValue(start, 0))
				}
				changes := slices.Clone(z.Changes)
				g.r.Shuffle(len(changes), func(i, j int) { changes[i], changes[j] = changes[j], changes[i] })
				if len(changes) == 0 {
					instant(0)
				}
				for _, ch := range changes[:min(len(changes), zoneChangesPerZone)] {
					before, after := z.OffsetAt(ch.At-1), ch.Offset
					instant(ch.At*1e6 - 1)
					instant(ch.At * 1e6)
					for _, w := range []int64{ch.At + before - 1, ch.At + before, ch.At + after} {
						wall(w)
						startOfDay(w)
					}
				}
				sels = append(sels, sel)
			}
			checkSelections(t, cl, sels)
			if len(refused) < zoneRefusals {
				t.Fatalf("the changes give %d times in gaps and repeats, want %d", len(refused), zoneRefusals)
			}
			for _, step := range refused {
				cl.fails(t, invalidValue, step)
			}

			// The ends of the range: the year 0 in a zone behind UTC, and
			// the year 10000 in a zone ahead of it, are outside the range of
			// DATE. The text of each end is in UTC.
			ends := &selection{}
			for _, us := range []int64{minTimestamp, maxTimestamp} {
				ts := timestampValue(floorDiv(us, 1e6), int32(floorMod(us, 1e6))*1000)
				text := time.UnixMicro(us).UTC().Format("2006-01-02T15:04:05.000000Z")
				ends.add("CAST(CAST($p1 AS TIMESTAMP) AS STRING)", "STRING", stringValue(text), ts)
				ends.add("CAST('"+text+"' AS TIMESTAMP)", "TIMESTAMP", ts)
				for _, name := range []string{"America/New_York", "Etc/GMT+12", "Asia/Tokyo", "Pacific/Kiritimati", "Australia/Sydney"} {
					z, err := src.Zone(name, 9999)
					if err != nil {
						t.Fatal(err)
					}
					sec := floorDiv(us, 1e6)
					date := civil(sec + z.OffsetAt(sec))
					sql := "to_date($p1, '" + name + "')"
					if date.y < 1 || date.y > 9999 {
						cl.fails(t, outOfRange, sqlStep("SELECT "+sql+" AS v", ts))
						continue
					}
					ends.add(sql, "Nullable(DATE)", dateValue(date.y, date.m, date.d), ts)
				}
			}
			ends.check(t, cl)
			cl.fails(t, invalidValue, sqlStep("SELECT CAST('10000-01-01T08:59:59.999999+09:00' AS TIMESTAMP) AS v"))
		},
	}, nil)
}

// day is a date of the calendar.
type day struct{ y, m, d int32 }

// civil returns the date of the time s, in seconds since
// 1970-01-01T00:00:00 of a clock.
func civil(s int64) day {
	y, m, d := time.Unix(s, 0).UTC().Date()
	return day{int32(y), int32(m), int32(d)}
}

// civilText returns the time s of a clock, in seconds, in the text of a
// TIMESTAMP without an offset.
func civilText(s int64) string {
	return time.Unix(s, 0).UTC().Format("2006-01-02T15:04:05")
}
