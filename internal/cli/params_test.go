package cli

import (
	"bufio"
	"bytes"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// A constant gives the Value of the kind of its type, as a statement reads
// it where its place expects no type: each of the 15 kinds of values, and
// NULL.
func TestParamValueGivesTheValueOfEachKind(t *testing.T) {
	tests := []struct {
		text string
		want *osmiav1.Value
	}{
		{"NULL", nullValue()},
		{"CAST(NULL AS UINT64)", nullValue()},
		{"TRUE", &osmiav1.Value{Kind: &osmiav1.Value_BoolValue{BoolValue: true}}},
		{"false", &osmiav1.Value{Kind: &osmiav1.Value_BoolValue{BoolValue: false}}},
		{"1", int64Value(1)},
		{"-9223372036854775808", int64Value(math.MinInt64)},
		{"- 9223372036854775808", int64Value(math.MinInt64)},
		{"9223372036854775807", int64Value(math.MaxInt64)},
		{"CAST(42 AS UINT64)", &osmiav1.Value{Kind: &osmiav1.Value_Uint64Value{Uint64Value: 42}}},
		{"CAST('18446744073709551615' AS UINT64)", &osmiav1.Value{Kind: &osmiav1.Value_Uint64Value{Uint64Value: math.MaxUint64}}},
		{"1.5e0", &osmiav1.Value{Kind: &osmiav1.Value_Float64Value{Float64Value: 1.5}}},
		{"CAST(2 AS FLOAT64)", &osmiav1.Value{Kind: &osmiav1.Value_Float64Value{Float64Value: 2}}},
		{"1.50", &osmiav1.Value{Kind: &osmiav1.Value_DecimalValue{DecimalValue: "1.50"}}},
		{"-0.25", &osmiav1.Value{Kind: &osmiav1.Value_DecimalValue{DecimalValue: "-0.25"}}},
		{"CAST(3 AS DECIMAL(10, 2))", &osmiav1.Value{Kind: &osmiav1.Value_DecimalValue{DecimalValue: "3.00"}}},
		{"'it''s'", stringValue("it's")},
		{"'a;b'", stringValue("a;b")},
		{"X'00fF'", &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: []byte{0, 0xff}}}},
		{"UUID '0190A3B4-5C6D-7E8F-9A0B-1C2D3E4F5A6B'", &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: "0190a3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b"}}},
		{"CAST('0190a3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b' AS UUID)", &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: "0190a3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b"}}},
		{"TIMESTAMP '2026-01-15T00:00:01.5Z'", &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: 1768435201, Nanos: 500000000}}}},
		{"DATE '2026-01-15'", &osmiav1.Value{Kind: &osmiav1.Value_DateValue{DateValue: &date.Date{Year: 2026, Month: 1, Day: 15}}}},
		{"INTERVAL '90 minutes'", &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: durationpb.New(90 * 60e9)}}},
		{"1h30m", &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: durationpb.New(90 * 60e9)}}},
		{"-1h30m", &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: durationpb.New(-90 * 60e9)}}},
		{"-64KiB", int64Value(-65536)},
		{"JSON '{\"a\": [1, null]}'", &osmiav1.Value{Kind: &osmiav1.Value_JsonValue{JsonValue: `{"a":[1,null]}`}}},
		{"ARRAY[1, 2]", &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: []*osmiav1.Value{int64Value(1), int64Value(2)}}}}},
		{"ARRAY[1.5, 2.25]", &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: []*osmiav1.Value{
			{Kind: &osmiav1.Value_DecimalValue{DecimalValue: "1.50"}}, {Kind: &osmiav1.Value_DecimalValue{DecimalValue: "2.25"}},
		}}}}},
		{"STRUCT(1 AS a, 'x' AS b, CAST(NULL AS DATE) AS c)", &osmiav1.Value{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{Fields: []*osmiav1.Value{int64Value(1), stringValue("x"), nullValue()}}}}},
		{"MAP['b' => ARRAY[2], 'a' => ARRAY[1]]", &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: &osmiav1.MapValue{Entries: []*osmiav1.MapEntry{
			{Key: stringValue("a"), Value: &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: []*osmiav1.Value{int64Value(1)}}}}},
			{Key: stringValue("b"), Value: &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: []*osmiav1.Value{int64Value(2)}}}}},
		}}}}},
		{"/* a comment */ 7 -- and another", int64Value(7)},
	}
	kinds := map[string]bool{}
	for _, tt := range tests {
		got, err := paramValue(tt.text)
		if err != nil {
			t.Errorf("paramValue(%q): %v", tt.text, err)
			continue
		}
		if !proto.Equal(got, tt.want) {
			t.Errorf("paramValue(%q) = %v, want %v", tt.text, got, tt.want)
		}
		kinds[string(got.ProtoReflect().WhichOneof(got.ProtoReflect().Descriptor().Oneofs().ByName("kind")).Name())] = true
	}
	if n := (&osmiav1.Value{}).ProtoReflect().Descriptor().Oneofs().ByName("kind").Fields().Len(); len(kinds) != n {
		t.Errorf("the tests give the kinds %v, want all %d kinds of Value", kinds, n)
	}
}

// secret is a part of the values that the tests give. An error never holds
// it.
const secret = "hunter2"

// A value that is not a constant, or that a statement would refuse, fails,
// and the error never holds the text of the value.
func TestParamValueRefusesWhatIsNotAConstant(t *testing.T) {
	for _, text := range []string{
		"",
		"a",
		"t.a",
		"$x",
		"now()",
		"lower('" + secret + "')",
		"(SELECT 1)",
		"EXISTS (SELECT 1)",
		"ARRAY(SELECT 1)",
		"1 + 2",
		"'" + secret + "' || 'x'",
		"- -1",
		"- -1h30m",
		"-'" + secret + "'",
		"NOT TRUE",
		"CASE WHEN TRUE THEN 1 END",
		"1 IS NULL",
		"CAST(1 AS Array(INT64))",
		"CAST(1 AS Nullable(INT64))",
		"CAST(1 AS public.money)",
		"CAST(now() AS STRING)",
		"ARRAY[1, a]",
		"STRUCT(1 AS a, $p AS b)",
		"MAP['k' => b]",
		"MAP[a => 1]",
		"1; 2",
		"1 2",
		"'" + secret,
		"X'" + secret + "'",
		"CAST('" + secret + "' AS INT64)",
		"DATE '" + secret + "'",
		"JSON '{" + secret + "'",
		"ARRAY['" + secret + "', 1]",
		"ARRAY[NULL]",
		"ARRAY[]",
		"STRUCT(1, '" + secret + "')",
		"99999999999999999999",
		"CAST(18446744073709551615 AS UINT64)",
		"CAST(-1 AS UINT64)",
		"1e400",
	} {
		v, err := paramValue(text)
		if err == nil {
			t.Errorf("paramValue(%q) = %v, want an error", text, v)
			continue
		}
		if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "99999999999999999999") {
			t.Errorf("the error of paramValue(%q) holds the value: %v", text, err)
		}
	}
}

// -p and --param give the parameters of every statement. A value without
// '=', a name that breaks the rule of the names, a name that is given twice,
// a value that is not a constant, and a parameter that no statement names
// exit with 3, send nothing, and never show the value.
func TestParamFlagsRefuseAnError(t *testing.T) {
	rec := &recordingDB{}
	addr := startServer(t, rec)
	for _, args := range [][]string{
		{"-p", secret},
		{"-p"},
		{"-p", "$a=1", "-c", "SELECT $a"},
		{"-p", "A=1", "-c", "SELECT $A"},
		{"-p", "1a=1", "-c", "SELECT 1"},
		{"-p", "=" + secret, "-c", "SELECT 1"},
		{"-p", strings.Repeat("a", 64) + "=1", "-c", "SELECT $" + strings.Repeat("a", 64)},
		{"-p", "a=1", "--param", "a='" + secret + "'", "-c", "SELECT $a"},
		{"--param=a=1", "-p", "a=1", "-c", "SELECT $a"},
		{"-p", "a=now()", "-c", "SELECT $a"},
		{"-p", "a=$b", "-c", "SELECT $a"},
		{"-p", "a=b", "-c", "SELECT $a"},
		{"-p", "a='" + secret + "' || ''", "-c", "SELECT $a"},
		{"-p", "a=CAST('" + secret + "' AS INT64)", "-c", "SELECT $a"},
		{"-p", "a='" + secret + "'", "-c", "SELECT 1"},
		{"-p", "a='" + secret + "'", "-p", "b=1", "-c", "SELECT $b; SELECT $b"},
		{"-p", "a='" + secret + "'", "-c", ""},
		{"-p", "a='" + secret + "'"},
	} {
		var stdout, stderr bytes.Buffer
		code := Run(t.Context(), append([]string{"sql", "--addr", addr}, args...), IO{
			Stdin:     strings.NewReader("SELECT 1"),
			Stdout:    &stdout,
			Stderr:    &stderr,
			LookupEnv: noEnv,
		})
		if code != clidefs.ExitCode3 {
			t.Errorf("osmia sql %q exited with %d, want 3 (stderr=%q)", args, code.Code(), stderr.String())
		}
		if stderr.Len() == 0 || stdout.Len() != 0 {
			t.Errorf("osmia sql %q wrote %q to the standard output and %q to the standard error, want only an error", args, stdout.String(), stderr.String())
		}
		if strings.Contains(stderr.String(), secret) {
			t.Errorf("the error of osmia sql %q holds the value: %q", args, stderr.String())
		}
	}
	if len(rec.calls) != 0 {
		t.Fatalf("the refused runs sent %v", rec.calls)
	}
}

// Each statement goes with the parameters that it names, and with no other,
// in each request that takes parameters: Query, ExecuteTx, the Transaction
// stream, StartJob, ControlJob, and Control. ExecuteCatalogTx and Extend
// take none.
func TestSessionSendsEachStatementOnlyItsParameters(t *testing.T) {
	rec := &recordingDB{}
	addr := startServer(t, rec)
	script := strings.Join([]string{
		"SELECT $a",
		"SELECT $b, $a, $b",
		"SELECT '$a', \"$b\" /* $a */",
		"INSERT INTO t (id) VALUES ($b)",
		"START JOB DELETE FROM t WHERE id = $a",
		"PAUSE JOB $b",
		"KILL QUERY $a",
		"CREATE TABLE u (id INT64 DEFAULT $a, PRIMARY KEY (id))",
		"EXTEND ON w DELIVERY 'r'",
		"SELECT $c",
		"BEGIN",
		"SELECT $b",
		"UPDATE t SET v = $a WHERE id = $b",
		"COMMIT",
	}, ";")
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"sql", "--addr", addr, "-p", "a=1", "--param", "b='x'", "-c", script}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: noEnv,
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("exited with %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	want := []string{
		"Query:SELECT $a $a",
		"Query:SELECT $b, $a, $b $a,$b",
		"Query:SELECT '$a', \"$b\" /* $a */",
		"ExecuteTx:INSERT INTO t (id) VALUES ($b) $b",
		"StartJob:START JOB DELETE FROM t WHERE id = $a $a",
		"ControlJob:PAUSE JOB $b $b",
		"Control:KILL QUERY $a $a",
		"ExecuteCatalogTx:CREATE TABLE u (id INT64 DEFAULT $a, PRIMARY KEY (id))",
		"Extend:delivery w r",
		"Query:SELECT $c",
		"Transaction:BEGIN",
		"Transaction:SELECT $b $b",
		"Transaction:UPDATE t SET v = $a WHERE id = $b $a,$b",
		"Transaction:COMMIT",
	}
	if !slices.Equal(rec.calls, want) {
		t.Fatalf("calls =\n%s\nwant\n%s", strings.Join(rec.calls, "\n"), strings.Join(want, "\n"))
	}
	for _, ps := range rec.params {
		if a, ok := ps["a"]; ok && !proto.Equal(a, int64Value(1)) {
			t.Errorf("$a went as %v, want the INT64 1", a)
		}
		if b, ok := ps["b"]; ok && !proto.Equal(b, stringValue("x")) {
			t.Errorf("$b went as %v, want the STRING x", b)
		}
	}
}

// A statement that does not parse goes to the server with the parameters
// that it names, so that the server reports its syntax error, even when a
// parameter of -p is named by no statement.
func TestParamFlagsLeaveASyntaxErrorToTheServer(t *testing.T) {
	rec := &recordingDB{}
	addr := startServer(t, rec)
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"sql", "--addr", addr, "-p", "a=1", "-p", "unused=2", "-c", "SELEC $a;SELECT 1"}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: noEnv,
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("exited with %d, want 0 from the recording server (stderr=%q)", code.Code(), stderr.String())
	}
	if want := []string{"ExecuteTx:SELEC $a $a", "Query:SELECT 1"}; !slices.Equal(rec.calls, want) {
		t.Fatalf("calls = %v, want %v", rec.calls, want)
	}
}

// In the interactive mode, \param sets a parameter, \unset removes one or
// all, and \params writes them to the standard error. A ';' after the value
// ends it only outside a literal and a comment. A command that fails writes
// its error, without the value, and the session goes on. A line that begins
// with '\' in the middle of a statement is a part of the statement.
func TestInteractiveParamCommands(t *testing.T) {
	rec := &recordingDB{}
	addr := startServer(t, rec)
	input := strings.Join([]string{
		`\param a 1`,
		`SELECT $a, $b;`,
		`  \param b 'x;y';   -- a comment; with ';'`,
		`\param c 'z' -- ;`,
		`SELECT $a, $b, $c;`,
		`\params`,
		`\unset a`,
		`SELECT $a, $b;`,
		`\unset a`,
		`\unset *`,
		`SELECT $b;`,
		`\params`,
		`\param d now()`,
		`\param d CAST('` + secret + `' AS INT64)`,
		`\param d '` + secret + `'; 2`,
		`\param $d 1`,
		`\param d`,
		`\params x`,
		`\nothing`,
		`SELECT 1,`,
		`\param e 1`,
		`;`,
		`SELECT $d;`,
		`\param e 'last'`,
	}, "\n")
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"sql", "--addr", addr, "-p", "d=2"}, IO{
		Stdin:         strings.NewReader(input),
		Stdout:        &stdout,
		Stderr:        &stderr,
		StdinTerminal: true,
		LookupEnv:     noEnv,
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("exited with %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	want := []string{
		"Query:SELECT $a, $b $a",
		"Query:SELECT $a, $b, $c $a,$b,$c",
		"Query:SELECT $a, $b $b",
		"Query:SELECT $b",
		"ExecuteTx:SELECT 1,\n\\param e 1\n",
		"Query:\nSELECT $d",
	}
	if !slices.Equal(rec.calls, want) {
		t.Fatalf("calls =\n%q\nwant\n%q", rec.calls, want)
	}
	wantValues := []map[string]*osmiav1.Value{
		{"a": int64Value(1)},
		{"a": int64Value(1), "b": stringValue("x;y"), "c": stringValue("z")},
		{"b": stringValue("x;y")},
	}
	if len(rec.params) != len(wantValues) {
		t.Fatalf("the params of the calls are %v, want %v", rec.params, wantValues)
	}
	for i, ps := range rec.params {
		if len(ps) != len(wantValues[i]) {
			t.Fatalf("the params of the call %d are %v, want %v", i, ps, wantValues[i])
		}
		for name, v := range wantValues[i] {
			if !proto.Equal(ps[name], v) {
				t.Errorf("the call %d sent $%s = %v, want %v", i, name, ps[name], v)
			}
		}
	}
	errs := stderr.String()
	if !strings.Contains(errs, "$a = 1\n$b = 'x;y'\n$c = 'z' -- ;\n$d = 2\n") {
		t.Errorf("the standard error has no list of the parameters:\n%s", errs)
	}
	if !strings.Contains(errs, "no parameter is set\n") {
		t.Errorf("the standard error does not say that no parameter is set after \\unset *:\n%s", errs)
	}
	if strings.Contains(errs, secret) {
		t.Errorf("the standard error holds a value of a failed command:\n%s", errs)
	}
	// \unset a of an unset parameter, the four \param d, \param $d, \params x,
	// and \nothing.
	if errLines := strings.Count(errs, sqlName+": "); errLines != 8 {
		t.Errorf("the standard error has %d errors, want 8:\n%s", errLines, errs)
	}
	if strings.Contains(stdout.String(), "last") {
		t.Errorf("the standard output holds a value of \\param:\n%s", stdout.String())
	}
}

// A command at the end of the input without a line break runs too.
func TestInteractiveCommandAtTheEndOfTheInput(t *testing.T) {
	s, _ := startRecordingSession(t)
	var stderr bytes.Buffer
	s.errOut = &stderr
	code := runInteractive(t.Context(), s, bufio.NewReader(strings.NewReader(`\param a 'v'`)), IO{Stderr: &stderr})
	if code != clidefs.ExitCode0 {
		t.Fatalf("exited with %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	if p, ok := s.params["a"]; !ok || !proto.Equal(p.value, stringValue("v")) {
		t.Fatalf("after \\param at the end of the input, the parameters are %v, want $a = 'v'", s.params)
	}
}

// \param takes one expression, and at most one ';' after it, outside a
// literal and a comment. Only white space and comments follow that ';'. A
// \param that fails keeps the value that the parameter had, and its error
// does not hold the text of the value.
func TestParamCommandTakesOneExpressionAndOneSemicolon(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  *osmiav1.Value
	}{
		{`1`, int64Value(1)},
		{`1;`, int64Value(1)},
		{`1 ;  `, int64Value(1)},
		{`1; -- a comment; with ';'`, int64Value(1)},
		{`1 -- a comment; with ';'`, int64Value(1)},
		{`1; /* ; */`, int64Value(1)},
		{`'a;b';`, stringValue("a;b")},
		{`'a;' -- a comment`, stringValue("a;")},
		{`'a;;'`, stringValue("a;;")},
	} {
		s := &session{params: params{"x": {text: "7", value: int64Value(7)}}}
		if err := s.runCommand(`\param x ` + tc.value); err != nil {
			t.Errorf(`\param x %s: %v`, tc.value, err)
			continue
		}
		if got := s.params["x"].value; !proto.Equal(got, tc.want) {
			t.Errorf(`after \param x %s, $x = %v, want %v`, tc.value, got, tc.want)
		}
	}
	for _, value := range []string{
		`; 1`,
		`;1;`,
		`; 1;`,
		`1;;`,
		`1; ;`,
		`1;; -- a comment`,
		`;`,
		`; -- a comment`,
		`;;`,
		`1; 2`,
		`'` + secret + `';;`,
		`; '` + secret + `'`,
		`'` + secret + `'; '` + secret + `'`,
	} {
		s := &session{params: params{"x": {text: "7", value: int64Value(7)}}}
		err := s.runCommand(`\param x ` + value)
		if _, ok := errors.AsType[*statementError](err); !ok {
			t.Errorf(`\param x %s gave %v, want a *statementError`, value, err)
			continue
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf(`the error of \param x %s holds the value: %v`, value, err)
		}
		if p := s.params["x"]; p.text != "7" || !proto.Equal(p.value, int64Value(7)) {
			t.Errorf(`after \param x %s fails, $x = %s, want 7`, value, p.text)
		}
	}
}
