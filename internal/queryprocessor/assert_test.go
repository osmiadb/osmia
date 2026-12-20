package queryprocessor

import (
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TestAnAssertionChecksTheCountsOfItsStatement checks each condition on both
// matched_count and changed_count, axis applicability including INSERT vs
// INSERT ... ON CONFLICT DO UPDATE, and ASSERTION_FAILED metadata.
func TestAnAssertionChecksTheCountsOfItsStatement(t *testing.T) {
	mustParse := func(sql string) syntax.Statement {
		t.Helper()
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		return p.Statement
	}
	updateStmt := mustParse("UPDATE t SET name = 'a'")
	selectStmt := mustParse("SELECT * FROM t")
	insertStmt := mustParse("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)")
	doNothingStmt := mustParse("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL) ON CONFLICT (id) DO NOTHING")
	upsertStmt := mustParse("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL) ON CONFLICT (id) DO UPDATE SET name = excluded.name")
	createStmt := mustParse(createT)
	emitStmt := mustParse("EMIT INTO s (a) VALUES (1)")
	dlqInsertStmt := mustParse("INSERT INTO dead_letters(c) (a, _deliver_count) VALUES (1, 1)")

	eq := func(n uint64) opt.Val[CountBound] { return opt.Some(CountBound{Op: BoundEq, N: n}) }
	minB := func(n uint64) opt.Val[CountBound] { return opt.Some(CountBound{Op: BoundMin, N: n}) }
	maxB := func(n uint64) opt.Val[CountBound] { return opt.Some(CountBound{Op: BoundMax, N: n}) }
	mc := func(m, c uint64) exec.Result {
		return exec.Result{MatchedCount: opt.Some(m), ChangedCount: opt.Some(c)}
	}
	onlyM := func(m uint64) exec.Result { return exec.Result{MatchedCount: opt.Some(m)} }
	onlyC := func(c uint64) exec.Result { return exec.Result{ChangedCount: opt.Some(c)} }

	for _, c := range []struct {
		name        string
		a           Assertion
		stmt        syntax.Statement
		res         exec.Result
		want        reasons.Error
		wantMatched string
		hasMatched  bool
		wantChanged string
		hasChanged  bool
		wantInErr   string
		rejectInErr string
	}{
		{"empty on create", Assertion{}, createStmt, exec.Result{}, reasons.Error{}, "", false, "", false, "", ""},
		{"empty on update", Assertion{}, updateStmt, mc(3, 1), reasons.Error{}, "", false, "", false, "", ""},
		{"matched eq fail", Assertion{Matched: eq(2)}, updateStmt, mc(1, 0), reasons.AssertionFailed, "1", true, "0", true, "", ""},
		{"matched eq ok", Assertion{Matched: eq(2)}, updateStmt, mc(2, 0), reasons.Error{}, "", false, "", false, "", ""},
		{"matched min fail", Assertion{Matched: minB(2)}, updateStmt, mc(1, 1), reasons.AssertionFailed, "1", true, "1", true, "", ""},
		{"matched max fail", Assertion{Matched: maxB(2)}, updateStmt, mc(3, 2), reasons.AssertionFailed, "3", true, "2", true, "", ""},
		{"changed eq fail", Assertion{Changed: eq(1)}, updateStmt, mc(2, 0), reasons.AssertionFailed, "2", true, "0", true, "", ""},
		{"both ok", Assertion{Matched: eq(2), Changed: minB(1)}, updateStmt, mc(2, 1), reasons.Error{}, "", false, "", false, "", ""},
		{"both fail reports matched first", Assertion{Matched: eq(2), Changed: eq(2)}, updateStmt, mc(1, 0), reasons.AssertionFailed, "1", true, "0", true, "matched_count", "changed_count"},
		{"matched fails on select omits changedCount", Assertion{Matched: eq(2)}, selectStmt, onlyM(1), reasons.AssertionFailed, "1", true, "", false, "", ""},
		{"changed rejected on select", Assertion{Changed: eq(0)}, selectStmt, onlyM(0), reasons.InvalidRequest, "", false, "", false, "", ""},
		{"matched rejected on plain insert", Assertion{Matched: eq(0)}, insertStmt, onlyC(1), reasons.InvalidRequest, "", false, "", false, "", ""},
		{"changed checked on plain insert omits matchedCount", Assertion{Changed: eq(2)}, insertStmt, onlyC(1), reasons.AssertionFailed, "", false, "1", true, "", ""},
		{"matched rejected on do nothing", Assertion{Matched: eq(0)}, doNothingStmt, onlyC(0), reasons.InvalidRequest, "", false, "", false, "", ""},
		{"matched allowed on do update", Assertion{Matched: eq(1), Changed: eq(0)}, upsertStmt, mc(1, 0), reasons.Error{}, "", false, "", false, "", ""},
		{"matched rejected on emit", Assertion{Matched: eq(0)}, emitStmt, onlyC(1), reasons.InvalidRequest, "", false, "", false, "", ""},
		{"matched rejected on dlq insert", Assertion{Matched: eq(0)}, dlqInsertStmt, onlyC(1), reasons.InvalidRequest, "", false, "", false, "", ""},
		{"matched rejected on create", Assertion{Matched: eq(0)}, createStmt, exec.Result{}, reasons.InvalidRequest, "", false, "", false, "", ""},
		{"changed rejected on create", Assertion{Changed: maxB(0)}, createStmt, exec.Result{}, reasons.InvalidRequest, "", false, "", false, "", ""},
		{"invalid axis wins over failed bound", Assertion{Matched: eq(9), Changed: eq(0)}, selectStmt, onlyM(1), reasons.InvalidRequest, "", false, "", false, "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := c.a.check(c.stmt, c.res)
			if c.want == (reasons.Error{}) {
				if err != nil {
					t.Errorf("%+v = %v, want nil", c.a, err)
				}
				return
			}
			wantReason(t, "check", err, c.want)
			if c.want == reasons.AssertionFailed {
				de, ok := errors.AsType[*dberr.Error](err)
				md := errMetadata(t, de, ok)
				if got, ok := md["matchedCount"]; ok != c.hasMatched || got != c.wantMatched {
					t.Errorf("matchedCount = (%q, %v), want (%q, %v)", got, ok, c.wantMatched, c.hasMatched)
				}
				if got, ok := md["changedCount"]; ok != c.hasChanged || got != c.wantChanged {
					t.Errorf("changedCount = (%q, %v), want (%q, %v)", got, ok, c.wantChanged, c.hasChanged)
				}
				if c.wantInErr != "" && !strings.Contains(err.Error(), c.wantInErr) {
					t.Errorf("error = %q, want substring %q", err.Error(), c.wantInErr)
				}
				if c.rejectInErr != "" && strings.Contains(err.Error(), c.rejectInErr) {
					t.Errorf("error = %q, must not contain %q", err.Error(), c.rejectInErr)
				}
			}
		})
	}
}

// TestAFailedFitCommitsNothing runs a batch whose fit fails. The batch
// commits nothing, and ExecuteTx returns the error of fit.
func TestAFailedFitCommitsNothing(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createT))
	before := e.log.CommittedLSN()
	refused := dberr.New(reasons.SizeLimitExceeded, "the response is too large")
	var got []exec.Result
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"), step("SELECT * FROM t")}, func(res []exec.Result) error {
		got = res
		return refused
	}, nil)

	if !errors.Is(err, refused) {
		t.Errorf("ExecuteTx = %v, want the error of fit", err)
	}
	if len(got) != 2 || got[0].ChangedCount != opt.Some[uint64](1) || got[1].MatchedCount != opt.Some[uint64](1) {
		t.Errorf("fit got the results %+v, want changed_count 1 of INSERT and matched_count 1 of SELECT", got)
	}
	if after := e.log.CommittedLSN(); after != before {
		t.Errorf("the batch committed the entries from LSN %d up to LSN %d, want none", before+1, after)
	}
	checkRows(t, "SELECT after the refused batch", query(t, l, "SELECT * FROM t"), [][]types.Value{})
}

// TestTheErrorOfAStatementHasItsIndex checks that the error of a statement
// that fails, in the parse, in the run, or in its assertion, has the index
// of the statement in its batch. An error of fit has no index.
func TestTheErrorOfAStatementHasItsIndex(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createT))
	failing := Step{SQL: "SELECT * FROM t", Assert: Assertion{Matched: opt.Some(CountBound{Op: BoundEq, N: 1})}}
	for _, c := range []struct {
		name  string
		steps []Step
		fit   func([]exec.Result) error
		want  string
	}{
		{"a syntax error", []Step{step("SELECT * FROM t"), step("SELEC")}, nil, "1"},
		{"a missing table", []Step{step("SELECT * FROM t"), step("SELECT * FROM t"), step("SELECT * FROM missing")}, nil, "2"},
		{"a failed assertion", []Step{failing}, nil, "0"},
		{"a failed fit", []Step{step("SELECT * FROM t")}, func([]exec.Result) error {
			return dberr.New(reasons.SizeLimitExceeded, "the response is too large")
		}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := executeTx(l, t.Context(), tenant.Key{}, c.steps, c.fit, nil)
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok {
				t.Fatalf("ExecuteTx = %v, want an error of the list", err)
			}
			if got := stepIndex(t, e); got != c.want {
				t.Errorf("ExecuteTx = %v with stepIndex %q, want %q", err, got, c.want)
			}
		})
	}
}

// errMetadata returns the metadata of e.
func errMetadata(t *testing.T, e *dberr.Error, ok bool) map[string]string {
	t.Helper()
	if !ok {
		t.Fatal("expected *dberr.Error")
	}
	ce := e.Wire("t")
	if len(ce.Details()) != 1 {
		t.Fatalf("the error %v has %d details, want 1", e, len(ce.Details()))
	}
	m, err := connectproto.UnmarshalErrorDetail(ce.Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	return m.(*errdetails.ErrorInfo).GetMetadata()
}

// stepIndex returns the stepIndex of the metadata of e, or "" when e has
// none.
func stepIndex(t *testing.T, e *dberr.Error) string {
	t.Helper()
	return errMetadata(t, e, true)["stepIndex"]
}
