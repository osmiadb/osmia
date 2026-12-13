package queryprocessor

import (
	"errors"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TestAnAssertionChecksTheCountOfItsStatement checks each condition at the
// count of the condition and one away from it, on both sides. A condition on
// a statement with no count is an invalid request.
func TestAnAssertionChecksTheCountOfItsStatement(t *testing.T) {
	count := func(n uint64) exec.Result { return exec.Result{Count: n} }
	for _, c := range []struct {
		a    Assertion
		kind statements.Kind
		res  exec.Result
		want reasons.Error
	}{
		{Assertion{}, statements.CreateTable, exec.Result{}, reasons.Error{}},
		{Assertion{}, statements.Update, count(3), reasons.Error{}},
		{Assertion{CountEq, 2}, statements.Update, count(1), reasons.AssertionFailed},
		{Assertion{CountEq, 2}, statements.Update, count(2), reasons.Error{}},
		{Assertion{CountEq, 2}, statements.Update, count(3), reasons.AssertionFailed},
		{Assertion{CountMin, 2}, statements.Update, count(1), reasons.AssertionFailed},
		{Assertion{CountMin, 2}, statements.Update, count(2), reasons.Error{}},
		{Assertion{CountMin, 2}, statements.Update, count(3), reasons.Error{}},
		{Assertion{CountMax, 2}, statements.Update, count(1), reasons.Error{}},
		{Assertion{CountMax, 2}, statements.Update, count(2), reasons.Error{}},
		{Assertion{CountMax, 2}, statements.Update, count(3), reasons.AssertionFailed},
		{Assertion{CountEq, 0}, statements.CreateTable, exec.Result{}, reasons.InvalidRequest},
		{Assertion{CountMax, 0}, statements.CreateTable, exec.Result{}, reasons.InvalidRequest},
	} {
		err := c.a.check(c.kind, c.res)
		if c.want == (reasons.Error{}) {
			if err != nil {
				t.Errorf("%+v on %s with %+v = %v, want nil", c.a, c.kind, c.res, err)
			}
			continue
		}
		wantReason(t, "check", err, c.want)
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
	if len(got) != 2 || got[0].Count != 1 || got[1].Count != 1 {
		t.Errorf("fit got the results %+v, want the count 1 of INSERT and of SELECT", got)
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
	failing := Step{SQL: "SELECT * FROM t", Assert: Assertion{CountEq, 1}}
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

// stepIndex returns the stepIndex of the metadata of e, or "" when e has
// none.
func stepIndex(t *testing.T, e *dberr.Error) string {
	t.Helper()
	ce := e.Wire("t")
	if len(ce.Details()) != 1 {
		t.Fatalf("the error %v has %d details, want 1", e, len(ce.Details()))
	}
	m, err := connectproto.UnmarshalErrorDetail(ce.Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	return m.(*errdetails.ErrorInfo).GetMetadata()["stepIndex"]
}
