package exec

import (
	"errors"
	"fmt"
	"maps"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ON ROW ERROR SKIP catches the errors of the value, of the size, and of
// the constraints and the links of one input row, also inside an
// rowwrite.RowError, and no
// error of a limit of the statement or of the transaction, of the request,
// of a conflict, or of a defect.
func TestTheErrorsThatARowCatches(t *testing.T) {
	limit := func(v string) error {
		return dberr.New(reasons.SizeLimitExceeded, "too large", dberr.Field(reasons.MetadataLimit, dberr.ConstMsg(v)))
	}
	for _, c := range []struct {
		err   error
		catch bool
	}{
		{dberr.New(reasons.InvalidValue, "m"), true},
		{dberr.New(reasons.ValueOutOfRange, "m"), true},
		{dberr.New(reasons.DivisionByZero, "m"), true},
		{dberr.New(reasons.TenantMismatch, "m"), true},
		{dberr.New(reasons.NotNullViolation, "m"), true},
		{dberr.New(reasons.CheckViolation, "m"), true},
		{dberr.New(reasons.UniqueViolation, "m"), true},
		{dberr.New(reasons.ReferenceViolation, "m"), true},
		{dberr.New(reasons.NamedEventExists, "m"), true},
		{dberr.New(reasons.DependentsExist, "m"), true},
		{limit("computed_value"), true},
		{limit("row"), true},
		{limit("event"), true},
		{limit("row_delete_writes"), true},
		{&rowwrite.RowError{Row: 3, Err: dberr.New(reasons.CheckViolation, "m")}, true},
		{fmt.Errorf("evaluate: %w", dberr.New(reasons.DivisionByZero, "m")), true},
		{limit("statement_memory"), false},
		{limit("request"), false},
		{limit("response"), false},
		{limit("shared_data_size"), false},
		{limit("fill_buckets"), false},
		{dberr.New(reasons.SizeLimitExceeded, "m"), false},
		{dberr.New(reasons.TxTooLarge, "m"), false},
		{dberr.New(reasons.BufferFull, "m"), false},
		{dberr.New(reasons.TenantQuotaExceeded, "m"), false},
		{dberr.New(reasons.InvalidRequest, "m"), false},
		{dberr.New(reasons.TypeMismatch, "m"), false},
		{dberr.New(reasons.ObjectNotFound, "m"), false},
		{dberr.New(reasons.AssertionFailed, "m"), false},
		{dberr.New(reasons.TxConflict, "m"), false},
		{dberr.New(reasons.SnapshotExpired, "m"), false},
		{dberr.Internal(errors.New("a defect")), false},
		{errors.New("no error of the DB"), false},
	} {
		if got := isRowCatchableError(c.err); got != c.catch {
			t.Errorf("isRowCatchableError(%v) = %v, want %v", c.err, got, c.catch)
		}
	}
}

// The collector of the RowErrors keeps the failures of the rows that it
// catches in the order of the rows, without stepIndex and rowIndex, and
// counts each in the working memory of the statement. It returns another
// error as it is, and refuses a row that is not after the last one.
func TestTheRowErrorCollectorKeepsTheRowsInOrder(t *testing.T) {
	acct := newMemAcct(t, nil)
	c := rowErrorCollector{acct: acct}
	failures := []error{
		&rowwrite.RowError{Row: 1, Err: dberr.New(reasons.CheckViolation, "the row breaks the CHECK constraint c", dberr.Field(reasons.MetadataConstraint, "c"), dberr.Field(reasons.MetadataRowIndex, "1"))},
		dberr.New(reasons.DivisionByZero, "the division at the offset 3 divides by 0", dberr.Field(reasons.MetadataStepIndex, "0")),
	}
	for i, err := range failures {
		if err := c.Add(uint32(2*i+1), err); err != nil {
			t.Fatalf("Add of the row %d: %v", 2*i+1, err)
		}
	}
	want := []dberr.RowError{
		{RowIndex: 1, Reason: reasons.CheckViolation, Message: "the row breaks the CHECK constraint c", Metadata: map[string]string{"constraint": "c"}},
		{RowIndex: 3, Reason: reasons.DivisionByZero, Message: "the division at the offset 3 divides by 0"},
	}
	if !equalRowErrors(c.recorded, want) {
		t.Errorf("the collector holds %+v, want %+v", c.recorded, want)
	}
	if got, want := acct.Memory(), int64(account.RowErrorMemorySize(want[0])+account.RowErrorMemorySize(want[1])); got != want {
		t.Errorf("the working memory is %d bytes, want %d", got, want)
	}
	fatal := dberr.New(reasons.TxTooLarge, "m")
	if err := c.Add(5, fatal); !errors.Is(err, fatal) || len(c.recorded) != 2 {
		t.Errorf("Add of TX_TOO_LARGE = %v with %d RowErrors, want the error itself and no RowError", err, len(c.recorded))
	}
	for _, row := range []uint32{3, 2} {
		if err := c.Add(row, dberr.New(reasons.InvalidValue, "m")); reasonOf(err) != reasons.Internal {
			t.Errorf("Add of the row %d after the row 3 = %v, want INTERNAL", row, err)
		}
	}
	if err := c.Add(9, dberr.New(reasons.SizeLimitExceeded, "m", dberr.Field(reasons.MetadataLimit, "row"), dberr.Field(reasons.MetadataObjectType, "a value of the data"))); reasonOf(err) != reasons.Internal {
		t.Errorf("Add of an error with a value outside the list of its field = %v, want INTERNAL", err)
	}
}

// The collectors refuse a RowError and a returned row with
// SIZE_LIMIT_EXCEEDED of the working memory of the statement when it is
// full, which ON ROW ERROR SKIP does not catch, and count 4 bytes for each
// returned row.
func TestTheCollectorsStopAtTheWorkingMemory(t *testing.T) {
	acct := newMemAcct(t, nil)
	re := dberr.New(reasons.CheckViolation, "the row breaks the CHECK constraint c", dberr.Field(reasons.MetadataConstraint, "c"))
	size := account.RowErrorMemorySize(dberr.RowError{Reason: reasons.CheckViolation, Message: re.Error(), Metadata: map[string]string{"constraint": "c"}})
	if err := acct.Hold(account.MemoryMax - size - 2*account.ReturnedRowIndexBytes); err != nil {
		t.Fatal(err)
	}
	errs := rowErrorCollector{acct: acct}
	if err := errs.Add(0, re); err != nil {
		t.Fatalf("Add of the RowError that fills the working memory: %v", err)
	}
	indices := returnedIndicesCollector{acct: acct}
	for _, row := range []uint32{1, 2} {
		if err := indices.Add(row); err != nil {
			t.Fatalf("Add of the returned row %d: %v", row, err)
		}
	}
	if acct.Memory() != account.MemoryMax {
		t.Errorf("the working memory is %d bytes, want %d", acct.Memory(), account.MemoryMax)
	}
	err := errs.Add(4, re)
	wantStatementMemoryLimit(t, "a RowError over the working memory", err)
	if isRowCatchableError(err) || len(errs.recorded) != 1 {
		t.Errorf("the RowError over the working memory is caught %v, with %d RowErrors, want not caught and one RowError", isRowCatchableError(err), len(errs.recorded))
	}
	wantStatementMemoryLimit(t, "a returned row over the working memory", indices.Add(5))
	if len(indices.indices) != 2 {
		t.Errorf("the collector holds %v, want the rows 1 and 2", indices.indices)
	}
}

// The collector of the returned rows keeps their input rows in order, and
// refuses a row that is not after the last one.
func TestTheReturnedRowsAreInTheOrderOfTheInputRows(t *testing.T) {
	c := returnedIndicesCollector{acct: newMemAcct(t, nil)}
	for _, row := range []uint32{0, 2, 7} {
		if err := c.Add(row); err != nil {
			t.Fatal(err)
		}
	}
	for _, row := range []uint32{7, 1} {
		if err := c.Add(row); reasonOf(err) != reasons.Internal {
			t.Errorf("Add of the row %d after the row 7 = %v, want INTERNAL", row, err)
		}
	}
	if fmt.Sprint(c.indices) != "[0 2 7]" {
		t.Errorf("the collector holds %v, want [0 2 7]", c.indices)
	}
}

// mergeRowErrors merges two lists in the order of their input rows, and
// refuses an input row with two RowErrors and a list out of order. It
// agrees with a merge that sorts the union.
func TestMergeRowErrorsKeepsTheOrderOfTheRows(t *testing.T) {
	rows := func(ns ...uint32) []dberr.RowError {
		out := make([]dberr.RowError, len(ns))
		for i, n := range ns {
			out[i] = dberr.RowError{RowIndex: n, Reason: reasons.InvalidValue}
		}
		return out
	}
	indexes := func(res []dberr.RowError) []uint32 {
		out := make([]uint32, len(res))
		for i, re := range res {
			out[i] = re.RowIndex
		}
		return out
	}
	for mask := range 1 << 8 {
		var a, b []uint32
		for n := range uint32(8) {
			if mask&(1<<n) != 0 {
				a = append(a, n)
			} else if n%3 != 0 {
				b = append(b, n)
			}
		}
		got, err := mergeRowErrors(rows(a...), rows(b...))
		if err != nil {
			t.Fatalf("merge %v and %v: %v", a, b, err)
		}
		want := make([]uint32, 0, 8)
		for n := range uint32(8) {
			if mask&(1<<n) != 0 || n%3 != 0 {
				want = append(want, n)
			}
		}
		if fmt.Sprint(indexes(got)) != fmt.Sprint(want) {
			t.Errorf("merge %v and %v = %v, want %v", a, b, indexes(got), want)
		}
	}
	for _, c := range [][2][]uint32{{{1, 3}, {3}}, {{2, 1}, nil}, {nil, {4, 4}}} {
		if _, err := mergeRowErrors(rows(c[0]...), rows(c[1]...)); reasonOf(err) != reasons.Internal {
			t.Errorf("merge %v and %v = %v, want INTERNAL", c[0], c[1], err)
		}
	}
}

// An error of a row of VALUES with two or more rows that divides by 0 names
// the row by rowIndex, as the other errors of the value of a row do.
func TestADivisionByZeroOfAnInputRowNamesTheRow(t *testing.T) {
	_, tx := memTable(t, []catalog.Column{{Name: "v", Type: types.Of(types.String)}}, nil)
	const sql = "INSERT INTO t (id, v) VALUES (1, 'a'), (2 / 0, 'b')"
	_, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx, sql, nil, false), bind.Values(), &pageTestLeader{})
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.DivisionByZero {
		t.Fatalf("%s = %v, want DIVISION_BY_ZERO", sql, err)
	}
	if got := metadataOf(t, e)["rowIndex"]; got != "1" {
		t.Errorf("rowIndex = %q, want 1", got)
	}
}

// equalRowErrors reports whether a and b hold the same RowErrors.
func equalRowErrors(a, b []dberr.RowError) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].RowIndex != b[i].RowIndex || a[i].Reason != b[i].Reason || a[i].Message != b[i].Message || !maps.Equal(a[i].Metadata, b[i].Metadata) {
			return false
		}
	}
	return true
}
