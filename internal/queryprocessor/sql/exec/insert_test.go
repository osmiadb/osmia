package exec

import (
	"errors"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// metadataOf returns the metadata of e as the client gets it.
func metadataOf(t *testing.T, e *dberr.Error) map[string]string {
	t.Helper()
	details := e.Wire("t").Details()
	if len(details) == 0 {
		return nil
	}
	d, err := connectproto.UnmarshalErrorDetail(details[0])
	if err != nil {
		t.Fatal(err)
	}
	return d.(*errdetails.ErrorInfo).GetMetadata()
}

// items returns the array of n elements Struct(id INT64, v STRING), with the
// IDs from first, each with a value of size bytes.
func items(first, n, size int) types.Value {
	elems := make([]types.Value, n)
	for i := range elems {
		elems[i] = types.StructValue([]types.Value{types.Int64Value(int64(first + i)), types.StringValue(strings.Repeat("x", size))})
	}
	return types.ArrayValue(elems)
}

// A direct INSERT ... SELECT FROM unnest(<parameter>) writes each element of
// the array as the query gives it, so the working memory of the statement
// holds no row of the array: its peak does not grow with the number of the
// elements. An INSERT ... SELECT with WHERE runs its query to the end first,
// and holds each row until it writes them.
func TestADirectInsertFromUnnestHoldsNoRowOfTheArray(t *testing.T) {
	_, tx := memTable(t, []catalog.Column{{Name: "v", Type: types.Of(types.String)}}, nil)
	const direct = "INSERT INTO t (id, v) SELECT u.id, u.v FROM unnest($p1) AS u(id INT64, v STRING)"
	first := 1
	peak := func(sql string, n int) int64 {
		t.Helper()
		acct := newMemAcct(t, nil)
		res, err := Execute(tx, acct, planSQL(t, tx, sql, nil, false), bind.Values([]types.Value{items(first, n, 100)}...), &pageTestLeader{})
		if err != nil || res.Count != uint64(n) {
			t.Fatalf("%s with %d elements = %+v, %v", sql, n, res, err)
		}
		first += n
		return acct.PeakMemory()
	}
	small, large := peak(direct, 10), peak(direct, 1000)
	if large != small {
		t.Errorf("the peak of the working memory of a direct INSERT is %d bytes for 1000 elements and %d for 10, want the same", large, small)
	}
	held, more := peak(direct+" WHERE u.id > 0", 10), peak(direct+" WHERE u.id > 0", 1000)
	if more < held+990*100 {
		t.Errorf("the peak of the working memory of an INSERT with WHERE is %d bytes for 1000 elements and %d for 10, want it to hold each row", more, held)
	}
}

// An error of an element of a direct FROM unnest(<parameter>) of an INSERT
// or an EMIT names the element by rowIndex, counted from 0, and so does an
// error of a row of VALUES with two or more rows. A VALUES of one row, an
// INSERT ... SELECT whose query is not direct, and an error that is no
// error of a row have no rowIndex.
func TestAnErrorOfAnInputRowNamesTheRow(t *testing.T) {
	_, tx := memTable(t, []catalog.Column{{Name: "v", Type: types.Of(types.String)}}, nil)
	const direct = "INSERT INTO t (id, v) SELECT u.id, u.v FROM unnest($p1) AS u(id INT64, v STRING)"
	for _, c := range []struct {
		sql    string
		params []types.Value
		reason reasons.Error
		row    int
	}{
		{"INSERT INTO t (id, v) VALUES (1, 'a'), (2, 'b'), (1, 'c')", nil, reasons.UniqueViolation, 2},
		{"INSERT INTO t (id, v) VALUES (10, 'a'), (11, NULL)", nil, reasons.NotNullViolation, 1},
		{"INSERT INTO t (id, v) VALUES (12, NULL)", nil, reasons.NotNullViolation, -1},
		{direct, []types.Value{types.ArrayValue([]types.Value{items(5, 1, 1).Elems()[0], items(6, 1, 1).Elems()[0], items(5, 1, 1).Elems()[0]})}, reasons.UniqueViolation, 2},
		{direct + " WHERE u.id > 0", []types.Value{types.ArrayValue([]types.Value{items(5, 1, 1).Elems()[0], items(5, 1, 1).Elems()[0]})}, reasons.UniqueViolation, -1},
		{"INSERT INTO t (id, v) SELECT u.id, u.v FROM unnest($p1) AS u(id INT64, v STRING) LIMIT 1", []types.Value{items(7, 1, 1)}, reasons.Error{}, -1},
	} {
		_, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx, c.sql, nil, false), bind.Values(c.params...), &pageTestLeader{})
		if c.reason == (reasons.Error{}) {
			if err != nil {
				t.Errorf("%s = %v, want no error", c.sql, err)
			}
			continue
		}
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != c.reason {
			t.Errorf("%s = %v, want %s", c.sql, err, c.reason.Reason())
			continue
		}
		want := ""
		if c.row >= 0 {
			want = strconv.Itoa(c.row)
		}
		if got := metadataOf(t, e)["rowIndex"]; got != want {
			t.Errorf("%s: rowIndex = %q, want %q", c.sql, got, want)
		}
	}
}
