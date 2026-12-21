package rowwrite

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The unique constraint (n, s) of docs fails a call of Apply with
// UNIQUE_VIOLATION when, after all its changes, two rows of a tenant have
// the same n and the same s: a row and a row of an earlier call, or two
// rows of the call. Rows with NULL in s do not collide, and rows of two
// tenants do not collide. A call that moves the values among its rows, so
// that two rows have the same values only between its changes, passes, and
// the same changes in two calls fail.
func TestAUniqueConstraintChecksTheRowsAtTheEndOfACall(t *testing.T) {
	str := types.StringValue
	row := func(tbl codec.Table, id int64, s types.Value, n int64, tn string) []types.Value {
		r := []types.Value{types.Int64Value(id), s, types.Int64Value(n), types.ArrayValue(nil)}
		if tbl.Def.HasTenant() {
			r = append(r, str(tn))
		}
		return r
	}
	plain, tenanted := docs(t, 9, false), docs(t, 9, true)
	for _, c := range []struct {
		name string
		tbl  codec.Table
		// calls are the calls of Apply, each with the old and new rows of
		// its changes. A nil row is no row.
		calls [][][2][]types.Value
		// fails is the call that fails, counted from 0, or -1.
		fails int
	}{
		{"a row with the values of a row of an earlier call", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}},
			{{nil, row(plain, 2, str("a"), 1, "")}},
		}, 1},
		{"two rows with the same values in one call", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}, {nil, row(plain, 2, str("a"), 1, "")}},
		}, 0},
		{"rows with NULL", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, types.Null(), 1, "")}, {nil, row(plain, 2, types.Null(), 1, "")}},
			{{nil, row(plain, 3, types.Null(), 1, "")}},
		}, -1},
		{"rows with another value in one column", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}, {nil, row(plain, 2, str("a"), 2, "")}, {nil, row(plain, 3, str("b"), 1, "")}},
		}, -1},
		{"rows of two tenants", tenanted, [][][2][]types.Value{
			{{nil, row(tenanted, 1, str("a"), 1, "t1")}},
			{{nil, row(tenanted, 2, str("a"), 1, "t2")}},
		}, -1},
		{"two rows of one tenant", tenanted, [][][2][]types.Value{
			{{nil, row(tenanted, 1, str("a"), 1, "t1")}},
			{{nil, row(tenanted, 2, str("a"), 1, "t2")}},
			{{nil, row(tenanted, 3, str("a"), 1, "t2")}},
		}, 2},
		{"values that move among the rows of one call", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}, {nil, row(plain, 2, str("a"), 2, "")}},
			{{row(plain, 1, str("a"), 1, ""), row(plain, 1, str("a"), 2, "")}, {row(plain, 2, str("a"), 2, ""), row(plain, 2, str("a"), 3, "")}},
			{{row(plain, 2, str("a"), 3, ""), row(plain, 2, str("a"), 1, "")}, {row(plain, 1, str("a"), 2, ""), row(plain, 1, str("a"), 3, "")}},
		}, -1},
		{"a row that moves to another key with its values", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}},
			{{row(plain, 1, str("a"), 1, ""), row(plain, 5, str("a"), 1, "")}},
		}, -1},
		{"values that move among rows of two calls", plain, [][][2][]types.Value{
			{{nil, row(plain, 1, str("a"), 1, "")}, {nil, row(plain, 2, str("a"), 2, "")}},
			{{row(plain, 1, str("a"), 1, ""), row(plain, 1, str("a"), 2, "")}},
		}, 1},
	} {
		m := &memTxn{keys: map[string][]byte{}}
		failed := -1
		for i, call := range c.calls {
			changes := make([]Change, len(call))
			for j, ch := range call {
				changes[j].N = j
				if ch[0] != nil {
					changes[j].Old = storedRow(t, m, c.tbl, ch[0])
				}
				if ch[1] != nil {
					changes[j].New = encoded(t, c.tbl, ch[1])
				}
			}
			tbl := c.tbl
			if err := Apply(m, statement(t), &tbl, "the rows", changes...); err != nil {
				wantReason(t, c.name, err, reasons.UniqueViolation)
				failed = i
				break
			}
		}
		if failed != c.fails {
			t.Errorf("%s: the call %d failed, want %d", c.name, failed, c.fails)
		}
	}
}
