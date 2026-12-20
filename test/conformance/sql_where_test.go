package conformance

import (
	"math"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// A term of WHERE that compares a column of the primary key with an
// expression that reads no column narrows the range that the statement
// reads. Its evaluation still follows the order of AND: when a term before
// it is FALSE for every row, its error does not fail the statement. A term
// that the order reaches on a row fails the statement, and the failed batch
// writes nothing.
func TestATermOfWhereFailsOnlyWhereTheOrderOfAndReachesIt(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			const overflow = "9223372036854775807 + 1"
			minInt64 := int64Value(math.MinInt64)
			for _, q := range []struct {
				sql    string
				params []*osmiav1.Value
			}{
				{"SELECT id FROM items WHERE FALSE AND id = " + overflow, nil},
				{"SELECT id FROM items WHERE name = 'z' AND id = " + overflow, nil},
				{"SELECT id FROM items WHERE name = 'z' AND id > $p1 - 1", []*osmiav1.Value{minInt64}},
			} {
				cl.checkBoth(t, q.sql, q.params, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, false)
			}
			for _, step := range []*osmiav1.SqlStep{
				sqlStep("UPDATE items SET name = 'c' WHERE FALSE AND id = " + overflow),
				sqlStep("DELETE FROM items WHERE name = 'z' AND id < $p1 - 1", minInt64),
			} {
				if r := cl.batch(t, step)[0]; r.GetMatchedCount() != 0 || r.GetChangedCount() != 0 {
					t.Errorf("ExecuteTx of %s has counts (matched=%d changed=%d), want (0, 0)", step.GetSql(), r.GetMatchedCount(), r.GetChangedCount())
				}
			}
			want := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			for _, step := range []*osmiav1.SqlStep{
				sqlStep("SELECT id FROM items WHERE id = " + overflow),
				sqlStep("SELECT id FROM items WHERE qty = 5 AND id = " + overflow),
				sqlStep("UPDATE items SET name = 'c' WHERE id > $p1 - 1", minInt64),
				sqlStep("DELETE FROM items WHERE qty IS NULL AND id = " + overflow),
			} {
				cl.fails(t, want, sqlStep("UPDATE items SET name = 'changed'"), step)
			}
			cl.checkBoth(t, "SELECT * FROM items", nil, itemsColumns, []*osmiav1.Row{item(1, "a", nil), item(2, "b", ptr(5))}, false)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createItems))
		admin.batch(t, sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'a', NULL), (2, 'b', 5)"))
	})
}
