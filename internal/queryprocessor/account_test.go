package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A statement that holds a row for which WHERE holds counts its working-memory
// size: a SELECT that sorts adds SortRowOverhead and its ORDER BY key slots,
// a DELETE counts each row once, a changed UPDATE counts the row before, its
// raw-field metadata, and the row after, and an unchanged UPDATE counts
// nothing without RETURNING and only the row before with RETURNING. Execute
// keeps the rows of the result of a SELECT, and counts them with
// CollectedRowSize. The account of the transaction counts the content of its
// record of the reads after each statement.
func TestTheAccountOfAStatementCountsTheRowsThatItHolds(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	fill(t, l, 50)
	tbl := tableOf(t, l, "t")
	tx := begin(t, l)
	var held, rawMeta, sorted, values, ids int64
	span := catalog.RowSpan(tbl.ID)
	err := tx.Scan(nil, span.Start, span.End, func(key, value []byte) error {
		st, err := (codec.Table{TableRef: catalog.TableRef{Def: tbl}}).DecodeStored(key, value)
		var row []types.Value
		var kv codec.KVRow
		if err == nil {
			if kv, err = st.Row(nil, codec.Every()); err == nil {
				row = kv.Values()
			}
		}
		if err == nil && row[0].AsInt64() <= 25 {
			r := int64(account.RowMemorySize(len(key)+len(value), row))
			held += r
			rawMeta += int64(kv.RawMetaBytes())
			sorted += int64(account.SortRowOverhead) + r + int64(account.ValueSlotBytes)
			values += int64(account.CollectedRowSize(row))
			ids += int64(account.CollectedRowSize(row[:1]))
		}
		return err
	})
	if err != nil || held == 0 {
		t.Fatalf("the scan of t = %v with %d bytes of rows up to 25, want rows", err, held)
	}
	for i, c := range []struct {
		sql  string
		want int64
	}{
		{"SELECT * FROM t WHERE id <= 25 ORDER BY s", sorted + values},
		{"SELECT * FROM t WHERE id <= 25 ORDER BY id", values},
		{"SELECT id FROM t WHERE id <= 25", ids},
		{"SELECT id FROM t WHERE id <= 25 ORDER BY s", sorted + ids},
		{"SELECT 1", int64(account.CollectedRowSize([]types.Value{types.Int64Value(1)}))},
		{"UPDATE t SET s = s WHERE id <= 25", 0},
		{"UPDATE t SET s = s WHERE id <= 25 RETURNING id", held + ids},
		{"UPDATE t SET s = 'x' || substring(s, 2) WHERE id <= 25", 2*held + rawMeta},
		{"DELETE FROM t WHERE id <= 25", held},
	} {
		parsed, err := parse(c.sql, statements.RpcTransaction, tenant.Key{}, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		st, err := tx.BeginStatement(i)
		if err != nil {
			t.Fatal(err)
		}
		pr, err := (&plancache.Cache{}).Prepare(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil, boundParamValues(nil))
		p := pr.Plan
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if _, err := exec.Execute(tx, st, p, nil, nil); err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if st.Memory() != c.want {
			t.Errorf("the account of %s counts %d bytes of rows, want %d", c.sql, st.Memory(), c.want)
		}
		if err := tx.Recount(); err != nil {
			t.Errorf("after %s: %v", c.sql, err)
		}
	}
}
