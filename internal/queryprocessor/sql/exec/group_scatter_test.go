package exec

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// shardTable returns a table of the columns cols, a Txn that holds each row
// of rows, and the Txns of n shards: the row i is in the shard shard(i).
func shardTable(t *testing.T, cols []catalog.Column, rows [][]types.Value, n int, shard func(i int) int) (*pageTestTxn, []*pageTestTxn) {
	t.Helper()
	tbl, all := memTable(t, cols, rows)
	at := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
	parts := make([]*pageTestTxn, n)
	for i := range parts {
		parts[i] = newPageTestTxn(oneTable{t: tbl})
	}
	for i, row := range rows {
		k, v, err := at.EncodeRow(row)
		if err != nil {
			t.Fatal(err)
		}
		if err := parts[shard(i)].Put(k, v); err != nil {
			t.Fatal(err)
		}
	}
	return all, parts
}

// A Group of a CROSS TENANT query over 2 shards gives the rows, and holds
// the working memory, of the Group over all the rows on one shard, also
// where the run on a shard apart would fail, or would hold more working
// memory than the run over all the rows: a sum of FLOAT64 that overflows on one shard alone, a min of
// STRING whose value on one shard is 1 MiB in each of 64 groups while the
// min of all the rows is 1 byte, and a key of JSON whose text on one shard
// is 1 MiB in each of 64 groups while its text on the other shard, which
// has the first rows, is 1 byte.
func TestAGroupOfShardsGivesTheResultOfOneShardWhereAPartDiffers(t *testing.T) {
	wide := strings.Repeat("z", 1<<20)
	wideOne := "1." + strings.Repeat("0", 1<<20)
	i64, f64, str, js := types.Of(types.Int64), types.Of(types.Float64), types.Of(types.String), types.Of(types.JSON)
	firstHalf := func(i int) int { return i / 64 }
	for _, c := range []struct {
		name  string
		cols  []catalog.Column
		rows  [][]types.Value
		shard func(int) int
		sql   string
	}{
		{
			name: "a sum of FLOAT64",
			cols: []catalog.Column{{Name: "f", Type: f64}},
			rows: [][]types.Value{
				{types.Int64Value(1), types.Float64Value(-1e308)},
				{types.Int64Value(2), types.Float64Value(1e308)},
				{types.Int64Value(3), types.Float64Value(1e308)},
			},
			shard: func(i int) int { return min(i, 1) },
			sql:   "SELECT sum(f) AS s, avg(f) AS a FROM t",
		},
		{
			name:  "a min of STRING",
			cols:  []catalog.Column{{Name: "k", Type: i64}, {Name: "s", Type: str}},
			rows:  groupRows(func(i int) types.Value { return types.StringValue([]string{"a", wide}[i/64]) }),
			shard: firstHalf,
			sql:   "SELECT k, min(s) AS m, approx_count_distinct(id) AS d FROM t GROUP BY k",
		},
		{
			name:  "a key of JSON",
			cols:  []catalog.Column{{Name: "k", Type: i64}, {Name: "j", Type: js}},
			rows:  groupRows(func(i int) types.Value { return typestest.JSON([]string{"1", wideOne}[i/64]) }),
			shard: firstHalf,
			sql:   "SELECT k, j, count(*) AS c FROM t GROUP BY k, j",
		},
	} {
		all, parts := shardTable(t, c.cols, c.rows, 2, c.shard)
		g := groupNode(t, all, c.sql)
		want := runGroupOn(t, all, g, nil, 0)
		if want.err != nil {
			t.Fatalf("%s: the Group on one shard fails: %v", c.name, want.err)
		}
		sharded := &groupExecutor{
			tx:              ShardedReadOnly(shardedTestSnap{testSnap: testSnap{tx: all}, views: viewsOf(t, parts)}),
			acct:            nil,
			lead:            nil,
			scanner:         nil,
			hasSubqueries:   false,
			excludingFenced: false,
			bucketsMade:     nil,
			runRows:         nil,
		}
		views, _ := sharded.shardViews(withTenant(groupNode(t, all, c.sql)), nil)
		got := runGroupOn(t, all, g, views, 0)
		if got.err != nil {
			t.Errorf("%s: the Group on 2 shards (%d views) fails: %v", c.name, len(views), got.err)
			continue
		}
		if !sameRows(got.rows, want.rows) || got.memory != want.memory {
			t.Errorf("%s: the Group on 2 shards gives other rows than on one shard, or holds %d bytes, not %d", c.name, got.memory, want.memory)
		}
	}
}

// groupRows returns 128 rows (id, k, v) of 64 groups k: the row i has the
// id i + 1, the key i % 64, and the value v(i).
func groupRows(v func(i int) types.Value) [][]types.Value {
	rows := make([][]types.Value, 128)
	for i := range rows {
		rows[i] = []types.Value{types.Int64Value(int64(i + 1)), types.Int64Value(int64(i % 64)), v(i)}
	}
	return rows
}
