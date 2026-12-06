package exec

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// seed is the seed of the random values of the tests of this file, so that
// each run checks the same values.
const seed = 0x636f6c62617463

// colTable returns the Append-Only table t (at TIMESTAMP, n Nullable(INT64),
// s Nullable(STRING), pad Nullable(STRING), TIME INDEX (at)).
func colTable(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	tbl.AppendOnly = true
	n, _ := types.NullableOf(types.Of(types.Int64))
	s, _ := types.NullableOf(types.Of(types.String))
	for _, c := range []catalog.Column{{Name: "at", Type: types.Of(types.Timestamp)}, {Name: "n", Type: n}, {Name: "s", Type: s}, {Name: "pad", Type: s}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.TimeIndexColumn = 1
	return tbl
}

// colRow is a row of a colTxn: its time, its sequence number, and its
// canonical value.
type colRow struct {
	time  int64
	seq   uint64
	value []byte
}

// canonical returns the canonical value of the row values of def.
func canonical(def *catalog.Table, values []types.Value) []byte {
	idx := make([]int, len(def.Columns))
	for i := range idx {
		idx[i] = i
	}
	slices.SortFunc(idx, func(a, b int) int { return cmp.Compare(def.Columns[a].ID, def.Columns[b].ID) })
	var out []byte
	for _, pos := range idx {
		v := values[pos]
		if v.IsNull() {
			continue
		}
		p := access.EqualPayloads(def.Columns[pos], []types.Value{v})[0]
		out = binary.AppendUvarint(out, uint64(def.Columns[pos].ID))
		out = binary.AppendUvarint(out, uint64(len(p)+1))
		out = append(out, p...)
	}
	return out
}

// colTxn is a transaction of the tests that holds the rows of one
// Append-Only table, with no tenant column. Its scans start after the place
// of After, as the Columnar Store does, and give the rows in batches of
// batch rows, and count the rows that they gave in gave. It
// keeps the ranges of the reads that a statement records, and the columns
// of each scan.
type colTxn struct {
	*pageTestTxn
	def     *catalog.Table
	rows    []colRow
	batch   int
	gave    int
	reads   [][2][]byte
	columns [][]uint32
}

// newColTxn returns a colTxn of the table def with the rows of values, at
// the sequence numbers from 1 in their order.
func newColTxn(def *catalog.Table, batch int, values ...[]types.Value) *colTxn {
	c := &colTxn{pageTestTxn: newPageTestTxn(oneTable{t: def}), def: def, batch: batch}
	for i, v := range values {
		c.rows = append(c.rows, colRow{time: v[0].AsTimestamp().Micros(), seq: uint64(i + 1), value: canonical(def, v)})
	}
	return c
}

func (c *colTxn) RecordReadRange(_ txn.Source, lower, upper []byte) error {
	c.reads = append(c.reads, [2][]byte{bytes.Clone(lower), bytes.Clone(upper)})
	return nil
}

func (c *colTxn) ScanColumnar(def *catalog.Table, o txn.ColumnarScan, fn func(txn.ColumnarBatch) error) error {
	c.columns = append(c.columns, o.Columns)
	var rows []colRow
	for _, r := range c.rows {
		after := true
		if o.After {
			k := cmp.Or(cmp.Compare(r.time, o.AfterTime), cmp.Compare(r.seq, o.AfterSeq))
			after = (k > 0 && !o.Reverse) || (k < 0 && o.Reverse)
		}
		if def.ID == c.def.ID && r.time >= o.TimeMin && r.time <= o.TimeMax && after {
			rows = append(rows, r)
		}
	}
	slices.SortStableFunc(rows, func(a, b colRow) int { return cmp.Or(cmp.Compare(a.time, b.time), cmp.Compare(a.seq, b.seq)) })
	if o.Reverse {
		slices.Reverse(rows)
	}
	for at := 0; at < len(rows); at += c.batch {
		var b txn.ColumnarBatch
		for _, r := range rows[at:min(at+c.batch, len(rows))] {
			b.Tenants, b.Times, b.Seqs, b.Values = append(b.Tenants, ""), append(b.Times, r.time), append(b.Seqs, r.seq), append(b.Values, r.value)
		}
		c.gave += len(b.Times)
		if o.Select != nil {
			idx, err := o.Select(b)
			if err != nil {
				return err
			}
			var kept txn.ColumnarBatch
			for _, i := range idx {
				kept.Tenants, kept.Times, kept.Seqs, kept.Values = append(kept.Tenants, ""), append(kept.Times, b.Times[i]), append(kept.Seqs, b.Seqs[i]), append(kept.Values, b.Values[i])
			}
			b = kept
		}
		if len(b.Times) == 0 {
			continue
		}
		if err := fn(b); err != nil {
			return err
		}
	}
	return nil
}

// micros is the TIMESTAMP sec seconds after the Unix epoch.
func micros(sec int64) types.Value {
	ts, _ := timeval.TimestampFromMicros(sec * 1_000_000)
	return types.TimestampValue(ts)
}

// randomColRows returns n rows of colTable with random values, at the
// seconds from 0 up to span.
func randomColRows(r *rand.Rand, n int, span int64) [][]types.Value {
	out := make([][]types.Value, n)
	for i := range out {
		row := []types.Value{micros(r.Int64N(span)), types.Null(), types.Null(), types.Null()}
		if r.IntN(5) != 0 {
			row[1] = types.Int64Value(r.Int64N(20) - 5)
		}
		if r.IntN(5) != 0 {
			row[2] = types.StringValue(string(rune('a' + r.IntN(4))))
		}
		out[i] = row
	}
	return out
}

// bindPlan returns the plan of the statement sql over the table tbl, with
// the parameters params.
func bindPlan(t *testing.T, tbl *catalog.Table, sql string, params ...types.Value) plan.Plan {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	typs := make([]types.Type, len(params))
	for i, v := range params {
		var err error
		if typs[i], err = types.TypeOf(v); err != nil {
			t.Fatal(err)
		}
	}
	c := oneTable{t: tbl}
	s, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Params: typs})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	return plan.Build(s)
}

// statementAcct returns the account of a statement of a test.
func statementAcct(t *testing.T) *account.Statement {
	return account.NewRequest(t.Context(), tenant.ID{}, account.User).Transaction(func() error { return nil }).Statement()
}

// randomCondition returns a condition on the columns n, s, and at of
// colTable of the forms that a scan evaluates by column, with depth levels
// of AND, OR, and NOT at most.
func randomCondition(r *rand.Rand, depth int) string {
	if depth > 0 && r.IntN(3) == 0 {
		switch r.IntN(3) {
		case 0:
			return fmt.Sprintf("(%s AND %s)", randomCondition(r, depth-1), randomCondition(r, depth-1))
		case 1:
			return fmt.Sprintf("(%s OR %s)", randomCondition(r, depth-1), randomCondition(r, depth-1))
		}
		return fmt.Sprintf("NOT (%s)", randomCondition(r, depth-1))
	}
	ops := []string{"=", "<>", "<", "<=", ">", ">=", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"}
	op := ops[r.IntN(len(ops))]
	k := func() string {
		if r.IntN(8) == 0 {
			return "NULL"
		}
		return fmt.Sprint(r.IntN(20) - 5)
	}
	switch r.IntN(9) {
	case 0:
		return fmt.Sprintf("n %s %s", op, k())
	case 1:
		return fmt.Sprintf("%s %s n", k(), op)
	case 2:
		return []string{"n IS NULL", "n IS NOT NULL", "s IS NULL", "s IS NOT NULL"}[r.IntN(4)]
	case 3:
		not := []string{"", "NOT "}[r.IntN(2)]
		return fmt.Sprintf("n %sIN (%s, %s, %s)", not, k(), k(), k())
	case 4:
		not := []string{"", "NOT "}[r.IntN(2)]
		return fmt.Sprintf("n %sBETWEEN %s AND %s", not, k(), k())
	case 5:
		return fmt.Sprintf("s %s '%c'", op, rune('a'+r.IntN(5)))
	case 6:
		return fmt.Sprintf("at %s TIMESTAMP '1970-01-01T00:00:00Z' + INTERVAL '%d seconds'", op, r.IntN(100))
	case 7:
		return fmt.Sprintf("n %s n", op)
	}
	return fmt.Sprintf("n %s ?", op)
}

// A WHERE of the forms that a scan of an Append-Only table evaluates by
// column selects the rows of a ColBatch for which its evaluation on each row
// gives TRUE, for random conditions and rows, with and without NULL.
func TestAWhereByColumnSelectsTheRowsOfItsEvaluationOnEachRow(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 11))
	tbl := colTable(t)
	for range 400 {
		cond := randomCondition(r, 3)
		param := types.Int64Value(r.Int64N(20) - 5)
		var params []types.Value
		for range strings.Count(cond, "?") {
			params = append(params, param)
		}
		p := bindPlan(t, tbl, "SELECT n FROM t WHERE "+cond, params...)
		s := plan.Scans(p)[0]
		env := &bind.Env{Params: params, Work: statementAcct(t)}
		pred, cols, rest := pushdown(s.Time.Where, len(tbl.Columns), env)
		if pred == nil || len(rest) > 0 {
			t.Fatalf("%s: the scan evaluates %d terms by row, want none", cond, len(rest))
		}
		rows := randomColRows(r, 50, 100)
		b := colBatchOf(tbl, rows)
		if err := selectRows(pred, b, env); err != nil {
			t.Fatalf("%s: %v", cond, err)
		}
		var want []uint16
		for i, row := range rows {
			ok, err := allHold(s.Time.Where, row, env)
			if err != nil {
				t.Fatal(err)
			}
			if ok {
				want = append(want, uint16(i))
			}
		}
		if !slices.Equal(b.Sel, want) {
			t.Fatalf("%s with ? = %v: the selection by column is %v, want %v", cond, param, b.Sel, want)
		}
		for _, pos := range cols {
			if pos >= len(tbl.Columns) {
				t.Fatalf("%s: the columns of the selection %v are not of the table", cond, cols)
			}
		}
	}
}

// colBatchOf returns the ColBatch of the rows of colTable, with every column
// decoded, as a scan gives it.
func colBatchOf(def *catalog.Table, rows [][]types.Value) *access.ColBatch {
	b := &access.ColBatch{Len: len(rows), Cols: make([]*access.Vector, len(def.Columns))}
	for pos, c := range def.Columns {
		v := &access.Vector{Kind: c.Type.Kind()}
		for _, row := range rows {
			v.Null = append(v.Null, row[pos].IsNull())
			v.Values = append(v.Values, row[pos])
			if access.IntKind(v.Kind) {
				x := int64(0)
				if !row[pos].IsNull() {
					x = access.IntOf(row[pos])
				}
				v.Ints = append(v.Ints, x)
			}
		}
		b.Cols[pos] = v
	}
	for i, row := range rows {
		b.Sel = append(b.Sel, uint16(i))
		b.Times = append(b.Times, row[0].AsTimestamp().Micros())
		b.Seqs = append(b.Seqs, uint64(i+1))
		b.Bytes = append(b.Bytes, 1)
	}
	return b
}

// A WHERE whose term the scan cannot evaluate by column ends the prefix
// there: the terms after it are evaluated on each row, as a Filter does,
// also a term of the forms of the evaluation by column. A fixed value whose
// computation fails ends the prefix too, so that the row evaluation of the
// term raises its error only for a row that reaches the term.
func TestTheTermsAfterOneThatAScanCannotEvaluateByColumnStayRowTerms(t *testing.T) {
	tbl := colTable(t)
	for _, tc := range []struct {
		where  string
		pushed int
	}{
		{"n > 1 AND s = 'a'", 2},
		{"n > 1 AND s || 'x' = 'ax' AND n < 5", 1},
		{"s || 'x' = 'ax' AND n > 1", 0},
		{"n > 1 AND n < 1 / 0 AND s = 'a'", 1},
		{"n > 1 AND n IN (SELECT 1) AND s = 'a'", 1},
	} {
		s := plan.Scans(bindPlan(t, tbl, "SELECT n FROM t WHERE "+tc.where))[0]
		_, _, rest := pushdown(s.Time.Where, len(tbl.Columns), &bind.Env{Work: statementAcct(t)})
		if got := len(s.Time.Where) - len(rest); got != tc.pushed {
			t.Errorf("%s: the scan evaluates %d terms by column, want %d", tc.where, got, tc.pushed)
		}
	}
}

// executeRows runs the plan p on tx, and returns the text of its rows.
func executeRows(t *testing.T, tx Txn, p plan.Plan) []string {
	t.Helper()
	res, err := Execute(tx, statementAcct(t), p, nil, &pageTestLeader{})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	out := make([]string, len(res.Rows))
	for i, row := range res.Rows {
		parts := make([]string, len(row))
		for j, v := range row {
			parts[j] = fmt.Sprintf("%v", v)
		}
		out[i] = strings.Join(parts, "|")
	}
	return out
}

// A grouped query that reads an Append-Only table alone groups the rows by
// column into the same rows as the general way, which it takes when a term
// of its WHERE is evaluated on each row: the same groups, in the same order,
// with the same aggregates.
func TestAGroupByColumnGivesTheRowsOfTheGeneralGroup(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 12))
	tbl := colTable(t)
	tx := newColTxn(tbl, 64, randomColRows(r, 700, 20_000)...)
	for _, q := range []string{
		"SELECT date_trunc('hour', at) AS h, count(*), sum(n), avg(n), min(s), max(n), percentile(n, 0.25) FROM t WHERE %s GROUP BY date_trunc('hour', at)",
		"SELECT time_bucket(INTERVAL '10 minutes', at), s, count(n), count(DISTINCT n) FROM t WHERE %s GROUP BY time_bucket(INTERVAL '10 minutes', at), s",
		"SELECT date_part('minute', at), max(at), min(at) FROM t WHERE %s GROUP BY date_part('minute', at)",
		"SELECT count(*), sum(n) FROM t WHERE %s",
		"SELECT s, count(*) FROM t WHERE %s GROUP BY s HAVING count(*) > 10",
	} {
		for _, cond := range []string{"n > 2 OR s IS NULL", "n NOT IN (1, 2, 3) AND at < TIMESTAMP '1970-01-01T04:00:00Z'", "TRUE"} {
			fast := bindPlan(t, tbl, fmt.Sprintf(q, cond))
			general := bindPlan(t, tbl, fmt.Sprintf(q, cond+" AND uuidv7() IS NOT NULL"))
			got, want := executeRows(t, tx, fast), executeRows(t, tx, general)
			if len(want) == 0 || !slices.Equal(got, want) {
				t.Fatalf("%s: by column %v, want %v", fmt.Sprintf(q, cond), got, want)
			}
		}
	}
}

// A scan in the order of the TIME INDEX with LIMIT stops after the batch of
// its last row: in reverse for ORDER BY DESC, and with a WHERE that the scan
// evaluates by column. The rows are those of the sort of every row.
func TestALimitInTheOrderOfTheTimeIndexStopsTheScan(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 13))
	tbl := colTable(t)
	rows := randomColRows(r, 1000, 1_000_000)
	for _, tc := range []struct {
		sql      string
		maxGave  int
		fullSort string
	}{
		{"SELECT at, n FROM t ORDER BY at DESC LIMIT 5", 10, "SELECT at, n FROM t ORDER BY at DESC, n"},
		{"SELECT at, n FROM t ORDER BY at LIMIT 5", 10, "SELECT at, n FROM t ORDER BY at, n"},
		{"SELECT at, n FROM t WHERE n > 10 ORDER BY at DESC LIMIT 3", 100, "SELECT at, n FROM t WHERE n > 10 ORDER BY at DESC, n"},
	} {
		tx := newColTxn(tbl, 10, rows...)
		got := executeRows(t, tx, bindPlan(t, tbl, tc.sql))
		if tx.gave > tc.maxGave {
			t.Errorf("%s: the scan gave %d rows of %d, want %d at most", tc.sql, tx.gave, len(rows), tc.maxGave)
		}
		all := executeRows(t, newColTxn(tbl, 10, rows...), bindPlan(t, tbl, tc.fullSort))
		times := func(rs []string) []string {
			out := make([]string, len(rs))
			for i, x := range rs {
				out[i], _, _ = strings.Cut(x, "|")
			}
			return out
		}
		if !slices.Equal(times(got), times(all[:len(got)])) {
			t.Errorf("%s = %v, want the times of %v", tc.sql, got, all[:len(got)])
		}
	}
}

// pageAll walks the pages of the paginated SELECT sql over tx, with pages of
// size rows, and returns the values of the column col of the rows of each
// page, and the rows that the scan of each page gave.
func pageAll(t *testing.T, tx *colTxn, sql string, size uint32, limit int64, col int) (rows []int64, gave []int, pages int) {
	t.Helper()
	p, fp := compilePaginated(t, tx.def, sql, nil)
	tok := ""
	for {
		tx.gave = 0
		res, err := ExecutePage(tx, statementAcct(t), p, nil, &pageTestLeader{}, PageRequest{Size: size, Token: tok, Fingerprint: fp, ScanLimit: limit})
		if err != nil {
			t.Fatalf("%s: page %d: %v", sql, pages, err)
		}
		pages++
		gave = append(gave, tx.gave)
		for _, row := range res.Rows {
			rows = append(rows, row[col].AsInt64())
		}
		if tok = res.NextPageToken; tok == "" {
			return rows, gave, pages
		}
	}
}

// The pages in the order of the TIME INDEX read the rows of their own and
// one more row: the rows that the scan of a page gives do not grow with the
// depth of the page. The rows of one time come in the order of their
// sequence numbers, across the pages.
func TestAPageInTheOrderOfTheTimeIndexReadsItsRowsAlone(t *testing.T) {
	tbl := colTable(t)
	var rows [][]types.Value
	for i := range 2000 {
		rows = append(rows, []types.Value{micros(int64(i / 3)), types.Int64Value(int64(i)), types.Null(), types.Null()})
	}
	for _, tc := range []struct {
		sql  string
		want func(i int) int64
	}{
		{"SELECT n FROM t ORDER BY at", func(i int) int64 { return int64(i) }},
		{"SELECT n FROM t ORDER BY at DESC", func(i int) int64 { return int64(len(rows) - 1 - i) }},
	} {
		tx := newColTxn(tbl, 10, rows...)
		got, gave, pages := pageAll(t, tx, tc.sql, 7, 0, 0)
		if len(got) != len(rows) {
			t.Fatalf("%s: %d rows, want %d", tc.sql, len(got), len(rows))
		}
		for i, n := range got {
			if n != tc.want(i) {
				t.Fatalf("%s: the row %d is %d, want %d", tc.sql, i, n, tc.want(i))
			}
		}
		for i, g := range gave {
			if g > 20 {
				t.Errorf("%s: the scan of the page %d of %d gave %d rows, want 20 at most", tc.sql, i, pages, g)
			}
		}
	}
}

// The scan of a page counts the bytes of the columns that the statement
// reads: a page that reads no pad holds all the rows, and a page that
// reads the pad stops at the limit after its first row, and the walk goes
// on from there. The scan reads only the columns of the statement.
func TestAPageCountsTheBytesOfTheColumnsThatItReads(t *testing.T) {
	tbl := colTable(t)
	pad := types.StringValue(strings.Repeat("p", 100))
	var rows [][]types.Value
	for i := range 50 {
		rows = append(rows, []types.Value{micros(int64(i)), types.Int64Value(int64(i)), types.Null(), pad})
	}
	tx := newColTxn(tbl, 10, rows...)
	got, _, pages := pageAll(t, tx, "SELECT n FROM t ORDER BY at", 100, 1000, 0)
	if len(got) != 50 || pages != 1 {
		t.Errorf("the walk that reads no pad: %d rows in %d pages, want 50 in 1", len(got), pages)
	}
	for _, cols := range tx.columns {
		if slices.Contains(cols, uint32(4)) || cols == nil {
			t.Errorf("the scan of a statement that reads no pad reads the columns %v", cols)
		}
	}
	got, _, pages = pageAll(t, tx, "SELECT n FROM t WHERE pad <> '' ORDER BY at", 100, 1000, 0)
	if len(got) != 50 || pages < 5 {
		t.Errorf("the walk that reads the pad: %d rows in %d pages, want 50 in 5 or more", len(got), pages)
	}
	for i, n := range got {
		if n != int64(i) {
			t.Fatalf("the row %d of the walk that reads the pad is %d", i, n)
		}
	}
	got, _, pages = pageAll(t, tx, "SELECT n FROM t WHERE pad <> '' AND n = 49 ORDER BY at", 100, 1, 0)
	if !slices.Equal(got, []int64{49}) || pages != 50 {
		t.Errorf("the walk with the limit of one row: %v in %d pages, want [49] in 50", got, pages)
	}
}

// A page in the order of the TIME INDEX records the read of the times from
// its boundary up to the row after the page, or to the end of the range
// when the page reaches it.
func TestAPageRecordsTheReadOfItsTimes(t *testing.T) {
	tbl := colTable(t)
	var rows [][]types.Value
	for i := range 10 {
		rows = append(rows, []types.Value{micros(int64(10 * (i + 1))), types.Int64Value(int64(i)), types.Null(), types.Null()})
	}
	readOf := func(lo, hi int64) [2][]byte {
		l, u, err := txn.ColumnarRange(tbl, tenant.ID{}, lo, hi)
		if err != nil {
			t.Fatal(err)
		}
		return [2][]byte{l, u}
	}
	const second = 1_000_000
	for _, tc := range []struct {
		sql   string
		pages int
		want  [][2][]byte
	}{
		{"SELECT n FROM t ORDER BY at", 1, [][2][]byte{readOf(math.MinInt64, 50*second)}},
		{"SELECT n FROM t ORDER BY at", 3, [][2][]byte{readOf(math.MinInt64, 50*second), readOf(40*second, 90*second), readOf(80*second, math.MaxInt64)}},
		{"SELECT n FROM t ORDER BY at DESC", 1, [][2][]byte{readOf(60*second, math.MaxInt64)}},
		{"SELECT n FROM t WHERE at <= TIMESTAMP '1970-01-01T00:00:30Z' ORDER BY at DESC", 1, [][2][]byte{readOf(math.MinInt64, 30*second)}},
	} {
		tx := newColTxn(tbl, 4, rows...)
		p, fp := compilePaginated(t, tbl, tc.sql, nil)
		tok := ""
		for range tc.pages {
			res, err := ExecutePage(tx, statementAcct(t), p, nil, &pageTestLeader{}, PageRequest{Size: 4, Token: tok, Fingerprint: fp})
			if err != nil {
				t.Fatal(err)
			}
			tok = res.NextPageToken
		}
		if !slices.EqualFunc(tx.reads, tc.want, func(a, b [2][]byte) bool { return bytes.Equal(a[0], b[0]) && bytes.Equal(a[1], b[1]) }) {
			t.Errorf("%s, %d pages: the reads are %x, want %x", tc.sql, tc.pages, tx.reads, tc.want)
		}
	}
}

// The pages of rows that share one time start after the sequence number of
// their boundary: the scan of each page gives its own rows and a few more,
// whatever the depth of the page, forward and in reverse, and the rows
// before the boundary are not read again for the limit of a page.
func TestThePagesOfRowsOfOneTimeReadTheirOwnRows(t *testing.T) {
	tbl := colTable(t)
	pad := types.StringValue(strings.Repeat("p", 100))
	var rows [][]types.Value
	for i := range 2000 {
		rows = append(rows, []types.Value{micros(0), types.Int64Value(int64(i)), types.Null(), pad})
	}
	for _, tc := range []struct {
		sql     string
		size    uint32
		limit   int64
		maxGave int
	}{
		{"SELECT n FROM t ORDER BY at", 7, 0, 20},
		{"SELECT n FROM t ORDER BY at DESC", 7, 0, 20},
		{"SELECT n FROM t WHERE pad <> '' ORDER BY at", 100, 1000, 20},
	} {
		tx := newColTxn(tbl, 10, rows...)
		got, gave, pages := pageAll(t, tx, tc.sql, tc.size, tc.limit, 0)
		if len(got) != len(rows) {
			t.Fatalf("%s: %d rows, want %d", tc.sql, len(got), len(rows))
		}
		for i, g := range gave {
			if g > tc.maxGave {
				t.Fatalf("%s: the scan of the page %d of %d gave %d rows, want %d at most", tc.sql, i, pages, g, tc.maxGave)
			}
		}
	}
}
