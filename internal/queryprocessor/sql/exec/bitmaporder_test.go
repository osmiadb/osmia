package exec

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// orderRow is a row of the table of orderedTable.
type orderRow struct {
	id   int64
	a, c *int64
	b    *string
	w    int64
}

// orderedTable returns the table public.t (id INT64, a Nullable(INT64),
// b Nullable(STRING), c Nullable(INT64), w INT64), PRIMARY KEY (id),
// INDEX (a), INDEX (b), INDEX (c), with n rows of few values each, written
// in an order other than the order of their keys. The row_id_counter of
// the table says that the tenant used used row IDs.
func orderedTable(t *testing.T, rng *rand.Rand, n int, used uint64) (*catalog.Table, *pageTestTxn, []orderRow) {
	t.Helper()
	tbl := catalog.NewTable(41)
	nullable := func(k types.Kind) types.Type {
		typ, err := types.NullableOf(types.Of(k))
		if err != nil {
			t.Fatal(err)
		}
		return typ
	}
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "a", Type: nullable(types.Int64)},
		{Name: "b", Type: nullable(types.String)},
		{Name: "c", Type: nullable(types.Int64)},
		{Name: "w", Type: types.Of(types.Int64)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, col := range []catalog.ColumnID{2, 3, 4} {
		if _, err := tbl.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	tx := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	maybeInt := func(k int) *int64 {
		if rng.IntN(5) == 0 {
			return nil
		}
		v := int64(rng.IntN(k))
		return &v
	}
	rows := make([]orderRow, n)
	for i := range rows {
		rows[i] = orderRow{id: int64(i*3 - n), a: maybeInt(4), c: maybeInt(6), w: int64(rng.IntN(8))}
		if rng.IntN(4) != 0 {
			s := []string{"x", "y", "zz"}[rng.IntN(3)]
			rows[i].b = &s
		}
	}
	rng.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
	val := func(p *int64) types.Value {
		if p == nil {
			return types.Null()
		}
		return types.Int64Value(*p)
	}
	for _, r := range rows {
		b := types.Null()
		if r.b != nil {
			b = types.StringValue(*r.b)
		}
		row, err := codec.Encode(at, []types.Value{types.Int64Value(r.id), val(r.a), b, val(r.c), types.Int64Value(r.w)})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	key, err := tablekey.RowIdCounterKey(tbl.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	value, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: used})
	if err != nil {
		t.Fatal(err)
	}
	tx.keys[string(key)] = value
	return tbl, tx, rows
}

// orderKey is an ORDER BY item of a test of a scan in the order of bitmap
// indexes: a column of orderRow, its direction, and its place of NULL.
type orderKey struct {
	col        string
	desc       bool
	nullsFirst bool
}

func (k orderKey) sql() string {
	s := k.col
	if k.desc {
		s += " DESC"
	}
	if k.nullsFirst {
		return s + " NULLS FIRST"
	}
	return s + " NULLS LAST"
}

// cmpNullable compares two values, either NULL, of an ORDER BY item.
func cmpNullable[T cmp.Ordered](a, b *T, k orderKey) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		if k.nullsFirst {
			return -1
		}
		return 1
	case b == nil:
		if k.nullsFirst {
			return 1
		}
		return -1
	}
	c := cmp.Compare(*a, *b)
	if k.desc {
		return -c
	}
	return c
}

// expectedOrder returns the ids of the rows for which where holds, in the
// order of keys and then of id in the direction pkDesc.
func expectedOrder(rows []orderRow, where func(orderRow) bool, keys []orderKey, pkDesc bool) []int64 {
	var keep []orderRow
	for _, r := range rows {
		if where(r) {
			keep = append(keep, r)
		}
	}
	slices.SortFunc(keep, func(x, y orderRow) int {
		for _, k := range keys {
			var c int
			switch k.col {
			case "a":
				c = cmpNullable(x.a, y.a, k)
			case "b":
				c = cmpNullable(x.b, y.b, k)
			case "c":
				c = cmpNullable(x.c, y.c, k)
			}
			if c != 0 {
				return c
			}
		}
		c := cmp.Compare(x.id, y.id)
		if pkDesc {
			return -c
		}
		return c
	})
	out := make([]int64, len(keep))
	for i, r := range keep {
		out[i] = r.id
	}
	return out
}

// orderWheres are the WHERE clauses of the tests, with the rows for which
// each holds: none, conditions on an ORDER BY column, on another indexed
// column, on the primary key, and an unindexed condition.
var orderWheres = []struct {
	sql   string
	holds func(orderRow) bool
}{
	{"", func(orderRow) bool { return true }},
	{"c = 2", func(r orderRow) bool { return r.c != nil && *r.c == 2 }},
	{"c IN (1, 4)", func(r orderRow) bool { return r.c != nil && (*r.c == 1 || *r.c == 4) }},
	{"a >= 1", func(r orderRow) bool { return r.a != nil && *r.a >= 1 }},
	{"b = 'x'", func(r orderRow) bool { return r.b != nil && *r.b == "x" }},
	{"id < 20", func(r orderRow) bool { return r.id < 20 }},
	{"id < -80", func(r orderRow) bool { return r.id < -80 }},
	{"c >= 1 AND w > 3", func(r orderRow) bool { return r.c != nil && *r.c >= 1 && r.w > 3 }},
	{"a IS NULL OR c = 0", func(r orderRow) bool { return r.a == nil || r.c != nil && *r.c == 0 }},
}

// A scan in the order of one or more indexed columns gives the rows of
// WHERE in the order of ORDER BY and then of the primary key, whichever way
// it takes: CandidateTopK for few or sparse candidates, and a walk of the
// values of the first column, whose groups it orders by row_id_map, by a
// walk of table_row, or by CandidateTopK. Paging forward and back, with a
// cutoff after each unit or none, gives each row once, and LIMIT gives the
// first rows. The small thresholds make each way run on a few rows.
func TestAScanInTheOrderOfIndexesGivesTheRowsOfABruteForceSort(t *testing.T) {
	scenes := []string{"bitmap_order_candidates_small", "bitmap_order_candidates_sparse", "bitmap_order_group_sort", "bitmap_order_group_pk_walk", "bitmap_order_group_topk"}
	before := make([]uint64, len(scenes))
	for i, name := range scenes {
		before[i] = testport.SceneCount(name)
	}
	defer func() {
		// Each way of the scan ran, in a build that counts scenes.
		for i, name := range scenes {
			if testport.SceneCount(name) == before[i] && testport.SceneCount(scenes[2]) > 0 {
				t.Errorf("the scene %s did not happen", name)
			}
		}
	}()
	for _, small := range []bool{false, true} {
		for _, sparse := range []bool{false, true} {
			t.Run(fmt.Sprintf("small=%v/sparse=%v", small, sparse), func(t *testing.T) {
				testport.SetSmallThresholds(small)
				defer testport.SetSmallThresholds(false)
				rng := rand.New(rand.NewPCG(seedOf(small, sparse), 7))
				const n = 90
				used := uint64(n)
				if sparse {
					used = 100 * n
				}
				tbl, tx, rows := orderedTable(t, rng, n, used)
				orders := [][]orderKey{
					{{col: "a"}},
					{{col: "a", desc: true, nullsFirst: true}},
					{{col: "a"}, {col: "b", desc: true}},
					{{col: "b", desc: true, nullsFirst: true}, {col: "a", nullsFirst: true}},
					{{col: "a", nullsFirst: true}, {col: "b"}, {col: "c", desc: true}},
					{{col: "c", desc: true}, {col: "a"}},
				}
				for _, keys := range orders {
					for _, where := range orderWheres {
						checkOrderedScan(t, tbl, tx, rows, keys, where.sql, where.holds)
					}
				}

			})
		}
	}
}

func seedOf(small, sparse bool) uint64 {
	s := uint64(1)
	if small {
		s += 2
	}
	if sparse {
		s += 4
	}
	return s
}

func checkOrderedScan(t *testing.T, tbl *catalog.Table, tx *pageTestTxn, rows []orderRow, keys []orderKey, where string, holds func(orderRow) bool) {
	t.Helper()
	items := make([]string, len(keys))
	for i, k := range keys {
		items[i] = k.sql()
	}
	sql := "SELECT id FROM t"
	if where != "" {
		sql += " WHERE " + where
	}
	sql += " ORDER BY " + strings.Join(items, ", ")
	// A page completes ORDER BY with the primary key in the direction of
	// the last item; a scan without pages breaks the ties by the primary key
	// in ascending order.
	all := expectedOrder(rows, holds, keys, false)
	paged := expectedOrder(rows, holds, keys, keys[len(keys)-1].desc)
	checkOrderedSQL(t, tbl, tx, sql, all, paged, len(rows))
}

// checkOrderedSQL checks that the SELECT sql over the n rows of the table
// tbl gives the ids all without pages and the first of them with LIMIT,
// unless all is nil, and the ids paged in pages forward and back, with a
// cutoff after each unit or none.
func checkOrderedSQL(t *testing.T, tbl *catalog.Table, tx *pageTestTxn, sql string, all, paged []int64, n int) {
	t.Helper()
	for _, limit := range []int{0, 1, 4} {
		if all == nil {
			break
		}
		q, want := sql, all
		if limit > 0 {
			q, want = fmt.Sprintf("%s LIMIT %d", sql, limit), all[:min(limit, len(all))]
		}
		res, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx, q, nil, false), nil, &pageTestLeader{})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got := idList(res.Rows); !slices.Equal(got, want) {
			t.Fatalf("%s gives %v, want %v", q, got, want)
		}
	}
	p, fp := compilePaginated(t, tbl, sql, nil)
	page := func(size uint32, token string, limit int64) ([]int64, PageTokens) {
		t.Helper()
		sink := &pageStreamSink{}
		tokens, err := StreamPage(Transactional(tx), newMemAcct(t, nil), p, nil, &pageTestLeader{}, PageRequest{Size: size, Token: token, Fingerprint: fp, ScanLimit: pageScanLimit(t, limit)}, sink)
		if err != nil {
			t.Fatalf("%s page of %d after %q: %v", sql, size, token, err)
		}
		return idList(sink.rows), tokens
	}
	for _, size := range []uint32{1, 3, 7} {
		for _, limit := range []int64{0, 1} {
			// Forward from the start; prev is the token before the last page
			// that gave rows, and start the place of its first row.
			var got []int64
			token, prev, start := "", "", 0
			for range 10 * n {
				rows, tokens := page(size, token, limit)
				if len(rows) > 0 {
					prev, start = tokens.Prev, len(got)
				}
				got = append(got, rows...)
				if tokens.Next == "" {
					break
				}
				token = tokens.Next
			}
			if !slices.Equal(got, paged) {
				t.Fatalf("%s in pages of %d (scan limit %d) gives %v, want %v", sql, size, limit, got, paged)
			}
			if prev == "" {
				continue
			}
			// Back from the last page: the rows before it.
			var back []int64
			token = prev
			for range 10 * n {
				rows, tokens := page(size, token, limit)
				back = append(slices.Clone(rows), back...)
				if tokens.Prev == "" {
					break
				}
				token = tokens.Prev
			}
			if want := paged[:start]; !slices.Equal(back, want) {
				t.Fatalf("%s back in pages of %d (scan limit %d) gives %v, want %v", sql, size, limit, back, want)
			}
		}
	}
}

// keyOrderRow is a row of the table of keyOrderTable: the columns a, b, and
// c, and the id that they give.
type keyOrderRow struct{ a, b, c int64 }

func (r keyOrderRow) id() int64 { return r.a*1000 + r.b*10 + r.c }

func (r keyOrderRow) col(name string) int64 {
	switch name {
	case "a":
		return r.a
	case "b":
		return r.b
	}
	return r.c
}

// keyOrderTable returns the table public.t (id INT64, a INT64, b INT64,
// c INT64), with the primary key pk of the names of its columns, and
// INDEX (a). The rows of a = 10 are ten, and those of a = 1 and a = 20 come
// before, between, and after them in the order of the primary key.
func keyOrderTable(t *testing.T, pk []string) (*catalog.Table, *pageTestTxn, []keyOrderRow) {
	t.Helper()
	tbl := catalog.NewTable(43)
	names := []string{"id", "a", "b", "c"}
	for _, name := range names {
		if _, err := tbl.AddColumn(name, types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
	}
	var pkCols []catalog.ColumnID
	for _, name := range pk {
		pkCols = append(pkCols, catalog.ColumnID(slices.Index(names, name)+1))
	}
	if err := tbl.SetPrimaryKey("_pkey", pkCols); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	tx := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	var rows []keyOrderRow
	for b := range int64(10) {
		for _, a := range []int64{1, 10, 20} {
			if a != 10 && (a+b)%3 == 0 {
				continue
			}
			rows = append(rows, keyOrderRow{a: a, b: b, c: (a + b*7) % 4})
		}
	}
	rng := rand.New(rand.NewPCG(5, 9))
	rng.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
	for _, r := range rows {
		row, err := codec.Encode(at, []types.Value{types.Int64Value(r.id()), types.Int64Value(r.a), types.Int64Value(r.b), types.Int64Value(r.c)})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	return tbl, tx, rows
}

// A scan in the order of an index on a column of the primary key passes
// the rows of one value of the column, more than SmallCandidateLimit, in the
// order of the primary key, and resumes inside the value at the right row
// after a cutoff. When the column leads the key, it walks the range of
// table_row of the value alone. When it does not, the walk would visit the
// rows of other values among them, whose primary keys hold the other values,
// so a scan in pages orders the rows of the value by CandidateTopK on the
// primary key instead. Paging forward and back, with a cutoff after each
// unit, gives each row once and ends.
func TestAScanInTheOrderOfAnIndexOnAColumnOfThePrimaryKeyResumesInsideAValue(t *testing.T) {
	testport.SetSmallThresholds(true)
	defer testport.SetSmallThresholds(false)
	small := testport.Threshold(2, 1) == 1
	wheres := []struct {
		sql   string
		holds func(keyOrderRow) bool
	}{
		{"", func(keyOrderRow) bool { return true }},
		{"a >= 10", func(r keyOrderRow) bool { return r.a >= 10 }},
		{"a <= 10", func(r keyOrderRow) bool { return r.a <= 10 }},
		{"c >= 1", func(r keyOrderRow) bool { return r.c >= 1 }},
		{"a = 10 AND c <> 2", func(r keyOrderRow) bool { return r.a == 10 && r.c != 2 }},
	}
	for _, tc := range []struct {
		pk     []string
		orders [][]orderKey
		scene  string
	}{
		{[]string{"a", "b"}, [][]orderKey{{{col: "a"}}, {{col: "a", desc: true}}, {{col: "a", desc: true}, {col: "b"}}}, "bitmap_order_group_pk_walk"},
		{[]string{"b", "a"}, [][]orderKey{{{col: "a"}}, {{col: "a", desc: true}}, {{col: "a"}, {col: "b", desc: true}}}, "bitmap_order_group_pk_topk"},
		{[]string{"b", "a", "c"}, [][]orderKey{{{col: "a"}}, {{col: "a", desc: true}}, {{col: "a"}, {col: "b"}, {col: "c"}}}, "bitmap_order_group_pk_topk"},
	} {
		t.Run(strings.Join(tc.pk, ","), func(t *testing.T) {
			tbl, tx, rows := keyOrderTable(t, tc.pk)
			before := testport.SceneCount(tc.scene)
			for _, keys := range tc.orders {
				for _, where := range wheres {
					items := make([]string, len(keys))
					for i, k := range keys {
						items[i] = k.col
						if k.desc {
							items[i] += " DESC"
						}
					}
					sql := "SELECT id FROM t"
					if where.sql != "" {
						sql += " WHERE " + where.sql
					}
					sql += " ORDER BY " + strings.Join(items, ", ")
					order := func(pkDesc bool) []int64 {
						var keep []keyOrderRow
						for _, r := range rows {
							if where.holds(r) {
								keep = append(keep, r)
							}
						}
						slices.SortFunc(keep, func(x, y keyOrderRow) int {
							for _, k := range keys {
								if c := cmp.Compare(x.col(k.col), y.col(k.col)); c != 0 {
									if k.desc {
										return -c
									}
									return c
								}
							}
							for _, col := range tc.pk {
								if c := cmp.Compare(x.col(col), y.col(col)); c != 0 {
									if pkDesc {
										return -c
									}
									return c
								}
							}
							return 0
						})
						out := make([]int64, len(keep))
						for i, r := range keep {
							out[i] = r.id()
						}
						return out
					}
					// Without pages, an ORDER BY that does not hold the whole
					// primary key leaves the order of ties to the plan.
					var all []int64
					if !slices.ContainsFunc(tc.pk, func(col string) bool {
						return !slices.ContainsFunc(keys, func(k orderKey) bool { return k.col == col })
					}) {
						all = order(false)
					}
					checkOrderedSQL(t, tbl, tx, sql, all, order(keys[len(keys)-1].desc), len(rows))
				}
			}
			if small && testport.SceneCount(tc.scene) == before {
				t.Errorf("the scene %s did not happen", tc.scene)
			}
		})
	}
}
