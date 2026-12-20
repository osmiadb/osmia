package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/test/querygen"
)

// The sizes of TestIndexesGiveTheRowsOfTablesWithoutThem: the rounds, and
// in each round, the rows that it inserts into each table, the writes, and
// the queries.
const (
	indexRounds           = 3
	indexInserts          = 4
	indexWrites           = 15
	indexQueries          = 70
	indexPaginatedQueries = 20
)

// indexKeyKinds are the kinds of the keys that the reads of the queries of
// TestIndexesGiveTheRowsOfTablesWithoutThem must choose, by the key_type of
// EXPLAIN: PRIMARY KEY, UNIQUE, scalar INDEX, multi-valued INDEX on an Array
// column, INDEX of a link column, PRIMARY KEY of a link, multi-index bitmap
// combination (2+ single-column indexes on one table read), and ORDER BY-only
// INDEX (empty range_columns).
var indexKeyKinds = []string{
	"PRIMARY_KEY",
	"UNIQUE",
	"INDEX",
	"multi-valued INDEX",
	"PRIMARY KEY of a link",
	"multi-index bitmap",
	"ORDER BY INDEX",
}

// Single-column bitmap indexes, unique constraints, and the reverse keys of
// links do not change the rows of a read. A generator makes two sets of tables
// with the same columns across all comparable scalar types, a STORED generated
// column, and Array columns. The tables of one set have multiple inline single-
// column INDEX (<column>) declarations, unique constraints (including typed
// composites), and links with the indexes of their columns (plus one composite
// primary key beginning with its link). The tables of the other set have only
// their primary keys, and an INT64 column in the place of each link. The same
// rows go into both sets, and the same writes change them: single-row UPDATE,
// UPSERT, DELETE, and filtered UPDATE/DELETE whose conditions choose their
// rows, which return the same counts and rows on both sets. Then generated
// unpaginated and forward/backward paginated queries (walking both the indexed
// and plain twins page-by-page) combining AND, OR, NOT, equality, IN,
// IN (<query>), range bounds, BETWEEN, IS NULL / IS NOT NULL, has, has_any,
// has_all (including ARRAY[]), IS NOT DISTINCT FROM with values and NULL,
// has(<array>, <column>), terms OPTIONAL (<condition>) whose parameters the
// request sends or omits (the other set holds the values, and leaves out the
// omitted terms), and ORDER BY (ASC, DESC, NULLS FIRST, NULLS LAST) give the
// same rows on both sets. The test fails when the reads on the
// set with indexes do not choose each kind of key and multi-index combination.
func TestIndexesGiveTheRowsOfTablesWithoutThem(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it writes its rows in batches, and runs its queries with Query, whose rows do not depend on the send mode"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			g := querygen.NewIndexGen(newGenerator(t).r)
			var create []*osmiav1.SqlStep
			for _, tw := range g.Create() {
				create = append(create, twinSteps(tw)...)
			}
			cl.execDDL(t, create...)
			keys := map[string]int{}
			for range indexRounds {
				var inserts []*osmiav1.SqlStep
				for _, tw := range g.Insert(indexInserts) {
					inserts = append(inserts, twinSteps(tw)...)
				}
				cl.batch(t, inserts...)
				for range indexWrites {
					tw := g.Write()
					res := cl.batch(t, twinSteps(tw)...)
					what := func() string { return fmt.Sprintf("the write %s and the write %s", tw.Indexed, tw.Plain) }
					if res[0].GetMatchedCount() != res[1].GetMatchedCount() || res[0].GetChangedCount() != res[1].GetChangedCount() {
						t.Errorf("%s: counts (matched=%d changed=%d) and (matched=%d changed=%d), want equal", what(), res[0].GetMatchedCount(), res[0].GetChangedCount(), res[1].GetMatchedCount(), res[1].GetChangedCount())
					}
					checkTwinRows(t, what, false, res[0].GetRows().GetRows(), res[1].GetRows().GetRows())
				}
				for range indexQueries {
					tw := g.Query()
					checkTwinQuery(t, cl, "", tw)
					countKeys(t, cl, tw.Indexed, keys)
				}
				for pIdx := range indexPaginatedQueries {
					tw := g.PaginatedQuery()
					checkTwinPaginatedQuery(t, cl, "", tw, uint32(1+(pIdx%3)))
					countKeys(t, cl, tw.Indexed, keys)
				}
			}
			t.Logf("the reads of the queries chose the keys %v", keys)
			for _, k := range indexKeyKinds {
				if keys[k] == 0 {
					t.Errorf("no read of a query chose a key of the kind %s", k)
				}
			}
		},
	})
}

// Intra-transaction uncommitted mutations on tables with single-column bitmap
// indexes, unique constraints, STORED generated columns, and REF links must
// give the same counts and rows as tables without them, both on shared tables
// and on TENANT KEY tables (including tenant-scoped reads/writes and
// cross-tenant Query reads). Runs in both batch (ExecuteTx) and interactive
// (Transaction) send modes across in-memory and single-node disk storage.
func TestIndexesMatchPlainInsideTransactions(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			rng := newGenerator(t).r

			gShared := querygen.NewIndexGen(rng)
			gTen1 := querygen.NewTenantedIndexGen(rng)
			gTen2 := gTen1.NewTenant(rng)

			var create []*osmiav1.SqlStep
			for _, tw := range gShared.Create() {
				create = append(create, twinSteps(tw)...)
			}
			for _, tw := range gTen1.Create() {
				create = append(create, twinSteps(tw)...)
			}
			cl.execDDL(t, create...)

			runTxOverlay := func(g *querygen.IndexGen, tn string) {
				var inserts []*osmiav1.SqlStep
				for _, tw := range g.Insert(indexInserts) {
					inserts = append(inserts, twinSteps(tw)...)
				}
				cl.batchIn(t, tn, inserts...)

				for round := range 2 {
					var steps []*osmiav1.SqlStep
					type check struct {
						idx, plain int
						ordered    bool
						what       string
					}
					var checks []check
					addTwin := func(tw querygen.Twin, pageSize uint32, ordered bool) {
						iPos := len(steps)
						steps = append(steps, &osmiav1.SqlStep{Sql: tw.Indexed, Params: twinParams(tw.Params), PageSize: pageSize})
						pPos := len(steps)
						steps = append(steps, &osmiav1.SqlStep{Sql: tw.Plain, PageSize: pageSize})
						checks = append(checks, check{
							idx:     iPos,
							plain:   pPos,
							ordered: ordered,
							what:    fmt.Sprintf("tx round %d (tenant=%q) %s vs %s", round, tn, tw.Indexed, tw.Plain),
						})
					}

					addTwin(g.InsertOne(round%3, 1), 0, false)
					for _, tw := range g.UpdateSameRowChain() {
						addTwin(tw, 0, false)
					}
					addTwin(g.Upsert(), 0, false)
					for _, tw := range g.DeleteAndReinsert() {
						addTwin(tw, 0, false)
					}
					addTwin(g.Write(), 0, false)
					for range 6 {
						q := g.Query()
						addTwin(q, 0, q.Ordered)
					}
					for pIdx := range 4 {
						pq := g.PaginatedQuery()
						if pq.SameOrder {
							addTwin(querygen.Twin{Indexed: pq.Indexed, Plain: pq.Plain}, uint32(1+pIdx%3), true)
						}
					}

					got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey(tn), Steps: steps})
					if got.code != 0 {
						t.Fatalf("tx overlay round %d (tenant=%q) = %v, want commit", round, tn, got)
					}
					results := res.GetResults()
					for _, ch := range checks {
						ri, rp := results[ch.idx], results[ch.plain]
						if ri.GetMatchedCount() != rp.GetMatchedCount() || ri.GetChangedCount() != rp.GetChangedCount() {
							t.Errorf("%s: counts (matched=%d changed=%d) and (matched=%d changed=%d), want equal", ch.what, ri.GetMatchedCount(), ri.GetChangedCount(), rp.GetMatchedCount(), rp.GetChangedCount())
						}
						checkTwinRows(t, func() string { return ch.what }, ch.ordered, ri.GetRows().GetRows(), rp.GetRows().GetRows())
					}

					for range 6 {
						checkTwinQuery(t, cl, tn, g.Query())
					}
					for pIdx := range 4 {
						checkTwinPaginatedQuery(t, cl, tn, g.PaginatedQuery(), uint32(1+pIdx%3))
					}
				}
			}

			runTxOverlay(gShared, "")
			runTxOverlay(gTen1, ofType(querygen.IndexTenantType, "t1"))
			runTxOverlay(gTen2, ofType(querygen.IndexTenantType, "t2"))

			// Cross-tenant Query reads (no tenant ID) must match between Indexed
			// and Plain twins across all populated tenants.
			for range 20 {
				checkTwinQuery(t, cl, "", gTen1.CrossTenantQuery())
			}
		},
	})
}

// Interactive transactions support forward and backward multi-page walks over
// uncommitted mutations on tables with single-column bitmap indexes, unique
// constraints, STORED generated columns, and REF links, and RollbackTx leaves
// pre-transaction state intact identically on indexed and plain twins.
func TestIndexesMatchPlainInInteractiveTransactions(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		rng := newGenerator(t).r

		gShared := querygen.NewIndexGen(rng)
		gTen := querygen.NewTenantedIndexGen(rng)
		var create []*osmiav1.SqlStep
		for _, tw := range gShared.Create() {
			create = append(create, twinSteps(tw)...)
		}
		for _, tw := range gTen.Create() {
			create = append(create, twinSteps(tw)...)
		}
		cl.execDDL(t, create...)

		runInteractive := func(g *querygen.IndexGen, tn string) {
			var inserts []*osmiav1.SqlStep
			for _, tw := range g.Insert(indexInserts) {
				inserts = append(inserts, twinSteps(tw)...)
			}
			cl.batchIn(t, tn, inserts...)

			for _, doCommit := range []bool{false, true} {
				snap := g.Snapshot()
				tx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tn)})

				runTwin := func(tw querygen.Twin, ordered bool) {
					ri := tx.run(t, named(tw.Indexed, twinParams(tw.Params)))
					rp := tx.run(t, sqlStep(tw.Plain))
					what := func() string {
						return fmt.Sprintf("interactive (tenant=%q commit=%v) %s vs %s", tn, doCommit, tw.Indexed, tw.Plain)
					}
					if ri.GetMatchedCount() != rp.GetMatchedCount() || ri.GetChangedCount() != rp.GetChangedCount() {
						t.Errorf("%s: counts (matched=%d changed=%d) and (matched=%d changed=%d), want equal", what(), ri.GetMatchedCount(), ri.GetChangedCount(), rp.GetMatchedCount(), rp.GetChangedCount())
					}
					checkTwinRows(t, what, ordered, ri.GetRows().GetRows(), rp.GetRows().GetRows())
				}

				runTwin(g.InsertOne(0, 1), false)
				for _, tw := range g.UpdateSameRowChain() {
					runTwin(tw, false)
				}
				runTwin(g.Upsert(), false)
				for _, tw := range g.DeleteAndReinsert() {
					runTwin(tw, false)
				}
				for range 6 {
					q := g.Query()
					runTwin(q, q.Ordered)
				}
				for pIdx := range 8 {
					pq := g.PaginatedQuery()
					refIdx := tx.run(t, sqlStep(pq.RefIndexed)).GetRows().GetRows()
					refPlain := tx.run(t, sqlStep(pq.RefPlain)).GetRows().GetRows()
					if pq.SameOrder {
						checkTwinRows(t, func() string {
							return fmt.Sprintf("interactive ref (tenant=%q) %s vs %s", tn, pq.RefIndexed, pq.RefPlain)
						}, true, refIdx, refPlain)
					}
					ps := uint32(1 + pIdx%3)
					idxFwd, idxBwd, okIdx := walkInteractivePages(t, tx, pq.Indexed, ps, refIdx)
					plainFwd, plainBwd, okPlain := walkInteractivePages(t, tx, pq.Plain, ps, refPlain)
					if pq.SameOrder && okIdx && okPlain {
						checkTwinRows(t, func() string {
							return fmt.Sprintf("interactive forward parity (tenant=%q page_size=%d) %s vs %s", tn, ps, pq.Indexed, pq.Plain)
						}, true, idxFwd, plainFwd)
						checkTwinRows(t, func() string {
							return fmt.Sprintf("interactive backward parity (tenant=%q page_size=%d) %s vs %s", tn, ps, pq.Indexed, pq.Plain)
						}, true, idxBwd, plainBwd)
					}
				}

				if doCommit {
					if got := tx.commit(t); got.code != 0 {
						t.Fatalf("interactive CommitTx (tenant=%q) = %v, want commit", tn, got)
					}
				} else {
					if got, _ := tx.call(t, "RollbackTx", rollbackMessage); got.code != 0 || got.response != endOfStream {
						t.Fatalf("interactive RollbackTx (tenant=%q) = %v, want end of stream", tn, got)
					}
					g.Restore(snap)
				}

				for range 6 {
					checkTwinQuery(t, cl, tn, g.Query())
				}
				for pIdx := range 4 {
					checkTwinPaginatedQuery(t, cl, tn, g.PaginatedQuery(), uint32(1+pIdx%3))
				}
			}
		}

		runInteractive(gShared, "")
		runInteractive(gTen, ofType(querygen.IndexTenantType, "t1"))
	}))
}

// twinSteps returns the steps of the forms of tw: the form for the tables
// without indexes, when it has one, after the form for the tables with
// them.
func twinSteps(tw querygen.Twin) []*osmiav1.SqlStep {
	steps := []*osmiav1.SqlStep{named(tw.Indexed, twinParams(tw.Params))}
	if tw.Plain != "" {
		steps = append(steps, sqlStep(tw.Plain))
	}
	return steps
}

// twinParams returns the named parameters ps of the form of a twin for the
// tables with indexes, as a request sends them.
func twinParams(ps map[string]querygen.Param) map[string]*osmiav1.Value {
	if len(ps) == 0 {
		return nil
	}
	out := make(map[string]*osmiav1.Value, len(ps))
	for name, p := range ps {
		switch p.Kind {
		case querygen.ParamNull:
			out[name] = nullValue()
		case querygen.ParamInt:
			out[name] = int64Value(p.Ints[0])
		case querygen.ParamString:
			out[name] = stringValue(p.Strings[0])
		case querygen.ParamInts:
			vs := make([]*osmiav1.Value, len(p.Ints))
			for i, n := range p.Ints {
				vs[i] = int64Value(n)
			}
			out[name] = arrayValue(vs...)
		case querygen.ParamStrings:
			vs := make([]*osmiav1.Value, len(p.Strings))
			for i, v := range p.Strings {
				vs[i] = stringValue(v)
			}
			out[name] = arrayValue(vs...)
		}
	}
	return out
}

// checkTwinQuery runs the two forms of the query tw with Query, and checks
// that they give the same rows.
func checkTwinQuery(t *testing.T, cl *client, tn string, tw querygen.Twin) {
	t.Helper()
	what := func() string {
		return fmt.Sprintf("the query %s and the query %s (tenant=%q)", tw.Indexed, tw.Plain, tn)
	}
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: tw.Indexed, Params: twinParams(tw.Params), Tenant: tenantKey(tn)})
	want, wantRes := cl.query(t, &osmiav1.QueryRequest{Sql: tw.Plain, Tenant: tenantKey(tn)})
	if got.code != 0 || want.code != 0 {
		t.Errorf("%s: %v and %v, want their rows", what(), got, want)
		return
	}
	checkTwinRows(t, what, tw.Ordered, res.GetRows(), wantRes.GetRows())
}

// checkTwinRows checks that the rows got of the form for the tables with
// indexes are the rows want of the other form: in the same order when
// ordered is true, and as multisets otherwise.
func checkTwinRows(t *testing.T, what func() string, ordered bool, got, want []*osmiav1.Row) {
	t.Helper()
	gotKeys, wantKeys := rowKeys(t, got), rowKeys(t, want)
	if !ordered {
		slices.Sort(gotKeys)
		slices.Sort(wantKeys)
	}
	if !slices.Equal(gotKeys, wantKeys) {
		t.Errorf("%s: the tables with indexes give the rows\n%s\nand the tables without them\n%s", what(), strings.Join(gotKeys, "\n"), strings.Join(wantKeys, "\n"))
	}
}

// checkTwinPaginatedQuery checks that forward and backward paginated walks of
// both tw.Indexed and tw.Plain match their unpaginated references, and match
// each other directly whenever tw.SameOrder holds.
func checkTwinPaginatedQuery(t *testing.T, cl *client, tn string, tw querygen.PaginatedTwin, pageSize uint32) {
	t.Helper()
	gotRefIdx, refIdxRes := cl.query(t, &osmiav1.QueryRequest{Sql: tw.RefIndexed, Tenant: tenantKey(tn)})
	if gotRefIdx.code != 0 {
		t.Errorf("unpaginated reference %s = %v, want its rows", tw.RefIndexed, gotRefIdx)
		return
	}
	gotRefPlain, refPlainRes := cl.query(t, &osmiav1.QueryRequest{Sql: tw.RefPlain, Tenant: tenantKey(tn)})
	if gotRefPlain.code != 0 {
		t.Errorf("unpaginated plain reference %s = %v, want its rows", tw.RefPlain, gotRefPlain)
		return
	}
	wantIdx := refIdxRes.GetRows()
	wantPlain := refPlainRes.GetRows()
	if tw.SameOrder {
		checkTwinRows(t, func() string { return fmt.Sprintf("paginated ref %s vs %s", tw.RefIndexed, tw.RefPlain) }, true, wantIdx, wantPlain)
	}

	idxFwd, idxBwd, okIdx := walkQueryPages(t, cl, tw.Indexed, tn, pageSize, wantIdx)
	plainFwd, plainBwd, okPlain := walkQueryPages(t, cl, tw.Plain, tn, pageSize, wantPlain)
	if tw.SameOrder && okIdx && okPlain {
		checkTwinRows(t, func() string {
			return fmt.Sprintf("forward pagination parity (page_size=%d) %s vs %s", pageSize, tw.Indexed, tw.Plain)
		}, true, idxFwd, plainFwd)
		checkTwinRows(t, func() string {
			return fmt.Sprintf("backward pagination parity (page_size=%d) %s vs %s", pageSize, tw.Indexed, tw.Plain)
		}, true, idxBwd, plainBwd)
	}
}

func walkQueryPages(t *testing.T, cl *client, sql, tn string, pageSize uint32, wantRows []*osmiav1.Row) (fwd, bwd []*osmiav1.Row, ok bool) {
	t.Helper()
	var tok, lastPrev string
	var lastPage []*osmiav1.Row
	for pages := 0; ; pages++ {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, Tenant: tenantKey(tn), PageSize: pageSize, PageToken: tok})
		if out.code != 0 {
			t.Errorf("forward page %d of %s = %v, want rows", pages, sql, out)
			return nil, nil, false
		}
		if uint32(len(res.GetRows())) > pageSize {
			t.Errorf("forward page %d of %s returned %d rows, want <= %d", pages, sql, len(res.GetRows()), pageSize)
			return nil, nil, false
		}
		if pages == 0 && res.GetPrevPageToken() != "" {
			t.Errorf("first page of %s returned non-empty prev_page_token", sql)
			return nil, nil, false
		}
		if pages > 0 && res.GetPrevPageToken() == "" {
			t.Errorf("forward page %d of %s returned empty prev_page_token", pages, sql)
			return nil, nil, false
		}
		fwd = append(fwd, res.GetRows()...)
		lastPrev = res.GetPrevPageToken()
		lastPage = res.GetRows()
		if res.GetNextPageToken() == "" {
			break
		}
		tok = res.GetNextPageToken()
		if pages > len(wantRows)+5 {
			t.Errorf("forward pagination loop exceeded bound on %s", sql)
			return nil, nil, false
		}
	}
	checkTwinRows(t, func() string { return fmt.Sprintf("forward pagination of %s (page_size=%d)", sql, pageSize) }, true, fwd, wantRows)

	if lastPrev == "" {
		return fwd, fwd, true
	}
	revPages := [][]*osmiav1.Row{lastPage}
	for bPages, tok := 0, lastPrev; tok != ""; bPages++ {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, Tenant: tenantKey(tn), PageSize: pageSize, PageToken: tok})
		if out.code != 0 {
			t.Errorf("backward page %d of %s = %v, want rows", bPages, sql, out)
			return nil, nil, false
		}
		if uint32(len(res.GetRows())) > pageSize {
			t.Errorf("backward page %d of %s returned %d rows, want <= %d", bPages, sql, len(res.GetRows()), pageSize)
			return nil, nil, false
		}
		if res.GetNextPageToken() == "" {
			t.Errorf("backward page %d of %s returned empty next_page_token", bPages, sql)
			return nil, nil, false
		}
		revPages = append(revPages, res.GetRows())
		tok = res.GetPrevPageToken()
		if bPages > len(wantRows)+5 {
			t.Errorf("backward pagination loop exceeded bound on %s", sql)
			return nil, nil, false
		}
	}
	for i := len(revPages) - 1; i >= 0; i-- {
		bwd = append(bwd, revPages[i]...)
	}
	checkTwinRows(t, func() string { return fmt.Sprintf("backward pagination of %s (page_size=%d)", sql, pageSize) }, true, bwd, wantRows)
	return fwd, bwd, true
}

func walkInteractivePages(t *testing.T, tx *txStream, sql string, pageSize uint32, wantRows []*osmiav1.Row) (fwd, bwd []*osmiav1.Row, ok bool) {
	t.Helper()
	var tok, lastPrev string
	var lastPage []*osmiav1.Row
	for pages := 0; ; pages++ {
		res := tx.run(t, &osmiav1.SqlStep{Sql: sql, PageSize: pageSize, PageToken: tok})
		rows := res.GetRows().GetRows()
		if uint32(len(rows)) > pageSize {
			t.Errorf("tx forward page %d of %s returned %d rows, want <= %d", pages, sql, len(rows), pageSize)
			return nil, nil, false
		}
		if res.GetMatchedCount() != uint64(len(rows)) {
			t.Errorf("tx forward page %d of %s matched_count = %d, want %d", pages, sql, res.GetMatchedCount(), len(rows))
			return nil, nil, false
		}
		if pages == 0 && res.GetPrevPageToken() != "" {
			t.Errorf("tx first page of %s returned non-empty prev_page_token", sql)
			return nil, nil, false
		}
		if pages > 0 && res.GetPrevPageToken() == "" {
			t.Errorf("tx forward page %d of %s returned empty prev_page_token", pages, sql)
			return nil, nil, false
		}
		fwd = append(fwd, rows...)
		lastPrev = res.GetPrevPageToken()
		lastPage = rows
		if res.GetNextPageToken() == "" {
			break
		}
		tok = res.GetNextPageToken()
		if pages > len(wantRows)+5 {
			t.Errorf("tx forward pagination loop exceeded bound on %s", sql)
			return nil, nil, false
		}
	}
	checkTwinRows(t, func() string { return fmt.Sprintf("tx forward pagination of %s (page_size=%d)", sql, pageSize) }, true, fwd, wantRows)

	if lastPrev == "" {
		return fwd, fwd, true
	}
	revPages := [][]*osmiav1.Row{lastPage}
	for bPages, tok := 0, lastPrev; tok != ""; bPages++ {
		res := tx.run(t, &osmiav1.SqlStep{Sql: sql, PageSize: pageSize, PageToken: tok})
		rows := res.GetRows().GetRows()
		if uint32(len(rows)) > pageSize {
			t.Errorf("tx backward page %d of %s returned %d rows, want <= %d", bPages, sql, len(rows), pageSize)
			return nil, nil, false
		}
		if res.GetMatchedCount() != uint64(len(rows)) {
			t.Errorf("tx backward page %d of %s matched_count = %d, want %d", bPages, sql, res.GetMatchedCount(), len(rows))
			return nil, nil, false
		}
		if res.GetNextPageToken() == "" {
			t.Errorf("tx backward page %d of %s returned empty next_page_token", bPages, sql)
			return nil, nil, false
		}
		revPages = append(revPages, rows)
		tok = res.GetPrevPageToken()
		if bPages > len(wantRows)+5 {
			t.Errorf("tx backward pagination loop exceeded bound on %s", sql)
			return nil, nil, false
		}
	}
	for i := len(revPages) - 1; i >= 0; i-- {
		bwd = append(bwd, revPages[i]...)
	}
	checkTwinRows(t, func() string { return fmt.Sprintf("tx backward pagination of %s (page_size=%d)", sql, pageSize) }, true, bwd, wantRows)
	return fwd, bwd, true
}

// countKeys adds to keys the kind of the key of each read of the query sql
// that EXPLAIN shows, including ORDER BY-only INDEX reads and multi-index
// bitmap combinations on one table read.
func countKeys(t *testing.T, cl *client, sql string, keys map[string]int) {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "EXPLAIN " + sql})
	if got.code != 0 {
		t.Errorf("EXPLAIN %s = %v, want its rows", sql, got)
		return
	}
	byPath := map[string]int{}
	for _, row := range res.GetRows() {
		vs := row.GetValues()
		kind := vs[3].GetStringValue()
		cols := vs[5].GetArrayValue().GetValues()
		path := vs[6].GetStringValue()
		if kind == "INDEX" {
			byPath[path]++
		}
		switch {
		case len(cols) == 0 && kind == "INDEX":
			keys["ORDER BY INDEX"]++
			continue
		case len(cols) == 0:
			continue
		case kind == "INDEX" && slices.Contains([]string{"tags", "names"}, cols[0].GetStringValue()):
			kind = "multi-valued INDEX"
		case kind == "PRIMARY_KEY" && cols[0].GetStringValue() == querygen.KeyLink:
			kind = "PRIMARY KEY of a link"
		}
		keys[kind]++
	}
	for _, n := range byPath {
		if n >= 2 {
			keys["multi-index bitmap"]++
		}
	}
}
