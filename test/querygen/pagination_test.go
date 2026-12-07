package querygen_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/test/querygen"
)

type querySink struct {
	rows [][]types.Value
}

func (s *querySink) Columns([]bind.Column) error { return nil }
func (s *querySink) Row(v []types.Value) error {
	s.rows = append(s.rows, slices.Clone(v))
	return nil
}

func runUnpaginatedIn(t *testing.T, p *queryprocessor.Processor, tn tenant.ID, sql string) [][]types.Value {
	t.Helper()
	sink := &querySink{}
	if err := p.Query(t.Context(), tn, sql, nil, sink); err != nil {
		t.Fatalf("unpaginated (tenant=%v) %q: %v", tn, sql, err)
	}
	return sink.rows
}

func runUnpaginated(t *testing.T, p *queryprocessor.Processor, sql string) [][]types.Value {
	t.Helper()
	return runUnpaginatedIn(t, p, tenant.ID{}, sql)
}

func walkForwardAndBackwardIn(t *testing.T, p *queryprocessor.Processor, tn tenant.ID, sql string, pageSize uint32, want [][]types.Value) {
	t.Helper()
	var (
		fwdRows  [][]types.Value
		tok      string
		lastPrev string
		lastPage [][]types.Value
		pages    int
	)
	for {
		sink := &querySink{}
		toks, err := p.QueryPage(t.Context(), tn, sql, nil, pageSize, tok, sink)
		if err != nil {
			t.Fatalf("forward page %d (size=%d) %q: %v", pages, pageSize, sql, err)
		}
		if uint32(len(sink.rows)) > pageSize {
			t.Fatalf("forward page %d (size=%d) %q returned %d rows", pages, pageSize, sql, len(sink.rows))
		}
		if pages == 0 && toks.Prev != "" {
			t.Fatalf("first page (size=%d) %q returned non-empty prev_page_token", pageSize, sql)
		}
		if pages > 0 && toks.Prev == "" {
			t.Fatalf("page %d (size=%d) %q returned empty prev_page_token", pages, pageSize, sql)
		}
		fwdRows = append(fwdRows, sink.rows...)
		lastPrev = toks.Prev
		lastPage = sink.rows
		pages++
		if toks.Next == "" {
			break
		}
		tok = toks.Next
		if pages > len(want)+5 {
			t.Fatalf("forward pagination loop exceeded bound on %q", sql)
		}
	}
	assertRowsEqual(t, sql+" [forward]", fwdRows, want)

	if lastPrev == "" {
		return
	}
	revPages := [][][]types.Value{lastPage}
	tok = lastPrev
	bPages := 0
	for tok != "" {
		sink := &querySink{}
		toks, err := p.QueryPage(t.Context(), tn, sql, nil, pageSize, tok, sink)
		if err != nil {
			t.Fatalf("backward page %d (size=%d) %q: %v", bPages, pageSize, sql, err)
		}
		if uint32(len(sink.rows)) > pageSize {
			t.Fatalf("backward page %d (size=%d) %q returned %d rows", bPages, pageSize, sql, len(sink.rows))
		}
		if toks.Next == "" {
			t.Fatalf("backward page %d (size=%d) %q returned empty next_page_token", bPages, pageSize, sql)
		}
		revPages = append(revPages, sink.rows)
		tok = toks.Prev
		bPages++
		if bPages > len(want)+5 {
			t.Fatalf("backward pagination loop exceeded bound on %q", sql)
		}
	}
	var bwdRows [][]types.Value
	for i := len(revPages) - 1; i >= 0; i-- {
		bwdRows = append(bwdRows, revPages[i]...)
	}
	assertRowsEqual(t, sql+" [backward]", bwdRows, want)
}

func walkForwardAndBackward(t *testing.T, p *queryprocessor.Processor, sql string, pageSize uint32, want [][]types.Value) {
	t.Helper()
	walkForwardAndBackwardIn(t, p, tenant.ID{}, sql, pageSize, want)
}

func walkInteractiveForwardAndBackward(t *testing.T, itx *queryprocessor.Interactive, sql string, pageSize uint32, want [][]types.Value) {
	t.Helper()
	var (
		fwdRows  [][]types.Value
		tok      string
		lastPrev string
		lastPage [][]types.Value
		pages    int
	)
	for {
		res, err := itx.Execute(queryprocessor.Step{SQL: sql, PageSize: pageSize, PageToken: tok})
		if err != nil {
			t.Fatalf("tx forward page %d (size=%d) %q: %v", pages, pageSize, sql, err)
		}
		if uint32(len(res.Rows)) > pageSize {
			t.Fatalf("tx forward page %d (size=%d) %q returned %d rows", pages, pageSize, sql, len(res.Rows))
		}
		if res.Count != uint64(len(res.Rows)) {
			t.Fatalf("tx forward page %d (size=%d) %q count = %d, want %d", pages, pageSize, sql, res.Count, len(res.Rows))
		}
		if pages == 0 && res.PrevPageToken != "" {
			t.Fatalf("tx first page (size=%d) %q returned non-empty prev_page_token", pageSize, sql)
		}
		if pages > 0 && res.PrevPageToken == "" {
			t.Fatalf("tx page %d (size=%d) %q returned empty prev_page_token", pages, pageSize, sql)
		}
		fwdRows = append(fwdRows, res.Rows...)
		lastPrev = res.PrevPageToken
		lastPage = res.Rows
		pages++
		if res.NextPageToken == "" {
			break
		}
		tok = res.NextPageToken
		if pages > len(want)+5 {
			t.Fatalf("tx forward pagination loop exceeded bound on %q", sql)
		}
	}
	assertRowsEqual(t, sql+" [tx forward]", fwdRows, want)

	if lastPrev == "" {
		return
	}
	revPages := [][][]types.Value{lastPage}
	tok = lastPrev
	bPages := 0
	for tok != "" {
		res, err := itx.Execute(queryprocessor.Step{SQL: sql, PageSize: pageSize, PageToken: tok})
		if err != nil {
			t.Fatalf("tx backward page %d (size=%d) %q: %v", bPages, pageSize, sql, err)
		}
		if uint32(len(res.Rows)) > pageSize {
			t.Fatalf("tx backward page %d (size=%d) %q returned %d rows", bPages, pageSize, sql, len(res.Rows))
		}
		if res.Count != uint64(len(res.Rows)) {
			t.Fatalf("tx backward page %d (size=%d) %q count = %d, want %d", bPages, pageSize, sql, res.Count, len(res.Rows))
		}
		if res.NextPageToken == "" {
			t.Fatalf("tx backward page %d (size=%d) %q returned empty next_page_token", bPages, pageSize, sql)
		}
		revPages = append(revPages, res.Rows)
		tok = res.PrevPageToken
		bPages++
		if bPages > len(want)+5 {
			t.Fatalf("tx backward pagination loop exceeded bound on %q", sql)
		}
	}
	var bwdRows [][]types.Value
	for i := len(revPages) - 1; i >= 0; i-- {
		bwdRows = append(bwdRows, revPages[i]...)
	}
	assertRowsEqual(t, sql+" [tx backward]", bwdRows, want)
}

func assertRowsEqual(t *testing.T, label string, got, want [][]types.Value) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %d rows, want %d rows", label, len(got), len(want))
	}
	for i := range want {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("%s: row %d has %d cols, want %d", label, i, len(got[i]), len(want[i]))
		}
		for j := range want[i] {
			if !types.Equal(got[i][j], want[i][j]) {
				t.Fatalf("%s: row %d col %d mismatch: got %v, want %v", label, i, j, got[i][j], want[i][j])
			}
		}
	}
}

func assertRowMultisetsEqual(t *testing.T, label string, got, want [][]types.Value) {
	t.Helper()
	encode := func(rows [][]types.Value) []string {
		out := make([]string, len(rows))
		for i, r := range rows {
			parts := make([]string, len(r))
			for j, v := range r {
				parts[j] = fmt.Sprintf("%#v", v.WithoutTenant())
			}
			out[i] = strings.Join(parts, "\x00")
		}
		slices.Sort(out)
		return out
	}
	g, w := encode(got), encode(want)
	if !slices.Equal(g, w) {
		t.Fatalf("%s: multiset mismatch:\ngot:\n%s\nwant:\n%s", label, strings.Join(g, "\n"), strings.Join(w, "\n"))
	}
}

func recordQueryFeatures(sql string, features map[string]int) {
	for _, tok := range []string{
		" AND ", " OR ", "NOT (", " IN (SELECT ", " IS NULL", " IS NOT NULL",
		"has(", "has_any(", "has_all(", "ARRAY[]",
		" ASC", " DESC", " NULLS FIRST", " NULLS LAST", " BETWEEN ",
	} {
		if strings.Contains(sql, tok) {
			features[tok]++
		}
	}
}

func recordExplainFeatures(t *testing.T, p *queryprocessor.Processor, sql string, features map[string]int) {
	t.Helper()
	rows := runUnpaginated(t, p, "EXPLAIN "+sql)
	byPath := map[string]int{}
	for _, r := range rows {
		keyType := r[3].AsString()
		path := r[7].AsString()
		rangeCols := r[5].Elems()
		switch keyType {
		case "INDEX":
			if len(rangeCols) == 0 {
				features["explain_order_only_index"]++
			} else {
				features["explain_index"]++
			}
			byPath[path]++
		case "REF":
			features["explain_ref"]++
			byPath[path]++
		}
	}
	for _, n := range byPath {
		if n >= 2 {
			features["explain_multi_index"]++
		}
	}
}

func openInMemoryProcessor(t *testing.T) *queryprocessor.Processor {
	t.Helper()
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, err := node.Open(node.Options{
		InMemory: true,
		Clock:    clock.Real{},
		Metrics:  reg,
		Stop:     func(_ context.Context, err error) error { return err },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := n.Close(context.Background(), false); cerr != nil {
			t.Errorf("close node: %v", cerr)
		}
	})
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPaginatedIndexEquivalence(t *testing.T) {
	p := openInMemoryProcessor(t)

	execBatch := func(sqls ...string) []queryprocessor.Step {
		steps := make([]queryprocessor.Step, 0, len(sqls))
		for _, s := range sqls {
			if s != "" {
				steps = append(steps, queryprocessor.Step{SQL: s})
			}
		}
		return steps
	}
	mustExec := func(sqls ...string) {
		t.Helper()
		steps := execBatch(sqls...)
		if len(steps) == 0 {
			return
		}
		if _, err := p.ExecuteTx(t.Context(), tenant.ID{}, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx %v: %v", sqls, err)
		}
	}

	pageSizes := []uint32{1, 2, 3, 5, 100}
	features := map[string]int{}
	for seed := range uint64(5) {
		if seed > 0 {
			mustExec(
				"DROP TABLE IF EXISTS i_t3",
				"DROP TABLE IF EXISTS i_t2",
				"DROP TABLE IF EXISTS i_t1",
				"DROP TABLE IF EXISTS i_t0",
				"DROP TABLE IF EXISTS p_t3",
				"DROP TABLE IF EXISTS p_t2",
				"DROP TABLE IF EXISTS p_t1",
				"DROP TABLE IF EXISTS p_t0",
			)
		}
		g := querygen.NewIndexGen(rand.New(rand.NewPCG(seed+11, seed+2026)))
		var creates []string
		for _, tw := range g.Create() {
			creates = append(creates, tw.Indexed, tw.Plain)
		}
		mustExec(creates...)

		for round := range 2 {
			var inserts []string
			for _, tw := range g.Insert(5) {
				inserts = append(inserts, tw.Indexed, tw.Plain)
			}
			mustExec(inserts...)
			for range 8 {
				tw := g.Write()
				res, err := p.ExecuteTx(t.Context(), tenant.ID{}, execBatch(tw.Indexed, tw.Plain), nil, nil)
				if err != nil {
					t.Fatalf("Write %s / %s: %v", tw.Indexed, tw.Plain, err)
				}
				if res[0].Count != res[1].Count {
					t.Fatalf("Write count mismatch %s (%d) vs %s (%d)", tw.Indexed, res[0].Count, tw.Plain, res[1].Count)
				}
				assertRowMultisetsEqual(t, tw.Indexed+" vs "+tw.Plain, res[0].Rows, res[1].Rows)
			}
			for range 30 {
				tw := g.Query()
				recordQueryFeatures(tw.Indexed, features)
				recordExplainFeatures(t, p, tw.Indexed, features)
				gotIdx := runUnpaginated(t, p, tw.Indexed)
				gotPlain := runUnpaginated(t, p, tw.Plain)
				if tw.Ordered {
					assertRowsEqual(t, tw.Indexed+" vs "+tw.Plain, gotIdx, gotPlain)
				} else {
					assertRowMultisetsEqual(t, tw.Indexed+" vs "+tw.Plain, gotIdx, gotPlain)
				}
			}
			for qIdx := range 40 {
				tw := g.PaginatedQuery()
				recordQueryFeatures(tw.Indexed, features)
				recordExplainFeatures(t, p, tw.Indexed, features)
				refIdx := runUnpaginated(t, p, tw.RefIndexed)
				refPlain := runUnpaginated(t, p, tw.RefPlain)
				if tw.SameOrder {
					assertRowsEqual(t, tw.Indexed+" vs "+tw.Plain, refIdx, refPlain)
				}
				ps1 := pageSizes[(qIdx+round)%len(pageSizes)]
				ps2 := pageSizes[(qIdx+round+2)%len(pageSizes)]
				for _, ps := range []uint32{ps1, ps2} {
					walkForwardAndBackward(t, p, tw.Indexed, ps, refIdx)
					walkForwardAndBackward(t, p, tw.Plain, ps, refPlain)
				}
				if qIdx%10 == 0 {
					res, err := p.ExecuteTx(t.Context(), tenant.ID{}, []queryprocessor.Step{
						{SQL: tw.Indexed, PageSize: ps1},
					}, nil, nil)
					if err != nil {
						t.Fatalf("ExecuteTx paginated %q: %v", tw.Indexed, err)
					}
					wantFirst := refIdx
					if len(wantFirst) > int(ps1) {
						wantFirst = wantFirst[:ps1]
					}
					assertRowsEqual(t, tw.Indexed+" [ExecuteTx]", res[0].Rows, wantFirst)
					if res[0].Count != uint64(len(res[0].Rows)) {
						t.Fatalf("ExecuteTx Count = %d, want %d", res[0].Count, len(res[0].Rows))
					}
					if res[0].NextPageToken != "" {
						expSink := &querySink{}
						expToks, err := p.QueryPage(t.Context(), tenant.ID{}, "EXPLAIN "+tw.Indexed, nil, ps1, res[0].NextPageToken, expSink)
						if err != nil {
							t.Fatalf("EXPLAIN with page_token %q: %v", tw.Indexed, err)
						}
						if expToks.Next != "" || expToks.Prev != "" {
							t.Fatalf("EXPLAIN returned non-empty tokens: %+v", expToks)
						}
					}
				}
			}
		}
	}
	for _, req := range []string{
		" AND ", " OR ", "NOT (", " IN (SELECT ", " IS NULL", " IS NOT NULL",
		"has(", "has_any(", "has_all(", "ARRAY[]",
		" ASC", " DESC", " NULLS FIRST", " NULLS LAST", " BETWEEN ",
		"explain_index", "explain_ref", "explain_multi_index", "explain_order_only_index",
	} {
		if features[req] == 0 {
			t.Errorf("generated queries did not exercise required feature %q (counts=%v)", req, features)
		}
	}
}

// TestUncommittedTxIndexOverlayEquivalence verifies that intra-transaction
// uncommitted mutations (INSERT, UPDATE chains flipping NULLs/Arrays/typed
// columns/STORED columns, UPSERT with self-referencing REF paths, DELETE +
// same-PK re-INSERT) produce identical results between Indexed and Plain twins
// across ExecuteTx batches, interactive Transactions (including forward and
// backward paginated walks, Commit, and Rollback), and TENANT KEY tables.
func TestUncommittedTxIndexOverlayEquivalence(t *testing.T) {
	p := openInMemoryProcessor(t)

	execIn := func(tn tenant.ID, sqls ...string) {
		t.Helper()
		steps := make([]queryprocessor.Step, 0, len(sqls))
		for _, s := range sqls {
			steps = append(steps, queryprocessor.Step{SQL: s})
		}
		if _, err := p.ExecuteTx(t.Context(), tn, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx(tenant=%v) %v: %v", tn, sqls, err)
		}
	}

	// Deterministic regression check for self-referencing REF path reads across
	// WHERE and RETURNING inside INSERT ... ON CONFLICT DO UPDATE.
	execIn(tenant.ID{},
		"CREATE TABLE i_upref (id INT64, a INT64, up Nullable(REF(i_upref)), PRIMARY KEY (id), INDEX (a))",
		"CREATE TABLE p_upref (id INT64, a INT64, up Nullable(INT64), PRIMARY KEY (id))",
	)
	execIn(tenant.ID{},
		"INSERT INTO i_upref (id, a, up) VALUES (1, 10, 1), (2, 20, 1)",
		"INSERT INTO p_upref (id, a, up) VALUES (1, 10, 1), (2, 20, 1)",
	)
	upRes, err := p.ExecuteTx(t.Context(), tenant.ID{}, []queryprocessor.Step{
		{SQL: "INSERT INTO i_upref (id, a, up) VALUES (1, 99, 1), (2, 30, 1) ON CONFLICT (id) DO UPDATE SET a = i_upref.up.a + excluded.a WHERE i_upref.up.a >= 0 RETURNING id, a, up.a"},
		{SQL: "INSERT INTO p_upref (id, a, up) VALUES (1, 99, 1), (2, 30, 1) ON CONFLICT (id) DO UPDATE SET a = (SELECT z.a FROM p_upref AS z WHERE z.id = p_upref.up) + excluded.a WHERE (SELECT z.a FROM p_upref AS z WHERE z.id = p_upref.up) >= 0 RETURNING id, a, (SELECT z.a FROM p_upref AS z WHERE z.id = p_upref.up)"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("self-referencing upsert: %v", err)
	}
	assertRowsEqual(t, "self-referencing upsert RETURNING", upRes[0].Rows, upRes[1].Rows)

	runSuite := func(t *testing.T, g *querygen.IndexGen, tn tenant.ID) {
		t.Helper()
		var inserts []string
		for _, tw := range g.Insert(5) {
			inserts = append(inserts, tw.Indexed, tw.Plain)
		}
		execIn(tn, inserts...)

		// 1. Multi-statement ExecuteTx batch mixing uncommitted writes and reads.
		var batchSteps []queryprocessor.Step
		type stepCheck struct {
			idx, plain int
			ordered    bool
			label      string
		}
		var checks []stepCheck
		addTwin := func(tw querygen.Twin, pageSize uint32, ordered bool) {
			iIdx := len(batchSteps)
			batchSteps = append(batchSteps, queryprocessor.Step{SQL: tw.Indexed, PageSize: pageSize})
			pIdx := len(batchSteps)
			batchSteps = append(batchSteps, queryprocessor.Step{SQL: tw.Plain, PageSize: pageSize})
			checks = append(checks, stepCheck{idx: iIdx, plain: pIdx, ordered: ordered, label: tw.Indexed + " vs " + tw.Plain})
		}
		addTwin(g.InsertOne(0, 1), 0, false)
		for _, tw := range g.UpdateSameRowChain() {
			addTwin(tw, 0, false)
		}
		addTwin(g.Upsert(), 0, false)
		for _, tw := range g.DeleteAndReinsert() {
			addTwin(tw, 0, false)
		}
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
		res, err := p.ExecuteTx(t.Context(), tn, batchSteps, nil, nil)
		if err != nil {
			t.Fatalf("ExecuteTx overlay batch: %v", err)
		}
		for _, ch := range checks {
			if res[ch.idx].Count != res[ch.plain].Count {
				t.Fatalf("ExecuteTx count mismatch on %s: %d vs %d", ch.label, res[ch.idx].Count, res[ch.plain].Count)
			}
			if ch.ordered {
				assertRowsEqual(t, ch.label, res[ch.idx].Rows, res[ch.plain].Rows)
			} else {
				assertRowMultisetsEqual(t, ch.label, res[ch.idx].Rows, res[ch.plain].Rows)
			}
		}

		// 2. Interactive Transactions with uncommitted mutations, multi-page
		// forward/backward walks, and alternating Rollback / Commit.
		for _, end := range []queryprocessor.End{queryprocessor.Rollback, queryprocessor.Commit} {
			snap := g.Snapshot()
			err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tn}, func(itx *queryprocessor.Interactive) (queryprocessor.End, error) {
				runTwin := func(tw querygen.Twin, ordered bool) {
					rIdx, err := itx.Execute(queryprocessor.Step{SQL: tw.Indexed})
					if err != nil {
						t.Fatalf("interactive %s: %v", tw.Indexed, err)
					}
					rPlain, err := itx.Execute(queryprocessor.Step{SQL: tw.Plain})
					if err != nil {
						t.Fatalf("interactive %s: %v", tw.Plain, err)
					}
					if rIdx.Count != rPlain.Count {
						t.Fatalf("interactive count mismatch %s (%d) vs %s (%d)", tw.Indexed, rIdx.Count, tw.Plain, rPlain.Count)
					}
					if ordered {
						assertRowsEqual(t, tw.Indexed+" vs "+tw.Plain, rIdx.Rows, rPlain.Rows)
					} else {
						assertRowMultisetsEqual(t, tw.Indexed+" vs "+tw.Plain, rIdx.Rows, rPlain.Rows)
					}
				}
				runTwin(g.InsertOne(1, 1), false)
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
					refIdx, err := itx.Execute(queryprocessor.Step{SQL: pq.RefIndexed})
					if err != nil {
						t.Fatalf("interactive ref %s: %v", pq.RefIndexed, err)
					}
					refPlain, err := itx.Execute(queryprocessor.Step{SQL: pq.RefPlain})
					if err != nil {
						t.Fatalf("interactive ref %s: %v", pq.RefPlain, err)
					}
					if pq.SameOrder {
						assertRowsEqual(t, pq.RefIndexed+" vs "+pq.RefPlain, refIdx.Rows, refPlain.Rows)
					}
					ps := uint32(1 + pIdx%3)
					walkInteractiveForwardAndBackward(t, itx, pq.Indexed, ps, refIdx.Rows)
					walkInteractiveForwardAndBackward(t, itx, pq.Plain, ps, refPlain.Rows)
				}
				return end, nil
			})
			if err != nil {
				t.Fatalf("interactive Transaction(commit=%v): %v", end, err)
			}
			if end == queryprocessor.Rollback {
				g.Restore(snap)
			}
			// Post-Commit / Post-Rollback parity via Query.
			for range 8 {
				q := g.Query()
				gotIdx := runUnpaginatedIn(t, p, tn, q.Indexed)
				gotPlain := runUnpaginatedIn(t, p, tn, q.Plain)
				if q.Ordered {
					assertRowsEqual(t, q.Indexed+" vs "+q.Plain, gotIdx, gotPlain)
				} else {
					assertRowMultisetsEqual(t, q.Indexed+" vs "+q.Plain, gotIdx, gotPlain)
				}
			}
		}
	}

	// Shared tables.
	gShared := querygen.NewIndexGen(rand.New(rand.NewPCG(77, 2026)))
	var creates []string
	for _, tw := range gShared.Create() {
		creates = append(creates, tw.Indexed, tw.Plain)
	}
	execIn(tenant.ID{}, creates...)
	runSuite(t, gShared, tenant.ID{})

	// TENANT KEY tables across two tenants + cross-tenant Query parity.
	gTen1 := querygen.NewTenantedIndexGen(rand.New(rand.NewPCG(99, 2026)))
	gTen2 := gTen1.NewTenant(rand.New(rand.NewPCG(100, 2026)))
	creates = nil
	for _, tw := range gTen1.Create() {
		creates = append(creates, tw.Indexed, tw.Plain)
	}
	execIn(tenant.ID{}, creates...)
	t1, err := tenant.Parse("t1", "test tenant")
	if err != nil {
		t.Fatal(err)
	}
	t2, err := tenant.Parse("t2", "test tenant")
	if err != nil {
		t.Fatal(err)
	}
	runSuite(t, gTen1, t1)
	runSuite(t, gTen2, t2)

	// Cross-tenant Query (no tenant ID) must match between Indexed and Plain twins.
	for range 20 {
		q := gTen1.CrossTenantQuery()
		gotIdx := runUnpaginated(t, p, q.Indexed)
		gotPlain := runUnpaginated(t, p, q.Plain)
		if q.Ordered {
			assertRowsEqual(t, q.Indexed+" vs "+q.Plain, gotIdx, gotPlain)
		} else {
			assertRowMultisetsEqual(t, q.Indexed+" vs "+q.Plain, gotIdx, gotPlain)
		}
	}
}

// TestRoaringMultiChunkIndexEquivalence exercises single-column bitmap indexes
// across 16-bit RoaringBitmap container boundaries (row_id crossing 65535 ->
// 65536 and 131071 -> 131072, covering high16 = 0, 1, 2) while mixing array,
// bitset, and run containers, verifying committed and uncommitted AND/OR/NOT,
// Array, STORED, ORDER BY, and forward/backward paginated queries against an
// unindexed plain twin.
func TestRoaringMultiChunkIndexEquivalence(t *testing.T) {
	dir := t.TempDir()
	openNode := func() *node.Node {
		t.Helper()
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		n, err := node.Open(node.Options{
			FS:      vfs.OS{},
			Dir:     dir,
			Clock:   clock.Real{},
			Metrics: reg,
			Stop:    func(_ context.Context, err error) error { return err },
		})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	execBatch := func(p *queryprocessor.Processor, sqls ...string) {
		t.Helper()
		steps := make([]queryprocessor.Step, len(sqls))
		for i, s := range sqls {
			steps[i] = queryprocessor.Step{SQL: s}
		}
		if _, err := p.ExecuteTx(t.Context(), tenant.ID{}, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx: %v", err)
		}
	}

	bumpRowIDCounter := func(tableName string, target uint64) *node.Node {
		t.Helper()
		n := openNode()
		view, err := n.Machine().Views().View()
		if err != nil {
			t.Fatal(err)
		}
		catVer := view.CatalogVersion()
		cr := catalog.Get(view.Get)
		targetObj, found, err := cr.Name(catalog.PublicID, tableName)
		if err != nil || !found {
			if cerr := view.Close(); cerr != nil {
				t.Errorf("close view: %v", cerr)
			}
			t.Fatalf("lookup table %s: found=%v err=%v", tableName, found, err)
		}
		if err := view.Close(); err != nil {
			t.Fatal(err)
		}

		ctrKey, err := keyspace.RowIdCounterKey(uint64(targetObj.ID), keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		ctrVal, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: target})
		if err != nil {
			t.Fatal(err)
		}
		lt := n.Machine().Views().LeaderTime()
		entry, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime:     lt,
			CatalogVersion: catVer,
			Mutations:      []logentry.Mutation{logentry.TablePut{Key: ctrKey, Value: ctrVal}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n.Journal().Append(t.Context(), entry); err != nil {
			t.Fatal(err)
		}
		if err := n.Close(t.Context(), false); err != nil {
			t.Fatal(err)
		}
		return openNode()
	}

	// Phase 1: Create tables and populate high16 = 0 with a mix of containers:
	// - a = 1 on every even id from 1..8200 (4,100 non-contiguous row_ids > 4,096 -> bitsetContainer across disk chunks 0..2)
	// - b = 1 on contiguous ids 1..300 (300 contiguous row_ids -> TagRun + runContainer)
	// - s = 'rare' on 10 sparse ids -> TagArray + arrayContainer
	n := openNode()
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	execBatch(p,
		"CREATE TABLE i_mc (id INT64, a INT64, b Nullable(INT64), s Nullable(STRING), d Nullable(DECIMAL(10, 2)), tags Array(INT64), g Nullable(INT64) AS (CASE WHEN b IS NULL THEN NULL ELSE a * 10 + b END) STORED, PRIMARY KEY (id), INDEX (a), INDEX (b), INDEX (s), INDEX (d), INDEX (tags), INDEX (g))",
		"CREATE TABLE p_mc (id INT64, a INT64, b Nullable(INT64), s Nullable(STRING), d Nullable(DECIMAL(10, 2)), tags Array(INT64), g Nullable(INT64) AS (CASE WHEN b IS NULL THEN NULL ELSE a * 10 + b END) STORED, PRIMARY KEY (id))",
	)

	// Seed 16 rows then double via INSERT ... SELECT to reach 8,192 rows fast.
	var initVals []string
	for id := 1; id <= 16; id++ {
		bVal := "1"
		sVal := "NULL"
		if id == 1 || id == 8 {
			sVal = "'rare'"
		}
		dVal := "1.00"
		if id%3 == 0 {
			dVal = "2.50"
		}
		initVals = append(initVals, fmt.Sprintf("(%d, %d, %s, %s, %s, ARRAY[%d, %d])", id, id%2, bVal, sVal, dVal, id%4, (id+1)%4))
	}
	execBatch(p,
		"INSERT INTO i_mc (id, a, b, s, d, tags) VALUES "+strings.Join(initVals, ", "),
		"INSERT INTO p_mc (id, a, b, s, d, tags) VALUES "+strings.Join(initVals, ", "),
	)
	for size := 16; size < 8192; size *= 2 {
		// Keep b = 1 on rows 1..300 (contiguous runContainer), NULL on id%5 == 0,
		// and s = 'rare' on sparse rows (arrayContainer).
		insertSel := func(tbl string) string {
			return fmt.Sprintf(
				"INSERT INTO %s (id, a, b, s, d, tags) SELECT id + %d, (id + %d) %% 2, "+
					"CASE WHEN id + %d <= 300 THEN 1 WHEN (id + %d) %% 5 = 0 THEN NULL ELSE 2 END, "+
					"CASE WHEN (id + %d) %% 1024 = 7 THEN 'rare' ELSE 'bulk' END, "+
					"CASE WHEN (id + %d) %% 3 = 0 THEN 2.50 ELSE 1.0 END, "+
					"CASE WHEN (id + %d) %% 7 = 0 THEN CAST(ARRAY[] AS Array(INT64)) ELSE ARRAY[(id + %d) %% 4] END "+
					"FROM %s",
				tbl, size, size, size, size, size, size, size, size, tbl,
			)
		}
		execBatch(p, insertSel("i_mc"), insertSel("p_mc"))
	}
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatal(err)
	}

	// Phase 2: Bump RowIdCounter to 65530 and insert 20 rows crossing 65535 -> 65536 (high16: 0 -> 1).
	n = bumpRowIDCounter("i_mc", 65530)
	p, err = n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	insertChunkRows := func(startID int) {
		var rows []string
		for k := range 20 {
			id := startID + k
			aVal := id % 2
			bVal := "1"
			if k%4 == 0 {
				bVal = "NULL"
			} else if k%3 == 0 {
				bVal = "2"
			}
			sVal := "'hi'"
			if k%5 == 0 {
				sVal = "'rare'"
			}
			dVal := "1.0"
			if k%2 == 1 {
				dVal = "1.00"
			}
			tagsVal := fmt.Sprintf("ARRAY[%d, 9]", k%3)
			if k%6 == 0 {
				tagsVal = "CAST(ARRAY[] AS Array(INT64))"
			}
			rows = append(rows, fmt.Sprintf("(%d, %d, %s, %s, %s, %s)", id, aVal, bVal, sVal, dVal, tagsVal))
		}
		execBatch(p,
			"INSERT INTO i_mc (id, a, b, s, d, tags) VALUES "+strings.Join(rows, ", "),
			"INSERT INTO p_mc (id, a, b, s, d, tags) VALUES "+strings.Join(rows, ", "),
		)
	}
	insertChunkRows(100001)
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatal(err)
	}

	// Phase 3: Bump RowIdCounter to 131068 and insert 20 rows crossing 131071 -> 131072 (high16: 1 -> 2).
	n = bumpRowIDCounter("i_mc", 131068)
	p, err = n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := n.Close(context.Background(), false); cerr != nil {
			t.Errorf("close disk node: %v", cerr)
		}
	})
	insertChunkRows(200001)

	// Self-verify that row_id_map actually holds live row IDs in high16 = 0, 1, 2
	// including exact boundaries 65535, 65536, 131071, 131072.
	view, err := n.Machine().Views().View()
	if err != nil {
		t.Fatal(err)
	}
	cr := catalog.Get(view.Get)
	mcObj, _, err := cr.Name(catalog.PublicID, "i_mc")
	if err != nil {
		if cerr := view.Close(); cerr != nil {
			t.Errorf("close view: %v", cerr)
		}
		t.Fatal(err)
	}
	span, err := keyspace.RowIdMapSpan(uint64(mcObj.ID), keyspace.NoTenant().Scope())
	if err != nil {
		if cerr := view.Close(); cerr != nil {
			t.Errorf("close view: %v", cerr)
		}
		t.Fatal(err)
	}
	highs := map[uint64]int{}
	exact := map[uint64]bool{}
	if err := view.Scan(span.Start, span.End, func(k, _ []byte) error {
		_, _, rid, derr := keyspace.DecodeRowIdMapKey(k, false)
		if derr != nil {
			return derr
		}
		highs[rid>>16]++
		if rid == 65535 || rid == 65536 || rid == 131071 || rid == 131072 {
			exact[rid] = true
		}
		return nil
	}); err != nil {
		if cerr := view.Close(); cerr != nil {
			t.Errorf("close view: %v", cerr)
		}
		t.Fatal(err)
	}
	if err := view.Close(); err != nil {
		t.Fatal(err)
	}
	for _, h := range []uint64{0, 1, 2} {
		if highs[h] == 0 {
			t.Fatalf("i_mc row_id_map missing high16=%d (counts=%v)", h, highs)
		}
	}
	for _, rid := range []uint64{65535, 65536, 131071, 131072} {
		if !exact[rid] {
			t.Fatalf("i_mc row_id_map missing exact boundary row_id=%d", rid)
		}
	}

	// Committed AND / OR / NOT + Array + STORED + ORDER BY + forward/backward pagination.
	queries := []string{
		"SELECT id, a, b, s, g FROM %s WHERE (a = 1 AND b = 1) OR s = 'rare' ORDER BY id ASC",
		"SELECT id, a, b, s, g FROM %s WHERE a = 0 AND NOT (b = 2) AND s = 'rare' ORDER BY g DESC NULLS FIRST, id DESC",
		"SELECT id, a, b, s, g FROM %s WHERE (has(tags, 9) OR s = 'rare') AND d = 1.000 ORDER BY d ASC NULLS LAST, id ASC",
		"SELECT id, a, b, s, g FROM %s WHERE NOT (s = 'bulk') AND (b IS NULL OR g = 11) ORDER BY b ASC NULLS FIRST, id ASC",
		"SELECT id, a, b, s, g FROM %s WHERE id >= 100000 AND (has_any(tags, ARRAY[0, 9]) OR has_all(tags, CAST(ARRAY[] AS Array(INT64)))) ORDER BY s DESC NULLS LAST, id DESC",
	}
	for qi, tmpl := range queries {
		idxSQL := fmt.Sprintf(tmpl, "i_mc")
		plainSQL := fmt.Sprintf(tmpl, "p_mc")
		want := runUnpaginated(t, p, plainSQL)
		got := runUnpaginated(t, p, idxSQL)
		assertRowsEqual(t, idxSQL+" vs "+plainSQL, got, want)
		// Walk pages on selective multi-chunk queries (covering rows across high16 = 0, 1, 2).
		if qi >= 1 {
			walkForwardAndBackward(t, p, idxSQL, 7, want)
			walkForwardAndBackward(t, p, plainSQL, 7, want)
		}
	}

	// Uncommitted interactive overlay spanning high16 = 0 (65535), high16 = 1
	// (65536, 131071), and high16 = 2 (131072, plus new insert >= 131089),
	// verified under both Rollback and Commit.
	for _, end := range []queryprocessor.End{queryprocessor.Rollback, queryprocessor.Commit} {
		err := p.Transaction(t.Context(), queryprocessor.Begin{}, func(itx *queryprocessor.Interactive) (queryprocessor.End, error) {
			dmls := []string{
				// Mutate boundary rows at 65535 (id=100005), 65536 (id=100006), 131071 (id=200003), 131072 (id=200004).
				"UPDATE %s SET a = 1, b = NULL, s = 'rare', tags = ARRAY[9, 1] WHERE id IN (100005, 100006, 200003)",
				"UPDATE %s SET a = 0, b = 1, s = 'rare', d = 1.00, tags = ARRAY[9] WHERE id = 200004",
				// Delete + re-insert at 65536 boundary (allocates fresh row_id in high16 = 2).
				"DELETE FROM %s WHERE id = 100006",
				"INSERT INTO %s (id, a, b, s, d, tags) VALUES (100006, 1, 1, 'rare', 1.0, ARRAY[9])",
				// Fresh insert in high16 = 2.
				"INSERT INTO %s (id, a, b, s, d, tags) VALUES (300001, 1, 1, 'rare', 1.00, ARRAY[9])",
			}
			for _, tmpl := range dmls {
				rI, err := itx.Execute(queryprocessor.Step{SQL: fmt.Sprintf(tmpl, "i_mc")})
				if err != nil {
					t.Fatalf("tx dml i_mc: %v", err)
				}
				rP, err := itx.Execute(queryprocessor.Step{SQL: fmt.Sprintf(tmpl, "p_mc")})
				if err != nil {
					t.Fatalf("tx dml p_mc: %v", err)
				}
				if rI.Count != rP.Count {
					t.Fatalf("tx dml count %d vs %d on %s", rI.Count, rP.Count, tmpl)
				}
			}
			for _, tmpl := range queries[1:] {
				idxSQL := fmt.Sprintf(tmpl, "i_mc")
				plainSQL := fmt.Sprintf(tmpl, "p_mc")
				refI, err := itx.Execute(queryprocessor.Step{SQL: idxSQL})
				if err != nil {
					t.Fatalf("tx ref %s: %v", idxSQL, err)
				}
				refP, err := itx.Execute(queryprocessor.Step{SQL: plainSQL})
				if err != nil {
					t.Fatalf("tx ref %s: %v", plainSQL, err)
				}
				assertRowsEqual(t, idxSQL+" vs "+plainSQL+" [uncommitted]", refI.Rows, refP.Rows)
				walkInteractiveForwardAndBackward(t, itx, idxSQL, 5, refP.Rows)
				walkInteractiveForwardAndBackward(t, itx, plainSQL, 5, refP.Rows)
			}
			return end, nil
		})
		if err != nil {
			t.Fatalf("multi-chunk interactive tx(commit=%v): %v", end, err)
		}
		for _, tmpl := range queries[1:] {
			idxSQL := fmt.Sprintf(tmpl, "i_mc")
			plainSQL := fmt.Sprintf(tmpl, "p_mc")
			assertRowsEqual(t, idxSQL+" post-tx", runUnpaginated(t, p, idxSQL), runUnpaginated(t, p, plainSQL))
		}
	}
}
