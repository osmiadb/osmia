package querygen_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor"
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

func runUnpaginated(t *testing.T, p *queryprocessor.Processor, sql string) [][]types.Value {
	t.Helper()
	sink := &querySink{}
	if err := p.Query(t.Context(), tenant.ID{}, sql, nil, sink); err != nil {
		t.Fatalf("unpaginated %q: %v", sql, err)
	}
	return sink.rows
}

func walkForwardAndBackward(t *testing.T, p *queryprocessor.Processor, sql string, pageSize uint32, want [][]types.Value) {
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
		toks, err := p.QueryPage(t.Context(), tenant.ID{}, sql, nil, pageSize, tok, sink)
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

	// Walk backward starting from the last page's prev_page_token until empty.
	if lastPrev == "" {
		return
	}
	revPages := [][][]types.Value{lastPage}
	tok = lastPrev
	bPages := 0
	for tok != "" {
		sink := &querySink{}
		toks, err := p.QueryPage(t.Context(), tenant.ID{}, sql, nil, pageSize, tok, sink)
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
				parts[j] = fmt.Sprintf("%#v", v)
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

func TestPaginatedIndexEquivalence(t *testing.T) {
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

	execBatch := func(sqls ...string) {
		t.Helper()
		steps := make([]queryprocessor.Step, 0, len(sqls))
		for _, s := range sqls {
			if s != "" {
				steps = append(steps, queryprocessor.Step{SQL: s})
			}
		}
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
			execBatch(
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
		execBatch(creates...)

		for round := range 2 {
			var inserts []string
			for _, tw := range g.Insert(5) {
				inserts = append(inserts, tw.Indexed, tw.Plain)
			}
			execBatch(inserts...)
			for range 8 {
				tw := g.Write()
				execBatch(tw.Indexed, tw.Plain)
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
					// EXPLAIN with the returned next_page_token must succeed and emit empty tokens.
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
