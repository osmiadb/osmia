package querygen_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/test/querygen"
)

func mintTestAdminPrincipal(t *testing.T, n *node.Node, p *queryprocessor.Processor) auth.LivePrincipal {
	t.Helper()
	var rawBytes [32]byte
	rawBytes[0] = 0x51
	raw := "osmia_tok_" + base64.RawURLEncoding.EncodeToString(rawBytes[:])
	sum := sha256.Sum256([]byte(raw))
	sql := "CREATE TOKEN test_admin WITH (role = 'admin', sha256 = '" + hex.EncodeToString(sum[:]) + "')"
	if _, _, err := p.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{{SQL: sql}}, nil, nil); err != nil {
		t.Fatalf("create test admin token: %v", err)
	}
	if err := n.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
		t.Fatalf("publish meta auth snapshot: %v", err)
	}
	snap, ok := n.AuthSnapshot()
	if !ok {
		t.Fatal("meta auth snapshot was not published after CREATE TOKEN")
	}
	now := clock.Real{}.Now()
	pr, af := auth.AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), now, snap, nil)
	if af != nil {
		t.Fatal(af)
	}
	lp, af := auth.VerifyLiveCredential(pr, now, snap)
	if af != nil {
		t.Fatal(af)
	}
	return lp
}

func authorizeDataTx(t *testing.T, lp auth.LivePrincipal, tn tenant.Key) auth.DataTxCap {
	t.Helper()
	c, err := auth.AuthorizeDataTx(lp, tn)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type querySink struct {
	cols []bind.Column
	rows [][]types.Value
}

func (s *querySink) Columns(cols []bind.Column) error {
	s.cols = slices.Clone(cols)
	return nil
}
func (s *querySink) Row(v []types.Value) error {
	s.rows = append(s.rows, slices.Clone(v))
	return nil
}

// paramMap returns the named parameters ps of a request, by their names.
func paramMap(ps map[string]querygen.Param) queryprocessor.ParamMap {
	if len(ps) == 0 {
		return nil
	}
	out := make(queryprocessor.ParamMap, len(ps))
	for name, v := range ps {
		var x types.Value
		switch v.Kind {
		case querygen.ParamNull:
			out[name] = bind.ParamSlot{State: bind.ParamNull, Value: types.Null()}
			continue
		case querygen.ParamInt:
			x = types.Int64Value(v.Ints[0])
		case querygen.ParamString:
			x = types.StringValue(v.Strings[0])
		case querygen.ParamInts:
			elems := make([]types.Value, len(v.Ints))
			for i, n := range v.Ints {
				elems[i] = types.Int64Value(n)
			}
			x = types.ArrayValue(elems)
		case querygen.ParamStrings:
			elems := make([]types.Value, len(v.Strings))
			for i, s := range v.Strings {
				elems[i] = types.StringValue(s)
			}
			x = types.ArrayValue(elems)
		}
		out[name] = bind.ParamSlot{State: bind.ParamValue, Value: x}
	}
	return out
}

func runUnpaginatedIn(t *testing.T, p *queryprocessor.Processor, tn tenant.Key, sql string) [][]types.Value {
	t.Helper()
	return runTwinIn(t, p, tn, sql, nil)
}

// runTwinIn runs the query sql with the named parameters params and the
// tenant ID tn, and returns its rows.
func runTwinIn(t *testing.T, p *queryprocessor.Processor, tn tenant.Key, sql string, params map[string]querygen.Param) [][]types.Value {
	t.Helper()
	sink := &querySink{}
	if err := p.Query(t.Context(), tn, sql, paramMap(params), sink); err != nil {
		t.Fatalf("unpaginated (tenant=%v) %q: %v", tn, sql, err)
	}
	return sink.rows
}

func runUnpaginated(t *testing.T, p *queryprocessor.Processor, sql string) [][]types.Value {
	t.Helper()
	return runUnpaginatedIn(t, p, tenant.Key{}, sql)
}

func walkForwardAndBackwardIn(t *testing.T, p *queryprocessor.Processor, tn tenant.Key, sql string, pageSize uint32, want [][]types.Value) {
	t.Helper()
	walkWithParams(t, p, tn, sql, nil, pageSize, want)
}

// walkWithParams reads every page of the query sql with the named
// parameters params forward, and then backward from the last page, and
// checks that each walk gives the rows want.
func walkWithParams(t *testing.T, p *queryprocessor.Processor, tn tenant.Key, sql string, params queryprocessor.ParamMap, pageSize uint32, want [][]types.Value) {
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
		toks, err := p.QueryPage(t.Context(), tn, sql, params, pageSize, tok, sink)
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
		toks, err := p.QueryPage(t.Context(), tn, sql, params, pageSize, tok, sink)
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
	walkForwardAndBackwardIn(t, p, tenant.Key{}, sql, pageSize, want)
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
		if res.MatchedCount != opt.Some(uint64(len(res.Rows))) {
			t.Fatalf("tx forward page %d (size=%d) %q matched_count = %v, want %d", pages, pageSize, sql, res.MatchedCount, len(res.Rows))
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
		if res.MatchedCount != opt.Some(uint64(len(res.Rows))) {
			t.Fatalf("tx backward page %d (size=%d) %q matched_count = %v, want %d", bPages, pageSize, sql, res.MatchedCount, len(res.Rows))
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
	pkWithRange := map[string]bool{}
	basePKPrefix := map[string]bool{}
	hopBases := map[string]bool{}
	for _, r := range rows {
		keyType := r[3].AsString()
		path := r[6].AsString()
		rangeCols := r[5].Elems()
		hopBase, _, isHop := strings.Cut(path, ".")
		switch keyType {
		case "PRIMARY_KEY":
			if len(rangeCols) > 0 {
				pkWithRange[path] = true
				if !isHop {
					lead := rangeCols[0].AsString()
					if lead == querygen.KeyLink || lead == "k1" || lead == "ck1" {
						basePKPrefix[path] = true
					}
				}
			}
		case "UNIQUE":
			features["explain_unique"]++
			if isHop {
				hopBases[hopBase] = true
			}
		case "INDEX":
			if len(rangeCols) == 0 {
				features["explain_order_only_index"]++
				if isHop {
					features["explain_cross_link_order"]++
				}
			} else {
				features["explain_index"]++
				if isHop {
					features["explain_cross_link_hop"]++
				}
			}
			if isHop {
				hopBases[hopBase] = true
			}
			byPath[path]++
		}
	}
	for hopBase := range hopBases {
		if basePKPrefix[hopBase] {
			features["explain_pk_prefix_link"]++
		}
	}
	for path, n := range byPath {
		if n >= 2 {
			features["explain_multi_index"]++
		}
		if !strings.Contains(path, ".") && n >= 1 && pkWithRange[path] {
			features["explain_bitmap_pk"]++
		}
	}
}

func openInMemoryNode(t *testing.T) (*node.Node, *queryprocessor.Processor) {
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
		Executor: backgroundtest.New(t, clock.Real{}),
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
	return n, p
}

func openInMemoryProcessor(t *testing.T) *queryprocessor.Processor {
	t.Helper()
	_, p := openInMemoryNode(t)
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
		if _, err := executeTx(p, t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx %v: %v", sqls, err)
		}
	}

	pageSizes := []uint32{1, 2, 3, 5, 100}
	features := map[string]int{}
	var prev *querygen.IndexGen
	for seed := range uint64(5) {
		if prev != nil {
			mustExec(prev.Drop()...)
		}
		g := querygen.NewIndexGen(rand.New(rand.NewPCG(seed+11, seed+2026)))
		prev = g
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
				res, err := executeTx(p, t.Context(), tenant.Key{}, execBatch(tw.Indexed, tw.Plain), nil, nil)
				if err != nil {
					t.Fatalf("Write %s / %s: %v", tw.Indexed, tw.Plain, err)
				}
				if res[0].MatchedCount != res[1].MatchedCount || res[0].ChangedCount != res[1].ChangedCount {
					t.Fatalf("Write count mismatch %s (%v/%v) vs %s (%v/%v)", tw.Indexed, res[0].MatchedCount, res[0].ChangedCount, tw.Plain, res[1].MatchedCount, res[1].ChangedCount)
				}
				assertRowMultisetsEqual(t, tw.Indexed+" vs "+tw.Plain, res[0].Rows, res[1].Rows)
			}
			for range 30 {
				tw := g.Query()
				recordQueryFeatures(tw.Indexed, features)
				recordStructuredFeatures(tw.Features, features)
				recordExplainFeatures(t, p, tw.Indexed, features)
				gotIdx := runTwinIn(t, p, tenant.Key{}, tw.Indexed, tw.Params)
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
				recordStructuredFeatures(tw.Features, features)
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
					res, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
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
					if res[0].MatchedCount != opt.Some(uint64(len(res[0].Rows))) {
						t.Fatalf("ExecuteTx MatchedCount = %v, want %d", res[0].MatchedCount, len(res[0].Rows))
					}
					if res[0].NextPageToken != "" {
						expSink := &querySink{}
						expToks, err := p.QueryPage(t.Context(), tenant.Key{}, "EXPLAIN "+tw.Indexed, nil, ps1, res[0].NextPageToken, expSink)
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
		"guarded_non_null", "struct_proj", "nominal_scalar", "nominal_array", "nominal_map",
		"composite_link",
		"link_proj_pk_only", "link_proj_alias", "link_proj_nested",
		"multi_col_scalar_subquery", "pk_in_subquery", "composite_pk_prefix",
		"cross_link_where", "cross_link_order_by", "cross_link_order_by_pk",
		"explain_index", "explain_multi_index", "explain_order_only_index",
		"explain_bitmap_pk", "explain_cross_link_hop", "explain_cross_link_order",
		"explain_pk_prefix_link", "explain_unique",
		"optional", "not_distinct", "reverse_has",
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
	n, p := openInMemoryNode(t)
	adminLP := mintTestAdminPrincipal(t, n, p)

	execIn := func(tn tenant.Key, sqls ...string) {
		t.Helper()
		steps := make([]queryprocessor.Step, 0, len(sqls))
		for _, s := range sqls {
			if s != "" {
				steps = append(steps, queryprocessor.Step{SQL: s})
			}
		}
		if _, err := executeTx(p, t.Context(), tn, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx(tenant=%v) %v: %v", tn, sqls, err)
		}
	}

	// Deterministic regression check for self-referencing REF path reads across
	// WHERE and RETURNING inside INSERT ... ON CONFLICT DO UPDATE.
	execIn(tenant.Key{},
		"CREATE TABLE i_upref (id INT64, a INT64, up_id Nullable(INT64), PRIMARY KEY (id), INDEX (a), LINK up (up_id) TO i_upref ENFORCED, INDEX (up_id))",
		"CREATE TABLE p_upref (id INT64, a INT64, up Nullable(INT64), PRIMARY KEY (id))",
	)
	execIn(tenant.Key{},
		"INSERT INTO i_upref (id, a, up_id) VALUES (1, 10, 1), (2, 20, 1)",
		"INSERT INTO p_upref (id, a, up) VALUES (1, 10, 1), (2, 20, 1)",
	)
	upRes, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "INSERT INTO i_upref (id, a, up_id) VALUES (1, 99, 1), (2, 30, 1) ON CONFLICT (id) DO UPDATE SET a = i_upref.up.a + excluded.a WHERE i_upref.up.a >= 0 RETURNING id, a, up.a"},
		{SQL: "INSERT INTO p_upref (id, a, up) VALUES (1, 99, 1), (2, 30, 1) ON CONFLICT (id) DO UPDATE SET a = (SELECT z.a FROM p_upref AS z WHERE z.id = p_upref.up) + excluded.a WHERE (SELECT z.a FROM p_upref AS z WHERE z.id = p_upref.up) >= 0 RETURNING id, a, (SELECT z.a FROM p_upref AS z WHERE z.id = p_upref.up)"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("self-referencing upsert: %v", err)
	}
	assertRowsEqual(t, "self-referencing upsert RETURNING", upRes[0].Rows, upRes[1].Rows)

	runSuite := func(t *testing.T, g *querygen.IndexGen, tn tenant.Key) {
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
			batchSteps = append(batchSteps, queryprocessor.Step{SQL: tw.Indexed, Params: paramMap(tw.Params), PageSize: pageSize})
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
		res, err := executeTx(p, t.Context(), tn, batchSteps, nil, nil)
		if err != nil {
			t.Fatalf("ExecuteTx overlay batch: %v", err)
		}
		for _, ch := range checks {
			if res[ch.idx].MatchedCount != res[ch.plain].MatchedCount || res[ch.idx].ChangedCount != res[ch.plain].ChangedCount {
				t.Fatalf("ExecuteTx count mismatch on %s: %v/%v vs %v/%v", ch.label, res[ch.idx].MatchedCount, res[ch.idx].ChangedCount, res[ch.plain].MatchedCount, res[ch.plain].ChangedCount)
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
			err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tn, Cap: authorizeDataTx(t, adminLP, tn)}, func(itx *queryprocessor.Interactive) (queryprocessor.End, error) {
				runTwin := func(tw querygen.Twin, ordered bool) {
					rIdx, err := itx.Execute(queryprocessor.Step{SQL: tw.Indexed, Params: paramMap(tw.Params)})
					if err != nil {
						t.Fatalf("interactive %s: %v", tw.Indexed, err)
					}
					rPlain, err := itx.Execute(queryprocessor.Step{SQL: tw.Plain})
					if err != nil {
						t.Fatalf("interactive %s: %v", tw.Plain, err)
					}
					if rIdx.MatchedCount != rPlain.MatchedCount || rIdx.ChangedCount != rPlain.ChangedCount {
						t.Fatalf("interactive count mismatch %s (%v/%v) vs %s (%v/%v)", tw.Indexed, rIdx.MatchedCount, rIdx.ChangedCount, tw.Plain, rPlain.MatchedCount, rPlain.ChangedCount)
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
				gotIdx := runTwinIn(t, p, tn, q.Indexed, q.Params)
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
	execIn(tenant.Key{}, creates...)
	runSuite(t, gShared, tenant.Key{})

	// TENANT KEY tables across two tenants + cross-tenant Query parity.
	gTen1 := querygen.NewTenantedIndexGen(rand.New(rand.NewPCG(99, 2026)))
	gTen2 := gTen1.NewTenant(rand.New(rand.NewPCG(100, 2026)))
	creates = nil
	for _, tw := range gTen1.Create() {
		creates = append(creates, tw.Indexed, tw.Plain)
	}
	execIn(tenant.Key{}, creates...)
	t1, err := p.ResolveTenant(t.Context(), querygen.IndexTenantType, "t1", dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatal(err)
	}
	t2, err := p.ResolveTenant(t.Context(), querygen.IndexTenantType, "t2", dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatal(err)
	}
	runSuite(t, gTen1, t1)
	runSuite(t, gTen2, t2)

	// A CROSS TENANT Query (no tenant) must match between Indexed and Plain twins.
	for range 20 {
		q := gTen1.CrossTenantQuery()
		gotIdx := runTwinIn(t, p, tenant.Key{}, q.Indexed, q.Params)
		gotPlain := runUnpaginated(t, p, q.Plain)
		if q.Ordered {
			assertRowsEqual(t, q.Indexed+" vs "+q.Plain, gotIdx, gotPlain)
		} else {
			assertRowMultisetsEqual(t, q.Indexed+" vs "+q.Plain, gotIdx, gotPlain)
		}
	}

	// SHARED tables referenced from tenanted queries (subqueries + SHARED->SHARED LINK
	// cross-link WHERE and forward/backward cursor pagination), both committed and
	// inside uncommitted tenanted interactive transactions.
	var sharedCreates []string
	for _, tw := range gTen1.CreateShared() {
		sharedCreates = append(sharedCreates, tw.Indexed, tw.Plain)
	}
	execIn(tenant.Key{}, sharedCreates...)
	var sharedInserts []string
	for _, tw := range gTen1.InsertShared(6) {
		sharedInserts = append(sharedInserts, tw.Indexed, tw.Plain)
	}
	execIn(tenant.Key{}, sharedInserts...)

	sharedFeatures := map[string]int{}
	for _, pair := range []struct {
		g  *querygen.IndexGen
		tn tenant.Key
	}{
		{gTen1, t1},
		{gTen2, t2},
	} {
		for range 15 {
			q := pair.g.TenantedSharedQuery()
			if strings.Contains(q.Indexed, "i_sh_plans") {
				sharedFeatures["shared_subquery"]++
			}
			if strings.Contains(q.Indexed, "plan_lnk.") {
				sharedFeatures["shared_cross_link"]++
			}
			if strings.Contains(q.Indexed, "plan_lnk.(") {
				sharedFeatures["shared_link_proj"]++
			}
			gotIdx := runUnpaginatedIn(t, p, pair.tn, q.Indexed)
			gotPlain := runUnpaginatedIn(t, p, pair.tn, q.Plain)
			assertRowsEqual(t, q.Indexed+" vs "+q.Plain, gotIdx, gotPlain)
		}
		for pIdx := range 8 {
			pq := pair.g.TenantedSharedPaginatedQuery()
			if strings.Contains(pq.Indexed, "ORDER BY i.plan_lnk.") {
				sharedFeatures["shared_cross_link_order"]++
			} else {
				sharedFeatures["shared_tenanted_paginated"]++
			}
			refIdx := runUnpaginatedIn(t, p, pair.tn, pq.RefIndexed)
			refPlain := runUnpaginatedIn(t, p, pair.tn, pq.RefPlain)
			assertRowsEqual(t, pq.RefIndexed+" vs "+pq.RefPlain, refIdx, refPlain)
			ps := uint32(1 + pIdx%3)
			walkForwardAndBackwardIn(t, p, pair.tn, pq.Indexed, ps, refIdx)
			walkForwardAndBackwardIn(t, p, pair.tn, pq.Plain, ps, refPlain)
		}
		// Uncommitted tenanted transaction mutating tenanted tables while reading SHARED tables.
		for _, end := range []queryprocessor.End{queryprocessor.Rollback, queryprocessor.Commit} {
			snap := pair.g.Snapshot()
			err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: pair.tn, Cap: authorizeDataTx(t, adminLP, pair.tn)}, func(itx *queryprocessor.Interactive) (queryprocessor.End, error) {
				tw := pair.g.InsertOne(0, 1)
				if _, err := itx.Execute(queryprocessor.Step{SQL: tw.Indexed}); err != nil {
					return queryprocessor.Rollback, err
				}
				if _, err := itx.Execute(queryprocessor.Step{SQL: tw.Plain}); err != nil {
					return queryprocessor.Rollback, err
				}
				for range 6 {
					q := pair.g.TenantedSharedQuery()
					rI, err := itx.Execute(queryprocessor.Step{SQL: q.Indexed})
					if err != nil {
						return queryprocessor.Rollback, err
					}
					rP, err := itx.Execute(queryprocessor.Step{SQL: q.Plain})
					if err != nil {
						return queryprocessor.Rollback, err
					}
					assertRowsEqual(t, q.Indexed+" [tx shared]", rI.Rows, rP.Rows)
				}
				pq := pair.g.TenantedSharedPaginatedQuery()
				rI, err := itx.Execute(queryprocessor.Step{SQL: pq.RefIndexed})
				if err != nil {
					return queryprocessor.Rollback, err
				}
				rP, err := itx.Execute(queryprocessor.Step{SQL: pq.RefPlain})
				if err != nil {
					return queryprocessor.Rollback, err
				}
				assertRowsEqual(t, pq.RefIndexed+" [tx shared ref]", rI.Rows, rP.Rows)
				walkInteractiveForwardAndBackward(t, itx, pq.Indexed, 2, rI.Rows)
				walkInteractiveForwardAndBackward(t, itx, pq.Plain, 2, rP.Rows)
				sharedFeatures["shared_uncommitted_tx"]++
				return end, nil
			})
			if err != nil {
				t.Fatalf("tenanted shared tx (commit=%v): %v", end, err)
			}
			if end == queryprocessor.Rollback {
				pair.g.Restore(snap)
			}
		}
	}
	for _, req := range []string{
		"shared_subquery", "shared_cross_link", "shared_link_proj",
		"shared_cross_link_order", "shared_tenanted_paginated", "shared_uncommitted_tx",
	} {
		if sharedFeatures[req] == 0 {
			t.Errorf("tenanted SHARED suite did not exercise %q (counts=%v)", req, sharedFeatures)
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
			FS:       vfs.OS{},
			Dir:      dir,
			Clock:    clock.Real{},
			Metrics:  reg,
			Stop:     func(_ context.Context, err error) error { return err },
			Executor: backgroundtest.New(t, clock.Real{}),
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
		if _, err := executeTx(p, t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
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

		ctrKey, err := tablekey.RowIdCounterKey(targetObj.ID, keyspace.NoTenant())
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
		res, err := n.Journal().Append(t.Context(), entry)
		if err != nil {
			t.Fatal(err)
		}
		switch res.(type) {
		case logentry.Accepted:
		case logentry.Full:
			t.Fatal("Append returned Full; expected Accepted")
		default:
			t.Fatalf("Append returned unexpected result %T", res)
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
	adminLP := mintTestAdminPrincipal(t, n, p)
	execBatch(p,
		"CREATE TYPE IF NOT EXISTS mc_pid AS INT64",
		"CREATE TYPE IF NOT EXISTS mc_tier AS STRING",
		"CREATE TABLE i_mc_parent (id mc_pid, tier Nullable(mc_tier), flag INT64, PRIMARY KEY (id), INDEX (tier), INDEX (flag))",
		"CREATE TABLE p_mc_parent (id mc_pid, tier Nullable(mc_tier), flag INT64, PRIMARY KEY (id))",
		"CREATE TABLE i_mc_ms (p_id mc_pid, m_id INT64, status Nullable(STRING), PRIMARY KEY (p_id, m_id), INDEX (status))",
		"CREATE TABLE p_mc_ms (p_id mc_pid, m_id INT64, status Nullable(STRING), PRIMARY KEY (p_id, m_id))",
		"CREATE TABLE i_mc (id INT64, a INT64, b Nullable(INT64), s Nullable(STRING), d Nullable(DECIMAL(10, 2)), tags Array(INT64), parent_id Nullable(mc_pid), ms_m Nullable(INT64), g Nullable(INT64) AS (CASE WHEN b IS NULL THEN NULL ELSE a * 10 + b END) STORED, PRIMARY KEY (id), LINK parent (parent_id) TO i_mc_parent ENFORCED, LINK ms (parent_id, ms_m) TO i_mc_ms ENFORCED, INDEX (parent_id), INDEX (ms_m), INDEX (a), INDEX (b), INDEX (s), INDEX (d), INDEX (tags), INDEX (g))",
		"CREATE TABLE p_mc (id INT64, a INT64, b Nullable(INT64), s Nullable(STRING), d Nullable(DECIMAL(10, 2)), tags Array(INT64), parent_id Nullable(mc_pid), ms_m Nullable(INT64), g Nullable(INT64) AS (CASE WHEN b IS NULL THEN NULL ELSE a * 10 + b END) STORED, PRIMARY KEY (id))",
	)

	// Populate 4,096+ parent rows (> 4,096 -> bitset container on flag = 1) with
	// rare 'gold' tier rows and NULL tier rows, plus composite milestones.
	var pInit []string
	for id := 1; id <= 16; id++ {
		tier := "CAST('std' AS mc_tier)"
		switch {
		case id <= 3:
			tier = "CAST('gold' AS mc_tier)"
		case id%4 == 0:
			tier = "NULL"
		}
		pInit = append(pInit, fmt.Sprintf("(CAST(%d AS mc_pid), %s, 1)", id, tier))
	}
	execBatch(p,
		"INSERT INTO i_mc_parent (id, tier, flag) VALUES "+strings.Join(pInit, ", "),
		"INSERT INTO p_mc_parent (id, tier, flag) VALUES "+strings.Join(pInit, ", "),
		"INSERT INTO i_mc_ms (p_id, m_id, status) VALUES (CAST(1 AS mc_pid), 10, 'open'), (CAST(2 AS mc_pid), 20, 'open'), (CAST(1 AS mc_pid), 20, 'closed'), (CAST(2 AS mc_pid), 10, NULL), (CAST(3 AS mc_pid), 10, 'closed')",
		"INSERT INTO p_mc_ms (p_id, m_id, status) VALUES (CAST(1 AS mc_pid), 10, 'open'), (CAST(2 AS mc_pid), 20, 'open'), (CAST(1 AS mc_pid), 20, 'closed'), (CAST(2 AS mc_pid), 10, NULL), (CAST(3 AS mc_pid), 10, 'closed')",
	)
	for size := 16; size < 4096; size *= 2 {
		dupP := func(tbl string) string {
			return fmt.Sprintf(
				"INSERT INTO %s (id, tier, flag) SELECT CAST(CAST(id AS INT64) + %d AS mc_pid), "+
					"CASE WHEN (CAST(id AS INT64) + %d) %% 2048 = 5 THEN CAST('gold' AS mc_tier) WHEN (CAST(id AS INT64) + %d) %% 4 = 0 THEN NULL ELSE CAST('std' AS mc_tier) END, "+
					"CASE WHEN (CAST(id AS INT64) + %d) = 4096 THEN 0 ELSE 1 END FROM %s",
				tbl, size, size, size, size, tbl,
			)
		}
		execBatch(p, dupP("i_mc_parent"), dupP("p_mc_parent"))
	}
	// Insert 100 extra parents so |B_target(flag=1)| > 4,096 strictly.
	var extraP []string
	for id := 4097; id <= 4200; id++ {
		extraP = append(extraP, fmt.Sprintf("(CAST(%d AS mc_pid), CAST('std' AS mc_tier), 1)", id))
	}
	execBatch(p,
		"INSERT INTO i_mc_parent (id, tier, flag) VALUES "+strings.Join(extraP, ", "),
		"INSERT INTO p_mc_parent (id, tier, flag) VALUES "+strings.Join(extraP, ", "),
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
		pidVal := fmt.Sprintf("CAST(%d AS mc_pid)", id)
		msMVal := "NULL"
		switch id {
		case 1:
			msMVal = "10"
		case 2:
			msMVal = "20"
		case 3:
			msMVal = "10"
		case 4:
			pidVal = "NULL"
			msMVal = "999"
		case 5:
			pidVal = "NULL"
			msMVal = "NULL"
		}
		initVals = append(initVals, fmt.Sprintf("(%d, %d, %s, %s, %s, ARRAY[%d, %d], %s, %s)", id, id%2, bVal, sVal, dVal, id%4, (id+1)%4, pidVal, msMVal))
	}
	execBatch(p,
		"INSERT INTO i_mc (id, a, b, s, d, tags, parent_id, ms_m) VALUES "+strings.Join(initVals, ", "),
		"INSERT INTO p_mc (id, a, b, s, d, tags, parent_id, ms_m) VALUES "+strings.Join(initVals, ", "),
	)
	for size := 16; size < 8192; size *= 2 {
		// Keep b = 1 on rows 1..300 (contiguous runContainer), NULL on id%5 == 0,
		// and s = 'rare' on sparse rows (arrayContainer).
		insertSel := func(tbl string) string {
			return fmt.Sprintf(
				"INSERT INTO %s (id, a, b, s, d, tags, parent_id, ms_m) SELECT id + %d, (id + %d) %% 2, "+
					"CASE WHEN id + %d <= 300 THEN 1 WHEN (id + %d) %% 5 = 0 THEN NULL ELSE 2 END, "+
					"CASE WHEN (id + %d) %% 1024 = 7 THEN 'rare' ELSE 'bulk' END, "+
					"CASE WHEN (id + %d) %% 3 = 0 THEN 2.50 ELSE 1.0 END, "+
					"CASE WHEN (id + %d) %% 7 = 0 THEN CAST(ARRAY[] AS Array(INT64)) ELSE ARRAY[(id + %d) %% 4] END, "+
					"CASE WHEN (id + %d) %% 17 = 0 THEN NULL ELSE CAST(((id + %d) %% 4096) + 1 AS mc_pid) END, "+
					"CAST(NULL AS INT64) "+
					"FROM %s",
				tbl, size, size, size, size, size, size, size, size, size, size, tbl,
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
			var pidVal, msMVal string
			switch k % 8 {
			case 0:
				pidVal, msMVal = "CAST(1 AS mc_pid)", "10" // tier='gold', ms='open'
			case 1:
				pidVal, msMVal = "CAST(2 AS mc_pid)", "20" // tier='gold', ms='open'
			case 2:
				pidVal, msMVal = "CAST(1 AS mc_pid)", "20" // tier='gold', ms='closed'
			case 3:
				pidVal, msMVal = "CAST(2 AS mc_pid)", "10" // tier='gold', ms=NULL
			case 4:
				pidVal, msMVal = "NULL", "999" // unset parent_id + partial-NULL ms
			case 5:
				pidVal, msMVal = "CAST(4 AS mc_pid)", "NULL" // non-NULL parent_id -> tier IS NULL
			case 6:
				pidVal, msMVal = "CAST(5 AS mc_pid)", "NULL" // non-NULL parent_id -> tier='std'
			case 7:
				pidVal, msMVal = "CAST(8 AS mc_pid)", "NULL" // second parent with tier IS NULL
			}
			rows = append(rows, fmt.Sprintf("(%d, %d, %s, %s, %s, %s, %s, %s)", id, aVal, bVal, sVal, dVal, tagsVal, pidVal, msMVal))
		}
		execBatch(p,
			"INSERT INTO i_mc (id, a, b, s, d, tags, parent_id, ms_m) VALUES "+strings.Join(rows, ", "),
			"INSERT INTO p_mc (id, a, b, s, d, tags, parent_id, ms_m) VALUES "+strings.Join(rows, ", "),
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
	span, err := tablekey.RowIdMapSpan(mcObj.ID, keyspace.NoTenant().Scope())
	if err != nil {
		if cerr := view.Close(); cerr != nil {
			t.Errorf("close view: %v", cerr)
		}
		t.Fatal(err)
	}
	highs := map[uint64]int{}
	exact := map[ids.RowID]bool{}
	if err := view.Scan(span.Start, span.End, func(k, _ []byte) error {
		_, _, rid, derr := tablekey.DecodeRowIdMapKey(k, 0)
		if derr != nil {
			return derr
		}
		highs[uint64(rid>>16)]++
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
		if !exact[ids.RowID(rid)] {
			t.Fatalf("i_mc row_id_map missing exact boundary row_id=%d", rid)
		}
	}

	// Self-verify that multi-chunk rows (id >= 100000) cover both dual-NULL
	// groups (parent_id IS NULL and non-NULL parent_id -> tier IS NULL) and at
	// least two distinct non-NULL target sort values ('gold' and 'std').
	unsetRows := runUnpaginated(t, p, "SELECT id FROM i_mc WHERE id >= 100000 AND parent_id IS NULL")
	if len(unsetRows) == 0 {
		t.Fatalf("multi-chunk rows missing parent_id IS NULL")
	}
	targetNullRows := runUnpaginated(t, p, "SELECT t.id FROM i_mc AS t WHERE t.id >= 100000 AND t.parent_id IS NOT NULL AND t.parent.tier IS NULL")
	if len(targetNullRows) == 0 {
		t.Fatalf("multi-chunk rows missing non-NULL parent_id pointing to tier IS NULL")
	}
	distinctTiers := runUnpaginated(t, p, "SELECT DISTINCT t.parent.tier FROM i_mc AS t WHERE t.id >= 100000 AND t.parent.tier IS NOT NULL")
	if len(distinctTiers) < 2 {
		t.Fatalf("multi-chunk rows have %d distinct non-NULL parent.tier values, want >= 2", len(distinctTiers))
	}

	// Committed AND / OR / NOT + Array + STORED + BitmapPK + adaptive cross-link
	// WHERE (|B_local| << |B_target| and |B_local| >> |B_target|) + partial-NULL
	// composite link + ORDER BY parent.tier forward/backward pagination.
	type mcPair struct {
		idx      string
		plain    string
		refIdx   string
		refPlain string
		paginate bool
	}
	queries := []mcPair{
		{
			idx:   "SELECT id, a, b, s, g FROM i_mc WHERE (a = 1 AND b = 1) OR s = 'rare' ORDER BY id ASC",
			plain: "SELECT id, a, b, s, g FROM p_mc WHERE (a = 1 AND b = 1) OR s = 'rare' ORDER BY id ASC",
		},
		{
			idx:      "SELECT id, a, b, s, g FROM i_mc WHERE a = 0 AND NOT (b = 2) AND s = 'rare' ORDER BY g DESC NULLS FIRST, id DESC",
			plain:    "SELECT id, a, b, s, g FROM p_mc WHERE a = 0 AND NOT (b = 2) AND s = 'rare' ORDER BY g DESC NULLS FIRST, id DESC",
			paginate: true,
		},
		{
			idx:      "SELECT id, a, b, s, g FROM i_mc WHERE (has(tags, 9) OR s = 'rare') AND d = 1.000 ORDER BY d ASC NULLS LAST, id ASC",
			plain:    "SELECT id, a, b, s, g FROM p_mc WHERE (has(tags, 9) OR s = 'rare') AND d = 1.000 ORDER BY d ASC NULLS LAST, id ASC",
			paginate: true,
		},
		{
			idx:      "SELECT id, a, b, s, g FROM i_mc WHERE NOT (s = 'bulk') AND (b IS NULL OR g = 11) ORDER BY b ASC NULLS FIRST, id ASC",
			plain:    "SELECT id, a, b, s, g FROM p_mc WHERE NOT (s = 'bulk') AND (b IS NULL OR g = 11) ORDER BY b ASC NULLS FIRST, id ASC",
			paginate: true,
		},
		{
			idx:      "SELECT id, a, b, s, g FROM i_mc WHERE id >= 100000 AND (has_any(tags, ARRAY[0, 9]) OR has_all(tags, CAST(ARRAY[] AS Array(INT64)))) ORDER BY s DESC NULLS LAST, id DESC",
			plain:    "SELECT id, a, b, s, g FROM p_mc WHERE id >= 100000 AND (has_any(tags, ARRAY[0, 9]) OR has_all(tags, CAST(ARRAY[] AS Array(INT64)))) ORDER BY s DESC NULLS LAST, id DESC",
			paginate: true,
		},
		// Multi-chunk BitmapPK: id IN (<query>) intersected with bitmap index across > 4,096 row_ids.
		{
			idx:      "SELECT id, a, s FROM i_mc WHERE id IN (SELECT id FROM i_mc WHERE s = 'rare') AND a = 1 ORDER BY id ASC",
			plain:    "SELECT id, a, s FROM p_mc WHERE id IN (SELECT id FROM p_mc WHERE s = 'rare') AND a = 1 ORDER BY id ASC",
			paginate: true,
		},
		// Multi-chunk |B_local| << |B_target| (> 4,096 matching parent rows vs ~20 rare local rows).
		{
			idx:      "SELECT t.id, t.parent.(id, tier AS tr) FROM i_mc AS t WHERE t.s = 'rare' AND t.parent.flag = 1 ORDER BY t.id ASC",
			plain:    "SELECT t.id, (SELECT z.id, z.tier AS tr FROM p_mc_parent AS z WHERE z.id = t.parent_id) FROM p_mc AS t WHERE t.s = 'rare' AND (SELECT z2.flag FROM p_mc_parent AS z2 WHERE z2.id = t.parent_id) = 1 ORDER BY t.id ASC",
			paginate: true,
		},
		// Multi-chunk |B_local| >> |B_target| (> 4,096 matching local rows a = 1 vs ~5 gold parent rows).
		{
			idx:      "SELECT t.id, t.parent.(id, tier AS tr) FROM i_mc AS t WHERE t.a = 1 AND t.parent.tier = CAST('gold' AS mc_tier) ORDER BY t.id ASC",
			plain:    "SELECT t.id, (SELECT z.id, z.tier AS tr FROM p_mc_parent AS z WHERE z.id = t.parent_id) FROM p_mc AS t WHERE t.a = 1 AND (SELECT z2.tier FROM p_mc_parent AS z2 WHERE z2.id = t.parent_id) = CAST('gold' AS mc_tier) ORDER BY t.id ASC",
			paginate: true,
		},
		// Multi-chunk partial-NULL composite link NOT and IS NULL across high16 = 0, 1, 2.
		{
			idx:      "SELECT t.id, t.ms.(p_id, m_id) FROM i_mc AS t WHERE t.id >= 100000 AND NOT (t.ms.status = 'open') ORDER BY t.id ASC",
			plain:    "SELECT t.id, (SELECT z.p_id, z.m_id FROM p_mc_ms AS z WHERE z.p_id = t.parent_id AND z.m_id = t.ms_m) FROM p_mc AS t WHERE t.id >= 100000 AND NOT ((SELECT z2.status FROM p_mc_ms AS z2 WHERE z2.p_id = t.parent_id AND z2.m_id = t.ms_m) = 'open') ORDER BY t.id ASC",
			paginate: true,
		},
		{
			idx:      "SELECT t.id, t.ms.status FROM i_mc AS t WHERE t.id >= 100000 AND t.ms.status IS NULL ORDER BY t.id ASC",
			plain:    "SELECT t.id, (SELECT z.status FROM p_mc_ms AS z WHERE z.p_id = t.parent_id AND z.m_id = t.ms_m) FROM p_mc AS t WHERE t.id >= 100000 AND (SELECT z2.status FROM p_mc_ms AS z2 WHERE z2.p_id = t.parent_id AND z2.m_id = t.ms_m) IS NULL ORDER BY t.id ASC",
			paginate: true,
		},
		// Multi-chunk ORDER BY s.<link>.<indexed_col> across dual NULL groups and high16 = 0, 1, 2.
		{
			idx:      "SELECT t.id, t.parent.tier FROM i_mc AS t WHERE t.id >= 100000 ORDER BY t.parent.tier ASC NULLS FIRST",
			plain:    "SELECT t.id, (SELECT z.tier FROM p_mc_parent AS z WHERE z.id = t.parent_id) FROM p_mc AS t WHERE t.id >= 100000 ORDER BY (SELECT z2.tier FROM p_mc_parent AS z2 WHERE z2.id = t.parent_id) ASC NULLS FIRST",
			refIdx:   "SELECT t.id, t.parent.tier FROM i_mc AS t WHERE t.id >= 100000 ORDER BY t.parent.tier ASC NULLS FIRST, t.id ASC",
			refPlain: "SELECT t.id, (SELECT z.tier FROM p_mc_parent AS z WHERE z.id = t.parent_id) FROM p_mc AS t WHERE t.id >= 100000 ORDER BY (SELECT z2.tier FROM p_mc_parent AS z2 WHERE z2.id = t.parent_id) ASC NULLS FIRST, t.id ASC",
			paginate: true,
		},
		{
			idx:      "SELECT t.id, t.parent.tier FROM i_mc AS t WHERE t.id >= 100000 ORDER BY t.parent.tier DESC NULLS LAST",
			plain:    "SELECT t.id, (SELECT z.tier FROM p_mc_parent AS z WHERE z.id = t.parent_id) FROM p_mc AS t WHERE t.id >= 100000 ORDER BY (SELECT z2.tier FROM p_mc_parent AS z2 WHERE z2.id = t.parent_id) DESC NULLS LAST",
			refIdx:   "SELECT t.id, t.parent.tier FROM i_mc AS t WHERE t.id >= 100000 ORDER BY t.parent.tier DESC NULLS LAST, t.id DESC",
			refPlain: "SELECT t.id, (SELECT z.tier FROM p_mc_parent AS z WHERE z.id = t.parent_id) FROM p_mc AS t WHERE t.id >= 100000 ORDER BY (SELECT z2.tier FROM p_mc_parent AS z2 WHERE z2.id = t.parent_id) DESC NULLS LAST, t.id DESC",
			paginate: true,
		},
	}
	mcExplain := map[string]int{}
	for _, q := range queries {
		recordExplainFeatures(t, p, q.idx, mcExplain)
		rIdx, rPln := q.idx, q.plain
		if q.refIdx != "" {
			rIdx, rPln = q.refIdx, q.refPlain
		}
		want := runUnpaginated(t, p, rPln)
		if len(want) == 0 {
			t.Fatalf("multi-chunk query %q unexpectedly returned 0 rows", rPln)
		}
		got := runUnpaginated(t, p, rIdx)
		assertRowsEqual(t, rIdx+" vs "+rPln, got, want)
		if q.paginate {
			walkForwardAndBackward(t, p, q.idx, 7, want)
			walkForwardAndBackward(t, p, q.plain, 7, want)
		}
	}
	for _, req := range []string{"explain_bitmap_pk", "explain_cross_link_hop", "explain_cross_link_order"} {
		if mcExplain[req] == 0 {
			t.Errorf("multi-chunk EXPLAIN did not confirm %q (counts=%v)", req, mcExplain)
		}
	}

	// Uncommitted interactive overlay spanning high16 = 0 (65535), high16 = 1
	// (65536, 131071), and high16 = 2 (131072, plus new insert >= 131089),
	// verified under both Rollback and Commit.
	for _, end := range []queryprocessor.End{queryprocessor.Rollback, queryprocessor.Commit} {
		err := p.Transaction(t.Context(), queryprocessor.Begin{Cap: authorizeDataTx(t, adminLP, tenant.Key{})}, func(itx *queryprocessor.Interactive) (queryprocessor.End, error) {
			dmls := []string{
				// Mutate boundary rows at 65535 (id=100005), 65536 (id=100006), 131071 (id=200003), 131072 (id=200004).
				"UPDATE %s SET a = 1, b = NULL, s = 'rare', tags = ARRAY[9, 1], parent_id = CAST(1 AS mc_pid), ms_m = 10 WHERE id IN (100005, 100006, 200003)",
				"UPDATE %s SET a = 0, b = 1, s = 'rare', d = 1.00, tags = ARRAY[9], parent_id = NULL, ms_m = 999 WHERE id = 200004",
				// Delete + re-insert at 65536 boundary (allocates fresh row_id in high16 = 2).
				"DELETE FROM %s WHERE id = 100006",
				"INSERT INTO %s (id, a, b, s, d, tags, parent_id, ms_m) VALUES (100006, 1, 1, 'rare', 1.0, ARRAY[9], CAST(2 AS mc_pid), 20)",
				// Fresh insert in high16 = 2.
				"INSERT INTO %s (id, a, b, s, d, tags, parent_id, ms_m) VALUES (300001, 1, 1, 'rare', 1.00, ARRAY[9], CAST(1 AS mc_pid), NULL)",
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
				if rI.MatchedCount != rP.MatchedCount || rI.ChangedCount != rP.ChangedCount {
					t.Fatalf("tx dml count %v/%v vs %v/%v on %s", rI.MatchedCount, rI.ChangedCount, rP.MatchedCount, rP.ChangedCount, tmpl)
				}
			}
			for _, q := range queries {
				if !q.paginate {
					continue
				}
				rIdx, rPln := q.idx, q.plain
				if q.refIdx != "" {
					rIdx, rPln = q.refIdx, q.refPlain
				}
				refI, err := itx.Execute(queryprocessor.Step{SQL: rIdx})
				if err != nil {
					t.Fatalf("tx ref %s: %v", rIdx, err)
				}
				refP, err := itx.Execute(queryprocessor.Step{SQL: rPln})
				if err != nil {
					t.Fatalf("tx ref %s: %v", rPln, err)
				}
				if len(refP.Rows) == 0 {
					t.Fatalf("uncommitted multi-chunk query %q unexpectedly returned 0 rows", rPln)
				}
				assertRowsEqual(t, rIdx+" vs "+rPln+" [uncommitted]", refI.Rows, refP.Rows)
				walkInteractiveForwardAndBackward(t, itx, q.idx, 5, refP.Rows)
				walkInteractiveForwardAndBackward(t, itx, q.plain, 5, refP.Rows)
			}
			return end, nil
		})
		if err != nil {
			t.Fatalf("multi-chunk interactive tx(commit=%v): %v", end, err)
		}
		for _, q := range queries {
			if !q.paginate {
				continue
			}
			rIdx, rPln := q.idx, q.plain
			if q.refIdx != "" {
				rIdx, rPln = q.refIdx, q.refPlain
			}
			assertRowsEqual(t, rIdx+" post-tx", runUnpaginated(t, p, rIdx), runUnpaginated(t, p, rPln))
		}
	}
}

// TestAdaptiveCrossLinkCardinalityEquivalence verifies both adaptive
// cross-link WHERE execution branches (|B_local| << |B_target| lazy-probe and
// |B_local| >> |B_target| pull-back) across single-hop, multi-hop (including a
// 0-bitmap-index UNIQUE target), column-sharing partial-NULL composite links
// with cross-product elimination, nominal scalar types, BitmapPK, AND/OR/NOT/
// IS NULL, ORDER BY s.<link>.<indexed_col> and leading-PK forward/backward
// cursor pagination across duplicate parents and dual NULL groups, and
// uncommitted interactive transaction overlays.
func TestAdaptiveCrossLinkCardinalityEquivalence(t *testing.T) {
	n, p := openInMemoryNode(t)
	adminLP := mintTestAdminPrincipal(t, n, p)
	mustExec := func(sqls ...string) {
		t.Helper()
		steps := make([]queryprocessor.Step, len(sqls))
		for i, s := range sqls {
			steps[i] = queryprocessor.Step{SQL: s}
		}
		if _, err := executeTx(p, t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx: %v", err)
		}
	}

	mustExec(
		"CREATE TYPE IF NOT EXISTS ac_org_id AS INT64",
		"CREATE TYPE IF NOT EXISTS ac_proj_id AS INT64",
		"CREATE TYPE IF NOT EXISTS ac_status AS STRING",
		// 0-bitmap-index target table with UNIQUE constraint (tests UNIQUE pullback/probe).
		"CREATE TABLE i_ac_orgs (id ac_org_id, code STRING, region STRING, PRIMARY KEY (id), UNIQUE (code))",
		"CREATE TABLE p_ac_orgs (id ac_org_id, code STRING, region STRING, PRIMARY KEY (id))",
		// Bitmap-indexed target table with nominal PK, nominal indexed status, and link to orgs.
		"CREATE TABLE i_ac_projs (id ac_proj_id, org_id Nullable(ac_org_id), status Nullable(ac_status), rank INT64, PRIMARY KEY (id), LINK org (org_id) TO i_ac_orgs ENFORCED, INDEX (org_id), INDEX (status), INDEX (rank))",
		"CREATE TABLE p_ac_projs (id ac_proj_id, org_id Nullable(ac_org_id), status Nullable(ac_status), rank INT64, PRIMARY KEY (id))",
		// Composite-PK target table for column-sharing partial-NULL composite link.
		"CREATE TABLE i_ac_ms (proj_id ac_proj_id, seq INT64, label Nullable(STRING), PRIMARY KEY (proj_id, seq), INDEX (label))",
		"CREATE TABLE p_ac_ms (proj_id ac_proj_id, seq INT64, label Nullable(STRING), PRIMARY KEY (proj_id, seq))",
		// Child table with column-sharing links (project shares proj_id with ms), local bitmap indexes, and PK.
		"CREATE TABLE i_ac_tasks (id INT64, proj_id Nullable(ac_proj_id), ms_seq Nullable(INT64), bucket STRING, prio INT64, PRIMARY KEY (id), LINK project (proj_id) TO i_ac_projs ENFORCED, LINK ms (proj_id, ms_seq) TO i_ac_ms ENFORCED, INDEX (proj_id), INDEX (ms_seq), INDEX (bucket), INDEX (prio))",
		"CREATE TABLE p_ac_tasks (id INT64, proj_id Nullable(ac_proj_id), ms_seq Nullable(INT64), bucket STRING, prio INT64, PRIMARY KEY (id))",
	)

	// Populate orgs (1..4) and 2,048 projects:
	// - 4 rare projects (status='rare'), 4 NULL-status projects, 2,040 bulk projects (status='bulk').
	mustExec(
		"INSERT INTO i_ac_orgs (id, code, region) VALUES (CAST(1 AS ac_org_id), 'acme', 'us'), (CAST(2 AS ac_org_id), 'globex', 'eu'), (CAST(3 AS ac_org_id), 'initech', 'ap'), (CAST(4 AS ac_org_id), 'umbrella', 'us')",
		"INSERT INTO p_ac_orgs (id, code, region) VALUES (CAST(1 AS ac_org_id), 'acme', 'us'), (CAST(2 AS ac_org_id), 'globex', 'eu'), (CAST(3 AS ac_org_id), 'initech', 'ap'), (CAST(4 AS ac_org_id), 'umbrella', 'us')",
	)
	var projSeed []string
	for id := 1; id <= 16; id++ {
		org := fmt.Sprintf("CAST(%d AS ac_org_id)", (id%4)+1)
		st := "CAST('bulk' AS ac_status)"
		switch {
		case id <= 4:
			st = "CAST('rare' AS ac_status)"
		case id <= 8:
			st = "NULL"
		case id == 9:
			org = "NULL"
		}
		projSeed = append(projSeed, fmt.Sprintf("(CAST(%d AS ac_proj_id), %s, %s, %d)", id, org, st, id%5))
	}
	mustExec(
		"INSERT INTO i_ac_projs (id, org_id, status, rank) VALUES "+strings.Join(projSeed, ", "),
		"INSERT INTO p_ac_projs (id, org_id, status, rank) VALUES "+strings.Join(projSeed, ", "),
	)
	for size := 16; size < 2048; size *= 2 {
		dup := func(tbl string) string {
			return fmt.Sprintf(
				"INSERT INTO %s (id, org_id, status, rank) SELECT CAST(CAST(id AS INT64) + %d AS ac_proj_id), CAST(((CAST(id AS INT64) + %d) %% 3) + 2 AS ac_org_id), CAST('bulk' AS ac_status), (CAST(id AS INT64) + %d) %% 5 FROM %s",
				tbl, size, size, size, tbl,
			)
		}
		mustExec(dup("i_ac_projs"), dup("p_ac_projs"))
	}

	// Composite milestones with cross-product pairs (1,10)/(2,20)='active' and (1,20)/(2,10)='closed'/NULL.
	mustExec(
		"INSERT INTO i_ac_ms (proj_id, seq, label) VALUES (CAST(1 AS ac_proj_id), 10, 'active'), (CAST(2 AS ac_proj_id), 20, 'active'), (CAST(1 AS ac_proj_id), 20, 'closed'), (CAST(2 AS ac_proj_id), 10, NULL), (CAST(3 AS ac_proj_id), 10, 'active')",
		"INSERT INTO p_ac_ms (proj_id, seq, label) VALUES (CAST(1 AS ac_proj_id), 10, 'active'), (CAST(2 AS ac_proj_id), 20, 'active'), (CAST(1 AS ac_proj_id), 20, 'closed'), (CAST(2 AS ac_proj_id), 10, NULL), (CAST(3 AS ac_proj_id), 10, 'active')",
	)

	// Populate 2,048 tasks:
	// - First 16 cover all partial-NULL / full-NULL / cross-product / rare-bucket shapes.
	// - Remaining 2,032 rows have bucket='bulk' so |B_local(bucket='bulk')| >> |B_target(status='rare')|
	//   while |B_local(bucket='rare')| << |B_target(status='bulk')|.
	var taskSeed []string
	seedSpecs := []struct {
		pid, ms, bucket string
		prio            int
	}{
		{"CAST(1 AS ac_proj_id)", "10", "'rare'", 1},
		{"CAST(2 AS ac_proj_id)", "20", "'rare'", 2},
		{"CAST(1 AS ac_proj_id)", "20", "'rare'", 1},
		{"CAST(2 AS ac_proj_id)", "10", "'rare'", 2},
		{"CAST(1 AS ac_proj_id)", "NULL", "'rare'", 3},
		{"NULL", "999", "'rare'", 1},
		{"NULL", "NULL", "'rare'", 2},
		{"CAST(5 AS ac_proj_id)", "NULL", "'rare'", 1},
		{"CAST(6 AS ac_proj_id)", "NULL", "'mid'", 2},
		{"CAST(9 AS ac_proj_id)", "NULL", "'mid'", 3},
		{"CAST(10 AS ac_proj_id)", "NULL", "'rare'", 1},
		{"CAST(11 AS ac_proj_id)", "NULL", "'rare'", 2},
		{"CAST(3 AS ac_proj_id)", "10", "'mid'", 1},
		{"CAST(4 AS ac_proj_id)", "NULL", "'bulk'", 2},
		{"CAST(12 AS ac_proj_id)", "NULL", "'bulk'", 1},
		{"CAST(1 AS ac_proj_id)", "NULL", "'bulk'", 2},
	}
	for idx, sp := range seedSpecs {
		taskSeed = append(taskSeed, fmt.Sprintf("(%d, %s, %s, %s, %d)", idx+1, sp.pid, sp.ms, sp.bucket, sp.prio))
	}
	mustExec(
		"INSERT INTO i_ac_tasks (id, proj_id, ms_seq, bucket, prio) VALUES "+strings.Join(taskSeed, ", "),
		"INSERT INTO p_ac_tasks (id, proj_id, ms_seq, bucket, prio) VALUES "+strings.Join(taskSeed, ", "),
	)
	for size := 16; size < 2048; size *= 2 {
		dupT := func(tbl string) string {
			return fmt.Sprintf(
				"INSERT INTO %s (id, proj_id, ms_seq, bucket, prio) SELECT id + %d, CAST(((id + %d) %% 2000) + 15 AS ac_proj_id), CAST(NULL AS INT64), 'bulk', (id + %d) %% 3 + 1 FROM %s",
				tbl, size, size, size, tbl,
			)
		}
		mustExec(dupT("i_ac_tasks"), dupT("p_ac_tasks"))
	}

	features := map[string]int{}
	type acCase struct {
		tag      string
		idx      string
		plain    string
		paginate bool
		refIdx   string
		refPlain string
	}
	cases := []acCase{
		// Regime A: |B_local| << |B_target| (lazy-probe: 10 rare tasks vs 2,040 bulk projects).
		{
			tag:   "regime_local_lt_target",
			idx:   "SELECT t.id, t.project.(id, status AS st, org.(id, code AS cd)) FROM i_ac_tasks AS t WHERE t.bucket = 'rare' AND t.project.status = CAST('bulk' AS ac_status) ORDER BY t.id",
			plain: "SELECT t.id, (SELECT z.id, z.status AS st, (SELECT z2.id, z2.code AS cd FROM p_ac_orgs AS z2 WHERE z2.id = z.org_id) AS org FROM p_ac_projs AS z WHERE z.id = t.proj_id) FROM p_ac_tasks AS t WHERE t.bucket = 'rare' AND (SELECT z3.status FROM p_ac_projs AS z3 WHERE z3.id = t.proj_id) = CAST('bulk' AS ac_status) ORDER BY t.id",
		},
		// Regime A with localBM == nil + LIMIT early stop.
		{
			tag:   "regime_local_lt_target_limit",
			idx:   "SELECT t.id FROM i_ac_tasks AS t WHERE t.project.status = CAST('bulk' AS ac_status) ORDER BY t.id LIMIT 5",
			plain: "SELECT t.id FROM p_ac_tasks AS t WHERE (SELECT z.status FROM p_ac_projs AS z WHERE z.id = t.proj_id) = CAST('bulk' AS ac_status) ORDER BY t.id LIMIT 5",
		},
		// Regime B: |B_local| >> |B_target| (pull-back: 2,034 bulk tasks vs 4 rare projects).
		{
			tag:   "regime_local_gt_target",
			idx:   "SELECT t.id, t.project.(id, status AS st) FROM i_ac_tasks AS t WHERE t.bucket = 'bulk' AND t.project.status = CAST('rare' AS ac_status) ORDER BY t.id",
			plain: "SELECT t.id, (SELECT z.id, z.status AS st FROM p_ac_projs AS z WHERE z.id = t.proj_id) FROM p_ac_tasks AS t WHERE t.bucket = 'bulk' AND (SELECT z2.status FROM p_ac_projs AS z2 WHERE z2.id = t.proj_id) = CAST('rare' AS ac_status) ORDER BY t.id",
		},
		// Multi-hop through 0-bitmap-index UNIQUE target (tasks -> projects -> orgs).
		{
			tag:   "multi_hop_unique",
			idx:   "SELECT t.id, t.project.org.code FROM i_ac_tasks AS t WHERE t.project.org.code = 'acme' AND t.prio <= 2 ORDER BY t.id",
			plain: "SELECT t.id, (SELECT z2.code FROM p_ac_orgs AS z2 WHERE z2.id = (SELECT z1.org_id FROM p_ac_projs AS z1 WHERE z1.id = t.proj_id)) FROM p_ac_tasks AS t WHERE (SELECT z4.code FROM p_ac_orgs AS z4 WHERE z4.id = (SELECT z3.org_id FROM p_ac_projs AS z3 WHERE z3.id = t.proj_id)) = 'acme' AND t.prio <= 2 ORDER BY t.id",
		},
		// Composite partial-NULL cross-link with cross-product elimination ((1,10),(2,20) vs (1,20),(2,10)).
		{
			tag:   "composite_partial_null",
			idx:   "SELECT t.id, t.ms.(proj_id, seq) FROM i_ac_tasks AS t WHERE t.ms.label = 'active' ORDER BY t.id",
			plain: "SELECT t.id, (SELECT z.proj_id, z.seq FROM p_ac_ms AS z WHERE z.proj_id = t.proj_id AND z.seq = t.ms_seq) FROM p_ac_tasks AS t WHERE (SELECT z2.label FROM p_ac_ms AS z2 WHERE z2.proj_id = t.proj_id AND z2.seq = t.ms_seq) = 'active' ORDER BY t.id",
		},
		// 3-valued NOT across nullable single-col and partial-NULL composite links.
		{
			tag:   "cross_link_not",
			idx:   "SELECT t.id FROM i_ac_tasks AS t WHERE t.bucket = 'rare' AND NOT (t.ms.label = 'active') ORDER BY t.id",
			plain: "SELECT t.id FROM p_ac_tasks AS t WHERE t.bucket = 'rare' AND NOT ((SELECT z.label FROM p_ac_ms AS z WHERE z.proj_id = t.proj_id AND z.seq = t.ms_seq) = 'active') ORDER BY t.id",
		},
		// 3-valued IS NULL across partial-NULL composite link (both label IS NULL and PK shortcut proj_id IS NULL).
		{
			tag:   "cross_link_is_null",
			idx:   "SELECT t.id FROM i_ac_tasks AS t WHERE t.bucket = 'rare' AND (t.ms.label IS NULL OR t.ms.proj_id IS NULL) ORDER BY t.id",
			plain: "SELECT t.id FROM p_ac_tasks AS t WHERE t.bucket = 'rare' AND ((SELECT z.label FROM p_ac_ms AS z WHERE z.proj_id = t.proj_id AND z.seq = t.ms_seq) IS NULL OR (SELECT z2.proj_id FROM p_ac_ms AS z2 WHERE z2.proj_id = t.proj_id AND z2.seq = t.ms_seq) IS NULL) ORDER BY t.id",
		},
		// OR combining cross-link and BitmapPK pk IN (<query>).
		{
			tag:   "cross_link_or_bitmap_pk",
			idx:   "SELECT t.id FROM i_ac_tasks AS t WHERE t.id IN (SELECT id FROM i_ac_tasks WHERE bucket = 'mid') OR t.project.status = CAST('rare' AS ac_status) ORDER BY t.id",
			plain: "SELECT t.id FROM p_ac_tasks AS t WHERE t.id IN (SELECT id FROM p_ac_tasks WHERE bucket = 'mid') OR (SELECT z.status FROM p_ac_projs AS z WHERE z.id = t.proj_id) = CAST('rare' AS ac_status) ORDER BY t.id",
		},
		// ORDER BY s.<link>.<indexed_col> across all 4 sort/NULL combinations with duplicate parents and dual NULLs.
		{
			tag:      "cross_link_order_asc_nulls_last",
			idx:      "SELECT t.id, t.project.status FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.project.status ASC NULLS LAST",
			plain:    "SELECT t.id, (SELECT z.status FROM p_ac_projs AS z WHERE z.id = t.proj_id) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.status FROM p_ac_projs AS z2 WHERE z2.id = t.proj_id) ASC NULLS LAST",
			refIdx:   "SELECT t.id, t.project.status FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.project.status ASC NULLS LAST, t.id ASC",
			refPlain: "SELECT t.id, (SELECT z.status FROM p_ac_projs AS z WHERE z.id = t.proj_id) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.status FROM p_ac_projs AS z2 WHERE z2.id = t.proj_id) ASC NULLS LAST, t.id ASC",
			paginate: true,
		},
		{
			tag:      "cross_link_order_asc_nulls_first",
			idx:      "SELECT t.id, t.project.status FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.project.status ASC NULLS FIRST",
			plain:    "SELECT t.id, (SELECT z.status FROM p_ac_projs AS z WHERE z.id = t.proj_id) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.status FROM p_ac_projs AS z2 WHERE z2.id = t.proj_id) ASC NULLS FIRST",
			refIdx:   "SELECT t.id, t.project.status FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.project.status ASC NULLS FIRST, t.id ASC",
			refPlain: "SELECT t.id, (SELECT z.status FROM p_ac_projs AS z WHERE z.id = t.proj_id) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.status FROM p_ac_projs AS z2 WHERE z2.id = t.proj_id) ASC NULLS FIRST, t.id ASC",
			paginate: true,
		},
		{
			tag:      "cross_link_order_desc_nulls_first",
			idx:      "SELECT t.id, t.project.status FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.project.status DESC NULLS FIRST",
			plain:    "SELECT t.id, (SELECT z.status FROM p_ac_projs AS z WHERE z.id = t.proj_id) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.status FROM p_ac_projs AS z2 WHERE z2.id = t.proj_id) DESC NULLS FIRST",
			refIdx:   "SELECT t.id, t.project.status FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.project.status DESC NULLS FIRST, t.id DESC",
			refPlain: "SELECT t.id, (SELECT z.status FROM p_ac_projs AS z WHERE z.id = t.proj_id) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.status FROM p_ac_projs AS z2 WHERE z2.id = t.proj_id) DESC NULLS FIRST, t.id DESC",
			paginate: true,
		},
		{
			tag:      "cross_link_order_desc_nulls_last",
			idx:      "SELECT t.id, t.project.status FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.project.status DESC NULLS LAST",
			plain:    "SELECT t.id, (SELECT z.status FROM p_ac_projs AS z WHERE z.id = t.proj_id) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.status FROM p_ac_projs AS z2 WHERE z2.id = t.proj_id) DESC NULLS LAST",
			refIdx:   "SELECT t.id, t.project.status FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.project.status DESC NULLS LAST, t.id DESC",
			refPlain: "SELECT t.id, (SELECT z.status FROM p_ac_projs AS z WHERE z.id = t.proj_id) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.status FROM p_ac_projs AS z2 WHERE z2.id = t.proj_id) DESC NULLS LAST, t.id DESC",
			paginate: true,
		},
		// ORDER BY s.<composite_link>.<leading_pk_col> with partial-NULL dual-NULL merge.
		{
			tag:      "cross_link_order_composite_pk",
			idx:      "SELECT t.id, t.ms.proj_id FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.ms.proj_id DESC NULLS LAST",
			plain:    "SELECT t.id, (SELECT z.proj_id FROM p_ac_ms AS z WHERE z.proj_id = t.proj_id AND z.seq = t.ms_seq) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.proj_id FROM p_ac_ms AS z2 WHERE z2.proj_id = t.proj_id AND z2.seq = t.ms_seq) DESC NULLS LAST",
			refIdx:   "SELECT t.id, t.ms.proj_id FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.ms.proj_id DESC NULLS LAST, t.id DESC",
			refPlain: "SELECT t.id, (SELECT z.proj_id FROM p_ac_ms AS z WHERE z.proj_id = t.proj_id AND z.seq = t.ms_seq) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.proj_id FROM p_ac_ms AS z2 WHERE z2.proj_id = t.proj_id AND z2.seq = t.ms_seq) DESC NULLS LAST, t.id DESC",
			paginate: true,
		},
		// ORDER BY s.<composite_link>.<indexed_col> with partial-NULL dual-NULL merge.
		{
			tag:      "cross_link_order_composite_indexed",
			idx:      "SELECT t.id, t.ms.label FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.ms.label ASC NULLS FIRST",
			plain:    "SELECT t.id, (SELECT z.label FROM p_ac_ms AS z WHERE z.proj_id = t.proj_id AND z.seq = t.ms_seq) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.label FROM p_ac_ms AS z2 WHERE z2.proj_id = t.proj_id AND z2.seq = t.ms_seq) ASC NULLS FIRST",
			refIdx:   "SELECT t.id, t.ms.label FROM i_ac_tasks AS t WHERE t.id <= 16 ORDER BY t.ms.label ASC NULLS FIRST, t.id ASC",
			refPlain: "SELECT t.id, (SELECT z.label FROM p_ac_ms AS z WHERE z.proj_id = t.proj_id AND z.seq = t.ms_seq) FROM p_ac_tasks AS t WHERE t.id <= 16 ORDER BY (SELECT z2.label FROM p_ac_ms AS z2 WHERE z2.proj_id = t.proj_id AND z2.seq = t.ms_seq) ASC NULLS FIRST, t.id ASC",
			paginate: true,
		},
	}

	for _, tc := range cases {
		features[tc.tag]++
		recordExplainFeatures(t, p, tc.idx, features)
		if tc.paginate {
			want := runUnpaginated(t, p, tc.refPlain)
			if len(want) == 0 {
				t.Fatalf("%s [committed ref]: unexpectedly returned 0 rows", tc.tag)
			}
			got := runUnpaginated(t, p, tc.refIdx)
			assertRowsEqual(t, tc.tag+" [ref]", got, want)
			for _, ps := range []uint32{2, 3, 5} {
				walkForwardAndBackward(t, p, tc.idx, ps, want)
				walkForwardAndBackward(t, p, tc.plain, ps, want)
			}
			continue
		}
		want := runUnpaginated(t, p, tc.plain)
		if len(want) == 0 {
			t.Fatalf("%s [committed]: unexpectedly returned 0 rows", tc.tag)
		}
		got := runUnpaginated(t, p, tc.idx)
		assertRowsEqual(t, tc.tag, got, want)
	}

	// Uncommitted interactive overlay mutating parent statuses and partial-NULL composite links.
	for _, end := range []queryprocessor.End{queryprocessor.Rollback, queryprocessor.Commit} {
		err := p.Transaction(t.Context(), queryprocessor.Begin{Cap: authorizeDataTx(t, adminLP, tenant.Key{})}, func(itx *queryprocessor.Interactive) (queryprocessor.End, error) {
			dmls := []struct{ iSQL, pSQL string }{
				{
					"UPDATE i_ac_projs SET status = CAST('rare' AS ac_status) WHERE id = CAST(12 AS ac_proj_id)",
					"UPDATE p_ac_projs SET status = CAST('rare' AS ac_status) WHERE id = CAST(12 AS ac_proj_id)",
				},
				{
					"UPDATE i_ac_tasks SET proj_id = CAST(1 AS ac_proj_id), ms_seq = 10 WHERE id = 6",
					"UPDATE p_ac_tasks SET proj_id = CAST(1 AS ac_proj_id), ms_seq = 10 WHERE id = 6",
				},
				{
					"UPDATE i_ac_tasks SET ms_seq = NULL WHERE id = 1",
					"UPDATE p_ac_tasks SET ms_seq = NULL WHERE id = 1",
				},
				{
					"INSERT INTO i_ac_tasks (id, proj_id, ms_seq, bucket, prio) VALUES (9999, CAST(2 AS ac_proj_id), 20, 'rare', 1)",
					"INSERT INTO p_ac_tasks (id, proj_id, ms_seq, bucket, prio) VALUES (9999, CAST(2 AS ac_proj_id), 20, 'rare', 1)",
				},
			}
			for _, d := range dmls {
				if _, err := itx.Execute(queryprocessor.Step{SQL: d.iSQL}); err != nil {
					return queryprocessor.Rollback, err
				}
				if _, err := itx.Execute(queryprocessor.Step{SQL: d.pSQL}); err != nil {
					return queryprocessor.Rollback, err
				}
			}
			for _, tc := range cases {
				if tc.paginate {
					rI, err := itx.Execute(queryprocessor.Step{SQL: tc.refIdx})
					if err != nil {
						return queryprocessor.Rollback, err
					}
					rP, err := itx.Execute(queryprocessor.Step{SQL: tc.refPlain})
					if err != nil {
						return queryprocessor.Rollback, err
					}
					if len(rP.Rows) == 0 {
						t.Fatalf("%s [tx ref]: unexpectedly returned 0 rows", tc.tag)
					}
					assertRowsEqual(t, tc.tag+" [tx ref]", rI.Rows, rP.Rows)
					walkInteractiveForwardAndBackward(t, itx, tc.idx, 3, rP.Rows)
					walkInteractiveForwardAndBackward(t, itx, tc.plain, 3, rP.Rows)
				} else {
					rI, err := itx.Execute(queryprocessor.Step{SQL: tc.idx})
					if err != nil {
						return queryprocessor.Rollback, err
					}
					rP, err := itx.Execute(queryprocessor.Step{SQL: tc.plain})
					if err != nil {
						return queryprocessor.Rollback, err
					}
					if len(rP.Rows) == 0 {
						t.Fatalf("%s [tx]: unexpectedly returned 0 rows", tc.tag)
					}
					assertRowsEqual(t, tc.tag+" [tx]", rI.Rows, rP.Rows)
				}
			}
			features["uncommitted_overlay"]++
			return end, nil
		})
		if err != nil {
			t.Fatalf("adaptive cross-link interactive tx (commit=%v): %v", end, err)
		}
	}

	for _, req := range []string{
		"regime_local_lt_target",
		"regime_local_lt_target_limit",
		"regime_local_gt_target",
		"multi_hop_unique",
		"composite_partial_null",
		"cross_link_not",
		"cross_link_is_null",
		"cross_link_or_bitmap_pk",
		"cross_link_order_asc_nulls_last",
		"cross_link_order_asc_nulls_first",
		"cross_link_order_desc_nulls_first",
		"cross_link_order_desc_nulls_last",
		"cross_link_order_composite_pk",
		"cross_link_order_composite_indexed",
		"uncommitted_overlay",
		"explain_bitmap_pk",
		"explain_cross_link_hop",
		"explain_cross_link_order",
		"explain_unique",
	} {
		if features[req] == 0 {
			t.Errorf("adaptive cross-link test did not exercise %q (counts=%v)", req, features)
		}
	}
}

// TestAllNominalBaseTypesIndexEquivalence verifies indexed vs plain equivalence
// and forward/backward cursor pagination across all 11 ordered nominal scalar
// base types (BOOL, INT64, UINT64, DECIMAL, FLOAT64, STRING, BYTES, UUID,
// TIMESTAMP, DATE, INTERVAL), nominal Arrays, nominal Struct/Map values,
// nominal-PK LINK cross-link WHERE/ORDER BY, and uncommitted interactive
// overlays, confirming via EXPLAIN that every nominal scalar and Array column
// uses its secondary INDEX.
func TestAllNominalBaseTypesIndexEquivalence(t *testing.T) {
	n, p := openInMemoryNode(t)
	adminLP := mintTestAdminPrincipal(t, n, p)
	mustExec := func(sqls ...string) {
		t.Helper()
		steps := make([]queryprocessor.Step, len(sqls))
		for i, s := range sqls {
			steps[i] = queryprocessor.Step{SQL: s}
		}
		if _, err := executeTx(p, t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx: %v", err)
		}
	}

	mustExec(
		"CREATE TYPE IF NOT EXISTS nt_bool AS BOOL",
		"CREATE TYPE IF NOT EXISTS nt_i64 AS INT64",
		"CREATE TYPE IF NOT EXISTS nt_u64 AS UINT64",
		"CREATE TYPE IF NOT EXISTS nt_dec AS DECIMAL(10, 2)",
		"CREATE TYPE IF NOT EXISTS nt_f64 AS FLOAT64",
		"CREATE TYPE IF NOT EXISTS nt_str AS STRING",
		"CREATE TYPE IF NOT EXISTS nt_bytes AS BYTES",
		"CREATE TYPE IF NOT EXISTS nt_uuid AS UUID",
		"CREATE TYPE IF NOT EXISTS nt_ts AS TIMESTAMP",
		"CREATE TYPE IF NOT EXISTS nt_date AS DATE",
		"CREATE TYPE IF NOT EXISTS nt_iv AS INTERVAL",
		"CREATE TABLE i_nom_parent (id nt_uuid, label Nullable(nt_str), PRIMARY KEY (id), INDEX (label))",
		"CREATE TABLE p_nom_parent (id nt_uuid, label Nullable(nt_str), PRIMARY KEY (id))",
		"CREATE TABLE i_nom_all ("+
			"id INT64, "+
			"pid Nullable(nt_uuid), "+
			"c_bool Nullable(nt_bool), "+
			"c_i64 Nullable(nt_i64), "+
			"c_u64 Nullable(nt_u64), "+
			"c_dec Nullable(nt_dec), "+
			"c_f64 Nullable(nt_f64), "+
			"c_str Nullable(nt_str), "+
			"c_bytes Nullable(nt_bytes), "+
			"c_uuid Nullable(nt_uuid), "+
			"c_ts Nullable(nt_ts), "+
			"c_date Nullable(nt_date), "+
			"c_iv Nullable(nt_iv), "+
			"c_arr_i64 Array(nt_i64), "+
			"c_arr_str Array(nt_str), "+
			"c_struct Nullable(Struct(a nt_i64, b Nullable(nt_str))), "+
			"c_map Map(nt_str, nt_i64), "+
			"PRIMARY KEY (id), "+
			"LINK parent (pid) TO i_nom_parent ENFORCED, INDEX (pid), "+
			"INDEX (c_bool), INDEX (c_i64), INDEX (c_u64), INDEX (c_dec), INDEX (c_f64), "+
			"INDEX (c_str), INDEX (c_bytes), INDEX (c_uuid), INDEX (c_ts), INDEX (c_date), INDEX (c_iv), "+
			"INDEX (c_arr_i64), INDEX (c_arr_str))",
		"CREATE TABLE p_nom_all ("+
			"id INT64, "+
			"pid Nullable(nt_uuid), "+
			"c_bool Nullable(nt_bool), "+
			"c_i64 Nullable(nt_i64), "+
			"c_u64 Nullable(nt_u64), "+
			"c_dec Nullable(nt_dec), "+
			"c_f64 Nullable(nt_f64), "+
			"c_str Nullable(nt_str), "+
			"c_bytes Nullable(nt_bytes), "+
			"c_uuid Nullable(nt_uuid), "+
			"c_ts Nullable(nt_ts), "+
			"c_date Nullable(nt_date), "+
			"c_iv Nullable(nt_iv), "+
			"c_arr_i64 Array(nt_i64), "+
			"c_arr_str Array(nt_str), "+
			"c_struct Nullable(Struct(a nt_i64, b Nullable(nt_str))), "+
			"c_map Map(nt_str, nt_i64), "+
			"PRIMARY KEY (id))",
	)

	const (
		u0 = "CAST(UUID '00000000-0000-4000-8000-000000000000' AS nt_uuid)"
		u1 = "CAST(UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091' AS nt_uuid)"
		u2 = "CAST(UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8092' AS nt_uuid)"
		u3 = "CAST(UUID 'ffffffff-ffff-4fff-bfff-ffffffffffff' AS nt_uuid)"
	)
	parentVals := fmt.Sprintf(
		"(%s, CAST('alpha' AS nt_str)), (%s, CAST('vip' AS nt_str)), (%s, NULL), (%s, CAST('zeta' AS nt_str))",
		u0, u1, u2, u3,
	)
	mustExec(
		"INSERT INTO i_nom_parent (id, label) VALUES "+parentVals,
		"INSERT INTO p_nom_parent (id, label) VALUES "+parentVals,
	)

	rows := []string{
		fmt.Sprintf("(1, %s, CAST(FALSE AS nt_bool), CAST(-10 AS nt_i64), CAST(CAST(0 AS UINT64) AS nt_u64), CAST(-1.50 AS nt_dec), CAST(-1.5e0 AS nt_f64), CAST('' AS nt_str), CAST(X'' AS nt_bytes), %s, CAST(TIMESTAMP '2025-12-31T23:59:59.500000Z' AS nt_ts), CAST(DATE '1999-12-31' AS nt_date), CAST(INTERVAL '-2 hours' AS nt_iv), CAST(ARRAY[] AS Array(nt_i64)), CAST(ARRAY[] AS Array(nt_str)), NULL, CAST(MAP[] AS Map(nt_str, nt_i64)))", u0, u0),
		fmt.Sprintf(`(2, %s, CAST(TRUE AS nt_bool), CAST(1 AS nt_i64), CAST(CAST(1 AS UINT64) AS nt_u64), CAST(1.0 AS nt_dec), CAST(-0.0e0 AS nt_f64), CAST('a' AS nt_str), CAST(X'00' AS nt_bytes), %s, CAST(TIMESTAMP '2026-01-15T00:00:00Z' AS nt_ts), CAST(DATE '2026-01-15' AS nt_date), CAST(INTERVAL '1 day' AS nt_iv), ARRAY[CAST(1 AS nt_i64), CAST(2 AS nt_i64)], ARRAY[CAST('a' AS nt_str)], CAST(JSON '{"a":1,"b":"x"}' AS Struct(a nt_i64, b Nullable(nt_str))), MAP[CAST('k1' AS nt_str) => CAST(10 AS nt_i64)])`, u1, u1),
		fmt.Sprintf(`(3, %s, CAST(TRUE AS nt_bool), CAST(1 AS nt_i64), CAST(CAST('9223372036854775808' AS UINT64) AS nt_u64), CAST(1.00 AS nt_dec), CAST(0e0 AS nt_f64), CAST('b' AS nt_str), CAST(X'00ff' AS nt_bytes), %s, CAST(TIMESTAMP '2026-01-15T09:00:00+09:00' AS nt_ts), CAST(DATE '2026-01-16' AS nt_date), CAST(INTERVAL '24 hours' AS nt_iv), ARRAY[CAST(2 AS nt_i64), CAST(3 AS nt_i64)], ARRAY[CAST('b' AS nt_str), CAST('c' AS nt_str)], CAST(JSON '{"a":2,"b":null}' AS Struct(a nt_i64, b Nullable(nt_str))), MAP[CAST('k1' AS nt_str) => CAST(20 AS nt_i64), CAST('k2' AS nt_str) => CAST(30 AS nt_i64)])`, u1, u2),
		fmt.Sprintf("(4, %s, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, CAST(ARRAY[] AS Array(nt_i64)), CAST(ARRAY[] AS Array(nt_str)), NULL, CAST(MAP[] AS Map(nt_str, nt_i64)))", u2),
		fmt.Sprintf(`(5, NULL, CAST(FALSE AS nt_bool), CAST(5 AS nt_i64), CAST(CAST('18446744073709551615' AS UINT64) AS nt_u64), CAST(2.25 AS nt_dec), CAST(2.5e0 AS nt_f64), CAST('ab' AS nt_str), CAST(X'ff' AS nt_bytes), %s, CAST(TIMESTAMP '2026-06-15T12:30:00.123456Z' AS nt_ts), CAST(DATE '2026-12-31' AS nt_date), CAST(INTERVAL '90 minutes' AS nt_iv), ARRAY[CAST(1 AS nt_i64)], ARRAY[CAST('a' AS nt_str), CAST('b' AS nt_str)], CAST(JSON '{"a":5,"b":"y"}' AS Struct(a nt_i64, b Nullable(nt_str))), MAP[CAST('k2' AS nt_str) => CAST(50 AS nt_i64)])`, u3),
		fmt.Sprintf(`(6, %s, CAST(TRUE AS nt_bool), CAST(5 AS nt_i64), CAST(CAST(1 AS UINT64) AS nt_u64), CAST(0.00 AS nt_dec), CAST(0.25e0 AS nt_f64), CAST('B' AS nt_str), CAST(X'01' AS nt_bytes), %s, CAST(TIMESTAMP '2026-01-14T19:00:00-05:00' AS nt_ts), CAST(DATE '2026-01-15' AS nt_date), CAST(INTERVAL '0 seconds' AS nt_iv), ARRAY[CAST(3 AS nt_i64)], ARRAY[CAST('c' AS nt_str)], CAST(JSON '{"a":6,"b":"z"}' AS Struct(a nt_i64, b Nullable(nt_str))), MAP[CAST('k1' AS nt_str) => CAST(10 AS nt_i64)])`, u3, u1),
	}
	const nomCols = "(id, pid, c_bool, c_i64, c_u64, c_dec, c_f64, c_str, c_bytes, c_uuid, c_ts, c_date, c_iv, c_arr_i64, c_arr_str, c_struct, c_map)"
	mustExec(
		"INSERT INTO i_nom_all "+nomCols+" VALUES "+strings.Join(rows, ", "),
		"INSERT INTO p_nom_all "+nomCols+" VALUES "+strings.Join(rows, ", "),
	)

	type nomCase struct {
		tag      string
		idx      string
		plain    string
		refIdx   string
		refPlain string
		paginate bool
	}
	scalarPred := func(col, pred, order string) nomCase {
		iSel := fmt.Sprintf("SELECT id, %s FROM i_nom_all WHERE %s ORDER BY %s", col, pred, order)
		pSel := fmt.Sprintf("SELECT id, %s FROM p_nom_all WHERE %s ORDER BY %s", col, pred, order)
		tie := ", id ASC"
		if strings.Contains(order, " DESC") {
			tie = ", id DESC"
		}
		return nomCase{tag: col, idx: iSel, plain: pSel, refIdx: iSel + tie, refPlain: pSel + tie, paginate: true}
	}
	cases := []nomCase{
		scalarPred("c_bool", "c_bool = CAST(TRUE AS nt_bool) OR c_bool IS NULL", "c_bool ASC NULLS FIRST"),
		scalarPred("c_i64", "(c_i64 BETWEEN CAST(-10 AS nt_i64) AND CAST(5 AS nt_i64)) OR c_i64 IS NULL", "c_i64 DESC NULLS LAST"),
		scalarPred("c_u64", "c_u64 >= CAST(CAST('9223372036854775808' AS UINT64) AS nt_u64) OR c_u64 IS NULL", "c_u64 ASC NULLS LAST"),
		// Canonical DECIMAL: 1.0 and 1.00 both match 1.00.
		scalarPred("c_dec", "c_dec = CAST(1.00 AS nt_dec)", "c_dec ASC NULLS FIRST"),
		// Canonical FLOAT64: -0.0e0 and 0e0 both match 0.0e0.
		scalarPred("c_f64", "c_f64 = CAST(0.0e0 AS nt_f64)", "c_f64 DESC NULLS FIRST"),
		scalarPred("c_str", "(c_str BETWEEN CAST('B' AS nt_str) AND CAST('b' AS nt_str)) OR c_str IS NULL", "c_str ASC NULLS LAST"),
		scalarPred("c_bytes", "c_bytes >= CAST(X'00' AS nt_bytes) OR c_bytes IS NULL", "c_bytes DESC NULLS LAST"),
		scalarPred("c_uuid", "c_uuid = "+u1+" OR c_uuid IS NULL", "c_uuid ASC NULLS FIRST"),
		// Canonical TIMESTAMP: UTC, +09:00, and -05:00 representations of the same instant all match.
		scalarPred("c_ts", "c_ts = CAST(TIMESTAMP '2026-01-15T00:00:00Z' AS nt_ts)", "c_ts ASC NULLS LAST"),
		scalarPred("c_date", "c_date >= CAST(DATE '2026-01-15' AS nt_date) OR c_date IS NULL", "c_date DESC NULLS FIRST"),
		// Canonical INTERVAL: '1 day' and '24 hours' both match.
		scalarPred("c_iv", "c_iv = CAST(INTERVAL '24 hours' AS nt_iv)", "c_iv ASC NULLS FIRST"),
		// Nominal Arrays: has, has_any, has_all (including empty ARRAY[]).
		{
			tag:      "c_arr_i64",
			idx:      "SELECT id, c_arr_i64 FROM i_nom_all WHERE has(c_arr_i64, CAST(1 AS nt_i64)) OR has_all(c_arr_i64, CAST(ARRAY[] AS Array(nt_i64))) ORDER BY id ASC",
			plain:    "SELECT id, c_arr_i64 FROM p_nom_all WHERE has(c_arr_i64, CAST(1 AS nt_i64)) OR has_all(c_arr_i64, CAST(ARRAY[] AS Array(nt_i64))) ORDER BY id ASC",
			paginate: true,
		},
		{
			tag:      "c_arr_str",
			idx:      "SELECT id, c_arr_str FROM i_nom_all WHERE has_any(c_arr_str, ARRAY[CAST('a' AS nt_str), CAST('c' AS nt_str)]) ORDER BY id DESC",
			plain:    "SELECT id, c_arr_str FROM p_nom_all WHERE has_any(c_arr_str, ARRAY[CAST('a' AS nt_str), CAST('c' AS nt_str)]) ORDER BY id DESC",
			paginate: true,
		},
		// Nominal Struct projection + Map key lookup.
		{
			tag:      "c_struct_map",
			idx:      "SELECT id, c_struct.(a, b AS bb), c_map[CAST('k1' AS nt_str)] FROM i_nom_all WHERE c_map[CAST('k1' AS nt_str)] = CAST(10 AS nt_i64) OR c_struct IS NULL ORDER BY id ASC",
			plain:    "SELECT id, c_struct.(a, b AS bb), c_map[CAST('k1' AS nt_str)] FROM p_nom_all WHERE c_map[CAST('k1' AS nt_str)] = CAST(10 AS nt_i64) OR c_struct IS NULL ORDER BY id ASC",
			paginate: true,
		},
		// Cross-link WHERE + ORDER BY over nominal UUID PK link with dual NULL groups.
		{
			tag:      "nom_uuid_link_where",
			idx:      "SELECT t.id, t.parent.(id, label AS lb) FROM i_nom_all AS t WHERE t.parent.label = CAST('vip' AS nt_str) ORDER BY t.id ASC",
			plain:    "SELECT t.id, (SELECT z.id, z.label AS lb FROM p_nom_parent AS z WHERE z.id = t.pid) FROM p_nom_all AS t WHERE (SELECT z2.label FROM p_nom_parent AS z2 WHERE z2.id = t.pid) = CAST('vip' AS nt_str) ORDER BY t.id ASC",
			paginate: true,
		},
		{
			tag:      "nom_uuid_link_order",
			idx:      "SELECT t.id, t.parent.label FROM i_nom_all AS t ORDER BY t.parent.label ASC NULLS FIRST",
			plain:    "SELECT t.id, (SELECT z.label FROM p_nom_parent AS z WHERE z.id = t.pid) FROM p_nom_all AS t ORDER BY (SELECT z2.label FROM p_nom_parent AS z2 WHERE z2.id = t.pid) ASC NULLS FIRST",
			refIdx:   "SELECT t.id, t.parent.label FROM i_nom_all AS t ORDER BY t.parent.label ASC NULLS FIRST, t.id ASC",
			refPlain: "SELECT t.id, (SELECT z.label FROM p_nom_parent AS z WHERE z.id = t.pid) FROM p_nom_all AS t ORDER BY (SELECT z2.label FROM p_nom_parent AS z2 WHERE z2.id = t.pid) ASC NULLS FIRST, t.id ASC",
			paginate: true,
		},
	}

	indexedColsSeen := map[string]int{}
	recordIndexedCols := func(sql string) {
		for _, r := range runUnpaginated(t, p, "EXPLAIN "+sql) {
			if r[3].AsString() == "INDEX" {
				indexedColsSeen[r[4].AsString()]++
			}
		}
	}

	for _, tc := range cases {
		recordIndexedCols(tc.idx)
		rIdx, rPln := tc.idx, tc.plain
		if tc.refIdx != "" {
			rIdx, rPln = tc.refIdx, tc.refPlain
		}
		want := runUnpaginated(t, p, rPln)
		if len(want) == 0 {
			t.Fatalf("%s [committed]: unexpectedly returned 0 rows", tc.tag)
		}
		got := runUnpaginated(t, p, rIdx)
		assertRowsEqual(t, tc.tag, got, want)
		if tc.paginate {
			for _, ps := range []uint32{2, 3} {
				walkForwardAndBackward(t, p, tc.idx, ps, want)
				walkForwardAndBackward(t, p, tc.plain, ps, want)
			}
		}
	}

	// Verify EXPLAIN used secondary INDEX on every one of the 11 nominal scalar
	// base types plus both nominal Array columns.
	for _, col := range []string{
		"c_bool", "c_i64", "c_u64", "c_dec", "c_f64",
		"c_str", "c_bytes", "c_uuid", "c_ts", "c_date", "c_iv",
		"c_arr_i64", "c_arr_str",
	} {
		if indexedColsSeen[col] == 0 {
			t.Errorf("EXPLAIN did not select INDEX on nominal column %q (seen=%v)", col, indexedColsSeen)
		}
	}

	// Uncommitted interactive overlay flipping nominal scalar, Array, Map, and
	// nominal-UUID link columns under both Rollback and Commit.
	for _, end := range []queryprocessor.End{queryprocessor.Rollback, queryprocessor.Commit} {
		err := p.Transaction(t.Context(), queryprocessor.Begin{Cap: authorizeDataTx(t, adminLP, tenant.Key{})}, func(itx *queryprocessor.Interactive) (queryprocessor.End, error) {
			dmls := []string{
				fmt.Sprintf("UPDATE %%s SET pid = %s, c_bool = CAST(TRUE AS nt_bool), c_dec = CAST(1.0 AS nt_dec), c_f64 = CAST(-0.0e0 AS nt_f64), c_ts = CAST(TIMESTAMP '2026-01-15T09:00:00+09:00' AS nt_ts), c_iv = CAST(INTERVAL '1 day' AS nt_iv), c_arr_i64 = ARRAY[CAST(1 AS nt_i64)], c_map = MAP[CAST('k1' AS nt_str) => CAST(10 AS nt_i64)] WHERE id = 4", u1),
				"DELETE FROM %s WHERE id = 1",
			}
			for _, tmpl := range dmls {
				if _, err := itx.Execute(queryprocessor.Step{SQL: fmt.Sprintf(tmpl, "i_nom_all")}); err != nil {
					return queryprocessor.Rollback, err
				}
				if _, err := itx.Execute(queryprocessor.Step{SQL: fmt.Sprintf(tmpl, "p_nom_all")}); err != nil {
					return queryprocessor.Rollback, err
				}
			}
			for _, tc := range cases {
				rIdx, rPln := tc.idx, tc.plain
				if tc.refIdx != "" {
					rIdx, rPln = tc.refIdx, tc.refPlain
				}
				rI, err := itx.Execute(queryprocessor.Step{SQL: rIdx})
				if err != nil {
					return queryprocessor.Rollback, err
				}
				rP, err := itx.Execute(queryprocessor.Step{SQL: rPln})
				if err != nil {
					return queryprocessor.Rollback, err
				}
				if len(rP.Rows) == 0 {
					t.Fatalf("%s [tx]: unexpectedly returned 0 rows", tc.tag)
				}
				assertRowsEqual(t, tc.tag+" [tx]", rI.Rows, rP.Rows)
				if tc.paginate {
					walkInteractiveForwardAndBackward(t, itx, tc.idx, 2, rP.Rows)
					walkInteractiveForwardAndBackward(t, itx, tc.plain, 2, rP.Rows)
				}
			}
			return end, nil
		})
		if err != nil {
			t.Fatalf("all-nominal interactive tx (commit=%v): %v", end, err)
		}
	}
}

// walkDeletingBoundaries pages through the paginated query sql with params
// by pages of 2 rows, forward and then backward, and deletes the boundary
// row of a page with del after it read the page, at random by r. The walk
// forward gives each row that the reference query ref gave before the walk,
// once, in its order: a row that del deleted after its page still came on
// its page. The walk backward from the last page gives each row before the
// last page that ref gives when it starts, in its order.
func walkDeletingBoundaries(t *testing.T, p *queryprocessor.Processor, sql string, params queryprocessor.ParamMap, ref string, r *rand.Rand, del func(id int64)) {
	t.Helper()
	page := func(tok string) (rows [][]types.Value, next, prev string) {
		sink := &querySink{}
		toks, err := p.QueryPage(t.Context(), tenant.Key{}, sql, params, 2, tok, sink)
		if err != nil {
			t.Fatalf("page of %q after a deletion: %v", sql, err)
		}
		return sink.rows, toks.Next, toks.Prev
	}
	want := runUnpaginated(t, p, ref)
	var got, last [][]types.Value
	var prev string
	for tok := ""; ; {
		rows, next, pv := page(tok)
		got, last, prev = append(got, rows...), rows, pv
		if next == "" {
			break
		}
		if len(rows) > 0 && r.IntN(2) == 0 {
			del(rows[len(rows)-1][0].AsInt64())
		}
		tok = next
	}
	assertRowsEqual(t, sql+" [forward, deleted boundaries]", got, want)
	if prev == "" || len(last) == 0 {
		return
	}
	before := runUnpaginated(t, p, ref)
	end := slices.IndexFunc(before, func(row []types.Value) bool { return row[0].AsInt64() == last[0][0].AsInt64() })
	if end < 0 {
		t.Fatalf("%q: the first row of the last page is not in the rows of %q", sql, ref)
	}
	var pages [][][]types.Value
	for tok := prev; tok != ""; {
		rows, _, pv := page(tok)
		pages = append(pages, rows)
		if len(rows) > 0 && r.IntN(2) == 0 {
			del(rows[0][0].AsInt64())
		}
		tok = pv
	}
	var back [][]types.Value
	for i := len(pages) - 1; i >= 0; i-- {
		back = append(back, pages[i]...)
	}
	assertRowsEqual(t, sql+" [backward, deleted boundaries]", back, before[:end])
}

// sortParam returns the parameters of a SwitchCase that send the label, or
// that omit $sort when label is empty.
func sortParam(label string) queryprocessor.ParamMap {
	if label == "" {
		return nil
	}
	return queryprocessor.ParamMap{"sort": bind.ParamSlot{State: bind.ParamValue, Value: types.StringValue(label)}}
}

// switchBranchOrders returns the values of key_ordered of the rows of
// EXPLAIN of the paginated query sql, sent with $sort label, that have a
// sort_branch, by the label. A branch that reads in the order of several
// indexes has a row for each, and each has the same key_ordered.
func switchBranchOrders(t *testing.T, p *queryprocessor.Processor, sql, label string) map[string]bool {
	t.Helper()
	sink := &querySink{}
	if _, err := p.QueryPage(t.Context(), tenant.Key{}, "EXPLAIN "+sql, sortParam(label), 1, "", sink); err != nil {
		t.Fatalf("EXPLAIN %q with page_size 1: %v", sql, err)
	}
	branch, ordered := -1, -1
	for i, c := range sink.cols {
		switch c.Name {
		case "sort_branch":
			branch = i
		case "key_ordered":
			ordered = i
		}
	}
	out := map[string]bool{}
	for _, row := range sink.rows {
		if row[branch].IsNull() {
			if !row[ordered].IsNull() {
				t.Fatalf("EXPLAIN %q: a row without sort_branch has key_ordered %v", sql, row[ordered])
			}
			continue
		}
		label := row[branch].AsString()
		if prev, dup := out[label]; dup && (!prev || !row[ordered].AsBool()) {
			t.Fatalf("EXPLAIN %q: two rows of the branch %s, not each of an index of its order", sql, label)
		}
		out[label] = row[ordered].AsBool()
	}
	return out
}

// Each branch of a generated ORDER BY SWITCH, named by its label or taken
// by DEFAULT, pages forward and backward through the rows that its reference
// query gives: the order of the branch with the primary key after it in the
// direction of its last item. So do the table with indexes, where some
// branches read in the order of a key, and the table without, where every
// branch sorts. A walk whose boundary rows another statement deletes between
// pages still gives each row once, in the order of the reference, forward
// and backward, on either table.
func TestOrderBySwitchPaginationEquivalence(t *testing.T) {
	p := openInMemoryProcessor(t)
	mustExec := func(sqls ...string) {
		t.Helper()
		steps := make([]queryprocessor.Step, len(sqls))
		for i, s := range sqls {
			steps[i] = queryprocessor.Step{SQL: s}
		}
		if _, err := executeTx(p, t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx %v: %v", sqls, err)
		}
	}
	pageSizes := []uint32{1, 2, 3, 7}
	orders := map[bool]int{}
	for seed := range uint64(4) {
		r := rand.New(rand.NewPCG(seed+31, seed+1304))
		for _, s := range querygen.SwitchTables() {
			mustExec(s)
		}
		next := 1
		for round := range 2 {
			n := 4 + r.IntN(10)
			mustExec(querygen.SwitchRows(r, next, n)...)
			next += n
			for i := range 6 {
				sc := querygen.NewSwitchCase(r)
				for label, ordered := range switchBranchOrders(t, p, sc.Indexed, sc.Labels[0]) {
					if !slices.Contains(sc.Labels, label) {
						t.Fatalf("EXPLAIN %q names the branch %s", sc.Indexed, label)
					}
					orders[ordered]++
				}
				if got := switchBranchOrders(t, p, sc.Plain, sc.Labels[0]); len(got) != len(sc.Labels) {
					t.Fatalf("EXPLAIN %q has %d branches, want %d", sc.Plain, len(got), len(sc.Labels))
				}
				labels := slices.Clone(sc.Labels)
				if sc.Default != "" {
					labels = append(labels, "")
				}
				for _, label := range labels {
					ref := sc.Refs[label]
					if label == "" {
						ref = sc.Refs[sc.Default]
					}
					want := runUnpaginated(t, p, ref)
					ps := pageSizes[(i+round)%len(pageSizes)]
					walkWithParams(t, p, tenant.Key{}, sc.Indexed, sortParam(label), ps, want)
					walkWithParams(t, p, tenant.Key{}, sc.Plain, sortParam(label), ps, want)
				}
			}
		}
		for _, plain := range []bool{false, true} {
			sc := querygen.NewSwitchCase(r)
			sql := sc.Indexed
			if plain {
				sql = sc.Plain
			}
			label := sc.Labels[r.IntN(len(sc.Labels))]
			walkDeletingBoundaries(t, p, sql, sortParam(label), sc.Refs[label], r, func(id int64) {
				mustExec(fmt.Sprintf("DELETE FROM sw_indexed WHERE id = %d", id), fmt.Sprintf("DELETE FROM sw_plain WHERE id = %d", id))
			})
		}
		mustExec("DROP TABLE sw_indexed")
		mustExec("DROP TABLE sw_plain")
	}
	if orders[true] == 0 || orders[false] == 0 {
		t.Errorf("the generated branches read in the order of a key %d times and sorted %d times; want both", orders[true], orders[false])
	}
}

// TestCompletedEventsPaginationProperty verifies forward and backward
// pagination equivalence (key-ordered on _completed_at vs bounded heap on
// _event_id, _deliver_count, and mixed directions) across QueryPage and
// read-only Interactive transactions for global and TENANT KEY Consumer,
// Queue, and Schedule targets.
func TestCompletedEventsPaginationProperty(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	bg := backgroundtest.New(t, clk)
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, err := node.Open(node.Options{
		InMemory: true,
		Clock:    clk,
		Metrics:  reg,
		Stop:     func(_ context.Context, err error) error { return err },
		Executor: bg,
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
	lp := mintTestAdminPrincipal(t, n, p)
	mustExec := func(tn tenant.Key, sqls ...string) {
		t.Helper()
		steps := make([]queryprocessor.Step, len(sqls))
		for i, s := range sqls {
			steps[i] = queryprocessor.Step{SQL: s}
		}
		if _, err := executeTx(p, t.Context(), tn, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx(%v, %v): %v", tn, sqls, err)
		}
	}
	mustExec(tenant.Key{},
		"CREATE TENANT TYPE tk_s AS STRING",
		"CREATE STREAM gs (k INT64)",
		"CREATE CONSUMER gc ON gs WITH (retry_delay_min = '0.001 seconds', retry_delay_max = '0.001 seconds')",
		"CREATE QUEUE gq (k INT64) WITH (retry_delay_min = '0.001 seconds', retry_delay_max = '0.001 seconds')",
		"CREATE SCHEDULE gsc WITH (cron = '0 0 * * *', retry_delay_min = '0.001 seconds', retry_delay_max = '0.001 seconds')",
		"CREATE STREAM ts (ws tk_s, k INT64) TENANT KEY (ws)",
		"CREATE CONSUMER tc ON ts WITH (retry_delay_min = '0.001 seconds', retry_delay_max = '0.001 seconds')",
		"CREATE QUEUE tq (ws tk_s, k INT64) TENANT KEY (ws) WITH (retry_delay_min = '0.001 seconds', retry_delay_max = '0.001 seconds')",
	)
	tnAcme, err := p.ResolveTenant(t.Context(), "public.tk_s", "acme", dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatalf("resolve tenant: %v", err)
	}
	for _, tc := range []struct {
		name string
		tn   tenant.Key
		obj  string
		emit string
	}{
		{"global_consumer", tenant.Key{}, "gc", "EMIT INTO gs (k) VALUES (%d)"},
		{"global_queue", tenant.Key{}, "gq", "EMIT INTO gq (k) VALUES (%d)"},
		{"global_schedule", tenant.Key{}, "gsc", "TRIGGER SCHEDULE gsc"},
		{"tenant_consumer", tnAcme, "tc", "EMIT INTO ts (k) VALUES (%d)"},
		{"tenant_queue", tnAcme, "tq", "EMIT INTO tq (k) VALUES (%d)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i := range 7 {
				if strings.Contains(tc.emit, "%d") {
					mustExec(tc.tn, fmt.Sprintf(tc.emit, i))
				} else {
					mustExec(tc.tn, tc.emit)
				}
			}
			consumeCap, err := auth.AuthorizeConsume(lp, tc.tn)
			if err != nil {
				t.Fatalf("authorize consume: %v", err)
			}
			sub, err := n.Delivery().Subscribe(t.Context(), tc.obj, tc.tn, 0, consumeCap, delivery.RegisteredBinding(
				func(func(error), func(auth.LivePrincipal) error) (func(), error) { return func() {}, nil },
				func(error) {},
			))
			if err != nil {
				t.Fatalf("subscribe %s: %v", tc.obj, err)
			}
			defer sub.Close()
			if err := sub.AddCredits(16); err != nil {
				t.Fatalf("add credits: %v", err)
			}
			bg.RunUntilQuiet()
			for i := range 7 {
				msg, err := sub.Next(t.Context())
				if err != nil {
					t.Fatalf("next %s[%d]: %v", tc.obj, i, err)
				}
				// Share timestamps across adjacent events to exercise _event_id tie-breaking.
				if i%2 == 0 {
					if _, err := clk.Advance(10 * time.Millisecond); err != nil {
						t.Fatal(err)
					}
				}
				switch i % 3 {
				case 0:
					mustExec(tc.tn, fmt.Sprintf("ACK ON %s '%s'", tc.obj, msg.Receipt))
				case 1:
					mustExec(tc.tn, fmt.Sprintf("TERM ON %s '%s' REASON 'r%d'", tc.obj, msg.Receipt, i))
				case 2:
					mustExec(tc.tn, fmt.Sprintf("NAK ON %s '%s' DELAY INTERVAL '0.001 seconds' REASON 'n%d'", tc.obj, msg.Receipt, i))
					if _, err := clk.Advance(time.Millisecond); err != nil {
						t.Fatal(err)
					}
					if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
						t.Fatal(err)
					}
					bg.RunUntilQuiet()
					msg2, err := sub.Next(t.Context())
					if err != nil {
						t.Fatalf("redeliver %s[%d]: %v", tc.obj, i, err)
					}
					mustExec(tc.tn, fmt.Sprintf("ACK ON %s '%s'", tc.obj, msg2.Receipt))
				}
				bg.RunUntilQuiet()
			}
			queries := []string{
				"SELECT _event_id, _seq, _completed_at, _outcome, _deliver_count, _last_error FROM completed_events(" + tc.obj + ") ORDER BY _completed_at ASC",
				"SELECT _event_id, _seq, _completed_at, _outcome, _deliver_count, _last_error FROM completed_events(" + tc.obj + ") ORDER BY _completed_at DESC",
				"SELECT _event_id, _seq, _completed_at, _outcome, _deliver_count, _last_error FROM completed_events(" + tc.obj + ") ORDER BY _completed_at ASC, _event_id ASC",
				"SELECT _event_id, _seq, _completed_at, _outcome, _deliver_count, _last_error FROM completed_events(" + tc.obj + ") ORDER BY _completed_at ASC, _event_id DESC",
				"SELECT _event_id, _seq, _completed_at, _outcome, _deliver_count, _last_error FROM completed_events(" + tc.obj + ") ORDER BY _event_id ASC",
				"SELECT _event_id, _seq, _completed_at, _outcome, _deliver_count, _last_error FROM completed_events(" + tc.obj + ") ORDER BY _deliver_count DESC, _seq ASC",
			}
			if _, hasTn := tc.tn.Get(); hasTn {
				queries = append(queries,
					"SELECT _seq, ws FROM completed_events("+tc.obj+") ORDER BY ws ASC, _completed_at ASC",
					"SELECT _seq, ws FROM completed_events("+tc.obj+") ORDER BY ws DESC, _completed_at DESC",
				)
			}
			for _, sql := range queries {
				want := runUnpaginatedIn(t, p, tc.tn, sql)
				if len(want) != 7 {
					t.Fatalf("%s returned %d rows, want 7", sql, len(want))
				}
				for _, ps := range []uint32{1, 2, 3, 7, 10} {
					walkForwardAndBackwardIn(t, p, tc.tn, sql, ps, want)
					if err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tc.tn, Cap: authorizeDataTx(t, lp, tc.tn), ReadOnly: true}, func(itx *queryprocessor.Interactive) (queryprocessor.End, error) {
						walkInteractiveForwardAndBackward(t, itx, sql, ps, want)
						return queryprocessor.Rollback, nil
					}); err != nil {
						t.Fatalf("readonly interactive %q: %v", sql, err)
					}
				}
			}
		})
	}
}
