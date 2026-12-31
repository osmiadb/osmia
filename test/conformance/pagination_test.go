package conformance

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// queryPage sends a paginated QueryRequest, asserts that only the final
// streamed part carries non-empty pagination tokens, and returns the merged
// response along with the outcome.
func queryPage(t *testing.T, cl *client, req *osmiav1.QueryRequest) (outcome, *osmiav1.QueryResponse) {
	t.Helper()
	all := &osmiav1.QueryResponse{}
	stream, err := cl.db.Query(t.Context(), req)
	if err != nil {
		return record(t, "Query", nil, err), all
	}
	var parts []*osmiav1.QueryResponse
	for {
		part, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if cerr := stream.Close(); cerr != nil {
				t.Fatalf("close Query stream: %v", cerr)
			}
			return record(t, "Query", nil, err), all
		}
		parts = append(parts, part)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close Query stream: %v", err)
	}
	for i, part := range parts {
		if i == 0 {
			all.Columns = part.GetColumns()
		}
		all.Rows = append(all.Rows, part.GetRows()...)
		isLast := i == len(parts)-1
		if !isLast && (part.GetNextPageToken() != "" || part.GetPrevPageToken() != "") {
			t.Errorf("non-final QueryResponse part %d/%d carried pagination tokens", i, len(parts))
		}
		if isLast {
			all.NextPageToken = part.GetNextPageToken()
			all.PrevPageToken = part.GetPrevPageToken()
		}
	}
	return record(t, "Query", all, nil), all
}

func rowInt64s(rows []*osmiav1.Row, col int) []int64 {
	out := make([]int64, len(rows))
	for i, r := range rows {
		out[i] = r.GetValues()[col].GetInt64Value()
	}
	return out
}

func rowStrings(rows []*osmiav1.Row, col int) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.GetValues()[col].GetStringValue()
	}
	return out
}

func pageStep(sql string, pageSize uint32, token string, params ...*osmiav1.Value) *osmiav1.SqlStep {
	return &osmiav1.SqlStep{
		Sql:       sql,
		Params:    paramsOf(params...),
		PageSize:  pageSize,
		PageToken: token,
	}
}

// Forward and backward pagination across Query, ExecuteTx, and Transaction
// with PK auto-completion, duplicate ORDER BY values, NULL ordering, dynamic
// CREATE INDEX between pages, and EXPLAIN equivalence.
func TestPaginationForwardBackwardAndAutoCompletion(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE items (g INT64, id INT64, score Nullable(INT64), label STRING, PRIMARY KEY (g, id))"),
			)
			cl.batch(t, sqlStep(
				"INSERT INTO items (g, id, score, label) VALUES "+
					"(1, 1, 10, 'a'), (1, 2, 10, 'b'), (2, 1, 10, 'c'), "+
					"(1, 3, 20, 'd'), (2, 2, NULL, 'e'), (1, 4, NULL, 'f'), (2, 3, 30, 'g')",
			))

			// Walk forward and backward on both Query and ExecuteTx/Transaction,
			// omitting PK columns from both SELECT list and ORDER BY to verify
			// PK auto-completion for ASC and DESC and duplicate/NULL boundaries.
			cases := []struct {
				name       string
				sql        string
				wantLabels []string
			}{
				{
					name: "score ASC NULLS LAST (PK auto-completes g ASC, id ASC)",
					sql:  "SELECT label FROM items ORDER BY score ASC",
					// score=10: (1,1)='a', (1,2)='b', (2,1)='c'; score=20: (1,3)='d'; score=30: (2,3)='g'; NULL: (1,4)='f', (2,2)='e'
					wantLabels: []string{"a", "b", "c", "d", "g", "f", "e"},
				},
				{
					name: "score DESC NULLS FIRST (PK auto-completes g DESC, id DESC)",
					sql:  "SELECT label FROM items ORDER BY score DESC",
					// NULL: (2,2)='e', (1,4)='f'; score=30: (2,3)='g'; score=20: (1,3)='d'; score=10: (2,1)='c', (1,2)='b', (1,1)='a'
					wantLabels: []string{"e", "f", "g", "d", "c", "b", "a"},
				},
				{
					name: "score ASC NULLS FIRST (PK auto-completes g ASC, id ASC)",
					sql:  "SELECT label FROM items ORDER BY score ASC NULLS FIRST",
					// NULL: (1,4)='f', (2,2)='e'; score=10: 'a','b','c'; score=20: 'd'; score=30: 'g'
					wantLabels: []string{"f", "e", "a", "b", "c", "d", "g"},
				},
				{
					name: "PK reverse key-order (ORDER BY g DESC)",
					sql:  "SELECT label FROM items ORDER BY g DESC",
					// g=2: (2,3)='g', (2,2)='e', (2,1)='c'; g=1: (1,4)='f', (1,3)='d', (1,2)='b', (1,1)='a'
					wantLabels: []string{"g", "e", "c", "f", "d", "b", "a"},
				},
			}

			for _, tc := range cases {
				// 1. Walk via Query (page_size = 2)
				var gotQ []string
				var tok, lastPrev string
				var lastPage []string
				for page := 0; ; page++ {
					out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: tc.sql, PageSize: 2, PageToken: tok})
					if out.code != 0 {
						t.Fatalf("%s Query page %d failed: %+v", tc.name, page, out)
					}
					if page == 0 && res.GetPrevPageToken() != "" {
						t.Errorf("%s Query page 0 had non-empty prev_page_token", tc.name)
					}
					if page > 0 && res.GetPrevPageToken() == "" {
						t.Errorf("%s Query page %d had empty prev_page_token", tc.name, page)
					}
					lbls := rowStrings(res.GetRows(), 0)
					gotQ = append(gotQ, lbls...)
					lastPrev = res.GetPrevPageToken()
					lastPage = lbls
					if res.GetNextPageToken() == "" {
						break
					}
					tok = res.GetNextPageToken()
				}
				if !slices.Equal(gotQ, tc.wantLabels) {
					t.Errorf("%s Query forward = %v, want %v", tc.name, gotQ, tc.wantLabels)
				}

				// Walk backward via Query from lastPrev.
				revPages := [][]string{lastPage}
				for tok = lastPrev; tok != ""; {
					out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: tc.sql, PageSize: 2, PageToken: tok})
					if out.code != 0 {
						t.Fatalf("%s Query backward failed: %+v", tc.name, out)
					}
					if res.GetNextPageToken() == "" {
						t.Errorf("%s Query backward had empty next_page_token", tc.name)
					}
					revPages = append(revPages, rowStrings(res.GetRows(), 0))
					tok = res.GetPrevPageToken()
				}
				var gotBwd []string
				for i := len(revPages) - 1; i >= 0; i-- {
					gotBwd = append(gotBwd, revPages[i]...)
				}
				if !slices.Equal(gotBwd, tc.wantLabels) {
					t.Errorf("%s Query backward = %v, want %v", tc.name, gotBwd, tc.wantLabels)
				}

				// 2. Walk via ExecuteTx / Transaction (page_size = 3) and check StepResult.count == len(rows).
				var gotTx []string
				tok = ""
				for page := 0; ; page++ {
					steps := cl.batch(t, pageStep(tc.sql, 3, tok))
					r := steps[0]
					if r.GetMatchedCount() != uint64(len(r.GetRows().GetRows())) {
						t.Errorf("%s ExecuteTx page %d matched_count=%d, want %d", tc.name, page, r.GetMatchedCount(), len(r.GetRows().GetRows()))
					}
					gotTx = append(gotTx, rowStrings(r.GetRows().GetRows(), 0)...)
					if r.GetNextPageToken() == "" {
						break
					}
					tok = r.GetNextPageToken()
				}
				if !slices.Equal(gotTx, tc.wantLabels) {
					t.Errorf("%s ExecuteTx forward = %v, want %v", tc.name, gotTx, tc.wantLabels)
				}
			}

			// Index added or removed between pages (via table recreate with a new
			// physical table ID and index): exact same page_token continues seamlessly
			// in both directions (unindexed -> indexed and indexed -> unindexed).
			sqlIdx := "SELECT label FROM items2 WHERE score >= 10 ORDER BY score ASC"
			insertItems2 := "INSERT INTO items2 (g, id, score, label) VALUES " +
				"(1, 1, 10, 'a'), (1, 2, 10, 'b'), (2, 1, 10, 'c'), " +
				"(1, 3, 20, 'd'), (2, 2, NULL, 'e'), (1, 4, NULL, 'f'), (2, 3, 30, 'g')"
			cl.execDDL(t, sqlStep("CREATE TABLE items2 (g INT64, id INT64, score Nullable(INT64), label STRING, PRIMARY KEY (g, id))"))
			cl.batch(t, sqlStep(insertItems2))
			out1, p1 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sqlIdx, PageSize: 2})
			if out1.code != 0 || p1.GetNextPageToken() == "" {
				t.Fatalf("page 1 before index add failed: %+v", out1)
			}
			cl.execDDL(t,
				sqlStep("DROP TABLE items2"),
				sqlStep("CREATE TABLE items2 (g INT64, id INT64, score Nullable(INT64), label STRING, PRIMARY KEY (g, id), INDEX (score))"),
			)
			cl.batch(t, sqlStep(insertItems2))
			var rest []string
			var idxTok string
			for tok := p1.GetNextPageToken(); tok != ""; {
				outN, pN := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sqlIdx, PageSize: 2, PageToken: tok})
				if outN.code != 0 {
					t.Fatalf("page after index add failed: %+v", outN)
				}
				if idxTok == "" {
					idxTok = pN.GetNextPageToken()
				}
				rest = append(rest, rowStrings(pN.GetRows(), 0)...)
				tok = pN.GetNextPageToken()
			}
			combined := append(rowStrings(p1.GetRows(), 0), rest...)
			wantIdx := []string{"a", "b", "c", "d", "g"}
			if !slices.Equal(combined, wantIdx) {
				t.Errorf("pagination across index add = %v, want %v", combined, wantIdx)
			}

			// Now drop the index (recreate without index) and resume using the token produced by the indexed scan.
			cl.execDDL(t,
				sqlStep("DROP TABLE items2"),
				sqlStep("CREATE TABLE items2 (g INT64, id INT64, score Nullable(INT64), label STRING, PRIMARY KEY (g, id))"),
			)
			cl.batch(t, sqlStep(insertItems2))
			outDrop, pDrop := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sqlIdx, PageSize: 2, PageToken: idxTok})
			if outDrop.code != 0 || !slices.Equal(rowStrings(pDrop.GetRows(), 0), []string{"g"}) {
				t.Errorf("pagination after index removal = out:%+v rows:%v, want ['g']", outDrop, rowStrings(pDrop.GetRows(), 0))
			}

			// EXPLAIN <SELECT> returns all EXPLAIN rows unpaginated with empty tokens,
			// accepts the SELECT's page_token, and rejects a mismatched token.
			expOut, expRes := queryPage(t, cl, &osmiav1.QueryRequest{
				Sql:       "EXPLAIN " + sqlIdx,
				PageSize:  1,
				PageToken: p1.GetNextPageToken(),
			})
			if expOut.code != 0 {
				t.Fatalf("EXPLAIN with SELECT page_token failed: %+v", expOut)
			}
			if len(expRes.GetRows()) == 0 {
				t.Errorf("EXPLAIN returned 0 rows")
			}
			if expRes.GetNextPageToken() != "" || expRes.GetPrevPageToken() != "" {
				t.Errorf("EXPLAIN returned non-empty tokens: next=%q prev=%q", expRes.GetNextPageToken(), expRes.GetPrevPageToken())
			}
			expBad, _ := queryPage(t, cl, &osmiav1.QueryRequest{
				Sql:       "EXPLAIN SELECT label FROM items2 ORDER BY label",
				PageSize:  1,
				PageToken: p1.GetNextPageToken(),
			})
			if expBad.reason != "INVALID_VALUE" {
				t.Errorf("EXPLAIN with mismatched token = %+v, want INVALID_VALUE", expBad)
			}
		},
	})
}

// Concurrent boundary-row deletion and empty-page inclusive bounce in both
// forward->prev and prev->next directions.
func TestPaginationConcurrentWritesAndEmptyBoundaryBounce(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE seq (id INT64, tag STRING, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO seq (id, tag) VALUES (1,'a'), (2,'b'), (3,'c'), (4,'d'), (5,'e')"))

			// 1. Delete boundary row (id=2) between page 1 and page 2: page 2 still starts at id=3.
			p1 := cl.batch(t, pageStep("SELECT id FROM seq ORDER BY id", 2, ""))[0]
			if !slices.Equal(rowInt64s(p1.GetRows().GetRows(), 0), []int64{1, 2}) {
				t.Fatalf("page 1 = %v, want [1 2]", rowInt64s(p1.GetRows().GetRows(), 0))
			}
			cl.batch(t, sqlStep("DELETE FROM seq WHERE id = 2"))
			p2 := cl.batch(t, pageStep("SELECT id FROM seq ORDER BY id", 2, p1.GetNextPageToken()))[0]
			if !slices.Equal(rowInt64s(p2.GetRows().GetRows(), 0), []int64{3, 4}) {
				t.Fatalf("page 2 after deleting boundary row = %v, want [3 4]", rowInt64s(p2.GetRows().GetRows(), 0))
			}

			// 2. Forward empty-page inclusive bounce: delete all rows after id=4 (id=5),
			// follow page 2's next_page_token -> empty page, next="", prev!="",
			// following that prev_page_token includes id=4 (inclusive=true)!
			cl.batch(t, sqlStep("DELETE FROM seq WHERE id = 5"))
			emptyFwd := cl.batch(t, pageStep("SELECT id FROM seq ORDER BY id", 2, p2.GetNextPageToken()))[0]
			if len(emptyFwd.GetRows().GetRows()) != 0 || emptyFwd.GetNextPageToken() != "" || emptyFwd.GetPrevPageToken() == "" {
				t.Fatalf("empty forward page: rows=%d next=%q prev=%q, want 0 rows, empty next, non-empty prev",
					len(emptyFwd.GetRows().GetRows()), emptyFwd.GetNextPageToken(), emptyFwd.GetPrevPageToken())
			}
			bouncePrev := cl.batch(t, pageStep("SELECT id FROM seq ORDER BY id", 2, emptyFwd.GetPrevPageToken()))[0]
			if !slices.Equal(rowInt64s(bouncePrev.GetRows().GetRows(), 0), []int64{3, 4}) {
				t.Fatalf("bounce prev after empty forward = %v, want [3 4]", rowInt64s(bouncePrev.GetRows().GetRows(), 0))
			}

			// 3. Backward empty-page inclusive bounce: delete all rows before id=3 (id=1),
			// follow page 2's prev_page_token -> empty page, prev="", next!="",
			// following that next_page_token includes id=3 (inclusive=true)!
			cl.batch(t, sqlStep("DELETE FROM seq WHERE id = 1"))
			emptyBwd := cl.batch(t, pageStep("SELECT id FROM seq ORDER BY id", 2, p2.GetPrevPageToken()))[0]
			if len(emptyBwd.GetRows().GetRows()) != 0 || emptyBwd.GetPrevPageToken() != "" || emptyBwd.GetNextPageToken() == "" {
				t.Fatalf("empty backward page: rows=%d next=%q prev=%q, want 0 rows, non-empty next, empty prev",
					len(emptyBwd.GetRows().GetRows()), emptyBwd.GetNextPageToken(), emptyBwd.GetPrevPageToken())
			}
			bounceNext := cl.batch(t, pageStep("SELECT id FROM seq ORDER BY id", 2, emptyBwd.GetNextPageToken()))[0]
			if !slices.Equal(rowInt64s(bounceNext.GetRows().GetRows(), 0), []int64{3, 4}) {
				t.Fatalf("bounce next after empty backward = %v, want [3 4]", rowInt64s(bounceNext.GetRows().GetRows(), 0))
			}
		},
	})
}

// Token fingerprint mismatches (INVALID_VALUE), canonical query equivalence,
// ineligible paginated queries (INVALID_REQUEST), tenant/shared-table routing,
// and ExecuteTx idempotency caching of pagination tokens.
func TestPaginationErrorsFingerprintingTenantsAndIdempotency(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("tests ExecuteTx idempotency caching and Query/ExecuteTx validation"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			tenants := probeDistinctTenants(t, s, cl, 2)
			t1, t2 := tenants[0], tenants[1]
			cl.execDDL(t,
				sqlStep("CREATE TABLE shared (id INT64, v INT64, tags Array(INT64), PRIMARY KEY (id))"),
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE scoped (ten tk_string, id INT64, v INT64, PRIMARY KEY (ten, id)) TENANT KEY (ten)"),
			)
			cl.batch(t, sqlStep("INSERT INTO shared (id, v, tags) VALUES (1, 10, ARRAY[1]), (2, 20, ARRAY[2]), (3, 30, ARRAY[3])"))
			cl.batchIn(t, t1, sqlStep("INSERT INTO scoped (ten, id, v) VALUES ($p1, 1, 100), ($p2, 2, 200), ($p3, 3, 300)", stringValue(t1), stringValue(t1), stringValue(t1)))
			cl.batchIn(t, t2, sqlStep("INSERT INTO scoped (ten, id, v) VALUES ($p1, 1, 900), ($p2, 2, 800)", stringValue(t2), stringValue(t2)))

			// Shared table paginated Query with empty tenant succeeds.
			outSh, pSh := queryPage(t, cl, &osmiav1.QueryRequest{
				Sql:      "SELECT id, v FROM shared WHERE v >= $p1 ORDER BY id ASC",
				Params:   paramsOf(int64Value(10)),
				PageSize: 1,
			})
			if outSh.code != 0 || pSh.GetNextPageToken() == "" {
				t.Fatalf("shared paginated Query failed: %+v", outSh)
			}
			baseTok := pSh.GetNextPageToken()

			// Canonical equivalence: comments, whitespace, trailing semicolon,
			// keyword/built-in casing all accept the exact same page_token.
			equivSQLs := []string{
				"/* lead */ select id, v from shared where v >= $p1 -- note\n order by id asc ;",
				"SELECT   id,  v   FROM  shared  WHERE  v >= $p1  ORDER  BY  id  ASC",
			}
			for _, eq := range equivSQLs {
				outEq, resEq := queryPage(t, cl, &osmiav1.QueryRequest{
					Sql:       eq,
					Params:    paramsOf(int64Value(10)),
					PageSize:  1,
					PageToken: baseTok,
				})
				if outEq.code != 0 || !slices.Equal(rowInt64s(resEq.GetRows(), 0), []int64{2}) {
					t.Errorf("canonical equivalent SQL %q failed: out=%+v rows=%v", eq, outEq, resEq.GetRows())
				}
			}

			// Fingerprint mismatches & corrupt tokens must fail with INVALID_VALUE.
			mismatchReqs := []struct {
				name string
				req  *osmiav1.QueryRequest
			}{
				{"different ORDER BY", &osmiav1.QueryRequest{Sql: "SELECT id, v FROM shared WHERE v >= $p1 ORDER BY id DESC", Params: paramsOf(int64Value(10)), PageSize: 1, PageToken: baseTok}},
				{"different param value", &osmiav1.QueryRequest{Sql: "SELECT id, v FROM shared WHERE v >= $p1 ORDER BY id ASC", Params: paramsOf(int64Value(11)), PageSize: 1, PageToken: baseTok}},
				{"padded base64 token", &osmiav1.QueryRequest{Sql: "SELECT id, v FROM shared WHERE v >= $p1 ORDER BY id ASC", Params: paramsOf(int64Value(10)), PageSize: 1, PageToken: baseTok + "="}},
				{"corrupt token", &osmiav1.QueryRequest{Sql: "SELECT id, v FROM shared WHERE v >= $p1 ORDER BY id ASC", Params: paramsOf(int64Value(10)), PageSize: 1, PageToken: "not-valid-base64!!!"}},
			}
			for _, tc := range mismatchReqs {
				out, _ := queryPage(t, cl, tc.req)
				if out.reason != "INVALID_VALUE" {
					t.Errorf("mismatch %s: got %+v, want INVALID_VALUE", tc.name, out)
				}
			}

			// Different parameter type with same numeric value (INT64 vs UINT64) must mismatch.
			outPT, resPT := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "SELECT id, CAST($p1 AS INT64) FROM shared ORDER BY id", Params: paramsOf(int64Value(10)), PageSize: 1})
			if outPT.code != 0 || resPT.GetNextPageToken() == "" {
				t.Fatalf("param type query page 1 failed: %+v", outPT)
			}
			outPTBad, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "SELECT id, CAST($p1 AS UINT64) FROM shared ORDER BY id", Params: paramsOf(uint64Value(10)), PageSize: 1, PageToken: resPT.GetNextPageToken()})
			if outPTBad.reason != "INVALID_VALUE" {
				t.Errorf("different param type: got %+v, want INVALID_VALUE", outPTBad)
			}

			// Literal type/spelling difference: 1 vs 1.0 vs 1.00 vs 1e0 must mismatch.
			outLit, resLit := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "SELECT id, 1 FROM shared ORDER BY id", PageSize: 1})
			if outLit.code != 0 || resLit.GetNextPageToken() == "" {
				t.Fatalf("literal query page 1 failed: %+v", outLit)
			}
			for _, alt := range []string{
				"SELECT id, 1.0 FROM shared ORDER BY id",
				"SELECT id, 1.00 FROM shared ORDER BY id",
				"SELECT id, 1e0 FROM shared ORDER BY id",
			} {
				outAlt, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: alt, PageSize: 1, PageToken: resLit.GetNextPageToken()})
				if outAlt.reason != "INVALID_VALUE" {
					t.Errorf("literal mismatch %q: got %+v, want INVALID_VALUE", alt, outAlt)
				}
			}

			// Tenant-scoped pagination succeeds on distinct data shards and rejects cross-tenant token reuse.
			outT1, pT1 := queryPage(t, cl, &osmiav1.QueryRequest{Tenant: tenantKey(t1), Sql: "SELECT id FROM scoped ORDER BY id", PageSize: 1})
			if outT1.code != 0 || !slices.Equal(rowInt64s(pT1.GetRows(), 0), []int64{1}) || pT1.GetNextPageToken() == "" {
				t.Fatalf("tenant %s page 1 failed: %+v", t1, outT1)
			}
			outT2Bad, _ := queryPage(t, cl, &osmiav1.QueryRequest{Tenant: tenantKey(t2), Sql: "SELECT id FROM scoped ORDER BY id", PageSize: 1, PageToken: pT1.GetNextPageToken()})
			if outT2Bad.reason != "INVALID_VALUE" {
				t.Errorf("cross-tenant token reuse: got %+v, want INVALID_VALUE", outT2Bad)
			}

			// Ineligible paginated requests must fail with INVALID_REQUEST on both Query and ExecuteTx.
			ineligible := []struct {
				name   string
				tenant string
				step   *osmiav1.SqlStep
				txOnly bool
			}{
				{"page_token without page_size", "", pageStep("SELECT id FROM shared ORDER BY id", 0, baseTok), false},
				{"missing ORDER BY", "", pageStep("SELECT id FROM shared", 1, ""), false},
				{"with LIMIT", "", pageStep("SELECT id FROM shared ORDER BY id LIMIT 1", 1, ""), false},
				{"with GROUP BY", "", pageStep("SELECT v FROM shared GROUP BY v ORDER BY v", 1, ""), false},
				{"with aggregate", "", pageStep("SELECT count(*) AS c FROM shared ORDER BY c", 1, ""), false},
				{"with DISTINCT", "", pageStep("SELECT DISTINCT v FROM shared ORDER BY v", 1, ""), false},
				{"with UNION", "", pageStep("SELECT id FROM shared UNION ALL SELECT id FROM shared ORDER BY id", 1, ""), false},
				{"with unnest join", "", pageStep("SELECT id, x FROM shared, unnest(tags) AS x ORDER BY id", 1, ""), false},
				{"with CTE FROM", "", pageStep("WITH c AS (SELECT id FROM shared) SELECT id FROM c ORDER BY id", 1, ""), false},
				{"with system view FROM", "", pageStep("SELECT table_name FROM system.tables ORDER BY table_name", 1, ""), false},
				{"without FROM", "", pageStep("SELECT 1 AS a ORDER BY a", 1, ""), false},
				{"CROSS TENANT (TENANT KEY with empty tenant)", "", pageStep("SELECT id FROM scoped ORDER BY id", 1, ""), false},
				{"non-SELECT DML", "", pageStep("INSERT INTO shared (id, v, tags) VALUES (99, 99, ARRAY[99]) RETURNING id", 1, ""), true},
				{"EXPLAIN non-SELECT", "", pageStep("EXPLAIN DELETE FROM shared WHERE id = 99", 1, ""), true},
			}
			for _, tc := range ineligible {
				outTx, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
					Tenant: tenantKey(tc.tenant),
					Steps:  []*osmiav1.SqlStep{tc.step},
				})
				if outTx.reason != "INVALID_REQUEST" {
					t.Errorf("ExecuteTx ineligible %s: got %+v, want INVALID_REQUEST", tc.name, outTx)
				}
				if !tc.txOnly {
					outQ, _ := queryPage(t, cl, &osmiav1.QueryRequest{
						Tenant:    tenantKey(tc.tenant),
						Sql:       tc.step.GetSql(),
						Params:    tc.step.GetParams(),
						PageSize:  tc.step.GetPageSize(),
						PageToken: tc.step.GetPageToken(),
					})
					if outQ.reason != "INVALID_REQUEST" {
						t.Errorf("Query ineligible %s: got %+v, want INVALID_REQUEST", tc.name, outQ)
					}
				}
			}

			// ExecuteTx idempotency: replays exact pagination tokens and rejects
			// changed page_size or page_token with IDEMPOTENCY_KEY_REUSED.
			idemReq := &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "page-idem-key-1",
				Steps: []*osmiav1.SqlStep{
					sqlStep("DELETE FROM shared WHERE id = 999"),
					pageStep("SELECT id FROM shared ORDER BY id", 1, ""),
				},
			}
			outIdem1, resIdem1 := cl.executeTxResponse(t, idemReq)
			if outIdem1.code != 0 || resIdem1.GetReplayed() || resIdem1.GetResults()[1].GetNextPageToken() == "" {
				t.Fatalf("idempotent first call failed: out=%+v res=%+v", outIdem1, resIdem1)
			}
			outIdem2, resIdem2 := cl.executeTxResponse(t, idemReq)
			if outIdem2.code != 0 || !resIdem2.GetReplayed() {
				t.Fatalf("idempotent replay failed: out=%+v res=%+v", outIdem2, resIdem2)
			}
			if resIdem2.GetResults()[1].GetNextPageToken() != resIdem1.GetResults()[1].GetNextPageToken() ||
				resIdem2.GetResults()[1].GetPrevPageToken() != resIdem1.GetResults()[1].GetPrevPageToken() {
				t.Errorf("replayed tokens mismatch: got (%q, %q), want (%q, %q)",
					resIdem2.GetResults()[1].GetNextPageToken(), resIdem2.GetResults()[1].GetPrevPageToken(),
					resIdem1.GetResults()[1].GetNextPageToken(), resIdem1.GetResults()[1].GetPrevPageToken())
			}
			outReuseSize, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "page-idem-key-1",
				Steps: []*osmiav1.SqlStep{
					sqlStep("DELETE FROM shared WHERE id = 999"),
					pageStep("SELECT id FROM shared ORDER BY id", 2, ""),
				},
			})
			if outReuseSize.reason != "IDEMPOTENCY_KEY_REUSED" {
				t.Errorf("idempotency changed page_size: got %+v, want IDEMPOTENCY_KEY_REUSED", outReuseSize)
			}
			outReuseTok, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "page-idem-key-1",
				Steps: []*osmiav1.SqlStep{
					sqlStep("DELETE FROM shared WHERE id = 999"),
					pageStep("SELECT id FROM shared ORDER BY id", 1, resIdem1.GetResults()[1].GetNextPageToken()),
				},
			})
			if outReuseTok.reason != "IDEMPOTENCY_KEY_REUSED" {
				t.Errorf("idempotency changed page_token: got %+v, want IDEMPOTENCY_KEY_REUSED", outReuseTok)
			}
		},
	})
}

// 64 MiB scan cutoff (including 0-matching-row cutoff), deferred select-list
// evaluation (100 / v), and prev_page_token reversal memory accounting.
func TestPaginationScanCutoffDeferredEvalAndPrevMemory(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE divt (id INT64, v INT64, tag STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE bigt (id INT64, keep BOOL, pad STRING, PRIMARY KEY (id))"),
			)

			// 1. Deferred select-list evaluation: row id=3 has v=0.
			cl.batch(t, sqlStep("INSERT INTO divt (id, v, tag) VALUES (1,10,'r1'), (2,20,'r2'), (3,0,'r3'), (4,40,'r4'), (5,50,'r5')"))
			for _, sql := range []string{
				"SELECT id, 100 / v FROM divt ORDER BY id",
				"SELECT id, 100 / v FROM divt ORDER BY tag",
			} {
				// Page 1 (ids 1, 2) must succeed.
				out1, r1 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 2})
				if out1.code != 0 || !slices.Equal(rowInt64s(r1.GetRows(), 0), []int64{1, 2}) {
					t.Fatalf("%s page 1 failed: out=%+v", sql, out1)
				}
				// Page 2 (includes id=3 with v=0) must fail with DIVISION_BY_ZERO.
				out2, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 2, PageToken: r1.GetNextPageToken()})
				if out2.reason != "DIVISION_BY_ZERO" {
					t.Errorf("%s page 2 = %+v, want DIVISION_BY_ZERO", sql, out2)
				}
				// Backward from end (ids 4, 5 only) via descending query or skipping id=3:
				// Query starting from id > 3 succeeds forward & backward without hitting id=3.
				sqlDesc := sql + " DESC"
				outD1, rD1 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sqlDesc, PageSize: 2})
				if outD1.code != 0 || !slices.Equal(rowInt64s(rD1.GetRows(), 0), []int64{5, 4}) {
					t.Fatalf("%s page 1 failed: out=%+v", sqlDesc, outD1)
				}
			}

			// 2. 64 MiB scan cutoff including 0-matching-row cutoff.
			// Insert 5 rows of 18 MiB each (total 90 MiB > 64 MiB); only id=5 has keep=TRUE.
			chunk18SQL := "INSERT INTO bigt (id, keep, pad) VALUES ($p1, $p2, (" + sqlRepeatQuery('z', 18<<20) + "))"
			for i := int64(1); i <= 5; i++ {
				cl.batch(t, sqlStep(chunk18SQL, int64Value(i), boolValue(i == 5)))
			}
			// Request page_size=10 with WHERE keep=TRUE: rows 1..3 = 54 MiB, row 4 pushes > 64 MiB ->
			// cuts off with 0 matching rows and non-empty next_page_token; continuing returns id=5!
			outC1, rC1 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "SELECT id FROM bigt WHERE keep = TRUE ORDER BY id", PageSize: 10})
			if outC1.code != 0 {
				t.Fatalf("0-row cutoff page 1 failed: %+v", outC1)
			}
			if len(rC1.GetRows()) != 0 || rC1.GetNextPageToken() == "" {
				t.Fatalf("0-row cutoff page 1: rows=%d next=%q, want 0 rows and non-empty next_page_token", len(rC1.GetRows()), rC1.GetNextPageToken())
			}
			var foundIDs []int64
			for tok := rC1.GetNextPageToken(); tok != ""; {
				outCN, rCN := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "SELECT id FROM bigt WHERE keep = TRUE ORDER BY id", PageSize: 10, PageToken: tok})
				if outCN.code != 0 {
					t.Fatalf("cutoff continuation failed: %+v", outCN)
				}
				foundIDs = append(foundIDs, rowInt64s(rCN.GetRows(), 0)...)
				tok = rCN.GetNextPageToken()
			}
			if !slices.Equal(foundIDs, []int64{5}) {
				t.Errorf("after 0-row cutoff continuation got %v, want [5]", foundIDs)
			}

			// 3. prev_page_token reversal memory accounting:
			// 6 rows x 7 MiB = 42 MiB scanned (< 64 MiB scan cutoff), SELECT id, pad || pad
			// produces 14 MiB per row:
			// - Reversing 3 rows (42 MiB <= 64 MiB) succeeds in ExecuteTx (no double-count!).
			// - Reversing 5 rows (70 MiB > 64 MiB) fails with SIZE_LIMIT_EXCEEDED(statement_memory) on both Query and ExecuteTx!
			cl.execDDL(t, sqlStep("CREATE TABLE revt (id INT64, pad STRING, PRIMARY KEY (id))"))
			chunk7SQL := "INSERT INTO revt (id, pad) VALUES ($p1, (" + sqlRepeatQuery('m', 7<<20) + "))"
			for i := int64(1); i <= 6; i++ {
				cl.batch(t, sqlStep(chunk7SQL, int64Value(i)))
			}
			revSQL := "SELECT id, pad || pad FROM revt ORDER BY id"
			// Step forward to page starting at id=4 (page 1 has ids 1..3).
			outF1, rF1 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: revSQL, PageSize: 3})
			if outF1.code != 0 || rF1.GetNextPageToken() == "" {
				t.Fatalf("revt forward page 1 failed: %+v", outF1)
			}
			outF2, rF2 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: revSQL, PageSize: 1, PageToken: rF1.GetNextPageToken()})
			if outF2.code != 0 || rF2.GetPrevPageToken() == "" {
				t.Fatalf("revt forward page 2 failed: %+v", outF2)
			}
			// Prev 3 rows (42 MiB) must succeed in ExecuteTx without double-counting.
			prevOK := cl.batch(t, pageStep(revSQL, 3, rF2.GetPrevPageToken()))[0]
			if !slices.Equal(rowInt64s(prevOK.GetRows().GetRows(), 0), []int64{1, 2, 3}) {
				t.Fatalf("revt ExecuteTx prev 42 MiB = %v, want [1 2 3]", rowInt64s(prevOK.GetRows().GetRows(), 0))
			}

			// Step forward to id=6 (page of 5 ids 1..5 -> next starts at id=6).
			outF5, rF5 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: revSQL, PageSize: 5})
			if outF5.code != 0 || rF5.GetNextPageToken() == "" {
				t.Fatalf("revt forward 5 failed: %+v", outF5)
			}
			outF6, rF6 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: revSQL, PageSize: 1, PageToken: rF5.GetNextPageToken()})
			if outF6.code != 0 || rF6.GetPrevPageToken() == "" {
				t.Fatalf("revt forward page at id=6 failed: %+v", outF6)
			}
			// Prev 5 rows (70 MiB > 64 MiB) must fail with SIZE_LIMIT_EXCEEDED(limit=statement_memory) on Query & ExecuteTx.
			outPrevQ, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: revSQL, PageSize: 5, PageToken: rF6.GetPrevPageToken()})
			if outPrevQ.reason != "SIZE_LIMIT_EXCEEDED" || outPrevQ.metadata["limit"] != "statement_memory" {
				t.Errorf("Query prev 70 MiB = %+v, want SIZE_LIMIT_EXCEEDED(limit=statement_memory)", outPrevQ)
			}
			outPrevTx, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{pageStep(revSQL, 5, rF6.GetPrevPageToken())},
			})
			if outPrevTx.reason != "SIZE_LIMIT_EXCEEDED" || outPrevTx.metadata["limit"] != "statement_memory" {
				t.Errorf("ExecuteTx prev 70 MiB = %+v, want SIZE_LIMIT_EXCEEDED(limit=statement_memory)", outPrevTx)
			}
		},
	})
}

// Page-scoped OCC read bounds: concurrent writes outside the touched page
// range commit cleanly without false conflicts, while writes inside the
// touched range produce TX_CONFLICT whose metadata matches EXPLAIN. Multi-page
// interactive transactions share one snapshot and union their per-page ranges.
func TestPaginationPageScopedOCCConflicts(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE occ (id INT64, k INT64, v INT64, PRIMARY KEY (id), INDEX (k))"),
			sqlStep("CREATE TABLE occlog (id INT64, PRIMARY KEY (id))"),
		)
		var vals []string
		for i := 1; i <= 10; i++ {
			vals = append(vals, fmt.Sprintf("(%d, %d, 0)", i, i*10))
		}
		cl.batch(t, sqlStep("INSERT INTO occ (id, k, v) VALUES "+strings.Join(vals, ", ")))

		// 1. Write OUTSIDE page 1's touched range ([id=1..3] including 1-entry lookahead)
		// must NOT cause a conflict.
		txNoConflict := cl.begin(t, &osmiav1.BeginTx{})
		p1 := txNoConflict.run(t, pageStep("SELECT id, v FROM occ ORDER BY id", 2, ""))
		if !slices.Equal(rowInt64s(p1.GetRows().GetRows(), 0), []int64{1, 2}) {
			t.Fatalf("page 1 = %v, want [1 2]", rowInt64s(p1.GetRows().GetRows(), 0))
		}
		txNoConflict.run(t, sqlStep("INSERT INTO occlog (id) VALUES (1)"))
		// Concurrent commit updates id=9 (well outside page 1's range [1, 3]).
		cl.batch(t, sqlStep("UPDATE occ SET v = 99 WHERE id = 9"))
		if out := txNoConflict.commit(t); out.code != 0 {
			t.Fatalf("commit after write outside page range failed (false conflict): %+v", out)
		}

		// 2. Write INSIDE page 1's touched range MUST conflict with EXPLAIN-matching metadata.
		txConflictPK := cl.begin(t, &osmiav1.BeginTx{})
		txConflictPK.run(t, pageStep("SELECT id, v FROM occ ORDER BY id", 2, ""))
		txConflictPK.run(t, sqlStep("INSERT INTO occlog (id) VALUES (2)"))
		cl.batch(t, sqlStep("UPDATE occ SET v = 11 WHERE id = 2"))
		wantError(t, "paginated PK conflict", txConflictPK.commit(t), connect.CodeAborted, "TX_CONFLICT",
			readMetadata("public.occ", "PRIMARY_KEY", "", "", "occ"))

		// 3. Secondary index paginated read: outside write commits cleanly; inside write conflicts
		// with INDEX metadata matching EXPLAIN.
		txIdxOK := cl.begin(t, &osmiav1.BeginTx{})
		txIdxOK.run(t, pageStep("SELECT id, k FROM occ WHERE k >= 10 ORDER BY k", 2, ""))
		txIdxOK.run(t, sqlStep("INSERT INTO occlog (id) VALUES (3)"))
		cl.batch(t, sqlStep("UPDATE occ SET k = 95 WHERE id = 9"))
		if out := txIdxOK.commit(t); out.code != 0 {
			t.Fatalf("index page commit after outside write failed: %+v", out)
		}

		txIdxConflict := cl.begin(t, &osmiav1.BeginTx{})
		txIdxConflict.run(t, pageStep("SELECT id, k FROM occ WHERE k >= 10 ORDER BY k", 2, ""))
		txIdxConflict.run(t, sqlStep("INSERT INTO occlog (id) VALUES (4)"))
		cl.batch(t, sqlStep("UPDATE occ SET k = 15 WHERE id = 1"))
		wantError(t, "paginated INDEX conflict", txIdxConflict.commit(t), connect.CodeAborted, "TX_CONFLICT",
			readMetadata("public.occ", "INDEX", "k", "k", "occ"))

		// 4. Multi-page interactive transaction shares one snapshot and unions per-page read ranges.
		txMulti := cl.begin(t, &osmiav1.BeginTx{})
		mp1 := txMulti.run(t, pageStep("SELECT id, v FROM occ ORDER BY id", 2, ""))
		// Concurrent tx updates id=4 (in page 2) after txMulti's snapshot.
		cl.batch(t, sqlStep("UPDATE occ SET v = 444 WHERE id = 4"))
		mp2 := txMulti.run(t, pageStep("SELECT id, v FROM occ ORDER BY id", 2, mp1.GetNextPageToken()))
		// Snapshot isolation: txMulti must still see v=0 for id=4, not 444.
		if gotV := mp2.GetRows().GetRows()[1].GetValues()[1].GetInt64Value(); gotV != 0 {
			t.Errorf("interactive multi-page saw v=%d for id=4, want snapshot value 0", gotV)
		}
		txMulti.run(t, sqlStep("INSERT INTO occlog (id) VALUES (5)"))
		// Commit must conflict because page 2's read range was unioned into txMulti.
		wantError(t, "interactive multi-page unioned conflict", txMulti.commit(t), connect.CodeAborted, "TX_CONFLICT",
			readMetadata("public.occ", "PRIMARY_KEY", "", "", "occ"))

		// 5. Concurrent TRUNCATE TABLE conflicts with paginated interactive tx that writes.
		txTrunc := cl.begin(t, &osmiav1.BeginTx{})
		txTrunc.run(t, pageStep("SELECT id FROM occ ORDER BY id", 2, ""))
		txTrunc.run(t, sqlStep("INSERT INTO occlog (id) VALUES (6)"))
		cl.batch(t, sqlStep("TRUNCATE TABLE occ"))
		wantError(t, "paginated TRUNCATE conflict", txTrunc.commit(t), connect.CodeAborted, "TX_CONFLICT",
			readMetadata("public.occ", "PRIMARY_KEY", "", "", "occ"))
	}))
}

// Key-order paginated multi-index bitmap reads enforce the 64 MiB per-page
// scan cutoff, returning a short (or 0-row) page with next_page_token /
// prev_page_token and resuming seamlessly in both forward and backward
// directions across Query and ExecuteTx.
func TestPaginationBitmapMultiIndexScanCutoff(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(
				"CREATE TABLE bmcut (id INT64, a INT64, b INT64, ord INT64, keep BOOL, pad STRING, PRIMARY KEY (id), INDEX (a), INDEX (b), INDEX (ord))",
			))
			chunk18SQL := "INSERT INTO bmcut (id, a, b, ord, keep, pad) VALUES ($p1, 1, 2, $p2, $p3, (" + sqlRepeatQuery('z', 18<<20) + "))"
			for i := int64(1); i <= 5; i++ {
				keep := i == 1 || i == 5
				cl.batch(t, sqlStep(
					chunk18SQL,
					int64Value(i), int64Value(i*10), boolValue(keep),
				))
			}
			// Add a small distractor row outside WHERE a = 1 AND b = 2.
			cl.batch(t, sqlStep("INSERT INTO bmcut (id, a, b, ord, keep, pad) VALUES (6, 9, 9, 5, TRUE, 'small')"))

			const sql = "SELECT id FROM bmcut WHERE a = 1 AND b = 2 AND keep = TRUE ORDER BY ord ASC"
			cl.checkBoth(t, "EXPLAIN "+sql, nil, explainColumns, []*osmiav1.Row{
				keyRead("bmcut", "INDEX", "a", "a"),
				keyRead("bmcut", "INDEX", "b", "b"),
				withScope(keyRead("bmcut", "INDEX", "ord"), "ADAPTIVE"),
			}, true)

			// 1. Short-page cutoff (rows 1..4 = 72 MiB > 64 MiB): page 1 returns
			// [1] with non-empty next_page_token; resuming forward collects [1, 5];
			// walking backward from the final prev_page_token collects [1, 5].
			out1, p1 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 10})
			if out1.code != 0 {
				t.Fatalf("short-page cutoff page 1 failed: %+v", out1)
			}
			if got := rowInt64s(p1.GetRows(), 0); !slices.Equal(got, []int64{1}) || p1.GetNextPageToken() == "" || p1.GetPrevPageToken() != "" {
				t.Fatalf("short-page cutoff page 1: rows=%v next=%q prev=%q, want [1] with next!='' and prev==''",
					got, p1.GetNextPageToken(), p1.GetPrevPageToken())
			}
			fwd := slices.Clone(rowInt64s(p1.GetRows(), 0))
			var lastPrev string
			var lastPage []int64
			for tok, step := p1.GetNextPageToken(), 1; tok != ""; step++ {
				outN, pN := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 10, PageToken: tok})
				if outN.code != 0 {
					t.Fatalf("forward continuation %d failed: %+v", step, outN)
				}
				ids := rowInt64s(pN.GetRows(), 0)
				fwd = append(fwd, ids...)
				lastPrev = pN.GetPrevPageToken()
				lastPage = ids
				tok = pN.GetNextPageToken()
				if step > 10 {
					t.Fatalf("forward continuation loop did not terminate")
				}
			}
			if !slices.Equal(fwd, []int64{1, 5}) {
				t.Errorf("forward walk across bitmap scan cutoff = %v, want [1 5]", fwd)
			}
			if lastPrev == "" {
				t.Fatalf("final page returned empty prev_page_token")
			}

			// Walk backward across the same 64 MiB gap.
			revPages := [][]int64{lastPage}
			for tok, step := lastPrev, 0; tok != ""; step++ {
				outB, pB := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 10, PageToken: tok})
				if outB.code != 0 {
					t.Fatalf("backward continuation %d failed: %+v", step, outB)
				}
				revPages = append(revPages, rowInt64s(pB.GetRows(), 0))
				tok = pB.GetPrevPageToken()
				if step > 10 {
					t.Fatalf("backward continuation loop did not terminate")
				}
			}
			var bwd []int64
			for i := len(revPages) - 1; i >= 0; i-- {
				bwd = append(bwd, revPages[i]...)
			}
			if !slices.Equal(bwd, []int64{1, 5}) {
				t.Errorf("backward walk across bitmap scan cutoff = %v, want [1 5]", bwd)
			}

			// Also verify ExecuteTx short-page cutoff and resume.
			txP1 := cl.batch(t, pageStep(sql, 10, ""))[0]
			if got := rowInt64s(txP1.GetRows().GetRows(), 0); !slices.Equal(got, []int64{1}) || txP1.GetNextPageToken() == "" {
				t.Fatalf("ExecuteTx short-page cutoff page 1: rows=%v next=%q, want [1] with non-empty next", got, txP1.GetNextPageToken())
			}
			var txAll []int64
			txAll = append(txAll, rowInt64s(txP1.GetRows().GetRows(), 0)...)
			for tok, step := txP1.GetNextPageToken(), 1; tok != ""; step++ {
				txPN := cl.batch(t, pageStep(sql, 10, tok))[0]
				txAll = append(txAll, rowInt64s(txPN.GetRows().GetRows(), 0)...)
				tok = txPN.GetNextPageToken()
				if step > 10 {
					t.Fatalf("ExecuteTx continuation loop did not terminate")
				}
			}
			if !slices.Equal(txAll, []int64{1, 5}) {
				t.Errorf("ExecuteTx walk across bitmap scan cutoff = %v, want [1 5]", txAll)
			}

			// 2. 0-matching-row cutoff: set id=1 keep=FALSE so rows 1..4 all fail
			// residual WHERE and push past 64 MiB with 0 emitted rows.
			cl.batch(t, sqlStep("UPDATE bmcut SET keep = FALSE WHERE id = 1"))
			outZ1, pZ1 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 10})
			if outZ1.code != 0 {
				t.Fatalf("0-row bitmap cutoff page 1 failed: %+v", outZ1)
			}
			if len(pZ1.GetRows()) != 0 || pZ1.GetNextPageToken() == "" {
				t.Fatalf("0-row bitmap cutoff page 1: rows=%d next=%q, want 0 rows and non-empty next_page_token", len(pZ1.GetRows()), pZ1.GetNextPageToken())
			}
			var zAll []int64
			for tok, step := pZ1.GetNextPageToken(), 1; tok != ""; step++ {
				outZN, pZN := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 10, PageToken: tok})
				if outZN.code != 0 {
					t.Fatalf("0-row bitmap cutoff continuation %d failed: %+v", step, outZN)
				}
				zAll = append(zAll, rowInt64s(pZN.GetRows(), 0)...)
				tok = pZN.GetNextPageToken()
				if step > 10 {
					t.Fatalf("0-row bitmap cutoff continuation did not terminate")
				}
			}
			if !slices.Equal(zAll, []int64{5}) {
				t.Errorf("after 0-row bitmap cutoff continuation = %v, want [5]", zAll)
			}
		},
	})
}

// pageThrough reads every page of the query req forward from the first page,
// and then backward from the prev_page_token of the last page. It returns
// the rows of the forward pages, the rows of the backward pages in the order
// of the result, the token of the second page, and the rows of the last
// page.
func pageThrough(t *testing.T, cl *client, req *osmiav1.QueryRequest) (forward, backward []int64, second string, last int) {
	t.Helper()
	req = &osmiav1.QueryRequest{Sql: req.GetSql(), Params: req.GetParams(), PageSize: req.GetPageSize()}
	var prev string
	for i := 0; ; i++ {
		out, res := queryPage(t, cl, req)
		if out.code != 0 {
			t.Fatalf("Query of %s with %v and page_token %q = %+v", req.GetSql(), req.GetParams(), req.GetPageToken(), out)
		}
		rows := rowInt64s(res.GetRows(), 0)
		forward = append(forward, rows...)
		last, prev = len(rows), res.GetPrevPageToken()
		if i == 0 {
			second = res.GetNextPageToken()
		}
		if res.GetNextPageToken() == "" {
			break
		}
		req.PageToken = res.GetNextPageToken()
	}
	for req.PageToken = prev; req.PageToken != ""; {
		out, res := queryPage(t, cl, req)
		if out.code != 0 {
			t.Fatalf("Query of %s with %v and prev page_token = %+v", req.GetSql(), req.GetParams(), out)
		}
		backward = append(rowInt64s(res.GetRows(), 0), backward...)
		req.PageToken = res.GetPrevPageToken()
	}
	return forward, backward, second, last
}

// Each branch of ORDER BY SWITCH pages through the rows in its own order,
// with the primary key after it in the direction of its last item, forward
// and backward, whether the branch reads in the order of a key or sorts the
// rows. A page_token of one branch, or of an omitted parameter, does not
// continue another branch, or the same branch named by its label: the
// request fails with INVALID_VALUE.
func TestPaginationFollowsTheBranchOfOrderBySwitch(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("one batch writes the rows, and the test pages by Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createRanked))
			cl.batch(t, sqlStep(insertRanked))
			tokens := map[string]string{}
			for _, label := range []string{"newest", "oldest", "score", "name", ""} {
				want := rankedOrder[label]
				if label == "" {
					want = rankedOrder["newest"]
				}
				for _, size := range []uint32{1, 2, 4} {
					forward, backward, second, last := pageThrough(t, cl, &osmiav1.QueryRequest{Sql: switchRanked, Params: sortParams(label), PageSize: size})
					if !slices.Equal(forward, want) {
						t.Errorf("the pages of $sort %q of size %d forward = %v, want %v", label, size, forward, want)
					}
					if wantBack := want[:len(want)-last]; !slices.Equal(backward, wantBack) {
						t.Errorf("the pages of $sort %q of size %d backward = %v, want %v", label, size, backward, wantBack)
					}
					if size == 2 {
						tokens[label] = second
					}
				}
			}
			for _, tc := range []struct{ from, to string }{
				{"score", "name"},
				{"name", "score"},
				{"", "newest"},
				{"newest", ""},
			} {
				out, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: switchRanked, Params: sortParams(tc.to), PageSize: 2, PageToken: tokens[tc.from]})
				if out.code != connect.CodeInvalidArgument || out.reason != "INVALID_VALUE" {
					t.Errorf("the page_token of $sort %q with $sort %q = %+v, want INVALID_VALUE", tc.from, tc.to, out)
				}
			}
		},
	})
}

// A paginated SELECT whose ORDER BY begins with the columns of a UNIQUE
// constraint reads in the order of the constraint when no row that it reads
// can hold NULL in them: a column that is not Nullable, or one that a term
// of the top-level AND outside OPTIONAL keeps from NULL. A condition inside
// OPTIONAL does not count: a run that omits it reads every row, and the
// pages give the rows whose value is NULL too, after the others in ASC.
// Forward and back, the pages give the rows in the order of ORDER BY, and
// EXPLAIN shows the read of the constraint with key_ordered = TRUE, or a
// heap page.
func TestPaginationInTheOrderOfAUniqueConstraint(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test writes its rows in one batch, and reads pages by Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE codes (id INT64, v INT64, code INT64, alt Nullable(INT64), label STRING, PRIMARY KEY (id), INDEX (v), CONSTRAINT code_key UNIQUE (code), CONSTRAINT alt_key UNIQUE (alt))"))
			cl.batch(t, sqlStep("INSERT INTO codes (id, v, code, alt, label) VALUES "+
				"(1, 1, 50, 7, 'a'), (2, 1, 40, NULL, 'b'), (3, 0, 30, 5, 'c'), (4, 1, 20, 9, 'd'), "+
				"(5, 1, 10, NULL, 'e'), (6, 1, 60, 1, 'f'), (7, 1, 70, 3, 'g')"))
			for _, tc := range []struct {
				sql     string
				params  map[string]*osmiav1.Value
				want    []string
				ordered bool
			}{
				{"SELECT label FROM codes WHERE v > 0 ORDER BY code", nil, []string{"e", "d", "b", "a", "f", "g"}, true},
				{"SELECT label FROM codes WHERE v > 0 ORDER BY code DESC", nil, []string{"g", "f", "a", "b", "d", "e"}, true},
				{"SELECT label FROM codes WHERE v > 0 AND alt IS NOT NULL ORDER BY alt", nil, []string{"f", "g", "a", "d"}, true},
				{"SELECT label FROM codes WHERE v > 0 ORDER BY alt", nil, []string{"f", "g", "a", "d", "b", "e"}, false},
				{"SELECT label FROM codes WHERE v > 0 AND OPTIONAL (alt >= $p1) ORDER BY alt", nil, []string{"f", "g", "a", "d", "b", "e"}, false},
				{"SELECT label FROM codes WHERE v > 0 AND OPTIONAL (alt >= $p1) ORDER BY alt", paramsOf(int64Value(2)), []string{"g", "a", "d"}, false},
			} {
				var got []string
				var last []string
				tok, prev := "", ""
				for page := 0; ; page++ {
					out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: tc.sql, Params: tc.params, PageSize: 2, PageToken: tok})
					if out.code != 0 {
						t.Fatalf("%s page %d = %+v", tc.sql, page, out)
					}
					last = rowStrings(res.GetRows(), 0)
					got, prev = append(got, last...), res.GetPrevPageToken()
					if tok = res.GetNextPageToken(); tok == "" {
						break
					}
				}
				if !slices.Equal(got, tc.want) {
					t.Errorf("%s gives %v in pages, want %v", tc.sql, got, tc.want)
				}
				back := slices.Clone(last)
				for prev != "" {
					out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: tc.sql, Params: tc.params, PageSize: 2, PageToken: prev})
					if out.code != 0 {
						t.Fatalf("%s back = %+v", tc.sql, out)
					}
					back, prev = append(rowStrings(res.GetRows(), 0), back...), res.GetPrevPageToken()
				}
				if !slices.Equal(back, tc.want) {
					t.Errorf("%s gives %v back from its last page, want %v", tc.sql, back, tc.want)
				}
				out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "EXPLAIN " + tc.sql, Params: tc.params, PageSize: 1})
				if out.code != 0 {
					t.Fatalf("EXPLAIN %s = %+v", tc.sql, out)
				}
				var top []*osmiav1.Value
				for _, row := range res.GetRows() {
					if vs := row.GetValues(); !isNull(vs[10]) {
						top = vs
					}
				}
				switch {
				case top == nil:
					t.Errorf("EXPLAIN %s shows no top read", tc.sql)
				case top[10].GetBoolValue() != tc.ordered:
					t.Errorf("EXPLAIN %s shows key_ordered = %v, want %v", tc.sql, top[10].GetBoolValue(), tc.ordered)
				case tc.ordered && top[3].GetStringValue() != "UNIQUE":
					t.Errorf("EXPLAIN %s shows the top read of the key type %s, want UNIQUE", tc.sql, top[3].GetStringValue())
				}
			}
		},
	})
}

// An ORDER BY has at most 64 items, in a SELECT, in a branch of ORDER BY
// SWITCH, and in an UPDATE or a DELETE: one more is INVALID_VALUE. The
// ORDER BY key of each row of a paginated SELECT that WHERE keeps is at
// most 64 KiB, counted as the sizes of its values in working memory, with
// the primary key that completes the order: a column and an expression
// count their whole value, and one byte more is SIZE_LIMIT_EXCEEDED with
// limit page_order_key. A row that WHERE excludes fails no page by the size
// of its key.
func TestPaginationBoundsTheItemsOfOrderByAndTheOrderKeyOfARow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("one batch writes each row, and the test reads by Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE okt (id INT64, s STRING, PRIMARY KEY (id))"))
			// The key of ORDER BY s is s and id: 64 + len(s) + 64 bytes.
			const atLimit = 64<<10 - 64 - 64
			cl.batch(t, sqlStep("INSERT INTO okt (id, s) VALUES (1, $p1), (2, $p2), (3, 'b')", stringValue(strings.Repeat("a", atLimit)), stringValue(strings.Repeat("c", atLimit+1))))

			items := func(n int) string {
				out := make([]string, n)
				for i := range out {
					out[i] = []string{"s", "id DESC"}[i%2]
				}
				return strings.Join(out, ", ")
			}
			for _, n := range []int{64, 65} {
				want := ""
				if n > 64 {
					want = "INVALID_VALUE"
				}
				for _, req := range []*osmiav1.QueryRequest{
					{Sql: "SELECT id FROM okt WHERE id = 3 ORDER BY " + items(n), PageSize: 2},
					{Sql: "SELECT id FROM okt WHERE id = 3 ORDER BY SWITCH $p1 WHEN 'a' THEN id WHEN 'b' THEN " + items(n) + " END", Params: paramsOf(stringValue("b")), PageSize: 2},
				} {
					if out, _ := queryPage(t, cl, req); out.reason != want {
						t.Errorf("%d items of ORDER BY in %.70s = %+v, want %q", n, req.GetSql(), out, want)
					}
				}
				for _, sql := range []string{
					"UPDATE okt SET s = 'b' WHERE id = 3 ORDER BY " + items(n) + " LIMIT 1",
					"DELETE FROM okt WHERE id = 4 ORDER BY " + items(n) + " LIMIT 1",
				} {
					if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(sql)}}); out.reason != want {
						t.Errorf("%d items of ORDER BY in %.70s = %+v, want %q", n, sql, out, want)
					}
				}
			}

			for _, tc := range []struct {
				sql  string
				id   int64
				want string
			}{
				{"SELECT id FROM okt WHERE id = $p1 ORDER BY s", 1, ""},
				{"SELECT id FROM okt WHERE id = $p1 ORDER BY s", 2, "page_order_key"},
				{"SELECT id FROM okt WHERE id = $p1 ORDER BY substring(s, 2) || 'z'", 1, ""},
				{"SELECT id FROM okt WHERE id = $p1 ORDER BY s || 'z'", 1, "page_order_key"},
				{"SELECT id FROM okt WHERE s = 'b' OR id = $p1 ORDER BY s", 3, ""},
			} {
				out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: tc.sql, Params: paramsOf(int64Value(tc.id)), PageSize: 2})
				switch {
				case tc.want == "" && (out.code != 0 || len(res.GetRows()) != 1):
					t.Errorf("%s with $p1 = %d = %+v and %d rows, want one row", tc.sql, tc.id, out, len(res.GetRows()))
				case tc.want != "" && (out.reason != "SIZE_LIMIT_EXCEEDED" || out.metadata["limit"] != tc.want):
					t.Errorf("%s with $p1 = %d = %+v, want SIZE_LIMIT_EXCEEDED with limit %s", tc.sql, tc.id, out, tc.want)
				}
			}
		},
	})
}
