package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func verifyPagedIn(t *testing.T, cl *client, ten, sql, ref string, pageSize uint32) {
	t.Helper()
	var tk *osmiav1.TenantKey
	if ten != "" {
		tk = tenantKey(ten)
	}
	rc, wantRes := cl.query(t, &osmiav1.QueryRequest{Tenant: tk, Sql: ref})
	if rc.code != 0 {
		t.Fatalf("ref query %q (tenant=%q) failed: %v", ref, ten, rc)
	}
	wantIDs := rowInt64s(wantRes.GetRows(), 0)

	// Unpaginated check: unpaginated ORDER BY promises sort key order, not PK
	// tie-breaking, so verify the exact set of returned IDs here while forward
	// and backward pagination below verify the full tie-broken order.
	uc, unpagedRes := cl.query(t, &osmiav1.QueryRequest{Tenant: tk, Sql: sql})
	if uc.code != 0 {
		t.Fatalf("unpaginated %q (tenant=%q) failed: %v", sql, ten, uc)
	}
	gotUnpaged := slices.Clone(rowInt64s(unpagedRes.GetRows(), 0))
	wantSorted := slices.Clone(wantIDs)
	slices.Sort(gotUnpaged)
	slices.Sort(wantSorted)
	if !slices.Equal(gotUnpaged, wantSorted) {
		t.Errorf("unpaginated %q (tenant=%q) sorted ids = %v, want %v", sql, ten, gotUnpaged, wantSorted)
	}

	var fwdIDs []int64
	var tok, lastPrev string
	var lastPage []int64
	for page := 0; ; page++ {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Tenant: tk, Sql: sql, PageSize: pageSize, PageToken: tok})
		if out.code != 0 {
			t.Fatalf("forward %q (tenant=%q) page %d failed: %v", sql, ten, page, out)
		}
		ids := rowInt64s(res.GetRows(), 0)
		fwdIDs = append(fwdIDs, ids...)
		lastPrev = res.GetPrevPageToken()
		lastPage = ids
		if res.GetNextPageToken() == "" {
			break
		}
		tok = res.GetNextPageToken()
	}
	if !slices.Equal(fwdIDs, wantIDs) {
		t.Errorf("forward pagination (size=%d, tenant=%q) %q = %v, want %v", pageSize, ten, sql, fwdIDs, wantIDs)
	}

	revPages := [][]int64{lastPage}
	for tok = lastPrev; tok != ""; {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Tenant: tk, Sql: sql, PageSize: pageSize, PageToken: tok})
		if out.code != 0 {
			t.Fatalf("backward %q (tenant=%q) failed: %v", sql, ten, out)
		}
		revPages = append(revPages, rowInt64s(res.GetRows(), 0))
		tok = res.GetPrevPageToken()
	}
	var bwdIDs []int64
	for i := len(revPages) - 1; i >= 0; i-- {
		bwdIDs = append(bwdIDs, revPages[i]...)
	}
	if !slices.Equal(bwdIDs, wantIDs) {
		t.Errorf("backward pagination (size=%d, tenant=%q) %q = %v, want %v", pageSize, ten, sql, bwdIDs, wantIDs)
	}
}

// TestReadScopeOrderSemiJoinsAndLinks verifies IN, has, IS NOT DISTINCT FROM,
// and OR with ORDER BY (unpaginated and paginated forward/backward across
// ASC/DESC/NULLS FIRST/NULLS LAST on shared and TENANT KEY tables), semi-join
// with ORDER BY, two semi-joins, switching vs non-switching links, and
// ORDER BY x, z while reusing a single seeded server per combination.
func TestReadScopeOrderSemiJoinsAndLinks(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it seeds tables in batches and checks Query, pagination, and EXPLAIN"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE TABLE rso_p (id INT64, grp INT64, PRIMARY KEY (id), INDEX (grp))"),
				sqlStep("CREATE TABLE rso_p_plain (id INT64, grp INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE rso_in1 (id INT64, k INT64, tag INT64, PRIMARY KEY (id), INDEX (k), INDEX (tag))"),
				sqlStep("CREATE TABLE rso_in2 (id INT64, k INT64, tag INT64, PRIMARY KEY (id), INDEX (k), INDEX (tag))"),
				sqlStep("CREATE TABLE rso_t (id INT64, x Nullable(INT64), z INT64, pid INT64, PRIMARY KEY (id), INDEX (x), INDEX (z), INDEX (pid), LINK p (pid) TO rso_p ENFORCED)"),
				sqlStep("CREATE TABLE rso_t_plain (id INT64, x Nullable(INT64), z INT64, pid INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE rso_tt (tn tk_string, id INT64, x Nullable(INT64), z INT64, PRIMARY KEY (id), INDEX (x), INDEX (z)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE rso_tt_plain (tn tk_string, id INT64, x Nullable(INT64), z INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			)
			var pRows, tRows, ttARows, ttBRows []string
			for i := 1; i <= 20; i++ {
				pRows = append(pRows, fmt.Sprintf("(%d, %d)", i, i%3))
			}
			for i := 1; i <= 24; i++ {
				xVal := "NULL"
				if i%4 != 0 {
					xVal = fmt.Sprintf("%d", (i%5)*10)
				}
				zVal := (24 - i) % 6
				pid := (i % 20) + 1
				tRows = append(tRows, fmt.Sprintf("(%d, %s, %d, %d)", i, xVal, zVal, pid))
				ttARows = append(ttARows, fmt.Sprintf("(%d, %s, %d)", i, xVal, zVal))
				ttBRows = append(ttBRows, fmt.Sprintf("(%d, %d, %d)", 100+i, (i%3)*10, i%4))
			}
			cl.batch(t,
				sqlStep("INSERT INTO rso_p (id, grp) VALUES "+strings.Join(pRows, ", ")),
				sqlStep("INSERT INTO rso_p_plain (id, grp) VALUES "+strings.Join(pRows, ", ")),
				sqlStep("INSERT INTO rso_in1 (id, k, tag) VALUES (1, 10, 1), (2, 20, 1), (3, 40, 2)"),
				sqlStep("INSERT INTO rso_in2 (id, k, tag) VALUES (1, 20, 1), (2, 30, 1), (3, 40, 2)"),
				sqlStep("INSERT INTO rso_t (id, x, z, pid) VALUES "+strings.Join(tRows, ", ")),
				sqlStep("INSERT INTO rso_t_plain (id, x, z, pid) VALUES "+strings.Join(tRows, ", ")),
			)
			cl.batchIn(t, "ta",
				sqlStep("INSERT INTO rso_tt (id, x, z) VALUES "+strings.Join(ttARows, ", ")),
				sqlStep("INSERT INTO rso_tt_plain (id, x, z) VALUES "+strings.Join(ttARows, ", ")),
			)
			cl.batchIn(t, "tb",
				sqlStep("INSERT INTO rso_tt (id, x, z) VALUES "+strings.Join(ttBRows, ", ")),
				sqlStep("INSERT INTO rso_tt_plain (id, x, z) VALUES "+strings.Join(ttBRows, ", ")),
			)

			// 1. IN, has, IS NOT DISTINCT FROM, and OR with ORDER BY (ASC/DESC, NULLS FIRST/LAST)
			//    on both shared and TENANT KEY tables.
			preds := []string{
				"x IN (10, 30)",
				"has(ARRAY[10, 40], x)",
				"x IS NOT DISTINCT FROM NULL",
				"x IS NOT DISTINCT FROM 20",
				"x = 10 OR x = 30",
				"x = 10 OR x IS NULL",
			}
			orders := []struct {
				dir string
				tie string
			}{
				{"x ASC NULLS FIRST", "id ASC"},
				{"x ASC NULLS LAST", "id ASC"},
				{"x DESC NULLS FIRST", "id DESC"},
				{"x DESC NULLS LAST", "id DESC"},
			}
			for _, pred := range preds {
				for _, ord := range orders {
					sql := "SELECT id FROM rso_t WHERE " + pred + " ORDER BY " + ord.dir
					ref := "SELECT id FROM rso_t_plain WHERE " + pred + " ORDER BY " + ord.dir + ", " + ord.tie
					verifyPagedIn(t, cl, "", sql, ref, 2)

					tSQL := "SELECT id FROM rso_tt WHERE " + pred + " ORDER BY " + ord.dir
					tRef := "SELECT id FROM rso_tt_plain WHERE " + pred + " ORDER BY " + ord.dir + ", " + ord.tie
					verifyPagedIn(t, cl, "ta", tSQL, tRef, 3)
				}
			}

			// 2. Semi-join with ORDER BY and two semi-joins.
			const semiOrder = "SELECT id FROM rso_t WHERE x IN (SELECT k FROM rso_in1 WHERE tag = 1) ORDER BY x ASC NULLS LAST"
			const semiOrderRef = "SELECT id FROM rso_t_plain WHERE x IN (SELECT k FROM rso_in1 WHERE tag = 1) ORDER BY x ASC NULLS LAST, id ASC"
			verifyPagedIn(t, cl, "", semiOrder, semiOrderRef, 2)

			const twoSemis = "SELECT id FROM rso_t WHERE x IN (SELECT k FROM rso_in1 WHERE tag = 1) AND x IN (SELECT k FROM rso_in2 WHERE tag = 1) ORDER BY z ASC"
			const twoSemisRef = "SELECT id FROM rso_t_plain WHERE x IN (SELECT k FROM rso_in1 WHERE tag = 1) AND x IN (SELECT k FROM rso_in2 WHERE tag = 1) ORDER BY z ASC, id ASC"
			verifyPagedIn(t, cl, "", twoSemis, twoSemisRef, 2)

			// 3. Links that switch (top-level AND with narrow vs wide local filter) and links that do not (ORDER BY p.grp).
			for _, lq := range []struct{ sql, ref string }{
				{
					"SELECT t.id FROM rso_t AS t WHERE t.x = 10 AND t.p.grp = 1 ORDER BY t.id",
					"SELECT t.id FROM rso_t_plain AS t WHERE t.x = 10 AND EXISTS (SELECT 1 FROM rso_p_plain AS p WHERE p.id = t.pid AND p.grp = 1) ORDER BY t.id",
				},
				{
					"SELECT t.id FROM rso_t AS t WHERE t.z >= 0 AND t.p.grp = 1 ORDER BY t.id",
					"SELECT t.id FROM rso_t_plain AS t WHERE t.z >= 0 AND EXISTS (SELECT 1 FROM rso_p_plain AS p WHERE p.id = t.pid AND p.grp = 1) ORDER BY t.id",
				},
				{
					"SELECT t.id FROM rso_t AS t WHERE t.p.grp = 1 ORDER BY t.p.grp ASC",
					"SELECT t.id FROM rso_t_plain AS t WHERE EXISTS (SELECT 1 FROM rso_p_plain AS p WHERE p.id = t.pid AND p.grp = 1) ORDER BY (SELECT p.grp FROM rso_p_plain AS p WHERE p.id = t.pid) ASC, t.id ASC",
				},
			} {
				verifyPagedIn(t, cl, "", lq.sql, lq.ref, 3)
			}

			// 4. ORDER BY x, z: unnarrowed FULL + CANDIDATES, IN-narrowed, and OR-mixed.
			cl.checkBoth(t, "EXPLAIN SELECT id FROM rso_t ORDER BY x, z", nil, explainColumns, []*osmiav1.Row{
				keyRead("rso_t", "INDEX", "x"),
				withScope(keyRead("rso_t", "INDEX", "z"), "CANDIDATES"),
			}, true)
			cl.checkBoth(t, "EXPLAIN SELECT id FROM rso_t WHERE x IN (10, 30) ORDER BY x, z", nil, explainColumns, []*osmiav1.Row{
				keyRead("rso_t", "INDEX", "x", "x"),
				withScope(keyRead("rso_t", "INDEX", "z"), "CANDIDATES"),
			}, true)
			verifyPagedIn(t, cl, "", "SELECT id FROM rso_t WHERE x IN (10, 30) ORDER BY x ASC, z DESC", "SELECT id FROM rso_t_plain WHERE x IN (10, 30) ORDER BY x ASC, z DESC, id DESC", 2)
			verifyPagedIn(t, cl, "", "SELECT id FROM rso_t WHERE x = 10 OR z = 2 ORDER BY x ASC NULLS LAST, z ASC", "SELECT id FROM rso_t_plain WHERE x = 10 OR z = 2 ORDER BY x ASC NULLS LAST, z ASC, id ASC", 3)
		},
	})
}
