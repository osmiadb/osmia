package queryprocessor

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestR1AuditFixesEndToEnd(t *testing.T) {
	p := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE TABLE p0 (id INT64, v INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE p0_big (id INT64, v INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE p0c (a INT64, b INT64, v INT64, PRIMARY KEY (a, b))"),
		step("CREATE TABLE p0c_big (a INT64, b INT64, v INT64, PRIMARY KEY (a, b))"),
		step("CREATE TABLE i0 (id INT64, tag INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE i0_small (id INT64, tag INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE t2b (a INT64, b INT64, PRIMARY KEY (a, b), INDEX (a), INDEX (b))"),
		step("CREATE TABLE t2f6 (a INT64, b INT64, c INT64, PRIMARY KEY (c), UNIQUE (a, b), INDEX (a))"),
		step("CREATE TABLE t2u (a INT64, b INT64, PRIMARY KEY (a, b), UNIQUE (b))"),
		step("CREATE TABLE lt1 (id INT64, c INT64, PRIMARY KEY (id), INDEX (c))"),
		step("CREATE TABLE lt2 (id INT64, c INT64, PRIMARY KEY (id), INDEX (c))"),
		step("CREATE TABLE lo (id INT64, l1_id INT64, l2_id INT64, v INT64, PRIMARY KEY (id), INDEX (l1_id), INDEX (l2_id), LINK l1 (l1_id) TO lt1 ENFORCED, LINK l2 (l2_id) TO lt2 ENFORCED)"),
		step("CREATE TABLE lt_dup (id INT64, c INT64, PRIMARY KEY (id), INDEX (c))"),
		step("CREATE TABLE lo_dup (id INT64, l1_id INT64, v INT64, PRIMARY KEY (id), INDEX (l1_id), LINK l1 (l1_id) TO lt_dup ENFORCED)"),
		step("CREATE TABLE t4b (id INT64, e STRING, n INT64, v INT64, PRIMARY KEY (id), UNIQUE (e), INDEX (n))"),
		step("CREATE TABLE plog (id INT64, PRIMARY KEY (id))"),
	)
	for start := 1; start <= 1100; start += 250 {
		end := min(start+250-1, 1100)
		var ltRows, ltDupRows, pRows, pcRows []string
		for i := start; i <= end; i++ {
			ltRows = append(ltRows, fmt.Sprintf("(%d, %d)", i, i))
			ltDupRows = append(ltDupRows, fmt.Sprintf("(%d, 1)", i))
			pRows = append(pRows, fmt.Sprintf("(%d, %d)", i, i))
			pcRows = append(pcRows, fmt.Sprintf("(1, %d, %d)", i, i))
		}
		batch(t, p,
			step("INSERT INTO lt1 (id, c) VALUES "+strings.Join(ltRows, ", ")),
			step("INSERT INTO lt_dup (id, c) VALUES "+strings.Join(ltDupRows, ", ")),
			step("INSERT INTO p0_big (id, v) VALUES "+strings.Join(pRows, ", ")),
			step("INSERT INTO p0c_big (a, b, v) VALUES "+strings.Join(pcRows, ", ")),
		)
	}
	batch(t, p,
		step("INSERT INTO p0 (id, v) VALUES (1, 1), (2, 2)"),
		step("INSERT INTO p0c (a, b, v) VALUES (1, 1, 1), (1, 2, 2)"),
		step("INSERT INTO i0_small (id, tag) VALUES (1, 1), (2, 1)"),
		step("INSERT INTO t2b (a, b) VALUES (1, 1), (1, 2), (1, 3), (1, 99), (7, 3), (7, 4)"),
		step("INSERT INTO t2f6 (a, b, c) VALUES (1, 2, 1), (2, 3, 2), (5, 6, 3)"),
		step("INSERT INTO t2u (a, b) VALUES (1, 1), (2, 2)"),
		step("INSERT INTO lt2 (id, c) VALUES (1, 1), (2, 2), (3, 3)"),
		step("INSERT INTO lo (id, l1_id, l2_id, v) VALUES (1, 1, 1, 0), (2, 2, 2, 0)"),
		step("INSERT INTO lo_dup (id, l1_id, v) VALUES (1, 1, 0), (2, 2, 0)"),
		step("INSERT INTO t4b (id, e, n, v) VALUES (1, 'e1', 10, 0), (2, 'e2', 20, 0), (3, 'e3', 30, 0)"),
	)
	var ib []string
	for i := 1; i <= 20; i++ {
		ib = append(ib, fmt.Sprintf("(%d, 1)", i))
	}
	batch(t, p, step("INSERT INTO i0 (id, tag) VALUES "+strings.Join(ib, ", ")))

	logID := int64(1)
	probeConflict := func(t *testing.T, readSQL string, pageSize uint32, writeSQL string) (map[string]string, bool) {
		t.Helper()
		id := logID
		logID++
		err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
			if _, err := tx.Execute(Step{SQL: readSQL, PageSize: pageSize}); err != nil {
				return Rollback, err
			}
			if _, err := tx.Execute(Step{SQL: fmt.Sprintf("INSERT INTO plog (id) VALUES (%d)", id)}); err != nil {
				return Rollback, err
			}
			if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{{SQL: writeSQL}}, nil, nil); err != nil {
				return Rollback, err
			}
			return Commit, nil
		})
		if err == nil {
			return nil, false
		}
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.TxConflict {
			t.Fatalf("%s vs %s: unexpected err: %v", readSQL, writeSQL, err)
		}
		return rdErrorMetadata(t, de), true
	}

	// F3: UniquePred on non-leading column must remain in rest (never dropped).
	var sink3 rdSink
	if err := p.Query(t.Context(), tenant.Key{}, "SELECT a, b FROM t2u WHERE a > 0 AND b IN (9991, 9992) ORDER BY a, b", nil, &sink3); err != nil {
		t.Fatalf("F3 query: %v", err)
	}
	if len(sink3.rows) != 0 {
		t.Fatalf("F3 query returned %d rows, want 0: %v", len(sink3.rows), sink3.rows)
	}

	// F5: EXPLAIN parity and gap probes for composite OR with PKPred and outer later column.
	for _, tc := range []struct {
		name     string
		sql      string
		wantCols []string
		gapWrite string
		hitWrite string
	}{
		{"pkpred_outer_or", "SELECT a, b FROM t2b WHERE a = 1 AND (b = 2 OR b = 3) ORDER BY a, b", []string{"a", "b"}, "INSERT INTO t2b (a, b) VALUES (1, 50)", "UPDATE t2b SET a = 1 WHERE a = 1 AND b = 2"},
		{"later_outer_or_eq", "SELECT a, b FROM t2b WHERE b = 3 AND (a = 1 OR a = 7) ORDER BY a, b", []string{"a", "b"}, "INSERT INTO t2b (a, b) VALUES (1, 4)", "INSERT INTO t2b (a, b) VALUES (7, 30)"},
		{"later_outer_or_gt", "SELECT a, b FROM t2b WHERE b = 3 AND (a = 1 OR a > 7) ORDER BY a, b", []string{"a", "b"}, "INSERT INTO t2b (a, b) VALUES (1, 5)", "INSERT INTO t2b (a, b) VALUES (8, 5)"},
	} {
		t.Run("f5_"+tc.name, func(t *testing.T) {
			es := readExplainEntries(t, p, tenant.Key{}, tc.sql, 0)
			if !slices.ContainsFunc(es, func(e explainEntry) bool {
				return e.keyType == "PRIMARY_KEY" && slices.Equal(e.rangeColumns, tc.wantCols)
			}) {
				t.Fatalf("EXPLAIN %q = %+v, want PRIMARY_KEY %v", tc.sql, es, tc.wantCols)
			}
			if m, ok := probeConflict(t, tc.sql, 0, tc.gapWrite); ok {
				t.Fatalf("gap %q conflicted on %q with meta=%v", tc.gapWrite, tc.sql, m)
			}
			if tc.name == "later_outer_or_gt" {
				if _, ok := probeConflict(t, tc.sql, 0, tc.hitWrite); !ok {
					t.Fatalf("hit %q did not conflict on %q", tc.hitWrite, tc.sql)
				}
			}
		})
	}

	// F6: (a, b) IN ((1, 2), (2, 3)) ORDER BY a narrows INDEX:a [a] RANGE.
	const f6SQL = "SELECT a, b FROM t2f6 WHERE (a, b) IN ((1, 2), (2, 3)) ORDER BY a"
	f6Entries := readExplainEntries(t, p, tenant.Key{}, f6SQL, 0)
	if !slices.ContainsFunc(f6Entries, func(e explainEntry) bool {
		return e.keyType == "INDEX" && e.keyName == "a" && slices.Equal(e.rangeColumns, []string{"a"})
	}) {
		t.Fatalf("F6 EXPLAIN missing INDEX a [a] RANGE: %+v", f6Entries)
	}
	if m, ok := probeConflict(t, f6SQL, 0, "INSERT INTO t2f6 (a, b, c) VALUES (99, 99, 99)"); ok {
		t.Fatalf("F6 gap (99, 99) conflicted with meta=%v", m)
	}
	if m, ok := probeConflict(t, f6SQL, 0, "UPDATE t2f6 SET b = 99 WHERE c = 1"); !ok || (m["keyName"] != "a" && m["keyType"] != "UNIQUE") {
		t.Fatalf("F6 hit (1, 2) conflict=(%t, %v), want INDEX a [a] or UNIQUE", ok, m)
	}

	// F7: NOT (link) and link IS NOT DISTINCT FROM emit ADAPTIVE and blame [] FallbackSource when lazy.
	for _, tc := range []struct {
		name     string
		sql      string
		writeSQL string
	}{
		{"not_link", "SELECT id FROM lo WHERE NOT (l1.c = 5)", "UPDATE lo SET v = 9 WHERE id = 1"},
		{"not_distinct_link", "SELECT id FROM lo_dup WHERE l1.c IS NOT DISTINCT FROM 1", "UPDATE lo_dup SET v = 9 WHERE id = 1"},
	} {
		t.Run("f7_"+tc.name, func(t *testing.T) {
			es := readExplainEntries(t, p, tenant.Key{}, tc.sql, 0)
			if !slices.ContainsFunc(es, func(e explainEntry) bool {
				return e.keyType == "INDEX" && e.keyName == "l1_id" && len(e.rangeColumns) == 0 && e.readScope == "ADAPTIVE"
			}) {
				t.Fatalf("EXPLAIN missing INDEX l1_id [] ADAPTIVE: %+v", es)
			}
			m, ok := probeConflict(t, tc.sql, 0, tc.writeSQL)
			if !ok || m["keyName"] != "l1_id" || m["rangeColumns"] != "" {
				t.Fatalf("conflict=(%t, %v), want keyName=l1_id rangeColumns=''", ok, m)
			}
		})
	}

	// F9: non-bitmap Range semi-joins (lazy and pulled-back, normal/paginated/unordered).
	for _, tc := range []struct {
		name     string
		sql      string
		pageSize uint32
		writeSQL string
		wantCols string
		wantHit  bool
	}{
		{"lazy_pk_id_normal", "SELECT id FROM p0 WHERE id IN (SELECT id FROM i0 WHERE tag = 1)", 0, "INSERT INTO p0 (id, v) VALUES (999, 999)", "", true},
		{"lazy_pk_id_paged", "SELECT id FROM p0 WHERE id IN (SELECT id FROM i0 WHERE tag = 1) ORDER BY id", 1, "UPDATE p0 SET v = 99 WHERE id = 2", "", true},
		{"lazy_pk_id_unordered", "SELECT v FROM p0 WHERE id IN (SELECT id FROM i0 WHERE tag = 1)", 0, "INSERT INTO p0 (id, v) VALUES (997, 997)", "", true},
		{"pull_pk_id_hit", "SELECT id FROM p0_big WHERE id IN (SELECT id FROM i0_small WHERE tag = 1)", 0, "UPDATE p0_big SET v = 99 WHERE id = 2", "id", true},
		{"pull_pk_id_gap", "SELECT id FROM p0_big WHERE id IN (SELECT id FROM i0_small WHERE tag = 1)", 0, "INSERT INTO p0_big (id, v) VALUES (99999, 99999)", "", false},
		{"lazy_pk_ab", "SELECT a, b FROM p0c WHERE a = 1 AND b IN (SELECT id FROM i0 WHERE tag = 1)", 0, "INSERT INTO p0c (a, b, v) VALUES (1, 999, 999)", "a", true},
		{"pull_pk_ab_hit", "SELECT a, b FROM p0c_big WHERE a = 1 AND b IN (SELECT id FROM i0_small WHERE tag = 1)", 0, "UPDATE p0c_big SET v = 99 WHERE a = 1 AND b = 2", "a,b", true},
		{"pull_pk_ab_gap", "SELECT a, b FROM p0c_big WHERE a = 1 AND b IN (SELECT id FROM i0_small WHERE tag = 1)", 0, "INSERT INTO p0c_big (a, b, v) VALUES (1, 99999, 99999)", "", false},
	} {
		t.Run("f9_"+tc.name, func(t *testing.T) {
			es := readExplainEntries(t, p, tenant.Key{}, tc.sql, tc.pageSize)
			if len(es) < 3 {
				t.Fatalf("EXPLAIN %q expected multi-width + inner reads, got %+v", tc.sql, es)
			}
			m, ok := probeConflict(t, tc.sql, tc.pageSize, tc.writeSQL)
			if ok != tc.wantHit {
				t.Fatalf("conflict=%t, want %t (meta=%v)", ok, tc.wantHit, m)
			}
			if tc.wantHit && m["rangeColumns"] != tc.wantCols {
				t.Fatalf("meta=%v, want rangeColumns=%q", m, tc.wantCols)
			}
		})
	}

	// F10: pulled-back 2-link, 1-link, and UNIQUE + ORDER BY RowSource attribution.
	if m, ok := probeConflict(t, "SELECT id FROM lo WHERE l1.c >= 0 AND l2.c = 1", 0, "UPDATE lo SET v = 42 WHERE id = 1"); !ok || m["keyName"] != "l2_id" || m["rangeColumns"] != "l2_id" {
		t.Fatalf("F10 two-link: ok=%t meta=%v, want l2_id [l2_id]", ok, m)
	}
	if m, ok := probeConflict(t, "SELECT id, v FROM lo WHERE l2.c = 1", 0, "UPDATE lo SET v = 43 WHERE id = 1"); !ok || m["keyName"] != "l2_id" || m["rangeColumns"] != "l2_id" {
		t.Fatalf("F10 one-link: ok=%t meta=%v, want l2_id [l2_id]", ok, m)
	}
	if m, ok := probeConflict(t, "SELECT id FROM t4b WHERE e IN ('e1', 'e2') ORDER BY n", 0, "UPDATE t4b SET v = 77 WHERE id = 1"); !ok || m["keyType"] != "UNIQUE" {
		t.Fatalf("F10 unique+order: ok=%t meta=%v, want keyType=UNIQUE", ok, m)
	}
}

func TestR2AuditFixesEndToEnd(t *testing.T) {
	p := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE TABLE k3 (a INT64, b INT64, c INT64, v INT64, PRIMARY KEY (a, b, c))"),
		step("CREATE TABLE x3 (a INT64, b INT64, c INT64, v INT64, PRIMARY KEY (a, b, c), INDEX (a), INDEX (b), INDEX (c))"),
		step("CREATE TABLE x4 (a INT64, b INT64, c INT64, d INT64, PRIMARY KEY (a, b, c, d), INDEX (a), INDEX (b), INDEX (c), INDEX (d))"),
		step("CREATE TABLE sm (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE bg (id INT64, k INT64, m INT64, PRIMARY KEY (id))"),
	)
	for s := 1; s <= 1100; s += 275 {
		var r3, r4 []string
		for i := s; i < s+275; i++ {
			r3 = append(r3, fmt.Sprintf("(1, %d, %d, 0)", i, i))
			r4 = append(r4, fmt.Sprintf("(1, %d, %d, %d)", i, i, i))
		}
		batch(t, p,
			step("INSERT INTO k3 (a, b, c, v) VALUES "+strings.Join(r3, ", ")),
			step("INSERT INTO x3 (a, b, c, v) VALUES "+strings.Join(r3, ", ")),
			step("INSERT INTO x4 (a, b, c, d) VALUES "+strings.Join(r4, ", ")),
		)
	}
	var b []string
	for i := 1; i <= 40; i++ {
		b = append(b, fmt.Sprintf("(%d, %d, 1)", i, i))
	}
	batch(t, p,
		step("INSERT INTO sm (id, k) VALUES (1, 1)"),
		step("INSERT INTO bg (id, k, m) VALUES "+strings.Join(b, ", ")),
	)

	pkWidths := func(entries []explainEntry, table string) [][]string {
		var out [][]string
		for _, e := range entries {
			if e.objectName == table && e.keyType == "PRIMARY_KEY" {
				out = append(out, e.rangeColumns)
			}
		}
		return out
	}

	for _, tc := range []struct {
		name       string
		sql        string
		table      string
		wantWidths [][]string
		wantRow    string
	}{
		{
			name:       "range_tuple_ab_eq_b_semi_c",
			sql:        "SELECT a, b, c FROM k3 WHERE (a, b) IN (SELECT id, k FROM sm) AND b = 1 AND c IN (SELECT id FROM bg WHERE m = 1)",
			table:      "public.k3",
			wantWidths: [][]string{nil, {"a", "b"}, {"a", "b", "c"}},
			wantRow:    "1,1,1",
		},
		{
			name:       "range_tuple_ab_eq_b_semi_c_ordered",
			sql:        "SELECT a, b, c FROM k3 WHERE (a, b) IN (SELECT id, k FROM sm) AND b = 1 AND c IN (SELECT id FROM bg WHERE m = 1) ORDER BY a, b, c",
			table:      "public.k3",
			wantWidths: [][]string{nil, {"a", "b"}, {"a", "b", "c"}},
			wantRow:    "1,1,1",
		},
		{
			name:       "order_semi_a_semi_b_semitup_abc",
			sql:        "SELECT a, b, c FROM x3 WHERE a IN (SELECT id FROM sm) AND b IN (SELECT id FROM sm) AND (a, b, c) IN (SELECT m, id, k FROM bg) ORDER BY a, b, c",
			table:      "public.x3",
			wantWidths: [][]string{nil, {"a"}, {"a", "b"}, {"a", "b", "c"}},
			wantRow:    "1,1,1",
		},
		{
			name:       "order_multi_or_semi_widths",
			sql:        "SELECT a, b, c, d FROM x4 WHERE (a = 1 OR a = 2) AND ((c = 1 AND d = 1) OR (c = 2 AND d = 2)) AND a IN (SELECT id FROM bg WHERE m = 1) AND b IN (SELECT id FROM sm) AND c IN (SELECT id FROM bg WHERE m = 1) ORDER BY a, b, c, d",
			table:      "public.x4",
			wantWidths: [][]string{{"a"}, {"a", "b"}, {"a", "b", "c"}, {"a", "b", "c", "d"}},
			wantRow:    "1,1,1,1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sk rdSink
			if err := p.Query(t.Context(), tenant.Key{}, tc.sql, nil, &sk); err != nil {
				t.Fatalf("Query(%s): %v", tc.sql, err)
			}
			var gotRow []string
			if len(sk.rows) == 1 {
				for _, v := range sk.rows[0] {
					gotRow = append(gotRow, fmt.Sprint(v.AsInt64()))
				}
			}
			if len(sk.rows) != 1 || strings.Join(gotRow, ",") != tc.wantRow {
				t.Fatalf("Query(%s) rows = %v (got %s), want [[%s]]", tc.sql, sk.rows, strings.Join(gotRow, ","), tc.wantRow)
			}
			got := pkWidths(readExplainEntries(t, p, tenant.Key{}, tc.sql, 0), tc.table)
			if len(got) != len(tc.wantWidths) {
				t.Fatalf("EXPLAIN(%s) widths = %v, want %v", tc.sql, got, tc.wantWidths)
			}
			for i := range got {
				if !slices.Equal(got[i], tc.wantWidths[i]) {
					t.Fatalf("EXPLAIN(%s) widths = %v, want %v", tc.sql, got, tc.wantWidths)
				}
			}
		})
	}
}

func TestR3AuditFixesEndToEnd(t *testing.T) {
	p := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE TABLE x4 (a INT64, b INT64, c INT64, d INT64, PRIMARY KEY (a, b, c, d), INDEX (a), INDEX (b), INDEX (c), INDEX (d))"),
		step("CREATE TABLE sm (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE bg (id INT64, PRIMARY KEY (id))"),
	)
	for s := 1; s <= 1100; s += 275 {
		var r4 []string
		for i := s; i < s+275; i++ {
			r4 = append(r4, fmt.Sprintf("(1, %d, %d, %d)", i, i, i))
		}
		batch(t, p, step("INSERT INTO x4 (a, b, c, d) VALUES "+strings.Join(r4, ", ")))
	}
	for s := range 6000 {
		if s%1000 != 0 {
			continue
		}
		var b []string
		for i := s; i < s+1000; i++ {
			b = append(b, fmt.Sprintf("(%d)", i))
		}
		batch(t, p, step("INSERT INTO bg (id) VALUES "+strings.Join(b, ", ")))
	}
	batch(t, p, step("INSERT INTO sm (id) VALUES (1)"))

	const q = "SELECT a, b, c, d FROM x4 WHERE (a = 2 OR (a = 1 AND ((c = 1 AND d = 1) OR c = 3))) AND b IN (SELECT id FROM sm) AND a IN (SELECT id FROM bg) AND c IN (SELECT id FROM bg) ORDER BY a, b, c, d"
	var sk rdSink
	if err := p.Query(t.Context(), tenant.Key{}, q, nil, &sk); err != nil {
		t.Fatalf("Query(x4): %v", err)
	}
	if len(sk.rows) != 1 || len(sk.rows[0]) != 4 ||
		sk.rows[0][0].AsInt64() != 1 || sk.rows[0][1].AsInt64() != 1 ||
		sk.rows[0][2].AsInt64() != 1 || sk.rows[0][3].AsInt64() != 1 {
		t.Fatalf("Query(x4) rows = %v, want [[1 1 1 1]]", sk.rows)
	}
	var gotWidths [][]string
	for _, e := range readExplainEntries(t, p, tenant.Key{}, q, 0) {
		if e.objectName == "public.x4" && e.keyType == "PRIMARY_KEY" {
			gotWidths = append(gotWidths, e.rangeColumns)
		}
	}
	wantWidths := [][]string{{"a"}, {"a", "b", "c", "d"}}
	if len(gotWidths) != len(wantWidths) || !slices.Equal(gotWidths[0], wantWidths[0]) || !slices.Equal(gotWidths[1], wantWidths[1]) {
		t.Fatalf("EXPLAIN(x4) widths = %v, want %v", gotWidths, wantWidths)
	}
}

func TestR4AuditFixesEndToEnd(t *testing.T) {
	p := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE TABLE x7 (a INT64, b INT64, c INT64, d INT64, e INT64, f INT64, g INT64, PRIMARY KEY (a, b, c, d, e, f, g), UNIQUE (a, b, e), UNIQUE (b, c, d), UNIQUE (e, f), INDEX (a), INDEX (b), INDEX (c), INDEX (d), INDEX (e), INDEX (f), INDEX (g))"),
		step("CREATE TABLE sm (id INT64, k INT64, m INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE bg (id INT64, k INT64, m INT64, PRIMARY KEY (id))"),
	)
	for s := 1; s <= 1100; s += 275 {
		var r7 []string
		for i := s; i < s+275; i++ {
			r7 = append(r7, fmt.Sprintf("(%d, %d, %d, %d, %d, %d, %d)", i, i, i, i, i, i, i))
		}
		batch(t, p, step("INSERT INTO x7 (a, b, c, d, e, f, g) VALUES "+strings.Join(r7, ", ")))
	}
	for s := 0; s < 6000; s += 1000 {
		var b []string
		for i := s; i < s+1000; i++ {
			b = append(b, fmt.Sprintf("(%d, %d, %d)", i, i, i))
		}
		batch(t, p, step("INSERT INTO bg (id, k, m) VALUES "+strings.Join(b, ", ")))
	}
	batch(t, p, step("INSERT INTO sm (id, k, m) VALUES (1, 1, 1)"))

	const q = "SELECT a FROM x7 WHERE ((g = 1 AND c = 1) OR (c = 1 AND d = 1)) AND (a,b,e) IN (SELECT id,k,m FROM sm) AND (b,c,d) IN (SELECT id,k,m FROM bg) AND g IN (SELECT id FROM bg) AND (e,f) IN (SELECT id,k FROM sm) AND c IN (SELECT id FROM sm) ORDER BY a,b,c,d,e,f,g"
	var sk rdSink
	if err := p.Query(t.Context(), tenant.Key{}, q, nil, &sk); err != nil {
		t.Fatalf("Query(x7): %v", err)
	}
	if len(sk.rows) != 1 || len(sk.rows[0]) != 1 || sk.rows[0][0].AsInt64() != 1 {
		t.Fatalf("Query(x7) rows = %v, want [[1]]", sk.rows)
	}
	var gotWidths [][]string
	for _, e := range readExplainEntries(t, p, tenant.Key{}, q, 0) {
		if e.objectName == "public.x7" && e.keyType == "PRIMARY_KEY" {
			gotWidths = append(gotWidths, e.rangeColumns)
		}
	}
	wantWidth6 := []string{"a", "b", "c", "d", "e", "f"}
	if !slices.ContainsFunc(gotWidths, func(cols []string) bool { return slices.Equal(cols, wantWidth6) }) {
		t.Fatalf("EXPLAIN(x7) widths = %v, want width 6 (%v)", gotWidths, wantWidth6)
	}
}
