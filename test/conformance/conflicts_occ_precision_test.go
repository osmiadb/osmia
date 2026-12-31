package conformance

import (
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file verify OCC conflict precision and concurrent schema /
// index isolation across interactive Transaction streams and held ExecuteTx
// batches:
//   - Secondary INDEX and UNIQUE reads straddling DROP INDEX / DROP CONSTRAINT
//     plus a concurrent matching INSERT (phantom-read guard),
//   - Forward and reverse paginated reads across PK, UNIQUE, single-bitmap,
//     multi-bitmap, ORDER BY PK, 64 MiB scan-cutoff, and non-key-ordered heap
//     pagination,
//   - Array(STRING) bitmap predicates (has, has_any, has_all, NOT, empty ARRAY[]),
//     multi-hop nullable REF paths, and uncorrelated col IN (SELECT ...) dynamic
//     bitmap narrowing.

// A transaction that read via a secondary INDEX or UNIQUE constraint and wrote
// must conflict when ALTER TABLE drops that index or constraint and a later
// transaction commits a matching INSERT before the first commits. Otherwise
// the first transaction would commit with a phantom read. The same holds on a
// TENANT KEY table.
func TestDropIndexWithConcurrentMatchingInsertPreventsPhantomRead(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE t (id INT64, k INT64, PRIMARY KEY (id), INDEX (k))"),
			sqlStep("CREATE TABLE u (id INT64, k INT64, PRIMARY KEY (id), CONSTRAINT u_k UNIQUE (k))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			sqlStep("CREATE TABLE tt (tenant_id tk_string, id INT64, k INT64, PRIMARY KEY (id), INDEX (k)) TENANT KEY (tenant_id)"),
			sqlStep("CREATE TABLE tlog (tenant_id tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tenant_id)"),
		)
		cl.batch(t,
			sqlStep("INSERT INTO t (id, k) VALUES (1, 7)"),
			sqlStep("INSERT INTO u (id, k) VALUES (1, 7)"),
		)
		cl.batchIn(t, "t1", sqlStep("INSERT INTO tt (id, k) VALUES (1, 7)"))

		// 1. Secondary bitmap INDEX on a shared table.
		cl.checkBoth(t, "EXPLAIN SELECT id FROM t WHERE k = 7", nil, explainColumns,
			[]*osmiav1.Row{keyRead("t", "INDEX", "k", "k")}, true)

		txIdx := cl.begin(t, &osmiav1.BeginTx{})
		rIdx := txIdx.run(t, sqlStep("SELECT id FROM t WHERE k = 7"))
		if got := rowInt64s(rIdx.GetRows().GetRows(), 0); !slices.Equal(got, []int64{1}) {
			t.Fatalf("SELECT before DROP INDEX = %v, want [1]", got)
		}
		txIdx.run(t, sqlStep("INSERT INTO log (id) VALUES (1)"))

		cl.execDDL(t, sqlStep("ALTER TABLE t DROP INDEX (k)"))
		cl.checkBoth(t, "EXPLAIN SELECT id FROM t WHERE k = 7", nil, explainColumns,
			[]*osmiav1.Row{readOf("t")}, true)
		cl.batch(t, sqlStep("INSERT INTO t (id, k) VALUES (99, 7)"))

		wantError(t, "interactive tx across DROP INDEX and matching INSERT", txIdx.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.t", "INDEX", "k", "k", "t"))

		// 2. Secondary bitmap INDEX on a TENANT KEY table.
		txTen := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("t1")})
		rTen := txTen.run(t, sqlStep("SELECT id FROM tt WHERE k = 7"))
		if got := rowInt64s(rTen.GetRows().GetRows(), 0); !slices.Equal(got, []int64{1}) {
			t.Fatalf("tenant SELECT before DROP INDEX = %v, want [1]", got)
		}
		txTen.run(t, sqlStep("INSERT INTO tlog (id) VALUES (1)"))

		cl.execDDL(t, sqlStep("ALTER TABLE tt DROP INDEX (k)"))
		cl.batchIn(t, "t1", sqlStep("INSERT INTO tt (id, k) VALUES (99, 7)"))

		wantError(t, "tenant interactive tx across DROP INDEX and matching INSERT", txTen.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.tt", "INDEX", "k", "k", "tt"))

		// 3. UNIQUE constraint read across DROP CONSTRAINT and matching INSERT.
		cl.checkBoth(t, "EXPLAIN SELECT id FROM u WHERE k = 7", nil, explainColumns,
			[]*osmiav1.Row{keyRead("u", "UNIQUE", "u_k", "k")}, true)

		txUniq := cl.begin(t, &osmiav1.BeginTx{})
		rUniq := txUniq.run(t, sqlStep("SELECT id FROM u WHERE k = 7"))
		if got := rowInt64s(rUniq.GetRows().GetRows(), 0); !slices.Equal(got, []int64{1}) {
			t.Fatalf("SELECT before DROP CONSTRAINT = %v, want [1]", got)
		}
		txUniq.run(t, sqlStep("INSERT INTO log (id) VALUES (2)"))

		cl.execDDL(t, sqlStep("ALTER TABLE u DROP CONSTRAINT u_k"))
		cl.batch(t, sqlStep("INSERT INTO u (id, k) VALUES (99, 7)"))

		wantError(t, "interactive tx across DROP CONSTRAINT and matching INSERT", txUniq.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.u", "UNIQUE", "u_k", "k", "u"))

		// No conflicted interactive transaction wrote to log or tlog.
		cl.checkBoth(t, "SELECT id FROM log ORDER BY id", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, true)
		cl.checkIn(t, "t1", "SELECT id FROM tlog ORDER BY id", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, true)
	}))
}

// A held ExecuteTx batch that read via a secondary INDEX or UNIQUE constraint
// and wrote conflicts when ALTER TABLE drops that index or constraint and a
// later batch commits a matching INSERT. The server reruns the batch on the
// post-DDL snapshot (without the dropped index or constraint), so the batch
// commits and returns both the original and newly inserted rows.
func TestHeldBatchAcrossDropIndexOrConstraintAndMatchingInsertRerunsWithoutPhantom(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE t (id INT64, k INT64, PRIMARY KEY (id), INDEX (k))"),
				sqlStep("CREATE TABLE u (id INT64, k INT64, PRIMARY KEY (id), CONSTRAINT u_k UNIQUE (k))"),
				sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO t (id, k) VALUES (1, 7)"),
				sqlStep("INSERT INTO u (id, k) VALUES (1, 7)"),
			)

			// 1. DROP INDEX + matching INSERT.
			before := batchTxCounts(t, s)
			got, res := heldBatch(t, cl, control,
				sqlBatch("SELECT id FROM t WHERE k = 7 ORDER BY id", "INSERT INTO log (id) VALUES (1)"),
				func() {
					cl.execDDL(t, sqlStep("ALTER TABLE t DROP INDEX (k)"))
					cl.batch(t, sqlStep("INSERT INTO t (id, k) VALUES (99, 7)"))
				})
			wantSelect(1, 99)(t, got, res)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
				t.Errorf("after DROP INDEX + matching INSERT, conflicts = %v, want 1", after.conflicts-before.conflicts)
			}

			// 2. DROP CONSTRAINT + matching INSERT.
			before = batchTxCounts(t, s)
			got, res = heldBatch(t, cl, control,
				sqlBatch("SELECT id FROM u WHERE k = 7 ORDER BY id", "INSERT INTO log (id) VALUES (2)"),
				func() {
					cl.execDDL(t, sqlStep("ALTER TABLE u DROP CONSTRAINT u_k"))
					cl.batch(t, sqlStep("INSERT INTO u (id, k) VALUES (99, 7)"))
				})
			wantSelect(1, 99)(t, got, res)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
				t.Errorf("after DROP CONSTRAINT + matching INSERT, conflicts = %v, want 1", after.conflicts-before.conflicts)
			}

			cl.checkBoth(t, "SELECT id FROM log ORDER BY id", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, int64Rows(1, 2), true)
		},
	})
}

// Forward and reverse (prev_page_token) partial-page scans inside an
// interactive transaction record OCC read ranges scoped to the scanned page
// window across PRIMARY_KEY, UNIQUE, and secondary INDEX keys. Concurrent
// writes strictly outside that window commit without conflict; writes inside
// the window fail CommitTx with TX_CONFLICT matching EXPLAIN.
func TestPaginatedForwardAndReverseOCCBoundariesAcrossKeyTypes(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE p (id INT64, u_code INT64, k INT64, PRIMARY KEY (id), CONSTRAINT u_code UNIQUE (u_code), INDEX (k))"),
			sqlStep("CREATE TABLE rev (id INT64, u_code INT64, k INT64, PRIMARY KEY (id), CONSTRAINT u_rev UNIQUE (u_code), INDEX (k))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		const seed = " (id, u_code, k) VALUES " +
			"(10, 10, 10), (20, 20, 20), (30, 30, 30), (40, 40, 40), (50, 50, 50), " +
			"(60, 60, 60), (70, 70, 70), (80, 80, 80), (90, 90, 90), (100, 100, 100)"
		cl.batch(t, sqlStep("INSERT INTO p"+seed), sqlStep("INSERT INTO rev"+seed))

		// 1. Forward UNIQUE partial page: [10, 20] with lookahead at 30.
		const fwdUniqSQL = "SELECT id FROM p WHERE u_code >= 10 ORDER BY u_code ASC"
		cl.checkBoth(t, "EXPLAIN "+fwdUniqSQL, nil, explainColumns,
			[]*osmiav1.Row{keyRead("p", "UNIQUE", "u_code", "u_code")}, true)

		txOK := cl.begin(t, &osmiav1.BeginTx{})
		r := txOK.run(t, pageStep(fwdUniqSQL, 2, ""))
		if got := rowInt64s(r.GetRows().GetRows(), 0); !slices.Equal(got, []int64{10, 20}) || r.GetNextPageToken() == "" {
			t.Fatalf("forward UNIQUE page 1 = %v next=%q, want [10 20] with next", got, r.GetNextPageToken())
		}
		txOK.run(t, sqlStep("INSERT INTO log (id) VALUES (1)"))
		// Write strictly beyond lookahead (u_code=30) does not conflict.
		cl.batch(t, sqlStep("INSERT INTO p (id, u_code, k) VALUES (900, 55, 55)"))
		if got := txOK.commit(t); got.code != 0 {
			t.Fatalf("forward UNIQUE commit after out-of-window INSERT = %v, want committed", got)
		}

		txConf := cl.begin(t, &osmiav1.BeginTx{})
		txConf.run(t, pageStep(fwdUniqSQL, 2, ""))
		txConf.run(t, sqlStep("INSERT INTO log (id) VALUES (2)"))
		// Write inside [10, 30] conflicts on UNIQUE u_code.
		cl.batch(t, sqlStep("INSERT INTO p (id, u_code, k) VALUES (901, 25, 25)"))
		wantError(t, "forward UNIQUE commit after in-window INSERT", txConf.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.p", "UNIQUE", "u_code", "u_code", "p"))

		// 2. Reverse (prev_page_token) partial page across PRIMARY_KEY, UNIQUE, and INDEX.
		// Walk forward to page 5 ([90, 100]) to obtain prev_page_token (< 90).
		// Stepping backward with page_size=2 reads 80, 70 and lookahead 60 -> window [60, 90).
		logID := int64(10)
		for _, tc := range []struct {
			name        string
			sql         string
			explainRow  *osmiav1.Row
			wantMeta    map[string]string
			belowRow    string
			aboveRow    string
			inWindowRow string
		}{
			{
				name:        "PRIMARY_KEY reverse",
				sql:         "SELECT id FROM rev ORDER BY id ASC",
				explainRow:  readOf("rev"),
				wantMeta:    readMetadata("public.rev", "PRIMARY_KEY", "", "", "rev"),
				belowRow:    "(21, 1021, 1021)",
				aboveRow:    "(91, 1091, 1091)",
				inWindowRow: "(71, 1071, 1071)",
			},
			{
				name:        "UNIQUE reverse",
				sql:         "SELECT id FROM rev WHERE u_code >= 10 ORDER BY u_code ASC",
				explainRow:  keyRead("rev", "UNIQUE", "u_rev", "u_code"),
				wantMeta:    readMetadata("public.rev", "UNIQUE", "u_rev", "u_code", "rev"),
				belowRow:    "(2022, 22, 2022)",
				aboveRow:    "(2092, 92, 2092)",
				inWindowRow: "(2072, 72, 2072)",
			},
			{
				name:        "INDEX reverse",
				sql:         "SELECT id FROM rev WHERE k >= 10 ORDER BY k ASC",
				explainRow:  keyRead("rev", "INDEX", "k", "k"),
				wantMeta:    readMetadata("public.rev", "INDEX", "k", "k", "rev"),
				belowRow:    "(3023, 3023, 23)",
				aboveRow:    "(3093, 3093, 93)",
				inWindowRow: "(3073, 3073, 73)",
			},
		} {
			// Reset rev to exact multiples of 10 before each key type.
			cl.batch(t, sqlStep("TRUNCATE TABLE rev"), sqlStep("INSERT INTO rev"+seed))
			cl.checkBoth(t, "EXPLAIN "+tc.sql, nil, explainColumns, []*osmiav1.Row{tc.explainRow}, true)

			var prevTok string
			tok := ""
			for page := range 5 {
				out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: tc.sql, PageSize: 2, PageToken: tok})
				if out.code != 0 {
					t.Fatalf("%s forward page %d failed: %+v", tc.name, page, out)
				}
				prevTok = res.GetPrevPageToken()
				tok = res.GetNextPageToken()
			}
			if prevTok == "" {
				t.Fatalf("%s page 5 returned empty prev_page_token", tc.name)
			}

			// Writes strictly below lookahead (60) and strictly above start boundary (90) both commit cleanly.
			txRevOK := cl.begin(t, &osmiav1.BeginTx{})
			rPrev := txRevOK.run(t, pageStep(tc.sql, 2, prevTok))
			if got := rowInt64s(rPrev.GetRows().GetRows(), 0); !slices.Equal(got, []int64{70, 80}) {
				t.Fatalf("%s reverse page = %v, want [70 80]", tc.name, got)
			}
			logID++
			txRevOK.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(logID)))
			cl.batch(t,
				sqlStep("INSERT INTO rev (id, u_code, k) VALUES "+tc.belowRow),
				sqlStep("INSERT INTO rev (id, u_code, k) VALUES "+tc.aboveRow),
			)
			if got := txRevOK.commit(t); got.code != 0 {
				t.Fatalf("%s commit after outside-window INSERTs = %v, want committed", tc.name, got)
			}

			// Write inside [60, 90) conflicts with exact key metadata.
			txRevConf := cl.begin(t, &osmiav1.BeginTx{})
			txRevConf.run(t, pageStep(tc.sql, 2, prevTok))
			logID++
			txRevConf.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(logID)))
			cl.batch(t, sqlStep("INSERT INTO rev (id, u_code, k) VALUES "+tc.inWindowRow))
			wantError(t, tc.name+" commit after in-window INSERT", txRevConf.commit(t),
				connect.CodeAborted, "TX_CONFLICT", tc.wantMeta)
		}
	}))
}

// Multi-bitmap key-ordered pagination (WHERE a = 1 AND b = 2 ORDER BY ord ASC,
// forward and reverse; WHERE a = 1 AND ord >= 10 ORDER BY ord ASC; and
// WHERE a = 1 ORDER BY id ASC with page_size > 0) keeps full OCC on the WHERE
// bitmap indexes: a write of a row that WHERE matches, and a change of the
// ORDER BY value of a candidate into the page, conflict, and a write of a row
// that WHERE does not match outside the page commits.
func TestMultiBitmapAndOrderByPKPaginatedOCCPrecision(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE mb (id INT64, a INT64, b INT64, ord INT64, PRIMARY KEY (id), INDEX (a), INDEX (b), INDEX (ord))"),
			sqlStep("CREATE TABLE mbs (id INT64, a INT64, ord INT64, PRIMARY KEY (id), INDEX (a), INDEX (ord))"),
			sqlStep("CREATE TABLE mbpk (id INT64, a INT64, PRIMARY KEY (id), INDEX (a))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		cl.batch(t,
			sqlStep("INSERT INTO mb (id, a, b, ord) VALUES "+
				"(1, 1, 2, 10), (2, 1, 2, 20), (3, 1, 2, 30), (4, 1, 2, 40), (5, 1, 2, 50), "+
				"(6, 1, 2, 60), (7, 1, 2, 70), (8, 1, 2, 80), (9, 1, 2, 90), (10, 1, 2, 100)"),
			sqlStep("INSERT INTO mbs (id, a, ord) VALUES (1, 1, 10), (2, 1, 20), (3, 1, 30), (4, 1, 40), (5, 1, 50)"),
			sqlStep("INSERT INTO mbpk (id, a) VALUES (1, 1), (3, 1), (5, 1), (7, 1)"),
		)

		logID := int64(0)
		nextLog := func() *osmiav1.SqlStep {
			logID++
			return sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(logID))
		}

		// 1. WHERE a = 1 AND b = 2 ORDER BY ord ASC (forward page_size = 2).
		const mbSQL = "SELECT id FROM mb WHERE a = 1 AND b = 2 ORDER BY ord ASC"
		cl.checkBoth(t, "EXPLAIN "+mbSQL, nil, explainColumns, []*osmiav1.Row{
			keyRead("mb", "INDEX", "a", "a"),
			keyRead("mb", "INDEX", "b", "b"),
			withScope(keyRead("mb", "INDEX", "ord"), "ADAPTIVE"),
		}, true)

		// Outside scanned ord prefix (lookahead=30) and outside a=1, b=2 -> commits cleanly.
		tx := cl.begin(t, &osmiav1.BeginTx{})
		r := tx.run(t, pageStep(mbSQL, 2, ""))
		if got := rowInt64s(r.GetRows().GetRows(), 0); !slices.Equal(got, []int64{1, 2}) || r.GetNextPageToken() == "" {
			t.Fatalf("multi-bitmap forward page 1 = %v next=%q, want [1 2] with next", got, r.GetNextPageToken())
		}
		tx.run(t, nextLog())
		cl.batch(t, sqlStep("INSERT INTO mb (id, a, b, ord) VALUES (101, 99, 99, 55)"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("multi-bitmap forward commit after outside-window write = %v, want committed", got)
		}

		for _, tc := range []struct {
			name   string
			insert string
			want   map[string]string
		}{
			{"matching a", "INSERT INTO mb (id, a, b, ord) VALUES (102, 1, 99, 999)", readMetadata("public.mb", "INDEX", "a", "a", "mb")},
			{"matching b", "INSERT INTO mb (id, a, b, ord) VALUES (103, 99, 2, 999)", readMetadata("public.mb", "INDEX", "b", "b", "mb")},
			{"inside ord prefix", "UPDATE mb SET ord = 15 WHERE id = 5", readMetadata("public.mb", "INDEX", "ord", "", "mb")},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, pageStep(mbSQL, 2, ""))
			tx.run(t, nextLog())
			cl.batch(t, sqlStep(tc.insert))
			wantError(t, "multi-bitmap forward conflict "+tc.name, tx.commit(t), connect.CodeAborted, "TX_CONFLICT", tc.want)
		}

		// 2. WHERE a = 1 AND b = 2 ORDER BY ord ASC (reverse prev_page_token).
		// Walk to page 5 ([9, 10], ord 90..100) so prev_page_token is < 90; reverse
		// page reads [7, 8] (ord 70, 80) with lookahead ord=60 -> window [60, 90).
		var prevTok string
		for page, tok := 0, ""; page < 5; page++ {
			out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: mbSQL, PageSize: 2, PageToken: tok})
			if out.code != 0 {
				t.Fatalf("multi-bitmap forward walk page %d failed: %+v", page, out)
			}
			prevTok = res.GetPrevPageToken()
			tok = res.GetNextPageToken()
		}
		txRevOK := cl.begin(t, &osmiav1.BeginTx{})
		rRev := txRevOK.run(t, pageStep(mbSQL, 2, prevTok))
		if got := rowInt64s(rRev.GetRows().GetRows(), 0); !slices.Equal(got, []int64{7, 8}) {
			t.Fatalf("multi-bitmap reverse page = %v, want [7 8]", got)
		}
		txRevOK.run(t, nextLog())
		cl.batch(t,
			sqlStep("INSERT INTO mb (id, a, b, ord) VALUES (201, 99, 99, 22)"),
			sqlStep("INSERT INTO mb (id, a, b, ord) VALUES (202, 99, 99, 95)"),
		)
		if got := txRevOK.commit(t); got.code != 0 {
			t.Fatalf("multi-bitmap reverse commit after outside-window writes = %v, want committed", got)
		}

		txRevConf := cl.begin(t, &osmiav1.BeginTx{})
		txRevConf.run(t, pageStep(mbSQL, 2, prevTok))
		txRevConf.run(t, nextLog())
		cl.batch(t, sqlStep("UPDATE mb SET ord = 75 WHERE id = 3"))
		wantError(t, "multi-bitmap reverse conflict inside ord window", txRevConf.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.mb", "INDEX", "ord", "", "mb"))

		// 3. WHERE a = 1 AND ord >= 10 ORDER BY ord ASC (split order bound).
		const mbsSQL = "SELECT id FROM mbs WHERE a = 1 AND ord >= 10 ORDER BY ord ASC"
		cl.checkBoth(t, "EXPLAIN "+mbsSQL, nil, explainColumns, []*osmiav1.Row{
			keyRead("mbs", "INDEX", "a", "a"),
			keyRead("mbs", "INDEX", "ord", "ord"),
		}, true)

		txSplitOK := cl.begin(t, &osmiav1.BeginTx{})
		txSplitOK.run(t, pageStep(mbsSQL, 2, ""))
		txSplitOK.run(t, nextLog())
		// Below lower bound (ord=5) and past lookahead (ord=45) both commit cleanly.
		cl.batch(t,
			sqlStep("INSERT INTO mbs (id, a, ord) VALUES (101, 99, 5)"),
			sqlStep("INSERT INTO mbs (id, a, ord) VALUES (102, 99, 45)"),
		)
		if got := txSplitOK.commit(t); got.code != 0 {
			t.Fatalf("split-order-bound commit after outside-window writes = %v, want committed", got)
		}

		for _, tc := range []struct {
			name   string
			insert string
			want   map[string]string
		}{
			{"inside ord window", "UPDATE mbs SET ord = 15 WHERE id = 4", readMetadata("public.mbs", "INDEX", "ord", "ord", "mbs")},
			{"matching a", "INSERT INTO mbs (id, a, ord) VALUES (104, 1, 99)", readMetadata("public.mbs", "INDEX", "a", "a", "mbs")},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, pageStep(mbsSQL, 2, ""))
			tx.run(t, nextLog())
			cl.batch(t, sqlStep(tc.insert))
			wantError(t, "split-order-bound conflict "+tc.name, tx.commit(t), connect.CodeAborted, "TX_CONFLICT", tc.want)
		}

		// 4. WHERE a = 1 ORDER BY id ASC with page_size = 1 (ORDER BY single-col PK).
		const mbpkSQL = "SELECT id FROM mbpk WHERE a = 1 ORDER BY id ASC"
		outExp, resExp := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "EXPLAIN " + mbpkSQL, PageSize: 1})
		if outExp.code != 0 {
			t.Fatalf("EXPLAIN with page_size=1 failed: %+v", outExp)
		}
		checkRowSet(t, "EXPLAIN of paginated WHERE a = 1 ORDER BY id ASC", resExp.GetColumns(), resExp.GetRows(), explainColumns, []*osmiav1.Row{
			paged(readOf("mbpk"), true),
			keyRead("mbpk", "INDEX", "a", "a"),
		}, true)

		// Page 1 returns [1] with PK lookahead at id=3 -> PK window covers [start, 3].
		txPKOK := cl.begin(t, &osmiav1.BeginTx{})
		rPK := txPKOK.run(t, pageStep(mbpkSQL, 1, ""))
		if got := rowInt64s(rPK.GetRows().GetRows(), 0); !slices.Equal(got, []int64{1}) || rPK.GetNextPageToken() == "" {
			t.Fatalf("ORDER BY PK page 1 = %v next=%q, want [1] with next", got, rPK.GetNextPageToken())
		}
		txPKOK.run(t, nextLog())
		// Past PK lookahead (id=6) and outside a=1 -> commits cleanly.
		cl.batch(t, sqlStep("INSERT INTO mbpk (id, a) VALUES (6, 9)"))
		if got := txPKOK.commit(t); got.code != 0 {
			t.Fatalf("ORDER BY PK commit after outside-window write = %v, want committed", got)
		}

		for _, tc := range []struct {
			name   string
			insert string
			want   map[string]string
		}{
			{"inside PK lookahead", "INSERT INTO mbpk (id, a) VALUES (2, 9)", readMetadata("public.mbpk", "PRIMARY_KEY", "", "", "mbpk")},
			{"matching a past PK lookahead", "INSERT INTO mbpk (id, a) VALUES (8, 1)", readMetadata("public.mbpk", "INDEX", "a", "a", "mbpk")},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, pageStep(mbpkSQL, 1, ""))
			tx.run(t, nextLog())
			cl.batch(t, sqlStep(tc.insert))
			wantError(t, "ORDER BY PK conflict "+tc.name, tx.commit(t), connect.CodeAborted, "TX_CONFLICT", tc.want)
		}
	}))
}

// When a paginated scan inside an interactive transaction stops early at the
// 64 MiB per-page scan cutoff, its OCC read range covers up through the cutoff
// cursor (preventing phantoms in the scanned prefix) and leaves keys strictly
// beyond the cutoff cursor free to commit concurrently. This holds for both
// PRIMARY_KEY and multi-bitmap key-ordered scans.
func TestPaginatedScanCutoffOCCPrecision(t *testing.T) {
	parallel(t)
	sc := interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE bigt (id INT64, keep BOOL, pad STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE bmcut (id INT64, a INT64, ord INT64, keep BOOL, pad STRING, PRIMARY KEY (id), INDEX (a), INDEX (ord))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		chunk18 := strings.Repeat("z", 18<<20)
		for i := int64(1); i <= 5; i++ {
			keep := i == 5
			cl.batch(t,
				sqlStep("INSERT INTO bigt (id, keep, pad) VALUES ($p1, $p2, $p3)", int64Value(i*10), boolValue(keep), stringValue(chunk18)),
				sqlStep("INSERT INTO bmcut (id, a, ord, keep, pad) VALUES ($p1, 1, $p2, $p3, $p4)", int64Value(i), int64Value(i*10), boolValue(keep), stringValue(chunk18)),
			)
		}

		// 1. PRIMARY_KEY 64 MiB cutoff: 3 * 18 MiB = 54 MiB <= 64 MiB, 4th row
		// pushes past 64 MiB -> stops at cutoff cursor id=30 with 0 rows + next token.
		const pkSQL = "SELECT id FROM bigt WHERE keep = TRUE ORDER BY id ASC"
		// Write strictly past cutoff cursor (id=35) commits cleanly.
		txPKOK := cl.begin(t, &osmiav1.BeginTx{})
		rPK := txPKOK.run(t, pageStep(pkSQL, 10, ""))
		if len(rPK.GetRows().GetRows()) != 0 || rPK.GetNextPageToken() == "" {
			t.Fatalf("PK 64 MiB cutoff page 1: rows=%d next=%q, want 0 rows and non-empty next", len(rPK.GetRows().GetRows()), rPK.GetNextPageToken())
		}
		txPKOK.run(t, sqlStep("INSERT INTO log (id) VALUES (1)"))
		cl.batch(t, sqlStep("INSERT INTO bigt (id, keep, pad) VALUES (35, TRUE, 'small')"))
		if got := txPKOK.commit(t); got.code != 0 {
			t.Fatalf("PK cutoff commit after write past cutoff cursor = %v, want committed", got)
		}

		// Write inside scanned prefix (id=25) conflicts on PRIMARY_KEY.
		txPKIn := cl.begin(t, &osmiav1.BeginTx{})
		txPKIn.run(t, pageStep(pkSQL, 10, ""))
		txPKIn.run(t, sqlStep("INSERT INTO log (id) VALUES (2)"))
		cl.batch(t, sqlStep("INSERT INTO bigt (id, keep, pad) VALUES (25, TRUE, 'small')"))
		wantError(t, "PK cutoff conflict on INSERT inside prefix", txPKIn.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.bigt", "PRIMARY_KEY", "", "", "bigt"))

		// Update at exact cutoff cursor (id=30) conflicts on PRIMARY_KEY.
		txPKAt := cl.begin(t, &osmiav1.BeginTx{})
		txPKAt.run(t, pageStep(pkSQL, 10, ""))
		txPKAt.run(t, sqlStep("INSERT INTO log (id) VALUES (3)"))
		cl.batch(t, sqlStep("UPDATE bigt SET keep = TRUE WHERE id = 30"))
		wantError(t, "PK cutoff conflict on UPDATE at cutoff cursor", txPKAt.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.bigt", "PRIMARY_KEY", "", "", "bigt"))

		// 2. Multi-bitmap 64 MiB cutoff: stops at cutoff cursor ord=30.
		const bmSQL = "SELECT id FROM bmcut WHERE a = 1 AND keep = TRUE ORDER BY ord ASC"
		// Write strictly past cutoff cursor (ord=35) and outside a=1 commits cleanly.
		txBMOK := cl.begin(t, &osmiav1.BeginTx{})
		rBM := txBMOK.run(t, pageStep(bmSQL, 10, ""))
		if len(rBM.GetRows().GetRows()) != 0 || rBM.GetNextPageToken() == "" {
			t.Fatalf("multi-bitmap 64 MiB cutoff page 1: rows=%d next=%q, want 0 rows and non-empty next", len(rBM.GetRows().GetRows()), rBM.GetNextPageToken())
		}
		txBMOK.run(t, sqlStep("INSERT INTO log (id) VALUES (4)"))
		cl.batch(t, sqlStep("INSERT INTO bmcut (id, a, ord, keep, pad) VALUES (101, 99, 35, TRUE, 'small')"))
		if got := txBMOK.commit(t); got.code != 0 {
			t.Fatalf("multi-bitmap cutoff commit after write past cutoff cursor = %v, want committed", got)
		}

		// A candidate whose ord moves into the scanned prefix (ord=25)
		// conflicts on INDEX ord.
		txBMOrd := cl.begin(t, &osmiav1.BeginTx{})
		txBMOrd.run(t, pageStep(bmSQL, 10, ""))
		txBMOrd.run(t, sqlStep("INSERT INTO log (id) VALUES (5)"))
		cl.batch(t, sqlStep("UPDATE bmcut SET ord = 25 WHERE id = 5"))
		wantError(t, "multi-bitmap cutoff conflict inside ord prefix", txBMOrd.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.bmcut", "INDEX", "ord", "", "bmcut"))

		// Write matching WHERE a = 1 past cutoff cursor conflicts on INDEX a.
		txBMA := cl.begin(t, &osmiav1.BeginTx{})
		txBMA.run(t, pageStep(bmSQL, 10, ""))
		txBMA.run(t, sqlStep("INSERT INTO log (id) VALUES (6)"))
		cl.batch(t, sqlStep("INSERT INTO bmcut (id, a, ord, keep, pad) VALUES (103, 1, 99, TRUE, 'small')"))
		wantError(t, "multi-bitmap cutoff conflict on WHERE a = 1", txBMA.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.bmcut", "INDEX", "a", "a", "bmcut"))
	})
	sc.large = true
	runScenario(t, sc)
}

// Non-key-ordered pagination (ORDER BY an unindexed column) scans the full
// underlying WHERE-narrowed range regardless of page_size, so a concurrent
// insert anywhere in that range conflicts, while an insert outside a narrowed
// WHERE index commits cleanly.
func TestNonKeyOrderedHeapPageOCCCoversFullScannedRange(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE h (id INT64, a INT64, rank INT64, PRIMARY KEY (id), INDEX (a))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		cl.batch(t, sqlStep("INSERT INTO h (id, a, rank) VALUES (1, 1, 10), (2, 1, 20), (3, 1, 30), (4, 2, 40)"))

		// 1. Full PK scan under non-key-ordered pagination: insert far past page 1 conflicts.
		const fullSQL = "SELECT id FROM h ORDER BY rank ASC"
		cl.checkBoth(t, "EXPLAIN "+fullSQL, nil, explainColumns, []*osmiav1.Row{readOf("h")}, true)
		txFull := cl.begin(t, &osmiav1.BeginTx{})
		r := txFull.run(t, pageStep(fullSQL, 2, ""))
		if got := rowInt64s(r.GetRows().GetRows(), 0); !slices.Equal(got, []int64{1, 2}) || r.GetNextPageToken() == "" {
			t.Fatalf("heap page 1 = %v next=%q, want [1 2] with next", got, r.GetNextPageToken())
		}
		txFull.run(t, sqlStep("INSERT INTO log (id) VALUES (1)"))
		cl.batch(t, sqlStep("INSERT INTO h (id, a, rank) VALUES (99, 2, 9999)"))
		wantError(t, "non-key-ordered full scan conflict on distant rank", txFull.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.h", "PRIMARY_KEY", "", "", "h"))

		// 2. Index-narrowed non-key-ordered pagination: matching a=1 conflicts even at rank=9999; a=2 commits cleanly.
		const idxSQL = "SELECT id FROM h WHERE a = 1 ORDER BY rank ASC"
		cl.checkBoth(t, "EXPLAIN "+idxSQL, nil, explainColumns, []*osmiav1.Row{keyRead("h", "INDEX", "a", "a")}, true)

		txIdxConf := cl.begin(t, &osmiav1.BeginTx{})
		txIdxConf.run(t, pageStep(idxSQL, 2, ""))
		txIdxConf.run(t, sqlStep("INSERT INTO log (id) VALUES (2)"))
		cl.batch(t, sqlStep("INSERT INTO h (id, a, rank) VALUES (100, 1, 9999)"))
		wantError(t, "non-key-ordered index scan conflict on matching a", txIdxConf.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.h", "INDEX", "a", "a", "h"))

		txIdxOK := cl.begin(t, &osmiav1.BeginTx{})
		txIdxOK.run(t, pageStep(idxSQL, 2, ""))
		txIdxOK.run(t, sqlStep("INSERT INTO log (id) VALUES (3)"))
		cl.batch(t, sqlStep("INSERT INTO h (id, a, rank) VALUES (101, 2, 1)"))
		if got := txIdxOK.commit(t); got.code != 0 {
			t.Fatalf("non-key-ordered index scan commit after non-matching a = %v, want committed", got)
		}
	}))
}

// Array(STRING) bitmap predicates (has, has_any, has_all, NOT, and empty
// ARRAY[]) match EXPLAIN and enforce exact element-level OCC precision:
// disjoint array writes commit cleanly, matching or 3VL-complement writes fail
// with TX_CONFLICT naming INDEX tags, and updating an unrelated column on a
// row excluded by NOT has commits cleanly.
func TestArrayBitmapPredicateOCCPrecision(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE docs (id INT64, tags Array(STRING), note STRING, PRIMARY KEY (id), INDEX (tags))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		const seed = "INSERT INTO docs (id, tags, note) VALUES " +
			"(1, ARRAY['x'], 'a'), (2, ARRAY['x', 'y'], 'b'), (3, ARRAY['y'], 'c'), (4, ARRAY[], 'd')"
		tagMeta := readMetadata("public.docs", "INDEX", "tags", "tags", "docs")
		tagExplain := []*osmiav1.Row{keyRead("docs", "INDEX", "tags", "tags")}

		logID := int64(0)
		for _, tc := range []struct {
			name     string
			query    string
			write    string
			conflict bool
		}{
			// has(tags, 'x')
			{"has clean disjoint", "SELECT id FROM docs WHERE has(tags, 'x')", "INSERT INTO docs (id, tags, note) VALUES (10, ARRAY['y'], 'n')", false},
			{"has clean empty", "SELECT id FROM docs WHERE has(tags, 'x')", "INSERT INTO docs (id, tags, note) VALUES (11, ARRAY[], 'n')", false},
			{"has conflict", "SELECT id FROM docs WHERE has(tags, 'x')", "INSERT INTO docs (id, tags, note) VALUES (12, ARRAY['x', 'y'], 'n')", true},

			// has_any(tags, ARRAY['x', 'y'])
			{"has_any clean", "SELECT id FROM docs WHERE has_any(tags, ARRAY['x', 'y'])", "INSERT INTO docs (id, tags, note) VALUES (13, ARRAY['z'], 'n')", false},
			{"has_any conflict", "SELECT id FROM docs WHERE has_any(tags, ARRAY['x', 'y'])", "INSERT INTO docs (id, tags, note) VALUES (14, ARRAY['y', 'z'], 'n')", true},

			// has_all(tags, ARRAY['x', 'y'])
			{"has_all clean", "SELECT id FROM docs WHERE has_all(tags, ARRAY['x', 'y'])", "INSERT INTO docs (id, tags, note) VALUES (15, ARRAY['z'], 'n')", false},
			{"has_all insert conflict", "SELECT id FROM docs WHERE has_all(tags, ARRAY['x', 'y'])", "INSERT INTO docs (id, tags, note) VALUES (16, ARRAY['x', 'y'], 'n')", true},
			{"has_all update remove conflict", "SELECT id FROM docs WHERE has_all(tags, ARRAY['x', 'y'])", "UPDATE docs SET tags = ARRAY['y'] WHERE id = 2", true},

			// Empty ARRAY[] edge cases
			{"has_any empty clean non-empty write", "SELECT id FROM docs WHERE has_any(tags, CAST(ARRAY[] AS Array(STRING)))", "INSERT INTO docs (id, tags, note) VALUES (17, ARRAY['x'], 'n')", false},
			{"has_any empty clean empty write", "SELECT id FROM docs WHERE has_any(tags, CAST(ARRAY[] AS Array(STRING)))", "INSERT INTO docs (id, tags, note) VALUES (18, ARRAY[], 'n')", false},
			{"has_all empty conflict", "SELECT id FROM docs WHERE has_all(tags, CAST(ARRAY[] AS Array(STRING)))", "INSERT INTO docs (id, tags, note) VALUES (19, ARRAY[], 'n')", true},

			// NOT has / NOT has_any(empty) / NOT has_all(empty)
			{"NOT has insert non-x conflict", "SELECT id FROM docs WHERE NOT has(tags, 'x')", "INSERT INTO docs (id, tags, note) VALUES (20, ARRAY['y'], 'n')", true},
			{"NOT has insert empty conflict", "SELECT id FROM docs WHERE NOT has(tags, 'x')", "INSERT INTO docs (id, tags, note) VALUES (21, ARRAY[], 'n')", true},
			{"NOT has update removing x conflict", "SELECT id FROM docs WHERE NOT has(tags, 'x')", "UPDATE docs SET tags = ARRAY['y'] WHERE id = 1", true},
			{"NOT has update adding x conflict", "SELECT id FROM docs WHERE NOT has(tags, 'x')", "UPDATE docs SET tags = ARRAY['x', 'y'] WHERE id = 3", true},
			{"NOT has unrelated update on excluded row clean", "SELECT id FROM docs WHERE NOT has(tags, 'x')", "UPDATE docs SET note = 'changed' WHERE id = 1", false},
			{"NOT has_any empty conflict", "SELECT id FROM docs WHERE NOT has_any(tags, CAST(ARRAY[] AS Array(STRING)))", "INSERT INTO docs (id, tags, note) VALUES (22, ARRAY['y'], 'n')", true},
			{"NOT has_all empty clean", "SELECT id FROM docs WHERE NOT has_all(tags, CAST(ARRAY[] AS Array(STRING)))", "INSERT INTO docs (id, tags, note) VALUES (23, ARRAY['y'], 'n')", false},
		} {
			cl.batch(t, sqlStep("TRUNCATE TABLE docs"), sqlStep(seed))
			cl.checkBoth(t, "EXPLAIN "+tc.query, nil, explainColumns, tagExplain, true)

			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep(tc.query))
			logID++
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(logID)))
			cl.batch(t, sqlStep(tc.write))
			if tc.conflict {
				wantError(t, tc.name, tx.commit(t), connect.CodeAborted, "TX_CONFLICT", tagMeta)
			} else if got := tx.commit(t); got.code != 0 {
				t.Fatalf("%s: commit = %v, want committed", tc.name, got)
			}
		}
	}))
}

// Multi-hop nullable LINK navigation records target PK reads only for hops that
// are actually traversed. When hop 1 is NULL, zero locks are recorded on the
// downstream tables; when hop 2 is NULL, zero locks are recorded on the third
// table; when populated, only the followed target rows conflict with exact
// path metadata; and reading only the target PK (.id) records no read on the
// target table.
func TestMultiHopNullableLinkPathOCCPrecision(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE c (id INT64, name STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE b (id INT64, c_id Nullable(INT64), name STRING, PRIMARY KEY (id), LINK c (c_id) TO c ENFORCED, INDEX (c_id))"),
			sqlStep("CREATE TABLE a (id INT64, b_id Nullable(INT64), PRIMARY KEY (id), LINK b (b_id) TO b ENFORCED, INDEX (b_id))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		cl.batch(t,
			sqlStep("INSERT INTO c (id, name) VALUES (20, 'c20'), (21, 'c21')"),
			sqlStep("INSERT INTO b (id, c_id, name) VALUES (10, 20, 'b10'), (11, NULL, 'b11')"),
			sqlStep("INSERT INTO a (id, b_id) VALUES (1, NULL), (2, 10), (3, 11)"),
		)

		// Verify EXPLAIN for full 2-hop read vs PK-only terminal step.
		cl.checkBoth(t, "EXPLAIN SELECT a.b.c.name FROM a WHERE a.id = 2", nil, explainColumns, []*osmiav1.Row{
			readAs("a", "a", "id"),
			readAs("a.b", "b", "id"),
			readAs("a.b.c", "c", "id"),
		}, true)
		cl.checkBoth(t, "EXPLAIN SELECT a.b.c.id FROM a WHERE a.id = 2", nil, explainColumns, []*osmiav1.Row{
			readAs("a", "a", "id"),
			readAs("a.b", "b", "id"),
		}, true)

		logID := int64(0)
		runCase := func(name, query string, writes []string, wantConflict map[string]string) {
			t.Helper()
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep(query))
			logID++
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(logID)))
			for _, w := range writes {
				cl.batch(t, sqlStep(w))
			}
			if wantConflict != nil {
				wantError(t, name, tx.commit(t), connect.CodeAborted, "TX_CONFLICT", wantConflict)
			} else if got := tx.commit(t); got.code != 0 {
				t.Fatalf("%s: commit = %v, want committed", name, got)
			}
		}

		// 1. Hop 1 is NULL (a.id = 1): zero locks on b and c.
		runCase("NULL hop 1 ignores writes to b and c",
			"SELECT a.b.c.name FROM a WHERE a.id = 1",
			[]string{
				"UPDATE b SET name = 'b10-v1' WHERE id = 10",
				"UPDATE b SET name = 'b11-v1' WHERE id = 11",
				"UPDATE c SET name = 'c20-v1' WHERE id = 20",
				"UPDATE c SET name = 'c21-v1' WHERE id = 21",
			}, nil)
		runCase("NULL hop 1 still conflicts on a(1)",
			"SELECT a.b.c.name FROM a WHERE a.id = 1",
			[]string{"UPDATE a SET b_id = 10 WHERE id = 1"},
			readMetadata("public.a", "PRIMARY_KEY", "", "id", "a"))

		// 2. Hop 2 is NULL (a.id = 3 -> b(11) -> NULL): zero locks on c, b(10) free, b(11) conflicts.
		runCase("NULL hop 2 ignores writes to c and unvisited b",
			"SELECT a.b.c.name FROM a WHERE a.id = 3",
			[]string{
				"UPDATE c SET name = 'c20-v2' WHERE id = 20",
				"UPDATE b SET name = 'b10-v2' WHERE id = 10",
			}, nil)
		runCase("NULL hop 2 conflicts on visited b(11)",
			"SELECT a.b.c.name FROM a WHERE a.id = 3",
			[]string{"UPDATE b SET name = 'b11-v2' WHERE id = 11"},
			readMetadata("public.b", "PRIMARY_KEY", "", "id", "a.b"))

		// 3. Populated 2-hop path (a.id = 2 -> b(10) -> c(20)): c(21) free, c(20) and b(10) conflict with exact paths.
		runCase("populated 2-hop ignores unvisited c(21)",
			"SELECT a.b.c.name FROM a WHERE a.id = 2",
			[]string{"UPDATE c SET name = 'c21-v2' WHERE id = 21"}, nil)
		runCase("populated 2-hop conflicts on c(20)",
			"SELECT a.b.c.name FROM a WHERE a.id = 2",
			[]string{"UPDATE c SET name = 'c20-v3' WHERE id = 20"},
			readMetadata("public.c", "PRIMARY_KEY", "", "id", "a.b.c"))
		runCase("populated 2-hop conflicts on b(10)",
			"SELECT a.b.c.name FROM a WHERE a.id = 2",
			[]string{"UPDATE b SET name = 'b10-v3' WHERE id = 10"},
			readMetadata("public.b", "PRIMARY_KEY", "", "id", "a.b"))

		// 4. PK-only terminal step (.c.id) does not read table c.
		runCase("PK-only terminal step ignores write to c(20)",
			"SELECT a.b.c.id FROM a WHERE a.id = 2",
			[]string{"UPDATE c SET name = 'c20-v4' WHERE id = 20"}, nil)
		runCase("PK-only terminal step still conflicts on b(10)",
			"SELECT a.b.c.id FROM a WHERE a.id = 2",
			[]string{"UPDATE b SET name = 'b10-v4' WHERE id = 10"},
			readMetadata("public.b", "PRIMARY_KEY", "", "id", "a.b"))
	}))
}

// Uncorrelated WHERE col IN (SELECT ...) dynamically narrows the outer
// secondary bitmap index to the subquery's returned non-null values while
// keeping OCC on the subquery's own read. When the subquery returns no rows or
// only NULL, zero point lookups are recorded on the outer table.
func TestUncorrelatedInSubqueryDynamicBitmapOCCPrecision(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE s (id INT64, tag STRING, x Nullable(INT64), PRIMARY KEY (id), INDEX (tag))"),
			sqlStep("CREATE TABLE t (id INT64, k INT64, v STRING, PRIMARY KEY (id), INDEX (k))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		cl.batch(t,
			sqlStep("INSERT INTO s (id, tag, x) VALUES (1, 'hot', 10), (2, 'hot', 20), (3, 'cold', 30), (4, 'nullonly', NULL)"),
			sqlStep("INSERT INTO t (id, k, v) VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')"),
		)

		const hotSQL = "SELECT t.id FROM t WHERE t.k IN (SELECT s.x FROM s WHERE s.tag = 'hot')"
		const emptySQL = "SELECT t.id FROM t WHERE t.k IN (SELECT s.x FROM s WHERE s.tag = 'empty')"
		const nullSQL = "SELECT t.id FROM t WHERE t.k IN (SELECT s.x FROM s WHERE s.tag = 'nullonly')"

		wantExplain := []*osmiav1.Row{
			keyRead("t", "INDEX", "k", "k"),
			keyRead("s", "INDEX", "tag", "tag"),
		}
		for _, q := range []string{hotSQL, emptySQL, nullSQL} {
			cl.checkBoth(t, "EXPLAIN "+q, nil, explainColumns, wantExplain, true)
		}

		tMeta := readMetadata("public.t", "INDEX", "k", "k", "t")
		sMeta := readMetadata("public.s", "INDEX", "tag", "tag", "s")

		logID := int64(0)
		for _, tc := range []struct {
			name  string
			query string
			write string
			want  map[string]string
		}{
			// Non-empty subquery ({10, 20})
			{"non-empty outer non-matching k commits", hotSQL, "INSERT INTO t (id, k, v) VALUES (10, 30, 'd')", nil},
			{"non-empty outer matching k conflicts", hotSQL, "INSERT INTO t (id, k, v) VALUES (11, 20, 'e')", tMeta},
			{"non-empty subquery non-matching tag commits", hotSQL, "INSERT INTO s (id, tag, x) VALUES (10, 'cold', 10)", nil},
			{"non-empty subquery matching tag conflicts", hotSQL, "INSERT INTO s (id, tag, x) VALUES (11, 'hot', 30)", sMeta},

			// Empty subquery (0 rows -> 0 outer point lookups)
			{"empty subquery outer write commits", emptySQL, "INSERT INTO t (id, k, v) VALUES (12, 10, 'f')", nil},
			{"empty subquery matching tag conflicts", emptySQL, "INSERT INTO s (id, tag, x) VALUES (12, 'empty', 10)", sMeta},

			// NULL-only subquery ([NULL] -> 0 outer point lookups)
			{"NULL-only subquery outer write commits", nullSQL, "INSERT INTO t (id, k, v) VALUES (13, 10, 'g')", nil},
			{"NULL-only subquery matching tag conflicts", nullSQL, "INSERT INTO s (id, tag, x) VALUES (13, 'nullonly', 10)", sMeta},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep(tc.query))
			logID++
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(logID)))
			cl.batch(t, sqlStep(tc.write))
			if tc.want != nil {
				wantError(t, tc.name, tx.commit(t), connect.CodeAborted, "TX_CONFLICT", tc.want)
			} else if got := tx.commit(t); got.code != 0 {
				t.Fatalf("%s: commit = %v, want committed", tc.name, got)
			}
		}
	}))
}

// A read by IS NOT DISTINCT FROM or by has(<array>, <column>) on an indexed
// column reads the entries of its values alone: the entries of the value,
// or of NULL, or of each element of the Array. So does a page of a read in
// the order of the index. A commit of a row with another value does not
// conflict with it, and a commit of a row with one of its values does.
func TestNullSafeAndArrayReadsConflictOnlyWithTheirValues(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE d (id INT64, s Nullable(STRING), PRIMARY KEY (id), INDEX (s))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		cl.batch(t, sqlStep("INSERT INTO d (id, s) VALUES (1, 'a'), (2, NULL), (3, 'b')"))
		next := int64(100)
		const paged = "SELECT id FROM d WHERE s IS NOT DISTINCT FROM $p1 ORDER BY s, id"
		for _, tc := range []struct {
			read     string
			params   []*osmiav1.Value
			write    string
			conflict bool
		}{
			{paged, []*osmiav1.Value{stringValue("b")}, "'a'", false},
			{paged, []*osmiav1.Value{stringValue("b")}, "'c'", false},
			{paged, []*osmiav1.Value{stringValue("b")}, "'b'", true},
			{paged, []*osmiav1.Value{nullValue()}, "'c'", false},
			{paged, []*osmiav1.Value{nullValue()}, "NULL", true},
			{"SELECT id FROM d WHERE s IS NOT DISTINCT FROM $p1", []*osmiav1.Value{stringValue("a")}, "'c'", false},
			{"SELECT id FROM d WHERE s IS NOT DISTINCT FROM $p1", []*osmiav1.Value{stringValue("a")}, "'a'", true},
			{"SELECT id FROM d WHERE s IS NOT DISTINCT FROM $p1", []*osmiav1.Value{nullValue()}, "'a'", false},
			{"SELECT id FROM d WHERE s IS NOT DISTINCT FROM $p1", []*osmiav1.Value{nullValue()}, "NULL", true},
			{"SELECT id FROM d WHERE has($p1, s)", []*osmiav1.Value{arrayValue(stringValue("a"), stringValue("b"))}, "'c'", false},
			{"SELECT id FROM d WHERE has($p1, s)", []*osmiav1.Value{arrayValue(stringValue("a"), stringValue("b"))}, "'b'", true},
			{"SELECT id FROM d WHERE has($p1, s)", []*osmiav1.Value{arrayValue()}, "'a'", false},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			step := sqlStep(tc.read, tc.params...)
			if tc.read == paged {
				step = pageStep(tc.read, 5, "", tc.params...)
			}
			tx.run(t, step)
			next++
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(next)))
			cl.batch(t, sqlStep("INSERT INTO d (id, s) VALUES ($p1, "+tc.write+")", int64Value(next)))
			got := tx.commit(t)
			if conflicted := got.reason == "TX_CONFLICT"; conflicted != tc.conflict || got.code != 0 && !conflicted {
				t.Errorf("commit of %s with %v after an insert of %s = %v, want a conflict: %v", tc.read, tc.params, tc.write, got, tc.conflict)
			}
		}
	}))
}

// On a table without single-column indexes, IS NOT DISTINCT FROM and
// has(<array>, <column>) on the column of the primary key or of a unique
// constraint read by that key, as '=' and IN do: EXPLAIN shows the key
// with the column, and the read takes the keys of its values alone. IS NOT
// DISTINCT FROM with NULL takes the rows whose column is NULL, which the
// primary key has none of. A commit of a row with another value does not
// conflict with the read, and a commit of a row with one of its values
// does.
func TestNullSafeAndArrayReadsOfAKeyConflictOnlyWithTheirValues(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE k (id INT64, u Nullable(STRING), PRIMARY KEY (id), CONSTRAINT k_u UNIQUE (u))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		cl.batch(t, sqlStep("INSERT INTO k (id, u) VALUES (1, 'a'), (2, NULL), (3, 'b')"))
		ids := func(vs ...int64) *osmiav1.Value {
			out := make([]*osmiav1.Value, len(vs))
			for i, v := range vs {
				out[i] = int64Value(v)
			}
			return arrayValue(out...)
		}
		pk, unique := readOf("k", "id"), keyRead("k", "UNIQUE", "k_u", "u")
		next := int64(100)
		for _, tc := range []struct {
			read     string
			param    *osmiav1.Value
			explain  *osmiav1.Row
			rows     []int64
			write    string
			conflict bool
		}{
			{"SELECT id FROM k WHERE id IS NOT DISTINCT FROM $p1", int64Value(1), pk, []int64{1}, "INSERT INTO k (id, u) VALUES ($p1, 'p1')", false},
			{"SELECT id FROM k WHERE $p1 IS NOT DISTINCT FROM id", int64Value(1), pk, []int64{1}, "UPDATE k SET u = 'a1' WHERE id = 1", true},
			{"SELECT id FROM k WHERE id IS NOT DISTINCT FROM $p1", nullValue(), pk, nil, "INSERT INTO k (id, u) VALUES ($p1, 'p2')", false},
			{"SELECT id FROM k WHERE has($p1, id)", ids(1, 3), pk, []int64{1, 3}, "INSERT INTO k (id, u) VALUES ($p1, 'p3')", false},
			{"SELECT id FROM k WHERE has($p1, id)", ids(1, 3), pk, []int64{1, 3}, "UPDATE k SET u = 'b1' WHERE id = 3", true},
			{"SELECT id FROM k WHERE u IS NOT DISTINCT FROM $p1", stringValue("b1"), unique, []int64{3}, "INSERT INTO k (id, u) VALUES ($p1, 'c')", false},
			{"SELECT id FROM k WHERE $p1 IS NOT DISTINCT FROM u", nullValue(), unique, []int64{2}, "INSERT INTO k (id, u) VALUES ($p1, 'd')", false},
			{"SELECT id FROM k WHERE u IS NOT DISTINCT FROM $p1", nullValue(), unique, []int64{2}, "INSERT INTO k (id, u) VALUES ($p1, NULL)", true},
			{"SELECT id FROM k WHERE has($p1, u)", arrayValue(stringValue("a1"), stringValue("z")), unique, []int64{1}, "INSERT INTO k (id, u) VALUES ($p1, 'e')", false},
			{"SELECT id FROM k WHERE has($p1, u)", arrayValue(stringValue("a1"), stringValue("f")), unique, []int64{1}, "INSERT INTO k (id, u) VALUES ($p1, 'f')", true},
		} {
			got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "EXPLAIN " + tc.read, Params: paramsOf(tc.param)})
			if got.code != 0 {
				t.Fatalf("Query of EXPLAIN %s = %v, want the rows", tc.read, got)
			}
			checkRowSet(t, "EXPLAIN "+tc.read, res.GetColumns(), res.GetRows(), explainColumns, []*osmiav1.Row{tc.explain}, true)
			tx := cl.begin(t, &osmiav1.BeginTx{})
			if rows := rowInt64s(tx.run(t, sqlStep(tc.read, tc.param)).GetRows().GetRows(), 0); !slices.Equal(rows, tc.rows) {
				t.Errorf("%s with %v = %v, want %v", tc.read, tc.param, rows, tc.rows)
			}
			next++
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(next)))
			write := sqlStep(tc.write)
			if strings.Contains(tc.write, "$p1") {
				write = sqlStep(tc.write, int64Value(next))
			}
			cl.batch(t, write)
			got = tx.commit(t)
			if conflicted := got.reason == "TX_CONFLICT"; conflicted != tc.conflict || got.code != 0 && !conflicted {
				t.Errorf("commit of %s with %v after %s = %v, want a conflict: %v", tc.read, tc.param, tc.write, got, tc.conflict)
			}
		}
	}))
}

// IS NOT DISTINCT FROM and has(<array>, <column>) on the columns of a
// primary key narrow its range together with the other conditions on its
// columns, as '=' and IN do, also when a single-column index takes part in
// the read. EXPLAIN shows the primary key with the columns of the
// conditions, and no index of a column of the key. The read takes the keys
// of the values alone: a commit of a row out of the range of the key does
// not conflict with the read, and a commit that changes a row that the read
// returns does.
func TestNullSafeAndArrayConditionsNarrowAPrimaryKeyWithAnIndex(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE ab (a INT64, b INT64, c STRING, PRIMARY KEY (a, b), INDEX (c))"),
			sqlStep("CREATE TABLE abi (a INT64, b INT64, c STRING, PRIMARY KEY (a, b), INDEX (b), INDEX (c))"),
			sqlStep("CREATE TABLE one (a INT64, c STRING, PRIMARY KEY (a), INDEX (c))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		cl.batch(t,
			sqlStep("INSERT INTO ab (a, b, c) VALUES (1, 2, 'x'), (1, 3, 'x')"),
			sqlStep("INSERT INTO abi (a, b, c) VALUES (1, 2, 'x'), (1, 3, 'x'), (2, 2, 'x')"),
			sqlStep("INSERT INTO one (a, c) VALUES (1, 'x'), (2, 'x')"),
		)
		reads := func(table string, cols ...string) []*osmiav1.Row {
			return []*osmiav1.Row{readOf(table, cols...), keyRead(table, "INDEX", "c", "c")}
		}
		next := int64(100)
		for _, tc := range []struct {
			read     string
			explain  []*osmiav1.Row
			rows     []int64
			write    string
			conflict bool
		}{
			{"SELECT b FROM ab WHERE a IS NOT DISTINCT FROM 1 AND b = 2 AND c = 'x'", reads("ab", "a", "b"), []int64{2}, "INSERT INTO ab (a, b, c) VALUES (1, $p1, 'y')", false},
			{"SELECT b FROM ab WHERE a IS NOT DISTINCT FROM 1 AND b = 2 AND c = 'x'", reads("ab", "a", "b"), []int64{2}, "UPDATE ab SET c = 'z' WHERE a = 1 AND b = 2", true},
			{"SELECT b FROM abi WHERE a = 1 AND b IS NOT DISTINCT FROM 2 AND c = 'x'", reads("abi", "a", "b"), []int64{2}, "INSERT INTO abi (a, b, c) VALUES ($p1, 2, 'y')", false},
			{"SELECT b FROM abi WHERE a = 1 AND has(ARRAY[2, 3], b) AND c = 'x'", reads("abi", "a", "b"), []int64{2, 3}, "INSERT INTO abi (a, b, c) VALUES ($p1, 3, 'y')", false},
			{"SELECT b FROM abi WHERE a = 1 AND has(ARRAY[2, 3], b) AND c = 'x'", reads("abi", "a", "b"), []int64{2, 3}, "UPDATE abi SET c = 'z' WHERE a = 1 AND b = 3", true},
			{"SELECT a FROM one WHERE a IS NOT DISTINCT FROM 1 AND a > 0 AND c = 'x'", reads("one", "a"), []int64{1}, "INSERT INTO one (a, c) VALUES ($p1, 'y')", false},
			{"SELECT a FROM one WHERE a IS NOT DISTINCT FROM 1 AND a > 0 AND c = 'x'", reads("one", "a"), []int64{1}, "UPDATE one SET c = 'z' WHERE a = 1", true},
		} {
			got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "EXPLAIN " + tc.read})
			if got.code != 0 {
				t.Fatalf("Query of EXPLAIN %s = %v, want the rows", tc.read, got)
			}
			checkRowSet(t, "EXPLAIN "+tc.read, res.GetColumns(), res.GetRows(), explainColumns, tc.explain, false)
			tx := cl.begin(t, &osmiav1.BeginTx{})
			if rows := rowInt64s(tx.run(t, sqlStep(tc.read)).GetRows().GetRows(), 0); !slices.Equal(rows, tc.rows) {
				t.Errorf("%s = %v, want %v", tc.read, rows, tc.rows)
			}
			next++
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(next)))
			write := sqlStep(tc.write)
			if strings.Contains(tc.write, "$p1") {
				write = sqlStep(tc.write, int64Value(next))
			}
			cl.batch(t, write)
			got = tx.commit(t)
			if conflicted := got.reason == "TX_CONFLICT"; conflicted != tc.conflict || got.code != 0 && !conflicted {
				t.Errorf("commit of %s after %s = %v, want a conflict: %v", tc.read, tc.write, got, tc.conflict)
			}
		}
	}))
}

// IS NOT DISTINCT FROM gives its column one value, as '=' and IS NULL do.
// So a read by a key whose next columns give the order of ORDER BY is a
// read in the order of the key: EXPLAIN with page_size > 0 shows
// key_ordered = TRUE, and a page reads the keys up to its last row. A commit
// of a row after the page does not conflict with the read of the page, and
// a commit of a row before its first row does. An index on another column
// of the table does not change the read. The next page of IS NOT DISTINCT
// FROM NULL reads the rows after the last row of the page before.
func TestNullSafeConditionGivesAReadInTheOrderOfTheKey(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE plain (id INT64, u Nullable(STRING), PRIMARY KEY (id), CONSTRAINT plain_u UNIQUE (u))"),
			sqlStep("CREATE TABLE pair (a INT64, b INT64, PRIMARY KEY (a, b))"),
			sqlStep("CREATE TABLE indexed (a INT64, b INT64, c STRING, PRIMARY KEY (a, b), INDEX (c))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		cl.batch(t,
			sqlStep("INSERT INTO plain (id, u) VALUES (1, NULL), (2, NULL), (3, 'a')"),
			sqlStep("INSERT INTO pair (a, b) VALUES (1, 1), (1, 2), (1, 3), (2, 1)"),
			sqlStep("INSERT INTO indexed (a, b, c) VALUES (1, 1, 'x'), (1, 2, 'x'), (1, 3, 'x'), (2, 1, 'x')"),
		)
		const byU = "SELECT id FROM plain WHERE u IS NOT DISTINCT FROM $p1 ORDER BY id"
		const byA = "SELECT b FROM pair WHERE a IS NOT DISTINCT FROM $p1 ORDER BY b"
		const byIndexedA = "SELECT b FROM indexed WHERE a IS NOT DISTINCT FROM $p1 ORDER BY b"
		unique, pk := paged(keyRead("plain", "UNIQUE", "plain_u", "u"), true), paged(readOf("pair", "a"), true)
		indexedPK := paged(readOf("indexed", "a"), true)
		next := int64(100)
		for _, tc := range []struct {
			read     string
			param    *osmiav1.Value
			explain  *osmiav1.Row
			rows     []int64
			write    string
			conflict bool
		}{
			{byU, nullValue(), unique, []int64{1}, "INSERT INTO plain (id, u) VALUES ($p1, NULL)", false},
			{byU, nullValue(), unique, []int64{1}, "INSERT INTO plain (id, u) VALUES (0, NULL)", true},
			{byU, stringValue("a"), unique, []int64{3}, "INSERT INTO plain (id, u) VALUES ($p1, 'b')", false},
			{byA, int64Value(1), pk, []int64{1}, "INSERT INTO pair (a, b) VALUES (1, $p1)", false},
			{byA, int64Value(1), pk, []int64{1}, "INSERT INTO pair (a, b) VALUES (1, 0)", true},
			{byIndexedA, int64Value(1), indexedPK, []int64{1}, "INSERT INTO indexed (a, b, c) VALUES (1, $p1, 'y')", false},
			{byIndexedA, int64Value(1), indexedPK, []int64{1}, "INSERT INTO indexed (a, b, c) VALUES (1, 0, 'y')", true},
		} {
			got, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "EXPLAIN " + tc.read, Params: paramsOf(tc.param), PageSize: 1})
			if got.code != 0 {
				t.Fatalf("EXPLAIN %s with page_size = 1 = %v, want the rows", tc.read, got)
			}
			checkRowSet(t, "EXPLAIN "+tc.read+" with page_size = 1", res.GetColumns(), res.GetRows(), explainColumns, []*osmiav1.Row{tc.explain}, true)
			tx := cl.begin(t, &osmiav1.BeginTx{})
			if rows := rowInt64s(tx.run(t, pageStep(tc.read, 1, "", tc.param)).GetRows().GetRows(), 0); !slices.Equal(rows, tc.rows) {
				t.Errorf("the first page of %s with %v = %v, want %v", tc.read, tc.param, rows, tc.rows)
			}
			next++
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(next)))
			write := sqlStep(tc.write)
			if strings.Contains(tc.write, "$p1") {
				write = sqlStep(tc.write, int64Value(next))
			}
			cl.batch(t, write)
			got = tx.commit(t)
			if conflicted := got.reason == "TX_CONFLICT"; conflicted != tc.conflict || got.code != 0 && !conflicted {
				t.Errorf("commit of the first page of %s with %v after %s = %v, want a conflict: %v", tc.read, tc.param, tc.write, got, tc.conflict)
			}
		}
		// The rows of u IS NULL are now 0, 1, 2, and 101.
		for _, tc := range []struct {
			write    *osmiav1.SqlStep
			conflict bool
		}{
			{sqlStep("INSERT INTO plain (id, u) VALUES (200, NULL)"), false},
			{sqlStep("DELETE FROM plain WHERE id = 1"), true},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			first := tx.run(t, pageStep(byU, 1, "", nullValue()))
			if rows := rowInt64s(first.GetRows().GetRows(), 0); !slices.Equal(rows, []int64{0}) || first.GetNextPageToken() == "" {
				t.Fatalf("the first page of %s with NULL = %v next=%q, want [0] with next", byU, rows, first.GetNextPageToken())
			}
			second := tx.run(t, pageStep(byU, 1, first.GetNextPageToken(), nullValue()))
			if rows := rowInt64s(second.GetRows().GetRows(), 0); !slices.Equal(rows, []int64{1}) {
				t.Errorf("the second page of %s with NULL = %v, want [1]", byU, rows)
			}
			next++
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(next)))
			cl.batch(t, tc.write)
			got := tx.commit(t)
			if conflicted := got.reason == "TX_CONFLICT"; conflicted != tc.conflict || got.code != 0 && !conflicted {
				t.Errorf("commit of two pages of %s with NULL after %s = %v, want a conflict: %v", byU, tc.write.GetSql(), got, tc.conflict)
			}
		}
	}))
}
