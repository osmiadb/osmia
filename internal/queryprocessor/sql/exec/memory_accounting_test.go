package exec

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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

// memTable creates a single-table catalog with columns (id INT64 PRIMARY KEY,
// extra columns...) and inserts rows into a fresh pageTestTxn.
func memTable(t *testing.T, cols []catalog.Column, rows [][]types.Value) (*catalog.Table, *pageTestTxn) {
	t.Helper()
	tbl := catalog.NewTable(42)
	idCol, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cols {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	tx := newPageTestTxn(oneTable{t: tbl})
	at := access.Table{Def: tbl}
	for _, row := range rows {
		k, v, err := at.EncodeRow(row)
		if err != nil {
			t.Fatal(err)
		}
		tx.Put(k, v)
	}
	return tbl, tx
}

// planSQL parses, binds, and plans sql against tx's catalog.
func planSQL(t *testing.T, tx *pageTestTxn, sql string, params []types.Value, paginated bool) plan.Plan {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	typs := make([]types.Type, len(params))
	for i, v := range params {
		typ, err := types.TypeOf(v)
		if err != nil {
			t.Fatal(err)
		}
		typs[i] = typ
	}
	c := bind.Catalog{Uses: tx.cat, Reads: tx.cat}
	bound, err := bind.Bind(parsed, c, bind.Request{Params: typs, Query: !paginated, Paginated: paginated})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	return plan.Build(bound)
}

func newMemAcct(t *testing.T, expired func() error) *account.Statement {
	t.Helper()
	if expired == nil {
		expired = func() error { return nil }
	}
	return account.NewRequest(t.Context(), tenant.ID{}, account.User).Transaction(expired).Statement()
}

func wantStatementMemoryLimit(t *testing.T, label string, err error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.SizeLimitExceeded {
		t.Fatalf("%s: err = %v, want SIZE_LIMIT_EXCEEDED(statement_memory)", label, err)
	}
	detail, uerr := connectproto.UnmarshalErrorDetail(e.Wire("t").Details()[0])
	if uerr != nil {
		t.Fatal(uerr)
	}
	if got := detail.(*errdetails.ErrorInfo).GetMetadata()["limit"]; got != "statement_memory" {
		t.Fatalf("%s: limit metadata = %q, want statement_memory", label, got)
	}
}

type sinkRows struct {
	count int
	onRow func(index int, values []types.Value) error
}

func (s *sinkRows) Columns([]Column) error { return nil }

func (s *sinkRows) Row(values []types.Value) error {
	idx := s.count
	s.count++
	if s.onRow != nil {
		return s.onRow(idx, values)
	}
	return nil
}

func liveHeapBytes() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// Synthetic rows from OneRow -> Project -> UNION ALL, CTE projections that
// expand small table rows with computed columns, and IN (<query>) over
// OneRow/UNION ALL must charge working memory and enforce statement_memory.
func TestSyntheticAndExpandedProjectionsChargeWorkingMemory(t *testing.T) {
	chunk := types.StringValue(strings.Repeat("a", 10<<20))
	rows := make([][]types.Value, 8)
	for i := range rows {
		rows[i] = []types.Value{types.Int64Value(int64(i + 1))}
	}
	_, tx := memTable(t, nil, rows)

	// 1. OneRow -> Project -> UNION ALL doubling (8 x 10 MiB = 80 MiB > 64 MiB) -> ORDER BY.
	const oneRowOver = "WITH " +
		"a AS (SELECT ? AS s), " +
		"b AS (SELECT s FROM a UNION ALL SELECT s FROM a), " +
		"c AS (SELECT s FROM b UNION ALL SELECT s FROM b), " +
		"d AS (SELECT s FROM c UNION ALL SELECT s FROM c) " +
		"SELECT s FROM d ORDER BY s"
	acct := newMemAcct(t, nil)
	err := Stream(tx, acct, planSQL(t, tx, oneRowOver, []types.Value{chunk}, false), []types.Value{chunk}, &pageTestLeader{}, &sinkRows{})
	wantStatementMemoryLimit(t, "OneRow UNION ALL Sort 80 MiB", err)

	// 4 x 10 MiB = 40 MiB <= 64 MiB succeeds and charges >= 40 MiB.
	const oneRowUnder = "WITH " +
		"a AS (SELECT ? AS s), " +
		"b AS (SELECT s FROM a UNION ALL SELECT s FROM a), " +
		"c AS (SELECT s FROM b UNION ALL SELECT s FROM b) " +
		"SELECT s FROM c ORDER BY s"
	acct = newMemAcct(t, nil)
	sink := &sinkRows{}
	if err := Stream(tx, acct, planSQL(t, tx, oneRowUnder, []types.Value{chunk}, false), []types.Value{chunk}, &pageTestLeader{}, sink); err != nil {
		t.Fatalf("OneRow UNION ALL Sort 40 MiB failed: %v", err)
	}
	if sink.count != 4 || acct.Memory() < 4*(10<<20) {
		t.Fatalf("OneRow UNION ALL Sort 40 MiB: count=%d memory=%d, want 4 and >= %d", sink.count, acct.Memory(), 4*(10<<20))
	}

	// 2. CTE projecting a 10 MiB computed string over 8 tiny 1-col table rows -> ORDER BY.
	const cteOver = "WITH c AS (SELECT id, ? || CAST(id AS STRING) AS big FROM t) SELECT id, big FROM c ORDER BY big"
	acct = newMemAcct(t, nil)
	err = Stream(tx, acct, planSQL(t, tx, cteOver, []types.Value{chunk}, false), []types.Value{chunk}, &pageTestLeader{}, &sinkRows{})
	wantStatementMemoryLimit(t, "CTE expanded projection Sort 80 MiB", err)

	// 3. IN (<query>) over OneRow/UNION ALL producing 8 distinct 10 MiB values.
	const inOver = "WITH " +
		"a AS (SELECT ? AS s), " +
		"b AS (SELECT s || '1' AS s FROM a UNION ALL SELECT s || '2' AS s FROM a), " +
		"c AS (SELECT s || '3' AS s FROM b UNION ALL SELECT s || '4' AS s FROM b), " +
		"d AS (SELECT s || '5' AS s FROM c UNION ALL SELECT s || '6' AS s FROM c) " +
		"SELECT id FROM t WHERE id = 1 AND 'none' IN (SELECT s FROM d)"
	acct = newMemAcct(t, nil)
	err = Stream(tx, acct, planSQL(t, tx, inOver, []types.Value{chunk}, false), []types.Value{chunk}, &pageTestLeader{}, &sinkRows{})
	wantStatementMemoryLimit(t, "OneRow UNION ALL IN subquery 80 MiB", err)
}

// Computed ORDER BY expressions (Slot < 0) in both Sort and runHeapPage must
// charge working memory for their evaluated keys, and runHeapPage must release
// computed key bytes symmetrically on eviction.
func TestComputedOrderByKeysChargeWorkingMemory(t *testing.T) {
	chunk := types.StringValue(strings.Repeat("k", 10<<20))
	rows := make([][]types.Value, 8)
	for i := range rows {
		rows[i] = []types.Value{types.Int64Value(int64(i + 1))}
	}
	_, tx := memTable(t, nil, rows)

	// 1. Sort with computed ORDER BY expression: 8 x 10 MiB > 64 MiB fails.
	const sortOver = "SELECT id FROM t ORDER BY (? || CAST(id AS STRING))"
	acct := newMemAcct(t, nil)
	err := Stream(tx, acct, planSQL(t, tx, sortOver, []types.Value{chunk}, false), []types.Value{chunk}, &pageTestLeader{}, &sinkRows{})
	wantStatementMemoryLimit(t, "Sort computed ORDER BY key 80 MiB", err)

	// 4 x 10 MiB <= 64 MiB succeeds and charges >= 40 MiB.
	const sortUnder = "SELECT id FROM t WHERE id <= 4 ORDER BY (? || CAST(id AS STRING))"
	acct = newMemAcct(t, nil)
	sink := &sinkRows{}
	if err := Stream(tx, acct, planSQL(t, tx, sortUnder, []types.Value{chunk}, false), []types.Value{chunk}, &pageTestLeader{}, sink); err != nil {
		t.Fatalf("Sort computed ORDER BY key 40 MiB failed: %v", err)
	}
	if sink.count != 4 || acct.Memory() < 4*(10<<20) {
		t.Fatalf("Sort computed ORDER BY key 40 MiB: count=%d memory=%d, want 4 and >= %d", sink.count, acct.Memory(), 4*(10<<20))
	}

	// 2. runHeapPage with computed ORDER BY expression:
	// page_size=7 (maxHeap=8 -> 8 x 10 MiB > 64 MiB) fails.
	const pageSQL = "SELECT id FROM t ORDER BY (? || CAST(id AS STRING)), id"
	p := planSQL(t, tx, pageSQL, []types.Value{chunk}, true)
	acct = newMemAcct(t, nil)
	_, err = StreamPage(tx, acct, p, []types.Value{chunk}, &pageTestLeader{}, PageRequest{Size: 7}, &sinkRows{})
	wantStatementMemoryLimit(t, "runHeapPage computed ORDER BY key 80 MiB", err)
	if acct.Memory() != 0 {
		t.Fatalf("runHeapPage leaked %d bytes on SIZE_LIMIT_EXCEEDED", acct.Memory())
	}

	// page_size=3 (maxHeap=4 -> 4 x 10 MiB <= 64 MiB) across all 8 rows succeeds
	// via eviction and releases all held bytes when done.
	acct = newMemAcct(t, nil)
	sink = &sinkRows{}
	tokens, err := StreamPage(tx, acct, p, []types.Value{chunk}, &pageTestLeader{}, PageRequest{Size: 3}, sink)
	if err != nil {
		t.Fatalf("runHeapPage computed ORDER BY key page_size=3 failed: %v", err)
	}
	if sink.count != 3 || tokens.Next == "" || acct.Memory() != 0 {
		t.Fatalf("runHeapPage page_size=3: count=%d next=%q memory=%d, want 3, non-empty, 0", sink.count, tokens.Next, acct.Memory())
	}
}

// Measure actual live Go HeapAlloc delta against account.Statement.Memory()
// across every memory-accumulating SQL operator under normal and small-value /
// wide-NULL / empty-container inputs, asserting bounded ratios so regressions
// fail deterministically.
func TestWorkingMemoryHeapAmplificationByOperator(t *testing.T) {
	const (
		smallN = 8000
		wideN  = 200
		wideC  = 100
	)

	// Build a small 1-col PK table (id INT64) and a 100-col NULL-heavy table.
	smallRows := make([][]types.Value, smallN)
	for i := range smallRows {
		smallRows[i] = []types.Value{types.Int64Value(int64(smallN - i))}
	}
	_, smallTx := memTable(t, nil, smallRows)

	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	wideCols := make([]catalog.Column, wideC-1)
	for i := range wideCols {
		wideCols[i] = catalog.Column{Name: fmt.Sprintf("c%d", i+1), Type: nullInt}
	}
	wideRows := make([][]types.Value, wideN)
	for i := range wideRows {
		r := make([]types.Value, wideC)
		r[0] = types.Int64Value(int64(wideN - i))
		for j := 1; j < wideC; j++ {
			r[j] = types.Null()
		}
		wideRows[i] = r
	}
	_, wideTx := memTable(t, wideCols, wideRows)

	// Nested empty Array(INT64) table for Distinct / Union.
	arrInt, err := types.ArrayOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	arrRows := make([][]types.Value, smallN)
	for i := range arrRows {
		arrRows[i] = []types.Value{types.Int64Value(int64(i + 1)), types.ArrayValue(nil)}
	}
	_, arrTx := memTable(t, []catalog.Column{{Name: "a", Type: arrInt}}, arrRows)

	// 256-field Struct (id + 255 NULL fields) table for Sort / Distinct.
	const structFields = 256
	sFields := make([]types.Field, structFields)
	sFields[0] = types.Field{Name: "f0", Type: types.Of(types.Int64)}
	for i := 1; i < structFields; i++ {
		sFields[i] = types.Field{Name: fmt.Sprintf("f%d", i), Type: nullInt}
	}
	wideStructType, err := types.StructOf(sFields)
	if err != nil {
		t.Fatal(err)
	}
	structRows := make([][]types.Value, wideN)
	for i := range structRows {
		fv := make([]types.Value, structFields)
		fv[0] = types.Int64Value(int64(wideN - i))
		for j := 1; j < structFields; j++ {
			fv[j] = types.Null()
		}
		structRows[i] = []types.Value{types.Int64Value(int64(wideN - i)), types.StructValue(fv)}
	}
	_, structTx := memTable(t, []catalog.Column{{Name: "s", Type: wideStructType}}, structRows)

	// 1,000-row table for many-groups 20-COUNT(DISTINCT) stress test.
	const distinctGroupsN = 1000
	dgRows := make([][]types.Value, distinctGroupsN)
	for i := range dgRows {
		dgRows[i] = []types.Value{types.Int64Value(int64(i + 1))}
	}
	_, dgTx := memTable(t, nil, dgRows)
	var twentyDistinct strings.Builder
	twentyDistinct.WriteString("SELECT id")
	for i := range 20 {
		fmt.Fprintf(&twentyDistinct, ", count(DISTINCT id) AS d%d", i)
	}
	twentyDistinct.WriteString(" FROM t GROUP BY id")

	type probeCase struct {
		name      string
		tx        *pageTestTxn
		sql       string
		paginated bool
		pageSize  uint32
		prevPage  bool
		collected bool
		// measureAtLast measures peak live heap on the last emitted row (for
		// streaming dedup operators like Distinct/Union) instead of the first.
		measureAtLast bool
		wantRows      int
		// maxAmp is the upper bound on liveHeap / accounted bytes for this
		// operator shape, guarding against uncharged allocations or regressions.
		maxAmp float64
	}

	cases := []probeCase{
		{
			name:     "Sort/small-INT64",
			tx:       smallTx,
			sql:      "SELECT id FROM t ORDER BY -id",
			wantRows: smallN,
			maxAmp:   4,
		},
		{
			name:     "Sort/wide-100-NULL",
			tx:       wideTx,
			sql:      "SELECT id FROM t ORDER BY -id",
			wantRows: wideN,
			maxAmp:   4,
		},
		{
			name:     "Sort/wide-256-null-struct",
			tx:       structTx,
			sql:      "SELECT id, s FROM t ORDER BY -id",
			wantRows: wideN,
			maxAmp:   4,
		},
		{
			name:     "Group/many-groups-count",
			tx:       smallTx,
			sql:      "SELECT id, count(*) AS n FROM t GROUP BY id",
			wantRows: smallN,
			maxAmp:   4,
		},
		{
			name:     "Group/many-groups-20-count-distinct",
			tx:       dgTx,
			sql:      twentyDistinct.String(),
			wantRows: distinctGroupsN,
			maxAmp:   4,
		},
		{
			name:     "Group/single-group-count-distinct",
			tx:       smallTx,
			sql:      "SELECT count(DISTINCT id) AS n FROM t",
			wantRows: 1,
			maxAmp:   4,
		},
		{
			name:     "Group/single-group-percentile",
			tx:       smallTx,
			sql:      "SELECT percentile(id, 0.5) AS p FROM t",
			wantRows: 1,
			maxAmp:   4,
		},
		{
			name:          "Distinct/empty-array-pairs",
			tx:            arrTx,
			sql:           "SELECT DISTINCT id, a FROM t",
			measureAtLast: true,
			wantRows:      smallN,
			maxAmp:        4,
		},
		{
			name:          "Distinct/wide-256-null-struct",
			tx:            structTx,
			sql:           "SELECT DISTINCT id, s FROM t",
			measureAtLast: true,
			wantRows:      wideN,
			maxAmp:        4,
		},
		{
			name:          "Union/dedup-small-INT64",
			tx:            smallTx,
			sql:           "SELECT id FROM t UNION SELECT id FROM t WHERE id = 0",
			measureAtLast: true,
			wantRows:      smallN,
			maxAmp:        4,
		},
		{
			name:     "With/outer-sort",
			tx:       smallTx,
			sql:      "WITH w AS (SELECT id FROM t) SELECT id FROM w ORDER BY -id",
			wantRows: smallN,
			maxAmp:   4,
		},
		{
			name:      "runHeapPage/non-key-order",
			tx:        smallTx,
			sql:       "SELECT id FROM t ORDER BY -id, id",
			paginated: true,
			pageSize:  smallN - 1,
			wantRows:  smallN - 1,
			maxAmp:    4,
		},
		{
			name:      "prevPageToken/reverse-buffer",
			tx:        smallTx,
			sql:       "SELECT id FROM t ORDER BY id",
			paginated: true,
			pageSize:  smallN - 1,
			prevPage:  true,
			wantRows:  smallN - 1,
			maxAmp:    4,
		},
		{
			name:      "Collected/small-INT64",
			tx:        smallTx,
			sql:       "SELECT id FROM t",
			collected: true,
			wantRows:  smallN,
			maxAmp:    4,
		},
		{
			name:      "Collected/wide-100-NULL",
			tx:        wideTx,
			sql:       "SELECT * FROM t",
			collected: true,
			wantRows:  wideN,
			maxAmp:    4,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := planSQL(t, tc.tx, tc.sql, nil, tc.paginated)
			var prevToken string
			if tc.prevPage {
				// First fetch forward page 1 of size smallN-1 so we get a valid
				// Next token, then request 1 row after it and take its Prev token.
				acctSetup := newMemAcct(t, nil)
				tok1, err := StreamPage(tc.tx, acctSetup, p, nil, &pageTestLeader{}, PageRequest{Size: tc.pageSize}, &sinkRows{})
				if err != nil || tok1.Next == "" {
					t.Fatalf("setup forward page 1: tok=%+v err=%v", tok1, err)
				}
				tok2, err := StreamPage(tc.tx, newMemAcct(t, nil), p, nil, &pageTestLeader{}, PageRequest{Size: 1, Token: tok1.Next}, &sinkRows{})
				if err != nil || tok2.Prev == "" {
					t.Fatalf("setup forward page 2: tok=%+v err=%v", tok2, err)
				}
				prevToken = tok2.Prev
			}

			acct := newMemAcct(t, nil)
			before := liveHeapBytes()
			var (
				peakHeap  uint64
				peakAcct  int64
				measured  bool
				rowsCount int
			)

			switch {
			case tc.collected:
				res, err := Execute(tc.tx, acct, p, nil, &pageTestLeader{})
				if err != nil {
					t.Fatalf("Execute failed: %v", err)
				}
				rowsCount = len(res.Rows)
				peakAcct = acct.Memory()
				peakHeap = liveHeapBytes()
				measured = true
				runtime.KeepAlive(res)

			case tc.paginated:
				sink := &sinkRows{
					onRow: func(idx int, _ []types.Value) error {
						if !measured && idx == 0 {
							peakAcct = acct.Memory()
							peakHeap = liveHeapBytes()
							measured = true
						}
						return nil
					},
				}
				_, err := StreamPage(tc.tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: tc.pageSize, Token: prevToken}, sink)
				if err != nil {
					t.Fatalf("StreamPage failed: %v", err)
				}
				rowsCount = sink.count

			default:
				targetIdx := 0
				if tc.measureAtLast {
					targetIdx = tc.wantRows - 1
				}
				sink := &sinkRows{
					onRow: func(idx int, _ []types.Value) error {
						if !measured && idx == targetIdx {
							peakAcct = acct.Memory()
							peakHeap = liveHeapBytes()
							measured = true
						}
						return nil
					},
				}
				if err := Stream(tc.tx, acct, p, nil, &pageTestLeader{}, sink); err != nil {
					t.Fatalf("Stream failed: %v", err)
				}
				rowsCount = sink.count
			}

			if rowsCount != tc.wantRows {
				t.Fatalf("rows = %d, want %d", rowsCount, tc.wantRows)
			}
			if !measured || peakAcct <= 0 {
				t.Fatalf("measured=%v peakAcct=%d, want measured with peakAcct > 0", measured, peakAcct)
			}
			var delta uint64
			if peakHeap > before {
				delta = peakHeap - before
			}
			amp := float64(delta) / float64(peakAcct)
			t.Logf("%s: rows=%d accounted=%d B liveHeapDelta=%d B amplification=%.2fx (bound=%.0fx)",
				tc.name, rowsCount, peakAcct, delta, amp, tc.maxAmp)
			if amp > tc.maxAmp {
				t.Errorf("%s: heap amplification %.2fx (%d B live / %d B accounted) exceeds bound %.0fx",
					tc.name, amp, delta, peakAcct, tc.maxAmp)
			}
		})
	}
}

// Scoped operators must release every held byte back to the baseline when
// aborted mid-stream by an expression error, downstream error, LIMIT stop,
// SIZE_LIMIT_EXCEEDED, or snapshot expiry.
func TestWorkingMemoryZeroLeakOnMidStreamAbortAndError(t *testing.T) {
	rows := make([][]types.Value, 20)
	for i := range rows {
		rows[i] = []types.Value{types.Int64Value(int64(i + 1))}
	}
	_, tx := memTable(t, nil, rows)
	const baseline = 4096

	checkBaseline := func(t *testing.T, label string, acct *account.Statement) {
		t.Helper()
		if acct.Memory() != baseline {
			t.Errorf("%s: acct.Memory() = %d after abort, want baseline %d (leaked %d bytes)",
				label, acct.Memory(), baseline, acct.Memory()-baseline)
		}
		if acct.ActiveScopes() != 0 {
			t.Errorf("%s: acct.ActiveScopes() = %d after abort, want 0", label, acct.ActiveScopes())
		}
	}

	// 1. runHeapPage aborted by mid-scan division by zero in ORDER BY.
	t.Run("runHeapPage/div-by-zero", func(t *testing.T) {
		acct := newMemAcct(t, nil)
		if err := acct.Hold(baseline); err != nil {
			t.Fatal(err)
		}
		p := planSQL(t, tx, "SELECT id FROM t ORDER BY 100 / (id - 10), id", nil, true)
		_, err := StreamPage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 15}, &sinkRows{})
		if reasonOf(err) != reasons.DivisionByZero {
			t.Fatalf("err = %v, want DIVISION_BY_ZERO", err)
		}
		checkBaseline(t, "runHeapPage div-by-zero", acct)
	})

	// 2. runHeapPage aborted by downstream emitter error mid-output.
	t.Run("runHeapPage/emit-error", func(t *testing.T) {
		acct := newMemAcct(t, nil)
		if err := acct.Hold(baseline); err != nil {
			t.Fatal(err)
		}
		p := planSQL(t, tx, "SELECT id FROM t ORDER BY -id, id", nil, true)
		boom := errors.New("downstream closed")
		sink := &sinkRows{onRow: func(idx int, _ []types.Value) error {
			if idx == 3 {
				return boom
			}
			return nil
		}}
		_, err := StreamPage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 15}, sink)
		if !errors.Is(err, boom) {
			t.Fatalf("err = %v, want %v", err, boom)
		}
		checkBaseline(t, "runHeapPage emit-error", acct)
	})

	// 3. prev_page_token reverse buffer aborted mid-emission and on SIZE_LIMIT_EXCEEDED.
	t.Run("prevPageToken/emit-error-and-limit", func(t *testing.T) {
		p := planSQL(t, tx, "SELECT id FROM t ORDER BY id", nil, true)
		tok1, err := StreamPage(tx, newMemAcct(t, nil), p, nil, &pageTestLeader{}, PageRequest{Size: 15}, &sinkRows{})
		if err != nil || tok1.Next == "" {
			t.Fatalf("setup page 1: tok=%+v err=%v", tok1, err)
		}
		tok2, err := StreamPage(tx, newMemAcct(t, nil), p, nil, &pageTestLeader{}, PageRequest{Size: 1, Token: tok1.Next}, &sinkRows{})
		if err != nil || tok2.Prev == "" {
			t.Fatalf("setup page 2: tok=%+v err=%v", tok2, err)
		}

		// Mid-emission error.
		acct := newMemAcct(t, nil)
		if err := acct.Hold(baseline); err != nil {
			t.Fatal(err)
		}
		boom := errors.New("stream canceled")
		sink := &sinkRows{onRow: func(idx int, _ []types.Value) error {
			if idx == 4 {
				return boom
			}
			return nil
		}}
		_, err = StreamPage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 15, Token: tok2.Prev}, sink)
		if !errors.Is(err, boom) {
			t.Fatalf("prevPage emit-error = %v, want %v", err, boom)
		}
		checkBaseline(t, "prevPageToken emit-error", acct)

		// SIZE_LIMIT_EXCEEDED while filling reverse buffer.
		acct = newMemAcct(t, nil)
		pre := account.MemoryMax - 6
		if err := acct.Hold(pre); err != nil {
			t.Fatal(err)
		}
		_, err = StreamPage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 15, Token: tok2.Prev}, &sinkRows{})
		wantStatementMemoryLimit(t, "prevPageToken over limit", err)
		if acct.Memory() != int64(pre) {
			t.Errorf("prevPageToken over limit: acct.Memory() = %d, want %d", acct.Memory(), pre)
		}
	})

	// 4. WithScan holding a Sort aborted by outer LIMIT 1 and by downstream error.
	t.Run("WithScan/limit-and-error", func(t *testing.T) {
		p := planSQL(t, tx, "WITH w AS (SELECT id FROM t ORDER BY -id) SELECT id FROM w LIMIT 1", nil, false)
		acct := newMemAcct(t, nil)
		if err := acct.Hold(baseline); err != nil {
			t.Fatal(err)
		}
		sink := &sinkRows{}
		if err := Stream(tx, acct, p, nil, &pageTestLeader{}, sink); err != nil {
			t.Fatalf("WithScan LIMIT 1 failed: %v", err)
		}
		if sink.count != 1 {
			t.Fatalf("WithScan LIMIT 1 count = %d, want 1", sink.count)
		}
		checkBaseline(t, "WithScan LIMIT 1", acct)

		// Downstream error mid-stream.
		pAll := planSQL(t, tx, "WITH w AS (SELECT id FROM t ORDER BY -id) SELECT id FROM w", nil, false)
		acct = newMemAcct(t, nil)
		if err := acct.Hold(baseline); err != nil {
			t.Fatal(err)
		}
		boom := errors.New("client aborted")
		err := Stream(tx, acct, pAll, nil, &pageTestLeader{}, &sinkRows{onRow: func(idx int, _ []types.Value) error {
			if idx == 2 {
				return boom
			}
			return nil
		}})
		if !errors.Is(err, boom) {
			t.Fatalf("WithScan emit-error = %v, want %v", err, boom)
		}
		checkBaseline(t, "WithScan emit-error", acct)
	})

	// 5. Correlated ARRAY(<query>) and fixed IN (<query>) aborted on SIZE_LIMIT_EXCEEDED.
	t.Run("Subquery/abort-releases-scope", func(t *testing.T) {
		p := planSQL(t, tx, "SELECT id FROM t WHERE id = 1 AND 999 IN (SELECT id FROM t)", nil, false)
		acct := newMemAcct(t, nil)
		pre := account.MemoryMax - 15
		if err := acct.Hold(pre); err != nil {
			t.Fatal(err)
		}
		err := Stream(tx, acct, p, nil, &pageTestLeader{}, &sinkRows{})
		wantStatementMemoryLimit(t, "IN subquery over limit", err)
		if acct.Memory() != int64(pre) {
			t.Errorf("IN subquery over limit: acct.Memory() = %d, want %d", acct.Memory(), pre)
		}

		pArr := planSQL(t, tx, "SELECT ARRAY(SELECT y.id FROM t AS y WHERE y.id <= x.id) FROM t AS x", nil, false)
		acct = newMemAcct(t, nil)
		pre = account.MemoryMax - 10
		if err := acct.Hold(pre); err != nil {
			t.Fatal(err)
		}
		err = Stream(tx, acct, pArr, nil, &pageTestLeader{}, &sinkRows{})
		wantStatementMemoryLimit(t, "correlated ARRAY subquery over limit", err)
		if acct.Memory() != int64(pre) {
			t.Errorf("correlated ARRAY subquery over limit: acct.Memory() = %d, want %d", acct.Memory(), pre)
		}
	})

	// 6. Group.keep (percentile + max) aborted by division by zero and snapshot expiry.
	t.Run("Group.keep/error-and-expiry", func(t *testing.T) {
		p := planSQL(t, tx, "SELECT percentile(100 / (id - 10), 0.5) AS p FROM t", nil, false)
		acct := newMemAcct(t, nil)
		if err := acct.Hold(baseline); err != nil {
			t.Fatal(err)
		}
		err := Stream(tx, acct, p, nil, &pageTestLeader{}, &sinkRows{})
		if reasonOf(err) != reasons.DivisionByZero {
			t.Fatalf("percentile div-by-zero = %v, want DIVISION_BY_ZERO", err)
		}
		checkBaseline(t, "percentile div-by-zero", acct)

		// Snapshot expiry during percentile over 2,500 rows (crosses Pass check).
		many := make([][]types.Value, 2500)
		for i := range many {
			many[i] = []types.Value{types.Int64Value(int64(i + 1))}
		}
		_, manyTx := memTable(t, nil, many)
		expired := errors.New("snapshot expired")
		acct = newMemAcct(t, func() error { return expired })
		if err := acct.Hold(baseline); err != nil {
			t.Fatal(err)
		}
		pExp := planSQL(t, manyTx, "SELECT percentile(id, 0.5) AS p FROM t", nil, false)
		err = Stream(manyTx, acct, pExp, nil, &pageTestLeader{}, &sinkRows{})
		if !errors.Is(err, expired) {
			t.Fatalf("percentile snapshot expired = %v, want %v", err, expired)
		}
		checkBaseline(t, "percentile snapshot expired", acct)
	})
}

// A 256-NULL-field Struct counts all of its field slots in computed_value so
// ARRAY(<query>) of 256-NULL-field Structs hits the 32 MiB computed_value
// limit instead of amplifying thousands of times in Go heap memory.
func TestWideNullStructComputedValueLimit(t *testing.T) {
	const structFields = 256
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	fields := make([]types.Field, structFields)
	for i := range fields {
		fields[i] = types.Field{Name: fmt.Sprintf("f%d", i), Type: nullInt}
	}
	structType, err := types.StructOf(fields)
	if err != nil {
		t.Fatal(err)
	}
	allNull := make([]types.Value, structFields)
	for i := range allNull {
		allNull[i] = types.Null()
	}
	sv := types.StructValue(allNull)
	oneStructBytes := access.ValueMemorySize(sv)
	if want := (1 + structFields) * access.ValueSlotBytes; oneStructBytes != want {
		t.Fatalf("ValueMemorySize(256-NULL Struct) = %d, want %d", oneStructBytes, want)
	}
	// Exact boundary: fitCount elements fit in 32 MiB (computed_value), and
	// fitCount+1 elements exceed 32 MiB.
	const computedMax = 32 << 20
	fitCount := (computedMax - access.ValueSlotBytes) / oneStructBytes
	rows := make([][]types.Value, fitCount+1)
	for i := range rows {
		rows[i] = []types.Value{types.Int64Value(int64(i + 1)), sv}
	}
	_, tx := memTable(t, []catalog.Column{{Name: "s", Type: structType}}, rows)

	atSQL := fmt.Sprintf("SELECT length(ARRAY(SELECT s FROM t WHERE id <= %d)) AS n", fitCount)
	sink := &sinkRows{}
	if err := Stream(tx, newMemAcct(t, nil), planSQL(t, tx, atSQL, nil, false), nil, &pageTestLeader{}, sink); err != nil {
		t.Fatalf("ARRAY of %d 256-NULL Structs failed: %v", fitCount, err)
	}
	if sink.count != 1 {
		t.Fatalf("ARRAY of %d 256-NULL Structs returned %d rows, want 1", fitCount, sink.count)
	}

	overSQL := fmt.Sprintf("SELECT length(ARRAY(SELECT s FROM t WHERE id <= %d)) AS n", fitCount+1)
	err = Stream(tx, newMemAcct(t, nil), planSQL(t, tx, overSQL, nil, false), nil, &pageTestLeader{}, &sinkRows{})
	wantComputedValueLimit(t, fmt.Sprintf("ARRAY of %d 256-NULL Structs", fitCount+1), err)
}

func wantComputedValueLimit(t *testing.T, label string, err error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.SizeLimitExceeded {
		t.Fatalf("%s: err = %v, want SIZE_LIMIT_EXCEEDED(computed_value)", label, err)
	}
	detail, uerr := connectproto.UnmarshalErrorDetail(e.Wire("t").Details()[0])
	if uerr != nil {
		t.Fatal(uerr)
	}
	if got := detail.(*errdetails.ErrorInfo).GetMetadata()["limit"]; got != "computed_value" {
		t.Fatalf("%s: limit metadata = %q, want computed_value", label, got)
	}
}

// CAST and map_keys must enforce the 32 MiB computed_value limit on their
// produced value: a tiny JSON array of empty objects cast to Array(Struct)
// with 256 nullable fields, a NUL-heavy string cast to JSON, and map_keys
// over a large Map column all hit SIZE_LIMIT_EXCEEDED(computed_value) above
// 32 MiB while succeeding at or below 32 MiB.
func TestCastAndMapKeysEnforceComputedValueLimit(t *testing.T) {
	const (
		computedMax  = 32 << 20
		structFields = 256
	)
	// 1. CAST(JSON AS Array(Struct(f0 Nullable(INT64), ..., f255 Nullable(INT64))))
	oneStructBytes := (1 + structFields) * access.ValueSlotBytes
	fitCount := (computedMax - access.ValueSlotBytes) / oneStructBytes

	var fieldDefs strings.Builder
	for i := range structFields {
		if i > 0 {
			fieldDefs.WriteString(", ")
		}
		fmt.Fprintf(&fieldDefs, "f%d Nullable(INT64)", i)
	}
	castStructSQL := fmt.Sprintf("SELECT length(CAST(? AS Array(Struct(%s)))) AS n", fieldDefs.String())

	makeEmptyObjJSON := func(n int) types.Value {
		var b strings.Builder
		b.WriteByte('[')
		for i := range n {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString("{}")
		}
		b.WriteByte(']')
		return types.JSONValue(b.String())
	}

	_, emptyTx := memTable(t, nil, [][]types.Value{{types.Int64Value(1)}})
	atParam := []types.Value{makeEmptyObjJSON(fitCount)}
	sink := &sinkRows{}
	if err := Stream(emptyTx, newMemAcct(t, nil), planSQL(t, emptyTx, castStructSQL, atParam, false), atParam, &pageTestLeader{}, sink); err != nil {
		t.Fatalf("CAST JSON to %d 256-NULL Structs failed: %v", fitCount, err)
	}
	if sink.count != 1 {
		t.Fatalf("CAST JSON at limit returned %d rows, want 1", sink.count)
	}

	overParam := []types.Value{makeEmptyObjJSON(fitCount + 1)}
	err := Stream(emptyTx, newMemAcct(t, nil), planSQL(t, emptyTx, castStructSQL, overParam, false), overParam, &pageTestLeader{}, &sinkRows{})
	wantComputedValueLimit(t, "CAST JSON to 256-NULL Structs over 32 MiB", err)

	// 2. CAST(ARRAY[STRING] AS JSON) expanding '\x00' -> '\u0000' (6x expansion).
	const castJSONSQL = "SELECT CAST(ARRAY[?] AS JSON) IS NOT NULL AS ok"
	atNul := []types.Value{types.StringValue(strings.Repeat("\x00", 5<<20))}
	sink = &sinkRows{}
	if err := Stream(emptyTx, newMemAcct(t, nil), planSQL(t, emptyTx, castJSONSQL, atNul, false), atNul, &pageTestLeader{}, sink); err != nil {
		t.Fatalf("CAST ARRAY[5 MiB NUL string] to JSON failed: %v", err)
	}
	overNul := []types.Value{types.StringValue(strings.Repeat("\x00", 6<<20))}
	err = Stream(emptyTx, newMemAcct(t, nil), planSQL(t, emptyTx, castJSONSQL, overNul, false), overNul, &pageTestLeader{}, &sinkRows{})
	wantComputedValueLimit(t, "CAST ARRAY[6 MiB NUL string] to JSON over 32 MiB", err)

	// 3. map_keys(m) over a Map(STRING, INT64) column that fits in a 32 MiB row
	// but whose key array exceeds 32 MiB in ValueMemorySize.
	mapType, err := types.MapOf(types.Of(types.String), types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("a", 3294)
	buildMap := func(entries int) types.Value {
		ks := make([]types.Value, entries)
		vs := make([]types.Value, entries)
		for i := range entries {
			ks[i] = types.StringValue(fmt.Sprintf("%06d%s", i, pad))
			vs[i] = types.Int64Value(int64(i))
		}
		mv, err := types.MapValue(ks, vs)
		if err != nil {
			t.Fatal(err)
		}
		return mv
	}
	_, mapTx := memTable(t, []catalog.Column{{Name: "m", Type: mapType}}, [][]types.Value{
		{types.Int64Value(1), buildMap(9000)},
		{types.Int64Value(2), buildMap(10000)},
	})
	const mapKeysAtSQL = "SELECT length(map_keys(m)) AS n FROM t WHERE id = 1"
	sink = &sinkRows{}
	if err := Stream(mapTx, newMemAcct(t, nil), planSQL(t, mapTx, mapKeysAtSQL, nil, false), nil, &pageTestLeader{}, sink); err != nil {
		t.Fatalf("map_keys at 9000 entries failed: %v", err)
	}
	if sink.count != 1 {
		t.Fatalf("map_keys at limit returned %d rows, want 1", sink.count)
	}
	const mapKeysOverSQL = "SELECT length(map_keys(m)) AS n FROM t WHERE id = 2"
	err = Stream(mapTx, newMemAcct(t, nil), planSQL(t, mapTx, mapKeysOverSQL, nil, false), nil, &pageTestLeader{}, &sinkRows{})
	wantComputedValueLimit(t, "map_keys at 10000 entries over 32 MiB", err)
}

// Layer 2 MidScanProbe for Columnar ColBatch decoding, txn.ownMerge batching,
// and vectorized groupColumns / vecCall.values evaluation against
// statement_memory (64 MiB), plus Layer 1 ScopeAudit (ActiveScopes == 0).
func TestColumnarBatchAndVectorGroupMidScanProbe(t *testing.T) {
	ts0, ok := timeval.TimestampFromMicros(1_700_000_000_000_000)
	if !ok {
		t.Fatal("invalid timestamp")
	}

	// 1. MidScanProbe inside ScanTimeBatches: even when storage delivers 64
	//    large 512 KiB rows (32 MiB) in one ColumnarBatch, ScanTimeBatches must
	//    slice and decode bounded sub-batches (<= 2 MiB each) so a single live
	//    ColBatch cannot amplify heap by tens/hundreds of MiB.
	t.Run("ColBatch/bounded-decode-footprint", func(t *testing.T) {
		def := colTable(t)
		const (
			rowCount = 64
			padBytes = 512 << 10
		)
		bigPad := types.StringValue(strings.Repeat("x", padBytes))
		rows := make([][]types.Value, rowCount)
		for i := range rows {
			ts, _ := timeval.TimestampFromMicros(ts0.Micros() + int64(i)*1000)
			rows[i] = []types.Value{types.TimestampValue(ts), types.Int64Value(int64(i)), types.StringValue("k"), bigPad}
		}
		ctx := newColTxn(def, 2048, rows...)
		var (
			maxBatchBytes int
			batches       int
			totalRows     int
		)
		err := access.ScanTimeBatches(ctx, access.Table{Def: def}, access.FullTimeScan, func(b *access.ColBatch) (bool, error) {
			batches++
			var rawBytes int
			for _, i := range b.Sel {
				rawBytes += b.Bytes[i]
				totalRows++
			}
			if rawBytes > maxBatchBytes {
				maxBatchBytes = rawBytes
			}
			return true, nil
		})
		if err != nil {
			t.Fatalf("ScanTimeBatches failed: %v", err)
		}
		if totalRows != rowCount {
			t.Fatalf("totalRows = %d, want %d", totalRows, rowCount)
		}
		const maxAllowed = 2 << 20
		t.Logf("ColBatch MidScanProbe: batches=%d maxBatchRawBytes=%d KiB (bound=%d KiB)", batches, maxBatchBytes>>10, maxAllowed>>10)
		if maxBatchBytes > maxAllowed {
			t.Fatalf("ColBatch MidScanProbe: single batch decoded %d MiB (> %d MiB bound; unbounded ColBatch decoding)", maxBatchBytes>>20, maxAllowed>>20)
		}
	})

	// 2. Vectorized groupColumns + vecCall.values expansion over tiny rows:
	//    128 rows x substring(1 MiB param, 1, n) = 128 MiB > 64 MiB
	//    statement_memory must fail with SIZE_LIMIT_EXCEEDED(statement_memory)
	//    and release all scopes.
	t.Run("groupColumns/vecCall-over-statement-memory", func(t *testing.T) {
		def := colTable(t)
		const nRows = 128
		rows := make([][]types.Value, nRows)
		for i := range rows {
			ts, _ := timeval.TimestampFromMicros(ts0.Micros() + int64(i)*1000)
			rows[i] = []types.Value{types.TimestampValue(ts), types.Int64Value(1 << 20), types.StringValue(fmt.Sprintf("g%d", i%4)), types.Null()}
		}
		ctx := newColTxn(def, 2048, rows...)
		oneMiB := types.StringValue(strings.Repeat("v", 1<<20))
		params := []types.Value{oneMiB}
		p := planSQL(t, ctx.pageTestTxn, "SELECT s, count(substring(?, 1, n)) AS c FROM t GROUP BY s", params, false)

		acct := newMemAcct(t, nil)
		err := Stream(ctx, acct, p, params, &pageTestLeader{}, &sinkRows{})
		wantStatementMemoryLimit(t, "groupColumns vecCall 128 MiB expansion", err)
		if acct.Memory() != 0 || acct.ActiveScopes() != 0 {
			t.Fatalf("after groupColumns SIZE_LIMIT_EXCEEDED: memory=%d activeScopes=%d, want 0, 0", acct.Memory(), acct.ActiveScopes())
		}
	})

	// 3. Vectorized groupColumns under-limit: 32 rows x substring(1 MiB param, 1, n)
	//    = 32 MiB <= 64 MiB succeeds, charges PeakMemory >= 32 MiB, and releases
	//    all scopes cleanly.
	t.Run("groupColumns/vecCall-under-limit-accounts-and-releases", func(t *testing.T) {
		def := colTable(t)
		const nRows = 32
		rows := make([][]types.Value, nRows)
		for i := range rows {
			ts, _ := timeval.TimestampFromMicros(ts0.Micros() + int64(i)*1000)
			rows[i] = []types.Value{types.TimestampValue(ts), types.Int64Value(1 << 20), types.StringValue(fmt.Sprintf("g%d", i%4)), types.Null()}
		}
		ctx := newColTxn(def, 2048, rows...)
		oneMiB := types.StringValue(strings.Repeat("v", 1<<20))
		params := []types.Value{oneMiB}
		p := planSQL(t, ctx.pageTestTxn, "SELECT s, count(substring(?, 1, n)) AS c FROM t GROUP BY s", params, false)

		acct := newMemAcct(t, nil)
		sink := &sinkRows{}
		if err := Stream(ctx, acct, p, params, &pageTestLeader{}, sink); err != nil {
			t.Fatalf("groupColumns 32 MiB failed: %v", err)
		}
		if sink.count != 4 {
			t.Fatalf("groupColumns rows = %d, want 4", sink.count)
		}
		if acct.PeakMemory() < 32<<20 {
			t.Fatalf("groupColumns PeakMemory = %d, want >= %d", acct.PeakMemory(), 32<<20)
		}
		if acct.Memory() != 0 || acct.ActiveScopes() != 0 {
			t.Fatalf("after groupColumns success: memory=%d activeScopes=%d, want 0, 0", acct.Memory(), acct.ActiveScopes())
		}
	})

	// 4. txn.Tx.ScanColumnar ownMerge MidScanProbe: 32 appended rows x 512 KiB
	//    (16 MiB) must flush in bounded byte batches (<= 2 MiB per batch) instead
	//    of buffering all 16 MiB into one ColumnarBatch.
	t.Run("txn.ownMerge/bounded-batch-bytes", func(t *testing.T) {
		def := colTable(t)
		req := account.NewRequest(t.Context(), tenant.ID{}, account.User)
		tx := txn.New(emptySnap{cat: catalog.NewVersions().Take(0)}, nil, req)
		const (
			rowCount = 32
			padBytes = 512 << 10
		)
		bigVal := canonical(def, []types.Value{types.TimestampValue(ts0), types.Int64Value(1), types.StringValue("a"), types.StringValue(strings.Repeat("z", padBytes))})
		appends := make([]txn.Appended, rowCount)
		for i := range appends {
			appends[i] = txn.Appended{Time: ts0.Micros() + int64(i)*1000, Value: bigVal}
		}
		if err := tx.Append(def, appends); err != nil {
			t.Fatalf("tx.Append: %v", err)
		}
		var maxBatchBytes, batches, total int
		err := tx.ScanColumnar(def, txn.ColumnarScan{TimeMin: ts0.Micros(), TimeMax: ts0.Micros() + 1_000_000}, func(b txn.ColumnarBatch) error {
			batches++
			var sz int
			for _, v := range b.Values {
				sz += len(v)
				total++
			}
			if sz > maxBatchBytes {
				maxBatchBytes = sz
			}
			return nil
		})
		if err != nil {
			t.Fatalf("tx.ScanColumnar: %v", err)
		}
		if total != rowCount {
			t.Fatalf("total = %d, want %d", total, rowCount)
		}
		const maxAllowed = 2 << 20
		t.Logf("txn.ownMerge MidScanProbe: batches=%d maxBatchBytes=%d KiB (bound=%d KiB)", batches, maxBatchBytes>>10, maxAllowed>>10)
		if maxBatchBytes > maxAllowed {
			t.Fatalf("txn.ownMerge emitted %d MiB in one batch (> %d MiB bound)", maxBatchBytes>>20, maxAllowed>>20)
		}
	})
}

type emptySnap struct {
	cat *catalog.Version
}

func (emptySnap) LSN() logentry.LSN                                                  { return 0 }
func (emptySnap) Taken() time.Time                                                   { return time.Time{} }
func (s emptySnap) Catalog() *catalog.Version                                        { return s.cat }
func (emptySnap) Check() error                                                       { return nil }
func (emptySnap) Close() error                                                       { return nil }
func (emptySnap) Get([]byte) ([]byte, bool, error)                                   { return nil, false, nil }
func (emptySnap) Scan(_, _ []byte, _ func(key, value []byte) error) error            { return nil }
func (emptySnap) ScanReverse(_, _ []byte, _ func(key, value []byte) error) error     { return nil }
func (emptySnap) Cursor() (txn.Cursor, error)                                        { return nil, nil }
func (emptySnap) StreamEvent(logentry.StreamID, uint64) ([]byte, error)              { return nil, nil }
func (emptySnap) ScanColumnar(txn.ColumnarRead, func(txn.ColumnarBatch) error) error { return nil }
