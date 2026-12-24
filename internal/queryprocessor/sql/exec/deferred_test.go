package exec

import (
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type deferredTestCatalog struct {
	eventsCatalog
	schedule *catalog.Schedule
}

func (c deferredTestCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.PublicID && name == "sc" && c.schedule != nil {
		return c.schedule.Object(), true, nil
	}
	return c.eventsCatalog.Name(ns, name)
}

func (c deferredTestCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if c.schedule != nil && id == c.schedule.ID {
		return c.schedule, true, nil
	}
	return c.eventsCatalog.Descriptor(id)
}

type deferredTestTxn struct {
	*stagedEvents
	emits []logentry.StreamEvent
}

func (d *deferredTestTxn) EmitAsync(_ catalog.ObjectID, _ catalog.ObjectKind, _ string, _, _, _ dberr.Ident, _ keyspace.Tenant, e logentry.StreamEvent) (txn.Emitted, error) {
	d.emits = append(d.emits, e)
	return txn.Emitted{Index: len(d.emits) - 1}, nil
}

func (d *deferredTestTxn) Trigger(_ catalog.ObjectID, _ string, _ dberr.Ident, e logentry.StreamEvent, _ bool, _ int) (txn.Emitted, error) {
	d.emits = append(d.emits, e)
	return txn.Emitted{Index: len(d.emits) - 1}, nil
}

func (d *deferredTestTxn) Emits() int {
	return len(d.events) + len(d.emits)
}

func newDeferredTestTxn(t *testing.T) *deferredTestTxn {
	t.Helper()
	cat := deferredTestCatalog{
		eventsCatalog: newEventsCatalog(t, catalog.KindStream),
		schedule:      &catalog.Schedule{ID: 12},
	}
	base := &stagedEvents{pageTestTxn: newPageTestTxn(cat), taken: map[string]bool{}}
	return &deferredTestTxn{stagedEvents: base}
}

func runDeferredSQL(t *testing.T, tx *deferredTestTxn, sql string, params ...types.Value) Result {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: tx.cat, Reads: tx.cat}, bind.Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	res, err := Execute(tx, newMemAcct(t, nil), plan.Build(bound.Statement), bind.Values(params...), &pageTestLeader{})
	if err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
	return res
}

func deferredFlags(res Result) []bool {
	out := make([]bool, len(res.Columns))
	for i := range res.Columns {
		out[i] = res.IsDeferred(i)
	}
	return out
}

func TestResultDeferredFlags(t *testing.T) {
	// Nil-safe IsDeferred on SELECT, UPDATE, and EXPLAIN.
	_, tableTx := execTableWithNullable(t, [][]types.Value{{types.Int64Value(1), types.StringValue("a"), types.Int64Value(10)}})
	for _, sql := range []string{
		"SELECT id, s FROM t ORDER BY id",
		"UPDATE t SET n = 20 WHERE id = 1 RETURNING id, n",
		"EXPLAIN SELECT id FROM t",
	} {
		res, err := Execute(tableTx, newMemAcct(t, nil), planSQL(t, tableTx, sql, nil, false), nil, &pageTestLeader{})
		if err != nil {
			t.Fatalf("%q: %v", sql, err)
		}
		if res.Deferred != nil {
			t.Errorf("%q: Deferred = %v, want nil", sql, res.Deferred)
		}
		for _, idx := range []int{-1, 0, 1, 99} {
			if res.IsDeferred(idx) {
				t.Errorf("%q: IsDeferred(%d) = true, want false", sql, idx)
			}
		}
	}

	emptyArr := types.ArrayValue(nil)
	badRow := types.ArrayValue([]types.Value{types.StructValue([]types.Value{types.Int64Value(1), types.Int64Value(0)})})

	// All 4 commit-deferred DML paths, including expressions over deferred columns
	// and zero-row outcomes.
	for _, tc := range []struct {
		name   string
		sql    string
		params []types.Value
		want   []bool
		rows   int
	}{
		{
			name: "EMIT INTO explicit cols and expr",
			sql:  "EMIT INTO ev (k) VALUES (1) RETURNING _event_id, _receipt, k, _seq, _emitted_at, _visible_at, _caused_by, _seq + CAST(1 AS UINT64) AS next_seq",
			want: []bool{false, false, false, true, true, true, true, true},
			rows: 1,
		},
		{
			name: "EMIT INTO RETURNING *",
			sql:  "EMIT INTO ev (k) VALUES (1) RETURNING *",
			want: []bool{false, true, true, true, false, false, false, true, false, false, false, false, false, false},
			rows: 1,
		},
		{
			name:   "EMIT INTO zero rows empty unnest",
			sql:    "EMIT INTO ev (k) VALUES (u.k) FROM unnest($p1) AS u(k INT64) RETURNING k, _seq, _seq + CAST(1 AS UINT64) AS next_seq",
			params: []types.Value{emptyArr},
			want:   []bool{false, true, true},
			rows:   0,
		},
		{
			name:   "EMIT INTO zero rows all skipped",
			sql:    "EMIT INTO ev (k, e) VALUES (u.k, 10 / u.d) FROM unnest($p1) AS u(k INT64, d INT64) ON ROW ERROR SKIP RETURNING k, _visible_at",
			params: []types.Value{badRow},
			want:   []bool{false, true},
			rows:   0,
		},
		{
			name: "EMIT ASYNC INTO explicit cols and expr",
			sql:  "EMIT ASYNC INTO ev (k) VALUES (1) RETURNING _event_id, k, _emitted_at, _caused_by, _emitted_at + INTERVAL '1 second' AS next_at",
			want: []bool{false, false, true, true, true},
			rows: 1,
		},
		{
			name:   "EMIT ASYNC INTO zero rows",
			sql:    "EMIT ASYNC INTO ev (k) VALUES (u.k) FROM unnest($p1) AS u(k INT64) RETURNING k, _emitted_at, _caused_by",
			params: []types.Value{emptyArr},
			want:   []bool{false, true, true},
			rows:   0,
		},
		{
			name: "INSERT INTO dead_letters() explicit cols and expr",
			sql:  "INSERT INTO dead_letters(w) (k) VALUES (1) RETURNING _event_id, k, _seq, _emitted_at, _visible_at, _dead_lettered_at, _caused_by, _seq + CAST(1 AS UINT64) AS next_seq",
			want: []bool{false, false, true, true, true, true, true, true},
			rows: 1,
		},
		{
			name:   "INSERT INTO dead_letters() zero rows",
			sql:    "INSERT INTO dead_letters(w) (k) SELECT u.k FROM unnest($p1) AS u(k INT64) RETURNING k, _seq, _dead_lettered_at",
			params: []types.Value{emptyArr},
			want:   []bool{false, true, true},
			rows:   0,
		},
		{
			name: "TRIGGER SCHEDULE with AT",
			sql:  "TRIGGER SCHEDULE sc AT '2026-01-01T00:00:00Z' RETURNING _event_id, _scheduled_at, _seq, _emitted_at, _visible_at, _caused_by, _seq + CAST(1 AS UINT64) AS next_seq",
			want: []bool{false, false, true, true, true, true, true},
			rows: 1,
		},
		{
			name: "TRIGGER SCHEDULE without AT",
			sql:  "TRIGGER SCHEDULE sc RETURNING _event_id, _scheduled_at, _seq, _emitted_at, _visible_at, _caused_by, _scheduled_at + INTERVAL '1 second' AS next_at",
			want: []bool{false, true, true, true, true, true, true},
			rows: 1,
		},
		{
			name: "EMIT INTO non-deferred RETURNING",
			sql:  "EMIT INTO ev (k) VALUES (1) RETURNING _event_id, k",
			want: []bool{false, false},
			rows: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := newDeferredTestTxn(t)
			res := runDeferredSQL(t, tx, tc.sql, tc.params...)
			if len(res.Rows) != tc.rows {
				t.Fatalf("rows = %d, want %d", len(res.Rows), tc.rows)
			}
			if !slices.Equal(res.Deferred, tc.want) {
				t.Errorf("Deferred = %v, want %v", res.Deferred, tc.want)
			}
			if got := deferredFlags(res); !slices.Equal(got, tc.want) {
				t.Errorf("IsDeferred = %v, want %v", got, tc.want)
			}
			if res.IsDeferred(-1) || res.IsDeferred(len(res.Columns)) {
				t.Errorf("out-of-bounds IsDeferred returned true")
			}
			if slices.Contains(tc.want, true) && res.Complete == nil {
				t.Errorf("Complete = nil, want non-nil for deferred columns")
			}
			if tc.rows == 1 && res.Complete != nil {
				now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
				cause1 := [16]byte{0x01, 15: 0xaa}
				cause2 := [16]byte{0x02, 15: 0xbb}
				if err := res.Complete([]commitrequest.AssignedEmit{{Seq: 42, EmittedAt: now, VisibleAt: now}}, [][16]byte{cause1, cause2}); err != nil {
					t.Errorf("Complete: %v", err)
				}
				for colIdx, col := range res.Columns {
					if col.Name != "_caused_by" {
						continue
					}
					v := res.Rows[0][colIdx]
					if elems := v.Elems(); len(elems) != 2 || elems[0].AsUUID() != uuid.UUID(cause1) || elems[1].AsUUID() != uuid.UUID(cause2) {
						t.Errorf("_caused_by = %v, want [%x %x]", v, cause1, cause2)
					}
				}
			}
		})
	}

	// Verify RETURNING * count stays consistent with tick returning columns.
	tx := newDeferredTestTxn(t)
	resWithAt := runDeferredSQL(t, tx, "TRIGGER SCHEDULE sc AT '2026-01-01T00:00:00Z' RETURNING *")
	resNoAt := runDeferredSQL(t, tx, "TRIGGER SCHEDULE sc RETURNING *")
	schedIdx := slices.IndexFunc(resWithAt.Columns, func(c Column) bool { return c.Name == "_scheduled_at" })
	if schedIdx < 0 || resWithAt.IsDeferred(schedIdx) || !resNoAt.IsDeferred(schedIdx) {
		t.Errorf("_scheduled_at (idx %d): withAT=%t, withoutAT=%t; want false, true", schedIdx, resWithAt.IsDeferred(schedIdx), resNoAt.IsDeferred(schedIdx))
	}
}

func TestStandaloneSingleColumnWrappedUnnestExec(t *testing.T) {
	nullInt := func() types.Type {
		n, err := types.NullableOf(types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		return n
	}()
	arrStr, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "n", Type: nullInt},
		{Name: "j", Type: types.Of(types.JSON)},
		{Name: "tags", Type: arrStr},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tx := newPageTestTxn(oneTable{t: tbl})

	// Explicit 1-col Nullable(INT64), JSON, and Array(STRING).
	wrap := func(vals ...types.Value) types.Value {
		elems := make([]types.Value, len(vals))
		for i, v := range vals {
			elems[i] = types.StructValue([]types.Value{v})
		}
		return types.ArrayValue(elems)
	}

	pNull := wrap(types.Int64Value(5), types.Null(), types.Int64Value(9))
	res, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx, "SELECT u.x FROM unnest($p1) AS u(x Nullable(INT64))", []types.Value{pNull}, false), bind.Values(pNull), &pageTestLeader{})
	if err != nil || len(res.Rows) != 3 || res.Rows[0][0].AsInt64() != 5 || !res.Rows[1][0].IsNull() || res.Rows[2][0].AsInt64() != 9 {
		t.Fatalf("Nullable 1-col unnest = (%v, %v)", res.Rows, err)
	}

	// bindUnnestNoCols with quoted uppercase alias AS "BadAlias" preserves alias and unpacks.
	res, err = Execute(tx, newMemAcct(t, nil), planSQL(t, tx, `INSERT INTO t (id, n, j, tags) SELECT 1, "BadAlias", JSON '{}', ARRAY[] FROM unnest($p1) AS "BadAlias"`, []types.Value{wrap(types.Null())}, false), bind.Values(wrap(types.Null())), &pageTestLeader{})
	if err != nil || res.ChangedCount != opt.Some[uint64](1) {
		t.Fatalf("BadAlias unnest insert = (%+v, %v)", res, err)
	}
	jsonDoc := typestest.JSON(`{"k":1}`)
	res, err = Execute(tx, newMemAcct(t, nil), planSQL(t, tx, `INSERT INTO t (id, n, j, tags) SELECT 2, NULL, "BadAlias", ARRAY[] FROM unnest($p1) AS "BadAlias"`, []types.Value{wrap(jsonDoc)}, false), bind.Values(wrap(jsonDoc)), &pageTestLeader{})
	if err != nil || res.ChangedCount != opt.Some[uint64](1) {
		t.Fatalf("BadAlias JSON unnest insert = (%+v, %v)", res, err)
	}
	res, err = Execute(tx, newMemAcct(t, nil), planSQL(t, tx, `INSERT INTO t (id, n, j, tags) SELECT 3, NULL, JSON '{}', "BadAlias" FROM unnest($p1) AS "BadAlias"`, []types.Value{wrap(types.ArrayValue([]types.Value{types.StringValue("a")}))}, false), bind.Values(wrap(types.ArrayValue([]types.Value{types.StringValue("a")}))), &pageTestLeader{})
	if err != nil || res.ChangedCount != opt.Some[uint64](1) {
		t.Fatalf("BadAlias Array unnest insert = (%+v, %v)", res, err)
	}
}
