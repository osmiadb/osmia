package exec

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

const (
	lateWorkPayloadBytes = 16 << 10
	// A 16 KiB payload yields 1 + 16384/1024 = 17 units in one Pass call.
	lateWorkMaxSingleStepUnits = 1 + lateWorkPayloadBytes/latePassUnitBytes
)

func newLateWorkQueueTxn(t *testing.T) *stagedEvents {
	t.Helper()
	nullInt64, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	tbl := catalog.NewTable(7)
	for _, col := range []catalog.Column{
		{Name: "k", Type: types.Of(types.Int64)},
		{Name: "e", Type: nullInt64},
		{Name: "payload", Type: types.Of(types.String)},
	} {
		if _, err := tbl.AddColumn(col.Name, col.Type); err != nil {
			t.Fatal(err)
		}
	}
	q := &catalog.Queue{
		ID: 7,
		Schema: catalog.EventSchema{
			ColumnSchema: catalog.ColumnSchema{
				Columns:     tbl.Columns,
				MaxColumnID: tbl.MaxColumnID,
			},
		},
	}
	return &stagedEvents{
		pageTestTxn: newPageTestTxn(eventsCatalog{p: newEventsCatalog(t, catalog.KindQueue).p, events: q}),
		taken:       map[string]bool{},
	}
}

func runLateWorkSQL(t *testing.T, tx *stagedEvents, sql string, param types.Value) (Result, *account.Statement) {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: tx.cat, Reads: tx.cat}, bind.Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	acct := newMemAcct(t, nil)
	res, err := Execute(tx, acct, plan.Build(bound.Statement), bind.Values(param), &pageTestLeader{})
	if err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
	if res.Complete == nil {
		t.Fatalf("%q: Complete = nil, want non-nil", sql)
	}
	return res, acct
}

func TestWorkLateReturningScaling(t *testing.T) {
	payload := strings.Repeat("a", lateWorkPayloadBytes)
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	makeEmits := func(n int) []commitrequest.AssignedEmit {
		emits := make([]commitrequest.AssignedEmit, n)
		for i := range n {
			emits[i] = commitrequest.AssignedEmit{Seq: 1, EmittedAt: at, VisibleAt: at}
		}
		return emits
	}

	t.Run("bounded_in_discarded_conflict_ignore_rows", func(t *testing.T) {
		sizes := workmeter.Sizes{Small: 10, Large: 100}
		const sql = "EMIT INTO ev (k, e, payload) VALUES (u.k, 1, u.p) VISIBLE AFTER 1h NAMED 'n' || CAST(u.k AS STRING) ON CONFLICT IGNORE FROM unnest($p1) AS u(k INT64, p STRING) RETURNING lower(payload || CAST(_seq AS STRING))"
		workmeter.Check(t, "late returning units", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			tx := newLateWorkQueueTxn(t)
			elems := make([]types.Value, 0, n+1)
			for i := range n {
				name := "n" + strconv.Itoa(i)
				tx.taken[name] = true
				elems = append(elems, types.StructValue([]types.Value{types.Int64Value(int64(i)), types.StringValue(payload)}))
			}
			elems = append(elems, types.StructValue([]types.Value{types.Int64Value(int64(n)), types.StringValue(payload)}))
			res, acct := runLateWorkSQL(t, tx, sql, types.ArrayValue(elems))
			if len(res.Rows) != 1 || len(tx.events) != 1 {
				t.Fatalf("n=%d: rows=%d events=%d, want 1/1", n, len(res.Rows), len(tx.events))
			}
			memBefore := acct.Memory()
			units, err := res.Complete(t.Context(), makeEmits(len(tx.events)), nil)
			if err != nil {
				t.Fatalf("n=%d: Complete: %v", n, err)
			}
			if units <= 0 {
				t.Fatalf("n=%d: lateUnits=%d, want > 0", n, units)
			}
			if got := acct.Memory(); got != memBefore {
				t.Fatalf("n=%d: Memory changed during Complete: %d -> %d", n, memBefore, got)
			}
			if acct.MaxValueBytes() < lateWorkPayloadBytes {
				t.Fatalf("n=%d: MaxValueBytes=%d, want >= %d", n, acct.MaxValueBytes(), lateWorkPayloadBytes)
			}
			return uint64(units)
		})
	})

	t.Run("bounded_in_discarded_row_error_skip_rows", func(t *testing.T) {
		sizes := workmeter.Sizes{Small: 10, Large: 100}
		const sql = "EMIT INTO ev (k, e, payload) VALUES (u.k, 10 / u.d, u.p) FROM unnest($p1) AS u(k INT64, d INT64, p STRING) ON ROW ERROR SKIP RETURNING lower(payload || CAST(_seq AS STRING))"
		workmeter.Check(t, "late returning units", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			tx := newLateWorkQueueTxn(t)
			elems := make([]types.Value, 0, n+1)
			for i := range n {
				elems = append(elems, types.StructValue([]types.Value{types.Int64Value(int64(i)), types.Int64Value(0), types.StringValue(payload)}))
			}
			elems = append(elems, types.StructValue([]types.Value{types.Int64Value(int64(n)), types.Int64Value(1), types.StringValue(payload)}))
			res, _ := runLateWorkSQL(t, tx, sql, types.ArrayValue(elems))
			if len(res.Rows) != 1 || len(tx.events) != 1 || len(res.RowErrors) != n {
				t.Fatalf("n=%d: rows=%d events=%d rowErrors=%d, want 1/1/%d", n, len(res.Rows), len(tx.events), len(res.RowErrors), n)
			}
			units, err := res.Complete(t.Context(), makeEmits(len(tx.events)), nil)
			if err != nil {
				t.Fatalf("n=%d: Complete: %v", n, err)
			}
			if units <= 0 {
				t.Fatalf("n=%d: lateUnits=%d, want > 0", n, units)
			}
			return uint64(units)
		})
	})

	t.Run("bounded_on_context_cancellation", func(t *testing.T) {
		sizes := workmeter.Sizes{Small: 100, Large: 1000}
		const sql = "EMIT INTO ev (k, e, payload) VALUES (u.k, 1, u.p) FROM unnest($p1) AS u(k INT64, p STRING) RETURNING lower(payload || CAST(_seq AS STRING)), _visible_at"
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		workmeter.Check(t, "canceled late returning units", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			tx := newLateWorkQueueTxn(t)
			elems := make([]types.Value, n)
			for i := range n {
				elems[i] = types.StructValue([]types.Value{types.Int64Value(int64(i)), types.StringValue(payload)})
			}
			res, _ := runLateWorkSQL(t, tx, sql, types.ArrayValue(elems))
			units, err := res.Complete(canceledCtx, makeEmits(len(tx.events)), nil)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("n=%d: Complete err = %v, want context.Canceled", n, err)
			}
			const limit = latePassWork + lateWorkMaxSingleStepUnits
			if units <= 0 || units >= limit {
				t.Fatalf("n=%d: canceled lateUnits=%d, want 0 < units < %d", n, units, limit)
			}
			return uint64(units)
		})
	})

	t.Run("linear_in_surviving_rows", func(t *testing.T) {
		sizes := workmeter.Sizes{Small: 10, Large: 100}
		const sql = "EMIT INTO ev (k, e, payload) VALUES (u.k, 1, u.p) FROM unnest($p1) AS u(k INT64, p STRING) RETURNING lower(payload || CAST(_seq AS STRING)), _visible_at, _receipt"
		var small, large uint64
		workmeter.Check(t, "surviving late returning units", sizes, workmeter.Proportional{Factor: 11}, func(n int) uint64 {
			tx := newLateWorkQueueTxn(t)
			elems := make([]types.Value, n)
			for i := range n {
				elems[i] = types.StructValue([]types.Value{types.Int64Value(int64(i)), types.StringValue(payload)})
			}
			res, _ := runLateWorkSQL(t, tx, sql, types.ArrayValue(elems))
			units, err := res.Complete(t.Context(), makeEmits(len(tx.events)), nil)
			if err != nil {
				t.Fatalf("n=%d: Complete: %v", n, err)
			}
			if units <= 0 {
				t.Fatalf("n=%d: lateUnits=%d, want > 0", n, units)
			}
			switch n {
			case sizes.Small:
				small = uint64(units)
			case sizes.Large:
				large = uint64(units)
			}
			return uint64(units)
		})
		if large < 5*small {
			t.Fatalf("large=%d < 5*small=%d; deferred expression work may be hidden or cached", large, 5*small)
		}
	})
}
