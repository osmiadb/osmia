package exec

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	storecursor "github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type rowIDCountingTxn struct {
	*pageTestTxn
	rowIDs uint64
}

func (r *rowIDCountingTxn) TakeRowID(tableID catalog.ObjectID, kt keyspace.Tenant) (uint64, error) {
	r.rowIDs++
	return r.pageTestTxn.TakeRowID(tableID, kt)
}

type checkedRowSnap struct {
	values map[string][]byte
	lsn    logentry.LSN
	taken  time.Time
}

func (*checkedRowSnap) Columnar() (txn.ColumnarReader, bool) { return nil, false }
func (s *checkedRowSnap) Get(key []byte) ([]byte, bool, error) {
	v, ok := s.values[string(key)]
	return bytes.Clone(v), ok, nil
}
func (s *checkedRowSnap) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	for _, k := range slices.Sorted(maps.Keys(s.values)) {
		if k < string(lower) || (upper != nil && k >= string(upper)) {
			continue
		}
		if err := fn([]byte(k), bytes.Clone(s.values[k])); err != nil {
			return err
		}
	}
	return nil
}
func (s *checkedRowSnap) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	ks := slices.Sorted(maps.Keys(s.values))
	for i := len(ks) - 1; i >= 0; i-- {
		k := ks[i]
		if k < string(lower) || (upper != nil && k >= string(upper)) {
			continue
		}
		if err := fn([]byte(k), bytes.Clone(s.values[k])); err != nil {
			return err
		}
	}
	return nil
}
func (s *checkedRowSnap) LSN() logentry.LSN                        { return s.lsn }
func (s *checkedRowSnap) Taken() time.Time                         { return s.taken }
func (s *checkedRowSnap) Catalog() *catalog.Version                { return catalog.NewVersions().Take(0) }
func (s *checkedRowSnap) Check() error                             { return nil }
func (s *checkedRowSnap) Cursor() (storecursor.RangeCursor, error) { return checkedRowCursor{s}, nil }
func (s *checkedRowSnap) StreamEvent(logentry.StreamID, uint64) ([]byte, error) {
	return nil, errors.New("snapshot has no stream event")
}
func (s *checkedRowSnap) Close() error { return nil }

type checkedRowCursor struct{ s *checkedRowSnap }

func (c checkedRowCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.s.Scan(lower, upper, fn)
}
func (c checkedRowCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.s.ScanReverse(lower, upper, fn)
}
func (c checkedRowCursor) Close() error { return nil }

type checkedRowLeader struct{ counters map[string]uint64 }

func (l *checkedRowLeader) NewObjectID() (uint64, error) { return 1, nil }
func (l *checkedRowLeader) TakeNumber(_ context.Context, m commitrequest.Mark, limit, _ uint64, _ logentry.LSN) (uint64, error) {
	cur := l.counters[string(m.Key)]
	if cur >= limit {
		return 0, nil
	}
	cur++
	l.counters[string(m.Key)] = cur
	return cur, nil
}
func (l *checkedRowLeader) TakeNumbersIfMatch(_ context.Context, takes []commitrequest.CounterTake, _ logentry.LSN) (commitrequest.CounterTakeOutcome, error) {
	outcome := commitrequest.SimulateCounterTakes(takes, l.counters, commitrequest.UseTakeLimit)
	if matched, ok := outcome.(commitrequest.CounterTakesMatched); ok {
		for k, n := range matched.Values {
			l.counters[k] = max(l.counters[k], n)
		}
	}
	return outcome, nil
}

func allowAllCheck([]types.Value) error { return nil }

func checkedRow(tb testing.TB, tbl codec.Table, values []types.Value) opt.Val[rowwrite.CheckedRow] {
	tb.Helper()
	row, err := rowwrite.NewCheckedRow(tbl, values, nil, allowAllCheck)
	if err != nil {
		tb.Fatalf("NewCheckedRow(%v): %v", values, err)
	}
	return opt.Some(row)
}

func execWantReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Fatalf("%s = %v, want %s", what, err, want.Reason())
	}
}

func newCheckedRowExecFixture(t *testing.T) (*catalog.Table, *catalog.Table, *pageTestTxn) {
	t.Helper()
	src := catalog.NewTable(41)
	sID, err := src.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := src.AddColumn("tag", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := src.SetPrimaryKey("_pkey", []catalog.ColumnID{sID}); err != nil {
		t.Fatal(err)
	}

	dst := catalog.NewTable(42)
	idCol, err := dst.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dst.AddColumn("seq", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	dst.Columns[1].AutoIncrement = true
	if _, err := dst.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.AddColumn("tag", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	gCol, err := dst.AddColumn("g", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	dst.Columns[gCol-1].Generated = &catalog.Expression{SQL: "v * 2"}
	if err := dst.SetPrimaryKey("_pkey", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.AddCheck("g_gt_10", catalog.Expression{SQL: "g > 10"}); err != nil {
		t.Fatal(err)
	}

	tx := newPageTestTxn(newMultiCatalog(namedTable{name: "a", tbl: src}, namedTable{name: "b", tbl: dst}))
	return src, dst, tx
}

func TestExecCheckedRowValidationAndErrorPrecedence(t *testing.T) {
	t.Run("insert_update_upsert_mixed_and_chunks", func(t *testing.T) {
		src, dst, rawTx := newCheckedRowExecFixture(t)
		tx := &rowIDCountingTxn{pageTestTxn: rawTx}
		lead := &pageTestLeader{}
		srcAt := codec.Prepare(catalog.TableRef{Def: src, Name: "public.src"})

		// Seed one valid row in dst (id=1, seq=1, v=6, tag='ok', g=12).
		insOK := "INSERT INTO b (id, v, tag) VALUES (1, 6, 'ok')"
		if _, err := Execute(tx, newMemAcct(t, nil), planSQL(t, rawTx, insOK, nil, false), bind.Values(), lead); err != nil {
			t.Fatalf("seed INSERT: %v", err)
		}

		checkUnchanged := func(t *testing.T, label string, beforeKeys map[string][]byte, beforeRowIDs uint64) {
			t.Helper()
			if !maps.EqualFunc(beforeKeys, tx.keys, bytes.Equal) {
				t.Fatalf("%s modified buffered KV keys on validation failure", label)
			}
			if tx.rowIDs != beforeRowIDs {
				t.Fatalf("%s allocated row IDs (%d -> %d) on validation failure", label, beforeRowIDs, tx.rowIDs)
			}
		}

		// 1. INSERT: CHECK sees generated g=v*2; NOT NULL beats CHECK; zero writes or row-ID allocations on failure.
		beforeKeys, beforeRID := maps.Clone(tx.keys), tx.rowIDs
		_, err := Execute(tx, newMemAcct(t, nil), planSQL(t, rawTx, "INSERT INTO b (id, v, tag) VALUES (2, 5, 'ok')", nil, false), bind.Values(), lead)
		execWantReason(t, "INSERT CHECK on generated g", err, reasons.CheckViolation)
		checkUnchanged(t, "INSERT CHECK", beforeKeys, beforeRID)

		_, err = Execute(tx, newMemAcct(t, nil), planSQL(t, rawTx, "INSERT INTO b (id, v, tag) VALUES (2, 5, NULL)", nil, false), bind.Values(), lead)
		execWantReason(t, "INSERT NOT NULL before CHECK", err, reasons.NotNullViolation)
		checkUnchanged(t, "INSERT NOT NULL", beforeKeys, beforeRID)

		// ON ROW ERROR SKIP skips only failing row and preserves RowIndex.
		skipSQL := "INSERT INTO b (id, v, tag) VALUES (2, 5, 'bad'), (3, 7, 'good') ON ROW ERROR SKIP"
		res, err := Execute(tx, newMemAcct(t, nil), planSQL(t, rawTx, skipSQL, nil, false), bind.Values(), lead)
		if err != nil {
			t.Fatalf("INSERT ON ROW ERROR SKIP: %v", err)
		}
		if res.ChangedCount != opt.Some(uint64(1)) || len(res.RowErrors) != 1 || res.RowErrors[0].RowIndex != 0 || res.RowErrors[0].Reason != reasons.CheckViolation {
			t.Fatalf("INSERT ON ROW ERROR SKIP = (changed:%v, rowErrs:%+v), want (1, [{RowIndex:0 Reason:CHECK_VIOLATION}])", res.ChangedCount, res.RowErrors)
		}

		// 2. UPDATE: CHECK sees generated g=v*2; NOT NULL beats CHECK; zero writes or row-ID allocations on failure.
		beforeKeys, beforeRID = maps.Clone(tx.keys), tx.rowIDs
		_, err = Execute(tx, newMemAcct(t, nil), planSQL(t, rawTx, "UPDATE b SET v = 4 WHERE id = 1", nil, false), bind.Values(), lead)
		execWantReason(t, "UPDATE CHECK on generated g", err, reasons.CheckViolation)
		checkUnchanged(t, "UPDATE CHECK", beforeKeys, beforeRID)

		_, err = Execute(tx, newMemAcct(t, nil), planSQL(t, rawTx, "UPDATE b SET v = 4, tag = NULL WHERE id = 1", nil, false), bind.Values(), lead)
		execWantReason(t, "UPDATE NOT NULL before CHECK", err, reasons.NotNullViolation)
		checkUnchanged(t, "UPDATE NOT NULL", beforeKeys, beforeRID)

		// 3. ON CONFLICT DO UPDATE (non-mixed: explicit seq on INSERT): CHECK sees generated g; NOT NULL beats CHECK.
		beforeKeys, beforeRID = maps.Clone(tx.keys), tx.rowIDs
		upsertCheck := "INSERT INTO b (id, seq, v, tag) VALUES (1, 10, 6, 'ok') ON CONFLICT (id) DO UPDATE SET v = 4"
		_, err = Execute(tx, newMemAcct(t, nil), planSQL(t, rawTx, upsertCheck, nil, false), bind.Values(), lead)
		execWantReason(t, "DO UPDATE CHECK on generated g", err, reasons.CheckViolation)
		checkUnchanged(t, "DO UPDATE CHECK", beforeKeys, beforeRID)

		upsertNN := "INSERT INTO b (id, seq, v, tag) VALUES (1, 10, 6, 'ok') ON CONFLICT (id) DO UPDATE SET v = 4, tag = NULL"
		_, err = Execute(tx, newMemAcct(t, nil), planSQL(t, rawTx, upsertNN, nil, false), bind.Values(), lead)
		execWantReason(t, "DO UPDATE NOT NULL before CHECK", err, reasons.NotNullViolation)
		checkUnchanged(t, "DO UPDATE NOT NULL", beforeKeys, beforeRID)

		// 4. Mixed UPSERT (AUTO_INCREMENT seq omitted on INSERT, written on DO UPDATE) via real *txn.Tx savepoints.
		runMixedFail := func(label, sql string) {
			t.Helper()
			snap := &checkedRowSnap{values: maps.Clone(tx.keys), lsn: 1, taken: time.Unix(0, 0)}
			mixedLead := &checkedRowLeader{counters: map[string]uint64{}}
			mixedTx := txn.New(snap, mixedLead, account.NewRequest(t.Context(), tenant.Key{}, account.User))
			defer func() { _ = mixedTx.Close() }()
			acct, aerr := mixedTx.BeginStatement(0)
			if aerr != nil {
				t.Fatal(aerr)
			}
			_, ferr := Execute(mixedTx, acct, planSQL(t, rawTx, sql, nil, false), bind.Values(), lead)
			execWantReason(t, label, ferr, reasons.CheckViolation)
			if req, failure, rerr := mixedTx.Request(); rerr != nil || failure != nil || len(req.Mutations) != 0 {
				t.Fatalf("%s left mutations=%d failure=%v err=%v, want 0", label, len(req.Mutations), failure, rerr)
			}
		}
		runMixedFail("mixed UPSERT insert CHECK", "INSERT INTO b (id, v, tag) VALUES (4, 5, 'ok') ON CONFLICT (id) DO UPDATE SET seq = 99, v = excluded.v")
		runMixedFail("mixed UPSERT DO UPDATE CHECK", "INSERT INTO b (id, v, tag) VALUES (1, 6, 'ok') ON CONFLICT (id) DO UPDATE SET seq = 99, v = 4")

		// 5. START JOB DML chunks: UPDATE chunk and INSERT ... SELECT chunk.
		opts := DMLChunkOptions{AfterPK: opt.None[[]byte](), MaxRows: 10, MaxReadBytes: 1 << 20, MaxWriteBytes: 1 << 20, FrozenNow: time.Unix(0, 0)}
		beforeKeys, beforeRID = maps.Clone(tx.keys), tx.rowIDs
		_, err = ExecuteDMLChunk(tx, newMemAcct(t, nil), planSQL(t, rawTx, "UPDATE b SET v = 3 WHERE id = 1", nil, false), bind.Values(), lead, opts)
		execWantReason(t, "UPDATE chunk CHECK", err, reasons.CheckViolation)
		checkUnchanged(t, "UPDATE chunk CHECK", beforeKeys, beforeRID)

		if err := rowwrite.Apply(tx, newMemAcct(t, nil), &srcAt, "VALUES", rowwrite.Change{New: checkedRow(t, srcAt, []types.Value{types.Int64Value(10), types.Int64Value(5), types.StringValue("bad")})}); err != nil {
			t.Fatal(err)
		}
		beforeKeys, beforeRID = maps.Clone(tx.keys), tx.rowIDs
		_, err = ExecuteDMLChunk(tx, newMemAcct(t, nil), planSQL(t, rawTx, "INSERT INTO b (id, v, tag) SELECT id, v, tag FROM a", nil, false), bind.Values(), lead, opts)
		execWantReason(t, "INSERT SELECT chunk CHECK", err, reasons.CheckViolation)
		checkUnchanged(t, "INSERT SELECT chunk CHECK", beforeKeys, beforeRID)

		// Verify valid write through dst preserves generated value.
		if _, err := Execute(tx, newMemAcct(t, nil), planSQL(t, rawTx, "UPDATE b SET v = 8 WHERE id = 1", nil, false), bind.Values(), lead); err != nil {
			t.Fatalf("valid UPDATE: %v", err)
		}
		_ = dst
	})
}
