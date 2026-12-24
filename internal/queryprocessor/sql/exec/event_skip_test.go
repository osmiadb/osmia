package exec

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// stagedEvents is a Txn that keeps the events that the statements give it,
// for the Stream or the Queue and for a DLQ, in their order. An event whose
// name is in taken, or has the name of an event that it kept, has a
// conflict: Emit ignores it when its schedule ignores the conflict, and
// fails with NAMED_EVENT_EXISTS otherwise, and keeps nothing then.
type stagedEvents struct {
	*pageTestTxn
	taken  map[string]bool
	events []logentry.StreamEvent
	// nameReads counts the checks of a name.
	nameReads int
}

func (*stagedEvents) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*stagedEvents) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func newStagedEvents(t *testing.T, kind catalog.ObjectKind) *stagedEvents {
	return &stagedEvents{pageTestTxn: newPageTestTxn(newEventsCatalog(t, kind)), taken: map[string]bool{}}
}

func (s *stagedEvents) Emit(_ catalog.ObjectID, _ catalog.ObjectKind, _ string, _ dberr.Ident, e logentry.StreamEvent, sch commitrequest.Schedule, _ int) (txn.Emitted, error) {
	if e.HasName {
		s.nameReads++
		if s.taken[e.Name.Raw()] {
			if sch.IgnoreConflict {
				return txn.Emitted{Ignored: true}, nil
			}
			return txn.Emitted{}, dberr.New(reasons.NamedEventExists, "the name is taken")
		}
		s.taken[e.Name.Raw()] = true
	}
	s.events = append(s.events, e)
	return txn.Emitted{Index: len(s.events) - 1}, nil
}

func (s *stagedEvents) InsertDeadLetter(_ txn.DeadLetterOwner, op commitrequest.ConsumerInsertDLQ) (int, error) {
	s.events = append(s.events, op.Event)
	return len(s.events) - 1, nil
}

func (s *stagedEvents) Emits() int { return len(s.events) }

// ks returns the values of the column k of the events that s kept.
func (s *stagedEvents) ks(t *testing.T) []int64 {
	t.Helper()
	var out []int64
	for _, e := range s.events {
		values, err := access.EventValues(e, eventColumnsOf(s.cat.(eventsCatalog)))
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, values[catalog.EventSystemColumnCount].AsInt64())
	}
	return out
}

// eventColumnsOf returns the columns of the events of public.ev of c.
func eventColumnsOf(c eventsCatalog) []catalog.Column {
	e, _ := catalog.EventsOf(c.events)
	return e.Columns
}

// rowErrorsOf returns the positions and the reasons of the RowErrors res.
func rowErrorsOf(res []dberr.RowError) []string {
	var out []string
	for _, re := range res {
		out = append(out, fmt.Sprintf("%d %s", re.RowIndex, re.Reason.Reason()))
	}
	return out
}

// ksOf returns the values of the first column of the rows rows, an INT64.
func ksOf(rows [][]types.Value) []int64 {
	var out []int64
	for _, r := range rows {
		out = append(out, r[0].AsInt64())
	}
	return out
}

// runEventWrite binds the statement sql in tx, and runs it with the
// values params of its parameters. It returns the error of the binding.
func runEventWrite(t *testing.T, tx *stagedEvents, sql string, params ...types.Value) (Result, error) {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: tx.cat, Reads: tx.cat}, bind.Request{})
	if err != nil {
		return Result{}, err
	}
	return Execute(tx, newMemAcct(t, nil), plan.Build(bound.Statement), bind.Values(params...), &pageTestLeader{})
}

// withSkip returns the statement sql with ON ROW ERROR SKIP before its
// RETURNING, or at its end.
func withSkip(sql string) string {
	if i := strings.Index(sql, " RETURNING "); i >= 0 {
		return sql[:i] + " ON ROW ERROR SKIP" + sql[i:]
	}
	return sql + " ON ROW ERROR SKIP"
}

// kd returns the parameter of an unnest of rows of k and d.
func kd(rows ...[2]int64) types.Value {
	var elems []types.Value
	for _, r := range rows {
		elems = append(elems, types.StructValue([]types.Value{types.Int64Value(r[0]), types.Int64Value(r[1])}))
	}
	return types.ArrayValue(elems)
}

// With ON ROW ERROR SKIP, an EMIT and an INSERT INTO dead_letters() give the
// transaction the events of the input rows that succeed, and skip each
// input row whose values or event fail with an error of the row: the result
// has one RowError for each skipped row, by its position, and the
// transaction keeps no event of it. RETURNING returns one row for each
// event, with the position of its input row. Without ON ROW ERROR SKIP, the
// first error fails the statement, and names its row by rowIndex with two
// or more rows. A statement with one row of VALUES returns its position too.
func TestOnRowErrorSkipSkipsTheRowsOfAnEventWrite(t *testing.T) {
	const after = " VISIBLE AFTER INTERVAL '1 hour'"
	const big = "INTERVAL '366 days'"
	const kds = " FROM unnest($p1) AS u(k INT64, d INT64)"
	for _, c := range []struct {
		sql       string
		params    []types.Value
		ks        []int64
		indices   []uint32
		rowErrors []string
		strict    string
	}{
		{
			sql:       "EMIT INTO ev (k, e) VALUES (1, 1), (2, 1 / 0), (3, 3), (4, 9223372036854775807 + 1) RETURNING k",
			ks:        []int64{1, 3},
			indices:   []uint32{0, 2},
			rowErrors: []string{"1 DIVISION_BY_ZERO", "3 VALUE_OUT_OF_RANGE"},
			strict:    "1 DIVISION_BY_ZERO",
		},
		{
			sql:       "EMIT INTO ev (k) VALUES (u.k) HEADERS CASE WHEN u.d = 0 THEN NULL ELSE MAP['a' => 'b'] END" + kds + " RETURNING k",
			params:    []types.Value{kd([2]int64{1, 1}, [2]int64{2, 0}, [2]int64{3, 1})},
			ks:        []int64{1, 3},
			indices:   []uint32{0, 2},
			rowErrors: []string{"1 INVALID_VALUE"},
			strict:    "1 INVALID_VALUE",
		},
		{
			sql:       "EMIT INTO ev (k) VALUES (u.k) VISIBLE AFTER CASE WHEN u.d = 0 THEN " + big + " ELSE INTERVAL '-1 hour' END" + kds + " RETURNING k",
			params:    []types.Value{kd([2]int64{1, 1}, [2]int64{2, 1}, [2]int64{3, 0})},
			ks:        []int64{1, 2},
			indices:   []uint32{0, 1},
			rowErrors: []string{"2 INVALID_VALUE"},
			strict:    "2 INVALID_VALUE",
		},
		{
			sql:       "EMIT INTO ev (k) VALUES (u.k)" + after + " NAMED CASE WHEN u.d = 0 THEN '' ELSE 'n' END" + kds + " RETURNING k",
			params:    []types.Value{kd([2]int64{1, 0}, [2]int64{2, 1}, [2]int64{3, 1})},
			ks:        []int64{2},
			indices:   []uint32{1},
			rowErrors: []string{"0 INVALID_VALUE", "2 NAMED_EVENT_EXISTS"},
			strict:    "0 INVALID_VALUE",
		},
		{
			sql:     "EMIT INTO ev (k) VALUES (1), (2), (3)" + after + " NAMED 'n' ON CONFLICT IGNORE RETURNING k",
			ks:      []int64{1},
			indices: []uint32{0},
		},
		{
			sql:     "EMIT INTO ev (k) VALUES (7) RETURNING k",
			ks:      []int64{7},
			indices: []uint32{0},
		},
		{
			sql:       "EMIT INTO ev (k) VALUES (99999999999999999999) RETURNING k",
			rowErrors: []string{"0 VALUE_OUT_OF_RANGE"},
			strict:    "VALUE_OUT_OF_RANGE",
		},
		{
			sql:       "EMIT INTO ev (k) VALUES (NULL), (2) RETURNING k",
			ks:        []int64{2},
			indices:   []uint32{1},
			rowErrors: []string{"0 NOT_NULL_VIOLATION"},
			strict:    "0 NOT_NULL_VIOLATION",
		},
		{
			sql:       "EMIT INTO ev (k, e) VALUES (u.k, 10 / u.d) FROM unnest($p1) AS u(k INT64, d INT64) RETURNING k",
			params:    []types.Value{kd([2]int64{1, 1}, [2]int64{2, 0}, [2]int64{3, 0}, [2]int64{4, 2})},
			ks:        []int64{1, 4},
			indices:   []uint32{0, 3},
			rowErrors: []string{"1 DIVISION_BY_ZERO", "2 DIVISION_BY_ZERO"},
			strict:    "1 DIVISION_BY_ZERO",
		},
		{
			sql:       "EMIT INTO ev (k) VALUES (u.k) VISIBLE AFTER u.d * INTERVAL '1 day' FROM unnest($p1) AS u(k INT64, d INT64) RETURNING k",
			params:    []types.Value{kd([2]int64{1, 400}, [2]int64{2, 1})},
			ks:        []int64{2},
			indices:   []uint32{1},
			rowErrors: []string{"0 INVALID_VALUE"},
			strict:    "0 INVALID_VALUE",
		},
		{
			sql:       "EMIT INTO ev (k, e) VALUES (u.k, 10 / u.d) FROM unnest($p1) AS u(k INT64, d INT64)",
			params:    []types.Value{kd([2]int64{1, 0}, [2]int64{2, 0})},
			rowErrors: []string{"0 DIVISION_BY_ZERO", "1 DIVISION_BY_ZERO"},
			strict:    "0 DIVISION_BY_ZERO",
		},
		{
			sql:       "INSERT INTO dead_letters(w) (k, e, _deliver_count, _last_error) VALUES (1, 1, 1, NULL), (2, 2, 0, NULL), (3, 3, 1, '" + strings.Repeat("x", 1025) + "'), (4, 4 / 0, 1, NULL), (5, 5, 2, 'e') RETURNING k",
			ks:        []int64{1, 5},
			indices:   []uint32{0, 4},
			rowErrors: []string{"1 INVALID_VALUE", "2 INVALID_VALUE", "3 DIVISION_BY_ZERO"},
			strict:    "1 INVALID_VALUE",
		},
		{
			sql:       "INSERT INTO dead_letters(w) (k, _dead_letter_reason, _defer_count, _name, _headers) VALUES (1, 'NOPE', 1, NULL, MAP[]), (2, 'MAX_DEFER', 0, NULL, MAP[]), (3, 'MAX_DEFER', 1, '', MAP[]), (4, 'TERM', 0, NULL, NULL), (5, 'MAX_DEFER', 1, 'n', MAP['a' => 'b']) RETURNING k",
			ks:        []int64{5},
			indices:   []uint32{4},
			rowErrors: []string{"0 INVALID_VALUE", "1 INVALID_VALUE", "2 INVALID_VALUE", "3 INVALID_VALUE"},
			strict:    "0 INVALID_VALUE",
		},
		{
			sql:       "INSERT INTO dead_letters(w) (k, e) SELECT u.k, 10 / u.d FROM unnest($p1) AS u(k INT64, d INT64) RETURNING k",
			params:    []types.Value{kd([2]int64{1, 0}, [2]int64{2, 5})},
			ks:        []int64{2},
			indices:   []uint32{1},
			rowErrors: []string{"0 DIVISION_BY_ZERO"},
			strict:    "0 DIVISION_BY_ZERO",
		},
	} {
		for _, skip := range []bool{false, true} {
			sql := c.sql
			if skip {
				sql = withSkip(sql)
			}
			tx := newStagedEvents(t, catalog.KindStream)
			res, err := runEventWrite(t, tx, sql, c.params...)
			if !skip && c.strict != "" {
				e, ok := errors.AsType[*dberr.Error](err)
				got := ""
				if ok {
					got = e.Reason().Reason()
					if row, has := e.Value(reasons.MetadataRowIndex); has {
						got = row + " " + got
					}
				}
				if got != c.strict {
					t.Errorf("%s = %v, want %s", sql, err, c.strict)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s: %v", sql, err)
				continue
			}
			if res.ChangedCount != opt.Some(uint64(len(c.ks))) || !slices.Equal(tx.ks(t), c.ks) || !slices.Equal(rowErrorsOf(res.RowErrors), c.rowErrors) {
				t.Errorf("%s: changed_count %v, the events %v, and the RowErrors %v; want %v and %v", sql, res.ChangedCount, tx.ks(t), rowErrorsOf(res.RowErrors), c.ks, c.rowErrors)
			}
			if res.Columns != nil && (!slices.Equal(ksOf(res.Rows), c.ks) || !slices.Equal(res.ReturnedRowIndices, c.indices)) {
				t.Errorf("%s: RETURNING %v at %v, want %v at %v", sql, ksOf(res.Rows), res.ReturnedRowIndices, c.ks, c.indices)
			}
		}
	}
}

// An EMIT without VALUES and FROM, and an EMIT from a query that is not a
// standalone unnest, return no position of an input row.
func TestAnEmitWithoutPositionsReturnsNone(t *testing.T) {
	for _, sql := range []string{
		"EMIT INTO ev (k) VALUES (u.k) FROM unnest($p1) AS u(k INT64, d INT64) WHERE u.d > 0 RETURNING k",
		"EMIT INTO ev (k) VALUES (u.k) FROM unnest($p1) AS u(k INT64, d INT64) ORDER BY u.k RETURNING k",
	} {
		tx := newStagedEvents(t, catalog.KindStream)
		res, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx.pageTestTxn, sql, nil, false), bind.Values(kd([2]int64{1, 1}, [2]int64{2, 1})), &pageTestLeader{})
		if err != nil || len(res.Rows) != 2 || res.ReturnedRowIndices != nil {
			t.Errorf("%s = %+v, %v; want two rows and no positions", sql, res, err)
		}
	}
}

// The transaction time plus the period of VISIBLE AFTER after the last
// instant of TIMESTAMP fails the event with VALUE_OUT_OF_RANGE when the
// statement runs, so ON ROW ERROR SKIP skips its row. A period that is not
// positive makes the event visible at the commit, whatever the time.
func TestVisibleAfterPastTheLastTimestampFailsTheRow(t *testing.T) {
	tx := newStagedEvents(t, catalog.KindStream)
	tx.now = time.Date(9999, 12, 31, 12, 0, 0, 0, time.UTC)
	sql := "EMIT INTO ev (k) VALUES (u.k) VISIBLE AFTER u.d * INTERVAL '1 hour' FROM unnest($p1) AS u(k INT64, d INT64) ON ROW ERROR SKIP"
	res, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx.pageTestTxn, sql, nil, false), bind.Values(kd([2]int64{1, 11}, [2]int64{2, 13}, [2]int64{3, -1})), &pageTestLeader{})
	if err != nil || !slices.Equal(rowErrorsOf(res.RowErrors), []string{"1 VALUE_OUT_OF_RANGE"}) || !slices.Equal(tx.ks(t), []int64{1, 3}) {
		t.Errorf("%s = %+v, %v; want the events 1 and 3, and VALUE_OUT_OF_RANGE of the row 1", sql, res, err)
	}
}

// An error of RETURNING fails the statement, also with ON ROW ERROR SKIP:
// the transaction took the event before RETURNING reads it.
func TestAnErrorOfReturningFailsTheEventWrite(t *testing.T) {
	tx := newStagedEvents(t, catalog.KindStream)
	sql := "EMIT INTO ev (k) VALUES (1), (0) ON ROW ERROR SKIP RETURNING 10 / k"
	_, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx.pageTestTxn, sql, nil, false), bind.Values(), &pageTestLeader{})
	if reasonOf(err) != reasons.DivisionByZero {
		t.Errorf("%s = %v, want DIVISION_BY_ZERO", sql, err)
	}
}

// Complete gives each row of RETURNING the values that the commit gave the
// event of its row: the events of the statement are those that the
// transaction took, in the order of the rows, after the events of the
// statements before it, and a skipped row has no event.
func TestTheCommitCompletesTheRowsOfTheEventsThatItTook(t *testing.T) {
	tx := newStagedEvents(t, catalog.KindStream)
	tx.events = append(tx.events, logentry.StreamEvent{})
	sql := "EMIT INTO ev (k, e) VALUES (1, 1), (2, 1 / 0), (3, 3) ON ROW ERROR SKIP RETURNING k, _seq, _caused_by"
	res, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx.pageTestTxn, sql, nil, false), bind.Values(), &pageTestLeader{})
	if err != nil || res.Complete == nil {
		t.Fatalf("%s = %+v, %v; want a result to complete", sql, res, err)
	}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	var emits []commitrequest.AssignedEmit
	for seq := range len(tx.events) {
		emits = append(emits, commitrequest.AssignedEmit{Seq: ids.StreamSeq(100 + seq), EmittedAt: at, VisibleAt: at})
	}
	cause := [][16]byte{{0x0a, 15: 0x01}, {0x0b, 15: 0x02}}
	if err := res.Complete(emits, cause); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, row := range res.Rows {
		got = append(got, fmt.Sprintf("%d %d", row[0].AsInt64(), row[1].AsUint64()))
		cb := row[2]
		if elems := cb.Elems(); len(elems) != 2 || elems[0].AsUUID() != uuid.UUID(cause[0]) || elems[1].AsUUID() != uuid.UUID(cause[1]) {
			t.Errorf("row %d _caused_by = %v, want %x", row[0].AsInt64(), cb, cause)
		}
	}
	if want := []string{"1 101", "3 102"}; !slices.Equal(got, want) || !slices.Equal(res.ReturnedRowIndices, []uint32{0, 2}) {
		t.Errorf("the rows %v at %v, want %v at [0 2]", got, res.ReturnedRowIndices, want)
	}
}

// A batch of an EMIT or of an INSERT INTO dead_letters() with ON ROW ERROR
// SKIP takes the same events, and the same errors, as the same statement
// for each row alone, one after another in one transaction: the
// reference. The rows are random, and fail by their values, by their
// names, or not at all.
func TestOnRowErrorSkipOfAnEventWriteMatchesOneRowAtATime(t *testing.T) {
	rng := rand.New(rand.NewPCG(1454, 1))
	const emit = "EMIT INTO ev (k, e) VALUES (u.k, 10 / u.d) VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' || CAST(u.k % 4 AS STRING) FROM unnest($p1) AS u(k INT64, d INT64) ON ROW ERROR SKIP RETURNING k"
	const dlq = "INSERT INTO dead_letters(w) (k, e, _deliver_count) SELECT u.k, 10 / u.d, CAST(u.d AS UINT64) FROM unnest($p1) AS u(k INT64, d INT64) ON ROW ERROR SKIP RETURNING k"
	for range 50 {
		for _, sql := range []string{emit, dlq} {
			var rows [][2]int64
			for k := range rng.IntN(12) {
				rows = append(rows, [2]int64{int64(k), int64(rng.IntN(3) - 1)})
			}
			batch := newStagedEvents(t, catalog.KindStream)
			res, err := Execute(batch, newMemAcct(t, nil), planSQL(t, batch.pageTestTxn, sql, nil, false), bind.Values(kd(rows...)), &pageTestLeader{})
			if err != nil {
				t.Fatalf("%s with %v: %v", sql, rows, err)
			}
			ref := newStagedEvents(t, catalog.KindStream)
			var wantErrors []string
			var wantIndices []uint32
			for i, row := range rows {
				one, err := Execute(ref, newMemAcct(t, nil), planSQL(t, ref.pageTestTxn, sql, nil, false), bind.Values(kd(row)), &pageTestLeader{})
				if err != nil {
					t.Fatalf("%s with %v: %v", sql, row, err)
				}
				for _, re := range one.RowErrors {
					wantErrors = append(wantErrors, fmt.Sprintf("%d %s", i, re.Reason.Reason()))
				}
				if one.ChangedCount == opt.Some[uint64](1) {
					wantIndices = append(wantIndices, uint32(i))
				}
			}
			if !slices.Equal(batch.ks(t), ref.ks(t)) || !slices.Equal(rowErrorsOf(res.RowErrors), wantErrors) || !slices.Equal(res.ReturnedRowIndices, wantIndices) || batch.nameReads != ref.nameReads {
				t.Errorf("%s with %v: the events %v, the errors %v, the positions %v, and %d checks of names; the reference %v, %v, %v, and %d", sql, rows, batch.ks(t), rowErrorsOf(res.RowErrors), res.ReturnedRowIndices, batch.nameReads, ref.ks(t), wantErrors, wantIndices, ref.nameReads)
			}
			if gotChanged, _ := res.ChangedCount.Get(); len(res.RowErrors)+int(gotChanged) != len(rows) {
				t.Errorf("%s with %v: %d errors and %v events of %d rows", sql, rows, len(res.RowErrors), res.ChangedCount, len(rows))
			}
		}
	}
}
