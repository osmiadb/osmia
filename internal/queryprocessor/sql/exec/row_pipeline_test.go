package exec

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestHeapPageTopKBatchedProjectionCounts(t *testing.T) {
	cat, _, _, _, _ := buildCrossLinkTestSchema(t)
	tx := &recordingTxn{pageTestTxn: newPageTestTxn(cat)}

	execSQL(t, tx, cat, "INSERT INTO owners (id, name) VALUES (1, 'O1'), (2, 'O2'), (3, 'O3'), (4, 'O4'), (5, 'O5'), (6, 'O6'), (7, 'O7'), (8, 'O8')")
	execSQL(t, tx, cat, "INSERT INTO projects (id, owner_id, name) VALUES (1, 1, 'P1'), (2, 2, 'P2'), (3, 3, 'P3'), (4, 4, 'P4'), (5, 5, 'P5'), (6, 6, 'P6'), (7, 7, 'P7'), (8, 8, 'P8')")
	// Non-key order (t.tag + 0 DESC, t.id ASC) forces runHeapPage (paginated) and sortTop (LIMIT).
	// Top 3 tasks are ids 6 (tag=80), 3 (tag=70), 1 (tag=60); next page has 8 (tag=50), 4 (tag=40), 2 (tag=30);
	// remaining tasks 7 (tag=20), 5 (tag=10) are evicted on both pages.
	execSQL(t, tx, cat, "INSERT INTO tasks (id, project_id, tag) VALUES (1, 1, 60), (2, 2, 30), (3, 3, 70), (4, 4, 40), (5, 5, 10), (6, 6, 80), (7, 7, 20), (8, 8, 50)")

	compile := func(sql string, paginated bool) (plan.Plan, [32]byte) {
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: paginated})
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		p := plan.Build(bound.Statement)
		if paginated {
			return p, sha256.Sum256([]byte(sql))
		}
		return p, [32]byte{}
	}

	assertAscProjectSeeks := func(label string, want int) {
		t.Helper()
		var projSeeks [][]byte
		for _, ev := range tx.seeks {
			if ev.path == "t.project" {
				projSeeks = append(projSeeks, ev.start)
			}
		}
		if len(projSeeks) != want {
			t.Fatalf("%s: t.project sought %d keys, want %d (must run only on returned rows)", label, len(projSeeks), want)
		}
		for i := 1; i < len(projSeeks); i++ {
			if bytes.Compare(projSeeks[i-1], projSeeks[i]) >= 0 {
				t.Fatalf("%s: t.project seeks not strictly ascending at %d: %x >= %x", label, i, projSeeks[i-1], projSeeks[i])
			}
		}
	}

	const pageSQL = "SELECT t.id, t.project.(id, name) AS p FROM tasks AS t ORDER BY t.tag + 0 DESC, t.id ASC"
	p, fp := compile(pageSQL, true)

	tx.seeks = nil
	sink1 := &pageStreamSink{}
	tok1, err := StreamPage(Transactional(tx), newMemAcct(t, nil), p, nil, &pageTestLeader{}, PageRequest{Size: 3, Fingerprint: fp}, sink1)
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if got := idList(sink1.rows); !slices.Equal(got, []int64{6, 3, 1}) {
		t.Fatalf("page 1 IDs = %v, want [6 3 1]", got)
	}
	assertAscProjectSeeks("heap page 1", 3)

	tx.seeks = nil
	sink2 := &pageStreamSink{}
	tok2, err := StreamPage(Transactional(tx), newMemAcct(t, nil), p, nil, &pageTestLeader{}, PageRequest{Size: 3, Token: tok1.Next, Fingerprint: fp}, sink2)
	if err != nil {
		t.Fatalf("page 2: %v", err)
	}
	if got := idList(sink2.rows); !slices.Equal(got, []int64{8, 4, 2}) {
		t.Fatalf("page 2 IDs = %v, want [8 4 2]", got)
	}
	assertAscProjectSeeks("heap page 2", 3)

	tx.seeks = nil
	sinkPrev := &pageStreamSink{}
	if _, err := StreamPage(Transactional(tx), newMemAcct(t, nil), p, nil, &pageTestLeader{}, PageRequest{Size: 3, Token: tok2.Prev, Fingerprint: fp}, sinkPrev); err != nil {
		t.Fatalf("prev page: %v", err)
	}
	if got := idList(sinkPrev.rows); !slices.Equal(got, []int64{6, 3, 1}) {
		t.Fatalf("prev page IDs = %v, want [6 3 1]", got)
	}
	assertAscProjectSeeks("heap page prev", 3)

	tx.seeks = nil
	limitP, _ := compile(pageSQL+" LIMIT 3", false)
	res, err := Execute(tx, newMemAcct(t, nil), limitP, nil, &pageTestLeader{})
	if err != nil {
		t.Fatalf("sortTop LIMIT 3: %v", err)
	}
	if got := idList(res.Rows); !slices.Equal(got, []int64{6, 3, 1}) {
		t.Fatalf("sortTop IDs = %v, want [6 3 1]", got)
	}
	assertAscProjectSeeks("sortTop LIMIT 3", 3)
}

func TestInsertAndEmitOnRowErrorSkipParity(t *testing.T) {
	runInsert := func(sql string, params ...types.Value) (Result, error) {
		_, tx := memTable(t, []catalog.Column{{Name: "k", Type: types.Of(types.Int64)}}, nil)
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: tx.cat, Reads: tx.cat}, bind.Request{})
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		return Execute(tx, newMemAcct(t, nil), plan.Build(bound.Statement), bind.Values(params...), &pageTestLeader{})
	}
	runEmit := func(sql string, params ...types.Value) (Result, error) {
		tx := newStagedEvents(t, catalog.KindStream)
		return runEventWrite(t, tx, sql, params...)
	}
	runDLQ := func(sql string, params ...types.Value) (Result, error) {
		tx := newStagedEvents(t, catalog.KindStream)
		return runEventWrite(t, tx, sql, params...)
	}

	assertRowErrsMatch := func(t *testing.T, label string, ins, em, dlq Result) {
		t.Helper()
		if ins.ChangedCount != em.ChangedCount || ins.ChangedCount != dlq.ChangedCount {
			t.Fatalf("%s: changed counts insert=%v emit=%v dlq=%v", label, ins.ChangedCount, em.ChangedCount, dlq.ChangedCount)
		}
		if !slices.Equal(ins.ReturnedRowIndices, em.ReturnedRowIndices) || !slices.Equal(ins.ReturnedRowIndices, dlq.ReturnedRowIndices) {
			t.Fatalf("%s: returned indices insert=%v emit=%v dlq=%v", label, ins.ReturnedRowIndices, em.ReturnedRowIndices, dlq.ReturnedRowIndices)
		}
		if len(ins.RowErrors) != len(em.RowErrors) || len(ins.RowErrors) != len(dlq.RowErrors) {
			t.Fatalf("%s: row error counts insert=%d emit=%d dlq=%d", label, len(ins.RowErrors), len(em.RowErrors), len(dlq.RowErrors))
		}
		for i := range ins.RowErrors {
			a, b, c := ins.RowErrors[i], em.RowErrors[i], dlq.RowErrors[i]
			if a.RowIndex != b.RowIndex || a.RowIndex != c.RowIndex || a.Reason != b.Reason || a.Reason != c.Reason {
				t.Fatalf("%s[%d]: mismatch insert=(%d,%s) emit=(%d,%s) dlq=(%d,%s)", label, i, a.RowIndex, a.Reason.Reason(), b.RowIndex, b.Reason.Reason(), c.RowIndex, c.Reason.Reason())
			}
			if a.Metadata["column"] != b.Metadata["column"] || a.Metadata["column"] != c.Metadata["column"] {
				t.Fatalf("%s[%d]: column metadata insert=%v emit=%v dlq=%v", label, i, a.Metadata, b.Metadata, c.Metadata)
			}
			if len(a.Metadata) != len(b.Metadata) || len(a.Metadata) != len(c.Metadata) {
				t.Fatalf("%s[%d]: metadata key count insert=%v emit=%v dlq=%v", label, i, a.Metadata, b.Metadata, c.Metadata)
			}
		}
	}

	t.Run("ValuesSkipParity", func(t *testing.T) {
		ins, err := runInsert("INSERT INTO t (id, k) VALUES (1, 10 / 2), (2, 10 / 0), (3, CAST(NULL AS INT64)), (4, 10 / 1), (5, 10 / 0) ON ROW ERROR SKIP RETURNING k")
		if err != nil {
			t.Fatalf("insert: %v", err)
		}
		em, err := runEmit("EMIT INTO ev (k) VALUES (10 / 2), (10 / 0), (CAST(NULL AS INT64)), (10 / 1), (10 / 0) ON ROW ERROR SKIP RETURNING k")
		if err != nil {
			t.Fatalf("emit: %v", err)
		}
		dlq, err := runDLQ("INSERT INTO dead_letters(w) (k) VALUES (10 / 2), (10 / 0), (CAST(NULL AS INT64)), (10 / 1), (10 / 0) ON ROW ERROR SKIP RETURNING k")
		if err != nil {
			t.Fatalf("dlq: %v", err)
		}
		assertRowErrsMatch(t, "VALUES", ins, em, dlq)
		if !slices.Equal(ins.ReturnedRowIndices, []uint32{0, 3}) {
			t.Fatalf("returned indices = %v, want [0 3]", ins.ReturnedRowIndices)
		}
		if got := rowErrorsOf(ins.RowErrors); !slices.Equal(got, []string{"1 DIVISION_BY_ZERO", "2 NOT_NULL_VIOLATION", "4 DIVISION_BY_ZERO"}) {
			t.Fatalf("row errors = %v", got)
		}
		if got := ins.RowErrors[1].Metadata; got["objectType"] != "TABLE" || got["objectName"] != "public.t" || got["column"] != "k" {
			t.Fatalf("insert NOT_NULL metadata = %v", got)
		}
		if got := em.RowErrors[1].Metadata; got["objectType"] != "STREAM" || got["objectName"] != "public.ev" || got["column"] != "k" {
			t.Fatalf("emit NOT_NULL metadata = %v", got)
		}
		if got := dlq.RowErrors[1].Metadata; got["objectType"] != "CONSUMER" || got["objectName"] != "public.w" || got["column"] != "k" {
			t.Fatalf("dlq NOT_NULL metadata = %v", got)
		}
	})

	t.Run("UnnestSkipParity", func(t *testing.T) {
		arr := kd([2]int64{10, 2}, [2]int64{10, 0}, [2]int64{12, 3}, [2]int64{12, 0})
		ins, err := runInsert("INSERT INTO t (id, k) SELECT u.k + u.d, u.k / u.d FROM unnest($p1) AS u(k INT64, d INT64) ON ROW ERROR SKIP RETURNING k", arr)
		if err != nil {
			t.Fatalf("insert: %v", err)
		}
		em, err := runEmit("EMIT INTO ev (k) VALUES (u.k / u.d) FROM unnest($p1) AS u(k INT64, d INT64) ON ROW ERROR SKIP RETURNING k", arr)
		if err != nil {
			t.Fatalf("emit: %v", err)
		}
		dlq, err := runDLQ("INSERT INTO dead_letters(w) (k) SELECT u.k / u.d FROM unnest($p1) AS u(k INT64, d INT64) ON ROW ERROR SKIP RETURNING k", arr)
		if err != nil {
			t.Fatalf("dlq: %v", err)
		}
		assertRowErrsMatch(t, "UNNEST", ins, em, dlq)
		if !slices.Equal(ins.ReturnedRowIndices, []uint32{0, 2}) {
			t.Fatalf("returned indices = %v, want [0 2]", ins.ReturnedRowIndices)
		}
	})

	t.Run("StrictRowIndexParity", func(t *testing.T) {
		_, insErr := runInsert("INSERT INTO t (id, k) VALUES (1, 10 / 2), (2, 10 / 0)")
		_, emErr := runEmit("EMIT INTO ev (k) VALUES (10 / 2), (10 / 0)")
		_, dlqErr := runDLQ("INSERT INTO dead_letters(w) (k) VALUES (10 / 2), (10 / 0)")
		for name, err := range map[string]error{"insert": insErr, "emit": emErr, "dlq": dlqErr} {
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok || e.Reason() != reasons.DivisionByZero {
				t.Fatalf("%s strict err = %v, want DIVISION_BY_ZERO", name, err)
			}
			if got := metadataOf(t, e)["rowIndex"]; got != "1" {
				t.Fatalf("%s strict rowIndex = %q, want 1", name, got)
			}
		}
	})
}
