package queryprocessor

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func refCol(s int, col string) StepRef {
	return StepRef{Step: s, Projection: SingleColumn(col)}
}

func refCols(s int, cols ...string) StepRef {
	return StepRef{Step: s, Projection: RowSetColumns(cols)}
}

type retryOnceAdjudicator struct {
	Adjudicator
	failed atomic.Bool
	lsn    func() commitrequest.Answer
	hook   func()
}

func (a *retryOnceAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if a.hook != nil && !a.failed.Swap(true) {
		a.hook()
		return a.lsn(), nil
	}
	return a.Adjudicator.Commit(ctx, req)
}

func TestStepParamsCoreAndEdgeCases(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TYPE acc_id AS INT64"),
		step("CREATE TYPE code_str AS STRING"),
		step("CREATE TABLE items (id INT64, acc acc_id, code code_str, d DECIMAL(10, 2), note Nullable(STRING), PRIMARY KEY (id))"),
		step("CREATE TABLE audit (id INT64, note Nullable(STRING), PRIMARY KEY (id))"),
		step("CREATE TABLE arrs (id INT64, xs Array(INT64), PRIMARY KEY (id))"),
		step("CREATE TABLE sentinels (id INT64, val INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE blobs (id INT64, payload BYTES, PRIMARY KEY (id))"),
		step("CREATE STREAM ev (v INT64)"),
		step("CREATE CONSUMER sub ON ev"),
		step("CREATE SCHEDULE job_sched WITH (cron = '0 * * * *')"),
	)
	dec1, err := decimal.Parse("12.34")
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l,
		Step{
			SQL: "INSERT INTO items (id, acc, code, d, note) VALUES (1, CAST(100 AS acc_id), CAST('abc' AS code_str), $d1, 'alpha'), (2, CAST(200 AS acc_id), CAST('def' AS code_str), $d2, NULL)",
			Params: ParamMap{
				"d1": {State: ParamValue, Value: types.DecimalValue(dec1)},
				"d2": {State: ParamValue, Value: types.DecimalValue(dec1)},
			},
		},
		step("INSERT INTO sentinels (id, val) VALUES (1, 918273645), (2, 546372819)"),
	)

	// 1. Quoted-case exact column matching, anonymous/duplicate rejection.
	res, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
		step(`SELECT id AS "MyID", note AS "myid" FROM items WHERE id = 1`),
		{SQL: `SELECT CAST($a AS INT64), CAST($b AS Nullable(STRING))`, StepParams: map[string]StepRef{"a": refCol(0, "MyID"), "b": refCol(0, "myid")}},
	}, nil, nil)
	if err != nil {
		t.Fatalf("quoted-case exact match = %v", err)
	}
	if res[1].Rows[0][0].AsInt64() != 1 || res[1].Rows[0][1].AsString() != "alpha" {
		t.Fatalf("quoted-case values = %+v", res[1].Rows[0])
	}
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step(`SELECT id AS "MyID" FROM items WHERE id = 1`),
		{SQL: `SELECT CAST($a AS INT64)`, StepParams: map[string]StepRef{"a": refCol(0, "myid")}},
	}, nil, nil)
	wantReason(t, "wrong case column", err, reasons.InvalidRequest)
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step(`SELECT id, id FROM items WHERE id = 1`),
		{SQL: `SELECT CAST($a AS INT64)`, StepParams: map[string]StepRef{"a": refCol(0, "id")}},
	}, nil, nil)
	wantReason(t, "duplicate output column", err, reasons.InvalidRequest)
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step(`SELECT id + 1 FROM items WHERE id = 1`),
		{SQL: `SELECT CAST($a AS INT64)`, StepParams: map[string]StepRef{"a": refCol(0, "id + 1")}},
	}, nil, nil)
	wantReason(t, "anonymous expression column", err, reasons.InvalidRequest)
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step(`SELECT id + 1 FROM items WHERE id = 1`),
		{SQL: `SELECT CAST($a AS INT64)`, StepParams: map[string]StepRef{"a": refCol(0, "id")}},
	}, nil, nil)
	wantReason(t, "anonymous expression column referenced by base name", err, reasons.InvalidRequest)

	// 2. Nominal TYPE_MISMATCH vs BaseArg / AnyDecimal.
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT acc FROM items WHERE id = 1"),
		{SQL: "SELECT id FROM items WHERE id = $x", StepParams: map[string]StepRef{"x": refCol(0, "acc")}},
	}, nil, nil)
	wantReason(t, "nominal into INT64 rejected", err, reasons.TypeMismatch)

	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT code FROM items WHERE id = 1"),
		{SQL: "SELECT upper($x)", StepParams: map[string]StepRef{"x": refCol(0, "code")}},
	}, nil, nil); err != nil {
		t.Errorf("nominal into BaseArg upper() = %v, want nil", err)
	}
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT d FROM items WHERE id = 1"),
		{SQL: "SELECT id FROM items WHERE CAST(12.34 AS DECIMAL(12, 4)) = $x", StepParams: map[string]StepRef{"x": refCol(0, "d")}},
	}, nil, nil); err != nil {
		t.Errorf("DECIMAL(10,2) into AnyDecimal comparison = %v, want nil", err)
	}
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT d FROM items WHERE id = 1"),
		{SQL: "SELECT CAST($x AS DECIMAL(12, 4))", StepParams: map[string]StepRef{"x": refCol(0, "d")}},
	}, nil, nil)
	wantReason(t, "DECIMAL(10,2) into exact DECIMAL(12,4)", err, reasons.TypeMismatch)

	// 3. Dead-OPTIONAL rejected; ORDER BY SWITCH ... DEFAULT permitted at runtime.
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT id FROM items WHERE id = 1"),
		{SQL: "SELECT id FROM items WHERE OPTIONAL (id = $x)", StepParams: map[string]StepRef{"x": refCol(0, "id")}},
	}, nil, nil)
	wantReason(t, "dead OPTIONAL bound by step_params", err, reasons.InvalidRequest)

	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT CAST('desc' AS STRING) AS dir"),
		{SQL: "SELECT id FROM items ORDER BY SWITCH $d DEFAULT 'asc' WHEN 'asc' THEN id ASC WHEN 'desc' THEN id DESC END", StepParams: map[string]StepRef{"d": refCol(0, "dir")}},
	}, nil, nil); err != nil {
		t.Errorf("ORDER BY SWITCH DEFAULT via step_params = %v, want nil", err)
	}

	// 4. All 4 deferred column kinds + AT-omitted _scheduled_at rejected on dry_run = true (stepIndex 0)
	// and dry_run = false (stepIndex 1), while pre-commit _event_id / _receipt succeed.
	for _, tc := range []struct {
		name     string
		src      string
		col      string
		castType string
	}{
		{"EMIT _seq", "EMIT INTO ev (v) VALUES (1) RETURNING _seq", "_seq", "UINT64"},
		{"EMIT _emitted_at", "EMIT INTO ev (v) VALUES (1) RETURNING _emitted_at", "_emitted_at", "TIMESTAMP"},
		{"EMIT _visible_at", "EMIT INTO ev (v) VALUES (1) RETURNING _visible_at", "_visible_at", "TIMESTAMP"},
		{"EMIT _caused_by", "EMIT INTO ev (v) VALUES (1) RETURNING _caused_by", "_caused_by", "Array(UUID)"},
		{"DLQ _dead_lettered_at", "INSERT INTO dead_letters(sub) (v) VALUES (1) RETURNING _dead_lettered_at", "_dead_lettered_at", "TIMESTAMP"},
		{"TRIGGER SCHEDULE _scheduled_at", "TRIGGER SCHEDULE job_sched RETURNING _scheduled_at", "_scheduled_at", "TIMESTAMP"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := l.ExecuteBatch(t.Context(), Batch{
				DryRun: true,
				Steps: []Step{
					step(tc.src),
					{SQL: "SELECT CAST($x AS " + tc.castType + ")", StepParams: map[string]StepRef{"x": refCol(0, tc.col)}},
				},
			})
			wantReason(t, "dry_run "+tc.name, err, reasons.InvalidRequest)
			de, ok := errors.AsType[*dberr.Error](err)
			if md := errMetadata(t, de, ok); md["stepIndex"] != "0" {
				t.Errorf("dry_run stepIndex = %q, want 0", md["stepIndex"])
			}

			_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
				step(tc.src),
				{SQL: "SELECT CAST($x AS " + tc.castType + ")", StepParams: map[string]StepRef{"x": refCol(0, tc.col)}},
			}, nil, nil)
			wantReason(t, "normal "+tc.name, err, reasons.InvalidRequest)
			de, ok = errors.AsType[*dberr.Error](err)
			if md := errMetadata(t, de, ok); md["stepIndex"] != "1" {
				t.Errorf("normal stepIndex = %q, want 1", md["stepIndex"])
			}
		})
	}
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("EMIT INTO ev (v) VALUES (1) VISIBLE AFTER INTERVAL '5 seconds' RETURNING _event_id, _receipt, _seq"),
		{SQL: "SELECT CAST($id AS UUID), CAST($rcpt AS STRING)", StepParams: map[string]StepRef{"id": refCol(0, "_event_id"), "rcpt": refCol(0, "_receipt")}},
	}, nil, nil); err != nil {
		t.Errorf("pre-commit _event_id and _receipt = %v, want nil", err)
	}

	// 5. EXPLAIN source.
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("EXPLAIN SELECT id FROM items WHERE id = 1"),
		{SQL: "SELECT CAST($ops AS Array(STRING))", StepParams: map[string]StepRef{"ops": refCols(0, "object_name")}},
	}, nil, nil); err != nil {
		t.Errorf("EXPLAIN source = %v, want nil", err)
	}

	// 6. CommitSteps separates absolute statement number from commit-local stepIndex / StepRef.Step.
	if err := l.Transaction(t.Context(), Begin{}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("SELECT id FROM items WHERE id = 2")); err != nil {
			return Rollback, err
		}
		err := it.CommitSteps([]Step{
			step("SELECT id FROM items WHERE id = 1"),
			{SQL: "SELECT CAST($x AS INT64)", StepParams: map[string]StepRef{"x": refCol(0, "id")}},
		}, func(rs []exec.Result) error {
			if len(rs) != 2 || rs[1].Rows[0][0].AsInt64() != 1 {
				t.Errorf("CommitSteps result = %+v, want id=1", rs)
			}
			return nil
		})
		if err != nil {
			return Rollback, err
		}
		return Commit, nil
	}); err != nil {
		t.Fatalf("CommitSteps commit-local step_params = %v", err)
	}

	// 7. SingleColumn NULL into exact CAST($x AS STRING) fails with TYPE_MISMATCH.
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT note FROM items WHERE id = 2"),
		{SQL: "SELECT CAST($x AS STRING)", StepParams: map[string]StepRef{"x": refCol(0, "note")}},
	}, nil, nil)
	wantReason(t, "NULL cell into exact CAST STRING", err, reasons.TypeMismatch)

	// 8. SingleColumn 2 rows fails with INVALID_STATE without leaking cell values.
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT val FROM sentinels ORDER BY id"),
		{SQL: "SELECT CAST($x AS INT64)", StepParams: map[string]StepRef{"x": refCol(0, "val")}},
	}, nil, nil)
	wantReason(t, "2 rows INVALID_STATE", err, reasons.InvalidState)
	if strings.Contains(err.Error(), "918273645") || strings.Contains(err.Error(), "546372819") {
		t.Errorf("INVALID_STATE leaked value: %v", err)
	}

	// 8b. Multi-row VALUES TYPE_MISMATCH attaches rowIndex = "1" for SingleColumn,
	// RowSetColumns shape mismatch, and RowSetColumns runtime NULL.
	for _, tc := range []struct {
		name string
		src  string
		ins  string
		ref  StepRef
	}{
		{
			name: "SingleColumn VALUES row 2",
			src:  "SELECT id FROM items WHERE id = 1",
			ins:  "INSERT INTO audit (id, note) VALUES (50, 'ok'), (51, $bad)",
			ref:  refCol(0, "id"),
		},
		{
			name: "RowSetColumns shape mismatch VALUES row 2",
			src:  "SELECT note FROM items WHERE id = 1",
			ins:  "INSERT INTO arrs (id, xs) VALUES (1, ARRAY[1]), (2, $bad)",
			ref:  refCols(0, "note"),
		},
		{
			name: "RowSetColumns runtime NULL VALUES row 2",
			src:  "SELECT CAST(note AS Nullable(INT64)) AS n FROM items WHERE id = 2",
			ins:  "INSERT INTO arrs (id, xs) VALUES (1, ARRAY[1]), (2, $bad)",
			ref:  refCols(0, "n"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
				step(tc.src),
				{SQL: tc.ins, StepParams: map[string]StepRef{"bad": tc.ref}},
			}, nil, nil)
			wantReason(t, tc.name, err, reasons.TypeMismatch)
			de, ok := errors.AsType[*dberr.Error](err)
			if md := errMetadata(t, de, ok); md["rowIndex"] != "1" || md["stepIndex"] != "1" {
				t.Errorf("%s metadata = %v, want rowIndex=1 stepIndex=1", tc.name, md)
			}
		})
	}

	// 9. Multi-column unnest preserving Nullable(STRING) NULL.
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT id + 10 AS id, note FROM items ORDER BY id"),
		{SQL: "INSERT INTO audit (id, note) SELECT u.id, u.note FROM unnest($rows) AS u(id, note)", StepParams: map[string]StepRef{"rows": refCols(0, "id", "note")}},
	}, nil, nil); err != nil {
		t.Fatalf("unnest preserving Nullable(STRING) = %v", err)
	}

	// 10. EXPLAIN START JOB passes step_params keys into checkJobRequest so it reaches UNIMPLEMENTED.
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT id FROM items WHERE id = 1"),
		{SQL: "EXPLAIN START JOB DELETE FROM items WHERE id = $x", StepParams: map[string]StepRef{"x": refCol(0, "id")}},
	}, nil, nil)
	wantReason(t, "EXPLAIN START JOB with step_params", err, reasons.Unimplemented)

	// 11. CountBound param_len over step_params with 0 projected rows -> INVALID_VALUE.
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT id FROM items WHERE id = 999"),
		{
			SQL:        "UPDATE items SET note = 'z' WHERE has($ids, id)",
			StepParams: map[string]StepRef{"ids": refCols(0, "id")},
			Assert: Assertion{
				Matched: opt.Some(CountBound{Op: BoundEq, Target: ParamLenCount("ids")}),
				Changed: opt.Some(CountBound{Op: BoundMin, Target: FixedCount(1)}),
			},
		},
	}, nil, nil)
	wantReason(t, "0 projected rows cross-axis contradiction", err, reasons.InvalidValue)

	// 12. statement_memory limit enforced across cache hits in one consuming step.
	big := strings.Repeat("b", 20<<20)
	batch(t, l, Step{
		SQL: "INSERT INTO blobs (id, payload) VALUES (1, $p), (2, $p)",
		Params: ParamMap{
			"p": {State: ParamValue, Value: types.BytesValue(big)},
		},
	})
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT payload FROM blobs ORDER BY id"),
		{
			SQL: "SELECT length(CAST($a AS Array(BYTES))) + length(CAST($b AS Array(BYTES)))",
			StepParams: map[string]StepRef{
				"a": refCols(0, "payload"),
				"b": refCols(0, "payload"),
			},
		},
	}, nil, nil)
	wantReason(t, "statement_memory exceeded on step_params cache hit", err, reasons.SizeLimitExceeded)
	de, ok := errors.AsType[*dberr.Error](err)
	if md := errMetadata(t, de, ok); md["limit"] != "statement_memory" || md["stepIndex"] != "1" {
		t.Errorf("statement_memory metadata = %v, want limit=statement_memory stepIndex=1", md)
	}

	// 13. OCC retry clears stepbind state and recomputes step_params on the new snapshot.
	origAdj := l.adj
	l.adj = &retryOnceAdjudicator{
		Adjudicator: origAdj,
		lsn: func() commitrequest.Answer {
			lsn, err := l.storage.Applied()
			if err != nil {
				t.Fatalf("Applied: %v", err)
			}
			return commitrequest.Answer{
				Kind:   commitrequest.Aborted,
				Reason: commitrequest.Conflict,
				LSN:    lsn,
				Read:   0,
			}
		},
		hook: func() {
			l.adj = origAdj
			batch(t, l, step("UPDATE items SET note = 'after-retry' WHERE id = 1"))
		},
	}
	retryRes, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
		step("SELECT note FROM items WHERE id = 1"),
		{SQL: "SELECT CAST($n AS Nullable(STRING))", StepParams: map[string]StepRef{"n": refCol(0, "note")}},
		{SQL: "INSERT INTO audit (id, note) VALUES (99, $n)", StepParams: map[string]StepRef{"n": refCol(0, "note")}},
	}, nil, nil)
	if err != nil {
		t.Fatalf("OCC retry with step_params = %v", err)
	}
	if got := retryRes[1].Rows[0][0].AsString(); got != "after-retry" {
		t.Fatalf("OCC retry saw stale step_params value %q, want %q", got, "after-retry")
	}

	// 14. runAloneBatch fallback executes with fresh stepbind state.
	aloneSteps := []Step{
		step("SELECT note FROM items WHERE id = 1"),
		{SQL: "SELECT CAST($n AS Nullable(STRING))", StepParams: map[string]StepRef{"n": refCol(0, "note")}},
	}
	aloneRes, err := l.runAloneBatch(t.Context(), &batchRun{
		req:    newRequest(t.Context(), tenant.Key{}),
		parsed: parseSteps(t, aloneSteps),
		steps:  aloneSteps,
		plans:  &plancache.Cache{},
	})
	if err != nil {
		t.Fatalf("runAloneBatch with step_params = %v", err)
	}
	if got := aloneRes[1].Rows[0][0].AsString(); got != "after-retry" {
		t.Fatalf("runAloneBatch step_params = %q, want %q", got, "after-retry")
	}
}

func TestStepParamsEmitAsyncDeferred(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE STREAM card_refresh (shop tk_string, sid INT64) TENANT KEY (shop)"),
	)
	a, err := tkString(l, "shop-A")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		col      string
		castType string
	}{
		{"_emitted_at", "_emitted_at", "TIMESTAMP"},
		{"_caused_by", "_caused_by", "Array(UUID)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := []Step{
				step("SELECT 1"),
				step("EMIT ASYNC INTO card_refresh (shop, sid) VALUES (CAST('shop-B' AS tk_string), 1) RETURNING " + tc.col),
				{SQL: "SELECT CAST($x AS " + tc.castType + ")", StepParams: map[string]StepRef{"x": refCol(1, tc.col)}},
			}
			// dry_run = true rejects the emitting step itself at its own stepIndex (1, not 0).
			_, _, err := l.ExecuteBatch(t.Context(), Batch{Tenant: a, DryRun: true, Steps: steps})
			wantReason(t, "dry_run EMIT ASYNC "+tc.name, err, reasons.InvalidRequest)
			de, ok := errors.AsType[*dberr.Error](err)
			if md := errMetadata(t, de, ok); md["stepIndex"] != "1" {
				t.Errorf("dry_run stepIndex = %q, want 1", md["stepIndex"])
			}

			// dry_run = false rejects the consuming step at its stepIndex (2).
			_, err = executeTx(l, t.Context(), a, steps, nil, nil)
			wantReason(t, "normal EMIT ASYNC "+tc.name, err, reasons.InvalidRequest)
			de, ok = errors.AsType[*dberr.Error](err)
			if md := errMetadata(t, de, ok); md["stepIndex"] != "2" {
				t.Errorf("normal stepIndex = %q, want 2", md["stepIndex"])
			}
		})
	}
}
