package queryprocessor

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func pendingTargetForJob(t *testing.T, tbl *catalog.Table, jid ids.JobID) (PendingDDLTarget, catalog.PendingDDLHeader) {
	t.Helper()
	for _, pending := range tbl.PendingDDL {
		if pending == nil || pending.DDLHeader().JobID != jid {
			continue
		}
		target := catalog.MatchPendingDDL(pending, catalog.PendingDDLCases[PendingDDLTarget]{
			AddIndex:   func(catalog.PendingAddIndex) PendingDDLTarget { return nil },
			AddUnique:  func(catalog.PendingAddUnique) PendingDDLTarget { return nil },
			RebuildKey: func(catalog.PendingRebuildKey) PendingDDLTarget { return nil },
			AddCheck: func(op catalog.PendingAddCheck) PendingDDLTarget {
				return ValidateCheckTarget{ConstraintID: op.ConstraintID}
			},
			AddLink: func(catalog.PendingAddLink) PendingDDLTarget { return nil },
			AddOnDelete: func(op catalog.PendingAddOnDelete) PendingDDLTarget {
				return ValidateOnDeleteTarget{HookID: op.HookID}
			},
			SetNotNull: func(op catalog.PendingSetNotNull) PendingDDLTarget {
				return ValidateNotNullTarget{ColumnID: op.ColumnID}
			},
			SetColumnTenantType: func(catalog.PendingSetColumnTenantType) PendingDDLTarget { return nil },
			BackfillColumn: func(op catalog.PendingBackfillColumn) PendingDDLTarget {
				return BackfillColumnTarget{ColumnID: op.ColumnID}
			},
		})
		if target == nil {
			t.Fatalf("job %s has unsupported pending DDL %T", jid, pending)
		}
		return target, pending.DDLHeader()
	}
	t.Fatalf("table %d missing pending DDL for job %s", tbl.ID, jid)
	return nil, catalog.PendingDDLHeader{}
}

func runDDLJobAllChunks(t *testing.T, l *Processor, coord *JobCoordinator, tableName, ddlSQL string, promoteDeleteOnly bool) (chunks int, total uint64, perChunk []uint64) {
	t.Helper()
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: ddlSQL,
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatalf("%s StartJob: %v", ddlSQL, err)
	}
	jid, err := ids.ParseJobID(res.JobID)
	if err != nil {
		t.Fatalf("%s ParseJobID: %v", ddlSQL, err)
	}
	job := mustSingleDDLJob(t, coord, jid)
	if promoteDeleteOnly {
		if _, err := coord.PromoteDDLJob(t.Context(), jid, job.Spec.TableID, catalog.StageDeleteOnly); err != nil {
			t.Fatalf("%s PromoteDDLJob: %v", ddlSQL, err)
		}
	}
	tbl := mustTable(t, l, tableName)
	target, hdr := pendingTargetForJob(t, tbl, jid)
	task := PendingDDLTask{
		TableID:      job.Spec.TableID,
		TenantTypeID: tbl.TenantTypeID(),
		JobID:        jid,
		Target:       target,
		Expected:     hdr,
	}
	for {
		out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, task, job.Record.Owner, BackfillMaxRows, false)
		if err != nil {
			t.Fatalf("%s ExecuteDDLChunk: %v", ddlSQL, err)
		}
		adv, ok := out.(ChunkAdvanced)
		if !ok {
			t.Fatalf("%s chunk = %T (%+v), want ChunkAdvanced", ddlSQL, out, out)
		}
		chunks++
		perChunk = append(perChunk, adv.ProcessedRows-total)
		total = adv.ProcessedRows
		if adv.Done {
			break
		}
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jid, job.Spec.TableID, total); err != nil {
		t.Fatalf("%s FinalizeDDLJob: %v", ddlSQL, err)
	}
	return chunks, total, perChunk
}

func TestTenantDDLBackfillExternalCells(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE tn_bf (tn tk_string, id INT64, big Nullable(BYTES), PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	const cellSize = 20 << 10
	payload := types.BytesValue(string(bytes.Repeat([]byte("e"), cellSize)))
	t1, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	t2, err := tkString(l, "t2")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		key tenant.Key
		id  int64
	}{
		{t1, 1},
		{t2, 2},
	} {
		if _, err := l.ExecuteTx(t.Context(), tc.key, []Step{
			step("INSERT INTO tn_bf (id, big) VALUES ($p1, $p2)", i64(tc.id), payload),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}

	coord := NewJobCoordinator(l)
	_, chkTotal, _ := runDDLJobAllChunks(t, l, coord, "tn_bf", "START JOB ALTER TABLE tn_bf ADD CONSTRAINT ck_big CHECK (byte_length(big) = 20480)", false)
	if chkTotal != 2 {
		t.Fatalf("CHECK processed %d rows, want 2", chkTotal)
	}

	_, genTotal, _ := runDDLJobAllChunks(t, l, coord, "tn_bf", "START JOB ALTER TABLE tn_bf ADD COLUMN big_len INT64 AS (byte_length(big)) STORED", true)
	if genTotal != 2 {
		t.Fatalf("ADD COLUMN STORED processed %d rows, want 2", genTotal)
	}

	_, typeTotal, _ := runDDLJobAllChunks(t, l, coord, "tn_bf", "START JOB ALTER TABLE tn_bf ALTER COLUMN big SET DATA TYPE BYTES", false)
	if typeTotal != 2 {
		t.Fatalf("ALTER COLUMN SET DATA TYPE processed %d rows, want 2", typeTotal)
	}

	for _, tc := range []struct {
		key tenant.Key
		id  int64
	}{
		{t1, 1},
		{t2, 2},
	} {
		var r queryRows
		if err := l.Query(t.Context(), tc.key, "SELECT id, byte_length(big), big_len FROM tn_bf", nil, &r); err != nil {
			t.Fatal(err)
		}
		if len(r.Rows) != 1 || r.Rows[0][0].AsInt64() != tc.id || r.Rows[0][1].AsInt64() != cellSize || r.Rows[0][2].AsInt64() != cellSize {
			t.Fatalf("tenant %v rows = %v, want [(%d, %d, %d)]", tc.key, r.Rows, tc.id, cellSize, cellSize)
		}
	}
}

func TestTenantDDLBackfillReadBytesBound(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE tn_rd (tn tk_string, id INT64, big BYTES, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tn, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	big1M := types.BytesValue(string(bytes.Repeat([]byte("r"), 1<<20)))
	const numRows = 8
	for i := int64(1); i <= numRows; i++ {
		if _, err := l.ExecuteTx(t.Context(), tn, []Step{
			step("INSERT INTO tn_rd (id, big) VALUES ($p1, $p2)", i64(i), big1M),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}

	coord := NewJobCoordinator(l)
	chunks, total, perChunk := runDDLJobAllChunks(t, l, coord, "tn_rd", "START JOB ALTER TABLE tn_rd ADD CONSTRAINT ck_rd CHECK (byte_length(big) > 0)", false)
	var rowChunks int
	for i, delta := range perChunk {
		if delta == 0 {
			continue
		}
		rowChunks++
		if delta != 1 {
			t.Fatalf("chunk %d processed %d rows (perChunk=%v), want 1 under BackfillTargetReadBytes", i, delta, perChunk)
		}
	}
	if total != numRows || rowChunks != numRows {
		t.Fatalf("TENANT KEY CHECK backfill took %d row chunks (%d total chunks) for %d rows (perChunk=%v), want %d row chunks of 1 row each", rowChunks, chunks, total, perChunk, numRows)
	}
}

func TestBackfillRaceDoesNotLeaveOrphanRowCell(t *testing.T) {
	big := types.BytesValue(string(bytes.Repeat([]byte("x"), 20<<10)))
	big2 := types.BytesValue(string(bytes.Repeat([]byte("y"), 20<<10)))
	small := types.BytesValue("s")
	for _, tc := range []struct {
		name  string
		steps []Step
	}{
		{"delete+insert small", []Step{
			step("DELETE FROM r WHERE id = 1"),
			step("INSERT INTO r (id, big) VALUES (1, $p1)", small)}},
		{"delete+insert ext+update small", []Step{
			step("DELETE FROM r WHERE id = 1"),
			step("INSERT INTO r (id, big) VALUES (1, $p1)", big2),
			step("UPDATE r SET big = $p1 WHERE id = 1", small)}},
		{"delete+insert ext+delete", []Step{
			step("DELETE FROM r WHERE id = 1"),
			step("INSERT INTO r (id, big) VALUES (1, $p1)", big2),
			step("DELETE FROM r WHERE id = 1")}},
		{"update ext+delete", []Step{
			step("UPDATE r SET big = $p1 WHERE id = 1", big2),
			step("DELETE FROM r WHERE id = 1")}},
		{"update ext+update small", []Step{
			step("UPDATE r SET big = $p1 WHERE id = 1", big2),
			step("UPDATE r SET big = $p1 WHERE id = 1", small)}},
		{"delete+insert same", []Step{
			step("DELETE FROM r WHERE id = 1"),
			step("INSERT INTO r (id, big) VALUES (1, $p1)", big)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			batch(t, l, step("CREATE TABLE r (id INT64, big BYTES, PRIMARY KEY (id))"))
			batch(t, l, step("INSERT INTO r (id, big) VALUES (1, $p1), (2, $p1)", big))
			coord := NewJobCoordinator(l)
			res, _, err := l.StartJob(t.Context(), StartJobRequest{
				SQL: "START JOB ALTER TABLE r ADD COLUMN g BYTES AS (big) STORED",
				Cap: internalcap.MintLoopbackJob(),
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			jid, err := ids.ParseJobID(res.JobID)
			if err != nil {
				t.Fatal(err)
			}
			job := mustSingleDDLJob(t, coord, jid)
			if _, err := coord.PromoteDDLJob(t.Context(), jid, job.Spec.TableID, catalog.StageDeleteOnly); err != nil {
				t.Fatal(err)
			}
			tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
			if err != nil {
				t.Fatal(err)
			}
			orig := l.adj
			var ranChunk atomic.Bool
			var sawBuildAgain bool
			l.adj = &jobHookAdj{Adjudicator: orig, commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
				if len(req.BackfillWrites) == 0 && ranChunk.CompareAndSwap(false, true) {
					out, err := coord.ExecuteDDLChunk(ctx, shardmap.GlobalID, tasks[0], job.Record.Owner, 1024, false)
					if err != nil {
						return commitrequest.Answer{}, err
					}
					if _, ok := out.(ChunkAdvanced); !ok {
						t.Errorf("chunk = %T (%+v), want ChunkAdvanced", out, out)
					}
				}
				ans, err := orig.Commit(ctx, req)
				if len(req.BackfillWrites) == 0 && ans.Kind == commitrequest.BuildAgain {
					sawBuildAgain = true
				}
				return ans, err
			}}
			_, err = l.ExecuteTx(t.Context(), tenant.Key{}, tc.steps, nil, nil)
			l.adj = orig
			if err != nil {
				t.Fatalf("ExecuteTx: %v", err)
			}
			s, err := l.confirmedSnapshot(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			if err := codec.VerifyRowCells(s.Scan, s.Get); err != nil {
				t.Errorf("VerifyRowCells: %v", err)
			}
			if !sawBuildAgain {
				t.Error("expected concurrent backfill chunk to trigger BuildAgain")
			}
		})
	}
}

func TestUpdateToExternalCellThenDeleteOmitsRowCellDelete(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	small := types.BytesValue("s")
	big := types.BytesValue(string(bytes.Repeat([]byte("x"), 20<<10)))
	batch(t, l, step("CREATE TABLE r (id INT64, big BYTES, PRIMARY KEY (id))"))
	batch(t, l, step("INSERT INTO r (id, big) VALUES (1, $p1)", small))

	orig := l.adj
	var sawCommit bool
	var sawRowDelete bool
	var cellDeletes [][]byte
	l.adj = &jobHookAdj{Adjudicator: orig, commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
		ans, err := orig.Commit(ctx, req)
		if err == nil && ans.Kind == commitrequest.Committed {
			sawCommit = true
			for _, m := range req.Mutations {
				del, ok := m.(logentry.TableDelete)
				if !ok {
					continue
				}
				kind, known := keys.KindOf(del.Key)
				if !known {
					continue
				}
				if kind == keys.TableRow {
					sawRowDelete = true
					continue
				}
				if kind == keys.RowCell {
					cellDeletes = append(cellDeletes, bytes.Clone(del.Key))
				}
			}
		}
		return ans, err
	}}
	_, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE r SET big = $p1 WHERE id = 1", big),
		step("DELETE FROM r WHERE id = 1"),
	}, nil, nil)
	l.adj = orig
	if err != nil {
		t.Fatalf("ExecuteTx: %v", err)
	}
	if !sawCommit || !sawRowDelete {
		t.Fatalf("sawCommit=%t sawRowDelete=%t, want both true", sawCommit, sawRowDelete)
	}
	if len(cellDeletes) != 0 {
		t.Fatalf("committed entry unexpectedly deletes row_cell keys: %x", cellDeletes)
	}
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := codec.VerifyRowCells(s.Scan, s.Get); err != nil {
		t.Fatalf("VerifyRowCells: %v", err)
	}
}
