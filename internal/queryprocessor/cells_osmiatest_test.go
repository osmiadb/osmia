//go:build osmiatest

package queryprocessor

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func bval(b []byte) types.Value { return types.BytesValue(string(b)) }

func mustVerifyRowCellsQP(t *testing.T, l *Processor) {
	t.Helper()
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := codec.VerifyRowCells(s.Scan, s.Get); err != nil {
		t.Fatalf("VerifyRowCells: %v", err)
	}
}

// Verification #5c: SHARED index backfill copies raw table_row values while
// preserving external cell marks and passes VerifyRowCells.
func TestSharedIndexBackfillPreservesExternalCellMarks(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE sh_idx (id INT64, k INT64, big BYTES, PRIMARY KEY (id)) SHARED"))
	bigVal := bytes.Repeat([]byte("x"), 20<<10)
	for i := int64(1); i <= 4; i++ {
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO sh_idx (id, k, big) VALUES ($p1, $p2, $p3)", i64(i), i64(i*10), bval(bigVal)),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	coord := NewJobCoordinator(l)
	resIdx, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh_idx ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidIdx, _ := ids.ParseJobID(resIdx.JobID)
	jobIdx := mustSingleDDLJob(t, coord, jidIdx)
	if _, err := coord.PromoteDDLJob(t.Context(), jidIdx, jobIdx.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksIdx, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	for _, task := range tasksIdx {
		if task.JobID == jidIdx {
			if _, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, task, jobIdx.Record.Owner, 1024, false); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidIdx, jobIdx.Spec.TableID, 4); err != nil {
		t.Fatal(err)
	}
	mustVerifyRowCellsQP(t, l)
}

// Verification #9: DDL backfill chunks respect BackfillTargetReadBytes + 1 row
// and BackfillTargetWriteBytes + 1 row when external cells are enabled.
func TestBackfillChunksBoundExternalCellReadsAndWrites(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE bf_rd (id INT64, big BYTES, PRIMARY KEY (id))"),
		step("CREATE TABLE bf_wr (id INT64, note INT64, PRIMARY KEY (id))"),
	)
	big1M := bytes.Repeat([]byte("r"), 1<<20)
	for i := int64(1); i <= 8; i++ {
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO bf_rd (id, big) VALUES ($p1, $p2)", i64(i), bval(big1M)),
			step("INSERT INTO bf_wr (id, note) VALUES ($p1, $p2)", i64(i), i64(i)),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	coord := NewJobCoordinator(l)

	// Read bound: CHECK on 1 MiB column across 8 rows (2 MiB read target + 1 row).
	resChk, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE bf_rd ADD CONSTRAINT ck_r CHECK (byte_length(big) > 0)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidChk, _ := ids.ParseJobID(resChk.JobID)
	jobChk := mustSingleDDLJob(t, coord, jidChk)
	var chkChunks int
	var chkTotal uint64
	for {
		tasks, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		var task PendingDDLTask
		for _, tk := range tasks {
			if tk.JobID == jidChk {
				task = tk
			}
		}
		out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, task, jobChk.Record.Owner, 1024, false)
		if err != nil {
			t.Fatal(err)
		}
		adv, ok := out.(ChunkAdvanced)
		if !ok {
			t.Fatalf("CHECK chunk = %T (%+v), want ChunkAdvanced", out, out)
		}
		chkChunks++
		delta := adv.ProcessedRows - chkTotal
		chkTotal = adv.ProcessedRows
		if delta == 0 || delta > 3 {
			t.Fatalf("CHECK chunk processed %d rows of 1 MiB each (> BackfillTargetReadBytes + 1 row)", delta)
		}
		if adv.Done {
			break
		}
	}
	if chkChunks < 3 || chkTotal != 8 {
		t.Fatalf("CHECK backfill took %d chunks for %d rows, want >= 3 chunks and 8 rows", chkChunks, chkTotal)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidChk, jobChk.Spec.TableID, chkTotal); err != nil {
		t.Fatal(err)
	}

	// Write bound: ADD COLUMN with ~900 KiB DEFAULT (under 1 MiB SQL statement limit)
	// across 8 rows; 4 rows = 3.6 MiB < 4 MiB, 5 rows = 4.5 MiB >= 4 MiB (+1 row).
	bigDef := strings.Repeat("w", 900<<10)
	resWr, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE bf_wr ADD COLUMN big_def Nullable(STRING) DEFAULT CAST(uuidv7() AS STRING) || '" + bigDef + "'",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidWr, _ := ids.ParseJobID(resWr.JobID)
	jobWr := mustSingleDDLJob(t, coord, jidWr)
	if _, err := coord.PromoteDDLJob(t.Context(), jidWr, jobWr.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	var wrChunks int
	var wrTotal uint64
	for {
		tasks, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		var task PendingDDLTask
		for _, tk := range tasks {
			if tk.JobID == jidWr {
				task = tk
			}
		}
		if task.JobID != jidWr {
			t.Fatalf("jobWr %s not in ListShardPendingDDL (got %+v)", jidWr, tasks)
		}
		out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, task, jobWr.Record.Owner, 1024, false)
		if err != nil {
			t.Fatal(err)
		}
		adv, ok := out.(ChunkAdvanced)
		if !ok {
			t.Fatalf("ADD COLUMN chunk = %T (%+v), want ChunkAdvanced", out, out)
		}
		wrChunks++
		delta := adv.ProcessedRows - wrTotal
		wrTotal = adv.ProcessedRows
		if delta == 0 || delta > 5 {
			t.Fatalf("ADD COLUMN chunk processed %d rows of 900 KiB each (> BackfillTargetWriteBytes + 1 row)", delta)
		}
		if adv.Done {
			break
		}
	}
	if wrChunks < 2 || wrTotal != 8 {
		t.Fatalf("ADD COLUMN backfill took %d chunks for %d rows, want >= 2 chunks and 8 rows", wrChunks, wrTotal)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidWr, jobWr.Spec.TableID, wrTotal); err != nil {
		t.Fatal(err)
	}
	mustVerifyRowCellsQP(t, l)
}

// A column TTL that clears a value of an external cell compares the old cell by
// its mark, reports the column as cleared, and removes the cell.
func TestColumnTTLClearsExternalCell(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	due := clk.WallNow().Time().Truncate(time.Microsecond).Add(-time.Hour)
	batch(t, l, step("CREATE TABLE ttl_cell (id INT64, exp TIMESTAMP, body Nullable(BYTES) TTL (exp) SET NULL, PRIMARY KEY (id))"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO ttl_cell (id, exp, body) VALUES (1, "+ttlTS(due)+", $p1)", bval(bytes.Repeat([]byte("x"), 20<<10))),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	tid := tableIDOf(t, l, "ttl_cell")
	span, err := tablekey.RowCellSpan(tid, keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	countCells := func() (n int) {
		t.Helper()
		s, err := l.confirmedSnapshot(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		if err := s.Scan(span.Start, span.End, func(_, _ []byte) error {
			n++
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := countCells(); n != 1 {
		t.Fatalf("row_cell entries before TTL = %d, want 1", n)
	}

	out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tid})
	if err != nil {
		t.Fatal(err)
	}
	c, ok := out.(TTLChunkCommitted)
	if !ok {
		t.Fatalf("outcome = %#v, want TTLChunkCommitted", out)
	}
	if len(c.ClearedColumns) != 1 || c.ClearedColumns[0].Name != "body" || c.ClearedColumns[0].Count != 1 {
		t.Fatalf("ClearedColumns = %v, want [{body 1}]", c.ClearedColumns)
	}
	if n := countCells(); n != 0 {
		t.Fatalf("row_cell entries after TTL = %d, want 0", n)
	}
	mustVerifyRowCellsQP(t, l)
}
