package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type jobHookAdj struct {
	Adjudicator
	commitFn     func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error)
	takeNumberFn func(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error)
	aloneFn      func(ctx context.Context) (Alone, error)
}

func (a *jobHookAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if a.commitFn != nil {
		return a.commitFn(ctx, req)
	}
	return a.Adjudicator.Commit(ctx, req)
}

func (a *jobHookAdj) TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error) {
	if a.takeNumberFn != nil {
		return a.takeNumberFn(ctx, m, limit, floor, snapshot, read)
	}
	return a.Adjudicator.TakeNumber(ctx, m, limit, floor, snapshot, read)
}

func (a *jobHookAdj) Alone(ctx context.Context) (Alone, error) {
	if a.aloneFn != nil {
		return a.aloneFn(ctx)
	}
	return a.Adjudicator.Alone(ctx)
}

type jobHookAlone struct {
	Alone
	commitFn     func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error)
	takeNumberFn func(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error)
}

func (a *jobHookAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if a.commitFn != nil {
		return a.commitFn(ctx, req)
	}
	return a.Alone.Commit(ctx, req)
}

func (a *jobHookAlone) TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error) {
	if a.takeNumberFn != nil {
		return a.takeNumberFn(ctx, m, limit, floor, snapshot, read)
	}
	return a.Alone.TakeNumber(ctx, m, limit, floor, snapshot, read)
}

type jobHookJournal struct {
	snapshots.Journal
	readLSNFn func(ctx context.Context) (logentry.LSN, error)
}

func (j *jobHookJournal) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	if j.readLSNFn != nil {
		return j.readLSNFn(ctx)
	}
	return j.Journal.ReadLSN(ctx)
}

// mustSingleDDLJob returns the Meta DDL job jid, finished or not.
func mustSingleDDLJob(t *testing.T, coord *JobCoordinator, jid ids.JobID) MetaDDLJob {
	t.Helper()
	rec := readJobRecordDirect(t, coord.meta, jid)
	spec, isDDL := rec.Spec.(jobfmt.DDLJobSpec)
	if !isDDL {
		t.Fatalf("job %s spec = %T, want DDLJobSpec", jid, rec.Spec)
	}
	v, err := coord.meta.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	catVer := v.CatalogVersion()
	cv := coord.meta.catalogs.Take(catVer)
	defer coord.meta.catalogs.Release(cv)
	job, err := metaDDLJobOf(cv.Reader(v.Get), catVer, rec, spec)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func TestNonPublicIndexExcludedFromReadsAndWrites(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE p_none (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE p_pub (id INT64, k INT64, pub INT64, PRIMARY KEY (id), INDEX (pub))"),
		step("CREATE TABLE c_none (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO p_none)"),
		step("CREATE TABLE c_pub (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO p_pub)"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO p_none (id, k) VALUES (1, 10), (2, 20)"),
		step("INSERT INTO p_pub (id, k, pub) VALUES (1, 10, 100), (2, 20, 200)"),
		step("INSERT INTO c_none (id, pid) VALUES (1, 1), (2, 2)"),
		step("INSERT INTO c_pub (id, pid) VALUES (1, 1), (2, 2)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)

	checkStage := func(stageName, tbl, child string) {
		t.Helper()
		checks := []struct {
			name string
			sql  string
			want int
		}{
			{"where_eq", "SELECT id FROM " + tbl + " WHERE k = 10", 1},
			{"where_gt", "SELECT id FROM " + tbl + " WHERE k > 5", 2},
			{"where_not_eq", "SELECT id FROM " + tbl + " WHERE NOT (k = 10)", 1},
			{"order_by_limit", "SELECT id FROM " + tbl + " ORDER BY k LIMIT 1", 1},
			{"link_pred", "SELECT id FROM " + child + " WHERE p.k = 10", 1},
			{"link_order_by", "SELECT id FROM " + child + " ORDER BY p.k LIMIT 1", 1},
		}
		for _, ch := range checks {
			var qr queryRows
			if err := l.Query(t.Context(), tenant.Key{}, ch.sql, nil, &qr); err != nil {
				t.Fatalf("%s %s %s (%s) failed: %v", stageName, tbl, ch.name, ch.sql, err)
			}
			if len(qr.Rows) != ch.want {
				t.Fatalf("%s %s %s (%s) returned %d rows, want %d", stageName, tbl, ch.name, ch.sql, len(qr.Rows), ch.want)
			}
		}
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("UPDATE " + tbl + " SET k = k + 0 WHERE k = 10")}, nil, nil); err != nil {
			t.Fatalf("%s %s UPDATE WHERE failed: %v", stageName, tbl, err)
		}
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("DELETE FROM " + child + " WHERE pid = 2"),
			step("DELETE FROM " + tbl + " WHERE k = 20"),
		}, nil, nil); err != nil {
			t.Fatalf("%s %s DELETE WHERE failed: %v", stageName, tbl, err)
		}
		ins := "INSERT INTO " + tbl + " (id, k) VALUES (2, 20)"
		if tbl == "p_pub" {
			ins = "INSERT INTO " + tbl + " (id, k, pub) VALUES (2, 20, 200)"
		}
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step(ins),
			step("INSERT INTO " + child + " (id, pid) VALUES (2, 2)"),
		}, nil, nil); err != nil {
			t.Fatalf("%s %s re-insert failed: %v", stageName, tbl, err)
		}
		if stageName != "PUBLIC" {
			var ex queryRows
			if err := l.Query(t.Context(), tenant.Key{}, "EXPLAIN SELECT id FROM "+tbl+" WHERE k = 10", nil, &ex); err != nil {
				t.Fatalf("%s %s EXPLAIN failed: %v", stageName, tbl, err)
			}
			for _, row := range ex.Rows {
				for _, cell := range row {
					if strings.Contains(fmt.Sprint(cell), "k") && strings.Contains(fmt.Sprint(cell), "INDEX") {
						t.Fatalf("%s %s EXPLAIN leaked non-public index k: %v", stageName, tbl, row)
					}
				}
			}
		}
	}

	for _, pair := range [][2]string{{"p_none", "c_none"}, {"p_pub", "c_pub"}} {
		tbl, child := pair[0], pair[1]
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB ALTER TABLE " + tbl + " ADD INDEX (k)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jid, _ := ids.ParseJobID(res.JobID)
		job := mustSingleDDLJob(t, coord, jid)
		tblID := job.Spec.TableID

		checkStage("DELETE_ONLY", tbl, child)

		if _, err := coord.PromoteDDLJob(t.Context(), jid, tblID, catalog.StageDeleteOnly); err != nil {
			t.Fatal(err)
		}
		checkStage("WRITE_ONLY", tbl, child)

		tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("tasks for %s = (%+v, %v), want 1", tbl, tasks, err)
		}
		out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], job.Record.Owner, 1024, false)
		if err != nil {
			t.Fatal(err)
		}
		adv, ok := out.(ChunkAdvanced)
		if !ok || !adv.Done {
			t.Fatalf("chunk for %s = %T (%+v), want ChunkAdvanced{Done:true}", tbl, out, out)
		}
		// F6c: once CursorBucketDone is persisted, ListShardPendingDDL filters it out.
		afterDone, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		if err != nil || len(afterDone) != 0 {
			t.Fatalf("ListShardPendingDDL after Done = (%+v, %v), want 0", afterDone, err)
		}
		if _, err := coord.FinalizeDDLJob(t.Context(), jid, tblID, adv.ProcessedRows); err != nil {
			t.Fatal(err)
		}
		checkStage("PUBLIC", tbl, child)
	}
}

func TestSharedBuildAgainPreservesResidualRowIDIndexAndMap(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE sh (id INT64, k INT64, PRIMARY KEY (id)) SHARED"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO sh (id, k) VALUES (1, 10)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	res1, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid1, _ := ids.ParseJobID(res1.JobID)
	job1 := mustSingleDDLJob(t, coord, jid1)
	tblID := job1.Spec.TableID
	if _, err := coord.PromoteDDLJob(t.Context(), jid1, tblID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasks1, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	out1, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks1[0], job1.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jid1, tblID, out1.(ChunkAdvanced).ProcessedRows); err != nil {
		t.Fatal(err)
	}

	// Drop index and insert row 2 (rowID==0) alongside residual row 1 (rowID!=0).
	batch(t, l, step("ALTER TABLE sh DROP INDEX (k)"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO sh (id, k) VALUES (2, 10)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	desc, _, _ := s.Catalog().Reader(s.Get).Descriptor(tblID)
	ct := codec.Prepare(catalog.TableRef{Def: desc.(*catalog.Table), Name: "public.sh"})
	var row1ID ids.RowID
	rowSpan := catalog.RowSpan(tblID)
	if err := s.Scan(rowSpan.Start, rowSpan.End, func(k, v []byte) error {
		st, derr := ct.DecodeStored(k, v)
		if derr == nil && st.RowID() != 0 && row1ID == 0 {
			row1ID = st.RowID()
		}
		return derr
	}); err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	_ = s.Close()
	if row1ID == 0 {
		t.Fatal("expected residual rowID != 0 on row 1")
	}

	res2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid2, _ := ids.ParseJobID(res2.JobID)
	job2 := mustSingleDDLJob(t, coord, jid2)
	if _, err := coord.PromoteDDLJob(t.Context(), jid2, tblID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasks2, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)

	// Force BuildAgain via an unrelated CREATE TABLE committed before the chunk commit.
	origAdj := l.adj
	var injected atomic.Bool
	l.adj = &jobHookAdj{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if len(req.BackfillWrites) > 0 && injected.CompareAndSwap(false, true) {
				l.adj = origAdj
				_, meta, derr := l.ExecuteCatalogTx(ctx, []Step{step("CREATE TABLE unrelated (id INT64, PRIMARY KEY (id))")}, nil, nil)
				if derr != nil {
					return commitrequest.Answer{}, derr
				}
				return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: meta.CatalogVersion}, nil
			}
			return origAdj.Commit(ctx, req)
		},
	}
	outBA, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks2[0], job2.Record.Owner, 1024, false)
	l.adj = origAdj
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := outBA.(ChunkConflict); !ok {
		t.Fatalf("BuildAgain chunk outcome = %T (%+v), want ChunkConflict", outBA, outBA)
	}
	if !injected.Load() {
		t.Fatal("expected BuildAgain hook to fire")
	}

	// Retry cleanly at new catalog version.
	out2, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks2[0], job2.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	adv2, ok := out2.(ChunkAdvanced)
	if !ok || !adv2.Done || adv2.ProcessedRows != 2 {
		t.Fatalf("retry chunk outcome = %T (%+v), want ChunkAdvanced{ProcessedRows:2, Done:true}", out2, out2)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jid2, tblID, adv2.ProcessedRows); err != nil {
		t.Fatal(err)
	}

	var qr queryRows
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT id FROM sh WHERE k = 10", nil, &qr); err != nil {
		t.Fatal(err)
	}
	if len(qr.Rows) != 2 {
		t.Fatalf("SELECT id FROM sh WHERE k = 10 returned %d rows, want 2 (%v)", len(qr.Rows), qr.Rows)
	}
	s, _ = l.confirmedSnapshot(t.Context(), 0)
	mapKey, _ := tablekey.RowIdMapKey(tblID, keyspace.NoTenant(), row1ID)
	_, found, _ := s.Get(mapKey)
	_ = s.Close()
	if !found {
		t.Fatalf("residual rowID %d lost its 0x19 RowIdMapKey after BuildAgain retry", row1ID)
	}
}

func TestBackfillWritesExcludedFromConflictLane(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE sh (id INT64, k INT64, PRIMARY KEY (id)) SHARED"),
		step("CREATE TABLE other (id INT64, PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO sh (id, k) VALUES (1, 10)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid, _ := ids.ParseJobID(res.JobID)
	job := mustSingleDDLJob(t, coord, jid)
	if _, err := coord.PromoteDDLJob(t.Context(), jid, job.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasks, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)

	var sawBackfill, leakedInWrites bool
	origAdj := l.adj
	l.adj = &jobHookAdj{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if len(req.BackfillWrites) > 0 {
				sawBackfill = true
				bfSet := map[string]struct{}{}
				for _, r := range req.BackfillWrites {
					bfSet[string(r.Lower)] = struct{}{}
				}
				for _, w := range req.Writes {
					if _, dup := bfSet[string(w.Lower)]; dup {
						leakedInWrites = true
					}
				}
			}
			return origAdj.Commit(ctx, req)
		},
	}
	txErr := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("SELECT k FROM sh WHERE id = 1")); err != nil {
			return Rollback, err
		}
		if _, err := it.Execute(step("INSERT INTO other (id) VALUES (1)")); err != nil {
			return Rollback, err
		}
		out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], job.Record.Owner, 1024, false)
		if err != nil {
			return Rollback, err
		}
		if _, ok := out.(ChunkAdvanced); !ok {
			return Rollback, fmt.Errorf("chunk = %T (%+v), want ChunkAdvanced", out, out)
		}
		return Commit, nil
	})
	l.adj = origAdj
	if txErr != nil {
		t.Fatalf("interactive tx reading SHARED row during backfill failed: %v", txErr)
	}
	if !sawBackfill {
		t.Fatal("expected non-empty req.BackfillWrites")
	}
	if leakedInWrites {
		t.Fatal("BackfillWrites key leaked into req.Writes conflict lane")
	}
}

func TestChunkErrorClassificationRetryableAndPermanent(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE sh (id INT64, k STRING, PRIMARY KEY (id)) SHARED"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO sh (id, k) VALUES (1, 'ok')")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid, _ := ids.ParseJobID(res.JobID)
	job := mustSingleDDLJob(t, coord, jid)
	if _, err := coord.PromoteDDLJob(t.Context(), jid, job.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasks, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	origAdj := l.adj
	defer func() { l.adj = origAdj }()

	runWith := func(adj Adjudicator, maxRows int) ChunkOutcome {
		t.Helper()
		l.adj = adj
		out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], job.Record.Owner, maxRows, false)
		if err != nil {
			t.Fatalf("ExecuteDDLChunk unexpected err: %v", err)
		}
		return out
	}

	if out := runWith(&jobHookAdj{
		Adjudicator: origAdj,
		takeNumberFn: func(context.Context, commitrequest.Mark, uint64, uint64, logentry.LSN, commitrequest.ReadCounter) (uint64, error) {
			return 0, dberr.New(reasons.LeaderUnavailable, "lost leadership")
		},
	}, 1024); !isChunkType[ChunkNotLeader](out) {
		t.Fatalf("LEADER_UNAVAILABLE TakeNumber = %T, want ChunkNotLeader", out)
	}

	if out := runWith(&jobHookAdj{
		Adjudicator: origAdj,
		takeNumberFn: func(context.Context, commitrequest.Mark, uint64, uint64, logentry.LSN, commitrequest.ReadCounter) (uint64, error) {
			return 0, commitrequest.CounterDeleted{Deleted: 9}
		},
	}, 1024); !isChunkType[ChunkConflict](out) {
		t.Fatalf("CounterDeleted TakeNumber = %T, want ChunkConflict", out)
	}

	for _, reason := range []reasons.Error{
		reasons.TxConflict,
		reasons.SnapshotExpired,
		reasons.ServerBusy,
		reasons.CommitResultUnknown,
	} {
		out := runWith(&jobHookAdj{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{}, dberr.New(reason, "transient")
			},
		}, 1024)
		if !isChunkType[ChunkConflict](out) {
			t.Fatalf("commit %s = %T, want ChunkConflict", reason.Reason(), out)
		}
	}

	if out := runWith(&jobHookAdj{
		Adjudicator: origAdj,
		commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{}, dberr.New(reasons.DiskFull, "full")
		},
	}, 1024); !isChunkType[ChunkDiskFull](out) {
		t.Fatalf("commit DISK_FULL = %T, want ChunkDiskFull", out)
	}

	if out := runWith(&jobHookAdj{
		Adjudicator: origAdj,
		commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{}, dberr.New(reasons.TxTooLarge, "too large")
		},
	}, 2); !isChunkType[ChunkConflict](out) {
		t.Fatalf("commit TX_TOO_LARGE maxRows=2 = %T, want ChunkConflict", out)
	}

	outLarge1 := runWith(&jobHookAdj{
		Adjudicator: origAdj,
		commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{}, dberr.New(reasons.TxTooLarge, "too large")
		},
	}, 1)
	if cf, ok := outLarge1.(ChunkFailed); !ok || cf.Reason != reasons.TxTooLarge {
		t.Fatalf("commit TX_TOO_LARGE maxRows=1 = %T (%+v), want ChunkFailed{TX_TOO_LARGE}", outLarge1, outLarge1)
	}

	// Permanent INVALID_VALUE (>4 KiB index key inserted before ADD INDEX).
	l.adj = origAdj
	batch(t, l, step("CREATE TABLE sh_inv (id INT64, k STRING, PRIMARY KEY (id)) SHARED"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO sh_inv (id, k) VALUES (1, $p1)", str(strings.Repeat("z", 5000)))}, nil, nil); err != nil {
		t.Fatal(err)
	}
	resInv, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh_inv ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidInv, _ := ids.ParseJobID(resInv.JobID)
	jobInv := mustSingleDDLJob(t, coord, jidInv)
	if _, err := coord.PromoteDDLJob(t.Context(), jidInv, jobInv.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksInv, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil {
		t.Fatal(err)
	}
	var invTask PendingDDLTask
	for _, tk := range tasksInv {
		if tk.JobID == jidInv {
			invTask = tk
		}
	}
	outInv, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, invTask, jobInv.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	if cf, ok := outInv.(ChunkFailed); !ok || cf.Reason != reasons.InvalidValue {
		t.Fatalf("oversized index key = %T (%+v), want ChunkFailed{INVALID_VALUE}", outInv, outInv)
	}
}

func isChunkType[T ChunkOutcome](out ChunkOutcome) bool {
	_, ok := out.(T)
	return ok
}

func TestSweepOrphanProgressConfirmsMetaAndPreservesNonTerminal(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE sw (id INT64, k INT64, PRIMARY KEY (id))"))
	coord := NewJobCoordinator(l)

	activeID, _ := ids.JobIDFromBytes([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xa1})
	orphanID, _ := ids.JobIDFromBytes([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xb2})
	activeProgKey := keyspace.JobProgressKey(0, 0, activeID)
	orphanProgKey := keyspace.JobProgressKey(0, 0, orphanID)
	progVal, _ := jobfmt.EncodeJobProgress(jobfmt.JobProgress{JobID: activeID, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorNotStarted{}})
	orphanVal, _ := jobfmt.EncodeJobProgress(jobfmt.JobProgress{JobID: orphanID, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorNotStarted{}})
	activeRec, _ := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            activeID,
		Statement:     "START JOB ALTER TABLE sw ADD INDEX (k)",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     1,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 1, CatalogVersion: 1},
	})
	s, _ := l.confirmedSnapshot(t.Context(), 0)
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	if err := tx.Put(keyspace.JobKey(activeID), activeRec); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(activeProgKey, progVal); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(orphanProgKey, orphanVal); err != nil {
		t.Fatal(err)
	}
	if _, err := l.commitCatalog(t.Context(), tx, l.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		t.Fatal(err)
	}

	// Non-leading / unconfirmed Meta must refuse and leave both keys untouched.
	origJournal := l.journal
	var readLSNCalls atomic.Int64
	l.journal = &jobHookJournal{
		Journal: origJournal,
		readLSNFn: func(context.Context) (logentry.LSN, error) {
			readLSNCalls.Add(1)
			return 0, dberr.New(reasons.LeaderUnavailable, "meta not leading")
		},
	}
	_, err := coord.SweepOrphanProgress(t.Context(), shardmap.GlobalID)
	l.journal = origJournal
	wantReason(t, "unconfirmed meta sweep", err, reasons.LeaderUnavailable)
	if readLSNCalls.Load() == 0 {
		t.Fatal("SweepOrphanProgress did not call Meta readLSN")
	}
	s, _ = l.confirmedSnapshot(t.Context(), 0)
	_, hasOrphan, _ := s.Get(orphanProgKey)
	_, hasActive, _ := s.Get(activeProgKey)
	_ = s.Close()
	if !hasOrphan || !hasActive {
		t.Fatalf("refused sweep touched keys: hasOrphan=%v hasActive=%v", hasOrphan, hasActive)
	}

	// A Meta state that does not reach the confirmed LSN refuses the sweep.
	refuseUnapplied := func(step string) {
		t.Helper()
		l.journal = &jobHookJournal{
			Journal: origJournal,
			readLSNFn: func(context.Context) (logentry.LSN, error) {
				return math.MaxInt64, nil
			},
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := coord.SweepOrphanProgress(ctx, shardmap.GlobalID)
		l.journal = origJournal
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("%s: sweep = %v, want the end of its context", step, err)
		}
	}
	refuseUnapplied("unapplied meta sweep with an orphan")
	s, _ = l.confirmedSnapshot(t.Context(), 0)
	_, hasOrphan, _ = s.Get(orphanProgKey)
	_ = s.Close()
	if !hasOrphan {
		t.Fatal("unapplied meta sweep deleted the orphan key")
	}

	// Confirmed Meta sweeps orphan while preserving non-terminal 0x06 job.
	l.journal = &jobHookJournal{
		Journal: origJournal,
		readLSNFn: func(ctx context.Context) (logentry.LSN, error) {
			readLSNCalls.Add(1)
			return origJournal.ReadLSN(ctx)
		},
	}
	swept, err := coord.SweepOrphanProgress(t.Context(), shardmap.GlobalID)
	l.journal = origJournal
	if n, ok := swept.Get(); err != nil || !ok || n != 1 {
		t.Fatalf("SweepOrphanProgress = (%v, %v), want (1, nil)", swept, err)
	}
	s, _ = l.confirmedSnapshot(t.Context(), 0)
	_, hasOrphan, _ = s.Get(orphanProgKey)
	_, hasActive, _ = s.Get(activeProgKey)
	_ = s.Close()
	if hasOrphan || !hasActive {
		t.Fatalf("after confirmed sweep: hasOrphan=%v hasActive=%v, want (false, true)", hasOrphan, hasActive)
	}

	// Even with zero orphan candidates, non-leading Meta must still fail
	// readLSN inside SweepOrphanProgress (proving Meta confirmation happens
	// before scanning shard 0x27 keys, not only inside TenantSnapshot on delete).
	readLSNCalls.Store(0)
	l.journal = &jobHookJournal{
		Journal: origJournal,
		readLSNFn: func(context.Context) (logentry.LSN, error) {
			readLSNCalls.Add(1)
			return 0, dberr.New(reasons.LeaderUnavailable, "meta not leading")
		},
	}
	_, err = coord.SweepOrphanProgress(t.Context(), shardmap.GlobalID)
	l.journal = origJournal
	wantReason(t, "unconfirmed meta empty sweep", err, reasons.LeaderUnavailable)
	if readLSNCalls.Load() == 0 {
		t.Fatal("SweepOrphanProgress did not call Meta readLSN when no orphans existed")
	}
	refuseUnapplied("unapplied meta sweep with no orphan")
}

func TestJobTimestampsLimitsPrivilegeLossAndDroppedSpans(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE ok_t (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE fail_t (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE sh_drop (id INT64, k INT64, PRIMARY KEY (id)) SHARED"),
		step("CREATE ROLE r_job"),
		step("GRANT ALTER ON SCHEMA public TO r_job"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO ok_t (id, k) VALUES (1, 10)"),
		step("INSERT INTO fail_t (id, k) VALUES (1, 10)"),
		step("INSERT INTO sh_drop (id, k) VALUES (1, 10)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, lp := mintNamedToken(t, l, "r_job", "tok_r_job", 77)
	jobCap, err := auth.AuthorizeJob(lp, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)

	// 1. Succeeded job records real StartedAt and FinishedAt (not MaxInt64).
	resOK, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE ok_t ADD INDEX (k)",
		Cap: jobCap,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidOK, _ := ids.ParseJobID(resOK.JobID)
	jobOK := mustSingleDDLJob(t, coord, jidOK)
	if jobOK.Record.StartedAt <= 0 || jobOK.Record.StartedAt == math.MaxInt64 {
		t.Fatalf("StartedAt = %d, want real commit timestamp", jobOK.Record.StartedAt)
	}
	if _, err := coord.PromoteDDLJob(t.Context(), jidOK, jobOK.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksOK, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	outOK, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksOK[0], jobOK.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidOK, jobOK.Spec.TableID, outOK.(ChunkAdvanced).ProcessedRows); err != nil {
		t.Fatal(err)
	}
	jobOKDone := mustSingleDDLJob(t, coord, jidOK)
	stOK, ok := jobOKDone.Record.Status.(jobfmt.StatusSucceeded)
	if !ok || stOK.FinishedAt <= 0 || stOK.FinishedAt == math.MaxInt64 {
		t.Fatalf("StatusSucceeded.FinishedAt = %+v, want real timestamp", jobOKDone.Record.Status)
	}

	// 2. Per-chunk !allowed privilege loss returns ChunkFailed{PERMISSION_DENIED},
	// FailDDLJob records real FinishedAt, and DroppedSpans removes 0x00/0x01/0x19.
	resFail, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh_drop ADD INDEX (k)",
		Cap: jobCap,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidFail, _ := ids.ParseJobID(resFail.JobID)
	jobFail := mustSingleDDLJob(t, coord, jidFail)
	if _, err := coord.PromoteDDLJob(t.Context(), jidFail, jobFail.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksFail, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	outSeed, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksFail[0], jobFail.Record.Owner, 1024, false)
	if err != nil || !isChunkType[ChunkAdvanced](outSeed) {
		t.Fatalf("seed chunk before revoke = (%T, %v), want ChunkAdvanced", outSeed, err)
	}
	batch(t, l, step("REVOKE ALTER ON SCHEMA public FROM r_job"))
	outRev, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksFail[0], jobFail.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	cfRev, ok := outRev.(ChunkFailed)
	if !ok || cfRev.Reason != reasons.PermissionDenied {
		t.Fatalf("revoked owner chunk = %T (%+v), want ChunkFailed{PERMISSION_DENIED}", outRev, outRev)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidFail, jobFail.Spec.TableID, cfRev.Reason, cfRev.Message); err != nil {
		t.Fatal(err)
	}
	jobFailed := mustSingleDDLJob(t, coord, jidFail)
	stFail, ok := jobFailed.Record.Status.(jobfmt.StatusFailed)
	if !ok || !stFail.FinishedAt.IsSome() {
		t.Fatalf("StatusFailed = %+v, want real FinishedAt", jobFailed.Record.Status)
	}
	if fin, _ := stFail.FinishedAt.Get(); fin <= 0 || fin == math.MaxInt64 {
		t.Fatalf("StatusFailed.FinishedAt = %d, want real timestamp", fin)
	}
	// Verify DroppedSpans removed index entries (0x00/0x01) and SHARED row_id_map (0x19).
	s, _ := l.confirmedSnapshot(t.Context(), 0)
	ixSpan, _ := tablekey.IndexEntrySpan(jobFail.Spec.TableID, tasksFail[0].Target.(BackfillIndexTarget).IndexID, keyspace.AllTenants())
	mapSpan, _ := tablekey.RowIdMapSpan(jobFail.Spec.TableID, keyspace.AllTenants())
	for _, sp := range []keyspace.Span{ixSpan, mapSpan} {
		leftover := 0
		if err := s.Scan(sp.Start, sp.End, func([]byte, []byte) error { leftover++; return nil }); err != nil {
			_ = s.Close()
			t.Fatal(err)
		}
		if leftover != 0 {
			_ = s.Close()
			t.Fatalf("FailDDLJob DroppedSpans left %d keys in span %x..%x", leftover, sp.Start, sp.End)
		}
	}
	_ = s.Close()

	// 3. CheckDefinition rejection: descriptor exceeding 1 MiB.
	bigDef := mustTable(t, l, "fail_t").Clone()
	bigDef.MaxConstraintID++
	bigDef.Checks = append(bigDef.Checks, catalog.Check{
		ID:        bigDef.MaxConstraintID,
		Name:      "ck_big",
		Condition: catalog.Expression{SQL: strings.Repeat("a", catalog.DefinitionMaxBytes)},
		Stage:     catalog.StagePublic,
	})
	bigEnc, err := catalog.EncodeDescriptor(bigDef)
	if err != nil {
		t.Fatal(err)
	}
	s, _ = l.confirmedSnapshot(t.Context(), 0)
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	if err := tx.Put(catalog.DescriptorKey(bigDef.ID), bigEnc); err != nil {
		t.Fatal(err)
	}
	if _, err := l.commitCatalog(t.Context(), tx, l.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		t.Fatal(err)
	}
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE fail_t ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	wantLimit(t, "CheckDefinition limit", err, reasons.SizeLimitExceeded, "definition")

	// 4. CheckGrowth rejection: catalog exceeding 64 MiB.
	pad := protowire.AppendBytes(protowire.AppendTag(nil, 1000, protowire.BytesType), make([]byte, 1<<20))
	s, _ = l.confirmedSnapshot(t.Context(), 0)
	var muts []logentry.Mutation
	for i := range 65 {
		muts = append(muts, logentry.TablePut{Key: append([]byte(keys.Grant.Tag()), byte(i)), Value: pad})
	}
	ans, err := l.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:           s.LSN(),
		BaseCatalogVersion: ids.CatalogVersion(s.Catalog().Version()),
		Mutations:          muts,
		CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
	})
	_ = s.Close()
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("seed 65 MiB catalog = (%+v, %v), want Committed", ans, err)
	}
	if err := l.applied(t.Context(), ans.Ticket); err != nil {
		t.Fatal(err)
	}
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh_drop ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	wantLimit(t, "CheckGrowth limit", err, reasons.SizeLimitExceeded, "catalog")
}

func mustTable(t *testing.T, l *Processor, name string) *catalog.Table {
	t.Helper()
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	tables, err := catalog.ListObjects[*catalog.Table](s.Scan, s.Get)
	if err != nil {
		t.Fatal(err)
	}
	for _, named := range tables {
		if named.Name == name {
			return named.Def
		}
	}
	t.Fatalf("table %s not found", name)
	return nil
}

func TestBackfillResumeBoundsPointReadAndUseAlone(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TENANT TYPE tk_string AS STRING"),
		step("CREATE TABLE g_res (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE sh_res (id INT64, k INT64, PRIMARY KEY (id)) SHARED"),
		step("CREATE TABLE tn_res (tn tk_string, id INT64, k INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE rd_bnd (id INT64, k INT64, pad STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE wr_bnd (id INT64, k STRING, PRIMARY KEY (id)) SHARED"),
		step("CREATE TABLE pt_rd (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE sh_alone (id INT64, k INT64, PRIMARY KEY (id)) SHARED"),
	)
	for i := int64(1); i <= 11; i++ {
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO g_res (id, k) VALUES ($p1, $p2)", i64(i), i64(i*10)),
			step("INSERT INTO sh_res (id, k) VALUES ($p1, $p2)", i64(i), i64(i*10)),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		tid := fmt.Sprintf("t%d", (i-1)/4)
		tk, err := tkString(l, tid)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.ExecuteTx(t.Context(), tk, []Step{step("INSERT INTO tn_res (id, k) VALUES ($p1, $p2)", i64(i), i64(i*10))}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	coord := NewJobCoordinator(l)

	// 1. Resume from CursorAfterRow (maxRows=2 over 11 rows) for plain, SHARED, and TENANT KEY.
	for _, tc := range []struct {
		tbl       string
		wantTenID bool
	}{
		{"g_res", false},
		{"sh_res", false},
		{"tn_res", true},
	} {
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB ALTER TABLE " + tc.tbl + " ADD INDEX (k)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jid, _ := ids.ParseJobID(res.JobID)
		job := mustSingleDDLJob(t, coord, jid)
		if _, err := coord.PromoteDDLJob(t.Context(), jid, job.Spec.TableID, catalog.StageDeleteOnly); err != nil {
			t.Fatal(err)
		}
		tasks, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		if tc.wantTenID {
			tasks, _ = listTenantPendingForTest(t, coord, job.Spec.TableID)
		}
		chunks := 0
		sawTenantCursor := false
		for {
			out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], job.Record.Owner, 2, false)
			if err != nil {
				t.Fatal(err)
			}
			adv, ok := out.(ChunkAdvanced)
			if !ok {
				t.Fatalf("%s chunk %d = %T (%+v), want ChunkAdvanced", tc.tbl, chunks, out, out)
			}
			chunks++
			if !adv.Done {
				prog, found, perr := coord.ReadShardProgress(t.Context(), shardmap.GlobalID, job.TenantTypeID, jid)
				if perr != nil || !found {
					t.Fatalf("%s progress missing: (%v, %v)", tc.tbl, found, perr)
				}
				cur, ok := prog.Cursor.(jobfmt.CursorAfterRow)
				if !ok {
					if tc.wantTenID {
						if _, ns := prog.Cursor.(jobfmt.CursorNotStarted); ns {
							continue
						}
						if _, at := prog.Cursor.(jobfmt.CursorAfterTenant); at {
							continue
						}
					}
					t.Fatalf("%s cursor = %T, want CursorAfterRow", tc.tbl, prog.Cursor)
				}
				if tc.wantTenID && cur.TenantID.IsSome() {
					if len(cur.PrimaryKey) != 0 {
						t.Fatalf("%s CursorAfterRow stored %d PK bytes in 0x27, want 0 (PK must live in 0x2b)", tc.tbl, len(cur.PrimaryKey))
					}
					sawTenantCursor = true
				}
				continue
			}
			if adv.ProcessedRows != 11 {
				t.Fatalf("%s processed = %d, want 11", tc.tbl, adv.ProcessedRows)
			}
			break
		}
		if chunks < 6 {
			t.Fatalf("%s took %d chunks for 11 rows at maxRows=2, want >= 6", tc.tbl, chunks)
		}
		if tc.wantTenID && !sawTenantCursor {
			t.Fatalf("%s CursorAfterRow never populated TenantID", tc.tbl)
		}
		if _, err := coord.FinalizeDDLJob(t.Context(), jid, job.Spec.TableID, 11); err != nil {
			t.Fatal(err)
		}
	}

	// 2. 2 MiB read bound splits chunks even with maxRows=1024.
	pad1M := strings.Repeat("r", 1<<20+1024)
	for i := int64(1); i <= 3; i++ {
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO rd_bnd (id, k, pad) VALUES ($p1, $p2, $p3)", i64(i), i64(i), str(pad1M))}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	resRd, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE rd_bnd ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidRd, _ := ids.ParseJobID(resRd.JobID)
	jobRd := mustSingleDDLJob(t, coord, jidRd)
	if _, err := coord.PromoteDDLJob(t.Context(), jidRd, jobRd.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksRd, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	outRd, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksRd[0], jobRd.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	if adv, ok := outRd.(ChunkAdvanced); !ok || adv.Done || adv.ProcessedRows >= 3 {
		t.Fatalf("2 MiB read bound chunk = %T (%+v), want partial ChunkAdvanced (<3 rows)", outRd, outRd)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidRd, jobRd.Spec.TableID, reasons.InvalidValue, "done testing"); err != nil {
		t.Fatal(err)
	}

	// 3. 4 MiB write bound splits chunks before the 2 MiB read bound: a SHARED
	// row with an indexed string of 2 KiB writes the row, the index entry, and
	// the reverse entry, which each hold the string.
	const wrRows, wrText = 900, 2000
	for first := int64(0); first < wrRows; first += 100 {
		var steps []Step
		for i := first; i < first+100; i++ {
			steps = append(steps, step("INSERT INTO wr_bnd (id, k) VALUES ($p1, $p2)", i64(i), str(fmt.Sprintf("%0*d", wrText, i))))
		}
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	resWr, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE wr_bnd ADD INDEX (k)",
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
	tasksWr, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	outWr, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksWr[0], jobWr.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	if adv, ok := outWr.(ChunkAdvanced); !ok || adv.Done || adv.ProcessedRows >= wrRows || adv.ProcessedRows*wrText >= BackfillTargetReadBytes {
		t.Fatalf("4 MiB write bound chunk = %T (%+v), want partial ChunkAdvanced below the read bound", outWr, outWr)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidWr, jobWr.Spec.TableID, reasons.InvalidValue, "done testing"); err != nil {
		t.Fatal(err)
	}

	// 4. Point read on each row causes ChunkConflict if updated between scan and commit.
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO pt_rd (id, k) VALUES (1, 10)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	resPt, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE pt_rd ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidPt, _ := ids.ParseJobID(resPt.JobID)
	jobPt := mustSingleDDLJob(t, coord, jidPt)
	if _, err := coord.PromoteDDLJob(t.Context(), jidPt, jobPt.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksPt, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	origAdj := l.adj
	var raced atomic.Bool
	l.adj = &jobHookAdj{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if raced.CompareAndSwap(false, true) {
				l.adj = origAdj
				if _, uerr := l.ExecuteTx(ctx, tenant.Key{}, []Step{step("UPDATE pt_rd SET k = 99 WHERE id = 1")}, nil, nil); uerr != nil {
					return commitrequest.Answer{}, uerr
				}
			}
			return origAdj.Commit(ctx, req)
		},
	}
	outPt, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksPt[0], jobPt.Record.Owner, 1024, false)
	l.adj = origAdj
	if err != nil || !isChunkType[ChunkConflict](outPt) {
		t.Fatalf("concurrent update during chunk = (%T, %v), want ChunkConflict", outPt, err)
	}
	outPt2, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksPt[0], jobPt.Record.Owner, 1024, false)
	if err != nil || !isChunkType[ChunkAdvanced](outPt2) {
		t.Fatalf("retry after concurrent update = (%T, %v), want ChunkAdvanced", outPt2, err)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidPt, jobPt.Spec.TableID, 1); err != nil {
		t.Fatal(err)
	}
	var qrPt queryRows
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT id FROM pt_rd WHERE k = 99", nil, &qrPt); err != nil || len(qrPt.Rows) != 1 {
		t.Fatalf("updated value not indexed after point-read retry: rows=%v err=%v", qrPt.Rows, err)
	}

	// 5. useAlone=true 1-row TakeRowID fallback path on SHARED table.
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO sh_alone (id, k) VALUES (1, 77)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	resAl, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh_alone ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidAl, _ := ids.ParseJobID(resAl.JobID)
	jobAl := mustSingleDDLJob(t, coord, jidAl)
	if _, err := coord.PromoteDDLJob(t.Context(), jidAl, jobAl.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksAl, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	var usedAloneCommit atomic.Bool
	l.adj = &jobHookAdj{
		Adjudicator: origAdj,
		aloneFn: func(ctx context.Context) (Alone, error) {
			al, aerr := origAdj.Alone(ctx)
			if aerr != nil {
				return nil, aerr
			}
			return &jobHookAlone{
				Alone: al,
				commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					usedAloneCommit.Store(true)
					return al.Commit(ctx, req)
				},
			}, nil
		},
	}
	outAl, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksAl[0], jobAl.Record.Owner, 1, true)
	l.adj = origAdj
	if err != nil || !isChunkType[ChunkAdvanced](outAl) || !outAl.(ChunkAdvanced).Done {
		t.Fatalf("useAlone chunk = (%T, %+v, %v), want ChunkAdvanced{Done:true}", outAl, outAl, err)
	}
	if !usedAloneCommit.Load() {
		t.Fatal("useAlone=true did not commit via alone.Commit")
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidAl, jobAl.Spec.TableID, 1); err != nil {
		t.Fatal(err)
	}
	var qrAl queryRows
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT id FROM sh_alone WHERE k = 77", nil, &qrAl); err != nil || len(qrAl.Rows) != 1 {
		t.Fatalf("useAlone indexed query = (%v, %v), want 1 row", qrAl.Rows, err)
	}
}

func listTenantPendingForTest(t *testing.T, coord *JobCoordinator, tableID ids.ObjectID) ([]PendingDDLTask, error) {
	t.Helper()
	// Single-node tests host tenant tables on the Meta/Global processor directly.
	v, err := coord.meta.storage.View()
	if err != nil {
		return nil, err
	}
	defer func() { _ = v.Close() }()
	tables, err := catalog.ListObjects[*catalog.Table](v.Scan, v.Get)
	if err != nil {
		return nil, err
	}
	for _, named := range tables {
		if named.Def.ID != tableID {
			continue
		}
		for _, pending := range named.Def.PendingDDL {
			if add, ok := pending.(catalog.PendingAddIndex); ok {
				return []PendingDDLTask{{
					TableID:      named.Def.ID,
					TenantTypeID: named.Def.TenantTypeID(),
					JobID:        add.DDLHeader().JobID,
					Target:       BackfillIndexTarget{IndexID: add.IndexID},
					Expected:     add.DDLHeader(),
				}}, nil
			}
		}
	}
	return nil, errors.New("tenant pending add index task not found")
}

func TestChunkErrorClassificationOfTheLimitsOfARow(t *testing.T) {
	for _, reason := range []reasons.Error{reasons.SizeLimitExceeded, reasons.ValueOutOfRange} {
		out, err := classifyChunkError(dberr.New(reason, "permanent"), BackfillMaxRows)
		if cf, ok := out.(ChunkFailed); err != nil || !ok || cf.Reason != reason {
			t.Fatalf("classify %s = (%T, %v), want ChunkFailed", reason.Reason(), out, err)
		}
	}
}

func TestBuildAgainAfterTheJobEndedReportsTheChangedFence(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE sh (id INT64, k INT64, PRIMARY KEY (id)) SHARED"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO sh (id, k) VALUES (1, 10)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid, _ := ids.ParseJobID(res.JobID)
	job := mustSingleDDLJob(t, coord, jid)
	if _, err := coord.PromoteDDLJob(t.Context(), jid, job.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasks, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)

	origAdj := l.adj
	l.adj = &jobHookAdj{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, _ commitrequest.Request) (commitrequest.Answer, error) {
			l.adj = origAdj
			ended, err := coord.FailDDLJob(ctx, jid, job.Spec.TableID, reasons.InvalidValue, "ended during the chunk")
			if err != nil {
				return commitrequest.Answer{}, err
			}
			return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: ended.CatalogVersion}, nil
		},
	}
	out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], job.Record.Owner, BackfillMaxRows, false)
	l.adj = origAdj
	if err != nil || !isChunkType[ChunkFenceChanged](out) {
		t.Fatalf("chunk = (%T, %v), want ChunkFenceChanged", out, err)
	}
}

func TestMetaDDLJobLeavesTheTenancyOfADroppedTableUnknown(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE sh (id INT64, k INT64, PRIMARY KEY (id)) SHARED"))
	coord := NewJobCoordinator(l)
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid, err := ids.ParseJobID(res.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if got := mustSingleDDLJob(t, coord, jid).HasTenant; got != opt.Some(false) {
		t.Fatalf("HasTenant of a SHARED table = %v, want Some(false)", got)
	}
	batch(t, l, step("DROP TABLE sh CASCADE"))
	if got := mustSingleDDLJob(t, coord, jid).HasTenant; got != opt.None[bool]() {
		t.Fatalf("HasTenant of a dropped table = %v, want None", got)
	}
}
