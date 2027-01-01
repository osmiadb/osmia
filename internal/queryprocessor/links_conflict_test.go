package queryprocessor

import (
	"errors"
	"math/rand/v2"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func wantTxConflict(t *testing.T, what string, err error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.TxConflict {
		t.Fatalf("%s: err = %v, want TX_CONFLICT", what, err)
	}
}

func assertZeroOrphans(t *testing.T, l *Processor, tn tenant.Key, childTbl, parentTbl string) {
	t.Helper()
	var q queryRows
	sql := "SELECT c.id FROM " + childTbl + " AS c LEFT JOIN " + parentTbl + " AS p ON c.pid = p.id WHERE p.id IS NULL"
	if err := l.Query(t.Context(), tn, sql, nil, &q); err != nil {
		// Fallback query if LEFT JOIN syntax differs: load both sets directly.
		var cq, pq queryRows
		if cerr := l.Query(t.Context(), tn, "SELECT pid FROM "+childTbl, nil, &cq); cerr != nil {
			t.Fatalf("query children: %v", cerr)
		}
		if perr := l.Query(t.Context(), tn, "SELECT id FROM "+parentTbl, nil, &pq); perr != nil {
			t.Fatalf("query parents: %v", perr)
		}
		parents := make(map[int64]bool, len(pq.Rows))
		for _, r := range pq.Rows {
			parents[r[0].AsInt64()] = true
		}
		for _, r := range cq.Rows {
			if !parents[r[0].AsInt64()] {
				t.Fatalf("orphan child row referencing missing parent id=%d in %s -> %s", r[0].AsInt64(), childTbl, parentTbl)
			}
		}
		return
	}
	if len(q.Rows) != 0 {
		t.Fatalf("found %d orphan child rows in %s -> %s", len(q.Rows), childTbl, parentTbl)
	}
}

func startSharedAddIndexJob(t *testing.T, l *Processor, coord *JobCoordinator) (ids.JobID, catalog.ObjectID, MetaDDLJob) {
	t.Helper()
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
	jobs, err := coord.ListActiveMetaDDLJobs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, j := range jobs {
		if j.Record.ID == jid {
			return jid, j.Spec.TableID, j
		}
	}
	t.Fatalf("started job %s not found in active Meta DDL jobs", jid)
	return ids.JobID{}, 0, MetaDDLJob{}
}

func runBackfillChunk(t *testing.T, coord *JobCoordinator, job MetaDDLJob) ChunkAdvanced {
	t.Helper()
	tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("ListShardPendingDDL = (%+v, %v), want 1 task", tasks, err)
	}
	out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], job.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	adv, ok := out.(ChunkAdvanced)
	if !ok || !adv.Done {
		t.Fatalf("ExecuteDDLChunk = %T (%+v), want ChunkAdvanced{Done:true}", out, out)
	}
	return adv
}

func inspectSharedRowIDAndMap(t *testing.T, l *Processor, tblID catalog.ObjectID) (hasRowIDs bool, row1ID ids.RowID, mapExists bool) {
	t.Helper()
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	cat := s.Catalog().Reader(s.Get)
	desc, found, err := cat.Descriptor(tblID)
	if err != nil || !found {
		t.Fatalf("Descriptor(%d) = (%v, %v)", tblID, found, err)
	}
	tbl := desc.(*catalog.Table)
	hasRowIDs = catalog.HasRowIDs(tbl)
	ct := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.sh"})
	rowSpan := catalog.RowSpan(tblID)
	if err := s.Scan(rowSpan.Start, rowSpan.End, func(k, v []byte) error {
		st, derr := ct.DecodeStored(k, v)
		if derr != nil {
			return derr
		}
		if row1ID == 0 {
			row1ID = st.RowID()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if row1ID != 0 {
		mk, err := tablekey.RowIdMapKey(tblID, keyspace.NoTenant(), row1ID)
		if err != nil {
			t.Fatal(err)
		}
		_, mapExists, err = s.Get(mk)
		if err != nil {
			t.Fatal(err)
		}
	}
	return hasRowIDs, row1ID, mapExists
}

// runStagedInteractive runs sql in an interactive transaction, closes ready
// once sql has executed, waits for release, and returns the commit outcome.
func runStagedInteractive(t *testing.T, l *Processor, sql string, between func()) error {
	t.Helper()
	ready := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
			if _, err := tx.Execute(step(sql)); err != nil {
				close(ready)
				return Rollback, err
			}
			close(ready)
			<-release
			return Commit, nil
		})
	}()
	<-ready
	between()
	close(release)
	return <-done
}

func setupSharedParentChild(t *testing.T) *Processor {
	t.Helper()
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE sh (id INT64, k INT64, v STRING, PRIMARY KEY (id)) SHARED"),
		step("CREATE TABLE ch (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO sh ENFORCED) SHARED"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO sh (id, k, v) VALUES (1, 10, 'init')")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	return l
}

func TestSharedLinkConflictLifecycleAndForcedOrderRaces(t *testing.T) {
	t.Run("pre_backfill_then_post_backfill_then_drop_index", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := setupSharedParentChild(t)
			coord := NewJobCoordinator(l)
			jid, tblID, job := startSharedAddIndexJob(t, l, coord)
			if _, err := coord.PromoteDDLJob(t.Context(), jid, tblID, catalog.StageDeleteOnly); err != nil {
				t.Fatal(err)
			}
			// Pre-backfill: HasRowIDs == true, row 1 still has rowID == 0 -> falls back to 0x01 table_row.
			hasRID, rid, _ := inspectSharedRowIDAndMap(t, l, tblID)
			if !hasRID || rid != 0 {
				t.Fatalf("pre-backfill state: hasRowIDs=%v row1ID=%d, want (true, 0)", hasRID, rid)
			}
			err := runStagedInteractive(t, l, "INSERT INTO ch (id, pid) VALUES (1, 1)", func() {
				if _, uerr := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("UPDATE sh SET v = 'pre' WHERE id = 1")}, nil, nil); uerr != nil {
					t.Fatal(uerr)
				}
			})
			wantTxConflict(t, "pre-backfill rowID==0 child INSERT vs parent UPDATE", err)

			// Backfill and finalize -> rowID != 0 -> narrows to 0x19 row_id_map.
			adv := runBackfillChunk(t, coord, job)
			if _, err := coord.FinalizeDDLJob(t.Context(), jid, tblID, adv.ProcessedRows); err != nil {
				t.Fatal(err)
			}
			hasRID, rid, mapOK := inspectSharedRowIDAndMap(t, l, tblID)
			if !hasRID || rid == 0 || !mapOK {
				t.Fatalf("post-backfill state: hasRowIDs=%v row1ID=%d mapExists=%v, want (true, >0, true)", hasRID, rid, mapOK)
			}
			err = runStagedInteractive(t, l, "INSERT INTO ch (id, pid) VALUES (2, 1)", func() {
				if _, uerr := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("UPDATE sh SET v = 'post' WHERE id = 1")}, nil, nil); uerr != nil {
					t.Fatal(uerr)
				}
			})
			if err != nil {
				t.Fatalf("post-backfill child INSERT vs non-key parent UPDATE = %v, want nil", err)
			}

			// Concurrent DROP INDEX wipes 0x19 row_id_map -> legitimate TX_CONFLICT, retry succeeds.
			err = runStagedInteractive(t, l, "INSERT INTO ch (id, pid) VALUES (3, 1)", func() {
				batch(t, l, step("ALTER TABLE sh DROP INDEX (k)"))
			})
			wantTxConflict(t, "child INSERT vs concurrent DROP INDEX", err)
			if _, rerr := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO ch (id, pid) VALUES (3, 1)")}, nil, nil); rerr != nil {
				t.Fatalf("retry child INSERT after DROP INDEX = %v, want nil", rerr)
			}
			assertZeroOrphans(t, l, tenant.Key{}, "ch", "sh")
		})
	})

	t.Run("post_drop_index_parent_delete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := setupSharedParentChild(t)
			coord := NewJobCoordinator(l)
			jid, tblID, job := startSharedAddIndexJob(t, l, coord)
			if _, err := coord.PromoteDDLJob(t.Context(), jid, tblID, catalog.StageDeleteOnly); err != nil {
				t.Fatal(err)
			}
			adv := runBackfillChunk(t, coord, job)
			if _, err := coord.FinalizeDDLJob(t.Context(), jid, tblID, adv.ProcessedRows); err != nil {
				t.Fatal(err)
			}
			// Drop the last index so HasRowIDs == false while residual rowID != 0 remains in 0x01 table_row.
			batch(t, l, step("ALTER TABLE sh DROP INDEX (k)"))
			hasRID, rid, _ := inspectSharedRowIDAndMap(t, l, tblID)
			if hasRID || rid == 0 {
				t.Fatalf("post-DROP INDEX state: hasRowIDs=%v row1ID=%d, want (false, >0)", hasRID, rid)
			}
			err := runStagedInteractive(t, l, "INSERT INTO ch (id, pid) VALUES (1, 1)", func() {
				if _, derr := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("DELETE FROM sh WHERE id = 1")}, nil, nil); derr != nil {
					t.Fatal(derr)
				}
			})
			wantTxConflict(t, "post-DROP INDEX child INSERT vs parent DELETE", err)
			assertZeroOrphans(t, l, tenant.Key{}, "ch", "sh")
		})
	})

	t.Run("post_kill_job_parent_delete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := setupSharedParentChild(t)
			coord := NewJobCoordinator(l)
			jid, tblID, job := startSharedAddIndexJob(t, l, coord)
			if _, err := coord.PromoteDDLJob(t.Context(), jid, tblID, catalog.StageDeleteOnly); err != nil {
				t.Fatal(err)
			}
			runBackfillChunk(t, coord, job)
			if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
				t.Fatal(err)
			}
			hasRID, rid, mapOK := inspectSharedRowIDAndMap(t, l, tblID)
			if hasRID || rid == 0 || mapOK {
				t.Fatalf("post-KILL JOB state: hasRowIDs=%v row1ID=%d mapExists=%v, want (false, >0, false)", hasRID, rid, mapOK)
			}
			err := runStagedInteractive(t, l, "INSERT INTO ch (id, pid) VALUES (1, 1)", func() {
				if _, derr := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("DELETE FROM sh WHERE id = 1")}, nil, nil); derr != nil {
					t.Fatal(derr)
				}
			})
			wantTxConflict(t, "post-KILL JOB child INSERT vs parent DELETE", err)
			assertZeroOrphans(t, l, tenant.Key{}, "ch", "sh")
		})
	})

	t.Run("pre_backfill_delete_vs_post_backfill_child_insert", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := setupSharedParentChild(t)
			coord := NewJobCoordinator(l)
			jid, tblID, job := startSharedAddIndexJob(t, l, coord)
			if _, err := coord.PromoteDDLJob(t.Context(), jid, tblID, catalog.StageDeleteOnly); err != nil {
				t.Fatal(err)
			}
			// Parent DELETE takes its snapshot BEFORE backfill assigns rowID to id=1.
			delReady := make(chan struct{})
			delRelease := make(chan struct{})
			delDone := make(chan error, 1)
			go func() {
				delDone <- l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
					if _, err := tx.Execute(step("DELETE FROM sh WHERE id = 1")); err != nil {
						close(delReady)
						return Rollback, err
					}
					close(delReady)
					<-delRelease
					return Commit, nil
				})
			}()
			<-delReady

			// Backfill commits assigning rowID != 0 and writing 0x19 row_id_map.
			runBackfillChunk(t, coord, job)
			hasRID, rid, mapOK := inspectSharedRowIDAndMap(t, l, tblID)
			if !hasRID || rid == 0 || !mapOK {
				t.Fatalf("after backfill: hasRowIDs=%v row1ID=%d mapExists=%v, want (true, >0, true)", hasRID, rid, mapOK)
			}

			// Child INSERT reads post-backfill row (recording 0x19 row_id_map), then parent DELETE commits first.
			childErr := runStagedInteractive(t, l, "INSERT INTO ch (id, pid) VALUES (1, 1)", func() {
				close(delRelease)
				if derr := <-delDone; derr != nil {
					t.Fatalf("pre-backfill parent DELETE commit = %v, want nil", derr)
				}
			})
			wantTxConflict(t, "post-backfill child INSERT vs pre-backfill parent DELETE", childErr)
			assertZeroOrphans(t, l, tenant.Key{}, "ch", "sh")
		})
	})

	t.Run("kill_job_re_add_index_pre_backfill_delete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := setupSharedParentChild(t)
			coord := NewJobCoordinator(l)
			jid1, tblID, job1 := startSharedAddIndexJob(t, l, coord)
			if _, err := coord.PromoteDDLJob(t.Context(), jid1, tblID, catalog.StageDeleteOnly); err != nil {
				t.Fatal(err)
			}
			runBackfillChunk(t, coord, job1)
			if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid1.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
				t.Fatal(err)
			}

			// Re-ADD INDEX restores HasRowIDs == true BEFORE backfill restores the wiped 0x19 row_id_map.
			jid2, _, _ := startSharedAddIndexJob(t, l, coord)
			if _, err := coord.PromoteDDLJob(t.Context(), jid2, tblID, catalog.StageDeleteOnly); err != nil {
				t.Fatal(err)
			}
			hasRID, rid, mapOK := inspectSharedRowIDAndMap(t, l, tblID)
			if !hasRID || rid == 0 || mapOK {
				t.Fatalf("re-ADD INDEX pre-backfill state: hasRowIDs=%v row1ID=%d mapExists=%v, want (true, >0, false)", hasRID, rid, mapOK)
			}

			// Child INSERT records 0x19 row_id_map(rid). Parent DELETE must emit 0x19 delete history even though 0x19 is absent on disk.
			err := runStagedInteractive(t, l, "INSERT INTO ch (id, pid) VALUES (1, 1)", func() {
				if _, derr := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("DELETE FROM sh WHERE id = 1")}, nil, nil); derr != nil {
					t.Fatal(derr)
				}
			})
			wantTxConflict(t, "KILL JOB -> re-ADD INDEX pre-backfill DELETE vs child INSERT", err)
			assertZeroOrphans(t, l, tenant.Key{}, "ch", "sh")
		})
	})
}

func TestRandomizedEnforcedPKLinkConcurrencyZeroOrphans(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE gp (id INT64, v INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE gc (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO gp ENFORCED)"),
		step("CREATE TABLE sp (id INT64, k INT64, v INT64, PRIMARY KEY (id), INDEX (k)) SHARED"),
		step("CREATE TABLE sc (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO sp ENFORCED) SHARED"),
	)

	// Seed parents across GLOBAL and SHARED tables.
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO gp (id, v) VALUES (1, 0), (2, 0), (3, 0), (4, 0)"),
		step("INSERT INTO sp (id, k, v) VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0), (4, 4, 0)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}

	// Run concurrent randomized parent updates, deletes, same-PK recreates, and child inserts/updates.
	const workers = 6
	const opsPerWorker = 25
	pairs := [][2]string{{"gp", "gc"}, {"sp", "sc"}}
	if werr := testworkers.Start(workers, func(w int) error {
		rng := rand.New(rand.NewPCG(uint64(w+1), 0x2656))
		for i := range opsPerWorker {
			pair := pairs[rng.IntN(len(pairs))]
			pTbl, cTbl := pair[0], pair[1]
			pid := int64(1 + rng.IntN(4))
			cid := int64(w*opsPerWorker + i + 1)
			var steps []Step
			switch rng.IntN(5) {
			case 0:
				steps = []Step{step("UPDATE "+pTbl+" SET v = $p1 WHERE id = $p2", i64(int64(i)), i64(pid))}
			case 1:
				steps = []Step{step("DELETE FROM "+pTbl+" WHERE id = $p1", i64(pid))}
			case 2:
				if pTbl == "sp" {
					steps = []Step{
						step("DELETE FROM sp WHERE id = $p1", i64(pid)),
						step("INSERT INTO sp (id, k, v) VALUES ($p1, $p2, $p3)", i64(pid), i64(pid), i64(int64(i))),
					}
				} else {
					steps = []Step{
						step("DELETE FROM gp WHERE id = $p1", i64(pid)),
						step("INSERT INTO gp (id, v) VALUES ($p1, $p2)", i64(pid), i64(int64(i))),
					}
				}
			case 3:
				steps = []Step{step("INSERT INTO "+cTbl+" (id, pid) VALUES ($p1, $p2)", i64(cid), i64(pid))}
			case 4:
				steps = []Step{step("UPDATE "+cTbl+" SET pid = $p1 WHERE id = $p2", i64(pid), i64(cid-1))}
			}
			err := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
				for _, st := range steps {
					if _, serr := tx.Execute(st); serr != nil {
						return Rollback, serr
					}
				}
				return Commit, nil
			})
			if err != nil {
				e, ok := errors.AsType[*dberr.Error](err)
				if !ok {
					return err
				}
				if r := e.Reason(); r != reasons.TxConflict && r != reasons.ReferenceViolation && r != reasons.DependentsExist && r != reasons.UniqueViolation {
					return err
				}
			}
		}
		return nil
	}).Wait(); werr != nil {
		t.Fatal(werr)
	}
	assertZeroOrphans(t, l, tenant.Key{}, "gc", "gp")
	assertZeroOrphans(t, l, tenant.Key{}, "sc", "sp")
}
