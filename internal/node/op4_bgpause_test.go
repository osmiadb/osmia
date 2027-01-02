package node

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/jobrunner"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func openOP4Node(t *testing.T, clk clock.Clock) (*Node, *queryprocessor.Processor, *queryprocessor.JobCoordinator) {
	t.Helper()
	h, _, codes := testHalter()
	n, err := Open(withExecutor(t, Options{FS: vfs.NewMem(), Dir: "mem", Clock: clk, Stop: h.Stop}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := n.Close(t.Context(), false); cerr != nil {
			t.Errorf("Close: %v", cerr)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected halt codes: %v", *codes)
		}
	})
	metaProc, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	pauseBackgroundTasks(n.o.Executor)
	return n, metaProc, queryprocessor.NewJobCoordinator(metaProc)
}

func pauseAndSyncAll(t *testing.T, n *Node, metaProc *queryprocessor.Processor) {
	t.Helper()
	if _, err := metaProc.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
		t.Fatalf("PAUSE BACKGROUND: %v", err)
	}
	if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
		t.Fatalf("SyncAllTo paused: %v", err)
	}
}

// resumeMetaOnly writes BackgroundPaused=false on Meta only, leaving every Data
// Shard with BackgroundPaused=true locally (before catsync replicates it).
func resumeMetaOnly(t *testing.T, n *Node) {
	t.Helper()
	raw, err := catalog.EncodeControlState(catalog.ControlState{
		BackgroundPaused:     false,
		ScheduleResumeMicros: opt.Some(ids.EpochMicros(n.o.Clock.WallNow().Time().UnixMicro())),
	})
	if err != nil {
		t.Fatal(err)
	}
	k := keyspace.ControlStateKey()
	ans, err := n.meta.currentAdj().Commit(t.Context(), commitrequest.Request{
		Snapshot:           n.meta.log.CommittedLSN(),
		Writes:             []commitrequest.Range{commitrequest.Point(k)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: k, Value: raw}},
		BaseCatalogVersion: ids.CatalogVersion(n.meta.catalogVersion()),
		CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("resumeMetaOnly commit = (%+v, %v), want Committed", ans, err)
	}
	n.meta.currentAdj().Release(ans.Ticket)
	if err := n.waitShardApplied(t.Context(), n.meta); err != nil {
		t.Fatalf("wait meta apply: %v", err)
	}
	coord := queryprocessor.NewJobCoordinator(n.meta.proc)
	metaPaused, err := coord.IsBackgroundPaused(t.Context())
	if err != nil || metaPaused {
		t.Fatalf("meta paused = (%v, %v), want (false, nil)", metaPaused, err)
	}
}

func assertShardPaused(t *testing.T, n *Node, shardID ids.ShardID) {
	t.Helper()
	coord := queryprocessor.NewJobCoordinator(n.meta.proc)
	paused, err := coord.IsShardBackgroundPaused(t.Context(), shardID)
	if err != nil || !paused {
		t.Fatalf("shard %s paused = (%v, %v), want (true, nil)", shardID, paused, err)
	}
}

func lookupTableID(t *testing.T, sh *shardUnit, name string) ids.ObjectID {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	var foundID ids.ObjectID
	var found bool
	if err := v.Scan(keys.Descriptor.Tag(), keys.Descriptor.End(), func(key, _ []byte) error {
		id, derr := keyspace.DecodeDescriptorKey(key)
		if derr != nil {
			return derr
		}
		_, obj, ok, nerr := catalog.Scan(v.Scan).ObjectValidNamesByID(catalog.KindTable, id)
		if nerr != nil {
			return nerr
		}
		if ok && obj.String() == name {
			foundID, found = id, true
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatalf("table %q not found on shard %s", name, sh.id)
	}
	return foundID
}

func putRawOnShard(t *testing.T, n *Node, sh *shardUnit, key, val []byte) {
	t.Helper()
	ans, err := sh.currentAdj().Commit(t.Context(), commitrequest.Request{
		Snapshot:           sh.log.CommittedLSN(),
		Writes:             []commitrequest.Range{commitrequest.Point(key)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: val}},
		BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("putRawOnShard(%s) = (%+v, %v), want Committed", sh.id, ans, err)
	}
	sh.currentAdj().Release(ans.Ticket)
	if err := n.waitShardApplied(t.Context(), sh); err != nil {
		t.Fatal(err)
	}
}

func TestResumeRaceHoldsAllDataShardExecutors(t *testing.T) {
	t.Run("ExecuteTTLChunk", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			n, metaProc, coord := openOP4Node(t, clk)
			mustRun(t, metaProc, tenant.Key{},
				"CREATE TABLE ttl_op4 (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp",
				"INSERT INTO ttl_op4 (id, exp) VALUES (1, TIMESTAMP '1999-01-01T00:00:00Z')",
			)
			tableID := lookupTableID(t, n.global, "ttl_op4")
			pauseAndSyncAll(t, n, metaProc)
			resumeMetaOnly(t, n)
			assertShardPaused(t, n, shardmap.GlobalID)

			beforeLSN := n.global.log.CommittedLSN()
			out, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, queryprocessor.TTLChunkRequest{TableID: tableID})
			if err != nil {
				t.Fatalf("ExecuteTTLChunk: %v", err)
			}
			if held, ok := out.(queryprocessor.TTLChunkHeld); !ok || held.DiskFull {
				t.Fatalf("ExecuteTTLChunk = %#v, want TTLChunkHeld{DiskFull: false}", out)
			}
			if got := n.global.log.CommittedLSN(); got != beforeLSN {
				t.Fatalf("global LSN advanced from %d to %d while paused locally", beforeLSN, got)
			}
		})
	})

	t.Run("ExecuteDMLChunk", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			n, metaProc, coord := openOP4Node(t, clk)
			mustRun(t, metaProc, tenant.Key{},
				"CREATE TABLE dml_op4 (id INT64, v INT64, PRIMARY KEY (id))",
				"INSERT INTO dml_op4 (id, v) VALUES (1, 10)",
			)
			if _, _, err := metaProc.StartJob(t.Context(), queryprocessor.StartJobRequest{
				SQL: "START JOB UPDATE dml_op4 SET v = 20",
				Cap: internalcap.MintLoopbackJob(),
			}, nil); err != nil {
				t.Fatal(err)
			}
			tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
			if err != nil || len(tasks) != 1 {
				t.Fatalf("ListShardActiveDMLJobs = (%v, %v), want 1 task", tasks, err)
			}
			pauseAndSyncAll(t, n, metaProc)
			resumeMetaOnly(t, n)
			assertShardPaused(t, n, shardmap.GlobalID)

			beforeLSN := n.global.log.CommittedLSN()
			out, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], queryprocessor.DMLChunkMaxRows)
			if err != nil {
				t.Fatalf("ExecuteDMLChunk: %v", err)
			}
			if _, ok := out.(queryprocessor.DMLChunkBackgroundPaused); !ok {
				t.Fatalf("ExecuteDMLChunk = %#v, want DMLChunkBackgroundPaused", out)
			}
			if got := n.global.log.CommittedLSN(); got != beforeLSN {
				t.Fatalf("global LSN advanced from %d to %d while paused locally", beforeLSN, got)
			}
		})
	})

	t.Run("ExecuteCrossTenantDMLChunk_EmptyAndRow", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			n, metaProc, coord := openOP4Node(t, clk)
			registerTestTenantType(t, n)
			mustRun(t, metaProc, tenant.Key{},
				"CREATE TABLE ct_empty (tn tk, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
				"CREATE TABLE ct_rows (tn tk, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			)
			tn, err := tenant.Parse(testTenantType, "t1", "test tenant")
			if err != nil {
				t.Fatal(err)
			}
			mustRun(t, metaProc, tn, "INSERT INTO ct_rows (id, v) VALUES (1, 10)")
			rowShardID := n.router.currentMap().ShardForTenant(testTenantType, "t1")
			rowShard := n.byID[rowShardID]
			if rowShard == nil {
				t.Fatalf("no shard for tenant t1 (%s)", rowShardID)
			}
			emptyJobRes, _, err := metaProc.StartJob(t.Context(), queryprocessor.StartJobRequest{
				SQL: "START JOB CROSS TENANT UPDATE ct_empty SET v = 20",
				Cap: internalcap.MintLoopbackJob(),
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			rowJobRes, _, err := metaProc.StartJob(t.Context(), queryprocessor.StartJobRequest{
				SQL: "START JOB CROSS TENANT UPDATE ct_rows SET v = 20",
				Cap: internalcap.MintLoopbackJob(),
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			emptyJobID, err := ids.ParseJobID(emptyJobRes.JobID)
			if err != nil {
				t.Fatal(err)
			}
			rowJobID, err := ids.ParseJobID(rowJobRes.JobID)
			if err != nil {
				t.Fatal(err)
			}
			if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
				t.Fatal(err)
			}
			crossTasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), rowShardID)
			if err != nil {
				t.Fatal(err)
			}
			var emptyTask, rowTask queryprocessor.CrossTenantDMLTask
			var gotEmpty, gotRow bool
			for _, tk := range crossTasks {
				if tk.JobID == emptyJobID {
					emptyTask, gotEmpty = tk, true
				}
				if tk.JobID == rowJobID {
					rowTask, gotRow = tk, true
				}
			}
			if !gotEmpty || !gotRow {
				t.Fatalf("missing cross-tenant tasks: empty=%v row=%v all=%+v", gotEmpty, gotRow, crossTasks)
			}

			pauseAndSyncAll(t, n, metaProc)
			resumeMetaOnly(t, n)
			assertShardPaused(t, n, rowShardID)

			beforeLSN := rowShard.log.CommittedLSN()
			outEmpty, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), rowShardID, emptyTask, queryprocessor.DMLChunkMaxRows, queryprocessor.CrossTenantChunkHooks{})
			if err != nil {
				t.Fatalf("ExecuteCrossTenantDMLChunk(empty): %v", err)
			}
			if _, ok := outEmpty.(queryprocessor.DMLChunkBackgroundPaused); !ok {
				t.Fatalf("ExecuteCrossTenantDMLChunk(empty) = %#v, want DMLChunkBackgroundPaused", outEmpty)
			}
			outRow, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), rowShardID, rowTask, queryprocessor.DMLChunkMaxRows, queryprocessor.CrossTenantChunkHooks{})
			if err != nil {
				t.Fatalf("ExecuteCrossTenantDMLChunk(row): %v", err)
			}
			if _, ok := outRow.(queryprocessor.DMLChunkBackgroundPaused); !ok {
				t.Fatalf("ExecuteCrossTenantDMLChunk(row) = %#v, want DMLChunkBackgroundPaused", outRow)
			}
			if got := rowShard.log.CommittedLSN(); got != beforeLSN {
				t.Fatalf("shard %s LSN advanced from %d to %d while paused locally", rowShardID, beforeLSN, got)
			}
		})
	})

	t.Run("ExecuteDDLChunk", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			n, metaProc, coord := openOP4Node(t, clk)
			mustRun(t, metaProc, tenant.Key{},
				"CREATE TABLE ddl_op4 (id INT64, v INT64, PRIMARY KEY (id))",
				"INSERT INTO ddl_op4 (id, v) VALUES (1, 10)",
			)
			res, _, err := metaProc.StartJob(t.Context(), queryprocessor.StartJobRequest{
				SQL: "START JOB ALTER TABLE ddl_op4 ADD INDEX (v)",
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
			if err != nil || len(jobs) != 1 {
				t.Fatalf("ListActiveMetaDDLJobs = (%v, %v), want 1", jobs, err)
			}
			promoted, err := coord.PromoteDDLJob(t.Context(), jid, jobs[0].Spec.TableID, catalog.StageDeleteOnly)
			if err != nil {
				t.Fatal(err)
			}
			if err := n.syncer.SyncAllTo(t.Context(), promoted.CatalogVersion); err != nil {
				t.Fatal(err)
			}
			tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
			if err != nil || len(tasks) != 1 {
				t.Fatalf("ListShardPendingDDL = (%v, %v), want 1", tasks, err)
			}
			pauseAndSyncAll(t, n, metaProc)
			resumeMetaOnly(t, n)
			assertShardPaused(t, n, shardmap.GlobalID)

			beforeLSN := n.global.log.CommittedLSN()
			for _, useAlone := range []bool{false, true} {
				out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], jobs[0].Record.Owner, queryprocessor.BackfillMaxRows, useAlone)
				if err != nil {
					t.Fatalf("ExecuteDDLChunk(useAlone=%v): %v", useAlone, err)
				}
				if _, ok := out.(queryprocessor.ChunkBackgroundPaused); !ok {
					t.Fatalf("ExecuteDDLChunk(useAlone=%v) = %#v, want ChunkBackgroundPaused", useAlone, out)
				}
			}
			if got := n.global.log.CommittedLSN(); got != beforeLSN {
				t.Fatalf("global LSN advanced from %d to %d while paused locally", beforeLSN, got)
			}
		})
	})

	t.Run("SweepOrphanProgress", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			n, metaProc, coord := openOP4Node(t, clk)
			var rawID [ids.JobIDSize]byte
			rawID[15] = 0x77
			orphanID, err := ids.JobIDFromBytes(rawID[:])
			if err != nil {
				t.Fatal(err)
			}
			progKey := keyspace.JobProgressKey(ids.NoTenantType, 0, orphanID)
			progVal, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
				JobID:         orphanID,
				StopSeq:       0,
				ProcessedRows: 1,
				Cursor:        jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
			})
			if err != nil {
				t.Fatal(err)
			}
			putRawOnShard(t, n, n.global, progKey, progVal)
			pauseAndSyncAll(t, n, metaProc)
			resumeMetaOnly(t, n)
			assertShardPaused(t, n, shardmap.GlobalID)

			beforeLSN := n.global.log.CommittedLSN()
			swept, err := coord.SweepOrphanProgress(t.Context(), shardmap.GlobalID)
			if err != nil {
				t.Fatalf("SweepOrphanProgress: %v", err)
			}
			if swept.IsSome() {
				t.Fatalf("SweepOrphanProgress = %v, want None", swept)
			}
			if got := n.global.log.CommittedLSN(); got != beforeLSN {
				t.Fatalf("global LSN advanced from %d to %d while paused locally", beforeLSN, got)
			}
		})
	})

	t.Run("DeleteShardJobs", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			n, metaProc, coord := openOP4Node(t, clk)
			var rawID [ids.JobIDSize]byte
			rawID[15] = 0x88
			jid, err := ids.JobIDFromBytes(rawID[:])
			if err != nil {
				t.Fatal(err)
			}
			recVal, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
				ID:            jid,
				Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
				Status:        jobfmt.StatusSucceeded{FinishedAt: 2000},
				ProcessedRows: 0,
				StartedAt:     1000,
				StopSeq:       0,
				Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
				Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3},
			})
			if err != nil {
				t.Fatal(err)
			}
			putRawOnShard(t, n, n.global, keyspace.JobKey(jid), recVal)
			pauseAndSyncAll(t, n, metaProc)
			resumeMetaOnly(t, n)
			assertShardPaused(t, n, shardmap.GlobalID)

			beforeLSN := n.global.log.CommittedLSN()
			deleted, bgOff, err := coord.DeleteShardJobs(t.Context(), shardmap.GlobalID, []queryprocessor.FinishedJobRef{{ID: jid, Tenant: keyspace.NoTenant()}})
			if err != nil || !bgOff || deleted != 0 {
				t.Fatalf("DeleteShardJobs = (%d, %v, %v), want (0, true, nil)", deleted, bgOff, err)
			}
			if got := n.global.log.CommittedLSN(); got != beforeLSN {
				t.Fatalf("global LSN advanced from %d to %d while paused locally", beforeLSN, got)
			}
		})
	})
}

func TestNodeConfigWiresIsShardBackgroundPaused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n, metaProc, _ := openOP4Node(t, clk)
		pauseAndSyncAll(t, n, metaProc)
		resumeMetaOnly(t, n)

		ttlCfg := tableTTLConfig(n, metaProc)
		metaPaused, err := ttlCfg.IsBackgroundPaused(t.Context())
		if err != nil || metaPaused {
			t.Fatalf("tableTTLConfig.IsBackgroundPaused = (%v, %v), want (false, nil)", metaPaused, err)
		}
		shardPaused, err := ttlCfg.IsShardBackgroundPaused(t.Context(), shardmap.GlobalID)
		if err != nil || !shardPaused {
			t.Fatalf("tableTTLConfig.IsShardBackgroundPaused(global) = (%v, %v), want (true, nil)", shardPaused, err)
		}

		jrCfg := jobRunnerConfig(n, metaProc)
		metaPaused, err = jrCfg.IsBackgroundPaused(t.Context())
		if err != nil || metaPaused {
			t.Fatalf("jobRunnerConfig.IsBackgroundPaused = (%v, %v), want (false, nil)", metaPaused, err)
		}
		shardPaused, err = jrCfg.IsShardBackgroundPaused(t.Context(), shardmap.GlobalID)
		if err != nil || !shardPaused {
			t.Fatalf("jobRunnerConfig.IsShardBackgroundPaused(global) = (%v, %v), want (true, nil)", shardPaused, err)
		}
	})
}

func TestMetaControlApplyWakesJobsAndRetention(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n, _, _ := openOP4Node(t, clk)
		// Applies read n.jobs from their own goroutines.
		synctest.Wait()
		if err := n.jobs.Close(); err != nil {
			t.Fatal(err)
		}
		var dataWorkerCalls, dataRetentionCalls atomic.Int32
		r := newJobRunnerShell(n)
		n.jobs = r
		r.Start(jobrunner.Config{
			WaitFor:            n.uptime.WaitFor,
			SyncAllTo:          func(context.Context, logentry.LSN) error { return nil },
			MetaCatalogVersion: func() logentry.LSN { return 0 },
			MetaLeading:        func() bool { return true },
			ShardLeading:       func(ids.ShardID) bool { return true },
			IsBackgroundPaused: func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) {
				return false, nil
			},
			IsDiskFull:            func() bool { return false },
			ForegroundCount:       func(ids.ShardID) int { return 0 },
			ListActiveMetaDDLJobs: func(context.Context) ([]queryprocessor.MetaDDLJob, error) { return nil, nil },
			ListShardPendingDDL: func(context.Context, ids.ShardID) ([]queryprocessor.PendingDDLTask, error) {
				return nil, nil
			},
			ReadShardProgress: func(context.Context, ids.ShardID, ids.TenantTypeID, ids.JobID) (jobfmt.JobProgress, bool, error) {
				var zero jobfmt.JobProgress
				return zero, false, nil
			},
			SweepOrphanProgress: func(context.Context, ids.ShardID) (opt.Val[int], error) {
				return opt.Some(0), nil
			},
			SettleShardTableJobLeases: func(context.Context, ids.ShardID) (bool, bool, error) {
				return false, false, nil
			},
			PromoteDDLJob: func(context.Context, ids.JobID, ids.ObjectID, catalog.SchemaStage) (queryprocessor.StageTransitionResult, error) {
				return queryprocessor.StageTransitionResult{}, nil
			},
			FinalizeDDLJob: func(context.Context, ids.JobID, ids.ObjectID, uint64) (queryprocessor.StageTransitionResult, error) {
				return queryprocessor.StageTransitionResult{}, nil
			},
			FailDDLJob: func(context.Context, ids.JobID, ids.ObjectID, reasons.Error, string) (queryprocessor.StageTransitionResult, error) {
				return queryprocessor.StageTransitionResult{}, nil
			},
			UpdateJobProgress: func(context.Context, ids.JobID, uint64) error { return nil },
			ExecuteDDLChunk: func(context.Context, ids.ShardID, queryprocessor.PendingDDLTask, jobfmt.JobOwner, int, bool) (queryprocessor.ChunkOutcome, error) {
				return queryprocessor.ChunkAdvanced{}, nil
			},
			ReportChunkError:     func(context.Context, ids.ShardID, ids.JobID, error) {},
			ReportRetentionError: func(context.Context, ids.ShardID, error) {},
			ReportRetryError:     func(context.Context, ids.ShardID, dberr.ConstMsg, opt.Val[ids.JobID], time.Duration, error) {},
			ReadShardJobSnapshot: func(context.Context, ids.ShardID) (queryprocessor.JobShardSnapshot, error) {
				return queryprocessor.JobShardSnapshot{}, nil
			},
			ReadShardJobSnapshotChunk: func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
				if sid != shardmap.MetaID {
					dataRetentionCalls.Add(1)
				}
				return queryprocessor.JobShardSnapshotChunk{}, nil
			},
			DeleteShardJobs: func(context.Context, ids.ShardID, []queryprocessor.FinishedJobRef) (int, bool, error) {
				return 0, false, nil
			},
			ListShardActiveDMLJobs: func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
				if sid != shardmap.MetaID {
					dataWorkerCalls.Add(1)
				}
				return nil, nil
			},
			ExecuteDMLChunk: func(context.Context, ids.ShardID, queryprocessor.ActiveDMLTask, int) (queryprocessor.DMLChunkOutcome, error) {
				return queryprocessor.DMLChunkAdvanced{}, nil
			},
			ListActiveMetaDMLJobs: func(context.Context) ([]queryprocessor.MetaDMLJob, error) { return nil, nil },
			ListShardCrossTenantDMLJobs: func(context.Context, ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) {
				return nil, nil
			},
			ExecuteCrossTenantDMLChunk: func(context.Context, ids.ShardID, queryprocessor.CrossTenantDMLTask, int, queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error) {
				return queryprocessor.DMLChunkAdvanced{}, nil
			},
			FinalizeCrossTenantDMLJob: func(context.Context, ids.JobID, ids.ObjectID, uint64) (queryprocessor.StageTransitionResult, error) {
				return queryprocessor.StageTransitionResult{}, nil
			},
		})
		// Stop streamUpkeep and eventUpkeep so autonomous ControlState sync cannot mask Meta's WakeAll.
		if err := n.streamUpkeep.Close(); err != nil {
			t.Fatal(err)
		}
		if err := n.eventUpkeep.Close(); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.Resume(background.Autonomous)
		n.o.Executor.Resume(background.Maintenance)
		n.o.Executor.RunUntilQuiet()
		dataWorkerCalls.Store(0)
		dataRetentionCalls.Store(0)

		resumeMetaOnly(t, n)
		n.o.Executor.RunUntilQuiet()

		wantShards := int32(len(n.dataShards))
		if got := dataWorkerCalls.Load(); got != wantShards {
			t.Fatalf("data shard job worker wake count = %d, want %d", got, wantShards)
		}
		if got := dataRetentionCalls.Load(); got != wantShards {
			t.Fatalf("data shard job retention wake count = %d, want %d", got, wantShards)
		}
	})
}
