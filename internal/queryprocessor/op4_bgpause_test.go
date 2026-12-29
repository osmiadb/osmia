package queryprocessor

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func pauseOnShardBeforeCommit(t *testing.T, p *Processor, adj Adjudicator) (pauseLSN logentry.LSN) {
	t.Helper()
	v, err := p.storage.View()
	if err != nil {
		t.Error(err)
		return 0
	}
	lsn := v.LSN()
	catVer := v.CatalogVersion()
	if err := v.Close(); err != nil {
		t.Error(err)
		return 0
	}
	raw, err := catalog.EncodeControlState(catalog.ControlState{
		BackgroundPaused:         true,
		BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(1000)),
	})
	if err != nil {
		t.Error(err)
		return 0
	}
	k := keyspace.ControlStateKey()
	ans, err := adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:           lsn,
		Writes:             []commitrequest.Range{commitrequest.Point(k)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: k, Value: raw}},
		BaseCatalogVersion: ids.CatalogVersion(catVer),
		CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	if err != nil {
		t.Error(err)
		return 0
	}
	if ans.Kind != commitrequest.Committed {
		t.Errorf("pauseOnShardBeforeCommit kind = %d, want Committed", ans.Kind)
		return 0
	}
	if err := p.applied(t.Context(), ans.Ticket); err != nil {
		t.Error(err)
	}
	return ans.LSN
}

func currentShardLSN(t *testing.T, p *Processor) logentry.LSN {
	t.Helper()
	v, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	lsn := v.LSN()
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	return lsn
}

func installOncePauseHook(t *testing.T, p *Processor, hookAdj *commitHookAdjudicator) (fired *atomic.Bool, pauseLSN *atomic.Uint64) {
	t.Helper()
	fired = &atomic.Bool{}
	pauseLSN = &atomic.Uint64{}
	hookAdj.beforeCommit = func() {
		if !fired.CompareAndSwap(false, true) {
			return
		}
		pauseLSN.Store(uint64(pauseOnShardBeforeCommit(t, p, hookAdj.testAdjudicator)))
	}
	t.Cleanup(func() { hookAdj.beforeCommit = nil })
	return fired, pauseLSN
}

func TestPauseRaceRejectsInFlightDataShardCommits(t *testing.T) {
	t.Run("ExecuteTTLChunk", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		batch(t, l, step("CREATE TABLE ttl_race (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO ttl_race (id, exp) VALUES (1, TIMESTAMP '1999-01-01T00:00:00Z')"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		tid := tableIDOf(t, l, "ttl_race")
		fired, pauseLSN := installOncePauseHook(t, l, hookAdj)

		out, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatalf("ExecuteTTLChunk: %v", err)
		}
		if !fired.Load() {
			t.Fatal("ExecuteTTLChunk never reached commit")
		}
		if _, ok := out.(TTLChunkConflict); !ok {
			t.Fatalf("ExecuteTTLChunk = %#v, want TTLChunkConflict", out)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("ExecuteDMLChunk", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		batch(t, l, step("CREATE TABLE dml_race (id INT64, v INT64, PRIMARY KEY (id))"))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO dml_race (id, v) VALUES (1, 10)"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE dml_race SET v = 20",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardActiveDMLJobs = (%v, %v), want 1", tasks, err)
		}
		fired, pauseLSN := installOncePauseHook(t, l, hookAdj)

		out, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], DMLChunkMaxRows)
		if err != nil {
			t.Fatalf("ExecuteDMLChunk: %v", err)
		}
		if !fired.Load() {
			t.Fatal("ExecuteDMLChunk never reached commit")
		}
		if _, ok := out.(DMLChunkConflict); !ok {
			t.Fatalf("ExecuteDMLChunk = %#v, want DMLChunkConflict", out)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("ExecuteDMLChunk_FailPath", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		batch(t, l, step("CREATE TABLE dml_fail_race (id INT64, v INT64, PRIMARY KEY (id), CHECK (v > 0))"))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO dml_fail_race (id, v) VALUES (1, 10)"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE dml_fail_race SET v = -1",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardActiveDMLJobs = (%v, %v), want 1", tasks, err)
		}
		fired, pauseLSN := installOncePauseHook(t, l, hookAdj)

		out, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], DMLChunkMaxRows)
		if err != nil {
			t.Fatalf("ExecuteDMLChunk(fail): %v", err)
		}
		if !fired.Load() {
			t.Fatal("failDMLJob never reached commit")
		}
		if _, ok := out.(DMLChunkBackgroundPaused); !ok {
			t.Fatalf("ExecuteDMLChunk(fail) = %#v, want DMLChunkBackgroundPaused", out)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("ExecuteCrossTenantDMLChunk_EmptyAndRow", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			seed bool
		}{
			{name: "empty_bucket", seed: false},
			{name: "row_chunk", seed: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var full atomic.Bool
				l, hookAdj := startWithDiskFull(t, &full, true)
				coord := NewJobCoordinator(l)
				batch(t, l,
					step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
					step("CREATE TABLE ct_race (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				)
				if tc.seed {
					tn, err := tkString(l, "t1")
					if err != nil {
						t.Fatal(err)
					}
					if _, err := l.ExecuteTx(t.Context(), tn, []Step{
						step("INSERT INTO ct_race (id, v) VALUES (1, 10)"),
					}, nil, nil); err != nil {
						t.Fatal(err)
					}
				}
				if _, _, err := l.StartJob(t.Context(), StartJobRequest{
					SQL: "START JOB CROSS TENANT UPDATE ct_race SET v = 20",
					Cap: internalcap.MintLoopbackJob(),
				}, nil); err != nil {
					t.Fatal(err)
				}
				tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
				if err != nil || len(tasks) != 1 {
					t.Fatalf("ListShardCrossTenantDMLJobs = (%v, %v), want 1", tasks, err)
				}
				var armed, attached, fired atomic.Bool
				var pauseLSN atomic.Uint64
				if !tc.seed {
					armed.Store(true)
				}
				hookAdj.beforeCommit = func() {
					if !armed.Load() || !fired.CompareAndSwap(false, true) {
						return
					}
					pauseLSN.Store(uint64(pauseOnShardBeforeCommit(t, l, hookAdj.testAdjudicator)))
				}
				t.Cleanup(func() { hookAdj.beforeCommit = nil })
				hooks := CrossTenantChunkHooks{
					AttachTenant: func(keyspace.Tenant) {
						attached.Store(true)
						armed.Store(true)
					},
				}

				var out DMLChunkOutcome
				for range 64 {
					out, err = coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], DMLChunkMaxRows, hooks)
					if err != nil {
						t.Fatalf("ExecuteCrossTenantDMLChunk: %v", err)
					}
					if !tc.seed || attached.Load() {
						break
					}
					if _, ok := out.(DMLChunkAdvanced); !ok {
						t.Fatalf("unexpected pre-row outcome: %#v", out)
					}
				}
				if tc.seed && !attached.Load() {
					t.Fatal("never reached tenant row chunk")
				}
				if !tc.seed && attached.Load() {
					t.Fatal("empty_bucket unexpectedly attached a tenant")
				}
				if !fired.Load() {
					t.Fatal("ExecuteCrossTenantDMLChunk never reached commit")
				}
				if _, ok := out.(DMLChunkConflict); !ok {
					t.Fatalf("ExecuteCrossTenantDMLChunk = %#v, want DMLChunkConflict", out)
				}
				if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
					t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
				}
			})
		}
	})

	t.Run("ExecuteCrossTenantDMLChunk_FailPath", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE ct_fail_race (tn tk_string, id INT64, v INT64, PRIMARY KEY (id), CHECK (v > 0)) TENANT KEY (tn)"),
		)
		tn, err := tkString(l, "t1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.ExecuteTx(t.Context(), tn, []Step{
			step("INSERT INTO ct_fail_race (id, v) VALUES (1, 10)"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT UPDATE ct_fail_race SET v = -1",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jid, err := ids.ParseJobID(res.JobID)
		if err != nil {
			t.Fatal(err)
		}
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardCrossTenantDMLJobs = (%v, %v), want 1", tasks, err)
		}
		var armed, attached, fired atomic.Bool
		var pauseLSN atomic.Uint64
		hookAdj.beforeCommit = func() {
			if !armed.Load() || !fired.CompareAndSwap(false, true) {
				return
			}
			pauseLSN.Store(uint64(pauseOnShardBeforeCommit(t, l, hookAdj.testAdjudicator)))
		}
		t.Cleanup(func() { hookAdj.beforeCommit = nil })
		hooks := CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				attached.Store(true)
				armed.Store(true)
			},
		}
		var out DMLChunkOutcome
		for range 64 {
			out, err = coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], DMLChunkMaxRows, hooks)
			if err != nil {
				t.Fatalf("ExecuteCrossTenantDMLChunk(fail): %v", err)
			}
			if attached.Load() {
				break
			}
			if _, ok := out.(DMLChunkAdvanced); !ok {
				t.Fatalf("unexpected pre-row outcome: %#v", out)
			}
		}
		if !attached.Load() {
			t.Fatal("never reached tenant row chunk")
		}
		if !fired.Load() {
			t.Fatal("failCrossTenantDMLJobOnce never reached commit")
		}
		if _, ok := out.(DMLChunkBackgroundPaused); !ok {
			t.Fatalf("ExecuteCrossTenantDMLChunk(fail) = %#v, want DMLChunkBackgroundPaused", out)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
		rawJob, found := readKV(t, l, keyspace.JobKey(jid))
		if !found {
			t.Fatal("job record missing")
		}
		rec, err := jobfmt.DecodeJobRecord(rawJob)
		if err != nil {
			t.Fatal(err)
		}
		if rec.State() != jobfmt.JobStateRunning {
			t.Fatalf("job state = %v, want RUNNING", rec.State())
		}
	})

	t.Run("ExecuteDDLChunk", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		batch(t, l, step("CREATE TABLE ddl_race (id INT64, v INT64, PRIMARY KEY (id))"))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO ddl_race (id, v) VALUES (1, 10)"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB ALTER TABLE ddl_race ADD INDEX (v)",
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
		if _, err := coord.PromoteDDLJob(t.Context(), jid, jobs[0].Spec.TableID, catalog.StageDeleteOnly); err != nil {
			t.Fatal(err)
		}
		tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardPendingDDL = (%v, %v), want 1", tasks, err)
		}
		fired, pauseLSN := installOncePauseHook(t, l, hookAdj)

		out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], jobs[0].Record.Owner, BackfillMaxRows, false)
		if err != nil {
			t.Fatalf("ExecuteDDLChunk: %v", err)
		}
		if !fired.Load() {
			t.Fatal("ExecuteDDLChunk never reached commit")
		}
		if _, ok := out.(ChunkConflict); !ok {
			t.Fatalf("ExecuteDDLChunk = %#v, want ChunkConflict", out)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("ExecuteDDLChunk_TenantTable", func(t *testing.T) {
		var hookAdj *commitHookAdjudicator
		gProc, tProc, _ := startTwoShards(t, twoShards{
			wrapTenantAdj: func(raw *adjudicator.Adjudicator) Adjudicator {
				hookAdj = &commitHookAdjudicator{testAdjudicator: &testAdjudicator{Adjudicator: raw}}
				return hookAdj
			},
		})
		tn, err := tkString(gProc, "t1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := executeTx(tProc, t.Context(), tn, []Step{
			{SQL: "INSERT INTO items (id, v) VALUES (1, 10)"},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		res, _, err := gProc.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB ALTER TABLE items ADD INDEX (v)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jid, err := ids.ParseJobID(res.JobID)
		if err != nil {
			t.Fatal(err)
		}
		coord := NewJobCoordinator(gProc)
		jobs, err := coord.ListActiveMetaDDLJobs(t.Context())
		if err != nil || len(jobs) != 1 {
			t.Fatalf("ListActiveMetaDDLJobs = (%v, %v), want 1", jobs, err)
		}
		if _, err := coord.PromoteDDLJob(t.Context(), jid, jobs[0].Spec.TableID, catalog.StageDeleteOnly); err != nil {
			t.Fatal(err)
		}
		descKey := keyspace.DescriptorKey(jobs[0].Spec.TableID)
		rawDesc, found := readKV(t, gProc, descKey)
		if !found {
			t.Fatal("promoted items descriptor missing on meta")
		}
		tv, err := tProc.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		tLSN, tCat := tv.LSN(), tv.CatalogVersion()
		if err := tv.Close(); err != nil {
			t.Fatal(err)
		}
		ans, err := hookAdj.testAdjudicator.Commit(t.Context(), commitrequest.Request{
			Snapshot:           tLSN,
			Writes:             []commitrequest.Range{commitrequest.Point(descKey)},
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: descKey, Value: rawDesc}},
			BaseCatalogVersion: ids.CatalogVersion(tCat),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
			DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("sync promoted descriptor to shard_1 = (%+v, %v), want Committed", ans, err)
		}
		if err := tProc.applied(t.Context(), ans.Ticket); err != nil {
			t.Fatal(err)
		}
		tasks, err := coord.ListShardPendingDDL(t.Context(), "shard_1")
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardPendingDDL(shard_1) = (%v, %v), want 1", tasks, err)
		}
		fired, pauseLSN := installOncePauseHook(t, tProc, hookAdj)

		out, err := coord.ExecuteDDLChunk(t.Context(), "shard_1", tasks[0], jobs[0].Record.Owner, BackfillMaxRows, false)
		if err != nil {
			t.Fatalf("ExecuteDDLChunk(tenant): %v", err)
		}
		if !fired.Load() {
			t.Fatal("executeTenantDDLChunk never reached commit")
		}
		if _, ok := out.(ChunkConflict); !ok {
			t.Fatalf("ExecuteDDLChunk(tenant) = %#v, want ChunkConflict", out)
		}
		if got := currentShardLSN(t, tProc); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("SweepOrphanProgress", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		orphanID := testRetentionJobID(t, 0x91)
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
		putDirectKV(t, l, progKey, progVal)
		fired, pauseLSN := installOncePauseHook(t, l, hookAdj)

		swept, err := coord.SweepOrphanProgress(t.Context(), shardmap.GlobalID)
		if err != nil {
			t.Fatalf("SweepOrphanProgress: %v", err)
		}
		if !fired.Load() {
			t.Fatal("SweepOrphanProgress never reached commit")
		}
		if swept.IsSome() {
			t.Fatalf("SweepOrphanProgress = %v, want None", swept)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("DeleteShardJobs_DataShard", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		jDone := testRetentionJobID(t, 0x92)
		putDirectJob(t, l, makeRetentionJobRec(jDone, jobfmt.StatusSucceeded{FinishedAt: 2000}, jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3}))
		fired, pauseLSN := installOncePauseHook(t, l, hookAdj)

		deleted, bgOff, err := coord.DeleteShardJobs(t.Context(), shardmap.GlobalID, []FinishedJobRef{{ID: jDone, Tenant: keyspace.NoTenant()}})
		if err != nil || !bgOff || deleted != 0 {
			t.Fatalf("DeleteShardJobs = (%d, %v, %v), want (0, true, nil)", deleted, bgOff, err)
		}
		if !fired.Load() {
			t.Fatal("DeleteShardJobs never reached commit")
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
		if _, found := readKV(t, l, keyspace.JobKey(jDone)); !found {
			t.Fatal("job record was deleted despite concurrent pause")
		}
	})
}

func installPauseOnConfirmedSnapshot(t *testing.T, p *Processor, adj Adjudicator, targetCall int) (snapCalls *atomic.Int32, pauseLSN *atomic.Uint64) {
	t.Helper()
	snapCalls = &atomic.Int32{}
	pauseLSN = &atomic.Uint64{}
	orig := p.sharedRefs
	p.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
		Role:      sharedrefs.SingleShard(),
		Snapshots: p.snapshots,
		Catalogs:  p.catalogs,
		Now:       p.now,
		MonoNow:   p.monoNow,
		ReadLSN:   p.readLSN,
		ConfirmedSnapshot: func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
			n := snapCalls.Add(1)
			if int(n) == targetCall {
				pauseLSN.Store(uint64(pauseOnShardBeforeCommit(t, p, adj)))
			}
			return p.confirmedSnapshot(ctx, minLSN)
		},
		SnapshotAt:        p.snapshot,
		CatchUpCatalog:    p.router.CatchUpCatalog,
		MinCatalogVersion: minCatalogVersion,
	})
	t.Cleanup(func() { p.sharedRefs = orig })
	return snapCalls, pauseLSN
}

func TestSnapshotGuardCatchesPauseAfterPrecheck(t *testing.T) {
	t.Run("ExecuteTTLChunk", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		batch(t, l, step("CREATE TABLE ttl_snap (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO ttl_snap (id, exp) VALUES (1, TIMESTAMP '1999-01-01T00:00:00Z')"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		tid := tableIDOf(t, l, "ttl_snap")
		snapCalls, pauseLSN := installPauseOnConfirmedSnapshot(t, l, hookAdj.testAdjudicator, 1)

		out, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatalf("ExecuteTTLChunk: %v", err)
		}
		if snapCalls.Load() != 1 || pauseLSN.Load() == 0 {
			t.Fatalf("snapCalls=%d pauseLSN=%d, want 1 and >0", snapCalls.Load(), pauseLSN.Load())
		}
		if held, ok := out.(TTLChunkHeld); !ok || held.DiskFull {
			t.Fatalf("ExecuteTTLChunk = %#v, want TTLChunkHeld{DiskFull: false}", out)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("ExecuteDMLChunk", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		batch(t, l, step("CREATE TABLE dml_snap (id INT64, v INT64, PRIMARY KEY (id))"))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO dml_snap (id, v) VALUES (1, 10)"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE dml_snap SET v = 20",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardActiveDMLJobs = (%v, %v), want 1", tasks, err)
		}
		snapCalls, pauseLSN := installPauseOnConfirmedSnapshot(t, l, hookAdj.testAdjudicator, 1)

		out, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], DMLChunkMaxRows)
		if err != nil {
			t.Fatalf("ExecuteDMLChunk: %v", err)
		}
		if snapCalls.Load() != 1 || pauseLSN.Load() == 0 {
			t.Fatalf("snapCalls=%d pauseLSN=%d, want 1 and >0", snapCalls.Load(), pauseLSN.Load())
		}
		if _, ok := out.(DMLChunkBackgroundPaused); !ok {
			t.Fatalf("ExecuteDMLChunk = %#v, want DMLChunkBackgroundPaused", out)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("ExecuteDMLChunk_PostAlign", func(t *testing.T) {
		gProc, tProc, router := startTwoShards(t, twoShards{})
		tn, err := tkString(gProc, "t1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := executeTx(tProc, t.Context(), tn, []Step{
			{SQL: "INSERT INTO tasks (id, plan_id) VALUES (1, 1)"},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if _, _, err := tProc.StartJob(t.Context(), StartJobRequest{
			Tenant: tn,
			SQL:    "START JOB UPDATE tasks SET plan_id = 1 WHERE tasks.plan.lim > 1",
			Cap:    internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		coord := NewJobCoordinator(gProc)
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), "shard_1")
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardActiveDMLJobs = (%v, %v), want 1", tasks, err)
		}
		var catchUpCalls atomic.Int32
		var tenantPauseLSN atomic.Uint64
		router.catchUp = func(_ context.Context, _ logentry.LSN, _ ...ids.ShardID) error {
			switch catchUpCalls.Add(1) {
			case 1:
				pauseOnShardBeforeCommit(t, gProc, gProc.adj)
			case 2:
				tenantPauseLSN.Store(uint64(pauseOnShardBeforeCommit(t, tProc, tProc.adj)))
			}
			return nil
		}

		out, err := coord.ExecuteDMLChunk(t.Context(), "shard_1", tasks[0], DMLChunkMaxRows)
		if err != nil {
			t.Fatalf("ExecuteDMLChunk(post-Align): %v", err)
		}
		if catchUpCalls.Load() < 2 || tenantPauseLSN.Load() == 0 {
			t.Fatalf("catchUpCalls=%d tenantPauseLSN=%d, want >=2 and >0", catchUpCalls.Load(), tenantPauseLSN.Load())
		}
		if _, ok := out.(DMLChunkBackgroundPaused); !ok {
			t.Fatalf("ExecuteDMLChunk(post-Align) = %#v, want DMLChunkBackgroundPaused", out)
		}
		if got := currentShardLSN(t, tProc); got != logentry.LSN(tenantPauseLSN.Load()) {
			t.Fatalf("tenant shard LSN advanced from %d to %d after pause committed", tenantPauseLSN.Load(), got)
		}
	})

	t.Run("ExecuteCrossTenantDMLChunk_Preflight", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE ct_snap_pre (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT UPDATE ct_snap_pre SET v = 20",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardCrossTenantDMLJobs = (%v, %v), want 1", tasks, err)
		}
		snapCalls, pauseLSN := installPauseOnConfirmedSnapshot(t, l, hookAdj.testAdjudicator, 1)

		out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], DMLChunkMaxRows, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatalf("ExecuteCrossTenantDMLChunk(preflight): %v", err)
		}
		if snapCalls.Load() != 1 || pauseLSN.Load() == 0 {
			t.Fatalf("snapCalls=%d pauseLSN=%d, want 1 and >0 (preflight pause must stop before privilege/workSnap)", snapCalls.Load(), pauseLSN.Load())
		}
		if _, ok := out.(DMLChunkBackgroundPaused); !ok {
			t.Fatalf("ExecuteCrossTenantDMLChunk(preflight) = %#v, want DMLChunkBackgroundPaused", out)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("ExecuteCrossTenantDMLChunk_WorkSnap", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE ct_snap_work (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT UPDATE ct_snap_work SET v = 20",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardCrossTenantDMLJobs = (%v, %v), want 1", tasks, err)
		}
		// Call 1 is preflight s, call 2 is checkCrossTenantDMLPrivilege, call 3 is workSnap.
		snapCalls, pauseLSN := installPauseOnConfirmedSnapshot(t, l, hookAdj.testAdjudicator, 3)

		out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], DMLChunkMaxRows, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatalf("ExecuteCrossTenantDMLChunk(workSnap): %v", err)
		}
		if snapCalls.Load() != 3 || pauseLSN.Load() == 0 {
			t.Fatalf("snapCalls=%d pauseLSN=%d, want 3 and >0", snapCalls.Load(), pauseLSN.Load())
		}
		if _, ok := out.(DMLChunkBackgroundPaused); !ok {
			t.Fatalf("ExecuteCrossTenantDMLChunk(workSnap) = %#v, want DMLChunkBackgroundPaused", out)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("ExecuteCrossTenantDMLChunk_RowChunk", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE ct_snap_row (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		tn, err := tkString(l, "t1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.ExecuteTx(t.Context(), tn, []Step{
			step("INSERT INTO ct_snap_row (id, v) VALUES (1, 10)"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT UPDATE ct_snap_row SET v = 20",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardCrossTenantDMLJobs = (%v, %v), want 1", tasks, err)
		}
		var attached atomic.Bool
		var pauseLSN atomic.Uint64
		hooks := CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				if attached.CompareAndSwap(false, true) {
					pauseLSN.Store(uint64(pauseOnShardBeforeCommit(t, l, hookAdj.testAdjudicator)))
				}
			},
		}
		var out DMLChunkOutcome
		for range 64 {
			out, err = coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], DMLChunkMaxRows, hooks)
			if err != nil {
				t.Fatalf("ExecuteCrossTenantDMLChunk(rowChunk): %v", err)
			}
			if attached.Load() {
				break
			}
			if _, ok := out.(DMLChunkAdvanced); !ok {
				t.Fatalf("unexpected pre-row outcome: %#v", out)
			}
		}
		if !attached.Load() || pauseLSN.Load() == 0 {
			t.Fatalf("attached=%v pauseLSN=%d, want true and >0", attached.Load(), pauseLSN.Load())
		}
		if _, ok := out.(DMLChunkBackgroundPaused); !ok {
			t.Fatalf("ExecuteCrossTenantDMLChunk(rowChunk) = %#v, want DMLChunkBackgroundPaused", out)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("ExecuteDDLChunk", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		batch(t, l, step("CREATE TABLE ddl_snap (id INT64, v INT64, PRIMARY KEY (id))"))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO ddl_snap (id, v) VALUES (1, 10)"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB ALTER TABLE ddl_snap ADD INDEX (v)",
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
		if _, err := coord.PromoteDDLJob(t.Context(), jid, jobs[0].Spec.TableID, catalog.StageDeleteOnly); err != nil {
			t.Fatal(err)
		}
		tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardPendingDDL = (%v, %v), want 1", tasks, err)
		}
		// Call 1 is CheckDDLJobPrivilege, call 2 is ExecuteDDLChunk's snapshot s.
		snapCalls, pauseLSN := installPauseOnConfirmedSnapshot(t, l, hookAdj.testAdjudicator, 2)

		out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], jobs[0].Record.Owner, BackfillMaxRows, false)
		if err != nil {
			t.Fatalf("ExecuteDDLChunk: %v", err)
		}
		if snapCalls.Load() != 2 || pauseLSN.Load() == 0 {
			t.Fatalf("snapCalls=%d pauseLSN=%d, want 2 and >0", snapCalls.Load(), pauseLSN.Load())
		}
		if _, ok := out.(ChunkBackgroundPaused); !ok {
			t.Fatalf("ExecuteDDLChunk = %#v, want ChunkBackgroundPaused", out)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("SweepOrphanProgress", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		orphanID := testRetentionJobID(t, 0x95)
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
		putDirectKV(t, l, progKey, progVal)
		snapCalls, pauseLSN := installPauseOnConfirmedSnapshot(t, l, hookAdj.testAdjudicator, 1)

		swept, err := coord.SweepOrphanProgress(t.Context(), shardmap.GlobalID)
		if err != nil {
			t.Fatalf("SweepOrphanProgress: %v", err)
		}
		if snapCalls.Load() != 1 || pauseLSN.Load() == 0 {
			t.Fatalf("snapCalls=%d pauseLSN=%d, want 1 and >0", snapCalls.Load(), pauseLSN.Load())
		}
		if swept.IsSome() {
			t.Fatalf("SweepOrphanProgress = %v, want None", swept)
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
	})

	t.Run("DeleteShardJobs", func(t *testing.T) {
		var full atomic.Bool
		l, hookAdj := startWithDiskFull(t, &full, true)
		coord := NewJobCoordinator(l)
		jDone := testRetentionJobID(t, 0x96)
		putDirectJob(t, l, makeRetentionJobRec(jDone, jobfmt.StatusSucceeded{FinishedAt: 2000}, jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3}))
		snapCalls, pauseLSN := installPauseOnConfirmedSnapshot(t, l, hookAdj.testAdjudicator, 1)

		deleted, bgOff, err := coord.DeleteShardJobs(t.Context(), shardmap.GlobalID, []FinishedJobRef{{ID: jDone, Tenant: keyspace.NoTenant()}})
		if err != nil || !bgOff || deleted != 0 {
			t.Fatalf("DeleteShardJobs = (%d, %v, %v), want (0, true, nil)", deleted, bgOff, err)
		}
		if snapCalls.Load() != 1 || pauseLSN.Load() == 0 {
			t.Fatalf("snapCalls=%d pauseLSN=%d, want 1 and >0", snapCalls.Load(), pauseLSN.Load())
		}
		if got := currentShardLSN(t, l); got != logentry.LSN(pauseLSN.Load()) {
			t.Fatalf("LSN advanced from %d to %d after pause committed", pauseLSN.Load(), got)
		}
		if _, found := readKV(t, l, keyspace.JobKey(jDone)); !found {
			t.Fatal("job record was deleted despite concurrent pause")
		}
	})
}
