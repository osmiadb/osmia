package queryprocessor

import (
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
		batch(t, l, step("CREATE TABLE ttl_race (id INT64, exp TIMESTAMP, PRIMARY KEY (id), TTL (exp))"))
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
				fired, pauseLSN := installOncePauseHook(t, l, hookAdj)

				out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], DMLChunkMaxRows, CrossTenantChunkHooks{})
				if err != nil {
					t.Fatalf("ExecuteCrossTenantDMLChunk: %v", err)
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
