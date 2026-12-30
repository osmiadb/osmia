//go:build osmiatest

package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/jobrunner"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"google.golang.org/protobuf/proto"
)

func TestJobRetentionWallClockBackgroundPauseAndLeaderMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		h, _, codes := testHalter()
		dir := filepath.Join(t.TempDir(), "data")
		n, err := Open(withExecutor(t, Options{
			FS:      vfs.OS{},
			Dir:     dir,
			Clock:   v,
			Metrics: reg,
			Stop:    h.Stop,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		})
		p, err := n.Lead(t.Context())
		if err != nil {
			_ = n.Close(context.Background(), false)
			t.Fatalf("Lead: %v", err)
		}
		defer func() {
			if cerr := n.Close(context.Background(), true); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
		}()

		mustRun(t, p, tenant.Key{},
			"CREATE TABLE ret_a (id INT64, k INT64, PRIMARY KEY (id))",
			"INSERT INTO ret_a (id, k) VALUES (1, 10)",
			"CREATE TABLE ret_b (id INT64, k INT64, PRIMARY KEY (id))",
		)

		// Finish job 1 (SUCCEEDED).
		sj1, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE ret_a ADD INDEX (k)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		j1, err := ids.ParseJobID(sj1.JobID)
		if err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		// Pause job 2 (PAUSED) so it stays unfinished past 14 days.
		// Hold background tasks so the runner cannot finish the empty-table
		// job before PAUSE JOB runs.
		resume := pauseBackgroundTasks(n.o.Executor)
		sj2, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE ret_b ADD INDEX (k)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		j2, err := ids.ParseJobID(sj2.JobID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+j2.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatal(err)
		}
		resume()
		n.o.Executor.RunUntilQuiet()

		scrape := func() string {
			t.Helper()
			rec := httptest.NewRecorder()
			reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET /metrics = %d, want 200", rec.Code)
			}
			return rec.Body.String()
		}
		m1 := scrape()
		for _, want := range []string{
			`osmia_jobs{shard_id="meta",state="SUCCEEDED"} 1`,
			`osmia_jobs{shard_id="meta",state="PAUSED"} 1`,
			`osmia_jobs{shard_id="global",state="RUNNING"} 0`,
		} {
			if !strings.Contains(m1, want) {
				t.Fatalf("metrics before GC missing %q\n%s", want, m1)
			}
		}

		// Pause background work and advance leader wall clock past 14 days:
		// SUCCEEDED job must NOT be evicted while paused.
		if _, err := p.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		if _, err := v.Advance(14*24*time.Hour + time.Minute); err != nil {
			t.Fatal(err)
		}
		n.jobs.WakeRetention(shardmap.MetaID)
		n.o.Executor.RunUntilQuiet()

		coord := queryprocessor.NewJobCoordinator(p)
		before, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
		if err != nil {
			t.Fatal(err)
		}
		if before.Counts.Succeeded != 1 || before.Counts.Paused != 1 {
			t.Fatalf("counts while paused = %+v, want Succeeded=1 Paused=1", before.Counts)
		}

		// Resume background work: SUCCEEDED job1 is evicted; PAUSED job2 stays.
		if _, err := p.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		after, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
		if err != nil {
			t.Fatal(err)
		}
		if after.Counts.Succeeded != 0 || after.Counts.Paused != 1 {
			t.Fatalf("counts after resume = %+v, want Succeeded=0 Paused=1 (j1=%s j2=%s)", after.Counts, j1, j2)
		}
		if after.Counts.RecordBytes >= before.Counts.RecordBytes {
			t.Fatalf("RecordBytes did not decrease after GC: before=%d after=%d", before.Counts.RecordBytes, after.Counts.RecordBytes)
		}
		m2 := scrape()
		for _, want := range []string{
			`osmia_jobs{shard_id="meta",state="SUCCEEDED"} 0`,
			`osmia_jobs{shard_id="meta",state="PAUSED"} 1`,
		} {
			if !strings.Contains(m2, want) {
				t.Fatalf("metrics after GC missing %q\n%s", want, m2)
			}
		}
	})
}

func TestJobRetention128MiBBulkEvictsOldestFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:    vfs.NewMem(),
			Dir:   "mem",
			Clock: v,
			Stop:  h.Stop,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		})
		p, err := n.Lead(t.Context())
		if err != nil {
			_ = n.Close(context.Background(), false)
			t.Fatalf("Lead: %v", err)
		}
		defer func() {
			if cerr := n.Close(context.Background(), true); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
		}()

		if _, err := p.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}

		// Commit 140 finished 1 MiB DDL records (> 128 MiB DefaultRetentionMaxBytes)
		// with monotonically increasing FinishedAt so oldest records evict first.
		const numRecords = 140
		bigStmt := strings.Repeat("a", 1<<20)
		baseAt := v.WallNow().Time().Add(-time.Hour)
		jobIDs := make([]ids.JobID, numRecords)
		marshal := proto.MarshalOptions{Deterministic: true}
		for i := range numRecords {
			var raw [ids.JobIDSize]byte
			raw[14] = byte((i + 1) >> 8)
			raw[15] = byte(i + 1)
			jid, jerr := ids.JobIDFromBytes(raw[:])
			if jerr != nil {
				t.Fatal(jerr)
			}
			jobIDs[i] = jid
			finAt := int64(ids.EpochMicrosOf(baseAt.Add(time.Duration(i) * time.Second)))
			enc, eerr := marshal.Marshal(&internalv1.JobRecord{
				JobId:            raw[:],
				Statement:        bigStmt,
				State:            internalv1.JobState_JOB_STATE_SUCCEEDED,
				StartedAtMicros:  int64(ids.EpochMicrosOf(baseAt)),
				FinishedAtMicros: new(finAt),
				Owner:            &internalv1.JobOwner{Kind: internalv1.JobOwnerKind_JOB_OWNER_KIND_USER},
				Spec: &internalv1.JobRecord_Ddl{
					Ddl: &internalv1.DDLJobSpec{NamespaceId: 1, TableId: 2, CatalogVersion: 1},
				},
			})
			if eerr != nil {
				t.Fatal(eerr)
			}
			ans, cerr := n.meta.currentAdj().Commit(t.Context(), commitrequest.Request{
				Snapshot:           n.meta.log.CommittedLSN(),
				BaseCatalogVersion: ids.CatalogVersion(n.meta.catalogVersion()),
				Mutations:          []logentry.Mutation{logentry.TablePut{Key: keyspace.JobKey(jid), Value: enc}},
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			})
			if cerr != nil || ans.Kind != commitrequest.Committed {
				t.Fatalf("commit record %d = (%+v, %v)", i, ans, cerr)
			}
			<-n.meta.machine.Views().Wait(ans.LSN)
		}

		coord := queryprocessor.NewJobCoordinator(p)
		before, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
		if err != nil {
			t.Fatal(err)
		}
		if before.Counts.Succeeded != numRecords || int64(before.Counts.RecordBytes) <= jobrunner.DefaultRetentionMaxBytes {
			t.Fatalf("before GC = %+v, want %d records > %d bytes", before.Counts, numRecords, jobrunner.DefaultRetentionMaxBytes)
		}

		if _, err := p.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		after, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
		if err != nil {
			t.Fatal(err)
		}
		if int64(after.Counts.RecordBytes) > jobrunner.DefaultRetentionMaxBytes {
			t.Fatalf("after GC RecordBytes = %d, want <= %d", after.Counts.RecordBytes, jobrunner.DefaultRetentionMaxBytes)
		}
		if after.Counts.Succeeded >= numRecords || after.Counts.Succeeded == 0 {
			t.Fatalf("after GC Succeeded = %d, want between 1 and %d", after.Counts.Succeeded, numRecords-1)
		}
		kept := make(map[ids.JobID]bool, len(after.Finished))
		for _, f := range after.Finished {
			kept[f.ID] = true
		}
		if kept[jobIDs[0]] {
			t.Fatalf("oldest job %s was not evicted", jobIDs[0])
		}
		if !kept[jobIDs[numRecords-1]] {
			t.Fatalf("newest job %s was evicted", jobIDs[numRecords-1])
		}
	})
}

func TestJobRetention128MiB0x28AndGlobal0x06WithStmtCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:    vfs.NewMem(),
			Dir:   "mem",
			Clock: v,
			Stop:  h.Stop,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		})
		p, err := n.Lead(t.Context())
		if err != nil {
			_ = n.Close(context.Background(), false)
			t.Fatalf("Lead: %v", err)
		}
		defer func() {
			if cerr := n.Close(context.Background(), true); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
		}()

		if _, err := p.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}

		// Commit 140 finished DML jobs (alternating 0x28 tenant jobs and 0x06 global jobs)
		// with ~1 MiB 0x2b(0x03) statement payloads (> 128 MiB DefaultRetentionMaxBytes).
		const numRecords = 140
		bigStmt := strings.Repeat("s", 1<<20)
		baseAt := v.WallNow().Time().Add(-time.Hour)
		kt := keyspace.ForTenant(9, "acme")
		noTn := keyspace.NoTenant()
		type seededJob struct {
			id      ids.JobID
			tn      keyspace.Tenant
			recKey  []byte
			stmtKey []byte
		}
		jobs := make([]seededJob, numRecords)
		for i := range numRecords {
			var raw [ids.JobIDSize]byte
			raw[14] = byte((i + 1) >> 8)
			raw[15] = byte(i + 1)
			jid, jerr := ids.JobIDFromBytes(raw[:])
			if jerr != nil {
				t.Fatal(jerr)
			}
			finAt := ids.EpochMicrosOf(baseAt.Add(time.Duration(i) * time.Second))
			tn := noTn
			var (
				scope  jobfmt.DMLScope = jobfmt.DMLGlobal{LeaseEpoch: 1}
				recKey []byte
			)
			if i%2 == 0 {
				tn = kt
				scope = jobfmt.DMLSingleTenant{
					Tenant:                jobfmt.JobTenantRef{TypeID: 9, ID: "acme", TypeName: opt.None[string]()},
					Registration:          jobfmt.DMLRegistrationUnbound{},
					LeaseEpoch:            1,
					CredentialTenantBound: false,
				}
				recKey, err = keyspace.TenantJobKey(kt, jid)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				recKey = keyspace.JobKey(jid)
			}
			stmtKey, kerr := keyspace.JobStatementKey(tn, jid)
			if kerr != nil {
				t.Fatal(kerr)
			}
			encRec, eerr := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
				ID:            jid,
				Statement:     "",
				Status:        jobfmt.StatusSucceeded{FinishedAt: finAt},
				ProcessedRows: uint64(i),
				StartedAt:     ids.EpochMicrosOf(baseAt),
				StopSeq:       0,
				Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
				Spec: jobfmt.DMLJobSpec{
					Scope:             scope,
					Statement:         jobfmt.DMLUpdate{},
					TargetNamespaceID: opt.Some(ids.ObjectID(1)),
					TargetTableID:     2,
					FrozenNow:         ids.EpochMicrosOf(baseAt),
				},
			})
			if eerr != nil {
				t.Fatal(eerr)
			}
			encStmt, serr := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: bigStmt})
			if serr != nil {
				t.Fatal(serr)
			}
			ans, cerr := n.meta.currentAdj().Commit(t.Context(), commitrequest.Request{
				Snapshot:           n.meta.log.CommittedLSN(),
				BaseCatalogVersion: ids.CatalogVersion(n.meta.catalogVersion()),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: recKey, Value: encRec},
					logentry.TablePut{Key: stmtKey, Value: encStmt},
				},
				DiskFullPolicy: commitrequest.DiskFullAllowInternal,
			})
			if cerr != nil || ans.Kind != commitrequest.Committed {
				t.Fatalf("commit DML job %d = (%+v, %v)", i, ans, cerr)
			}
			<-n.meta.machine.Views().Wait(ans.LSN)
			jobs[i] = seededJob{id: jid, tn: tn, recKey: recKey, stmtKey: stmtKey}
		}

		coord := queryprocessor.NewJobCoordinator(p)
		before, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
		if err != nil {
			t.Fatal(err)
		}
		if before.Counts.Succeeded != numRecords || int64(before.Counts.RecordBytes) <= jobrunner.DefaultRetentionMaxBytes {
			t.Fatalf("before GC = %+v, want %d records > %d bytes", before.Counts, numRecords, jobrunner.DefaultRetentionMaxBytes)
		}

		if _, err := p.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		after, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
		if err != nil {
			t.Fatal(err)
		}
		if int64(after.Counts.RecordBytes) > jobrunner.DefaultRetentionMaxBytes {
			t.Fatalf("after GC RecordBytes = %d, want <= %d", after.Counts.RecordBytes, jobrunner.DefaultRetentionMaxBytes)
		}
		kept := make(map[ids.JobID]bool, len(after.Finished))
		for _, f := range after.Finished {
			kept[f.ID] = true
		}
		if kept[jobs[0].id] || kept[jobs[1].id] {
			t.Fatalf("oldest 0x28 (%s) or 0x06 (%s) job was not evicted", jobs[0].id, jobs[1].id)
		}
		if !kept[jobs[numRecords-2].id] || !kept[jobs[numRecords-1].id] {
			t.Fatalf("newest 0x28 (%s) or 0x06 (%s) job was evicted", jobs[numRecords-2].id, jobs[numRecords-1].id)
		}
		vw, err := n.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = vw.Close() }()
		for _, j := range jobs {
			_, hasRec, gerr := vw.Get(j.recKey)
			if gerr != nil {
				t.Fatal(gerr)
			}
			_, hasStmt, serr := vw.Get(j.stmtKey)
			if serr != nil {
				t.Fatal(serr)
			}
			if hasRec != kept[j.id] {
				t.Fatalf("job %s rec present=%t, want %t", j.id, hasRec, kept[j.id])
			}
			if hasStmt != kept[j.id] {
				t.Fatalf("job %s 0x2b(0x03) present=%t, want %t (atomic cleanup)", j.id, hasStmt, kept[j.id])
			}
		}
	})
}

func TestCrossTenantDMLChunkPurgeDoesNotReviveTenantStats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		h, _, codes := testHalter()
		dir := filepath.Join(t.TempDir(), "data")
		n, err := Open(withExecutor(t, Options{
			FS:    vfs.OS{},
			Dir:   dir,
			Clock: v,
			Stop:  h.Stop,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		})
		p, err := n.Lead(t.Context())
		if err != nil {
			_ = n.Close(context.Background(), false)
			t.Fatalf("Lead: %v", err)
		}
		defer func() {
			if cerr := n.Close(context.Background(), true); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
		}()

		mustRun(t, p, tenant.Key{},
			"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE TABLE t (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		)
		tn := tkTenant(t, p, "victim")
		mustRun(t, p, tn, "INSERT INTO t (id, v) VALUES (1, 10)")

		if _, err := p.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		sj, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB CROSS TENANT UPDATE t SET v = v + 1",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
			t.Fatal(err)
		}
		resume := pauseBackgroundTasks(n.o.Executor)
		defer resume()
		if _, err := p.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}

		tid, _ := tn.Get()
		shID := n.router.currentMap().ShardForTenant(tn.TypeID(), tid)
		coord := queryprocessor.NewJobCoordinator(p)
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardCrossTenantDMLJobs(%s) = (%+v, %v), want 1 task for %s", shID, tasks, err, sj.JobID)
		}

		purged := false
		for i := range 16 {
			if purged {
				break
			}
			_, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shID, tasks[0], 100, queryprocessor.CrossTenantChunkHooks{
				AttachTenant: func(keyspace.Tenant) {
					if purged {
						return
					}
					purged = true
					mustRun(t, p, tn, "PURGE TENANT FORCE")
				},
			})
			if err != nil {
				t.Fatalf("ExecuteCrossTenantDMLChunk iter %d: %v", i, err)
			}
		}
		if !purged {
			t.Fatal("AttachTenant never fired for victim")
		}

		var rows collectRows
		if err := p.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT tenant, tx_commit_count, tx_abort_count, write_bytes FROM system.tenant_stats WHERE tenant = 'victim'", nil, &rows); err != nil {
			t.Fatal(err)
		}
		if len(rows.rows) != 0 {
			t.Fatalf("purged tenant 'victim' revived in system.tenant_stats: %+v", rows.rows)
		}
	})
}

func TestJobMetricsTracksJobDataPutDeleteAndDeleteRange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:    vfs.NewMem(),
			Dir:   "mem",
			Clock: v,
			Stop:  h.Stop,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		})
		p, err := n.Lead(t.Context())
		if err != nil {
			_ = n.Close(context.Background(), false)
			t.Fatalf("Lead: %v", err)
		}
		defer func() {
			if cerr := n.Close(context.Background(), true); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
		}()

		mustRun(t, p, tenant.Key{},
			"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE TABLE td (tn tk_string, id STRING, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		)
		tn := tkTenant(t, p, "a")
		id, _ := tn.Get()
		sh, err := n.router.ShardForTenant(tn.TypeID(), id)
		if err != nil {
			t.Fatal(err)
		}
		su := n.byID[sh.ID()]
		tp, _ := sh.Processor()
		mustRun(t, tp, tn, "INSERT INTO td (id, v) VALUES ('"+strings.Repeat("k", 1000)+"1', 1), ('"+strings.Repeat("k", 1000)+"2', 2), ('"+strings.Repeat("k", 1000)+"3', 3)")

		coord := queryprocessor.NewJobCoordinator(p)
		checkGauge := func(label string, sid ids.ShardID) uint64 {
			t.Helper()
			synctest.Wait()
			ms, gerr := n.jobs.JobMetrics()
			if gerr != nil {
				t.Fatal(gerr)
			}
			snap, serr := coord.ReadShardJobSnapshot(t.Context(), sid)
			if serr != nil {
				t.Fatal(serr)
			}
			for _, m := range ms {
				if m.ShardID == sid {
					if m.RecordBytes != snap.Counts.RecordBytes {
						t.Fatalf("%s shard=%s: JobMetrics RecordBytes=%d, actual=%d", label, sid, m.RecordBytes, snap.Counts.RecordBytes)
					}
					return m.RecordBytes
				}
			}
			t.Fatalf("%s: no gauge for shard %s", label, sid)
			return 0
		}

		n.o.Executor.RunUntilQuiet()
		resume := pauseBackgroundTasks(n.o.Executor)

		// 1. Single-partition DML chunk committing 0x2b(0x02) cursor TablePut updates gauge.
		if _, _, err := tp.StartJob(t.Context(), queryprocessor.StartJobRequest{Tenant: tn, SQL: "START JOB UPDATE td SET v = v + 1", Cap: internalcap.MintLoopbackJob()}, nil); err != nil {
			t.Fatal(err)
		}
		checkGauge("single registered", su.id)
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), su.id)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardActiveDMLJobs = (%+v, %v)", tasks, err)
		}
		if _, err := coord.ExecuteDMLChunk(t.Context(), su.id, tasks[0], 1); err != nil {
			t.Fatal(err)
		}
		checkGauge("single after cursor put", su.id)
		resume()
		n.o.Executor.RunUntilQuiet()
		checkGauge("single finished", su.id)

		// 2. Cross-tenant DML chunk committing 0x2b(0x02) cursor TablePut updates gauge.
		resume = pauseBackgroundTasks(n.o.Executor)
		sj, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{SQL: "START JOB CROSS TENANT UPDATE td SET v = v + 1", Cap: internalcap.MintLoopbackJob()}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
			t.Fatal(err)
		}
		checkGauge("cross registered", su.id)
		for range 40 {
			ct, cerr := coord.ListShardCrossTenantDMLJobs(t.Context(), su.id)
			if cerr != nil || len(ct) == 0 {
				t.Fatalf("ListShardCrossTenantDMLJobs = (%+v, %v)", ct, cerr)
			}
			out, cerr := coord.ExecuteCrossTenantDMLChunk(t.Context(), su.id, ct[0], 1, queryprocessor.CrossTenantChunkHooks{})
			if cerr != nil {
				t.Fatal(cerr)
			}
			if adv, ok := out.(queryprocessor.DMLChunkAdvanced); ok && adv.ProcessedRows == 1 {
				break
			}
		}
		checkGauge("cross after cursor put", su.id)
		resume()
		n.o.Executor.RunUntilQuiet()
		checkGauge("cross finished", su.id)

		// 3. Direct 0x2b(0x02) TablePut and TableDelete invalidate gauge cache.
		var rawID [ids.JobIDSize]byte
		rawID[15] = 0x55
		jid, err := ids.JobIDFromBytes(rawID[:])
		if err != nil {
			t.Fatal(err)
		}
		kt := keyspace.ForTenant(tn.TypeID(), "orphan")
		curKey, err := keyspace.JobRowCursorKey(kt, jid)
		if err != nil {
			t.Fatal(err)
		}
		curVal, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{
			StopSeq:       0,
			ProcessedRows: 10,
			PrimaryKey:    []byte(strings.Repeat("x", 2048)),
		})
		if err != nil {
			t.Fatal(err)
		}
		commitMut := func(m logentry.Mutation) {
			t.Helper()
			ans, cerr := su.currentAdj().Commit(t.Context(), commitrequest.Request{
				Snapshot:           su.log.CommittedLSN(),
				BaseCatalogVersion: ids.CatalogVersion(su.catalogVersion()),
				Mutations:          []logentry.Mutation{m},
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			})
			if cerr != nil || ans.Kind != commitrequest.Committed {
				t.Fatalf("commit %T = (%+v, %v)", m, ans, cerr)
			}
			<-su.machine.Views().Wait(ans.LSN)
		}
		beforePut := checkGauge("before direct 0x2b put", su.id)
		commitMut(logentry.TablePut{Key: curKey, Value: curVal})
		afterPut := checkGauge("after direct 0x2b put", su.id)
		if afterPut <= beforePut {
			t.Fatalf("gauge did not grow on 0x2b TablePut: before=%d after=%d", beforePut, afterPut)
		}
		commitMut(logentry.TableDelete{Key: curKey})
		afterDel := checkGauge("after direct 0x2b delete", su.id)
		if afterDel != beforePut {
			t.Fatalf("gauge did not drop on 0x2b TableDelete: before=%d afterDel=%d", beforePut, afterDel)
		}

		// 4. TableDeleteRange strictly over 0x2b wakes retention and updates gauge.
		commitMut(logentry.TablePut{Key: curKey, Value: curVal})
		afterReput := checkGauge("after 0x2b re-put", su.id)
		if afterReput <= beforePut {
			t.Fatalf("gauge did not grow on 0x2b re-put: before=%d after=%d", beforePut, afterReput)
		}
		span, err := keyspace.JobDataSpan(kt.Scope())
		if err != nil {
			t.Fatal(err)
		}
		commitMut(logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
		afterRangeDel := checkGauge("after 0x2b TableDeleteRange", su.id)
		if afterRangeDel != beforePut {
			t.Fatalf("gauge did not drop on 0x2b TableDeleteRange: before=%d afterRangeDel=%d", beforePut, afterRangeDel)
		}

		// 5. PURGE TENANT FORCE end-to-end updates gauge after removing tenant job records.
		beforePurge := checkGauge("before PURGE TENANT FORCE", su.id)
		if beforePurge == 0 {
			t.Fatalf("expected non-zero RecordBytes before PURGE TENANT FORCE (job %s)", sj.JobID)
		}
		mustRun(t, tp, tn, "PURGE TENANT FORCE")
		n.o.Executor.RunUntilQuiet()
		afterPurge := checkGauge("after PURGE TENANT FORCE", su.id)
		if afterPurge >= beforePurge {
			t.Fatalf("gauge did not drop after PURGE TENANT FORCE: before=%d after=%d", beforePurge, afterPurge)
		}
	})
}
