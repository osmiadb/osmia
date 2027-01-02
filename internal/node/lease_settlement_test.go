package node

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/node/internal/jobrunner"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func seedNodeTableID(t *testing.T, n *Node, name string) ids.ObjectID {
	t.Helper()
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw, found, err := v.Get(catalog.NameKey(catalog.PublicID, name))
	if err != nil || !found {
		t.Fatalf("object %q lookup: found=%t err=%v", name, found, err)
	}
	target, err := catalog.DecodeNameTarget(raw)
	if err != nil {
		t.Fatal(err)
	}
	return target.ID
}

func seedNodeStoredLease(t *testing.T, n *Node, tableID ids.ObjectID, shardID ids.ShardID) ids.LeaseEpoch {
	t.Helper()
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw, found, err := v.Get(keyspace.TableJobLeaseKey(tableID, shardID))
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		return 0
	}
	ep, err := keyspace.DecodeTableJobLeaseEpoch(raw)
	if err != nil {
		t.Fatal(err)
	}
	return ep
}

func commitNodeShardPuts(t *testing.T, n *Node, sh *shardUnit, puts ...logentry.TablePut) {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	snap := v.LSN()
	catVer := v.CatalogVersion()
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	writes := make([]commitrequest.Range, len(puts))
	muts := make([]logentry.Mutation, len(puts))
	for i, put := range puts {
		writes[i] = commitrequest.Point(put.Key)
		muts[i] = put
	}
	ans, err := shardAdjudicator{termAdjudicator{n: n, sh: sh}}.Commit(t.Context(), commitrequest.Request{
		Snapshot:           snap,
		BaseCatalogVersion: ids.CatalogVersion(catVer),
		Writes:             writes,
		Mutations:          muts,
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit shard %q puts = (%+v, %v)", sh.id, ans, err)
	}
	if !ans.Ticket.IsZero() {
		sh.currentAdj().Release(ans.Ticket)
	}
	if err := n.waitShardAppliedLSN(t.Context(), sh, ans.LSN); err != nil {
		t.Fatal(err)
	}
}

func TestNodeDropKillUnknownWiringAndWakeJobLease(t *testing.T) {
	t.Run("drop_kill_unknown_emits_and_notes_left_via_wire", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logBuf lockedBuffer
			gateFS := newWALSyncGateFS()
			h, _, codes := testHalter()
			n, err := Open(manualExecutor(t, Options{
				FS:     gateFS,
				Dir:    "/data",
				Clock:  clock.Real{},
				Stop:   h.Stop,
				Logger: logging.New(&logBuf, slog.LevelInfo),
			}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if cerr := n.Close(context.Background(), true); cerr != nil {
					t.Errorf("close node: %v", cerr)
				}
				if len(*codes) != 0 {
					t.Errorf("unexpected exit codes: %v", *codes)
				}
			})
			lead, err := n.Lead(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			pauseBackgroundTasks(n.o.Executor)
			if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
				{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
				{SQL: "CREATE TABLE w_src (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
				{SQL: "CREATE TABLE w_dst (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
			}, nil, nil); err != nil {
				t.Fatal(err)
			}
			if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
				t.Fatal(err)
			}

			typeID := ids.TenantTypeID(seedNodeTableID(t, n, "tk_string"))
			srcID := seedNodeTableID(t, n, "w_src")
			dstID := seedNodeTableID(t, n, "w_dst")
			shRef, err := n.router.ShardForTenant(typeID, "t1")
			if err != nil {
				t.Fatal(err)
			}
			tenantSh := n.byID[shRef.ID()]
			coord := queryprocessor.NewJobCoordinator(lead)
			epSrc, err := coord.AcquireTableJobLease(t.Context(), srcID, tenantSh.id)
			if err != nil {
				t.Fatal(err)
			}
			epDst, err := coord.AcquireTableJobLease(t.Context(), dstID, tenantSh.id)
			if err != nil {
				t.Fatal(err)
			}

			tn := keyspace.ForTenant(typeID, "t1")
			jid, err := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x81})
			if err != nil {
				t.Fatal(err)
			}
			activeKey, err := keyspace.ActiveDmlJobKey(tn, jid)
			if err != nil {
				t.Fatal(err)
			}
			payloadKey, err := keyspace.JobPayloadKey(tn, jid)
			if err != nil {
				t.Fatal(err)
			}
			activeVal, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
				ID:            jid,
				Statement:     "",
				Status:        jobfmt.StatusRunning{},
				ProcessedRows: 0,
				StartedAt:     10,
				StopSeq:       1,
				Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
				Spec: jobfmt.DMLJobSpec{
					Scope: jobfmt.DMLSingleTenant{
						Tenant:                jobfmt.JobTenantRef{TypeID: typeID, ID: "t1", TypeName: opt.Some("tk_string")},
						Registration:          jobfmt.DMLRegistrationUnbound{},
						LeaseEpoch:            max(epSrc, epDst),
						CredentialTenantBound: false,
					},
					Statement: jobfmt.DMLInsertSelect{
						Source:            srcID,
						SourceNamespaceID: opt.None[ids.ObjectID](),
						HasConflictUpdate: false,
					},
					TargetNamespaceID: opt.None[ids.ObjectID](),
					TargetTableID:     dstID,
					FrozenNow:         10,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			payloadVal, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
				RawSQL:             "START JOB INSERT INTO w_dst SELECT id FROM w_src",
				Params:             nil,
				ReferencedTableIDs: nil,
			})
			if err != nil {
				t.Fatal(err)
			}
			commitNodeShardPuts(t, n, tenantSh,
				logentry.TablePut{Key: activeKey, Value: activeVal},
				logentry.TablePut{Key: payloadKey, Value: payloadVal},
			)
			if _, err := coord.ReconcileShardTableJobLeases(t.Context(), tenantSh.id); err != nil {
				t.Fatal(err)
			}

			// Drop w_src on Meta, then arm gateFS so the tenant shard's catsync
			// drop-kill commit returns Unknown with a non-zero ticket.
			if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
				t.Fatal(err)
			}
			metaVer := n.meta.catalogVersion()
			ans, err := n.meta.currentAdj().Commit(t.Context(), commitrequest.Request{
				Snapshot:           n.meta.log.CommittedLSN(),
				Writes:             []commitrequest.Range{commitrequest.Point(catalog.DescriptorKey(srcID))},
				Mutations:          []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(srcID)}},
				BaseCatalogVersion: ids.CatalogVersion(metaVer),
				CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			})
			if err != nil || ans.Kind != commitrequest.Committed {
				t.Fatalf("meta delete descriptor = (%+v, %v)", ans, err)
			}
			n.meta.currentAdj().Release(ans.Ticket)
			if err := n.waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
				t.Fatal(err)
			}
			hit, release := gateFS.arm()
			defer release()
			syncCtx, cancelSync := context.WithCancel(t.Context())
			defer cancelSync()
			w := testworkers.Start(1, func(int) error {
				return n.syncer.ApplyDelta(syncCtx, tenantSh.id, ans.LSN, []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(srcID)}})
			})
			<-hit
			cancelSync()
			if err := w.Wait(); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled drop-sync ApplyDelta err = %v, want context.Canceled", err)
			}
			if strings.Contains(logBuf.String(), jid.String()) {
				t.Fatalf("KILLED event emitted before tenant shard applied drop commit: %s", logBuf.String())
			}
			release()
			if err := n.waitShardCatalogApplied(t.Context(), tenantSh); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			// Wait until pendingAudits flushes on apply.
			if err := n.waitShardAppliedLSN(t.Context(), tenantSh, tenantSh.log.CommittedLSN()); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(logBuf.String(), `"state":"KILLED"`) || !strings.Contains(logBuf.String(), jid.String()) {
				t.Fatalf("wire drop-kill Unknown did not emit KILLED log: %s", logBuf.String())
			}
			// NoteDropKillsLeft must have marked the tracker dirty so Settle clears dst's 0x29 lease.
			owed, paused, err := coord.SettleShardTableJobLeases(t.Context(), tenantSh.id)
			if err != nil || paused || owed {
				t.Fatalf("Settle after wire Unknown drop-kill = (%t, %t, %v), want (false, false, nil)", owed, paused, err)
			}
			if got := seedNodeStoredLease(t, n, dstID, tenantSh.id); got != 0 {
				t.Fatalf("surviving partner dst lease survived wire Unknown drop-kill + Settle: %d", got)
			}
		})
	})

	t.Run("wake_job_lease_and_resume_background_wakes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			n, metaProc, coord := openOP4Node(t, clk)
			synctest.Wait()
			if _, _, err := metaProc.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
				{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
				{SQL: "CREATE TABLE wk_t (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
			}, nil, nil); err != nil {
				t.Fatal(err)
			}
			if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
				t.Fatal(err)
			}
			typeID := ids.TenantTypeID(seedNodeTableID(t, n, "tk_string"))
			tblID := seedNodeTableID(t, n, "wk_t")
			shRef, err := n.router.ShardForTenant(typeID, "t1")
			if err != nil {
				t.Fatal(err)
			}
			tenantSh := n.byID[shRef.ID()]

			// Stop streamUpkeep and eventUpkeep so autonomous ControlState sync cannot mask Meta/local wakes.
			if err := n.streamUpkeep.Close(); err != nil {
				t.Fatal(err)
			}
			if err := n.eventUpkeep.Close(); err != nil {
				t.Fatal(err)
			}
			// Initial clean settlement.
			if owed, paused, err := coord.SettleShardTableJobLeases(t.Context(), tenantSh.id); err != nil || paused || owed {
				t.Fatalf("initial Settle = (%t, %t, %v)", owed, paused, err)
			}
			// Plant an orphan lease and call NoteDropKillsLeft WITHOUT calling WakeShard.
			if _, err := coord.AcquireTableJobLease(t.Context(), tblID, tenantSh.id); err != nil {
				t.Fatal(err)
			}
			dummyID, err := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x92})
			if err != nil {
				t.Fatal(err)
			}
			n.o.Executor.Resume(background.Autonomous)
			n.o.Executor.Resume(background.Maintenance)
			n.o.Executor.RunUntilQuiet()
			queryprocessor.NoteDropKillsLeft(tenantSh.proc, []queryprocessor.KilledJob{{JobID: dummyID, TableIDs: []ids.ObjectID{tblID}}})
			n.o.Executor.RunUntilQuiet()
			if got := seedNodeStoredLease(t, n, tblID, tenantSh.id); got != 0 {
				t.Fatalf("WakeJobLease did not wake worker to settle orphan lease: %d", got)
			}

			// RESUME BACKGROUND wake via Meta control apply settles orphan lease immediately.
			// Write BackgroundPaused=true on Meta only so tenantSh stays locally unpaused and
			// only Meta's WakeAll gates settlement.
			pauseMetaOnly(t, n)
			if _, err := coord.AcquireTableJobLease(t.Context(), tblID, tenantSh.id); err != nil {
				t.Fatal(err)
			}
			queryprocessor.NoteDropKillsLeft(tenantSh.proc, []queryprocessor.KilledJob{{JobID: dummyID, TableIDs: []ids.ObjectID{tblID}}})
			n.o.Executor.RunUntilQuiet()
			if got := seedNodeStoredLease(t, n, tblID, tenantSh.id); got == 0 {
				t.Fatal("orphan lease settled while Meta BackgroundPaused was true")
			}
			resumeMetaOnly(t, n)
			n.o.Executor.RunUntilQuiet()
			if got := seedNodeStoredLease(t, n, tblID, tenantSh.id); got != 0 {
				t.Fatalf("orphan lease survived Meta RESUME BACKGROUND wake: %d", got)
			}

			// RESUME BACKGROUND wake via local shard control apply settles orphan lease immediately.
			pauseAndSyncAll(t, n, metaProc)
			if _, err := coord.AcquireTableJobLease(t.Context(), tblID, tenantSh.id); err != nil {
				t.Fatal(err)
			}
			queryprocessor.NoteDropKillsLeft(tenantSh.proc, []queryprocessor.KilledJob{{JobID: dummyID, TableIDs: []ids.ObjectID{tblID}}})
			n.o.Executor.RunUntilQuiet()
			resumeMetaOnly(t, n)
			n.o.Executor.RunUntilQuiet()
			if got := seedNodeStoredLease(t, n, tblID, tenantSh.id); got == 0 {
				t.Fatal("orphan lease settled while local shard BackgroundPaused was true")
			}
			// Sync ControlState to tenantSh so only the local shard wake fires.
			if err := n.syncer.SyncShardsTo(t.Context(), n.meta.catalogVersion(), tenantSh.id); err != nil {
				t.Fatal(err)
			}
			n.o.Executor.RunUntilQuiet()
			if got := seedNodeStoredLease(t, n, tblID, tenantSh.id); got != 0 {
				t.Fatalf("orphan lease survived local shard RESUME BACKGROUND wake: %d", got)
			}
		})
	})
}

func pauseMetaOnly(t *testing.T, n *Node) {
	t.Helper()
	raw, err := catalog.EncodeControlState(catalog.ControlState{
		BackgroundPaused:         true,
		BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(n.o.Clock.WallNow().Time().UnixMicro())),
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
		t.Fatalf("pauseMetaOnly commit = (%+v, %v), want Committed", ans, err)
	}
	n.meta.currentAdj().Release(ans.Ticket)
	if err := n.waitShardApplied(t.Context(), n.meta); err != nil {
		t.Fatalf("wait meta apply: %v", err)
	}
}

func TestNodePeerCoalescingWithJobRunnerOverVirtualMinutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		gateFS := newWALSyncGateFS()
		h, _, codes := testHalter()
		n, err := Open(manualExecutor(t, Options{
			FS:    gateFS,
			Dir:   "/data",
			Clock: clk,
			Stop:  h.Stop,
		}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if cerr := n.Close(context.Background(), true); cerr != nil {
				t.Errorf("close node: %v", cerr)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
			{SQL: "CREATE TABLE pc_t (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
			t.Fatal(err)
		}
		typeID := ids.TenantTypeID(seedNodeTableID(t, n, "tk_string"))
		tblID := seedNodeTableID(t, n, "pc_t")
		shRef, err := n.router.ShardForTenant(typeID, "t1")
		if err != nil {
			t.Fatal(err)
		}
		tenantSh := n.byID[shRef.ID()]
		coord := queryprocessor.NewJobCoordinator(lead)
		if _, err := coord.AcquireTableJobLease(t.Context(), tblID, tenantSh.id); err != nil {
			t.Fatal(err)
		}

		// Replace n.jobs with a Runner wired to the REAL coord.SettleShardTableJobLeases
		// and scripted DDL/DML chunk counters so both chunk kinds progress without hitting gateFS.
		// Drain any in-flight apply goroutine before closing and reassigning n.jobs.
		synctest.Wait()
		if err := n.jobs.Close(); err != nil {
			t.Fatal(err)
		}
		var (
			settleCalls  atomic.Int32
			settleOwed   atomic.Int32
			chunkRuns    atomic.Int32
			remaining    atomic.Int32
			ddlChunkRuns atomic.Int32
			ddlRemaining atomic.Int32
			settleDone   atomic.Bool
		)
		remaining.Store(5)
		ddlRemaining.Store(5)
		dmlID, err := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x99})
		if err != nil {
			t.Fatal(err)
		}
		ddlID, err := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x98})
		if err != nil {
			t.Fatal(err)
		}
		ddlMetaVer := n.meta.catalogVersion()
		ddlSpec := jobfmt.DDLJobSpec{
			NamespaceID:    catalog.PublicID,
			TableID:        tblID,
			CatalogVersion: ids.CatalogVersion(ddlMetaVer),
		}
		ddlHeader := catalog.PendingDDLHeader{
			JobID:   ddlID,
			Stage:   catalog.StageWriteOnly,
			StopSeq: 1,
			Paused:  false,
		}
		cfg := jobRunnerConfig(n, lead)
		cfg.MetaLeading = func() bool { return false }
		cfg.SettleShardTableJobLeases = func(ctx context.Context, sid ids.ShardID) (bool, bool, error) {
			owed, paused, serr := coord.SettleShardTableJobLeases(ctx, sid)
			if sid == tenantSh.id {
				settleCalls.Add(1)
				if owed {
					settleOwed.Add(1)
				} else if serr == nil && !paused {
					settleDone.Store(true)
				}
			}
			return owed, paused, serr
		}
		cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
			if sid != tenantSh.id || remaining.Load() <= 0 {
				return nil, nil
			}
			return []queryprocessor.ActiveDMLTask{{TableID: tblID, JobID: dmlID, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}}, nil
		}
		cfg.ExecuteDMLChunk = func(context.Context, ids.ShardID, queryprocessor.ActiveDMLTask, int) (queryprocessor.DMLChunkOutcome, error) {
			chunkRuns.Add(1)
			left := remaining.Add(-1)
			return queryprocessor.DMLChunkAdvanced{Done: left == 0}, nil
		}
		cfg.ListShardCrossTenantDMLJobs = func(context.Context, ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) { return nil, nil }
		cfg.ListActiveMetaDDLJobs = func(context.Context) ([]queryprocessor.MetaDDLJob, error) {
			if ddlRemaining.Load() <= 0 {
				return nil, nil
			}
			return []queryprocessor.MetaDDLJob{{
				Record: jobfmt.JobRecord{
					ID:            ddlID,
					Statement:     "START JOB ALTER TABLE pc_t ADD INDEX (id)",
					Status:        jobfmt.StatusRunning{},
					ProcessedRows: 0,
					StartedAt:     0,
					StopSeq:       0,
					Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
					Spec:          ddlSpec,
				},
				Spec:               ddlSpec,
				MetaCatalogVersion: ddlMetaVer,
				TenantTypeID:       typeID,
				HasTenant:          opt.Some(true),
				Header:             opt.Some(ddlHeader),
			}}, nil
		}
		cfg.ListShardPendingDDL = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.PendingDDLTask, error) {
			if sid != tenantSh.id || ddlRemaining.Load() <= 0 {
				return nil, nil
			}
			return []queryprocessor.PendingDDLTask{{
				TableID:      tblID,
				TenantTypeID: typeID,
				JobID:        ddlID,
				Target:       queryprocessor.BackfillIndexTarget{IndexID: 1},
				Expected:     ddlHeader,
			}}, nil
		}
		cfg.ExecuteDDLChunk = func(context.Context, ids.ShardID, queryprocessor.PendingDDLTask, jobfmt.JobOwner, int, bool) (queryprocessor.ChunkOutcome, error) {
			ddlChunkRuns.Add(1)
			left := ddlRemaining.Add(-1)
			return queryprocessor.ChunkAdvanced{ProcessedRows: 1, Done: left == 0}, nil
		}
		cfg.SweepOrphanProgress = func(context.Context, ids.ShardID) (opt.Val[int], error) { return opt.Some(0), nil }
		cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
			return queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid}}, nil
		}
		cfg.IsBackgroundPaused = func(context.Context) (bool, error) { return false, nil }
		cfg.IsShardBackgroundPaused = func(context.Context, ids.ShardID) (bool, error) { return false, nil }
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if cerr := ex.Close(); cerr != nil {
				t.Errorf("close executor: %v", cerr)
			}
		})
		r := jobrunner.New(ex, []ids.ShardID{tenantSh.id}, func(err error) { t.Errorf("unexpected stop: %v", err) })
		n.jobs = r

		// Hold foreground Reconcile inside Meta's Sync commit on gateFS.
		metaLSNBeforeFG := n.meta.log.CommittedLSN()
		hit, release := gateFS.arm()
		defer release()
		fg := testworkers.Start(1, func(int) error {
			_, rerr := coord.ReconcileShardTableJobLeases(t.Context(), tenantSh.id)
			return rerr
		})
		<-hit

		// Start Runner while foreground Reconcile holds activePeers > 0, and
		// advance 2 virtual minutes under repeated WakeShard calls.
		r.Start(cfg)
		t.Cleanup(func() { _ = r.Close() })
		for range 12 {
			r.WakeShard(tenantSh.id, false)
			backgroundtest.RunFor(t, ex, clk, 10*time.Second)
		}
		if got := ddlChunkRuns.Load(); got != 5 {
			release()
			_ = fg.Wait()
			t.Fatalf("DDL chunks did not progress while foreground Reconcile held: %d, want 5", got)
		}
		if got := chunkRuns.Load(); got != 5 {
			release()
			_ = fg.Wait()
			t.Fatalf("DML chunks did not progress while foreground Reconcile held: %d, want 5", got)
		}
		// At the 100ms flat settlement retry interval across 120s (plus up to 12
		// explicit WakeShard calls), settleCalls stays near 1201 and never spins.
		const maxSettleCalls = 1213
		if got := settleCalls.Load(); got == 0 || got > maxSettleCalls || settleOwed.Load() != got || settleDone.Load() {
			release()
			_ = fg.Wait()
			t.Fatalf("expected coalesced Settle calls in (0, %d] with stillOwed=true: calls=%d owed=%d done=%t", maxSettleCalls, got, settleOwed.Load(), settleDone.Load())
		}
		if got := n.meta.log.CommittedLSN(); got != metaLSNBeforeFG {
			release()
			_ = fg.Wait()
			t.Fatalf("Meta LSN advanced while foreground Reconcile held gateFS: %d -> %d", metaLSNBeforeFG, got)
		}

		// Release foreground Reconcile; it settles the tracker and deletes 0x29,
		// then Runner's pending 100ms retry observes clean state and quiesces to Idle().
		release()
		if err := fg.Wait(); err != nil {
			t.Fatalf("foreground Reconcile: %v", err)
		}
		backgroundtest.RunFor(t, ex, clk, 200*time.Millisecond)
		if !settleDone.Load() {
			t.Fatal("Runner did not settle cleanly after foreground Reconcile released")
		}
		callsAtIdle := settleCalls.Load()
		backgroundtest.RunFor(t, ex, clk, 30*time.Second)
		if got := settleCalls.Load(); got != callsAtIdle {
			t.Fatalf("Runner failed to quiesce to Idle after settlement: %d -> %d", callsAtIdle, got)
		}
		if got := seedNodeStoredLease(t, n, tblID, tenantSh.id); got != 0 {
			t.Fatalf("orphan lease survived post-release settlement: %d", got)
		}
	})
}
