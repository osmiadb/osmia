package node

import (
	"context"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestLeaseElectionAndRestartWithoutStartJob(t *testing.T) {
	t.Run("restart_deletes_orphan_and_restores_paused_job_lease", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		h, _, codes := testHalter()
		clk := clock.NewVirtual(clock.Real{})
		n1, err := Open(manualExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clk, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		lead1, err := n1.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := lead1.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
			{SQL: "CREATE TABLE el_orphan (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
			{SQL: "CREATE TABLE el_paused (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := n1.syncer.SyncAllTo(t.Context(), n1.meta.catalogVersion()); err != nil {
			t.Fatal(err)
		}
		typeID := ids.TenantTypeID(seedNodeTableID(t, n1, "tk_string"))
		orphanTbl := seedNodeTableID(t, n1, "el_orphan")
		pausedTbl := seedNodeTableID(t, n1, "el_paused")
		shRef, err := n1.router.ShardForTenant(typeID, "t1")
		if err != nil {
			t.Fatal(err)
		}
		tenantShID := shRef.ID()
		tenantSh1 := n1.byID[tenantShID]
		coord1 := queryprocessor.NewJobCoordinator(lead1)

		// Pause the manual executor in memory only so persistent BackgroundPaused stays false for restart.
		pauseBackgroundTasks(n1.o.Executor)
		if _, err := coord1.AcquireTableJobLease(t.Context(), orphanTbl, tenantShID); err != nil {
			t.Fatal(err)
		}
		epPaused, err := coord1.AcquireTableJobLease(t.Context(), pausedTbl, tenantShID)
		if err != nil {
			t.Fatal(err)
		}
		if err := coord1.ReleaseTableJobLease(t.Context(), pausedTbl, tenantShID, epPaused); err != nil {
			t.Fatal(err)
		}
		tn := keyspace.ForTenant(typeID, "t1")
		jid, err := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xA1})
		if err != nil {
			t.Fatal(err)
		}
		activeKey, err := keyspace.ActiveDmlJobKey(tn, jid)
		if err != nil {
			t.Fatal(err)
		}
		activeVal, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "",
			Status:        jobfmt.StatusPaused{},
			ProcessedRows: 0,
			StartedAt:     10,
			StopSeq:       1,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec: jobfmt.DMLJobSpec{
				Scope: jobfmt.DMLSingleTenant{
					Tenant:                jobfmt.JobTenantRef{TypeID: typeID, ID: "t1", TypeName: opt.Some("tk_string")},
					Registration:          jobfmt.DMLRegistrationUnbound{},
					LeaseEpoch:            epPaused,
					CredentialTenantBound: false,
				},
				Statement:         jobfmt.DMLUpdate{},
				TargetNamespaceID: opt.None[ids.ObjectID](),
				TargetTableID:     pausedTbl,
				FrozenNow:         10,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		commitNodeShardPuts(t, n1, tenantSh1, logentry.TablePut{Key: activeKey, Value: activeVal})
		// Ensure PAUSED job's lease is absent and orphan lease exists before restart.
		if got := seedNodeStoredLease(t, n1, orphanTbl, tenantShID); got == 0 {
			t.Fatal("orphan lease missing before restart")
		}
		if got := seedNodeStoredLease(t, n1, pausedTbl, tenantShID); got != 0 {
			t.Fatalf("paused job lease unexpectedly present before restart: %d", got)
		}
		if err := n1.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}

		// Reopen on the same files with background enabled and zero START JOB requests.
		h2, _, codes2 := testHalter()
		clk2 := clock.NewVirtual(clock.Real{})
		n2, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clk2, Stop: h2.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := n2.Close(context.Background(), true); cerr != nil {
				t.Errorf("close n2: %v", cerr)
			}
			if len(*codes) != 0 || len(*codes2) != 0 {
				t.Errorf("unexpected exit codes: %v %v", *codes, *codes2)
			}
		}()
		if _, err := n2.Lead(t.Context()); err != nil {
			t.Fatal(err)
		}
		backgroundtest.RunFor(t, n2.o.Executor, clk2, 500*time.Millisecond)
		if got := seedNodeStoredLease(t, n2, orphanTbl, tenantShID); got != 0 {
			t.Fatalf("orphan lease survived restart: %d", got)
		}
		if got := seedNodeStoredLease(t, n2, pausedTbl, tenantShID); got != epPaused {
			t.Fatalf("PAUSED job lease after restart = %d, want %d", got, epPaused)
		}
	})

	t.Run("quiesce_keeps_orphan_until_resume_background", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		h, _, codes := testHalter()
		clk := clock.NewVirtual(clock.Real{})
		n1, err := Open(manualExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clk, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		lead1, err := n1.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := lead1.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
			{SQL: "CREATE TABLE el_q (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := n1.syncer.SyncAllTo(t.Context(), n1.meta.catalogVersion()); err != nil {
			t.Fatal(err)
		}
		typeID := ids.TenantTypeID(seedNodeTableID(t, n1, "tk_string"))
		tblID := seedNodeTableID(t, n1, "el_q")
		shRef, err := n1.router.ShardForTenant(typeID, "t1")
		if err != nil {
			t.Fatal(err)
		}
		tenantShID := shRef.ID()
		// Pause the manual executor in memory only so persistent BackgroundPaused stays false on disk.
		pauseBackgroundTasks(n1.o.Executor)
		if _, err := queryprocessor.NewJobCoordinator(lead1).AcquireTableJobLease(t.Context(), tblID, tenantShID); err != nil {
			t.Fatal(err)
		}
		if err := n1.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}

		// Reopen with --quiesce: orphan lease must remain until RESUME BACKGROUND.
		h2, _, codes2 := testHalter()
		clk2 := clock.NewVirtual(clock.Real{})
		n2, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clk2, Quiesce: true, Stop: h2.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := n2.Close(context.Background(), true); cerr != nil {
				t.Errorf("close n2: %v", cerr)
			}
			if len(*codes) != 0 || len(*codes2) != 0 {
				t.Errorf("unexpected exit codes: %v %v", *codes, *codes2)
			}
		}()
		lead2, err := n2.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		backgroundtest.RunFor(t, n2.o.Executor, clk2, time.Second)
		if got := seedNodeStoredLease(t, n2, tblID, tenantShID); got == 0 {
			t.Fatal("orphan lease was deleted while started with --quiesce")
		}
		if _, err := lead2.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		if err := n2.syncer.SyncAllTo(t.Context(), n2.meta.catalogVersion()); err != nil {
			t.Fatal(err)
		}
		backgroundtest.RunFor(t, n2.o.Executor, clk2, 500*time.Millisecond)
		if got := seedNodeStoredLease(t, n2, tblID, tenantShID); got != 0 {
			t.Fatalf("orphan lease survived RESUME BACKGROUND: %d", got)
		}
	})

	t.Run("sim_cluster_leadership_move_deletes_orphan_lease", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := newSimCluster(t, 2619, 3, 3)
			defer c.close()

			// Lead node 2 first so its initial WakeAll does not mask later election WakeShard.
			p2 := c.lead(2)
			c.mustDDL(p2,
				"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
				"CREATE TABLE sim_orphan (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)",
			)
			typeID := ids.TenantTypeID(seedNodeTableID(t, c.nodes[2].n, "tk_string"))
			tblID := seedNodeTableID(t, c.nodes[2].n, "sim_orphan")
			shRef, err := c.nodes[2].n.router.ShardForTenant(typeID, "t1")
			if err != nil {
				t.Fatal(err)
			}
			tenantShID := shRef.ID()

			// Move all groups (including Meta) to node 1.
			p1 := c.lead(1)
			ctx, cancel := c.within(time.Minute)
			defer cancel()
			if err := c.nodes[1].n.syncer.SyncAllTo(ctx, c.nodes[1].n.meta.catalogVersion()); err != nil {
				t.Fatal(err)
			}
			// Plant an orphan lease on Meta, ensure node 2 replicates it, then isolate
			// node 1 at a Data Shard append.
			if _, err := queryprocessor.NewJobCoordinator(p1).AcquireTableJobLease(ctx, tblID, tenantShID); err != nil {
				t.Fatal(err)
			}
			if got := seedNodeStoredLease(t, c.nodes[1].n, tblID, tenantShID); got == 0 {
				t.Fatal("orphan lease missing on node 1 before isolation")
			}
			c.caughtUp(2, 1)
			if got := seedNodeStoredLease(t, c.nodes[2].n, tblID, tenantShID); got == 0 {
				t.Fatal("orphan lease did not replicate to node 2 before isolation")
			}
			isolated := make(chan struct{})
			isolateFn := func() {
				c.sim.Isolate(1)
				close(isolated)
			}
			c.nodes[1].hooks[string(tenantShID)].beforeAppend.Store(&isolateFn)
			tn, err := tenant.Parse(typeID, "t1", "the tenant ID")
			if err != nil {
				t.Fatal(err)
			}
			wr := testworkers.Start(1, func(int) error {
				_, _ = p1.ExecuteTx(ctx, tn, []queryprocessor.Step{
					{SQL: "INSERT INTO sim_orphan (id) VALUES (1)"},
				}, nil, nil)
				return nil
			})
			<-isolated
			// Confirm orphan lease still exists on node 2 while node 1 is isolated.
			if got := seedNodeStoredLease(t, c.nodes[2].n, tblID, tenantShID); got == 0 {
				_ = wr.Wait()
				t.Fatal("orphan lease disappeared before leadership return")
			}

			// Return leadership (including Meta) to the already-running node 2.
			c.moveLeaders(2)
			if err := c.sim.WaitUntil(ctx, func() bool {
				return c.nodes[2].n.leadsAll()
			}); err != nil {
				_ = wr.Wait()
				t.Fatalf("node 2 did not resume leadership: %v", err)
			}
			// Verify node 2 deletes the orphan lease with zero START JOB requests.
			if err := c.sim.WaitUntil(ctx, func() bool {
				return seedNodeStoredLease(t, c.nodes[2].n, tblID, tenantShID) == 0
			}); err != nil {
				_ = wr.Wait()
				t.Fatalf("already-running node 2 did not delete orphan lease after leadership return: %v", err)
			}
			cancel()
			if err := wr.Wait(); err != nil {
				t.Fatal(err)
			}
		})
	})
}
