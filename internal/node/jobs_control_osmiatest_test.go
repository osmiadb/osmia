//go:build osmiatest

package node

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TestKillJobRacesFinalizeDDLJobDeterministically stalls the Meta DDL stage
// driver at JobFinalizeHold immediately before FinalizeDDLJob, commits KILL
// JOB, releases the hold, and confirms FinalizeDDLJob observes KILLED without
// publishing the index.
func TestKillJobRacesFinalizeDDLJobDeterministically(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		n, p := openRefNode(t, dir, 0)
		defer func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
		testport.SetFault(testport.Disk, testport.JobFinalizeHold, true)
		t.Cleanup(func() { testport.SetFault(testport.Disk, testport.JobFinalizeHold, false) })

		mustRun(t, p, tenant.Key{}, "CREATE TABLE race_t (id INT64, k INT64, PRIMARY KEY (id))")
		mustRun(t, p, tenant.Key{}, "INSERT INTO race_t (id, k) VALUES (1, 10)")

		sj, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE race_t ADD INDEX (k)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatalf("StartJob: %v", err)
		}
		jid, err := ids.ParseJobID(sj.JobID)
		if err != nil {
			t.Fatal(err)
		}

		// Drive the background executor until the Meta DDL stage driver blocks
		// at JobFinalizeHold right before FinalizeDDLJob.
		quiet := make(chan struct{})
		go func() {
			defer close(quiet)
			n.o.Executor.RunUntilQuiet()
		}()
		synctest.Wait()
		if got := testport.Stalled(testport.Disk, testport.JobFinalizeHold); got != 1 {
			t.Fatalf("stalled at JobFinalizeHold = %d, want 1", got)
		}

		coord := queryprocessor.NewJobCoordinator(p)
		jobs, err := coord.ListActiveMetaDDLJobs(t.Context())
		if err != nil || len(jobs) != 1 {
			t.Fatalf("jobs = (%+v, %v), want 1", jobs, err)
		}
		tableID := jobs[0].Spec.TableID

		// KILL JOB wins the race against FinalizeDDLJob.
		res, err := p.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
		if err != nil || res.State != "KILLED" || !res.Changed {
			t.Fatalf("KILL JOB during JobFinalizeHold = (%+v, %v), want {KILLED true}", res, err)
		}

		// Release JobFinalizeHold; FinalizeDDLJob must observe KILLED and NOT publish the index.
		testport.SetFault(testport.Disk, testport.JobFinalizeHold, false)
		<-quiet

		if got := systemJobState(t, p, jid); got != "KILLED" {
			t.Fatalf("final job state = %s, want KILLED", got)
		}
		v, err := n.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		desc, found, err := catalog.Get(v.Get).Descriptor(tableID)
		if err != nil || !found {
			t.Fatalf("table descriptor = (%v, %v, %v), want found", desc, found, err)
		}
		tbl := desc.(*catalog.Table)
		if len(tbl.Indexes) != 0 || len(tbl.PendingDDL) != 0 {
			t.Fatalf("table after KILL won finalize race has indexes=%+v pending=%+v, want empty", tbl.Indexes, tbl.PendingDDL)
		}

		// Once finalized to SUCCEEDED, KILL JOB must fail with INVALID_STATE.
		sj2, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE race_t ADD INDEX (k)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatalf("second StartJob: %v", err)
		}
		n.o.Executor.RunUntilQuiet()
		_, err = p.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+sj2.JobID+"'", nil, internalcap.MintLoopbackJob())
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.InvalidState {
			t.Fatalf("KILL JOB after SUCCEEDED = %v, want %s", err, reasons.InvalidState.Reason())
		}
	})
}

// TestSharedTableAddIndexKillAddIndex verifies ADD INDEX -> KILL -> ADD INDEX
// on a SHARED table cleans up staged index state and publishes the second index.
func TestSharedTableAddIndexKillAddIndex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		n, p := openRefNode(t, dir, 0)
		defer func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
		mustRun(t, p, tenant.Key{}, "CREATE TABLE sh_cycle (id INT64, name STRING, PRIMARY KEY (id)) SHARED")
		mustRun(t, p, tenant.Key{}, "INSERT INTO sh_cycle (id, name) VALUES (1, 'alpha'), (2, 'beta')")

		// Pause background tasks while staging the first job through one chunk
		// and killing it so the runner cannot race the manual steps.
		resume := pauseBackgroundTasks(n.o.Executor)
		// First ADD INDEX: promote to WRITE_ONLY, run one chunk so index entries exist, then KILL JOB.
		coord := queryprocessor.NewJobCoordinator(p)
		sj1, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE sh_cycle ADD INDEX (name)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jid1, _ := ids.ParseJobID(sj1.JobID)
		jobs1, err := coord.ListActiveMetaDDLJobs(t.Context())
		if err != nil || len(jobs1) != 1 {
			t.Fatalf("jobs1 = (%+v, %v), want 1", jobs1, err)
		}
		promoted, err := coord.PromoteDDLJob(t.Context(), jid1, jobs1[0].Spec.TableID, catalog.StageDeleteOnly)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.syncer.SyncAllTo(t.Context(), promoted.CatalogVersion); err != nil {
			t.Fatal(err)
		}
		tasks1, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks1) != 1 {
			t.Fatalf("tasks1 = (%+v, %v), want 1", tasks1, err)
		}
		out1, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks1[0], jobs1[0].Record.Owner, 1, false)
		if adv, ok := out1.(queryprocessor.ChunkAdvanced); err != nil || !ok || adv.Done || adv.ProcessedRows != 1 {
			t.Fatalf("ExecuteDDLChunk = (%T %+v, %v), want ChunkAdvanced{ProcessedRows: 1, Done: false}", out1, out1, err)
		}
		readRowIDs := func(tableID ids.ObjectID) (map[int64]ids.RowID, bool) {
			t.Helper()
			mv, verr := n.meta.machine.Views().View()
			if verr != nil {
				t.Fatal(verr)
			}
			desc, found, derr := catalog.Get(mv.Get).Descriptor(tableID)
			_ = mv.Close()
			if derr != nil || !found {
				t.Fatalf("table descriptor = (%v, %v, %v), want found", desc, found, derr)
			}
			tbl := desc.(*catalog.Table)
			ct := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
			gv, verr := n.global.machine.Views().View()
			if verr != nil {
				t.Fatal(verr)
			}
			defer func() { _ = gv.Close() }()
			out := map[int64]ids.RowID{}
			sp := tablekey.TableRowGroupSpan(tableID)
			if serr := gv.Scan(sp.Start, sp.End, func(key, value []byte) error {
				st, rerr := ct.DecodeStored(key, value)
				if rerr != nil {
					return rerr
				}
				kv, rerr := st.Row(nil, codec.NewNeed(len(tbl.Columns)).Value(0).Build())
				if rerr != nil {
					return rerr
				}
				out[kv.Values()[0].AsInt64()] = kv.RowID()
				return nil
			}); serr != nil {
				t.Fatal(serr)
			}
			_, hasProg, perr := gv.Get(keyspace.JobProgressKey(0, 0, jid1))
			if perr != nil {
				t.Fatal(perr)
			}
			return out, hasProg
		}
		rowIDsBefore, hasProgBefore := readRowIDs(jobs1[0].Spec.TableID)
		if !hasProgBefore {
			t.Fatal("expected 0x27 progress key for jid1 after ExecuteDDLChunk")
		}
		if rowIDsBefore[1] == 0 {
			t.Fatalf("row 1 rowID after chunk 1 = %d, want > 0", rowIDsBefore[1])
		}
		killRes, err := p.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid1.String()+"'", nil, internalcap.MintLoopbackJob())
		if err != nil || killRes.State != "KILLED" || !killRes.Changed {
			t.Fatalf("KILL JOB 1 = (%+v, %v), want {KILLED true}", killRes, err)
		}

		// Second ADD INDEX on the same SHARED table completes cleanly with both rows indexed.
		sj2, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE sh_cycle ADD INDEX (name)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatalf("StartJob 2: %v", err)
		}
		jid2, _ := ids.ParseJobID(sj2.JobID)
		resume()
		n.o.Executor.RunUntilQuiet()

		if st2 := systemJobState(t, p, jid2); st2 != "SUCCEEDED" {
			t.Fatalf("second SHARED ADD INDEX state = %s, want SUCCEEDED", st2)
		}
		resAlpha, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "SELECT id FROM sh_cycle WHERE name = 'alpha'"}}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(resAlpha) != 1 || len(resAlpha[0].Rows) != 1 || resAlpha[0].Rows[0][0].AsInt64() != 1 {
			t.Fatalf("SELECT WHERE name = 'alpha' = %+v, want single row id=1", resAlpha)
		}
		res, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "SELECT id FROM sh_cycle WHERE name = 'beta'"}}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res) != 1 || len(res[0].Rows) != 1 || res[0].Rows[0][0].AsInt64() != 2 {
			t.Fatalf("SELECT WHERE name = 'beta' = %+v, want single row id=2", res)
		}
		rowIDsAfter, hasProgAfter := readRowIDs(jobs1[0].Spec.TableID)
		if rowIDsAfter[1] != rowIDsBefore[1] {
			t.Fatalf("row 1 rowID changed from %d to %d, want retained", rowIDsBefore[1], rowIDsAfter[1])
		}
		if rowIDsAfter[2] <= rowIDsAfter[1] {
			t.Fatalf("row 2 rowID = %d, want > row 1 rowID %d", rowIDsAfter[2], rowIDsAfter[1])
		}
		if hasProgAfter {
			t.Fatal("orphan 0x27 progress key for jid1 was not swept")
		}
	})
}

// systemJobState returns the state column of system.jobs for one job,
// finished or not.
func systemJobState(t *testing.T, p *queryprocessor.Processor, jid ids.JobID) string {
	t.Helper()
	var rows collectRows
	if err := p.Query(t.Context(), tenant.Key{}, "SELECT state FROM system.jobs WHERE id = '"+jid.String()+"'", nil, &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows.rows) != 1 {
		t.Fatalf("system.jobs rows of %s = %+v, want 1", jid, rows.rows)
	}
	return rows.rows[0][0].AsString()
}

// TestTenantFenceUnfencePurgeInvokeRealStopBarrier verifies that FENCE TENANT,
// UNFENCE TENANT FORCE, and PURGE TENANT FORCE invoke the production-wired
// nodeRouter.AwaitJobStopBarrier -> jobrunner.Runner.AwaitStopBarrier path.
func TestTenantFenceUnfencePurgeInvokeRealStopBarrier(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	n, p := openRefNode(t, dir, 0)
	defer func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	mustRun(t, p, tenant.Key{},
		"CREATE TENANT TYPE tk_s AS STRING",
		"CREATE TABLE td (tn tk_s, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
	)
	tn := tkTenant(t, p, "a")
	tid, _ := tn.Get()
	ktn := keyspace.ForTenant(tn.TypeID(), tid)
	sh, err := n.router.ShardForTenant(tn.TypeID(), tid)
	if err != nil {
		t.Fatal(err)
	}
	tProc, ok := sh.Processor()
	if !ok {
		t.Fatal("tenant shard processor unavailable")
	}
	raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{1}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	tok, err := fencetoken.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}

	before := testport.SceneCount(testport.JobStopBarrierAcked)
	if _, _, err := tProc.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tn,
		Steps:  []queryprocessor.Step{{SQL: "FENCE TENANT"}},
		Fence:  tok,
		Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("FENCE TENANT: %v", err)
	}
	if got := testport.SceneCount(testport.JobStopBarrierAcked) - before; got != 1 {
		t.Fatalf("FENCE TENANT barrier acks = %d, want 1", got)
	}

	// Seed a bound RUNNING 0x2a job so UNFENCE TENANT FORCE invokes StopOneJob on the real barrier.
	v, err := sh.Storage().View()
	if err != nil {
		t.Fatal(err)
	}
	target, found, err := catalog.Get(v.Get).Name(catalog.PublicID, "td")
	snapLSN := v.LSN()
	catVer := v.CatalogVersion()
	_ = v.Close()
	if err != nil || !found {
		t.Fatalf("Name public.td: found=%t err=%v", found, err)
	}
	jid, err := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x42})
	if err != nil {
		t.Fatal(err)
	}
	jobKey, err := keyspace.ActiveDmlJobKey(ktn, jid)
	if err != nil {
		t.Fatal(err)
	}
	jobVal, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jid,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     10,
		StopSeq:       1,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                jobfmt.JobTenantRef{TypeID: tn.TypeID(), ID: tid, TypeName: opt.None[string]()},
				Registration:          jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: tok.Sum()},
				LeaseEpoch:            1,
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     target.ID,
			FrozenNow:         10,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	shUnit := n.byID[sh.ID()]
	commitOn(t, shUnit, commitrequest.Request{
		Snapshot:           snapLSN,
		Writes:             []commitrequest.Range{commitrequest.Point(jobKey)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: jobKey, Value: jobVal}},
		BaseCatalogVersion: ids.CatalogVersion(catVer),
	})

	before = testport.SceneCount(testport.JobStopBarrierAcked)
	if _, _, err := tProc.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tn,
		Steps:  []queryprocessor.Step{{SQL: "UNFENCE TENANT FORCE"}},
		Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("UNFENCE TENANT FORCE: %v", err)
	}
	if got := testport.SceneCount(testport.JobStopBarrierAcked) - before; got != 1 {
		t.Fatalf("UNFENCE TENANT FORCE barrier acks = %d, want 1", got)
	}

	before = testport.SceneCount(testport.JobStopBarrierAcked)
	if _, _, err := tProc.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tn,
		Steps:  []queryprocessor.Step{{SQL: "PURGE TENANT FORCE"}},
		Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("PURGE TENANT FORCE: %v", err)
	}
	if got := testport.SceneCount(testport.JobStopBarrierAcked) - before; got != 1 {
		t.Fatalf("PURGE TENANT FORCE barrier acks = %d, want 1", got)
	}
}
