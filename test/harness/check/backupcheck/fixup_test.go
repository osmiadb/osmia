package backupcheck_test

import (
	"bytes"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/test/harness/archive"
	"github.com/osmiadb/osmia/test/harness/check/backupcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
)

func makeModelDMLJob(
	t *testing.T,
	idHex string,
	scope jobfmt.DMLScope,
	stmt jobfmt.DMLStatement,
	targetTableID ids.ObjectID,
	status jobfmt.JobStatus,
	processedRows uint64,
	startedAt ids.EpochMicros,
	stopSeq uint64,
) (jobfmt.JobRecord, []byte) {
	t.Helper()
	jid, err := ids.ParseJobID(idHex)
	if err != nil {
		t.Fatal(err)
	}
	rec := jobfmt.JobRecord{
		ID:            jid,
		Statement:     "",
		Status:        status,
		ProcessedRows: processedRows,
		StartedAt:     startedAt,
		StopSeq:       stopSeq,
		Owner: jobfmt.JobOwner{
			Origin:     jobfmt.OriginUser{},
			Roles:      nil,
			Credential: jobfmt.NoCredential{},
		},
		Spec: jobfmt.DMLJobSpec{
			Scope:             scope,
			Statement:         stmt,
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     targetTableID,
			FrozenNow:         startedAt,
		},
	}
	enc, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	return rec, enc
}

func encodeModelTableWithReservation(t *testing.T, tableID ids.ObjectID, pending []modelPendingIdx, res opt.Val[catalog.DMLSlotReservation]) []byte {
	t.Helper()
	raw := encodeModelPendingTable(t, tableID, pending)
	if !res.IsSome() {
		return raw
	}
	desc, err := catalog.DecodeDescriptor(tableID, raw)
	if err != nil {
		t.Fatal(err)
	}
	tbl := desc.(*catalog.Table).Clone()
	tbl.DMLReservation = res
	out, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func mustModelKey(t *testing.T, fn func() ([]byte, error)) []byte {
	t.Helper()
	k, err := fn()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func mustModelLease(t *testing.T, ep ids.LeaseEpoch) []byte {
	t.Helper()
	b, err := keyspace.EncodeTableJobLeaseEpoch(ep)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestCheckRestoreDMLJobsAndFalsifiability(t *testing.T) {
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000801")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000802")
	sm := makeMapWithTenants(2)
	tBase := backupfmt.UnixNanos(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tSafe := backupfmt.UnixNanos(time.Date(2026, 4, 1, 0, 1, 0, 0, time.UTC).UnixNano())
	metaCutTime := ids.EpochMicros(tBase / 1000)
	pausedAt := metaCutTime

	const (
		tblLiveA            = ids.ObjectID(40)
		tblLiveB            = ids.ObjectID(41)
		tblReserved         = ids.ObjectID(42)
		tblCrossKillPartner = ids.ObjectID(43)
		tblPendingDDL       = ids.ObjectID(44)
		tblCrossSelf        = ids.ObjectID(45)
		tblOrphanPartner    = ids.ObjectID(46)
		tblDropped          = ids.ObjectID(999)
	)
	tn1Ref := jobfmt.JobTenantRef{TypeID: 1, ID: "t1", TypeName: opt.None[string]()}
	tn2Ref := jobfmt.JobTenantRef{TypeID: 1, ID: "t2", TypeName: opt.None[string]()}
	tn1 := keyspace.ForTenant(1, "t1")
	tn2 := keyspace.ForTenant(1, "t2")
	noTn := keyspace.NoTenant()
	s1 := shardmap.DataShardID(1)
	s2 := shardmap.DataShardID(2)

	// orphanID holds a reservation on a partner of a doomed job, and has no job record.
	orphanID, err := ids.ParseJobID("019512ef-0000-7000-8000-00000000600f")
	if err != nil {
		t.Fatal(err)
	}
	orphanPartner := encodeModelTableWithReservation(t, tblOrphanPartner, nil, opt.Some(catalog.DMLSlotReservation{JobID: orphanID, StopSeq: 9, Paused: false}))

	ddlRun, rawDDLRun := makeModelDDLJob(t, "019512ef-0000-7000-8000-000000006001", tblPendingDDL, jobfmt.StatusRunning{}, 10, 1)
	crossFail, rawCrossFail := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006002", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblReserved, jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.TenantFenced, Message: "fenced"},
		FailedTenant: opt.Some(tn1Ref),
	}, 15, 20, 2)
	crossKill, rawCrossKill := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006003", jobfmt.DMLCrossTenant{}, jobfmt.DMLInsertSelect{Source: tblDropped, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblCrossKillPartner, jobfmt.StatusRunning{}, 25, 30, 3)
	crossSelf, rawCrossSelf := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006004", jobfmt.DMLCrossTenant{}, jobfmt.DMLInsertSelect{Source: tblCrossSelf, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblCrossSelf, jobfmt.StatusRunning{}, 35, 35, 1)
	crossKillOrphanPartner, rawCrossKillOrphanPartner := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006006", jobfmt.DMLCrossTenant{}, jobfmt.DMLInsertSelect{Source: tblDropped, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblOrphanPartner, jobfmt.StatusRunning{}, 45, 45, 1)

	gRunDDL, rawGRunDDL := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006101", jobfmt.DMLGlobal{LeaseEpoch: 6}, jobfmt.DMLUpdate{}, tblPendingDDL, jobfmt.StatusRunning{}, 4, 40, 0)
	t1FailDual, rawT1FailDual := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006201", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 7, CredentialTenantBound: false}, jobfmt.DMLInsertSelect{Source: tblLiveB, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblLiveA, jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.InvalidState, Message: "boom"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}, 5, 50, 1)
	t2KillRes, rawT2KillRes := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006202", jobfmt.DMLSingleTenant{Tenant: tn2Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 99, CredentialTenantBound: false}, jobfmt.DMLInsertSelect{Source: tblReserved, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblLiveA, jobfmt.StatusRunning{}, 6, 60, 2)
	t1RunCrossKillPartner, rawT1RunCrossKillPartner := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006203", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 11, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblCrossKillPartner, jobfmt.StatusRunning{}, 8, 65, 1)
	// Same tenant as t1FailDual (6201, epoch 7) with a higher job ID so epoch 7 is scanned before epoch 3.
	t1PausedLowEpoch, rawT1PausedLowEpoch := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006204", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 3, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLiveA, jobfmt.StatusPaused{}, 9, 68, 2)
	t1KillOrphanRes, rawT1KillOrphanRes := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006205", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 66, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblOrphanPartner, jobfmt.StatusRunning{}, 10, 69, 1)
	s2Paused, rawS2Paused := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006301", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 4, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLiveA, jobfmt.StatusPaused{}, 7, 70, 3)

	payload, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{RawSQL: "UPDATE t SET k1 = 1", Params: nil, ReferencedTableIDs: nil})
	if err != nil {
		t.Fatal(err)
	}
	cursor, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 2, ProcessedRows: 88, PrimaryKey: []byte{0x01}})
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: "UPDATE t SET k1 = 1"})
	if err != nil {
		t.Fatal(err)
	}

	baseMut := map[ids.ShardID][]logentry.Mutation{
		shardmap.MetaID: {
			logentry.TablePut{Key: keyspace.DescriptorKey(tblLiveA), Value: encodeModelTableWithReservation(t, tblLiveA, nil, opt.None[catalog.DMLSlotReservation]())},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblLiveB), Value: encodeModelTableWithReservation(t, tblLiveB, nil, opt.None[catalog.DMLSlotReservation]())},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblReserved), Value: encodeModelTableWithReservation(t, tblReserved, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossFail.ID, StopSeq: 2, Paused: false}))},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblCrossKillPartner), Value: encodeModelTableWithReservation(t, tblCrossKillPartner, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossKill.ID, StopSeq: 3, Paused: false}))},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblPendingDDL), Value: encodeModelTableWithReservation(t, tblPendingDDL, []modelPendingIdx{{jobID: ddlRun.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 1, paused: false}}, opt.None[catalog.DMLSlotReservation]())},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblCrossSelf), Value: encodeModelTableWithReservation(t, tblCrossSelf, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossSelf.ID, StopSeq: 1, Paused: false}))},
			logentry.TablePut{Key: keyspace.JobKey(ddlRun.ID), Value: rawDDLRun},
			logentry.TablePut{Key: keyspace.JobKey(crossFail.ID), Value: rawCrossFail},
			logentry.TablePut{Key: keyspace.JobKey(crossKill.ID), Value: rawCrossKill},
			logentry.TablePut{Key: keyspace.JobKey(crossSelf.ID), Value: rawCrossSelf},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblOrphanPartner), Value: orphanPartner},
			logentry.TablePut{Key: keyspace.JobKey(crossKillOrphanPartner.ID), Value: rawCrossKillOrphanPartner},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, crossKill.ID) }), Value: payload},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, crossKill.ID) }), Value: stmt},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLiveA, s1), Value: mustModelLease(t, 1)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblCrossKillPartner, s1), Value: mustModelLease(t, 11)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblReserved, s1), Value: mustModelLease(t, 99)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLiveA, s2), Value: mustModelLease(t, 4)},
		},
		shardmap.GlobalID: {
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, gRunDDL.ID) }), Value: rawGRunDDL},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, gRunDDL.ID) }), Value: payload},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, gRunDDL.ID) }), Value: stmt},
		},
		s1: {
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1FailDual.ID) }), Value: rawT1FailDual},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1FailDual.ID) }), Value: payload},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1FailDual.ID) }), Value: stmt},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2KillRes.ID) }), Value: rawT2KillRes},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn2, t2KillRes.ID) }), Value: payload},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn2, t2KillRes.ID) }), Value: cursor},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn2, t2KillRes.ID) }), Value: stmt},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1RunCrossKillPartner.ID) }), Value: rawT1RunCrossKillPartner},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1RunCrossKillPartner.ID) }), Value: payload},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1RunCrossKillPartner.ID) }), Value: stmt},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1PausedLowEpoch.ID) }), Value: rawT1PausedLowEpoch},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1PausedLowEpoch.ID) }), Value: payload},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1PausedLowEpoch.ID) }), Value: stmt},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillOrphanRes.ID) }), Value: rawT1KillOrphanRes},
		},
		s2: {
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, s2Paused.ID) }), Value: rawS2Paused},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, s2Paused.ID) }), Value: payload},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, s2Paused.ID) }), Value: stmt},
		},
	}
	objs := buildSynthArchiveWith(t, oldID, sm, baseMut, nil, nil, tBase, tSafe)

	pausedBytes := func(rec jobfmt.JobRecord) []byte {
		r := rec
		r.StopSeq++
		r.Status = jobfmt.StatusPaused{}
		b, eerr := jobfmt.EncodeJobRecord(r)
		if eerr != nil {
			t.Fatal(eerr)
		}
		return b
	}
	killedBytes := func(rec jobfmt.JobRecord, rows uint64) []byte {
		r := rec
		r.ProcessedRows = rows
		r.StopSeq++
		r.Status = jobfmt.StatusKilled{FinishedAt: metaCutTime}
		b, eerr := jobfmt.EncodeJobRecord(r)
		if eerr != nil {
			t.Fatal(eerr)
		}
		return b
	}

	validMetaMuts := func() []logentry.Mutation {
		return []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(ddlRun.ID), Value: pausedBytes(ddlRun)},
			logentry.TablePut{Key: keyspace.JobKey(crossFail.ID), Value: pausedBytes(crossFail)},
			logentry.TableDelete{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, crossKill.ID) })},
			logentry.TablePut{Key: keyspace.JobKey(crossKill.ID), Value: killedBytes(crossKill, crossKill.ProcessedRows)},
			logentry.TablePut{Key: keyspace.JobKey(crossSelf.ID), Value: pausedBytes(crossSelf)},
			logentry.TablePut{Key: keyspace.JobKey(crossKillOrphanPartner.ID), Value: killedBytes(crossKillOrphanPartner, crossKillOrphanPartner.ProcessedRows)},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblPendingDDL), Value: encodeModelTableWithReservation(t, tblPendingDDL, []modelPendingIdx{{jobID: ddlRun.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 2, paused: true}}, opt.None[catalog.DMLSlotReservation]())},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblReserved), Value: encodeModelTableWithReservation(t, tblReserved, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossFail.ID, StopSeq: 3, Paused: true}))},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblCrossKillPartner), Value: encodeModelTableWithReservation(t, tblCrossKillPartner, nil, opt.None[catalog.DMLSlotReservation]())},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblCrossSelf), Value: encodeModelTableWithReservation(t, tblCrossSelf, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossSelf.ID, StopSeq: 2, Paused: true}))},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLiveA, s1), Value: mustModelLease(t, 7)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLiveB, s1), Value: mustModelLease(t, 7)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblPendingDDL, shardmap.GlobalID), Value: mustModelLease(t, 6)},
			logentry.TableDelete{Key: keyspace.TableJobLeaseKey(tblReserved, s1)},
		}
	}
	validGlobalMuts := func() []logentry.Mutation {
		return []logentry.Mutation{
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, gRunDDL.ID) }), Value: pausedBytes(gRunDDL)},
		}
	}
	validS1Muts := func() []logentry.Mutation {
		return []logentry.Mutation{
			logentry.TableDelete{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2KillRes.ID) })},
			logentry.TableDelete{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn2, t2KillRes.ID) })},
			logentry.TableDelete{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn2, t2KillRes.ID) })},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn2, t2KillRes.ID) }), Value: killedBytes(t2KillRes, 88)},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1FailDual.ID) }), Value: pausedBytes(t1FailDual)},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1RunCrossKillPartner.ID) }), Value: pausedBytes(t1RunCrossKillPartner)},
			logentry.TableDelete{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillOrphanRes.ID) })},
			logentry.TablePut{Key: mustModelKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn1, t1KillOrphanRes.ID) }), Value: killedBytes(t1KillOrphanRes, t1KillOrphanRes.ProcessedRows)},
		}
	}

	buildRestoredFrom := func(t *testing.T, archiveObjs map[string][]byte, mode backupcheck.FixupMode, metaExtra, globalExtra, s1Extra []logentry.Mutation) (vfs.FS, string) {
		t.Helper()
		fsys := vfs.NewMem()
		dir := "/restored"
		destOpt, findings := archive.Read(archiveObjs)
		if len(findings) > 0 {
			t.Fatalf("archive findings: %v", findings)
		}
		dest, ok := destOpt.Get()
		if !ok {
			t.Fatal("archive unreadable")
		}
		snap, ok := dest.Latest().(archive.Snapshot)
		if !ok {
			t.Fatalf("archive Latest() = %T, want Snapshot", dest.Latest())
		}
		snapByShard := map[ids.ShardID]archive.ShardSnapshot{}
		for _, ss := range snap.Shards {
			snapByShard[ss.ShardID] = ss
		}
		shards := []ids.ShardID{shardmap.MetaID, shardmap.GlobalID, s1, s2}
		var seeds []commitlog.SeedShard
		for _, sid := range shards {
			sdir := filepath.Join(dir, "shards", string(sid))
			if err := vfs.MkdirAll(fsys, sdir); err != nil {
				t.Fatal(err)
			}
			for _, f := range snapByShard[sid].Files {
				full := filepath.Join(sdir, filepath.FromSlash(f.Meta.Path))
				if err := vfs.MkdirAll(fsys, filepath.Dir(full)); err != nil {
					t.Fatal(err)
				}
				fh, err := fsys.Create(full)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := fh.Write(f.Data); err != nil {
					t.Fatal(err)
				}
				if err := fh.Close(); err != nil {
					t.Fatal(err)
				}
			}
			m, err := statemachine.Open(fsys, sdir, statemachine.Options{
				CatalogOnly: sid == shardmap.MetaID,
				Tables:      kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
				Streams:     stream.Options{Timeline: stream.InspectMode{}},
			})
			if err != nil {
				t.Fatal(err)
			}
			var muts []logentry.Mutation
			var catVer logentry.LSN
			switch sid {
			case shardmap.MetaID:
				raw := testHistoryFromDBID(t, newID, 1).Bytes()
				rawKey := testStampKeyBytes(0x22)
				muts = append(muts,
					logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: raw[:]},
					logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: rawKey[:]},
				)
				switch md := mode.(type) {
				case backupcheck.ModeRestore:
					enc, err := catalog.EncodeControlState(catalog.ControlState{BackgroundPaused: true, BackgroundPausedAtMicros: opt.Some(md.PausedAt)})
					if err != nil {
						t.Fatal(err)
					}
					muts = append(muts, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: enc})
				case backupcheck.ModeClone:
					enc, err := catalog.EncodeControlState(catalog.ControlState{BackgroundPaused: true, BackgroundPausedAtMicros: opt.Some(md.PausedAt)})
					if err != nil {
						t.Fatal(err)
					}
					muts = append(muts,
						logentry.TablePut{Key: keyspace.ControlStateKey(), Value: enc},
						logentry.TableDeleteRange{Lower: catalog.TokenSpan().Start, Upper: catalog.TokenSpan().End},
						logentry.TableDeleteRange{Lower: catalog.IssuerSpan().Start, Upper: catalog.IssuerSpan().End},
						logentry.TableDeleteRange{Lower: catalog.TokenHashSpan().Start, Upper: catalog.TokenHashSpan().End},
					)
				}
				muts = append(muts, metaExtra...)
			case shardmap.GlobalID:
				catVer = m.CatalogVersion()
				if _, ok := mode.(backupcheck.ModeClone); ok {
					muts = append(muts,
						logentry.TableDeleteRange{Lower: catalog.TokenSpan().Start, Upper: catalog.TokenSpan().End},
						logentry.TableDeleteRange{Lower: catalog.IssuerSpan().Start, Upper: catalog.IssuerSpan().End},
						logentry.TableDeleteRange{Lower: catalog.TokenHashSpan().Start, Upper: catalog.TokenHashSpan().End},
					)
				}
				muts = append(muts, globalExtra...)
			case s1:
				catVer = m.CatalogVersion()
				if _, ok := mode.(backupcheck.ModeClone); ok {
					muts = append(muts,
						logentry.TableDeleteRange{Lower: catalog.TokenSpan().Start, Upper: catalog.TokenSpan().End},
						logentry.TableDeleteRange{Lower: catalog.IssuerSpan().Start, Upper: catalog.IssuerSpan().End},
						logentry.TableDeleteRange{Lower: catalog.TokenHashSpan().Start, Upper: catalog.TokenHashSpan().End},
					)
				}
				muts = append(muts, s1Extra...)
			case s2:
				catVer = m.CatalogVersion()
				if _, ok := mode.(backupcheck.ModeClone); ok {
					muts = append(muts,
						logentry.TableDeleteRange{Lower: catalog.TokenSpan().Start, Upper: catalog.TokenSpan().End},
						logentry.TableDeleteRange{Lower: catalog.IssuerSpan().Start, Upper: catalog.IssuerSpan().End},
						logentry.TableDeleteRange{Lower: catalog.TokenHashSpan().Start, Upper: catalog.TokenHashSpan().End},
					)
				}
			}
			if len(muts) > 0 {
				next := m.AppliedLSN() + 1
				last, _ := m.LeaderTime().Get()
				enc, err := logentry.EncodeEntry(logentry.Entry{LSN: next, LeaderTime: last.Next(), CatalogVersion: catVer, Mutations: muts})
				if err != nil {
					t.Fatal(err)
				}
				if err := m.Apply(next, enc); err != nil {
					t.Fatal(err)
				}
			}
			if err := m.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			seeds = append(seeds, commitlog.SeedShard{ShardID: sid, AppliedLSN: m.AppliedLSN()})
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if err := commitlog.Seed(fsys, filepath.Join(dir, "wal"), seeds); err != nil {
			t.Fatal(err)
		}
		return fsys, dir
	}
	buildRestored := func(t *testing.T, mode backupcheck.FixupMode, metaExtra, globalExtra, s1Extra []logentry.Mutation) (vfs.FS, string) {
		t.Helper()
		return buildRestoredFrom(t, objs, mode, metaExtra, globalExtra, s1Extra)
	}

	for _, tc := range []struct {
		name string
		mode backupcheck.FixupMode
	}{
		{"mode_restore", backupcheck.ModeRestore{PausedAt: pausedAt}},
		{"mode_clone", backupcheck.ModeClone{PausedAt: pausedAt}},
	} {
		t.Run("valid_"+tc.name, func(t *testing.T) {
			fsys, dir := buildRestored(t, tc.mode, validMetaMuts(), validGlobalMuts(), validS1Muts())
			f := checkcore.NewFindings(nil, nil)
			if err := backupcheck.CheckRestore(backupcheck.Input{
				ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: tc.mode, Findings: f,
			}); err != nil {
				t.Fatal(err)
			}
			if vs := f.Violations(); len(vs) != 0 {
				t.Fatalf("unexpected violations: %+v", vs)
			}
		})
	}

	// Falsifiability: each defect produces an OP-2 violation.
	without := func(ms []logentry.Mutation, drop []byte) []logentry.Mutation {
		return slices.DeleteFunc(slices.Clone(ms), func(m logentry.Mutation) bool {
			switch x := m.(type) {
			case logentry.TablePut:
				return bytes.Equal(x.Key, drop)
			case logentry.TableDelete:
				return bytes.Equal(x.Key, drop)
			default:
				return false
			}
		})
	}
	t2StmtKey := mustModelKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn2, t2KillRes.ID) })
	t2TermKey := mustModelKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn2, t2KillRes.ID) })
	t1ActiveKey := mustModelKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1FailDual.ID) })

	for _, tc := range []struct {
		name        string
		metaExtra   []logentry.Mutation
		globalExtra []logentry.Mutation
		s1Extra     []logentry.Mutation
		want        string
	}{
		{
			name:        "statement_subkey_deleted_on_kill",
			metaExtra:   validMetaMuts(),
			globalExtra: validGlobalMuts(),
			s1Extra:     append(validS1Muts(), logentry.TableDelete{Key: t2StmtKey}),
			want:        fmt.Sprintf("shard %q missing expected KV key %x", s1, t2StmtKey),
		},
		{
			name:        "failed_job_keeps_failure",
			metaExtra:   validMetaMuts(),
			globalExtra: validGlobalMuts(),
			s1Extra:     append(without(validS1Muts(), t1ActiveKey), logentry.TablePut{Key: t1ActiveKey, Value: rawT1FailDual}),
			want:        fmt.Sprintf("shard %q KV key %x value mismatch", s1, t1ActiveKey),
		},
		{
			name:        "killed_job_wrong_processed_rows",
			metaExtra:   validMetaMuts(),
			globalExtra: validGlobalMuts(),
			s1Extra:     append(without(validS1Muts(), t2TermKey), logentry.TablePut{Key: t2TermKey, Value: killedBytes(t2KillRes, 6)}),
			want:        fmt.Sprintf("shard %q KV key %x value mismatch", s1, t2TermKey),
		},
		{
			name:        "orphan_lease_not_deleted",
			metaExtra:   without(validMetaMuts(), keyspace.TableJobLeaseKey(tblReserved, s1)),
			globalExtra: validGlobalMuts(),
			s1Extra:     validS1Muts(),
			want:        fmt.Sprintf("shard %q has unexpected extra KV key %x", shardmap.MetaID, keyspace.TableJobLeaseKey(tblReserved, s1)),
		},
		{
			name:        "stale_lease_epoch_kept",
			metaExtra:   append(without(validMetaMuts(), keyspace.TableJobLeaseKey(tblLiveA, s1)), logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLiveA, s1), Value: mustModelLease(t, 99)}),
			globalExtra: validGlobalMuts(),
			s1Extra:     validS1Muts(),
			want:        fmt.Sprintf("shard %q KV key %x value mismatch", shardmap.MetaID, keyspace.TableJobLeaseKey(tblLiveA, s1)),
		},
		{
			name:        "missing_lease_not_inserted",
			metaExtra:   without(validMetaMuts(), keyspace.TableJobLeaseKey(tblLiveB, s1)),
			globalExtra: validGlobalMuts(),
			s1Extra:     validS1Muts(),
			want:        fmt.Sprintf("shard %q missing expected KV key %x", shardmap.MetaID, keyspace.TableJobLeaseKey(tblLiveB, s1)),
		},
		{
			name:        "cross_tenant_reservation_not_cleared",
			metaExtra:   without(validMetaMuts(), keyspace.DescriptorKey(tblCrossKillPartner)),
			globalExtra: validGlobalMuts(),
			s1Extra:     validS1Muts(),
			want:        fmt.Sprintf("shard %q KV key %x value mismatch", shardmap.MetaID, keyspace.DescriptorKey(tblCrossKillPartner)),
		},
		{
			name:        "cross_tenant_dml_reservation_not_paused",
			metaExtra:   without(validMetaMuts(), keyspace.DescriptorKey(tblReserved)),
			globalExtra: validGlobalMuts(),
			s1Extra:     validS1Muts(),
			want:        fmt.Sprintf("shard %q KV key %x value mismatch", shardmap.MetaID, keyspace.DescriptorKey(tblReserved)),
		},
	} {
		t.Run("falsify_"+tc.name, func(t *testing.T) {
			fsys, dir := buildRestored(t, backupcheck.ModeRestore{PausedAt: pausedAt}, tc.metaExtra, tc.globalExtra, tc.s1Extra)
			f := checkcore.NewFindings(nil, nil)
			if err := backupcheck.CheckRestore(backupcheck.Input{
				ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: pausedAt}, Findings: f,
			}); err != nil {
				t.Fatal(err)
			}
			if got := joinedViolations(f); !strings.Contains(got, tc.want) {
				t.Errorf("violations = %q, want %q", got, tc.want)
			}
		})
	}

	t.Run("meta_dml_stop_seq_exhausted", func(t *testing.T) {
		exhausted, rawExhausted := makeModelDMLJob(t, "019512ef-0000-7000-8000-000000006005", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblLiveA, jobfmt.StatusRunning{}, 0, 10, math.MaxUint64)
		exhaustedObjs := buildSynthArchiveWith(t, oldID, sm, map[ids.ShardID][]logentry.Mutation{
			shardmap.MetaID: {
				logentry.TablePut{Key: keyspace.DescriptorKey(tblLiveA), Value: encodeModelTableWithReservation(t, tblLiveA, nil, opt.Some(catalog.DMLSlotReservation{JobID: exhausted.ID, StopSeq: math.MaxUint64, Paused: false}))},
				logentry.TablePut{Key: keyspace.JobKey(exhausted.ID), Value: rawExhausted},
			},
		}, nil, nil, tBase, tSafe)
		fsys, dir := buildRestoredFrom(t, exhaustedObjs, backupcheck.ModeRestore{PausedAt: pausedAt}, nil, nil, nil)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: exhaustedObjs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: pausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(f); !strings.Contains(got, "stop_seq exhausted") {
			t.Fatalf("violations = %q, want substring %q", got, "stop_seq exhausted")
		}
	})
}
