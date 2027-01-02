package backup

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func mustParseJobID(t *testing.T, s string) ids.JobID {
	t.Helper()
	id, err := ids.ParseJobID(s)
	if err != nil {
		t.Fatalf("ParseJobID(%q): %v", s, err)
	}
	return id
}

func makeTestDMLJobRecord(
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
	rec := jobfmt.JobRecord{
		ID:            mustParseJobID(t, idHex),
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
		t.Fatalf("EncodeJobRecord(%s): %v", idHex, err)
	}
	return rec, enc
}

func encodeTestTableWithReservation(t *testing.T, tableID ids.ObjectID, pending []pendingIdxSpec, res opt.Val[catalog.DMLSlotReservation]) []byte {
	t.Helper()
	raw := encodeTestPendingTableDesc(t, tableID, pending)
	if !res.IsSome() {
		return raw
	}
	desc, err := catalog.DecodeDescriptor(tableID, raw)
	if err != nil {
		t.Fatalf("DecodeDescriptor(%d): %v", tableID, err)
	}
	tbl := desc.(*catalog.Table).Clone()
	tbl.DMLReservation = res
	out, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatalf("EncodeDescriptor(%d): %v", tableID, err)
	}
	return out
}

func mustEncodePayload(t *testing.T, sql string) []byte {
	t.Helper()
	b, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL:             sql,
		Params:             []jobfmt.NamedParamValue{{Name: "p", ValueBytes: []byte{0x01, 0x02}}},
		ReferencedTableIDs: nil})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustEncodeCursor(t *testing.T, stopSeq, processedRows uint64) []byte {
	t.Helper()
	b, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{
		StopSeq:       stopSeq,
		ProcessedRows: processedRows,
		PrimaryKey:    []byte{0x01, 0x02, 0x03},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustEncodeStmt(t *testing.T, sql string) []byte {
	t.Helper()
	b, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: sql})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustEncodeLease(t *testing.T, ep ids.LeaseEpoch) []byte {
	t.Helper()
	b, err := keyspace.EncodeTableJobLeaseEpoch(ep)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustKey(t *testing.T, fn func() ([]byte, error)) []byte {
	t.Helper()
	k, err := fn()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func testHistoryFromDBID(t testing.TB, dbID ids.DatabaseID, num ids.HistoryNumber) ids.DatabaseHistory {
	t.Helper()
	b := dbID.Bytes()
	for i := range b {
		b[i] ^= 0xa5
	}
	if b == ([ids.HistoryIDSize]byte{}) {
		b[0] = 1
	}
	hid, err := ids.HistoryIDFromBytes(b[:])
	if err != nil {
		t.Fatal(err)
	}
	dh, err := ids.NewDatabaseHistory(dbID, num, hid)
	if err != nil {
		t.Fatal(err)
	}
	return dh
}

func stageFourShardDB(t *testing.T, oldID ids.DatabaseID, tBase time.Time, byShard map[ids.ShardID][]logentry.Mutation) (*vfs.Mem, []ids.ShardID) {
	t.Helper()
	mem := vfs.NewMem()
	sm := makeShardMap(2, 1)
	rawSM, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	allShards := []ids.ShardID{shardmap.MetaID, shardmap.GlobalID, shardmap.DataShardID(1), shardmap.DataShardID(2)}
	ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
	defer func() {
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	rawOld := testHistoryFromDBID(t, oldID, 1).Bytes()
	for _, sid := range allShards {
		isMeta := sid == shardmap.MetaID
		m, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(sid)), statemachine.Options{
			CatalogOnly: isMeta,
			Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
		})
		if err != nil {
			t.Fatal(err)
		}
		var muts []logentry.Mutation
		var catVer logentry.LSN
		if isMeta {
			sk, serr := stamp.GenerateSigningKey(rand.Reader, opt.None[stamp.SigningKey]())
			if serr != nil {
				t.Fatal(serr)
			}
			rawKey := sk.Bytes()
			muts = append(muts,
				logentry.TablePut{Key: keyspace.ShardMapKey(), Value: rawSM},
				logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawOld[:]},
				logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: rawKey[:]},
			)
		} else {
			catVer = 1
		}
		muts = append(muts, byShard[sid]...)
		if len(muts) > 0 {
			enc, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(tBase), CatalogVersion: catVer, Mutations: muts})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, enc); err != nil {
				t.Fatal(err)
			}
		}
		if err := m.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return mem, allShards
}

func TestApplyPreStartFixupTwoPassDMLAndLeases(t *testing.T) {
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000501")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000502")
	tBase := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	farFuture := fixupFixedClock{now: time.Date(2035, 6, 1, 0, 0, 0, 0, time.UTC)}
	pausedAt := ids.EpochMicrosOf(tBase.Add(time.Minute))

	const (
		tblLiveA            = ids.ObjectID(10)
		tblLiveB            = ids.ObjectID(11)
		tblLivePendingDDL   = ids.ObjectID(12)
		tblReserved         = ids.ObjectID(13)
		tblCrossFailLive    = ids.ObjectID(14)
		tblCrossKillPartner = ids.ObjectID(15)
		tblCrossPaused      = ids.ObjectID(16)
		tblCrossDone        = ids.ObjectID(17)
		nsOnlyID            = ids.ObjectID(18)
		tblCrossSelf        = ids.ObjectID(19)
		tblOrphanPartner    = ids.ObjectID(20)
		tblDropped          = ids.ObjectID(999)
	)
	tn1Ref := jobfmt.JobTenantRef{TypeID: 1, ID: "t1", TypeName: opt.None[string]()}
	tn2Ref := jobfmt.JobTenantRef{TypeID: 1, ID: "t2", TypeName: opt.None[string]()}
	tn1 := keyspace.ForTenant(1, "t1")
	tn2 := keyspace.ForTenant(1, "t2")
	noTn := keyspace.NoTenant()
	s1 := shardmap.DataShardID(1)
	s2 := shardmap.DataShardID(2)

	// Meta 0x06 jobs.
	// orphanID holds a reservation on a partner of a doomed job, and has no job record.
	orphanID := mustParseJobID(t, "019512ef-0000-7000-8000-00000000100f")
	ddlRun, rawDDLRun := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000001001", tblLivePendingDDL, jobfmt.StatusRunning{}, 100, 1)
	crossRun, rawCrossRun := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000001002", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblReserved, jobfmt.StatusRunning{}, 10, 110, 2)
	crossFail, rawCrossFail := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000001003", jobfmt.DMLCrossTenant{}, jobfmt.DMLDelete{}, tblCrossFailLive, jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.TenantFenced, Message: "fenced"},
		FailedTenant: opt.Some(tn1Ref),
	}, 20, 120, 3)
	crossKill, rawCrossKill := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000001004", jobfmt.DMLCrossTenant{}, jobfmt.DMLInsertSelect{Source: tblDropped, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblCrossKillPartner, jobfmt.StatusRunning{}, 30, 130, 4)
	crossPausedMiss, rawCrossPausedMiss := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000001005", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblDropped, jobfmt.StatusPaused{}, 40, 140, 5)
	crossPausedLive, rawCrossPausedLive := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000001006", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblCrossPaused, jobfmt.StatusPaused{}, 50, 150, math.MaxUint64)
	crossSucceeded, rawCrossSucceeded := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000001007", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblCrossDone, jobfmt.StatusSucceeded{FinishedAt: 160}, 60, 155, math.MaxUint64)
	crossKilled, rawCrossKilled := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000001008", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblCrossDone, jobfmt.StatusKilled{FinishedAt: 170}, 70, 165, math.MaxUint64)
	crossSelf, rawCrossSelf := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000001009", jobfmt.DMLCrossTenant{}, jobfmt.DMLInsertSelect{Source: tblCrossSelf, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblCrossSelf, jobfmt.StatusRunning{}, 80, 175, 1)
	crossKillOrphanPartner, rawCrossKillOrphanPartner := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000001010", jobfmt.DMLCrossTenant{}, jobfmt.DMLInsertSelect{Source: tblDropped, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblOrphanPartner, jobfmt.StatusRunning{}, 90, 185, 1)

	// Global 0x2a jobs.
	gRunDDLTable, rawGRunDDLTable := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000002001", jobfmt.DMLGlobal{LeaseEpoch: 6}, jobfmt.DMLUpdate{}, tblLivePendingDDL, jobfmt.StatusRunning{}, 11, 200, 0)
	gFailLive, rawGFailLive := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000002002", jobfmt.DMLGlobal{LeaseEpoch: 12}, jobfmt.DMLDelete{}, tblLiveA, jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.InvalidState, Message: "disk issue"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}, 22, 210, 2)
	gKillDropped, rawGKillDropped := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000002003", jobfmt.DMLGlobal{LeaseEpoch: 55}, jobfmt.DMLUpdate{}, tblDropped, jobfmt.StatusRunning{}, 33, 220, 1)
	gKillReserved, rawGKillReserved := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000002004", jobfmt.DMLGlobal{LeaseEpoch: 66}, jobfmt.DMLUpdate{}, tblReserved, jobfmt.StatusRunning{}, 44, 230, 3)

	// Tenant shard 1 0x2a jobs.
	t1RunLive, rawT1RunLive := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003001", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 5, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLiveA, jobfmt.StatusRunning{}, 5, 300, 0)
	t2PausedLive, rawT2PausedLive := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003002", jobfmt.DMLSingleTenant{Tenant: tn2Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 3, CredentialTenantBound: false}, jobfmt.DMLDelete{}, tblLiveA, jobfmt.StatusPaused{}, 6, 310, 4)
	t1FailDual, rawT1FailDual := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003003", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 7, CredentialTenantBound: false}, jobfmt.DMLInsertSelect{Source: tblLiveB, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblLiveA, jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.Error{}, Message: "revoked"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}, 7, 320, 1)
	t2KillSrcDropped, rawT2KillSrcDropped := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003004", jobfmt.DMLSingleTenant{Tenant: tn2Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 99, CredentialTenantBound: false}, jobfmt.DMLInsertSelect{Source: tblDropped, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblLiveA, jobfmt.StatusRunning{}, 8, 330, 2)
	t1KillSrcReserved, rawT1KillSrcReserved := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003005", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 88, CredentialTenantBound: false}, jobfmt.DMLInsertSelect{Source: tblReserved, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblLiveB, jobfmt.StatusRunning{}, 9, 340, 3)
	t1KillNonTable, rawT1KillNonTable := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003006", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 77, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, nsOnlyID, jobfmt.StatusRunning{}, 10, 350, 0)
	t2FailKillReserved, rawT2FailKillReserved := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003007", jobfmt.DMLSingleTenant{Tenant: tn2Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 44, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblReserved, jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.InvalidState, Message: "skew"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}, 11, 360, 5)
	t1RunCrossKillPartner, rawT1RunCrossKillPartner := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003008", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 11, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblCrossKillPartner, jobfmt.StatusRunning{}, 12, 370, 1)
	// Same tenant as t1FailDual (3003, epoch 7) with a higher job ID so epoch 7 is scanned before epoch 3.
	t1PausedLowEpoch, rawT1PausedLowEpoch := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003009", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 3, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLiveA, jobfmt.StatusPaused{}, 13, 380, 2)
	t1KillOrphanReserved, rawT1KillOrphanReserved := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003010", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 66, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblOrphanPartner, jobfmt.StatusRunning{}, 14, 390, 1)
	// Already-PAUSED at math.MaxUint64 must remain untouched while contributing its higher epoch to activeLeases.
	t2PausedMaxEpoch, rawT2PausedMaxEpoch := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003011", jobfmt.DMLSingleTenant{Tenant: tn2Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 19, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLiveA, jobfmt.StatusPaused{}, 15, 395, math.MaxUint64)
	// Record ProcessedRows (100) exceeds cursor ProcessedRows (40); kill must retain max (100).
	t1KillRecGtCursor, rawT1KillRecGtCursor := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000003012", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 55, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblDropped, jobfmt.StatusRunning{}, 100, 396, 1)

	// Tenant shard 2 0x2a job: PAUSED only, so FixupRestore writes zero entries to shard 2.
	s2PausedOnly, rawS2PausedOnly := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000004001", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 4, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLiveA, jobfmt.StatusPaused{}, 12, 400, math.MaxUint64)

	nsBytes, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: nsOnlyID})
	if err != nil {
		t.Fatal(err)
	}
	samplePayload := mustEncodePayload(t, "UPDATE t SET k1 = 1")
	sampleStmt := mustEncodeStmt(t, "UPDATE t SET k1 = $p")
	sampleCursorLow := mustEncodeCursor(t, 0, 1)
	sampleCursorGKill := mustEncodeCursor(t, 1, 90)
	sampleCursorT2Drop := mustEncodeCursor(t, 2, 150)
	sampleCursorT1Res := mustEncodeCursor(t, 3, 210)
	sampleCursorT2Fail := mustEncodeCursor(t, 5, 250)
	sampleCursorT1Lower := mustEncodeCursor(t, 1, 40)

	baseByShard := map[ids.ShardID][]logentry.Mutation{
		shardmap.MetaID: {
			logentry.TablePut{Key: keyspace.DescriptorKey(tblLiveA), Value: encodeTestTableWithReservation(t, tblLiveA, nil, opt.None[catalog.DMLSlotReservation]())},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblLiveB), Value: encodeTestTableWithReservation(t, tblLiveB, nil, opt.None[catalog.DMLSlotReservation]())},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblLivePendingDDL), Value: encodeTestTableWithReservation(t, tblLivePendingDDL, []pendingIdxSpec{{jobID: ddlRun.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 1, paused: false}}, opt.None[catalog.DMLSlotReservation]())},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblReserved), Value: encodeTestTableWithReservation(t, tblReserved, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossRun.ID, StopSeq: 2, Paused: false}))},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblCrossFailLive), Value: encodeTestTableWithReservation(t, tblCrossFailLive, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossFail.ID, StopSeq: 3, Paused: false}))},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblCrossKillPartner), Value: encodeTestTableWithReservation(t, tblCrossKillPartner, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossKill.ID, StopSeq: 4, Paused: false}))},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblCrossPaused), Value: encodeTestTableWithReservation(t, tblCrossPaused, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossPausedLive.ID, StopSeq: math.MaxUint64, Paused: true}))},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblCrossDone), Value: encodeTestTableWithReservation(t, tblCrossDone, nil, opt.None[catalog.DMLSlotReservation]())},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblCrossSelf), Value: encodeTestTableWithReservation(t, tblCrossSelf, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossSelf.ID, StopSeq: 1, Paused: false}))},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblOrphanPartner), Value: encodeTestTableWithReservation(t, tblOrphanPartner, nil, opt.Some(catalog.DMLSlotReservation{JobID: orphanID, StopSeq: 9, Paused: false}))},
			logentry.TablePut{Key: keyspace.DescriptorKey(nsOnlyID), Value: nsBytes},
			logentry.TablePut{Key: keyspace.JobKey(ddlRun.ID), Value: rawDDLRun},
			logentry.TablePut{Key: keyspace.JobKey(crossRun.ID), Value: rawCrossRun},
			logentry.TablePut{Key: keyspace.JobKey(crossFail.ID), Value: rawCrossFail},
			logentry.TablePut{Key: keyspace.JobKey(crossKill.ID), Value: rawCrossKill},
			logentry.TablePut{Key: keyspace.JobKey(crossPausedMiss.ID), Value: rawCrossPausedMiss},
			logentry.TablePut{Key: keyspace.JobKey(crossPausedLive.ID), Value: rawCrossPausedLive},
			logentry.TablePut{Key: keyspace.JobKey(crossSucceeded.ID), Value: rawCrossSucceeded},
			logentry.TablePut{Key: keyspace.JobKey(crossKilled.ID), Value: rawCrossKilled},
			logentry.TablePut{Key: keyspace.JobKey(crossSelf.ID), Value: rawCrossSelf},
			logentry.TablePut{Key: keyspace.JobKey(crossKillOrphanPartner.ID), Value: rawCrossKillOrphanPartner},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, crossKill.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, crossKill.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, crossPausedMiss.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, crossPausedMiss.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, crossRun.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, crossRun.ID) }), Value: sampleStmt},
			// Initial 0x29 leases covering keep, update, delete, and insert.
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLiveA, s1), Value: mustEncodeLease(t, 1)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLivePendingDDL, shardmap.GlobalID), Value: mustEncodeLease(t, 6)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblCrossKillPartner, s1), Value: mustEncodeLease(t, 11)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblReserved, s1), Value: mustEncodeLease(t, 44)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblDropped, s1), Value: mustEncodeLease(t, 99)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLiveA, s2), Value: mustEncodeLease(t, 4)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLivePendingDDL, s2), Value: mustEncodeLease(t, 10)},
		},
		shardmap.GlobalID: {
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, gRunDDLTable.ID) }), Value: rawGRunDDLTable},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, gRunDDLTable.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(noTn, gRunDDLTable.ID) }), Value: sampleCursorLow},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, gRunDDLTable.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, gFailLive.ID) }), Value: rawGFailLive},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, gFailLive.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, gFailLive.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, gKillDropped.ID) }), Value: rawGKillDropped},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, gKillDropped.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(noTn, gKillDropped.ID) }), Value: sampleCursorGKill},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, gKillDropped.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, gKillReserved.ID) }), Value: rawGKillReserved},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, gKillReserved.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, gKillReserved.ID) }), Value: sampleStmt},
		},
		s1: {
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1RunLive.ID) }), Value: rawT1RunLive},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1RunLive.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn1, t1RunLive.ID) }), Value: sampleCursorLow},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1RunLive.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2PausedLive.ID) }), Value: rawT2PausedLive},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn2, t2PausedLive.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn2, t2PausedLive.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1FailDual.ID) }), Value: rawT1FailDual},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1FailDual.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1FailDual.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2KillSrcDropped.ID) }), Value: rawT2KillSrcDropped},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn2, t2KillSrcDropped.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn2, t2KillSrcDropped.ID) }), Value: sampleCursorT2Drop},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn2, t2KillSrcDropped.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillSrcReserved.ID) }), Value: rawT1KillSrcReserved},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1KillSrcReserved.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn1, t1KillSrcReserved.ID) }), Value: sampleCursorT1Res},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1KillSrcReserved.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillNonTable.ID) }), Value: rawT1KillNonTable},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1KillNonTable.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1KillNonTable.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2FailKillReserved.ID) }), Value: rawT2FailKillReserved},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn2, t2FailKillReserved.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn2, t2FailKillReserved.ID) }), Value: sampleCursorT2Fail},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn2, t2FailKillReserved.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1RunCrossKillPartner.ID) }), Value: rawT1RunCrossKillPartner},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1RunCrossKillPartner.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1RunCrossKillPartner.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1PausedLowEpoch.ID) }), Value: rawT1PausedLowEpoch},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1PausedLowEpoch.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1PausedLowEpoch.ID) }), Value: sampleStmt},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillOrphanReserved.ID) }), Value: rawT1KillOrphanReserved},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2PausedMaxEpoch.ID) }), Value: rawT2PausedMaxEpoch},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillRecGtCursor.ID) }), Value: rawT1KillRecGtCursor},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn1, t1KillRecGtCursor.ID) }), Value: sampleCursorT1Lower},
		},
		s2: {
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, s2PausedOnly.ID) }), Value: rawS2PausedOnly},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, s2PausedOnly.ID) }), Value: samplePayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, s2PausedOnly.ID) }), Value: sampleStmt},
		},
	}

	modes := []struct {
		name    string
		mode    FixupMode
		wantS2L logentry.LSN
	}{
		{name: "restore", mode: FixupRestore{PausedAt: pausedAt}, wantS2L: 1},
		{name: "clone", mode: FixupClone{PausedAt: pausedAt}, wantS2L: 2},
	}
	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			mem, allShards := stageFourShardDB(t, oldID, tBase, baseByShard)
			srcKey := readMetaSigningKeyBytes(t, mem, "/stage/shards/meta")
			// Pass shards out of order to confirm seedLSNs preserves canonical order.
			unsorted := []ids.ShardID{s2, s1, shardmap.GlobalID, shardmap.MetaID}
			newHistory := testHistoryFromDBID(t, newID, 1)
			seeds, err := ApplyPreStartFixup(mem, "/stage", unsorted, newHistory, tc.mode, farFuture)
			if err != nil {
				t.Fatalf("ApplyPreStartFixup: %v", err)
			}
			wantOrder := []ids.ShardID{shardmap.MetaID, shardmap.GlobalID, s1, s2}
			wantLSN := map[ids.ShardID]logentry.LSN{
				shardmap.MetaID:   2,
				shardmap.GlobalID: 2,
				s1:                2,
				s2:                tc.wantS2L,
			}
			if len(seeds) != len(wantOrder) {
				t.Fatalf("len(seeds) = %d, want %d", len(seeds), len(wantOrder))
			}
			for i, sid := range wantOrder {
				if seeds[i].ShardID != sid || seeds[i].AppliedLSN != wantLSN[sid] {
					t.Fatalf("seeds[%d] = %+v, want {%q, %d}", i, seeds[i], sid, wantLSN[sid])
				}
			}
			cl, err := commitlog.Open(mem, "/stage/wal", commitlog.Options{Clock: clock.Real{}, Gate: gate.New(gate.Config{})})
			if err != nil {
				t.Fatal(err)
			}
			for _, sid := range allShards {
				sl, err := cl.Shard(sid)
				if err != nil {
					t.Fatal(err)
				}
				if got := sl.CommittedLSN(); got != wantLSN[sid] {
					t.Errorf("WAL shard %q CommittedLSN = %d, want %d", sid, got, wantLSN[sid])
				}
				if err := sl.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := cl.Close(); err != nil {
				t.Fatal(err)
			}

			ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
			defer func() {
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			openView := func(sid ids.ShardID) (*statemachine.Machine, *statemachine.View) {
				m, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(sid)), statemachine.Options{
					CatalogOnly: sid == shardmap.MetaID,
					Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
				})
				if err != nil {
					t.Fatal(err)
				}
				if m.AppliedLSN() != wantLSN[sid] {
					t.Fatalf("shard %q AppliedLSN = %d, want %d", sid, m.AppliedLSN(), wantLSN[sid])
				}
				v, err := m.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				return m, v
			}
			metaCheckM, metaCheckV := openView(shardmap.MetaID)
			rawMetaDB, foundDB, dbErr := metaCheckV.Get(keyspace.DatabaseIdKey())
			wantMetaDB := newHistory.Bytes()
			if dbErr != nil || !foundDB || !bytes.Equal(rawMetaDB, wantMetaDB[:]) {
				t.Fatalf("meta database_id = (%x, %v, %v), want %x", rawMetaDB, foundDB, dbErr, wantMetaDB)
			}
			rawMetaKey, foundKey, keyErr := metaCheckV.Get(keyspace.StampSigningKeyKey())
			if keyErr != nil || !foundKey {
				t.Fatalf("meta stamp_signing_key missing (found=%v err=%v)", foundKey, keyErr)
			}
			if _, derr := stamp.DecodeSigningKey(rawMetaKey); derr != nil {
				t.Fatalf("meta stamp_signing_key invalid: %v", derr)
			}
			if bytes.Equal(rawMetaKey, srcKey[:]) {
				t.Fatal("ApplyPreStartFixup did not rotate meta stamp_signing_key")
			}
			if err := errorsJoinClose(metaCheckV, metaCheckM); err != nil {
				t.Fatal(err)
			}

			assertKeyBytes := func(v *statemachine.View, label string, key, want []byte) {
				got, found, gerr := v.Get(key)
				if gerr != nil || !found || !bytes.Equal(got, want) {
					t.Errorf("%s: found=%v err=%v bytesMatch=%v", label, found, gerr, bytes.Equal(got, want))
				}
			}
			assertAbsent := func(v *statemachine.View, label string, key []byte) {
				_, found, gerr := v.Get(key)
				if gerr != nil || found {
					t.Errorf("%s: expected absent, found=%v err=%v", label, found, gerr)
				}
			}
			pausedEncoded := func(rec jobfmt.JobRecord) []byte {
				r := rec
				r.StopSeq++
				r.Status = jobfmt.StatusPaused{}
				b, eerr := jobfmt.EncodeJobRecord(r)
				if eerr != nil {
					t.Fatal(eerr)
				}
				return b
			}
			killedEncoded := func(rec jobfmt.JobRecord, rows uint64) []byte {
				r := rec
				r.ProcessedRows = rows
				r.StopSeq++
				r.Status = jobfmt.StatusKilled{FinishedAt: ids.EpochMicrosOf(farFuture.WallNow().Time())}
				b, eerr := jobfmt.EncodeJobRecord(r)
				if eerr != nil {
					t.Fatal(eerr)
				}
				return b
			}

			// Verify Meta.
			mm, mv := openView(shardmap.MetaID)
			assertKeyBytes(mv, "meta_ddl_paused", keyspace.JobKey(ddlRun.ID), pausedEncoded(ddlRun))
			assertKeyBytes(mv, "meta_cross_run_paused", keyspace.JobKey(crossRun.ID), pausedEncoded(crossRun))
			assertKeyBytes(mv, "meta_cross_fail_paused", keyspace.JobKey(crossFail.ID), pausedEncoded(crossFail))
			assertKeyBytes(mv, "meta_cross_kill", keyspace.JobKey(crossKill.ID), killedEncoded(crossKill, crossKill.ProcessedRows))
			assertAbsent(mv, "meta_cross_kill_payload", mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, crossKill.ID) }))
			assertKeyBytes(mv, "meta_cross_kill_stmt", mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, crossKill.ID) }), sampleStmt)
			assertKeyBytes(mv, "meta_cross_paused_miss_killed", keyspace.JobKey(crossPausedMiss.ID), killedEncoded(crossPausedMiss, crossPausedMiss.ProcessedRows))
			assertAbsent(mv, "meta_cross_paused_miss_payload", mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, crossPausedMiss.ID) }))
			assertKeyBytes(mv, "meta_cross_paused_miss_stmt", mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, crossPausedMiss.ID) }), sampleStmt)
			assertKeyBytes(mv, "meta_cross_run_payload_kept", mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, crossRun.ID) }), samplePayload)
			assertKeyBytes(mv, "meta_cross_paused_live", keyspace.JobKey(crossPausedLive.ID), rawCrossPausedLive)
			assertKeyBytes(mv, "meta_cross_succeeded", keyspace.JobKey(crossSucceeded.ID), rawCrossSucceeded)
			assertKeyBytes(mv, "meta_cross_killed", keyspace.JobKey(crossKilled.ID), rawCrossKilled)
			assertKeyBytes(mv, "meta_cross_self_paused", keyspace.JobKey(crossSelf.ID), pausedEncoded(crossSelf))
			assertKeyBytes(mv, "meta_cross_kill_orphan_partner", keyspace.JobKey(crossKillOrphanPartner.ID), killedEncoded(crossKillOrphanPartner, crossKillOrphanPartner.ProcessedRows))

			checkReservation := func(tid ids.ObjectID, want opt.Val[catalog.DMLSlotReservation]) {
				desc, found, derr := catalog.Get(mv.Get).Descriptor(tid)
				if derr != nil || !found {
					t.Fatalf("descriptor %d missing: found=%v err=%v", tid, found, derr)
				}
				if got := desc.(*catalog.Table).DMLReservation; got != want {
					t.Errorf("table %d DMLReservation = %+v, want %+v", tid, got, want)
				}
			}
			checkReservation(tblReserved, opt.Some(catalog.DMLSlotReservation{JobID: crossRun.ID, StopSeq: 3, Paused: true}))
			checkReservation(tblCrossFailLive, opt.Some(catalog.DMLSlotReservation{JobID: crossFail.ID, StopSeq: 4, Paused: true}))
			checkReservation(tblCrossKillPartner, opt.None[catalog.DMLSlotReservation]())
			checkReservation(tblCrossPaused, opt.Some(catalog.DMLSlotReservation{JobID: crossPausedLive.ID, StopSeq: math.MaxUint64, Paused: true}))
			checkReservation(tblCrossSelf, opt.Some(catalog.DMLSlotReservation{JobID: crossSelf.ID, StopSeq: 2, Paused: true}))
			checkReservation(tblOrphanPartner, opt.Some(catalog.DMLSlotReservation{JobID: orphanID, StopSeq: 9, Paused: false}))

			// Exact 0x29 table_job_lease set.
			wantLeases := map[string]ids.LeaseEpoch{
				string(keyspace.TableJobLeaseKey(tblLivePendingDDL, shardmap.GlobalID)): 6,
				string(keyspace.TableJobLeaseKey(tblLiveA, shardmap.GlobalID)):          12,
				string(keyspace.TableJobLeaseKey(tblLiveA, s1)):                         19,
				string(keyspace.TableJobLeaseKey(tblLiveB, s1)):                         7,
				string(keyspace.TableJobLeaseKey(tblCrossKillPartner, s1)):              11,
				string(keyspace.TableJobLeaseKey(tblLiveA, s2)):                         4,
			}
			gotLeases := make(map[string]ids.LeaseEpoch)
			if err := mv.Scan(keys.TableJobLease.Tag(), keys.TableJobLease.End(), func(key, value []byte) error {
				ep, derr := keyspace.DecodeTableJobLeaseEpoch(value)
				if derr != nil {
					return derr
				}
				gotLeases[string(key)] = ep
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if len(gotLeases) != len(wantLeases) {
				t.Fatalf("got %d leases, want %d: got=%v want=%v", len(gotLeases), len(wantLeases), gotLeases, wantLeases)
			}
			for k, wantEp := range wantLeases {
				if gotEp, ok := gotLeases[k]; !ok || gotEp != wantEp {
					t.Errorf("lease %x = (%d, %v), want (%d, true)", []byte(k), gotEp, ok, wantEp)
				}
			}
			if err := errorsJoinClose(mv, mm); err != nil {
				t.Fatal(err)
			}

			// Verify Global.
			gm, gv := openView(shardmap.GlobalID)
			assertKeyBytes(gv, "global_ddl_table_dml_paused", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, gRunDDLTable.ID) }), pausedEncoded(gRunDDLTable))
			assertKeyBytes(gv, "global_ddl_table_dml_payload_kept", mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, gRunDDLTable.ID) }), samplePayload)
			assertKeyBytes(gv, "global_ddl_table_dml_cursor_kept", mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(noTn, gRunDDLTable.ID) }), sampleCursorLow)
			assertKeyBytes(gv, "global_fail_paused", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, gFailLive.ID) }), pausedEncoded(gFailLive))
			assertAbsent(gv, "global_kill_dropped_0x2a", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, gKillDropped.ID) }))
			assertAbsent(gv, "global_kill_dropped_payload", mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, gKillDropped.ID) }))
			assertAbsent(gv, "global_kill_dropped_cursor", mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(noTn, gKillDropped.ID) }))
			assertKeyBytes(gv, "global_kill_dropped_stmt", mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, gKillDropped.ID) }), sampleStmt)
			assertKeyBytes(gv, "global_kill_dropped_summary", keyspace.JobKey(gKillDropped.ID), killedEncoded(gKillDropped, 90))
			assertAbsent(gv, "global_kill_reserved_0x2a", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, gKillReserved.ID) }))
			assertAbsent(gv, "global_kill_reserved_payload", mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, gKillReserved.ID) }))
			assertKeyBytes(gv, "global_kill_reserved_stmt", mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(noTn, gKillReserved.ID) }), sampleStmt)
			assertKeyBytes(gv, "global_kill_reserved_summary", keyspace.JobKey(gKillReserved.ID), killedEncoded(gKillReserved, gKillReserved.ProcessedRows))
			if err := errorsJoinClose(gv, gm); err != nil {
				t.Fatal(err)
			}

			// Verify Tenant Shard 1.
			m1, v1 := openView(s1)
			assertKeyBytes(v1, "s1_t1_run_paused", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1RunLive.ID) }), pausedEncoded(t1RunLive))
			assertKeyBytes(v1, "s1_t2_paused_untouched", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2PausedLive.ID) }), rawT2PausedLive)
			assertKeyBytes(v1, "s1_t1_fail_dual_paused", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1FailDual.ID) }), pausedEncoded(t1FailDual))
			assertAbsent(v1, "s1_t2_src_dropped_0x2a", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2KillSrcDropped.ID) }))
			assertAbsent(v1, "s1_t2_src_dropped_payload", mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn2, t2KillSrcDropped.ID) }))
			assertAbsent(v1, "s1_t2_src_dropped_cursor", mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn2, t2KillSrcDropped.ID) }))
			assertKeyBytes(v1, "s1_t2_src_dropped_stmt", mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn2, t2KillSrcDropped.ID) }), sampleStmt)
			assertKeyBytes(v1, "s1_t2_src_dropped_summary", mustKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn2, t2KillSrcDropped.ID) }), killedEncoded(t2KillSrcDropped, 150))
			assertAbsent(v1, "s1_t1_src_reserved_0x2a", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillSrcReserved.ID) }))
			assertAbsent(v1, "s1_t1_src_reserved_payload", mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1KillSrcReserved.ID) }))
			assertAbsent(v1, "s1_t1_src_reserved_cursor", mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn1, t1KillSrcReserved.ID) }))
			assertKeyBytes(v1, "s1_t1_src_reserved_stmt", mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1KillSrcReserved.ID) }), sampleStmt)
			assertKeyBytes(v1, "s1_t1_src_reserved_summary", mustKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn1, t1KillSrcReserved.ID) }), killedEncoded(t1KillSrcReserved, 210))
			assertAbsent(v1, "s1_t1_nontable_0x2a", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillNonTable.ID) }))
			assertKeyBytes(v1, "s1_t1_nontable_summary", mustKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn1, t1KillNonTable.ID) }), killedEncoded(t1KillNonTable, t1KillNonTable.ProcessedRows))
			assertAbsent(v1, "s1_t2_fail_reserved_0x2a", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2FailKillReserved.ID) }))
			assertAbsent(v1, "s1_t2_fail_reserved_payload", mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn2, t2FailKillReserved.ID) }))
			assertAbsent(v1, "s1_t2_fail_reserved_cursor", mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn2, t2FailKillReserved.ID) }))
			assertKeyBytes(v1, "s1_t2_fail_reserved_stmt", mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn2, t2FailKillReserved.ID) }), sampleStmt)
			assertKeyBytes(v1, "s1_t2_fail_reserved_summary", mustKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn2, t2FailKillReserved.ID) }), killedEncoded(t2FailKillReserved, 250))
			assertKeyBytes(v1, "s1_t1_cross_kill_partner_paused", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1RunCrossKillPartner.ID) }), pausedEncoded(t1RunCrossKillPartner))
			assertKeyBytes(v1, "s1_t1_paused_low_epoch_untouched", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1PausedLowEpoch.ID) }), rawT1PausedLowEpoch)
			assertAbsent(v1, "s1_t1_orphan_reserved_0x2a", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillOrphanReserved.ID) }))
			assertKeyBytes(v1, "s1_t1_orphan_reserved_summary", mustKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn1, t1KillOrphanReserved.ID) }), killedEncoded(t1KillOrphanReserved, t1KillOrphanReserved.ProcessedRows))
			assertKeyBytes(v1, "s1_t2_paused_max_epoch_untouched", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2PausedMaxEpoch.ID) }), rawT2PausedMaxEpoch)
			assertAbsent(v1, "s1_t1_kill_rec_gt_cursor_0x2a", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillRecGtCursor.ID) }))
			assertAbsent(v1, "s1_t1_kill_rec_gt_cursor_cursor", mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn1, t1KillRecGtCursor.ID) }))
			assertKeyBytes(v1, "s1_t1_kill_rec_gt_cursor_summary", mustKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn1, t1KillRecGtCursor.ID) }), killedEncoded(t1KillRecGtCursor, 100))
			if err := errorsJoinClose(v1, m1); err != nil {
				t.Fatal(err)
			}

			// Verify Tenant Shard 2.
			m2, v2 := openView(s2)
			assertKeyBytes(v2, "s2_paused_untouched", mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, s2PausedOnly.ID) }), rawS2PausedOnly)
			if err := errorsJoinClose(v2, m2); err != nil {
				t.Fatal(err)
			}

			// A second fixup pass over the already-fixed directory is a no-op on
			// every job, descriptor, cursor, payload, and lease entry.
			snap2, err := func() (MetaJobSnapshot, error) {
				m, v := openView(shardmap.MetaID)
				s, serr := ReadMetaJobSnapshot(v, ids.EpochMicrosOf(farFuture.WallNow().Time()))
				if cerr := errorsJoinClose(v, m); cerr != nil {
					return MetaJobSnapshot{}, cerr
				}
				return s, serr
			}()
			if err != nil {
				t.Fatalf("second ReadMetaJobSnapshot: %v", err)
			}
			leases2 := make(map[TableShardLease]ids.LeaseEpoch)
			for _, sid := range []ids.ShardID{shardmap.GlobalID, s1, s2} {
				m, v := openView(sid)
				muts2, perr := PlanDataShardJobFixup(v, sid, snap2, leases2)
				cerr := errorsJoinClose(v, m)
				if perr != nil || cerr != nil {
					t.Fatalf("second PlanDataShardJobFixup(%q): plan=%v close=%v", sid, perr, cerr)
				}
				if len(muts2) != 0 {
					t.Fatalf("second PlanDataShardJobFixup(%q) returned %d mutations, want 0", sid, len(muts2))
				}
			}
			mm2, mv2 := openView(shardmap.MetaID)
			metaMuts2, err := PlanMetaJobFixup(mv2, snap2, leases2)
			if cerr := errorsJoinClose(mv2, mm2); cerr != nil {
				t.Fatal(cerr)
			}
			if err != nil {
				t.Fatalf("second PlanMetaJobFixup: %v", err)
			}
			if len(metaMuts2) != 0 {
				t.Fatalf("second PlanMetaJobFixup returned %d mutations, want 0", len(metaMuts2))
			}

			if err := vfs.RemoveAll(mem, "/stage/wal"); err != nil {
				t.Fatalf("remove /stage/wal before second ApplyPreStartFixup: %v", err)
			}
			secondID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000503")
			secondHistory := testHistoryFromDBID(t, secondID, 2)
			seeds2, err := ApplyPreStartFixup(mem, "/stage", unsorted, secondHistory, FixupRestore{PausedAt: pausedAt}, farFuture)
			if err != nil {
				t.Fatalf("second ApplyPreStartFixup: %v", err)
			}
			for i, sid := range wantOrder {
				wantAfter := wantLSN[sid]
				if sid == shardmap.MetaID {
					wantAfter++
				}
				if seeds2[i].ShardID != sid || seeds2[i].AppliedLSN != wantAfter {
					t.Fatalf("second seeds[%d] = %+v, want {%q, %d}", i, seeds2[i], sid, wantAfter)
				}
			}
		})
	}
}

func errorsJoinClose(v *statemachine.View, m *statemachine.Machine) error {
	vErr := v.Close()
	mErr := m.Close()
	if vErr != nil {
		return vErr
	}
	return mErr
}

func TestApplyPreStartFixupDMLErrors(t *testing.T) {
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000601")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000602")
	tBase := time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)
	farFuture := fixupFixedClock{now: time.Date(2035, 6, 1, 0, 0, 0, 0, time.UTC)}
	const (
		tblLive    = ids.ObjectID(20)
		tblDropped = ids.ObjectID(999)
	)
	tn1Ref := jobfmt.JobTenantRef{TypeID: 1, ID: "t1", TypeName: opt.None[string]()}
	tn2Ref := jobfmt.JobTenantRef{TypeID: 1, ID: "t2", TypeName: opt.None[string]()}
	tn1 := keyspace.ForTenant(1, "t1")
	noTn := keyspace.NoTenant()
	s1 := shardmap.DataShardID(1)
	liveTablePut := logentry.TablePut{
		Key:   keyspace.DescriptorKey(tblLive),
		Value: encodeTestTableWithReservation(t, tblLive, nil, opt.None[catalog.DMLSlotReservation]()),
	}

	cases := []struct {
		name    string
		byShard map[ids.ShardID][]logentry.Mutation
		wantErr string
	}{
		{
			name: "active_dml_terminal_state",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005001", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusSucceeded{FinishedAt: 10}, 0, 1, 0)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {liveTablePut},
					s1:              {logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, rec.ID) }), Value: raw}},
				}
			}(),
			wantErr: "unexpected state SUCCEEDED",
		},
		{
			name: "active_dml_tenant_mismatch",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005002", jobfmt.DMLSingleTenant{Tenant: tn2Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusRunning{}, 0, 1, 0)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {liveTablePut},
					s1:              {logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, rec.ID) }), Value: raw}},
				}
			}(),
			wantErr: "tenant does not match record scope",
		},
		{
			name: "active_dml_global_on_tenant_shard",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005003", jobfmt.DMLGlobal{LeaseEpoch: 1}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusRunning{}, 0, 1, 0)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {liveTablePut},
					s1:              {logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, rec.ID) }), Value: raw}},
				}
			}(),
			wantErr: "global DML job stored on tenant shard",
		},
		{
			name: "active_dml_cross_tenant_scope",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005004", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusRunning{}, 0, 1, 0)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {liveTablePut},
					s1:              {logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, rec.ID) }), Value: raw}},
				}
			}(),
			wantErr: "unsupported active DML scope",
		},
		{
			name: "active_dml_stop_seq_exhausted_kill",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005005", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblDropped, jobfmt.StatusRunning{}, 0, 1, math.MaxUint64)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {liveTablePut},
					s1:              {logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, rec.ID) }), Value: raw}},
				}
			}(),
			wantErr: "stop_seq exhausted",
		},
		{
			name: "active_dml_stop_seq_exhausted_pause",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005006", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusRunning{}, 0, 1, math.MaxUint64)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {liveTablePut},
					s1:              {logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, rec.ID) }), Value: raw}},
				}
			}(),
			wantErr: "stop_seq exhausted",
		},
		{
			name: "active_dml_corrupt_cursor",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005007", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblDropped, jobfmt.StatusRunning{}, 0, 1, 0)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {liveTablePut},
					s1: {
						logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, rec.ID) }), Value: raw},
						logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn1, rec.ID) }), Value: []byte{0xff}},
					},
				}
			}(),
			wantErr: "decode row cursor",
		},
		{
			name: "meta_dml_non_cross_tenant_scope",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005008", jobfmt.DMLGlobal{LeaseEpoch: 1}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusRunning{}, 0, 1, 0)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {liveTablePut, logentry.TablePut{Key: keyspace.JobKey(rec.ID), Value: raw}},
				}
			}(),
			wantErr: "unsupported DML scope",
		},
		{
			name: "meta_dml_reservation_stop_seq_mismatch",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005009", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusRunning{}, 0, 1, 5)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {
						logentry.TablePut{Key: keyspace.DescriptorKey(tblLive), Value: encodeTestTableWithReservation(t, tblLive, nil, opt.Some(catalog.DMLSlotReservation{JobID: rec.ID, StopSeq: 2, Paused: false}))},
						logentry.TablePut{Key: keyspace.JobKey(rec.ID), Value: raw},
					},
				}
			}(),
			wantErr: "disagrees",
		},
		{
			name: "meta_dml_stop_seq_exhausted",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005010", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusRunning{}, 0, 1, math.MaxUint64)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {
						logentry.TablePut{Key: keyspace.DescriptorKey(tblLive), Value: encodeTestTableWithReservation(t, tblLive, nil, opt.Some(catalog.DMLSlotReservation{JobID: rec.ID, StopSeq: math.MaxUint64, Paused: false}))},
						logentry.TablePut{Key: keyspace.JobKey(rec.ID), Value: raw},
					},
				}
			}(),
			wantErr: "stop_seq exhausted",
		},
		{
			name: "active_dml_failed_stop_seq_exhausted_pause",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005011", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusFailed{
					FinishedAt:   opt.None[ids.EpochMicros](),
					Failure:      jobfmt.JobFailure{Reason: reasons.InvalidState, Message: "boom"},
					FailedTenant: opt.None[jobfmt.JobTenantRef](),
				}, 0, 1, math.MaxUint64)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {liveTablePut},
					s1:              {logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, rec.ID) }), Value: raw}},
				}
			}(),
			wantErr: "stop_seq exhausted",
		},
		{
			name: "meta_dml_failed_stop_seq_exhausted_pause",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005012", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusFailed{
					FinishedAt:   opt.None[ids.EpochMicros](),
					Failure:      jobfmt.JobFailure{Reason: reasons.InvalidState, Message: "boom"},
					FailedTenant: opt.None[jobfmt.JobTenantRef](),
				}, 0, 1, math.MaxUint64)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {
						logentry.TablePut{Key: keyspace.DescriptorKey(tblLive), Value: encodeTestTableWithReservation(t, tblLive, nil, opt.Some(catalog.DMLSlotReservation{JobID: rec.ID, StopSeq: math.MaxUint64, Paused: false}))},
						logentry.TablePut{Key: keyspace.JobKey(rec.ID), Value: raw},
					},
				}
			}(),
			wantErr: "stop_seq exhausted",
		},
		{
			name: "meta_dml_stop_seq_exhausted_kill",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005013", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblDropped, jobfmt.StatusPaused{}, 0, 1, math.MaxUint64)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {
						liveTablePut,
						logentry.TablePut{Key: keyspace.JobKey(rec.ID), Value: raw},
					},
				}
			}(),
			wantErr: "stop_seq exhausted",
		},
		{
			name: "meta_dml_kill_reservation_stop_seq_mismatch",
			byShard: func() map[ids.ShardID][]logentry.Mutation {
				rec, raw := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000005014", jobfmt.DMLCrossTenant{}, jobfmt.DMLInsertSelect{Source: tblDropped, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblLive, jobfmt.StatusRunning{}, 0, 1, 5)
				return map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {
						logentry.TablePut{Key: keyspace.DescriptorKey(tblLive), Value: encodeTestTableWithReservation(t, tblLive, nil, opt.Some(catalog.DMLSlotReservation{JobID: rec.ID, StopSeq: 2, Paused: false}))},
						logentry.TablePut{Key: keyspace.JobKey(rec.ID), Value: raw},
					},
				}
			}(),
			wantErr: "disagrees",
		},
		{
			name: "meta_invalid_lease_value",
			byShard: map[ids.ShardID][]logentry.Mutation{
				shardmap.MetaID: {
					liveTablePut,
					logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLive, s1), Value: []byte{0x01, 0x02}},
				},
			},
			wantErr: "decode table_job_lease value",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem, allShards := stageFourShardDB(t, oldID, tBase, tc.byShard)
			if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{PausedAt: ids.EpochMicrosOf(tBase)}, farFuture); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestApplyPreStartFixupBatchSizeAt1000ActiveJobs(t *testing.T) {
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000701")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000702")
	tBase := time.Date(2026, 3, 3, 0, 0, 0, 0, time.UTC)
	farFuture := fixupFixedClock{now: time.Date(2035, 6, 1, 0, 0, 0, 0, time.UTC)}
	const (
		tblLive = ids.ObjectID(30)
		numJobs = 1000
	)
	tn1Ref := jobfmt.JobTenantRef{TypeID: 1, ID: "t1", TypeName: opt.None[string]()}
	tn1 := keyspace.ForTenant(1, "t1")
	s1 := shardmap.DataShardID(1)
	bigPayload := mustEncodePayload(t, "UPDATE t SET v = '"+strings.Repeat("a", 8192)+"'")
	bigStmt := mustEncodeStmt(t, "UPDATE t SET v = '"+strings.Repeat("b", 4096)+"'")
	cursor := mustEncodeCursor(t, 1, 42)

	s1Muts := make([]logentry.Mutation, 0, numJobs*4)
	for i := range numJobs {
		idHex := fmt.Sprintf("019512ef-0000-7000-8000-%012x", i+1)
		rec, raw := makeTestDMLJobRecord(t, idHex, jobfmt.DMLSingleTenant{
			Tenant:                tn1Ref,
			Registration:          jobfmt.DMLRegistrationUnbound{},
			LeaseEpoch:            ids.LeaseEpoch(i + 1),
			CredentialTenantBound: false,
		}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusRunning{}, uint64(i), ids.EpochMicros(1000+i), 1)
		s1Muts = append(s1Muts,
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, rec.ID) }), Value: raw},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, rec.ID) }), Value: bigPayload},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn1, rec.ID) }), Value: cursor},
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.JobStatementKey(tn1, rec.ID) }), Value: bigStmt},
		)
	}
	mem, allShards := stageFourShardDB(t, oldID, tBase, map[ids.ShardID][]logentry.Mutation{
		shardmap.MetaID: {
			logentry.TablePut{Key: keyspace.DescriptorKey(tblLive), Value: encodeTestTableWithReservation(t, tblLive, nil, opt.None[catalog.DMLSlotReservation]())},
		},
		s1: s1Muts,
	})

	// Measure the exact encoded fixup entry for shard_1 directly before applying.
	ex := background.New(background.Options{Clock: farFuture, Stepped: true})
	defer func() {
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	m1, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(s1)), statemachine.Options{
		Tables: kv.Options{Clock: farFuture, Executor: ex},
	})
	if err != nil {
		t.Fatal(err)
	}
	activeLeases := make(map[TableShardLease]ids.LeaseEpoch)
	muts, err := reconcileDataShardDMLJobs(m1, s1, MetaJobSnapshot{
		cutTime:     ids.EpochMicrosOf(tBase),
		liveTables:  map[ids.ObjectID]bool{tblLive: true},
		dmlReserved: map[ids.ObjectID]bool{},
	}, activeLeases)
	if err != nil {
		t.Fatal(err)
	}
	stamp := ids.Stamp(0)
	if last, ok := m1.LeaderTime().Get(); ok {
		stamp = last.Next()
	}
	encodedEntry, err := logentry.EncodeEntry(logentry.Entry{
		LSN:            m1.AppliedLSN() + 1,
		LeaderTime:     stamp,
		CatalogVersion: m1.CatalogVersion(),
		Mutations:      muts,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m1.Close(); err != nil {
		t.Fatal(err)
	}
	const maxBatchBytes = 300 * 1024
	t.Logf("1,000 active jobs fixup entry size: %d bytes (%d mutations)", len(encodedEntry), len(muts))
	if len(muts) != numJobs {
		t.Fatalf("got %d mutations, want %d", len(muts), numJobs)
	}
	if len(encodedEntry) >= maxBatchBytes {
		t.Fatalf("fixup entry size %d bytes >= %d bytes", len(encodedEntry), maxBatchBytes)
	}
	if gotEp := activeLeases[TableShardLease{TableID: tblLive, ShardID: s1}]; gotEp != numJobs {
		t.Fatalf("reconciled epoch = %d, want %d", gotEp, numJobs)
	}

	if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{PausedAt: ids.EpochMicrosOf(tBase)}, farFuture); err != nil {
		t.Fatalf("ApplyPreStartFixup: %v", err)
	}

	// Spot-check Meta lease and confirm every 0x2a job is PAUSED with StopSeq 2.
	mm, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(shardmap.MetaID)), statemachine.Options{
		CatalogOnly: true,
		Tables:      kv.Options{Clock: farFuture, Executor: ex},
	})
	if err != nil {
		t.Fatal(err)
	}
	mv, err := mm.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	rawLease, found, err := mv.Get(keyspace.TableJobLeaseKey(tblLive, s1))
	if err != nil || !found {
		t.Fatalf("lease missing: found=%v err=%v", found, err)
	}
	if ep, derr := keyspace.DecodeTableJobLeaseEpoch(rawLease); derr != nil || ep != numJobs {
		t.Fatalf("lease epoch = (%d, %v), want %d", ep, derr, numJobs)
	}
	if err := errorsJoinClose(mv, mm); err != nil {
		t.Fatal(err)
	}

	m1After, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(s1)), statemachine.Options{
		Tables: kv.Options{Clock: farFuture, Executor: ex},
	})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := m1After.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	var seen []ids.JobID
	if err := v1.Scan(keys.ActiveDmlJob.Tag(), keys.ActiveDmlJob.End(), func(key, value []byte) error {
		_, jid, kerr := keyspace.DecodeActiveDmlJobKey(key)
		if kerr != nil {
			return kerr
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return derr
		}
		if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 2 {
			return fmt.Errorf("job %s = (%s, stop_seq=%d), want (PAUSED, 2)", jid, rec.State(), rec.StopSeq)
		}
		seen = append(seen, jid)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := errorsJoinClose(v1, m1After); err != nil {
		t.Fatal(err)
	}
	if len(slices.Compact(seen)) != numJobs {
		t.Fatalf("paused jobs = %d, want %d", len(seen), numJobs)
	}
}

func TestApplyPreStartFixupRejectsZeroDatabaseHistory(t *testing.T) {
	mem := vfs.NewMem()
	allShards := []ids.ShardID{shardmap.MetaID, shardmap.GlobalID}
	if _, err := ApplyPreStartFixup(mem, "/stage", allShards, ids.DatabaseHistory{}, FixupRestore{PausedAt: 0}, clock.Real{}); err == nil || !strings.Contains(err.Error(), "invalid database history") {
		t.Fatalf("err = %v, want invalid database history", err)
	}
}

// Each fixup entry written during restore and clone takes a stamp strictly
// after the shard's previous entry stamp, even when the clock stands still.
func TestApplyPreStartFixupAdvancesStampStrictly(t *testing.T) {
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000511")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000512")
	tBase := time.Date(2026, 3, 2, 12, 0, 0, 0, time.UTC)
	fixed := fixupFixedClock{now: tBase}
	pausedAt := ids.EpochMicrosOf(tBase)
	const tblLive = ids.ObjectID(10)
	gRun, rawGRun := makeTestDMLJobRecord(t, "019512ef-0000-7000-8000-000000002101", jobfmt.DMLGlobal{LeaseEpoch: 2}, jobfmt.DMLUpdate{}, tblLive, jobfmt.StatusRunning{}, 1, 100, 0)
	baseByShard := map[ids.ShardID][]logentry.Mutation{
		shardmap.MetaID: {
			logentry.TablePut{Key: keyspace.DescriptorKey(tblLive), Value: encodeTestTableWithReservation(t, tblLive, nil, opt.None[catalog.DMLSlotReservation]())},
		},
		shardmap.GlobalID: {
			logentry.TablePut{Key: mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(keyspace.NoTenant(), gRun.ID) }), Value: rawGRun},
		},
	}
	modes := []struct {
		name string
		mode FixupMode
	}{
		{"restore", FixupRestore{PausedAt: pausedAt}},
		{"clone", FixupClone{PausedAt: pausedAt}},
	}
	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			mem, allShards := stageFourShardDB(t, oldID, tBase, baseByShard)
			seeds, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), tc.mode, fixed)
			if err != nil {
				t.Fatalf("ApplyPreStartFixup: %v", err)
			}
			ex := background.New(background.Options{Clock: fixed, Stepped: true})
			defer func() { _ = ex.Close() }()
			baseStamp := ids.StampOf(tBase)
			for _, seed := range seeds {
				if seed.ShardID != shardmap.MetaID && seed.ShardID != shardmap.GlobalID {
					continue
				}
				m, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(seed.ShardID)), statemachine.Options{
					CatalogOnly: seed.ShardID == shardmap.MetaID,
					Tables:      kv.Options{Clock: fixed, Executor: ex},
				})
				if err != nil {
					t.Fatalf("open shard %s: %v", seed.ShardID, err)
				}
				got, ok := m.LeaderTime().Get()
				if err := m.Close(); err != nil {
					t.Fatalf("close shard %s: %v", seed.ShardID, err)
				}
				if !ok || got <= baseStamp {
					t.Fatalf("shard %s post-fixup LeaderTime = (%d, %v), want > %d", seed.ShardID, got, ok, baseStamp)
				}
			}
		})
	}
}

func readMetaSigningKeyBytes(t *testing.T, fsys vfs.FS, metaDir string) [stamp.SigningKeySize]byte {
	t.Helper()
	ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
	m, err := statemachine.Open(fsys, metaDir, statemachine.Options{
		CatalogOnly: true,
		Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
	})
	if err != nil {
		_ = ex.Close()
		t.Fatal(err)
	}
	v, err := m.Views().View()
	if err != nil {
		_ = errors.Join(m.Close(), ex.Close())
		t.Fatal(err)
	}
	raw, found, gerr := v.Get(keyspace.StampSigningKeyKey())
	if cerr := errors.Join(gerr, v.Close(), m.Close(), ex.Close()); cerr != nil {
		t.Fatal(cerr)
	}
	if !found {
		t.Fatalf("%s missing stamp_signing_key", metaDir)
	}
	sk, err := stamp.DecodeSigningKey(raw)
	if err != nil {
		t.Fatalf("decode %s stamp_signing_key: %v", metaDir, err)
	}
	return sk.Bytes()
}

func TestPlanFixupSigningKey(t *testing.T) {
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000901")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000902")
	rawOld := testHistoryFromDBID(t, oldID, 1).Bytes()
	var prevRaw, nextRaw [stamp.SigningKeySize]byte
	for i := range prevRaw {
		prevRaw[i] = byte(i + 1)
		nextRaw[i] = byte(i + 101)
	}
	var zeroRaw [stamp.SigningKeySize]byte
	tBase := time.Date(2026, 4, 2, 0, 0, 0, 0, time.UTC)

	openMetaWith := func(t *testing.T, muts ...logentry.Mutation) (*vfs.Mem, *statemachine.Machine, func()) {
		t.Helper()
		mem := vfs.NewMem()
		ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
		m, err := statemachine.Open(mem, "/stage/shards/meta", statemachine.Options{
			CatalogOnly: true,
			Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
		})
		if err != nil {
			_ = ex.Close()
			t.Fatal(err)
		}
		if len(muts) > 0 {
			enc, eerr := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(tBase), Mutations: muts})
			if eerr != nil {
				_ = errors.Join(m.Close(), ex.Close())
				t.Fatal(eerr)
			}
			if eerr := m.Apply(1, enc); eerr != nil {
				_ = errors.Join(m.Close(), ex.Close())
				t.Fatal(eerr)
			}
			if eerr := m.Checkpoint(); eerr != nil {
				_ = errors.Join(m.Close(), ex.Close())
				t.Fatal(eerr)
			}
		}
		return mem, m, func() {
			if err := errors.Join(m.Close(), ex.Close()); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Valid 0x24 + 0x2d passes prevKey so a matching first random key retries.
	t.Run("rotates_past_previous_key", func(t *testing.T) {
		_, m, cleanup := openMetaWith(t,
			logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawOld[:]},
			logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: prevRaw[:]},
		)
		defer cleanup()
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		var stream bytes.Buffer
		stream.Write(prevRaw[:])
		stream.Write(nextRaw[:])
		plan, err := PlanIdentityRotation(v, &stream, opt.None[ids.DatabaseHistory]())
		if err != nil {
			t.Fatalf("PlanIdentityRotation: %v", err)
		}
		got, ok := plan.Get()
		if !ok {
			t.Fatal("PlanIdentityRotation = None, want a new key")
		}
		if got.Bytes() != nextRaw {
			t.Fatalf("PlanIdentityRotation = %x, want %x", got.Bytes(), nextRaw)
		}
	})

	// A target equal to the persisted history needs no rotation and no key.
	t.Run("target_already_persisted", func(t *testing.T) {
		_, m, cleanup := openMetaWith(t,
			logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawOld[:]},
			logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: prevRaw[:]},
		)
		defer cleanup()
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		plan, err := PlanIdentityRotation(v, bytes.NewReader(nil), opt.Some(testHistoryFromDBID(t, oldID, 1)))
		if err != nil || plan.IsSome() {
			t.Fatalf("PlanIdentityRotation = (some=%v, %v), want (None, nil)", plan.IsSome(), err)
		}
	})

	// Missing both keys generates a fresh key from the reader.
	t.Run("both_absent", func(t *testing.T) {
		_, m, cleanup := openMetaWith(t)
		defer cleanup()
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		plan, err := PlanIdentityRotation(v, bytes.NewReader(nextRaw[:]), opt.None[ids.DatabaseHistory]())
		if err != nil {
			t.Fatalf("PlanIdentityRotation: %v", err)
		}
		got, ok := plan.Get()
		if !ok {
			t.Fatal("PlanIdentityRotation = None, want a new key")
		}
		if got.Bytes() != nextRaw {
			t.Fatalf("PlanIdentityRotation = %x, want %x", got.Bytes(), nextRaw)
		}
	})

	// Inconsistent or corrupt 0x24/0x2d states return ErrDataCorrupted.
	for _, tc := range []struct {
		name string
		muts []logentry.Mutation
	}{
		{"id_without_key", []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawOld[:]},
		}},
		{"id_with_zero_key", []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawOld[:]},
			logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: zeroRaw[:]},
		}},
		{"id_with_short_key", []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawOld[:]},
			logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: prevRaw[:31]},
		}},
		{"zero_id_with_key", []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: make([]byte, ids.DatabaseHistorySize)},
			logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: prevRaw[:]},
		}},
		{"short_id_with_key", []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawOld[:3]},
			logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: prevRaw[:]},
		}},
		{"key_without_id", []logentry.Mutation{
			logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: prevRaw[:]},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, m, cleanup := openMetaWith(t, tc.muts...)
			defer cleanup()
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = v.Close() }()
			if _, err := PlanIdentityRotation(v, bytes.NewReader(nextRaw[:]), opt.None[ids.DatabaseHistory]()); !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("PlanIdentityRotation(%s) = %v, want ErrDataCorrupted", tc.name, err)
			}
		})
	}

	// ApplyPreStartFixup also rejects a half or malformed pair.
	for _, tc := range []struct {
		name string
		mut  logentry.Mutation
	}{
		{"missing_key", logentry.TableDelete{Key: keyspace.StampSigningKeyKey()}},
		{"zero_key", logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: zeroRaw[:]}},
		{"zero_id", logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: make([]byte, ids.DatabaseHistorySize)}},
		{"short_id", logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawOld[:3]}},
	} {
		t.Run("apply_fixup_"+tc.name, func(t *testing.T) {
			mem, allShards := stageFourShardDB(t, oldID, tBase, map[ids.ShardID][]logentry.Mutation{
				shardmap.MetaID: {tc.mut},
			})
			if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{PausedAt: ids.EpochMicrosOf(tBase)}, fixupFixedClock{now: tBase.Add(time.Minute)}); !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("ApplyPreStartFixup(%s) = %v, want ErrDataCorrupted", tc.name, err)
			}
		})
	}
}

func TestApplyPreStartFixupRejectsTypedNilMode(t *testing.T) {
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000911")
	allShards := []ids.ShardID{shardmap.MetaID, shardmap.GlobalID}
	for _, tc := range []struct {
		name string
		mode FixupMode
	}{
		{"typed_nil_restore", (*FixupRestore)(nil)},
		{"typed_nil_clone", (*FixupClone)(nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ApplyPreStartFixup(vfs.NewMem(), "/stage", allShards, testHistoryFromDBID(t, newID, 1), tc.mode, clock.Real{}); err == nil || !strings.Contains(err.Error(), "unknown mode") {
				t.Fatalf("ApplyPreStartFixup(%s) = %v, want unknown mode error", tc.name, err)
			}
		})
	}
}

func TestApplyPreStartFixupRestoreMetaWorkScaling(t *testing.T) {
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000921")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000922")
	tBase := time.Date(2026, 4, 3, 0, 0, 0, 0, time.UTC)
	fixed := fixupFixedClock{now: tBase.Add(time.Minute)}
	pausedAt := ids.EpochMicrosOf(tBase.Add(time.Minute))
	newHistory := testHistoryFromDBID(t, newID, 1)
	wantNewID := newHistory.Bytes()

	measure := func(t *testing.T, warm bool, n int) (entries uint64, metaPuts uint64) {
		t.Helper()
		mem := vfs.NewMem()
		ex := background.New(background.Options{Clock: fixed, Stepped: true})
		defer func() {
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		}()
		shards := make([]ids.ShardID, 0, 2+n)
		shards = append(shards, shardmap.MetaID, shardmap.GlobalID)
		for i := range n {
			shards = append(shards, shardmap.DataShardID(i+1))
		}
		rawOld := testHistoryFromDBID(t, oldID, 1).Bytes()
		oldKey, err := stamp.GenerateSigningKey(rand.Reader, opt.None[stamp.SigningKey]())
		if err != nil {
			t.Fatal(err)
		}
		rawOldKey := oldKey.Bytes()
		for _, sid := range shards {
			m, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(sid)), statemachine.Options{
				CatalogOnly: sid == shardmap.MetaID,
				Tables:      kv.Options{Clock: fixed, Executor: ex},
			})
			if err != nil {
				t.Fatal(err)
			}
			var muts []logentry.Mutation
			if sid == shardmap.MetaID {
				muts = append(muts,
					logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawOld[:]},
					logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: rawOldKey[:]},
				)
				if warm {
					ctrl, cerr := catalog.EncodeControlState(catalog.ControlState{
						BackgroundPaused:         true,
						BackgroundPausedAtMicros: opt.Some(ids.EpochMicrosOf(tBase)),
					})
					if cerr != nil {
						t.Fatal(cerr)
					}
					muts = append(muts, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: ctrl})
				}
			}
			if len(muts) > 0 {
				enc, eerr := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(tBase), Mutations: muts})
				if eerr != nil {
					t.Fatal(eerr)
				}
				if eerr := m.Apply(1, enc); eerr != nil {
					t.Fatal(eerr)
				}
			}
			if err := m.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
		}

		mmBefore, err := statemachine.Open(mem, "/stage/shards/meta", statemachine.Options{
			CatalogOnly: true,
			Tables:      kv.Options{Clock: fixed, Executor: ex},
		})
		if err != nil {
			t.Fatal(err)
		}
		beforeLSN := mmBefore.AppliedLSN()
		if err := mmBefore.Close(); err != nil {
			t.Fatal(err)
		}

		var metaEntries [][]byte
		if _, err := applyPreStartFixup(mem, "/stage", shards, newHistory, FixupRestore{PausedAt: pausedAt}, fixed, func(sid ids.ShardID, encoded []byte) {
			if sid == shardmap.MetaID {
				metaEntries = append(metaEntries, bytes.Clone(encoded))
			}
		}); err != nil {
			t.Fatalf("ApplyPreStartFixup(warm=%t, n=%d): %v", warm, n, err)
		}

		// mutations counts the Meta mutations of each of 0x23, 0x24, and 0x2d.
		mutations := map[string]uint64{
			string(keyspace.ControlStateKey()):    0,
			string(keyspace.DatabaseIdKey()):      0,
			string(keyspace.StampSigningKeyKey()): 0,
		}
		for _, encoded := range metaEntries {
			e, err := logentry.DecodeEntry(beforeLSN+1, encoded)
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range e.Mutations {
				var key []byte
				switch m := m.(type) {
				case logentry.TablePut:
					key = m.Key
				case logentry.TableDelete:
					key = m.Key
				}
				if _, ok := mutations[string(key)]; ok {
					mutations[string(key)]++
				}
			}
		}
		for key, count := range mutations {
			if count == 0 {
				t.Fatalf("warm=%t n=%d: the Meta fixup entry has no mutation of key %x", warm, n, key)
			}
			metaPuts += count
		}

		cl, err := commitlog.Open(mem, "/stage/wal", commitlog.Options{Clock: fixed, Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatal(err)
		}
		sl, err := cl.Shard(shardmap.MetaID)
		if err != nil {
			_ = cl.Close()
			t.Fatal(err)
		}
		afterLSN := sl.CommittedLSN()
		if err := errors.Join(sl.Close(), cl.Close()); err != nil {
			t.Fatal(err)
		}
		entries = uint64(afterLSN - beforeLSN)
		if entries != 1 {
			t.Fatalf("warm=%t n=%d: Meta WAL entries appended = %d, want 1", warm, n, entries)
		}

		mmAfter, err := statemachine.Open(mem, "/stage/shards/meta", statemachine.Options{
			CatalogOnly: true,
			Tables:      kv.Options{Clock: fixed, Executor: ex},
		})
		if err != nil {
			t.Fatal(err)
		}
		v, err := mmAfter.Views().View()
		if err != nil {
			_ = mmAfter.Close()
			t.Fatal(err)
		}
		wantPausedAt := pausedAt
		if warm {
			wantPausedAt = ids.EpochMicrosOf(tBase)
		}
		ctrl, cerr := catalog.Get(v.Get).ControlState()
		rawDB, foundDB, dbErr := v.Get(keyspace.DatabaseIdKey())
		rawSig, foundSig, sigErr := v.Get(keyspace.StampSigningKeyKey())
		if err := errors.Join(cerr, dbErr, sigErr); err != nil {
			t.Fatal(errors.Join(err, errorsJoinClose(v, mmAfter)))
		}
		if !ctrl.BackgroundPaused || ctrl.BackgroundPausedAtMicros != opt.Some(wantPausedAt) {
			t.Fatalf("warm=%t n=%d: control_state = %+v, want paused at %d", warm, n, ctrl, wantPausedAt)
		}
		if !foundDB || !bytes.Equal(rawDB, wantNewID[:]) {
			t.Fatalf("warm=%t n=%d: database ID = %x (found %t), want %x", warm, n, rawDB, foundDB, wantNewID)
		}
		if !foundSig || bytes.Equal(rawSig, rawOldKey[:]) {
			t.Fatalf("warm=%t n=%d: signing key (found %t) was not replaced", warm, n, foundSig)
		}
		if err := errorsJoinClose(v, mmAfter); err != nil {
			t.Fatal(err)
		}
		return entries, metaPuts
	}

	sizes := workmeter.Sizes{Small: 4, Large: 64}
	for _, tc := range []struct {
		name string
		warm bool
	}{
		{"cold", false},
		{"warm", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workmeter.Check(t, tc.name+" meta WAL entries", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				entries, _ := measure(t, tc.warm, n)
				return entries
			})
			workmeter.Check(t, tc.name+" meta 0x23/0x24/0x2d puts", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				_, puts := measure(t, tc.warm, n)
				return puts
			})
		})
	}
}
