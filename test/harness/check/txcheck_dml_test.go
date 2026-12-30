package check_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestDMLJobSceneNamesAreUniqueDisjointAndCopied(t *testing.T) {
	got := check.DMLJobSceneNames()
	want := jobcheck.DMLSceneNames()
	if !slices.Equal(got, want) || len(got) == 0 {
		t.Fatalf("DMLJobSceneNames() = %v, want non-empty %v", got, want)
	}
	orig := got[0]
	got[0] = "mutated"
	if check.DMLJobSceneNames()[0] != orig {
		t.Fatal("DMLJobSceneNames returned a shared slice")
	}
	seen := map[string]bool{}
	for _, n := range append(slices.Clone(check.JobServerSceneNames()), check.JobCompletionSceneNames()...) {
		seen[n] = true
	}
	for _, n := range want {
		if n == "" || seen[n] {
			t.Fatalf("DMLJobSceneNames contains empty or duplicate name %q", n)
		}
		seen[n] = true
	}
}

func TestTxCheckDoesNotSwallowRejectedDDLChunkWithForeignCursor(t *testing.T) {
	var rawA, rawB [ids.JobIDSize]byte
	rawA[15] = 0x51
	rawB[15] = 0x52
	ddlID, err := ids.JobIDFromBytes(rawA[:])
	if err != nil {
		t.Fatal(err)
	}
	otherID, err := ids.JobIDFromBytes(rawB[:])
	if err != nil {
		t.Fatal(err)
	}
	tbl := &catalog.Table{
		ID:              200,
		Shared:          true,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     2,
		MaxConstraintID: 1,
		Columns:         []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "v", Type: types.Of(types.Int64)}},
		PrimaryKey:      catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	baseBytes, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	pendingTbl, err := catalog.BeginOnlineDDL(tbl, ddlID, catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion})
	if err != nil {
		t.Fatal(err)
	}
	pendingBytes, err := catalog.EncodeDescriptor(pendingTbl)
	if err != nil {
		t.Fatal(err)
	}
	ddlRec, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            ddlID,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (v)",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     10,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tbl.ID, CatalogVersion: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	progVal, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         ddlID,
		StopSeq:       0,
		ProcessedRows: 0,
		Cursor:        jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	foreignCurKey, err := keyspace.JobRowCursorKey(keyspace.NoTenant(), otherID)
	if err != nil {
		t.Fatal(err)
	}
	foreignCurVal, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 0, ProcessedRows: 0, PrimaryKey: []byte{1}})
	if err != nil {
		t.Fatal(err)
	}
	encode := func(lsn, catVer logentry.LSN, muts ...logentry.Mutation) []byte {
		t.Helper()
		b, eerr := logentry.EncodeEntry(logentry.Entry{LSN: lsn, CatalogVersion: catVer, Mutations: muts})
		if eerr != nil {
			t.Fatal(eerr)
		}
		return b
	}
	commits := []history.Commit{
		{LSN: 1, Data: encode(1, 0, logentry.TablePut{Key: catalog.DescriptorKey(tbl.ID), Value: baseBytes})},
		{LSN: 2, Data: encode(2, 1, logentry.TablePut{Key: catalog.DescriptorKey(tbl.ID), Value: pendingBytes}, logentry.TablePut{Key: keyspace.JobKey(ddlID), Value: ddlRec})},
		{LSN: 3, Data: encode(3, 2,
			logentry.TablePut{Key: keyspace.JobProgressKey(0, 0, ddlID), Value: progVal},
			logentry.TablePut{Key: foreignCurKey, Value: foreignCurVal},
		)},
	}
	shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.MetaID, 2: shardmap.MetaID, 3: shardmap.GlobalID}
	tc, err := check.CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	foundTX2 := false
	for _, v := range tc.Violations() {
		if v.Invariant == "TX-2" && strings.Contains(v.Message, "LSN 3") && strings.Contains(v.Message, "unclassified") {
			foundTX2 = true
			break
		}
	}
	if !foundTX2 {
		t.Fatalf("rejected DDL chunk with foreign row cursor escaped TX-2 at LSN 3; got %+v", tc.Violations())
	}
}

func TestTxCheckMetaDMLProgressAutonomousTriggersOP4(t *testing.T) {
	var raw [ids.JobIDSize]byte
	raw[15] = 0x53
	jid, err := ids.JobIDFromBytes(raw[:])
	if err != nil {
		t.Fatal(err)
	}
	spec := jobfmt.DMLJobSpec{
		Scope:             jobfmt.DMLCrossTenant{},
		Statement:         jobfmt.DMLUpdate{},
		TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)),
		TargetTableID:     201,
		FrozenNow:         100,
	}
	recPut := func(status jobfmt.JobStatus, processed uint64) logentry.TablePut {
		t.Helper()
		b, eerr := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "",
			Status:        status,
			ProcessedRows: processed,
			StartedAt:     10,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          spec,
		})
		if eerr != nil {
			t.Fatal(eerr)
		}
		return logentry.TablePut{Key: keyspace.JobKey(jid), Value: b}
	}
	ctrlPut := func(paused bool) logentry.TablePut {
		t.Helper()
		cs := catalog.ControlState{BackgroundPaused: paused}
		if paused {
			cs.BackgroundPausedAtMicros = opt.Some(ids.EpochMicros(10))
		}
		b, eerr := catalog.EncodeControlState(cs)
		if eerr != nil {
			t.Fatal(eerr)
		}
		return logentry.TablePut{Key: keyspace.ControlStateKey(), Value: b}
	}
	encode := func(lsn, catVer logentry.LSN, muts ...logentry.Mutation) []byte {
		t.Helper()
		b, eerr := logentry.EncodeEntry(logentry.Entry{LSN: lsn, CatalogVersion: catVer, Mutations: muts})
		if eerr != nil {
			t.Fatal(eerr)
		}
		return b
	}
	commits := []history.Commit{
		{LSN: 1, Data: encode(1, 0, recPut(jobfmt.StatusRunning{}, 0))},
		{LSN: 2, Data: encode(2, 1, ctrlPut(true))},
		{LSN: 3, Data: encode(3, 2, recPut(jobfmt.StatusRunning{}, 5))},
	}
	shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.MetaID, 2: shardmap.MetaID, 3: shardmap.MetaID}
	tc, err := check.CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	foundOP4 := false
	for _, v := range tc.Violations() {
		if v.Invariant == "OP-4" && strings.Contains(v.Message, "background_paused") {
			foundOP4 = true
			break
		}
	}
	if !foundOP4 {
		t.Fatalf("autonomous Meta DML progress update while paused escaped OP-4; got %+v", tc.Violations())
	}
}

func TestTxCheckDMLDispatchAndOP4Guards(t *testing.T) {
	mkID := func(b byte) ids.JobID {
		var raw [ids.JobIDSize]byte
		raw[15] = b
		jid, err := ids.JobIDFromBytes(raw[:])
		if err != nil {
			t.Fatal(err)
		}
		return jid
	}
	encode := func(lsn, catVer logentry.LSN, muts ...logentry.Mutation) []byte {
		t.Helper()
		b, eerr := logentry.EncodeEntry(logentry.Entry{LSN: lsn, CatalogVersion: catVer, Mutations: muts})
		if eerr != nil {
			t.Fatal(eerr)
		}
		return b
	}
	ctrlPut := func(paused bool) logentry.TablePut {
		t.Helper()
		cs := catalog.ControlState{BackgroundPaused: paused}
		if paused {
			cs.BackgroundPausedAtMicros = opt.Some(ids.EpochMicros(10))
		}
		b, eerr := catalog.EncodeControlState(cs)
		if eerr != nil {
			t.Fatal(eerr)
		}
		return logentry.TablePut{Key: keyspace.ControlStateKey(), Value: b}
	}
	specCross := jobfmt.DMLJobSpec{Scope: jobfmt.DMLCrossTenant{}, Statement: jobfmt.DMLUpdate{}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: 210, FrozenNow: 100}
	specGlobal := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLUpdate{}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: 210, FrozenNow: 100}
	recPut := func(key []byte, jid ids.JobID, spec jobfmt.DMLJobSpec, status jobfmt.JobStatus, stopSeq, processed uint64) logentry.TablePut {
		t.Helper()
		b, eerr := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID: jid, Statement: "", Status: status, ProcessedRows: processed, StartedAt: 10, StopSeq: stopSeq,
			Owner: jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}}, Spec: spec,
		})
		if eerr != nil {
			t.Fatal(eerr)
		}
		return logentry.TablePut{Key: key, Value: b}
	}
	hasInv := func(vs []history.Violation, inv, sub string) bool {
		for _, v := range vs {
			if v.Invariant == inv && strings.Contains(v.Message, sub) {
				return true
			}
		}
		return false
	}

	// 1. DispatchDataShardCommit error returned by CheckRunTransactions (corrupt 0x2b put key).
	t.Run("dispatch_error_returned", func(t *testing.T) {
		commits := []history.Commit{
			{LSN: 1, Data: encode(1, 0, logentry.TablePut{Key: []byte{0x2b, 0xff}, Value: []byte{1}})},
		}
		shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.GlobalID}
		if _, err := check.CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil); err == nil {
			t.Fatal("expected error from corrupt 0x2b put key")
		}
	})

	// 2. Single-shard (shardOf == nil) defaults to GlobalID so Global 0x06 SUCCEEDED DML chunk is recognized.
	t.Run("single_shard_global_default", func(t *testing.T) {
		jid := mkID(0x61)
		commits := []history.Commit{
			{LSN: 1, Data: encode(1, 0, recPut(keyspace.JobKey(jid), jid, specGlobal, jobfmt.StatusSucceeded{FinishedAt: 20}, 0, 0))},
		}
		tc, err := check.CheckRunTransactions(nil, commits, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if vs := tc.Violations(); len(vs) != 0 {
			t.Fatalf("single-shard Global DML SUCCEEDED violations = %+v, want none", vs)
		}
	})

	// 3. Meta DML FAILED put while BackgroundPaused triggers OP-4.
	t.Run("meta_failed_triggers_op4", func(t *testing.T) {
		jid := mkID(0x62)
		commits := []history.Commit{
			{LSN: 1, Data: encode(1, 0, recPut(keyspace.JobKey(jid), jid, specCross, jobfmt.StatusRunning{}, 0, 0))},
			{LSN: 2, Data: encode(2, 1, ctrlPut(true))},
			{LSN: 3, Data: encode(3, 2, recPut(keyspace.JobKey(jid), jid, specCross, jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "boom"}, FailedTenant: opt.None[jobfmt.JobTenantRef]()}, 1, 0))},
		}
		shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.MetaID, 2: shardmap.MetaID, 3: shardmap.MetaID}
		tc, err := check.CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !hasInv(tc.Violations(), "OP-4", "background_paused") {
			t.Fatalf("Meta FAILED while paused violations = %+v, want OP-4", tc.Violations())
		}
	})

	// 4. Data-shard active_dml_job FAILED put while BackgroundPaused triggers OP-4.
	t.Run("data_shard_failed_triggers_op4", func(t *testing.T) {
		jid := mkID(0x63)
		ak, err := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jid)
		if err != nil {
			t.Fatal(err)
		}
		commits := []history.Commit{
			{LSN: 1, Data: encode(1, 0, ctrlPut(true))},
			{LSN: 2, CatalogSync: true, Data: encode(2, 1, ctrlPut(true))},
			{LSN: 3, Data: encode(3, 1,
				recPut(ak, jid, specGlobal, jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "boom"}, FailedTenant: opt.None[jobfmt.JobTenantRef]()}, 1, 0),
				recPut(keyspace.JobKey(jid), jid, specGlobal, jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "boom"}, FailedTenant: opt.None[jobfmt.JobTenantRef]()}, 1, 0),
			)},
		}
		shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.MetaID, 2: shardmap.GlobalID, 3: shardmap.GlobalID}
		tc, err := check.CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !hasInv(tc.Violations(), "OP-4", "background_paused") {
			t.Fatalf("Data-shard FAILED while paused violations = %+v, want OP-4", tc.Violations())
		}
	})

	// 5. ProgressCleanup does not swallow non-DML 0x27 delete; RetentionGC does not swallow Global 0x06 delete.
	t.Run("progress_cleanup_and_retention_gc_scoping", func(t *testing.T) {
		jid := mkID(0x64)
		payKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jid)
		if err != nil {
			t.Fatal(err)
		}
		commits := []history.Commit{
			{LSN: 1, Data: encode(1, 0, logentry.TableDelete{Key: keyspace.JobProgressKey(0, 0, jid)}, logentry.TableDelete{Key: payKey})},
			{LSN: 2, Data: encode(2, 0, logentry.TableDelete{Key: keyspace.JobKey(jid)})},
		}
		shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.GlobalID, 2: shardmap.GlobalID}
		tc, err := check.CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !hasInv(tc.Violations(), "TX-2", "LSN 1") || !hasInv(tc.Violations(), "TX-2", "LSN 2") {
			t.Fatalf("scoping violations = %+v, want TX-2 at LSN 1 and LSN 2", tc.Violations())
		}
	})

	// A data-shard commit that deletes a DML job's 0x27 key and payload is a
	// classified progress cleanup.
	t.Run("dml_progress_cleanup_classified", func(t *testing.T) {
		jid := mkID(0x66)
		payKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jid)
		if err != nil {
			t.Fatal(err)
		}
		commits := []history.Commit{
			{LSN: 1, Data: encode(1, 0, recPut(keyspace.JobKey(jid), jid, specCross, jobfmt.StatusSucceeded{FinishedAt: 20}, 0, 0))},
			{LSN: 2, Data: encode(2, 1, logentry.TableDelete{Key: keyspace.JobProgressKey(0, 0, jid)}, logentry.TableDelete{Key: payKey})},
		}
		shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.MetaID, 2: shardmap.GlobalID}
		tc, err := check.CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if hasInv(tc.Violations(), "TX-2", "") {
			t.Fatalf("DML progress cleanup violations = %+v, want no TX-2", tc.Violations())
		}
	})

	// A data-shard commit that deletes a TenantJob (0x28) key with a Global 0x06
	// key is a classified retention GC.
	t.Run("tenant_job_retention_gc_classified", func(t *testing.T) {
		jid := mkID(0x67)
		tjKey, err := keyspace.TenantJobKey(keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), "tenant-0"), jid)
		if err != nil {
			t.Fatal(err)
		}
		commits := []history.Commit{
			{LSN: 1, Data: encode(1, 0, logentry.TableDelete{Key: tjKey}, logentry.TableDelete{Key: keyspace.JobKey(jid)})},
		}
		shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.GlobalID}
		tc, err := check.CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if hasInv(tc.Violations(), "TX-2", "") {
			t.Fatalf("tenant job retention GC violations = %+v, want no TX-2", tc.Violations())
		}
	})

	// 6. Meta DML client control transitions while BackgroundPaused stay allowed (no false OP-4).
	for _, tc := range []struct {
		name  string
		prev  jobfmt.JobStatus
		pSeq  uint64
		next  jobfmt.JobStatus
		nSeq  uint64
		nRows uint64
	}{
		{"resume_from_paused_same_stop_seq", jobfmt.StatusPaused{}, 0, jobfmt.StatusRunning{}, 0, 0},
		{"running_stop_seq_bump", jobfmt.StatusRunning{}, 0, jobfmt.StatusRunning{}, 1, 5},
		{"pause_from_running_same_stop_seq", jobfmt.StatusRunning{}, 0, jobfmt.StatusPaused{}, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jid := mkID(0x65)
			commits := []history.Commit{
				{LSN: 1, Data: encode(1, 0, recPut(keyspace.JobKey(jid), jid, specCross, tc.prev, tc.pSeq, 0))},
				{LSN: 2, Data: encode(2, 1, ctrlPut(true))},
				{LSN: 3, Data: encode(3, 2, recPut(keyspace.JobKey(jid), jid, specCross, tc.next, tc.nSeq, tc.nRows))},
			}
			shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.MetaID, 2: shardmap.MetaID, 3: shardmap.MetaID}
			res, err := check.CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if hasInv(res.Violations(), "OP-4", "") {
				t.Fatalf("%s falsely triggered OP-4: %+v", tc.name, res.Violations())
			}
		})
	}
}
