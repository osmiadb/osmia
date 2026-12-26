package history

import (
	"bytes"
	"crypto/sha256"
	"encoding/json/v2"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

func mustEncodeJobCommit(t *testing.T, lsn logentry.LSN, jid ids.JobID, stmt string, idemKey opt.Val[string], idemVal []byte) Commit {
	t.Helper()
	rec := jobfmt.JobRecord{
		ID:            jid,
		Statement:     stmt,
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     ids.EpochMicros(1000 + lsn),
		StopSeq:       0,
		Owner: jobfmt.JobOwner{
			Origin:     jobfmt.OriginUser{},
			Roles:      []jobfmt.JobRole{{ID: opt.None[ids.ObjectID](), Name: "admin"}},
			Credential: jobfmt.TokenCredential{Name: "tok_ddl"},
		},
		Spec: jobfmt.DDLJobSpec{
			NamespaceID:    2,
			TableID:        10,
			CatalogVersion: ids.CatalogVersion(lsn),
		},
	}
	enc, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatalf("EncodeJobRecord: %v", err)
	}
	muts := []logentry.Mutation{
		logentry.TablePut{Key: keyspace.JobKey(jid), Value: enc},
	}
	if key, has := idemKey.Get(); has {
		prefix, perr := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
		if perr != nil {
			t.Fatalf("IdempotencyKeyPrefix: %v", perr)
		}
		muts = append(muts, logentry.TablePut{
			Key:   append(prefix, key...),
			Value: idemVal,
		})
	}
	data, err := logentry.EncodeEntry(logentry.Entry{
		LSN:            lsn,
		CatalogVersion: lsn,
		LeaderTime:     time.Unix(100, int64(lsn)).UTC(),
		Mutations:      muts,
	})
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	return Commit{LSN: lsn, Data: data}
}

func TestJobHistoryRoundTripAndValidation(t *testing.T) {
	now := time.Date(2100, 1, 2, 3, 4, 5, 0, time.UTC)
	jid := "019512ef-0000-7000-8000-000000000011"
	recs := []JobRecord{
		{
			Seq:        0,
			PrefixMark: 1,
			Kind: JobStartInvokeRecord{
				CallID:                1,
				Worker:                0,
				Life:                  0,
				Protocol:              JobProtocolGRPC,
				Tenant:                opt.Some(TenantRef{Type: "public.h_tenant", ID: "t0"}),
				TokenName:             opt.Some("tok_ddl"),
				JWT:                   JWTCredential{TokenIssuerName: opt.Some("iss1"), Subject: opt.Some("sub1")},
				FenceTokenRef:         opt.Some("fence_ref_1"),
				SQL:                   "START JOB ALTER TABLE t ADD INDEX (k)",
				Params:                []Value{Int64Value(7)},
				IdempotencyKey:        opt.Some("idem-1"),
				IdempotencyTTLSeconds: opt.Some(int64(60)),
				Tag:                   opt.Some("m35.start"),
				DryRun:                false,
				SentAt:                opt.Some(now),
			},
		},
		{
			Seq:        1,
			PrefixMark: 2,
			Kind: JobStartEndRecord{
				CallID:   1,
				Worker:   0,
				Outcome:  OK,
				JobID:    opt.Some(jid),
				Replayed: false,
				EndedAt:  opt.Some(now.Add(time.Millisecond)),
			},
		},
		{
			Seq:        2,
			PrefixMark: 3,
			Kind: JobControlInvokeRecord{
				CallID:      2,
				Worker:      1,
				Life:        0,
				Protocol:    JobProtocolHTTPJSON,
				Action:      JobControlPause,
				TargetJobID: jid,
				TokenName:   opt.Some("tok_ddl"),
				SQL:         "PAUSE JOB '" + jid + "'",
				Tag:         opt.Some("m35.pause"),
				SentAt:      opt.Some(now.Add(2 * time.Millisecond)),
			},
		},
		{
			Seq:        3,
			PrefixMark: 4,
			Kind: JobControlEndRecord{
				CallID:  2,
				Worker:  1,
				Outcome: OK,
				State:   opt.Some("PAUSED"),
				Changed: true,
				EndedAt: opt.Some(now.Add(3 * time.Millisecond)),
			},
		},
	}

	var buf bytes.Buffer
	if err := WriteJobHistory(&buf, recs); err != nil {
		t.Fatalf("WriteJobHistory: %v", err)
	}
	first := buf.String()
	got, err := ReadJobHistory(bytes.NewBufferString(first))
	if err != nil {
		t.Fatalf("ReadJobHistory: %v", err)
	}
	if len(got) != len(recs) {
		t.Fatalf("ReadJobHistory len = %d, want %d", len(got), len(recs))
	}
	var buf2 bytes.Buffer
	if err := WriteJobHistory(&buf2, got); err != nil {
		t.Fatalf("second WriteJobHistory: %v", err)
	}
	if first != buf2.String() {
		t.Fatalf("non-deterministic round trip:\nfirst:\n%s\nsecond:\n%s", first, buf2.String())
	}

	// Unknown JSON member must be rejected.
	bad := strings.Replace(strings.Split(first, "\n")[0], `"dry_run":false,`, "", 1)
	bad = strings.TrimSuffix(bad, "}") + `,"extra_field":123}`
	var decoded JobRecord
	if err := json.Unmarshal([]byte(bad), &decoded, json.RejectUnknownMembers(true)); err == nil {
		t.Fatal("expected unknown field error")
	}

	// dry_run with idempotency key must be rejected.
	invalidDry := JobRecord{
		Seq:        0,
		PrefixMark: 1,
		Kind: JobStartInvokeRecord{
			CallID:         1,
			Protocol:       JobProtocolGRPC,
			SQL:            "START JOB ALTER TABLE t ADD INDEX (k)",
			DryRun:         true,
			IdempotencyKey: opt.Some("k"),
		},
	}
	if _, err := json.Marshal(invalidDry); err == nil {
		t.Fatal("expected dry_run + idempotency key validation error")
	}

	// Invalid control action must be rejected.
	invalidCtrl := JobRecord{
		Seq:        0,
		PrefixMark: 1,
		Kind: JobControlInvokeRecord{
			CallID:      1,
			Protocol:    JobProtocolGRPC,
			Action:      JobControlAction("DROP"),
			TargetJobID: jid,
			SQL:         "DROP JOB",
		},
	}
	if _, err := json.Marshal(invalidCtrl); err == nil {
		t.Fatal("expected invalid control action error")
	}
}

func TestJobHistoryCrashTruncationRecovery(t *testing.T) {
	j1, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000101")
	j2, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000102")
	j3, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000103")
	j4, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000104")

	full := []JobRecord{
		// Call 1: keyed StartJob whose reply is truncated before EndRecord.
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB ALTER TABLE t ADD INDEX (a)", IdempotencyKey: opt.Some("idem-a")}},
		// Call 2: unkeyed StartJob whose reply is truncated, uniquely matched by 0x06.
		{Seq: 1, PrefixMark: 2, Kind: JobStartInvokeRecord{CallID: 2, Protocol: JobProtocolGRPC, SQL: "START JOB ALTER TABLE t ADD INDEX (b)"}},
		// Call 3: dry_run StartJob truncated — must stay Unknown (never Fail).
		{Seq: 2, PrefixMark: 3, Kind: JobStartInvokeRecord{CallID: 3, Protocol: JobProtocolGRPC, SQL: "START JOB ALTER TABLE t ADD INDEX (c)", DryRun: true}},
		// Call 4: unkeyed StartJob with no matching commit — must stay Unknown (never Fail).
		{Seq: 3, PrefixMark: 4, Kind: JobStartInvokeRecord{CallID: 4, Protocol: JobProtocolGRPC, SQL: "START JOB ALTER TABLE t ADD INDEX (d)"}},
		// Call 5: unkeyed StartJob with two matching unclaimed 0x06 commits — ambiguous, stays Unknown with Candidates.
		{Seq: 4, PrefixMark: 5, Kind: JobStartInvokeRecord{CallID: 5, Protocol: JobProtocolGRPC, SQL: "START JOB ALTER TABLE t ADD INDEX (e)"}},
		// Call 6: ControlJob truncated — keeps TargetJobID and stays Unknown.
		{Seq: 5, PrefixMark: 6, Kind: JobControlInvokeRecord{CallID: 6, Protocol: JobProtocolGRPC, Action: JobControlKill, TargetJobID: j1.String(), SQL: "KILL JOB '" + j1.String() + "'"}},
		// End records past the crash mark (mark 10).
		{Seq: 6, PrefixMark: 10, Kind: JobStartEndRecord{CallID: 1, Outcome: OK, JobID: opt.Some(j1.String())}},
		{Seq: 7, PrefixMark: 11, Kind: JobStartEndRecord{CallID: 2, Outcome: OK, JobID: opt.Some(j2.String())}},
		{Seq: 8, PrefixMark: 12, Kind: JobControlEndRecord{CallID: 6, Outcome: OK, State: opt.Some("KILLED"), Changed: true}},
	}

	truncated := TruncateJobPrefix(full, 6)
	if len(truncated) != 6 {
		t.Fatalf("TruncateJobPrefix len = %d, want 6", len(truncated))
	}

	jb1 := j1.Bytes()
	commits := []Commit{
		mustEncodeJobCommit(t, 5, j1, "START JOB ALTER TABLE t ADD INDEX (a)", opt.Some("idem-a"), jb1[:]),
		mustEncodeJobCommit(t, 6, j2, "START JOB ALTER TABLE t ADD INDEX (b)", opt.None[string](), nil),
		mustEncodeJobCommit(t, 7, j3, "START JOB ALTER TABLE t ADD INDEX (e)", opt.None[string](), nil),
		mustEncodeJobCommit(t, 8, j4, "START JOB ALTER TABLE t ADD INDEX (e)", opt.None[string](), nil),
	}

	rec, err := RecoverJobHistory(truncated, commits, RecoverJobOptions{
		DecodeIdemJobID: func(v []byte) (ids.JobID, bool) {
			id, err := ids.JobIDFromBytes(v)
			return id, err == nil
		},
	})
	if err != nil {
		t.Fatalf("RecoverJobHistory: %v", err)
	}
	if len(rec.Starts) != 5 || len(rec.Controls) != 1 {
		t.Fatalf("recovered counts = (%d starts, %d controls), want (5, 1)", len(rec.Starts), len(rec.Controls))
	}

	// Call 1 recovered via 0x05 idempotency key.
	if r := rec.Starts[0]; r.Outcome != JobCallOutcomeOK || r.Source != JobRecoveryIdempotencyWAL || r.JobID != opt.Some(j1) || r.CommitLSN != opt.Some(logentry.LSN(5)) {
		t.Fatalf("call 1 = %+v, want OK via 0x05 j1 at LSN 5", r)
	}
	// Call 2 recovered via unique 0x06 job record.
	if r := rec.Starts[1]; r.Outcome != JobCallOutcomeOK || r.Source != JobRecoveryJobRecordWAL || r.JobID != opt.Some(j2) || r.CommitLSN != opt.Some(logentry.LSN(6)) {
		t.Fatalf("call 2 = %+v, want OK via 0x06 j2 at LSN 6", r)
	}
	// Call 3 (dry_run) stays Unknown, never Fail.
	if r := rec.Starts[2]; r.Outcome != JobCallOutcomeUnknown || r.JobID.IsSome() {
		t.Fatalf("call 3 (dry_run) = %+v, want Unknown with no job_id", r)
	}
	// Call 4 (unmatched) stays Unknown, never Fail.
	if r := rec.Starts[3]; r.Outcome != JobCallOutcomeUnknown || r.JobID.IsSome() {
		t.Fatalf("call 4 (unmatched) = %+v, want Unknown with no job_id", r)
	}
	// Call 5 (ambiguous) stays Unknown with both candidates.
	if r := rec.Starts[4]; r.Outcome != JobCallOutcomeUnknown || r.JobID.IsSome() || len(r.Candidates) != 2 {
		t.Fatalf("call 5 (ambiguous) = %+v, want Unknown with 2 candidates", r)
	}
	// Call 6 retains pre-send TargetJobID and stays Unknown.
	if c := rec.Controls[0]; c.Outcome != JobCallOutcomeUnknown || c.Invoke.TargetJobID != j1.String() {
		t.Fatalf("call 6 = %+v, want Unknown targeting %s", c, j1)
	}
	// Calls 1 and 2 carry WAL-reconciled CommittedJobID matching JobID.
	if rec.Starts[0].CommittedJobID != opt.Some(j1) || rec.Starts[1].CommittedJobID != opt.Some(j2) {
		t.Fatalf("CommittedJobIDs = (%v, %v), want (%v, %v)", rec.Starts[0].CommittedJobID, rec.Starts[1].CommittedJobID, j1, j2)
	}
}

func TestJobHistoryDMLSpecStopEventsAndCrashRecovery(t *testing.T) {
	now := time.Date(2100, 2, 3, 4, 5, 6, 0, time.UTC)
	sumA := sha256.Sum256([]byte("fence-token-a"))
	sumB := sha256.Sum256([]byte("fence-token-b"))
	digA, err := FenceTokenDigestFromSHA256(sumA)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := FenceTokenDigestFromSHA256([sha256.Size]byte{}); err == nil {
		t.Fatal("expected zero digest error")
	}
	if _, err := FenceTokenDigest("not-a-hex-digest").SHA256(); err == nil {
		t.Fatal("expected invalid hex digest error")
	}
	if _, err := FenceTokenDigest(strings.ToUpper(string(digA))).SHA256(); err == nil {
		t.Fatal("expected uppercase hex digest error")
	}

	j1, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000301")
	j2, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000302")
	j3, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000303")
	j4, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000304")
	j5, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000305")
	const tt ids.TenantTypeID = 100
	tn1 := keyspace.ForTenant(tt, "t1")
	tn2 := keyspace.ForTenant(tt, "t2")

	// Round-trip DML StartInvoke and StopEvent records.
	recs := []JobRecord{
		{
			Seq: 0, PrefixMark: 1,
			Kind: JobStartInvokeRecord{
				CallID: 1, Worker: 0, Life: 0, Protocol: JobProtocolGRPC,
				Tenant:            opt.Some(TenantRef{Type: "public.ws", ID: "t1"}),
				DMLSpec:           opt.Some(JobDMLSpec{Scope: JobDMLScopeSingleTenant, Kind: JobDMLUpdate, TargetTable: "public.items"}),
				RegistrationScope: opt.Some(JobRegistrationBoundTenant),
				BoundFenceDigest:  opt.Some(digA),
				SQL:               "START JOB UPDATE items SET v = $1",
				Params:            []Value{Int64Value(99)},
				IdempotencyKey:    opt.Some("shared-key"),
				SentAt:            opt.Some(now),
			},
		},
		{
			Seq: 1, PrefixMark: 2,
			Kind: JobStartInvokeRecord{
				CallID: 2, Worker: 0, Life: 0, Protocol: JobProtocolGRPC,
				Tenant:         opt.Some(TenantRef{Type: "public.ws", ID: "t2"}),
				DMLSpec:        opt.Some(JobDMLSpec{Scope: JobDMLScopeSingleTenant, Kind: JobDMLInsertSelect, TargetTable: "public.dst", SourceTable: opt.Some("public.src")}),
				SQL:            "START JOB INSERT INTO dst SELECT * FROM src",
				IdempotencyKey: opt.Some("shared-key"),
			},
		},
		{
			Seq: 2, PrefixMark: 3,
			Kind: JobStartInvokeRecord{
				CallID: 3, Worker: 0, Life: 0, Protocol: JobProtocolGRPC,
				Tenant:            opt.Some(TenantRef{Type: "public.ws", ID: "t1"}),
				DMLSpec:           opt.Some(JobDMLSpec{Scope: JobDMLScopeSingleTenant, Kind: JobDMLDelete, TargetTable: "public.items"}),
				RegistrationScope: opt.Some(JobRegistrationBoundTenant),
				BoundFenceDigest:  opt.Some(digA),
				SQL:               "START JOB DELETE FROM items WHERE v < 0",
			},
		},
		{
			Seq: 3, PrefixMark: 4,
			Kind: JobStartInvokeRecord{
				CallID: 4, Worker: 0, Life: 0, Protocol: JobProtocolGRPC,
				DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLScopeGlobal, Kind: JobDMLDelete, TargetTable: "public.gitems"}),
				SQL:     "START JOB DELETE FROM gitems",
			},
		},
		{
			Seq: 4, PrefixMark: 5,
			Kind: JobStopEventRecord{
				TargetJobID: j1.String(),
				Cause:       JobStopFence,
				StopSeq:     1,
				ShardID:     opt.Some("shard_1"),
				CommitLSN:   opt.Some(uint64(42)),
				AckAt:       opt.Some(now.Add(time.Second)),
			},
		},
		// Past crash boundary.
		{Seq: 5, PrefixMark: 10, Kind: JobStartEndRecord{CallID: 1, Outcome: OK, JobID: opt.Some(j1.String())}},
	}

	var buf bytes.Buffer
	if err := WriteJobHistory(&buf, recs); err != nil {
		t.Fatalf("WriteJobHistory: %v", err)
	}
	decoded, err := ReadJobHistory(&buf)
	if err != nil {
		t.Fatalf("ReadJobHistory: %v", err)
	}
	if len(decoded) != len(recs) {
		t.Fatalf("ReadJobHistory len = %d, want %d", len(decoded), len(recs))
	}

	// Reject invalid DML / registration-scope / stop-event shapes.
	invalid := []JobRecord{
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", RegistrationScope: opt.Some(JobRegistrationBoundTenant)}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", RegistrationScope: opt.Some(JobRegistrationUnbound), BoundFenceDigest: opt.Some(digA)}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", BoundFenceDigest: opt.Some(digA)}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLScopeGlobal, Kind: JobDMLUpdate, TargetTable: "t"}), RegistrationScope: opt.Some(JobRegistrationBoundTenant), BoundFenceDigest: opt.Some(digA)}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB INSERT INTO t SELECT * FROM s", DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLScopeGlobal, Kind: JobDMLInsertSelect, TargetTable: "t"})}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLScopeKind("BAD_SCOPE"), Kind: JobDMLUpdate, TargetTable: "t"})}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLScopeSingleTenant, Kind: JobDMLUpdate, TargetTable: "t"})}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", Tenant: opt.Some(TenantRef{Type: "ws", ID: "t1"}), DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLScopeGlobal, Kind: JobDMLUpdate, TargetTable: "t"})}},
		{Seq: 0, PrefixMark: 1, Kind: JobStopEventRecord{TargetJobID: j1.String(), Cause: JobStopCause("NOPE")}},
		{Seq: 0, PrefixMark: 1, Kind: JobStopEventRecord{TargetJobID: j1.String(), Cause: JobStopDrop, CommitLSN: opt.Some(uint64(0))}},
	}
	for i, bad := range invalid {
		if _, err := json.Marshal(bad); err == nil {
			t.Errorf("invalid case %d unexpectedly marshaled", i)
		}
	}

	// Build committed WAL frames for single-tenant 0x2a+0x2b+0x05, terminal 0x28,
	// global 0x06+0x2b(0x03), and a same-SQL decoy with a different fence digest.
	mustDMLCommit := func(lsn logentry.LSN, muts ...logentry.Mutation) Commit {
		data, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: now.Add(time.Duration(lsn)), Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		return Commit{LSN: lsn, Data: data}
	}
	makeDMLRec := func(jid ids.JobID, scope jobfmt.DMLScope, stmt jobfmt.DMLStatement, st jobfmt.JobStatus) []byte {
		b, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "",
			Status:        st,
			ProcessedRows: 0,
			StartedAt:     100,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          jobfmt.DMLJobSpec{Scope: scope, Statement: stmt, TargetTableID: 10, FrozenNow: 100},
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mustKey := func(k []byte, err error) []byte {
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	mustStmt := func(s string) []byte {
		b, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: s})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mustPayload := func(s string) []byte {
		b, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{RawSQL: s, Params: nil})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	jb1, jb2 := j1.Bytes(), j2.Bytes()
	commits := []Commit{
		// j1: tenant t1, keyed "shared-key", 0x2a + 0x2b(0x01,0x03) + 0x05.
		mustDMLCommit(10,
			logentry.TablePut{Key: mustKey(keyspace.ActiveDmlJobKey(tn1, j1)), Value: makeDMLRec(j1, jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1"}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: sumA}, LeaseEpoch: 1}, jobfmt.DMLUpdate{}, jobfmt.StatusRunning{})},
			logentry.TablePut{Key: mustKey(keyspace.JobPayloadKey(tn1, j1)), Value: mustPayload("START JOB UPDATE items SET v = $1")},
			logentry.TablePut{Key: mustKey(keyspace.JobStatementKey(tn1, j1)), Value: mustStmt("START JOB UPDATE items SET v = $1")},
			logentry.TablePut{Key: append(mustKey(keyspace.IdempotencyKeyPrefix(tn1)), "shared-key"...), Value: jb1[:]},
		),
		// j2: tenant t2, SAME idempotency key "shared-key", terminal 0x28.
		mustDMLCommit(11,
			logentry.TablePut{Key: mustKey(keyspace.TenantJobKey(tn2, j2)), Value: makeDMLRec(j2, jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t2"}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1}, jobfmt.DMLInsertSelect{Source: 11}, jobfmt.StatusSucceeded{FinishedAt: 200})},
			logentry.TablePut{Key: append(mustKey(keyspace.IdempotencyKeyPrefix(tn2)), "shared-key"...), Value: jb2[:]},
		),
		// j3: tenant t1 DELETE bound to sumA (matches call 3).
		mustDMLCommit(12,
			logentry.TablePut{Key: mustKey(keyspace.ActiveDmlJobKey(tn1, j3)), Value: makeDMLRec(j3, jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1"}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: sumA}, LeaseEpoch: 1}, jobfmt.DMLDelete{}, jobfmt.StatusRunning{})},
			logentry.TablePut{Key: mustKey(keyspace.JobStatementKey(tn1, j3)), Value: mustStmt("START JOB DELETE FROM items WHERE v < 0")},
		),
		// j4: tenant t1 DELETE with identical SQL but bound to sumB (must NOT match call 3!).
		mustDMLCommit(13,
			logentry.TablePut{Key: mustKey(keyspace.ActiveDmlJobKey(tn1, j4)), Value: makeDMLRec(j4, jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1"}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: sumB}, LeaseEpoch: 1}, jobfmt.DMLDelete{}, jobfmt.StatusRunning{})},
			logentry.TablePut{Key: mustKey(keyspace.JobStatementKey(tn1, j4)), Value: mustStmt("START JOB DELETE FROM items WHERE v < 0")},
		),
		// j5: global DML DELETE on 0x06 + 0x2b(0x03).
		mustDMLCommit(14,
			logentry.TablePut{Key: keyspace.JobKey(j5), Value: makeDMLRec(j5, jobfmt.DMLGlobal{LeaseEpoch: 2}, jobfmt.DMLDelete{}, jobfmt.StatusRunning{})},
			logentry.TablePut{Key: mustKey(keyspace.JobStatementKey(keyspace.NoTenant(), j5)), Value: mustStmt("START JOB DELETE FROM gitems")},
		),
	}

	truncated := TruncateJobPrefix(decoded, 5)
	rec, err := RecoverJobHistory(truncated, commits, RecoverJobOptions{
		DecodeIdemJobID: func(v []byte) (ids.JobID, bool) {
			id, err := ids.JobIDFromBytes(v)
			return id, err == nil
		},
		ResolveTenantType: func(name string) (ids.TenantTypeID, bool) {
			return tt, name == "public.ws"
		},
	})
	if err != nil {
		t.Fatalf("RecoverJobHistory: %v", err)
	}
	wantStarts := []struct {
		jobID ids.JobID
		src   JobRecoverySource
		lsn   logentry.LSN
	}{
		{j1, JobRecoveryIdempotencyWAL, 10},
		{j2, JobRecoveryIdempotencyWAL, 11},
		{j3, JobRecoveryJobRecordWAL, 12},
		{j5, JobRecoveryJobRecordWAL, 14},
	}
	if len(rec.Starts) != len(wantStarts) {
		t.Fatalf("len(rec.Starts) = %d, want %d", len(rec.Starts), len(wantStarts))
	}
	for i, w := range wantStarts {
		got := rec.Starts[i]
		if got.Outcome != JobCallOutcomeOK || got.JobID != opt.Some(w.jobID) || got.CommittedJobID != opt.Some(w.jobID) || got.Source != w.src || got.CommitLSN != opt.Some(w.lsn) {
			t.Errorf("start[%d] = %+v, want OK job=%s committed=%s src=%d lsn=%d", i, got, w.jobID, w.jobID, w.src, w.lsn)
		}
	}
	if len(rec.StopEvents) != 1 || rec.StopEvents[0].Cause != JobStopFence || rec.StopEvents[0].StopSeq != 1 || rec.StopEvents[0].CommitLSN != opt.Some(uint64(42)) {
		t.Fatalf("StopEvents = %+v, want 1 FENCE event at stop_seq 1 LSN 42", rec.StopEvents)
	}
}
