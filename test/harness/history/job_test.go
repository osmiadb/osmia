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
		LeaderTime:     ids.StampOf(time.Unix(100, int64(lsn)).UTC()),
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
	if _, err := ParseFenceTokenDigest("not-a-hex-digest"); err == nil {
		t.Fatal("expected invalid hex digest error")
	}
	if _, err := ParseFenceTokenDigest(strings.ToUpper(digA.String())); err == nil {
		t.Fatal("expected uppercase hex digest error")
	}
	if _, err := ParseFenceTokenDigest(strings.Repeat("0", sha256.Size*2)); err == nil {
		t.Fatal("expected all-zero hex digest error")
	}
	if parsed, err := ParseFenceTokenDigest(digA.String()); err != nil || parsed != digA || parsed.SHA256() != sumA || parsed.IsZero() {
		t.Fatalf("ParseFenceTokenDigest = (%+v, %v), want %+v", parsed, err, digA)
	}
	if !(FenceTokenDigest{}).IsZero() {
		t.Fatal("zero-value FenceTokenDigest must report IsZero")
	}

	j1, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000301")
	j2, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000302")
	j3, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000303")
	j4, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000304")
	j5, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000305")
	const tt ids.TenantTypeID = 100
	tn1 := keyspace.ForTenant(tt, "t1")
	tn2 := keyspace.ForTenant(tt, "t2")

	// Round-trip every sealed DML scope, statement, and registration variant.
	recs := []JobRecord{
		{
			Seq: 0, PrefixMark: 1,
			Kind: JobStartInvokeRecord{
				CallID: 1, Worker: 0, Life: 0, Protocol: JobProtocolGRPC,
				Tenant: opt.Some(TenantRef{Type: "public.ws", ID: "t1"}),
				DMLSpec: opt.Some(JobDMLSpec{
					Scope:       JobDMLSingleTenant{Registration: JobRegistrationBoundTenant{Digest: digA}},
					Statement:   JobDMLUpdate{},
					TargetTable: "public.items",
				}),
				SQL:            "START JOB UPDATE items SET v = $1",
				Params:         []Value{Int64Value(99)},
				IdempotencyKey: opt.Some("shared-key"),
				SentAt:         opt.Some(now),
			},
		},
		{
			Seq: 1, PrefixMark: 2,
			Kind: JobStartInvokeRecord{
				CallID: 2, Worker: 0, Life: 0, Protocol: JobProtocolGRPC,
				Tenant: opt.Some(TenantRef{Type: "public.ws", ID: "t2"}),
				DMLSpec: opt.Some(JobDMLSpec{
					Scope:       JobDMLSingleTenant{Registration: JobRegistrationUnbound{}},
					Statement:   JobDMLInsertSelect{SourceTable: "public.src"},
					TargetTable: "public.dst",
				}),
				SQL:            "START JOB INSERT INTO dst SELECT * FROM src",
				IdempotencyKey: opt.Some("shared-key"),
			},
		},
		{
			Seq: 2, PrefixMark: 3,
			Kind: JobStartInvokeRecord{
				CallID: 3, Worker: 0, Life: 0, Protocol: JobProtocolGRPC,
				Tenant: opt.Some(TenantRef{Type: "public.ws", ID: "t1"}),
				DMLSpec: opt.Some(JobDMLSpec{
					Scope:       JobDMLSingleTenant{Registration: JobRegistrationBoundTenant{Digest: digA}},
					Statement:   JobDMLDelete{},
					TargetTable: "public.items",
				}),
				SQL: "START JOB DELETE FROM items WHERE v < 0",
			},
		},
		{
			Seq: 3, PrefixMark: 4,
			Kind: JobStartInvokeRecord{
				CallID: 4, Worker: 0, Life: 0, Protocol: JobProtocolGRPC,
				DMLSpec: opt.Some(JobDMLSpec{
					Scope:       JobDMLGlobal{},
					Statement:   JobDMLDelete{},
					TargetTable: "public.gitems",
				}),
				SQL: "START JOB DELETE FROM gitems",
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

	// Cross-tenant sealed roundtrip.
	ctRec := JobRecord{
		Seq: 0, PrefixMark: 1,
		Kind: JobStartInvokeRecord{
			CallID: 9, Protocol: JobProtocolGRPC,
			DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLCrossTenant{}, Statement: JobDMLUpdate{}, TargetTable: "public.items"}),
			SQL:     "START JOB UPDATE items SET v = 1",
		},
	}
	ctJSON, err := json.Marshal(ctRec)
	if err != nil {
		t.Fatalf("marshal cross-tenant: %v", err)
	}
	var ctOut JobRecord
	if err := json.Unmarshal(ctJSON, &ctOut); err != nil {
		t.Fatalf("unmarshal cross-tenant: %v", err)
	}

	// Reject invalid sealed shapes on MarshalJSON.
	invalid := []JobRecord{
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", Tenant: opt.Some(TenantRef{Type: "ws", ID: "t1"}), DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLSingleTenant{Registration: JobRegistrationBoundTenant{Digest: FenceTokenDigest{}}}, Statement: JobDMLUpdate{}, TargetTable: "t"})}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB INSERT INTO t SELECT * FROM s", DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLGlobal{}, Statement: JobDMLInsertSelect{SourceTable: ""}, TargetTable: "t"})}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", DMLSpec: opt.Some(JobDMLSpec{Scope: nil, Statement: JobDMLUpdate{}, TargetTable: "t"})}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLGlobal{}, Statement: nil, TargetTable: "t"})}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLSingleTenant{}, Statement: JobDMLUpdate{}, TargetTable: "t"})}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", Tenant: opt.Some(TenantRef{Type: "ws", ID: "t1"}), DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLSingleTenant{}, Statement: JobDMLUpdate{}, TargetTable: "t"})}},
		{Seq: 0, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "START JOB UPDATE t SET x=1", Tenant: opt.Some(TenantRef{Type: "ws", ID: "t1"}), DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLGlobal{}, Statement: JobDMLUpdate{}, TargetTable: "t"})}},
		{Seq: 0, PrefixMark: 1, Kind: JobStopEventRecord{TargetJobID: j1.String(), Cause: JobStopCause("NOPE")}},
		{Seq: 0, PrefixMark: 1, Kind: JobStopEventRecord{TargetJobID: j1.String(), Cause: JobStopDrop, CommitLSN: opt.Some(uint64(0))}},
	}
	for i, bad := range invalid {
		if _, err := json.Marshal(bad); err == nil {
			t.Errorf("invalid case %d unexpectedly marshaled", i)
		}
	}

	// Reject malformed flat wire JSON payloads on UnmarshalJSON.
	badWire := []string{
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","registration_scope":"BOUND_TENANT","bound_fence_digest":"` + digA.String() + `"}`,
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","tenant":{"type":"ws","id":"t1"},"dml_spec":{"scope":"SINGLE_TENANT","kind":"UPDATE","target_table":"t"}}`,
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","tenant":{"type":"ws","id":"t1"},"dml_spec":{"scope":"SINGLE_TENANT","kind":"UPDATE","target_table":"t"},"registration_scope":"BOUND_TENANT"}`,
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","tenant":{"type":"ws","id":"t1"},"dml_spec":{"scope":"SINGLE_TENANT","kind":"UPDATE","target_table":"t"},"registration_scope":"UNBOUND","bound_fence_digest":"` + digA.String() + `"}`,
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","tenant":{"type":"ws","id":"t1"},"dml_spec":{"scope":"SINGLE_TENANT","kind":"UPDATE","target_table":"t"},"bound_fence_digest":"` + digA.String() + `"}`,
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","tenant":{"type":"ws","id":"t1"},"dml_spec":{"scope":"SINGLE_TENANT","kind":"UPDATE","target_table":"t"},"registration_scope":"BOUND_TENANT","bound_fence_digest":"` + strings.ToUpper(digA.String()) + `"}`,
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","tenant":{"type":"ws","id":"t1"},"dml_spec":{"scope":"SINGLE_TENANT","kind":"UPDATE","target_table":"t"},"registration_scope":"BOUND_TENANT","bound_fence_digest":"` + strings.Repeat("0", 64) + `"}`,
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","tenant":{"type":"ws","id":"t1"},"dml_spec":{"scope":"SINGLE_TENANT","kind":"UPDATE","target_table":"t"},"registration_scope":"BOUND_TENANT","bound_fence_digest":"not-hex"}`,
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","dml_spec":{"scope":"GLOBAL","kind":"UPDATE","target_table":"t"},"registration_scope":"BOUND_TENANT","bound_fence_digest":"` + digA.String() + `"}`,
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","dml_spec":{"scope":"GLOBAL","kind":"UPDATE","target_table":"t","source_table":"src"}}`,
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","dml_spec":{"scope":"GLOBAL","kind":"INSERT_SELECT","target_table":"t"}}`,
		`{"seq":0,"prefix_mark":1,"kind":"job_start_invoke","call_id":1,"protocol":"grpc","sql":"s","dml_spec":{"scope":"BAD_SCOPE","kind":"UPDATE","target_table":"t"}}`,
	}
	for i, raw := range badWire {
		var r JobRecord
		if err := json.Unmarshal([]byte(raw), &r, json.RejectUnknownMembers(true)); err == nil {
			t.Errorf("bad wire JSON %d unexpectedly unmarshaled: %s", i, raw)
		}
	}

	// Build committed WAL frames for single-tenant 0x2a+0x2b+0x05, terminal 0x28,
	// global 0x06+0x2b(0x03), and a same-SQL decoy with a different fence digest.
	mustDMLCommit := func(lsn logentry.LSN, muts ...logentry.Mutation) Commit {
		data, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(now.Add(time.Duration(lsn))), Mutations: muts})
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
			Spec:          jobfmt.DMLJobSpec{Scope: scope, Statement: stmt, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: 10, FrozenNow: 100},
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
		b, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{RawSQL: s, Params: nil, ReferencedTableIDs: nil})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	jb1, jb2 := j1.Bytes(), j2.Bytes()
	commits := []Commit{
		// j1: tenant t1, keyed "shared-key", 0x2a + 0x2b(0x01,0x03) + 0x05.
		mustDMLCommit(10,
			logentry.TablePut{Key: mustKey(keyspace.ActiveDmlJobKey(tn1, j1)), Value: makeDMLRec(j1, jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: sumA}, LeaseEpoch: 1, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, jobfmt.StatusRunning{})},
			logentry.TablePut{Key: mustKey(keyspace.JobPayloadKey(tn1, j1)), Value: mustPayload("START JOB UPDATE items SET v = $1")},
			logentry.TablePut{Key: mustKey(keyspace.JobStatementKey(tn1, j1)), Value: mustStmt("START JOB UPDATE items SET v = $1")},
			logentry.TablePut{Key: append(mustKey(keyspace.IdempotencyKeyPrefix(tn1)), "shared-key"...), Value: jb1[:]},
		),
		// j2: tenant t2, SAME idempotency key "shared-key", terminal 0x28.
		mustDMLCommit(11,
			logentry.TablePut{Key: mustKey(keyspace.TenantJobKey(tn2, j2)), Value: makeDMLRec(j2, jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t2", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false}, jobfmt.DMLInsertSelect{Source: 11, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, jobfmt.StatusSucceeded{FinishedAt: 200})},
			logentry.TablePut{Key: append(mustKey(keyspace.IdempotencyKeyPrefix(tn2)), "shared-key"...), Value: jb2[:]},
		),
		// j3: tenant t1 DELETE bound to sumA (matches call 3).
		mustDMLCommit(12,
			logentry.TablePut{Key: mustKey(keyspace.ActiveDmlJobKey(tn1, j3)), Value: makeDMLRec(j3, jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: sumA}, LeaseEpoch: 1, CredentialTenantBound: false}, jobfmt.DMLDelete{}, jobfmt.StatusRunning{})},
			logentry.TablePut{Key: mustKey(keyspace.JobStatementKey(tn1, j3)), Value: mustStmt("START JOB DELETE FROM items WHERE v < 0")},
		),
		// j4: tenant t1 DELETE with identical SQL but bound to sumB (must NOT match call 3!).
		mustDMLCommit(13,
			logentry.TablePut{Key: mustKey(keyspace.ActiveDmlJobKey(tn1, j4)), Value: makeDMLRec(j4, jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: sumB}, LeaseEpoch: 1, CredentialTenantBound: false}, jobfmt.DMLDelete{}, jobfmt.StatusRunning{})},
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

func TestRecoverJobHistoryCorruptRecordsOrderAndAmbiguity(t *testing.T) {
	const tt ids.TenantTypeID = 100
	tn := keyspace.ForTenant(tt, "t1")
	mustKey := func(k []byte, err error) []byte {
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	encodeCommit := func(lsn logentry.LSN, muts ...logentry.Mutation) Commit {
		data, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(time.Unix(100, 0).UTC()), Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		return Commit{LSN: lsn, Data: data}
	}
	makeRec := func(jid ids.JobID) []byte {
		b, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "",
			Status:        jobfmt.StatusRunning{},
			ProcessedRows: 0,
			StartedAt:     1,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLDelete{}, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: 10, FrozenNow: 1},
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	makeStmt := func(jid ids.JobID, sql string) logentry.Mutation {
		v, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: sql})
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: mustKey(keyspace.JobStatementKey(keyspace.NoTenant(), jid)), Value: v}
	}

	t.Run("corrupt_records_return_lsn_and_kind", func(t *testing.T) {
		jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000903")
		cases := []struct {
			name     string
			key      []byte
			wantKind string
		}{
			{"0x05_malformed", []byte{0x05, 0xff}, "0x05"},
			{"0x05_empty_key", mustKey(keyspace.IdempotencyKeyPrefix(tn)), "0x05"},
			{"0x06", keyspace.JobKey(jid), "0x06"},
			{"0x28", mustKey(keyspace.TenantJobKey(tn, jid)), "0x28"},
			{"0x2a", mustKey(keyspace.ActiveDmlJobKey(tn, jid)), "0x2a"},
			{"0x2b/01", mustKey(keyspace.JobPayloadKey(tn, jid)), "0x2b/01"},
			{"0x2b/02", mustKey(keyspace.JobRowCursorKey(tn, jid)), "0x2b/02"},
			{"0x2b/03", mustKey(keyspace.JobStatementKey(tn, jid)), "0x2b/03"},
			{"0x2b_unknown_subkey", append(mustKey(keyspace.JobDataPrefix(tn)), 0x99), "0x2b"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := RecoverJobHistory(nil, []Commit{encodeCommit(42, logentry.TablePut{Key: tc.key, Value: []byte("corrupt")})}, RecoverJobOptions{})
				if err == nil {
					t.Fatalf("%s: expected error for corrupt record", tc.name)
				}
				if !strings.Contains(err.Error(), "42") || !strings.Contains(err.Error(), tc.wantKind) {
					t.Fatalf("%s: error %q must name LSN 42 and kind %s", tc.name, err.Error(), tc.wantKind)
				}
			})
		}
	})

	t.Run("idem_link_order_independent", func(t *testing.T) {
		jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000902")
		const sql = "START JOB DELETE FROM g"
		pre := mustKey(keyspace.IdempotencyKeyPrefix(keyspace.NoTenant()))
		idem := logentry.TablePut{Key: append(pre, "k"...), Value: []byte{1}}
		job := logentry.TablePut{Key: keyspace.JobKey(jid), Value: makeRec(jid)}
		stmt := makeStmt(jid, sql)
		for name, muts := range map[string][]logentry.Mutation{
			"record_first":    {idem, job, stmt},
			"statement_first": {idem, stmt, job},
		} {
			t.Run(name, func(t *testing.T) {
				out, err := RecoverJobHistory(
					[]JobRecord{{Seq: 1, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: sql, IdempotencyKey: opt.Some("k")}}},
					[]Commit{encodeCommit(5, muts...)},
					RecoverJobOptions{},
				)
				if err != nil {
					t.Fatal(err)
				}
				if out.Starts[0].CommittedJobID != opt.Some(jid) || out.Starts[0].Source != JobRecoveryIdempotencyWAL {
					t.Fatalf("%s: got %+v, want CommittedJobID=%s via idempotency WAL", name, out.Starts[0], jid)
				}
			})
		}
	})

	t.Run("two_identical_calls_one_job_ambiguous", func(t *testing.T) {
		jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000901")
		const sql = "START JOB DELETE FROM g"
		c := encodeCommit(5, logentry.TablePut{Key: keyspace.JobKey(jid), Value: makeRec(jid)}, makeStmt(jid, sql))
		out, err := RecoverJobHistory(
			[]JobRecord{
				{Seq: 1, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: sql}},
				{Seq: 2, PrefixMark: 2, Kind: JobStartInvokeRecord{CallID: 2, Protocol: JobProtocolGRPC, SQL: sql}},
			},
			[]Commit{c},
			RecoverJobOptions{},
		)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range out.Starts {
			if s.CommittedJobID.IsSome() || s.JobID.IsSome() || s.Outcome != JobCallOutcomeUnknown {
				t.Errorf("call %d claimed job ambiguously: %+v", s.Invoke.CallID, s)
			}
			if len(s.Candidates) != 1 || s.Candidates[0] != jid {
				t.Errorf("call %d candidates = %v, want [%s]", s.Invoke.CallID, s.Candidates, jid)
			}
		}
	})

	t.Run("bipartite_asymmetric_ambiguity", func(t *testing.T) {
		j1, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000911")
		j2, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000912")
		c1 := encodeCommit(5, logentry.TablePut{Key: keyspace.JobKey(j1), Value: makeRec(j1)}, makeStmt(j1, "START JOB DELETE FROM a"))
		c2 := encodeCommit(6, logentry.TablePut{Key: keyspace.JobKey(j2), Value: makeRec(j2)}, makeStmt(j2, "START JOB DELETE FROM b"))
		out, err := RecoverJobHistory(
			[]JobRecord{
				{Seq: 1, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: "ANY"}},
				{Seq: 2, PrefixMark: 2, Kind: JobStartInvokeRecord{CallID: 2, Protocol: JobProtocolGRPC, SQL: "START JOB DELETE FROM a"}},
			},
			[]Commit{c1, c2},
			RecoverJobOptions{MatchStatement: func(wireSQL, storedStmt string) bool {
				return wireSQL == "ANY" || wireSQL == storedStmt
			}},
		)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range out.Starts {
			if s.CommittedJobID.IsSome() || s.JobID.IsSome() {
				t.Errorf("call %d should not claim uniquely: %+v", s.Invoke.CallID, s)
			}
		}
		if len(out.Starts[0].Candidates) != 2 || len(out.Starts[1].Candidates) != 1 || out.Starts[1].Candidates[0] != j1 {
			t.Errorf("candidates = (%v, %v), want (len 2, [%s])", out.Starts[0].Candidates, out.Starts[1].Candidates, j1)
		}
	})

	t.Run("reused_idem_key_and_unkeyed_exclusion", func(t *testing.T) {
		j1, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000921")
		j2, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000922")
		const sql = "START JOB DELETE FROM g"
		pre := mustKey(keyspace.IdempotencyKeyPrefix(keyspace.NoTenant()))
		// J1 (key k, answered), J2 (key k reused after TTL expiry, reply lost),
		// and an unkeyed call with identical SQL that never committed.
		commits := []Commit{
			encodeCommit(10,
				logentry.TablePut{Key: keyspace.JobKey(j1), Value: makeRec(j1)},
				makeStmt(j1, sql),
				logentry.TablePut{Key: append(bytes.Clone(pre), "k"...), Value: []byte{1}},
			),
			encodeCommit(20,
				logentry.TablePut{Key: keyspace.JobKey(j2), Value: makeRec(j2)},
				makeStmt(j2, sql),
				logentry.TablePut{Key: append(bytes.Clone(pre), "k"...), Value: []byte{2}},
			),
		}
		recs := []JobRecord{
			{Seq: 1, PrefixMark: 1, Kind: JobStartInvokeRecord{CallID: 1, Protocol: JobProtocolGRPC, SQL: sql, IdempotencyKey: opt.Some("k")}},
			{Seq: 2, PrefixMark: 2, Kind: JobStartEndRecord{CallID: 1, Outcome: OK, JobID: opt.Some(j1.String())}},
			{Seq: 3, PrefixMark: 3, Kind: JobStartInvokeRecord{CallID: 2, Protocol: JobProtocolGRPC, SQL: sql, IdempotencyKey: opt.Some("k")}},
			{Seq: 4, PrefixMark: 4, Kind: JobStartInvokeRecord{CallID: 3, Protocol: JobProtocolGRPC, SQL: sql}},
		}
		out, err := RecoverJobHistory(recs, commits, RecoverJobOptions{})
		if err != nil {
			t.Fatalf("RecoverJobHistory: %v", err)
		}
		if len(out.Starts) != 3 {
			t.Fatalf("len(Starts) = %d, want 3", len(out.Starts))
		}
		// Call 1 (answered) keeps J1.
		if s := out.Starts[0]; s.Outcome != JobCallOutcomeOK || s.CommittedJobID != opt.Some(j1) {
			t.Errorf("call 1 = %+v, want OK committed=%s", s, j1)
		}
		// Call 2 (reused key, reply lost) sees both J1 and J2 as candidates and does not claim J1.
		if s := out.Starts[1]; s.Outcome != JobCallOutcomeUnknown || s.JobID.IsSome() || s.CommittedJobID.IsSome() || len(s.Candidates) != 2 {
			t.Errorf("call 2 = %+v, want Unknown with 2 candidates and no claimed job", s)
		}
		// Call 3 (unkeyed, never committed) must not claim keyed job J2.
		if s := out.Starts[2]; s.Outcome != JobCallOutcomeUnknown || s.JobID.IsSome() || s.CommittedJobID.IsSome() || len(s.Candidates) != 0 {
			t.Errorf("call 3 = %+v, want Unknown with no candidates and no claimed job", s)
		}
	})

	t.Run("nil_registration_scope_does_not_match_bound_job", func(t *testing.T) {
		sum := sha256.Sum256([]byte("fence-token-r2"))
		jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000931")
		const sql = "START JOB UPDATE items SET v = 1"
		b, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "",
			Status:        jobfmt.StatusRunning{},
			ProcessedRows: 0,
			StartedAt:     1,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec: jobfmt.DMLJobSpec{
				Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: sum}, LeaseEpoch: 1, CredentialTenantBound: false},
				Statement:         jobfmt.DMLUpdate{},
				TargetNamespaceID: opt.None[ids.ObjectID](),
				TargetTableID:     10,
				FrozenNow:         1,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		stmtVal, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: sql})
		if err != nil {
			t.Fatal(err)
		}
		c := encodeCommit(10,
			logentry.TablePut{Key: mustKey(keyspace.ActiveDmlJobKey(tn, jid)), Value: b},
			logentry.TablePut{Key: mustKey(keyspace.JobStatementKey(tn, jid)), Value: stmtVal},
		)
		out, err := RecoverJobHistory(
			[]JobRecord{{
				Seq: 1, PrefixMark: 1,
				Kind: JobStartInvokeRecord{
					CallID: 1, Protocol: JobProtocolGRPC, SQL: sql,
					Tenant:  opt.Some(TenantRef{Type: "public.ws", ID: "t1"}),
					DMLSpec: opt.Some(JobDMLSpec{Scope: JobDMLSingleTenant{}, Statement: JobDMLUpdate{}, TargetTable: "items"}),
				},
			}},
			[]Commit{c},
			RecoverJobOptions{ResolveTenantType: func(name string) (ids.TenantTypeID, bool) { return tt, name == "public.ws" }},
		)
		if err != nil {
			t.Fatal(err)
		}
		if s := out.Starts[0]; s.Outcome != JobCallOutcomeUnknown || s.CommittedJobID.IsSome() || s.JobID.IsSome() {
			t.Fatalf("nil registration scope unexpectedly matched bound job: %+v", s)
		}
	})
}
