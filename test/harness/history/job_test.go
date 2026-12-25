package history

import (
	"bytes"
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
}
