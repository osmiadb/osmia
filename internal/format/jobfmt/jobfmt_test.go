package jobfmt_test

import (
	"bytes"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/proto"
)

func mustJobID(tb testing.TB, s string) ids.JobID {
	tb.Helper()
	id, err := ids.ParseJobID(s)
	if err != nil {
		tb.Fatal(err)
	}
	return id
}

func baseDDLRecord(tb testing.TB) jobfmt.JobRecord {
	tb.Helper()
	return jobfmt.JobRecord{
		ID:            mustJobID(tb, "019512ef-0000-7000-8000-000000000011"),
		Statement:     "START JOB ALTER TABLE public.users ADD INDEX (email)",
		State:         jobfmt.JobStateRunning,
		ProcessedRows: 42,
		StartedAt:     ids.EpochMicros(1700000000_000000),
		FinishedAt:    opt.None[ids.EpochMicros](),
		StopSeq:       3,
		Owner: jobfmt.JobOwner{
			Kind:             jobfmt.JobOwnerUser,
			MigrationVersion: opt.None[uint64](),
			Roles: []jobfmt.JobRole{
				{ID: 10, Name: "schema_mgr"},
				{ID: 0, Name: "admin"},
			},
			Credential: jobfmt.TokenCredential{Name: "deploy_token"},
		},
		Failure: opt.None[jobfmt.JobFailure](),
		Spec: jobfmt.DDLJobSpec{
			NamespaceID:    1,
			TableID:        7,
			CatalogVersion: 15,
		},
	}
}

func TestCheckedTenantTypePrefix(t *testing.T) {
	for _, tc := range []struct {
		name    string
		id      ids.TenantTypeID
		want    uint16
		wantErr bool
	}{
		{name: "no tenant type", id: ids.NoTenantType, want: 0},
		{name: "minimum tenant type", id: 1, want: 1},
		{name: "max uint16", id: math.MaxUint16, want: math.MaxUint16},
		{name: "max uint16 plus 1", id: math.MaxUint16 + 1, wantErr: true},
		{name: "keyspace MaxTenantTypeID", id: keyspace.MaxTenantTypeID, wantErr: true},
		{name: "max uint64", id: math.MaxUint64, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := jobfmt.CheckedTenantTypePrefix(tc.id)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("CheckedTenantTypePrefix(%d) = %d, want error", tc.id, got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("CheckedTenantTypePrefix(%d) = (%d, %v), want (%d, nil)", tc.id, got, err, tc.want)
			}
		})
	}
}

func TestJobRecordRoundTripAndDiscardUnknown(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*jobfmt.JobRecord)
	}{
		{name: "running user token", mutate: func(*jobfmt.JobRecord) {}},
		{
			name: "paused migration no credential",
			mutate: func(r *jobfmt.JobRecord) {
				r.State = jobfmt.JobStatePaused
				r.Owner = jobfmt.JobOwner{
					Kind:             jobfmt.JobOwnerMigration,
					MigrationVersion: opt.Some(uint64(42)),
					Roles:            nil,
					Credential:       jobfmt.NoCredential{},
				}
			},
		},
		{
			name: "succeeded jwt credential",
			mutate: func(r *jobfmt.JobRecord) {
				r.State = jobfmt.JobStateSucceeded
				r.FinishedAt = opt.Some(ids.EpochMicros(1700000100_000000))
				r.Owner.Credential = jobfmt.JWTCredential{IssuerName: "okta", Subject: "user-123"}
			},
		},
		{
			name: "killed",
			mutate: func(r *jobfmt.JobRecord) {
				r.State = jobfmt.JobStateKilled
				r.FinishedAt = opt.Some(ids.EpochMicros(1700000200_000000))
			},
		},
		{
			name: "ddl failed with reason",
			mutate: func(r *jobfmt.JobRecord) {
				r.State = jobfmt.JobStateFailed
				r.FinishedAt = opt.Some(ids.EpochMicros(1700000300_000000))
				r.Failure = opt.Some(jobfmt.JobFailure{
					Reason:  reasons.UniqueViolation,
					Message: "unique constraint violated during backfill",
				})
			},
		},
		{
			name: "ddl failed with code-only zero reason",
			mutate: func(r *jobfmt.JobRecord) {
				r.State = jobfmt.JobStateFailed
				r.FinishedAt = opt.Some(ids.EpochMicros(1700000400_000000))
				r.Failure = opt.Some(jobfmt.JobFailure{
					Reason:  reasons.Error{},
					Message: "permission denied during backfill",
				})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := baseDDLRecord(t)
			tc.mutate(&rec)
			b, err := jobfmt.EncodeJobRecord(rec)
			if err != nil {
				t.Fatalf("EncodeJobRecord: %v", err)
			}
			got, err := jobfmt.DecodeJobRecord(b)
			if err != nil {
				t.Fatalf("DecodeJobRecord: %v", err)
			}
			if !reflect.DeepEqual(got, rec) {
				t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, rec)
			}
			again, err := jobfmt.EncodeJobRecord(got)
			if err != nil || !bytes.Equal(b, again) {
				t.Fatalf("re-encode not deterministic: err=%v len=%d vs %d", err, len(again), len(b))
			}

			// Unknown trailing protobuf field (field number 99, wire type 0) is discarded.
			withUnknown := append(bytes.Clone(b), 0x98, 0x06, 0x2a)
			gotUnknown, err := jobfmt.DecodeJobRecord(withUnknown)
			if err != nil || !reflect.DeepEqual(gotUnknown, rec) {
				t.Fatalf("DecodeJobRecord with unknown field = (%+v, %v), want %+v", gotUnknown, err, rec)
			}
		})
	}
}

func TestJobRecordValidationAndNoSecretLeak(t *testing.T) {
	t.Run("encode rejections", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*jobfmt.JobRecord)
			secret string
		}{
			{name: "zero job ID", mutate: func(r *jobfmt.JobRecord) { r.ID = ids.JobID{} }},
			{name: "empty statement", mutate: func(r *jobfmt.JobRecord) { r.Statement = "" }},
			{name: "oversized statement", mutate: func(r *jobfmt.JobRecord) { r.Statement = strings.Repeat("a", jobfmt.MaxStatementBytes+1) }},
			{name: "invalid utf8 statement", mutate: func(r *jobfmt.JobRecord) { r.Statement = "bad-\xff" }, secret: "bad-"},
			{name: "nil spec", mutate: func(r *jobfmt.JobRecord) { r.Spec = nil }},
			{name: "zero namespace ID", mutate: func(r *jobfmt.JobRecord) {
				r.Spec = jobfmt.DDLJobSpec{NamespaceID: 0, TableID: 7, CatalogVersion: 1}
			}},
			{name: "zero table ID", mutate: func(r *jobfmt.JobRecord) {
				r.Spec = jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 0, CatalogVersion: 1}
			}},
			{name: "invalid state", mutate: func(r *jobfmt.JobRecord) { r.State = 99 }},
			{name: "running with finished_at", mutate: func(r *jobfmt.JobRecord) { r.FinishedAt = opt.Some(ids.EpochMicros(1)) }},
			{name: "succeeded without finished_at", mutate: func(r *jobfmt.JobRecord) { r.State = jobfmt.JobStateSucceeded }},
			{name: "ddl failed without finished_at", mutate: func(r *jobfmt.JobRecord) {
				r.State = jobfmt.JobStateFailed
				r.Failure = opt.Some(jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "m"})
			}},
			{name: "ddl failed without failure", mutate: func(r *jobfmt.JobRecord) {
				r.State = jobfmt.JobStateFailed
				r.FinishedAt = opt.Some(ids.EpochMicros(1))
			}},
			{name: "running with failure", mutate: func(r *jobfmt.JobRecord) {
				r.Failure = opt.Some(jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "m"})
			}},
			{name: "code-only non-zero reason", mutate: func(r *jobfmt.JobRecord) {
				r.State = jobfmt.JobStateFailed
				r.FinishedAt = opt.Some(ids.EpochMicros(1))
				r.Failure = opt.Some(jobfmt.JobFailure{Reason: reasons.PermissionDenied, Message: "denied"})
			}},
			{name: "oversized failure message", mutate: func(r *jobfmt.JobRecord) {
				r.State = jobfmt.JobStateFailed
				r.FinishedAt = opt.Some(ids.EpochMicros(1))
				r.Failure = opt.Some(jobfmt.JobFailure{Reason: reasons.InvalidValue, Message: strings.Repeat("s", jobfmt.MaxFailureMessageBytes+1)})
			}, secret: "sssss"},
			{name: "user owner with migration version", mutate: func(r *jobfmt.JobRecord) { r.Owner.MigrationVersion = opt.Some(uint64(1)) }},
			{name: "migration owner without version", mutate: func(r *jobfmt.JobRecord) { r.Owner.Kind = jobfmt.JobOwnerMigration }},
			{name: "nil credential", mutate: func(r *jobfmt.JobRecord) { r.Owner.Credential = nil }},
			{name: "empty role name", mutate: func(r *jobfmt.JobRecord) { r.Owner.Roles = []jobfmt.JobRole{{ID: 1, Name: ""}} }},
			{name: "oversized jwt subject", mutate: func(r *jobfmt.JobRecord) {
				r.Owner.Credential = jobfmt.JWTCredential{IssuerName: "idp", Subject: strings.Repeat("x", jobfmt.MaxSubjectBytes+1)}
			}, secret: "xxxxx"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rec := baseDDLRecord(t)
				tc.mutate(&rec)
				_, err := jobfmt.EncodeJobRecord(rec)
				if err == nil {
					t.Fatalf("EncodeJobRecord succeeded, want error")
				}
				if tc.secret != "" && strings.Contains(err.Error(), tc.secret) {
					t.Fatalf("error %q leaked input text %q", err.Error(), tc.secret)
				}
			})
		}
	})

	t.Run("decode rejections", func(t *testing.T) {
		if _, err := jobfmt.DecodeJobRecord(make([]byte, jobfmt.MaxRecordBytes+1)); err == nil {
			t.Error("DecodeJobRecord accepted oversized payload")
		}
		id := mustJobID(t, "019512ef-0000-7000-8000-000000000022").Bytes()
		badMsgs := []struct {
			name string
			msg  *internalv1.JobRecord
		}{
			{
				name: "missing owner",
				msg: &internalv1.JobRecord{
					JobId:     id[:],
					Statement: "START JOB ALTER TABLE t ADD INDEX (a)",
					State:     internalv1.JobState_JOB_STATE_RUNNING,
					Spec:      &internalv1.JobRecord_Ddl{Ddl: &internalv1.DDLJobSpec{NamespaceId: 1, TableId: 2}},
				},
			},
			{
				name: "missing spec",
				msg: &internalv1.JobRecord{
					JobId:     id[:],
					Statement: "START JOB ALTER TABLE t ADD INDEX (a)",
					State:     internalv1.JobState_JOB_STATE_RUNNING,
					Owner:     &internalv1.JobOwner{Kind: internalv1.JobOwnerKind_JOB_OWNER_KIND_USER},
				},
			},
			{
				name: "unknown failure reason",
				msg: &internalv1.JobRecord{
					JobId:            id[:],
					Statement:        "START JOB ALTER TABLE t ADD INDEX (a)",
					State:            internalv1.JobState_JOB_STATE_FAILED,
					FinishedAtMicros: new(int64(5)),
					Owner:            &internalv1.JobOwner{Kind: internalv1.JobOwnerKind_JOB_OWNER_KIND_USER},
					Failure:          &internalv1.JobFailure{Reason: "NO_SUCH_REASON", Message: "boom"},
					Spec:             &internalv1.JobRecord_Ddl{Ddl: &internalv1.DDLJobSpec{NamespaceId: 1, TableId: 2}},
				},
			},
		}
		for _, tc := range badMsgs {
			raw, err := proto.Marshal(tc.msg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := jobfmt.DecodeJobRecord(raw); err == nil {
				t.Errorf("%s: DecodeJobRecord succeeded, want error", tc.name)
			}
		}
	})
}

func TestJobProgressRoundTripAndValidation(t *testing.T) {
	id := mustJobID(t, "019512ef-0000-7000-8000-000000000033")
	cases := []struct {
		name string
		p    jobfmt.JobProgress
	}{
		{
			name: "not started",
			p:    jobfmt.JobProgress{JobID: id, StopSeq: 1, ProcessedRows: 0, Cursor: jobfmt.CursorNotStarted{}},
		},
		{
			name: "after row global",
			p: jobfmt.JobProgress{
				JobID:         id,
				StopSeq:       2,
				ProcessedRows: 10,
				Cursor:        jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: []byte{0x01, 0x02}},
			},
		},
		{
			name: "after row tenant",
			p: jobfmt.JobProgress{
				JobID:         id,
				StopSeq:       3,
				ProcessedRows: 20,
				Cursor:        jobfmt.CursorAfterRow{TenantID: opt.Some("acme_1.a:b-2"), PrimaryKey: []byte{0x03}},
			},
		},
		{
			name: "after tenant",
			p: jobfmt.JobProgress{
				JobID:         id,
				StopSeq:       4,
				ProcessedRows: 30,
				Cursor:        jobfmt.CursorAfterTenant{TenantID: "beta"},
			},
		},
		{
			name: "bucket done max",
			p: jobfmt.JobProgress{
				JobID:         id,
				StopSeq:       5,
				ProcessedRows: 40,
				Cursor:        jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := jobfmt.EncodeJobProgress(tc.p)
			if err != nil {
				t.Fatalf("EncodeJobProgress: %v", err)
			}
			got, err := jobfmt.DecodeJobProgress(b)
			if err != nil {
				t.Fatalf("DecodeJobProgress: %v", err)
			}
			if !reflect.DeepEqual(got, tc.p) {
				t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, tc.p)
			}
			withUnknown := append(bytes.Clone(b), 0x98, 0x06, 0x01)
			gotUnknown, err := jobfmt.DecodeJobProgress(withUnknown)
			if err != nil || !reflect.DeepEqual(gotUnknown, tc.p) {
				t.Fatalf("DecodeJobProgress with unknown field = (%+v, %v), want %+v", gotUnknown, err, tc.p)
			}
		})
	}

	// Returned PrimaryKey slice must be detached from input buffer.
	srcPK := []byte{0xaa, 0xbb}
	b, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         id,
		StopSeq:       0,
		ProcessedRows: 0,
		Cursor:        jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: srcPK},
	})
	if err != nil {
		t.Fatal(err)
	}
	srcPK[0] = 0xff
	got, err := jobfmt.DecodeJobProgress(b)
	if err != nil {
		t.Fatal(err)
	}
	if pk := got.Cursor.(jobfmt.CursorAfterRow).PrimaryKey; !bytes.Equal(pk, []byte{0xaa, 0xbb}) {
		t.Fatalf("PrimaryKey aliased caller buffer: %x", pk)
	}

	// Rejections.
	bad := []struct {
		name   string
		p      jobfmt.JobProgress
		secret string
	}{
		{name: "zero job ID", p: jobfmt.JobProgress{JobID: ids.JobID{}, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorNotStarted{}}},
		{name: "nil cursor", p: jobfmt.JobProgress{JobID: id, StopSeq: 0, ProcessedRows: 0, Cursor: nil}},
		{name: "empty primary key", p: jobfmt.JobProgress{JobID: id, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: nil}}},
		{name: "oversized primary key", p: jobfmt.JobProgress{JobID: id, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: make([]byte, jobfmt.MaxPrimaryKeyBytes+1)}}},
		{name: "present empty tenant_id", p: jobfmt.JobProgress{JobID: id, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterRow{TenantID: opt.Some(""), PrimaryKey: []byte{1}}}},
		{name: "invalid tenant byte", p: jobfmt.JobProgress{JobID: id, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterTenant{TenantID: "secret/tenant"}}, secret: "secret/tenant"},
		{name: "oversized tenant_id", p: jobfmt.JobProgress{JobID: id, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterTenant{TenantID: strings.Repeat("a", jobfmt.MaxTenantIDBytes+1)}}},
		{name: "bucket out of range", p: jobfmt.JobProgress{JobID: id, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount}}},
	}
	for _, tc := range bad {
		_, err := jobfmt.EncodeJobProgress(tc.p)
		if err == nil {
			t.Errorf("%s: EncodeJobProgress succeeded, want error", tc.name)
			continue
		}
		if tc.secret != "" && strings.Contains(err.Error(), tc.secret) {
			t.Errorf("%s: error %q leaked tenant ID", tc.name, err.Error())
		}
	}
	if _, err := jobfmt.DecodeJobProgress(make([]byte, jobfmt.MaxProgressBytes+1)); err == nil {
		t.Error("DecodeJobProgress accepted oversized payload")
	}
	if _, err := jobfmt.DecodeJobProgress([]byte{}); err == nil {
		t.Error("DecodeJobProgress accepted empty bytes")
	}
	idBytes := id.Bytes()
	rawEmptyTenant, err := proto.Marshal(&internalv1.JobProgressRecord{
		JobId: idBytes[:],
		Cursor: &internalv1.JobProgressRecord_AfterRow{
			AfterRow: &internalv1.CursorAfterRow{
				TenantId:   new(""),
				PrimaryKey: []byte{1},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobfmt.DecodeJobProgress(rawEmptyTenant); err == nil {
		t.Error("DecodeJobProgress accepted present empty tenant_id")
	}
	// Missing cursor oneof must be rejected.
	rawNoCursor, err := proto.Marshal(&internalv1.JobProgressRecord{JobId: idBytes[:]})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobfmt.DecodeJobProgress(rawNoCursor); err == nil {
		t.Error("DecodeJobProgress accepted missing cursor")
	}
}
