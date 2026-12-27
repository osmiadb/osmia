package jobfmt_test

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/encoding/protowire"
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
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 42,
		StartedAt:     ids.EpochMicros(1700000000_000000),
		StopSeq:       3,
		Owner: jobfmt.JobOwner{
			Origin: jobfmt.OriginUser{},
			Roles: []jobfmt.JobRole{
				{ID: opt.Some(ids.ObjectID(42)), Name: "schema_mgr"},
				{ID: opt.None[ids.ObjectID](), Name: "admin"},
			},
			Credential: jobfmt.TokenCredential{Name: "deploy_token"},
		},
		Spec: jobfmt.DDLJobSpec{
			NamespaceID:    1,
			TableID:        7,
			CatalogVersion: 15,
		},
	}
}

func validDDLProto(id [16]byte) *internalv1.JobRecord {
	return &internalv1.JobRecord{
		JobId:     id[:],
		Statement: "START JOB ALTER TABLE t ADD INDEX (a)",
		State:     internalv1.JobState_JOB_STATE_RUNNING,
		Owner:     &internalv1.JobOwner{Kind: internalv1.JobOwnerKind_JOB_OWNER_KIND_USER},
		Spec:      &internalv1.JobRecord_Ddl{Ddl: &internalv1.DDLJobSpec{NamespaceId: 1, TableId: 2}},
	}
}

func TestJobRecordRoundTripAndDiscardUnknown(t *testing.T) {
	cases := []struct {
		name      string
		mutate    func(*jobfmt.JobRecord)
		wantState jobfmt.JobState
		wantKind  jobfmt.JobOwnerKind
	}{
		{
			name:      "running user token",
			mutate:    func(*jobfmt.JobRecord) {},
			wantState: jobfmt.JobStateRunning,
			wantKind:  jobfmt.JobOwnerUser,
		},
		{
			name: "paused migration no credential",
			mutate: func(r *jobfmt.JobRecord) {
				r.Status = jobfmt.StatusPaused{}
				r.Owner = jobfmt.JobOwner{
					Origin:     jobfmt.OriginMigration{Version: 42},
					Roles:      nil,
					Credential: jobfmt.NoCredential{},
				}
			},
			wantState: jobfmt.JobStatePaused,
			wantKind:  jobfmt.JobOwnerMigration,
		},
		{
			name: "migration version zero preserves wire presence",
			mutate: func(r *jobfmt.JobRecord) {
				r.Owner.Origin = jobfmt.OriginMigration{Version: 0}
			},
			wantState: jobfmt.JobStateRunning,
			wantKind:  jobfmt.JobOwnerMigration,
		},
		{
			name: "succeeded jwt credential",
			mutate: func(r *jobfmt.JobRecord) {
				r.Status = jobfmt.StatusSucceeded{FinishedAt: ids.EpochMicros(1700000100_000000)}
				r.Owner.Credential = jobfmt.JWTCredential{IssuerName: "okta", Subject: "user-123"}
			},
			wantState: jobfmt.JobStateSucceeded,
			wantKind:  jobfmt.JobOwnerUser,
		},
		{
			name: "killed",
			mutate: func(r *jobfmt.JobRecord) {
				r.Status = jobfmt.StatusKilled{FinishedAt: ids.EpochMicros(1700000200_000000)}
			},
			wantState: jobfmt.JobStateKilled,
			wantKind:  jobfmt.JobOwnerUser,
		},
		{
			name: "ddl failed with reason",
			mutate: func(r *jobfmt.JobRecord) {
				r.Status = jobfmt.StatusFailed{
					FinishedAt: opt.Some(ids.EpochMicros(1700000300_000000)),
					Failure: jobfmt.JobFailure{
						Reason:  reasons.UniqueViolation,
						Message: "unique constraint violated during backfill",
					},
					FailedTenant: opt.None[jobfmt.JobTenantRef](),
				}
			},
			wantState: jobfmt.JobStateFailed,
			wantKind:  jobfmt.JobOwnerUser,
		},
		{
			name: "ddl failed with code-only zero reason",
			mutate: func(r *jobfmt.JobRecord) {
				r.Status = jobfmt.StatusFailed{
					FinishedAt: opt.Some(ids.EpochMicros(1700000400_000000)),
					Failure: jobfmt.JobFailure{
						Reason:  reasons.Error{},
						Message: "permission denied during backfill",
					},
					FailedTenant: opt.None[jobfmt.JobTenantRef](),
				}
			},
			wantState: jobfmt.JobStateFailed,
			wantKind:  jobfmt.JobOwnerUser,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := baseDDLRecord(t)
			tc.mutate(&rec)
			if rec.State() != tc.wantState {
				t.Fatalf("rec.State() = %v, want %v", rec.State(), tc.wantState)
			}
			if rec.Owner.Kind() != tc.wantKind {
				t.Fatalf("rec.Owner.Kind() = %v, want %v", rec.Owner.Kind(), tc.wantKind)
			}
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

func TestJobRecordAllReasonsRoundTripAndRejectCodeOnly(t *testing.T) {
	id := mustJobID(t, "019512ef-0000-7000-8000-000000000023").Bytes()
	var withReason, codeOnly int
	for _, r := range reasons.All() {
		if r.Reason() != "" {
			withReason++
			t.Run("roundtrip/"+r.Reason(), func(t *testing.T) {
				rec := baseDDLRecord(t)
				rec.Status = jobfmt.StatusFailed{
					FinishedAt:   opt.Some(ids.EpochMicros(1000)),
					Failure:      jobfmt.JobFailure{Reason: r, Message: "failed"},
					FailedTenant: opt.None[jobfmt.JobTenantRef](),
				}
				b, err := jobfmt.EncodeJobRecord(rec)
				if err != nil {
					t.Fatalf("EncodeJobRecord(%s): %v", r.Reason(), err)
				}
				got, err := jobfmt.DecodeJobRecord(b)
				if err != nil {
					t.Fatalf("DecodeJobRecord(%s): %v", r.Reason(), err)
				}
				st, ok := got.Status.(jobfmt.StatusFailed)
				if !ok || st.Failure.Reason != r {
					t.Fatalf("decoded status = %#v, want StatusFailed with reason %s", got.Status, r.Reason())
				}
			})
			continue
		}
		codeOnly++
		t.Run("reject_code_only/"+r.IdentName(), func(t *testing.T) {
			rec := baseDDLRecord(t)
			rec.Status = jobfmt.StatusFailed{
				FinishedAt:   opt.Some(ids.EpochMicros(1000)),
				Failure:      jobfmt.JobFailure{Reason: r, Message: "failed"},
				FailedTenant: opt.None[jobfmt.JobTenantRef](),
			}
			if _, err := jobfmt.EncodeJobRecord(rec); err == nil {
				t.Fatalf("EncodeJobRecord accepted code-only reason %s", r.IdentName())
			}
			msg := validDDLProto(id)
			msg.State = internalv1.JobState_JOB_STATE_FAILED
			msg.FinishedAtMicros = new(int64(1000))
			msg.Failure = &internalv1.JobFailure{Reason: r.IdentName(), Message: "failed"}
			raw, err := proto.Marshal(msg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := jobfmt.DecodeJobRecord(raw); err == nil {
				t.Fatalf("DecodeJobRecord accepted code-only reason %q", r.IdentName())
			}
		})
	}
	if withReason == 0 || codeOnly == 0 {
		t.Fatalf("unexpected reasons partition: withReason=%d codeOnly=%d", withReason, codeOnly)
	}
	if r, ok := reasons.Parse("NO_SUCH_REASON"); ok {
		t.Fatalf("reasons.Parse accepted unknown reason: %+v", r)
	}
	if r, ok := reasons.Parse(""); ok {
		t.Fatalf("reasons.Parse accepted empty reason: %+v", r)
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
			{name: "nil status", mutate: func(r *jobfmt.JobRecord) { r.Status = nil }},
			{name: "ddl failed without finished_at", mutate: func(r *jobfmt.JobRecord) {
				r.Status = jobfmt.StatusFailed{
					FinishedAt:   opt.None[ids.EpochMicros](),
					Failure:      jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "m"},
					FailedTenant: opt.None[jobfmt.JobTenantRef](),
				}
			}},
			{name: "code-only non-zero reason", mutate: func(r *jobfmt.JobRecord) {
				r.Status = jobfmt.StatusFailed{
					FinishedAt:   opt.Some(ids.EpochMicros(1)),
					Failure:      jobfmt.JobFailure{Reason: reasons.PermissionDenied, Message: "denied"},
					FailedTenant: opt.None[jobfmt.JobTenantRef](),
				}
			}},
			{name: "oversized failure message", mutate: func(r *jobfmt.JobRecord) {
				r.Status = jobfmt.StatusFailed{
					FinishedAt:   opt.Some(ids.EpochMicros(1)),
					Failure:      jobfmt.JobFailure{Reason: reasons.InvalidValue, Message: strings.Repeat("s", jobfmt.MaxFailureMessageBytes+1)},
					FailedTenant: opt.None[jobfmt.JobTenantRef](),
				}
			}, secret: "sssss"},
			{name: "nil owner origin", mutate: func(r *jobfmt.JobRecord) { r.Owner.Origin = nil }},
			{name: "nil credential", mutate: func(r *jobfmt.JobRecord) { r.Owner.Credential = nil }},
			{name: "some zero role ID", mutate: func(r *jobfmt.JobRecord) {
				r.Owner.Roles = []jobfmt.JobRole{{ID: opt.Some(ids.ObjectID(0)), Name: "admin"}}
			}},
			{name: "empty role name", mutate: func(r *jobfmt.JobRecord) {
				r.Owner.Roles = []jobfmt.JobRole{{ID: opt.Some(ids.ObjectID(1)), Name: ""}}
			}},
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

	t.Run("zero helpers on nil interfaces", func(t *testing.T) {
		var rec jobfmt.JobRecord
		if rec.State() != 0 {
			t.Fatalf("zero JobRecord.State() = %v, want 0", rec.State())
		}
		if rec.Owner.Kind() != 0 {
			t.Fatalf("zero JobOwner.Kind() = %v, want 0", rec.Owner.Kind())
		}
	})

	t.Run("decode rejections", func(t *testing.T) {
		if _, err := jobfmt.DecodeJobRecord(make([]byte, jobfmt.MaxRecordBytes+1)); err == nil {
			t.Error("DecodeJobRecord accepted oversized payload")
		}
		if _, err := jobfmt.DecodeJobRecord([]byte{0xff, 0xff}); err == nil {
			t.Error("DecodeJobRecord accepted malformed protobuf")
		}
		id := mustJobID(t, "019512ef-0000-7000-8000-000000000022").Bytes()
		var unknownCredField []byte
		unknownCredField = protowire.AppendTag(unknownCredField, 3, protowire.VarintType)
		unknownCredField = protowire.AppendVarint(unknownCredField, 1)
		unknownCred := &internalv1.JobCredential{}
		unknownCred.ProtoReflect().SetUnknown(unknownCredField)

		badMsgs := []struct {
			name   string
			mutate func(*internalv1.JobRecord)
		}{
			{name: "zero job id", mutate: func(m *internalv1.JobRecord) { m.JobId = make([]byte, 16) }},
			{name: "short job id", mutate: func(m *internalv1.JobRecord) { m.JobId = id[:15] }},
			{name: "empty statement", mutate: func(m *internalv1.JobRecord) { m.Statement = "" }},
			{name: "oversized statement", mutate: func(m *internalv1.JobRecord) { m.Statement = strings.Repeat("a", jobfmt.MaxStatementBytes+1) }},
			{name: "unspecified state", mutate: func(m *internalv1.JobRecord) { m.State = internalv1.JobState_JOB_STATE_UNSPECIFIED }},
			{name: "unknown state enum", mutate: func(m *internalv1.JobRecord) { m.State = internalv1.JobState(99) }},
			{name: "missing spec", mutate: func(m *internalv1.JobRecord) { m.Spec = nil }},
			{name: "ddl zero namespace id", mutate: func(m *internalv1.JobRecord) {
				m.Spec = &internalv1.JobRecord_Ddl{Ddl: &internalv1.DDLJobSpec{NamespaceId: 0, TableId: 2}}
			}},
			{name: "ddl zero table id", mutate: func(m *internalv1.JobRecord) {
				m.Spec = &internalv1.JobRecord_Ddl{Ddl: &internalv1.DDLJobSpec{NamespaceId: 1, TableId: 0}}
			}},
			{name: "missing owner", mutate: func(m *internalv1.JobRecord) { m.Owner = nil }},
			{name: "unspecified owner kind", mutate: func(m *internalv1.JobRecord) { m.Owner.Kind = internalv1.JobOwnerKind_JOB_OWNER_KIND_UNSPECIFIED }},
			{name: "unknown owner kind", mutate: func(m *internalv1.JobRecord) { m.Owner.Kind = internalv1.JobOwnerKind(99) }},
			{name: "user owner with migration version", mutate: func(m *internalv1.JobRecord) { m.Owner.MigrationVersion = new(uint64(1)) }},
			{name: "user owner with migration version zero", mutate: func(m *internalv1.JobRecord) { m.Owner.MigrationVersion = new(uint64(0)) }},
			{name: "migration owner without migration version", mutate: func(m *internalv1.JobRecord) { m.Owner.Kind = internalv1.JobOwnerKind_JOB_OWNER_KIND_MIGRATION }},
			{name: "empty role name", mutate: func(m *internalv1.JobRecord) { m.Owner.Roles = []*internalv1.JobRole{{RoleId: 1, Name: ""}} }},
			{name: "oversized role name", mutate: func(m *internalv1.JobRecord) {
				m.Owner.Roles = []*internalv1.JobRole{{RoleId: 1, Name: strings.Repeat("r", jobfmt.MaxIdentityNameBytes+1)}}
			}},
			{name: "unknown credential oneof", mutate: func(m *internalv1.JobRecord) { m.Owner.Credential = unknownCred }},
			{name: "empty token credential name", mutate: func(m *internalv1.JobRecord) {
				m.Owner.Credential = &internalv1.JobCredential{Kind: &internalv1.JobCredential_TokenName{TokenName: ""}}
			}},
			{name: "empty jwt issuer name", mutate: func(m *internalv1.JobRecord) {
				m.Owner.Credential = &internalv1.JobCredential{Kind: &internalv1.JobCredential_Jwt{Jwt: &internalv1.JobJWTCredential{IssuerName: "", Subject: "s"}}}
			}},
			{name: "oversized jwt subject", mutate: func(m *internalv1.JobRecord) {
				m.Owner.Credential = &internalv1.JobCredential{Kind: &internalv1.JobCredential_Jwt{Jwt: &internalv1.JobJWTCredential{IssuerName: "idp", Subject: strings.Repeat("x", jobfmt.MaxSubjectBytes+1)}}}
			}},
			{name: "running with finished_at", mutate: func(m *internalv1.JobRecord) { m.FinishedAtMicros = new(int64(5)) }},
			{name: "running with failure", mutate: func(m *internalv1.JobRecord) {
				m.Failure = &internalv1.JobFailure{Reason: reasons.InvalidValue.Reason(), Message: "m"}
			}},
			{name: "paused with finished_at", mutate: func(m *internalv1.JobRecord) {
				m.State = internalv1.JobState_JOB_STATE_PAUSED
				m.FinishedAtMicros = new(int64(5))
			}},
			{name: "paused with failure", mutate: func(m *internalv1.JobRecord) {
				m.State = internalv1.JobState_JOB_STATE_PAUSED
				m.Failure = &internalv1.JobFailure{Reason: reasons.InvalidValue.Reason(), Message: "m"}
			}},
			{name: "succeeded without finished_at", mutate: func(m *internalv1.JobRecord) { m.State = internalv1.JobState_JOB_STATE_SUCCEEDED }},
			{name: "succeeded with failure", mutate: func(m *internalv1.JobRecord) {
				m.State = internalv1.JobState_JOB_STATE_SUCCEEDED
				m.FinishedAtMicros = new(int64(5))
				m.Failure = &internalv1.JobFailure{Reason: reasons.InvalidValue.Reason(), Message: "m"}
			}},
			{name: "ddl failed without finished_at", mutate: func(m *internalv1.JobRecord) {
				m.State = internalv1.JobState_JOB_STATE_FAILED
				m.Failure = &internalv1.JobFailure{Reason: reasons.InvalidValue.Reason(), Message: "m"}
			}},
			{name: "ddl failed without failure", mutate: func(m *internalv1.JobRecord) {
				m.State = internalv1.JobState_JOB_STATE_FAILED
				m.FinishedAtMicros = new(int64(5))
			}},
			{name: "unknown failure reason", mutate: func(m *internalv1.JobRecord) {
				m.State = internalv1.JobState_JOB_STATE_FAILED
				m.FinishedAtMicros = new(int64(5))
				m.Failure = &internalv1.JobFailure{Reason: "NO_SUCH_REASON", Message: "boom"}
			}},
			{name: "empty failure message", mutate: func(m *internalv1.JobRecord) {
				m.State = internalv1.JobState_JOB_STATE_FAILED
				m.FinishedAtMicros = new(int64(5))
				m.Failure = &internalv1.JobFailure{Reason: reasons.InvalidValue.Reason(), Message: ""}
			}},
			{name: "oversized failure message", mutate: func(m *internalv1.JobRecord) {
				m.State = internalv1.JobState_JOB_STATE_FAILED
				m.FinishedAtMicros = new(int64(5))
				m.Failure = &internalv1.JobFailure{Reason: reasons.InvalidValue.Reason(), Message: strings.Repeat("m", jobfmt.MaxFailureMessageBytes+1)}
			}},
			{name: "killed without finished_at", mutate: func(m *internalv1.JobRecord) { m.State = internalv1.JobState_JOB_STATE_KILLED }},
			{name: "killed with failure", mutate: func(m *internalv1.JobRecord) {
				m.State = internalv1.JobState_JOB_STATE_KILLED
				m.FinishedAtMicros = new(int64(5))
				m.Failure = &internalv1.JobFailure{Reason: reasons.InvalidValue.Reason(), Message: "m"}
			}},
		}
		t.Run("invalid utf8 statement", func(t *testing.T) {
			msg := validDDLProto(id)
			msg.Statement = ""
			raw, err := proto.Marshal(msg)
			if err != nil {
				t.Fatal(err)
			}
			raw = protowire.AppendTag(raw, 2, protowire.BytesType)
			raw = protowire.AppendString(raw, "bad-\xff")
			if _, err := jobfmt.DecodeJobRecord(raw); err == nil {
				t.Fatal("DecodeJobRecord accepted invalid UTF-8 statement")
			}
		})
		for _, tc := range badMsgs {
			t.Run(tc.name, func(t *testing.T) {
				msg := validDDLProto(id)
				tc.mutate(msg)
				raw, err := proto.Marshal(msg)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := jobfmt.DecodeJobRecord(raw); err == nil {
					t.Fatalf("DecodeJobRecord succeeded, want error")
				}
			})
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
			name: "after row tenant pk-free",
			p: jobfmt.JobProgress{
				JobID:         id,
				StopSeq:       3,
				ProcessedRows: 21,
				Cursor:        jobfmt.CursorAfterRow{TenantID: opt.Some("acme_1.a:b-2"), PrimaryKey: nil},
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

	// Encode rejections.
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

	// Raw-protobuf decode rejections.
	if _, err := jobfmt.DecodeJobProgress(make([]byte, jobfmt.MaxProgressBytes+1)); err == nil {
		t.Error("DecodeJobProgress accepted oversized payload")
	}
	if _, err := jobfmt.DecodeJobProgress([]byte{}); err == nil {
		t.Error("DecodeJobProgress accepted empty bytes")
	}
	if _, err := jobfmt.DecodeJobProgress([]byte{0xff, 0xff}); err == nil {
		t.Error("DecodeJobProgress accepted malformed protobuf")
	}
	idBytes := id.Bytes()
	badProgress := []struct {
		name string
		msg  *internalv1.JobProgressRecord
	}{
		{name: "zero job id", msg: &internalv1.JobProgressRecord{JobId: make([]byte, 16), Cursor: &internalv1.JobProgressRecord_NotStarted{NotStarted: &internalv1.CursorNotStarted{}}}},
		{name: "missing cursor", msg: &internalv1.JobProgressRecord{JobId: idBytes[:]}},
		{name: "after_row empty primary key", msg: &internalv1.JobProgressRecord{JobId: idBytes[:], Cursor: &internalv1.JobProgressRecord_AfterRow{AfterRow: &internalv1.CursorAfterRow{}}}},
		{name: "after_row oversized primary key", msg: &internalv1.JobProgressRecord{JobId: idBytes[:], Cursor: &internalv1.JobProgressRecord_AfterRow{AfterRow: &internalv1.CursorAfterRow{PrimaryKey: make([]byte, jobfmt.MaxPrimaryKeyBytes+1)}}}},
		{name: "after_row present empty tenant_id", msg: &internalv1.JobProgressRecord{JobId: idBytes[:], Cursor: &internalv1.JobProgressRecord_AfterRow{AfterRow: &internalv1.CursorAfterRow{TenantId: new(""), PrimaryKey: []byte{1}}}}},
		{name: "after_row invalid tenant byte", msg: &internalv1.JobProgressRecord{JobId: idBytes[:], Cursor: &internalv1.JobProgressRecord_AfterRow{AfterRow: &internalv1.CursorAfterRow{TenantId: new("bad/tenant"), PrimaryKey: []byte{1}}}}},
		{name: "after_tenant empty tenant_id", msg: &internalv1.JobProgressRecord{JobId: idBytes[:], Cursor: &internalv1.JobProgressRecord_AfterTenant{AfterTenant: &internalv1.CursorAfterTenant{}}}},
		{name: "after_tenant oversized tenant_id", msg: &internalv1.JobProgressRecord{JobId: idBytes[:], Cursor: &internalv1.JobProgressRecord_AfterTenant{AfterTenant: &internalv1.CursorAfterTenant{TenantId: strings.Repeat("a", jobfmt.MaxTenantIDBytes+1)}}}},
		{name: "after_tenant invalid tenant byte", msg: &internalv1.JobProgressRecord{JobId: idBytes[:], Cursor: &internalv1.JobProgressRecord_AfterTenant{AfterTenant: &internalv1.CursorAfterTenant{TenantId: "bad/tenant"}}}},
		{name: "bucket_done out of range", msg: &internalv1.JobProgressRecord{JobId: idBytes[:], Cursor: &internalv1.JobProgressRecord_BucketDone{BucketDone: &internalv1.CursorBucketDone{ThroughBucket: keyspace.BucketCount}}}},
	}
	for _, tc := range badProgress {
		t.Run("decode/"+tc.name, func(t *testing.T) {
			raw, err := proto.Marshal(tc.msg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := jobfmt.DecodeJobProgress(raw); err == nil {
				t.Fatalf("DecodeJobProgress succeeded, want error")
			}
		})
	}
}

func TestJobStateNamesAndTerminal(t *testing.T) {
	for _, tc := range []struct {
		state    jobfmt.JobState
		name     string
		ddl, dml bool
	}{
		{jobfmt.JobState(0), "", false, false},
		{jobfmt.JobStateRunning, "RUNNING", false, false},
		{jobfmt.JobStatePaused, "PAUSED", false, false},
		{jobfmt.JobStateSucceeded, "SUCCEEDED", true, true},
		{jobfmt.JobStateFailed, "FAILED", true, false},
		{jobfmt.JobStateKilled, "KILLED", true, true},
		{jobfmt.JobState(99), "", false, false},
	} {
		if got := tc.state.String(); got != tc.name {
			t.Errorf("JobState(%d).String() = %q, want %q", tc.state, got, tc.name)
		}
		if got := tc.state.IsTerminal(jobfmt.JobKindDDL); got != tc.ddl {
			t.Errorf("JobState(%d).IsTerminal(DDL) = %t, want %t", tc.state, got, tc.ddl)
		}
		if got := tc.state.IsTerminal(jobfmt.JobKindDML); got != tc.dml {
			t.Errorf("JobState(%d).IsTerminal(DML) = %t, want %t", tc.state, got, tc.dml)
		}
	}
}
