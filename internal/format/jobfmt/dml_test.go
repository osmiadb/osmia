package jobfmt_test

import (
	"bytes"
	"crypto/sha256"
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/proto"
)

func baseDMLRecord(t *testing.T, spec jobfmt.DMLJobSpec) jobfmt.JobRecord {
	t.Helper()
	return jobfmt.JobRecord{
		ID:            mustJobID(t, "019512ef-0000-7000-8000-000000000077"),
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 5,
		StartedAt:     ids.EpochMicros(1000),
		StopSeq:       2,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          spec,
	}
}

func TestDMLJobRecordRoundTripAndSummaryParity(t *testing.T) {
	digest := sha256.Sum256([]byte("fence-secret"))
	tn := jobfmt.JobTenantRef{TypeID: 1, ID: "acme"}

	cases := []struct {
		name string
		rec  jobfmt.JobRecord
	}{
		{
			name: "single tenant bound running",
			rec: baseDMLRecord(t, jobfmt.DMLJobSpec{
				Scope:             jobfmt.DMLScopeSingleTenant,
				RegistrationScope: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: digest},
				StatementKind:     jobfmt.DMLStmtUpdate,
				TargetTableID:     10,
				SourceTableID:     opt.None[ids.ObjectID](),
				Tenant:            opt.Some(tn),
				FrozenNow:         ids.EpochMicros(999),
				LeaseEpoch:        ids.LeaseEpoch(3),
			}),
		},
		{
			name: "global insert select failed without finished_at",
			rec: func() jobfmt.JobRecord {
				r := baseDMLRecord(t, jobfmt.DMLJobSpec{
					Scope:             jobfmt.DMLScopeGlobal,
					RegistrationScope: jobfmt.DMLRegistrationUnbound{},
					StatementKind:     jobfmt.DMLStmtInsertSelect,
					TargetTableID:     10,
					SourceTableID:     opt.Some(ids.ObjectID(11)),
					Tenant:            opt.None[jobfmt.JobTenantRef](),
					FrozenNow:         ids.EpochMicros(500),
					LeaseEpoch:        ids.LeaseEpoch(4),
				})
				r.Status = jobfmt.StatusFailed{
					FinishedAt:   opt.None[ids.EpochMicros](),
					Failure:      jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"},
					FailedTenant: opt.None[jobfmt.JobTenantRef](),
				}
				return r
			}(),
		},
		{
			name: "cross tenant delete failed with failed_tenant",
			rec: func() jobfmt.JobRecord {
				r := baseDMLRecord(t, jobfmt.DMLJobSpec{
					Scope:             jobfmt.DMLScopeCrossTenant,
					RegistrationScope: jobfmt.DMLRegistrationUnbound{},
					StatementKind:     jobfmt.DMLStmtDelete,
					TargetTableID:     20,
					SourceTableID:     opt.None[ids.ObjectID](),
					Tenant:            opt.None[jobfmt.JobTenantRef](),
					FrozenNow:         ids.EpochMicros(700),
					LeaseEpoch:        0,
				})
				r.Status = jobfmt.StatusFailed{
					FinishedAt:   opt.None[ids.EpochMicros](),
					Failure:      jobfmt.JobFailure{Reason: reasons.TenantFenced, Message: "tenant fenced"},
					FailedTenant: opt.Some(tn),
				}
				return r
			}(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := jobfmt.EncodeJobRecord(tc.rec)
			if err != nil {
				t.Fatalf("EncodeJobRecord: %v", err)
			}
			got, err := jobfmt.DecodeJobRecord(raw)
			if err != nil {
				t.Fatalf("DecodeJobRecord: %v", err)
			}
			if !reflect.DeepEqual(got, tc.rec) {
				t.Fatalf("round-trip mismatch:\ngot:  %#v\nwant: %#v", got, tc.rec)
			}
			sum, err := jobfmt.DecodeJobRecordSummary(raw)
			if err != nil {
				t.Fatalf("DecodeJobRecordSummary: %v", err)
			}
			if sum.ID != got.ID || sum.State != got.State() || sum.Kind != jobfmt.JobKindDML || sum.FinishedAt.IsSome() {
				t.Fatalf("summary mismatch: %+v", sum)
			}
		})
	}
}

func TestDMLJobRecordRejections(t *testing.T) {
	digest := sha256.Sum256([]byte("fence"))
	tn := jobfmt.JobTenantRef{TypeID: 1, ID: "acme"}
	validCross := jobfmt.DMLJobSpec{
		Scope:             jobfmt.DMLScopeCrossTenant,
		RegistrationScope: jobfmt.DMLRegistrationUnbound{},
		StatementKind:     jobfmt.DMLStmtDelete,
		TargetTableID:     20,
		SourceTableID:     opt.None[ids.ObjectID](),
		Tenant:            opt.None[jobfmt.JobTenantRef](),
		FrozenNow:         1,
		LeaseEpoch:        0,
	}
	cases := []struct {
		name string
		rec  jobfmt.JobRecord
	}{
		{"dml with non-empty statement", func() jobfmt.JobRecord {
			r := baseDMLRecord(t, validCross)
			r.Statement = "START JOB DELETE FROM t"
			return r
		}()},
		{"single tenant missing tenant", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLScopeSingleTenant, RegistrationScope: jobfmt.DMLRegistrationUnbound{}, StatementKind: jobfmt.DMLStmtDelete, TargetTableID: 1,
			SourceTableID: opt.None[ids.ObjectID](), Tenant: opt.None[jobfmt.JobTenantRef](), FrozenNow: 0, LeaseEpoch: 0,
		})},
		{"global with tenant", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLScopeGlobal, RegistrationScope: jobfmt.DMLRegistrationUnbound{}, StatementKind: jobfmt.DMLStmtDelete, TargetTableID: 1,
			SourceTableID: opt.None[ids.ObjectID](), Tenant: opt.Some(tn), FrozenNow: 0, LeaseEpoch: 0,
		})},
		{"insert select missing source", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLScopeGlobal, RegistrationScope: jobfmt.DMLRegistrationUnbound{}, StatementKind: jobfmt.DMLStmtInsertSelect, TargetTableID: 1,
			SourceTableID: opt.None[ids.ObjectID](), Tenant: opt.None[jobfmt.JobTenantRef](), FrozenNow: 0, LeaseEpoch: 0,
		})},
		{"update with source", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLScopeGlobal, RegistrationScope: jobfmt.DMLRegistrationUnbound{}, StatementKind: jobfmt.DMLStmtUpdate, TargetTableID: 1,
			SourceTableID: opt.Some(ids.ObjectID(2)), Tenant: opt.None[jobfmt.JobTenantRef](), FrozenNow: 0, LeaseEpoch: 0,
		})},
		{"bound tenant on cross tenant", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLScopeCrossTenant, RegistrationScope: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: digest}, StatementKind: jobfmt.DMLStmtDelete, TargetTableID: 1,
			SourceTableID: opt.None[ids.ObjectID](), Tenant: opt.None[jobfmt.JobTenantRef](), FrozenNow: 0, LeaseEpoch: 0,
		})},
		{"bound tenant zero digest", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLScopeSingleTenant, RegistrationScope: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: [32]byte{}}, StatementKind: jobfmt.DMLStmtDelete, TargetTableID: 1,
			SourceTableID: opt.None[ids.ObjectID](), Tenant: opt.Some(tn), FrozenNow: 0, LeaseEpoch: 0,
		})},
		{"cross tenant non-zero lease epoch", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLScopeCrossTenant, RegistrationScope: jobfmt.DMLRegistrationUnbound{}, StatementKind: jobfmt.DMLStmtDelete, TargetTableID: 1,
			SourceTableID: opt.None[ids.ObjectID](), Tenant: opt.None[jobfmt.JobTenantRef](), FrozenNow: 0, LeaseEpoch: 1,
		})},
		{"dml failed with finished_at", func() jobfmt.JobRecord {
			r := baseDMLRecord(t, validCross)
			r.Status = jobfmt.StatusFailed{FinishedAt: opt.Some(ids.EpochMicros(5)), Failure: jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "x"}, FailedTenant: opt.None[jobfmt.JobTenantRef]()}
			return r
		}()},
		{"failed_tenant on single tenant dml", func() jobfmt.JobRecord {
			r := baseDMLRecord(t, jobfmt.DMLJobSpec{
				Scope: jobfmt.DMLScopeSingleTenant, RegistrationScope: jobfmt.DMLRegistrationUnbound{}, StatementKind: jobfmt.DMLStmtDelete, TargetTableID: 1,
				SourceTableID: opt.None[ids.ObjectID](), Tenant: opt.Some(tn), FrozenNow: 0, LeaseEpoch: 0,
			})
			r.Status = jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: jobfmt.JobFailure{Reason: reasons.TenantFenced, Message: "x"}, FailedTenant: opt.Some(tn)}
			return r
		}()},
		{"failed_tenant on ddl", func() jobfmt.JobRecord {
			r := baseDDLRecord(t)
			r.Status = jobfmt.StatusFailed{FinishedAt: opt.Some(ids.EpochMicros(5)), Failure: jobfmt.JobFailure{Reason: reasons.TenantFenced, Message: "x"}, FailedTenant: opt.Some(tn)}
			return r
		}()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := jobfmt.EncodeJobRecord(tc.rec); err == nil {
				t.Fatalf("EncodeJobRecord accepted invalid case %q", tc.name)
			}
		})
	}

	// Wire-level decode rejection for failed_tenant on RUNNING cross-tenant DML
	// and unbound scope carrying bound_fence_token_sha256.
	validRaw, err := jobfmt.EncodeJobRecord(baseDMLRecord(t, validCross))
	if err != nil {
		t.Fatal(err)
	}
	var pb internalv1.JobRecord
	if err := proto.Unmarshal(validRaw, &pb); err != nil {
		t.Fatal(err)
	}
	pb.FailedTenant = &internalv1.FailedTenantRef{TenantTypeId: 1, TenantId: "acme"}
	badFT, err := proto.Marshal(&pb)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobfmt.DecodeJobRecord(badFT); err == nil {
		t.Error("DecodeJobRecord accepted failed_tenant on RUNNING job")
	}
	if _, err := jobfmt.DecodeJobRecordSummary(badFT); err == nil {
		t.Error("DecodeJobRecordSummary accepted failed_tenant on RUNNING job")
	}
}

func TestJobDataValueCodecsRoundTripAndLimits(t *testing.T) {
	payload := jobfmt.DMLExecPayload{
		RawSQL: "START JOB UPDATE public.t SET x = $x WHERE y = $y",
		Params: []jobfmt.NamedParamValue{
			{Name: "x", ValueBytes: []byte{0x08, 0x00}},
			{Name: "y", ValueBytes: []byte{0x18, 0x07}},
		},
	}
	encP, err := jobfmt.EncodeDMLExecPayload(payload)
	if err != nil {
		t.Fatal(err)
	}
	gotP, err := jobfmt.DecodeDMLExecPayload(encP)
	if err != nil || !reflect.DeepEqual(gotP, payload) {
		t.Fatalf("DMLExecPayload round-trip = (%#v, %v), want %#v", gotP, err, payload)
	}
	if _, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL: "SELECT 1",
		Params: []jobfmt.NamedParamValue{{Name: "b", ValueBytes: []byte{1}}, {Name: "a", ValueBytes: []byte{1}}},
	}); err == nil {
		t.Error("EncodeDMLExecPayload accepted unsorted params")
	}
	if _, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL: "SELECT 1",
		Params: []jobfmt.NamedParamValue{{Name: "a", ValueBytes: nil}},
	}); err == nil {
		t.Error("EncodeDMLExecPayload accepted empty param value bytes")
	}
	if _, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL: "SELECT 1",
		Params: []jobfmt.NamedParamValue{{Name: "big", ValueBytes: bytes.Repeat([]byte{1}, jobfmt.MaxParamsBytes+1)}},
	}); err == nil {
		t.Error("EncodeDMLExecPayload accepted params exceeding MaxParamsBytes")
	}

	cur := jobfmt.JobRowCursor{StopSeq: 9, ProcessedRows: 42, PrimaryKey: []byte{0x01, 0x02}}
	encC, err := jobfmt.EncodeJobRowCursor(cur)
	if err != nil {
		t.Fatal(err)
	}
	gotC, err := jobfmt.DecodeJobRowCursor(encC)
	if err != nil || !reflect.DeepEqual(gotC, cur) {
		t.Fatalf("JobRowCursor round-trip = (%#v, %v), want %#v", gotC, err, cur)
	}
	if _, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 0, ProcessedRows: 0, PrimaryKey: make([]byte, jobfmt.MaxPrimaryKeyBytes+1)}); err == nil {
		t.Error("EncodeJobRowCursor accepted oversized primary key")
	}

	stmt := jobfmt.JobStatement{Statement: "START JOB UPDATE public.t SET x = ? WHERE y = ?"}
	encS, err := jobfmt.EncodeJobStatement(stmt)
	if err != nil {
		t.Fatal(err)
	}
	gotS, err := jobfmt.DecodeJobStatement(encS)
	if err != nil || gotS != stmt {
		t.Fatalf("JobStatement round-trip = (%#v, %v), want %#v", gotS, err, stmt)
	}
	if _, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: ""}); err == nil {
		t.Error("EncodeJobStatement accepted empty statement")
	}
	if _, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: strings.Repeat("a", jobfmt.MaxStatementBytes+1)}); err == nil {
		t.Error("EncodeJobStatement accepted oversized statement")
	}
}
