package jobfmt_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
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
	tn := jobfmt.JobTenantRef{TypeID: 1, ID: "acme", TypeName: opt.None[string]()}

	cases := []struct {
		name string
		rec  jobfmt.JobRecord
	}{
		{
			name: "single tenant bound running",
			rec: baseDMLRecord(t, jobfmt.DMLJobSpec{
				Scope: jobfmt.DMLSingleTenant{
					Tenant:                tn,
					Registration:          jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: digest},
					LeaseEpoch:            ids.LeaseEpoch(3),
					CredentialTenantBound: true,
				},
				Statement:         jobfmt.DMLUpdate{},
				TargetNamespaceID: opt.Some(ids.ObjectID(1)),
				TargetTableID:     10,
				FrozenNow:         ids.EpochMicros(999),
			}),
		},
		{
			name: "global insert select failed without finished_at",
			rec: func() jobfmt.JobRecord {
				r := baseDMLRecord(t, jobfmt.DMLJobSpec{
					Scope:             jobfmt.DMLGlobal{LeaseEpoch: ids.LeaseEpoch(4)},
					Statement:         jobfmt.DMLInsertSelect{Source: ids.ObjectID(11), SourceNamespaceID: opt.Some(ids.ObjectID(2)), HasConflictUpdate: true},
					TargetNamespaceID: opt.Some(ids.ObjectID(1)),
					TargetTableID:     10,
					FrozenNow:         ids.EpochMicros(500),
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
					Scope:             jobfmt.DMLCrossTenant{},
					Statement:         jobfmt.DMLDelete{},
					TargetNamespaceID: opt.None[ids.ObjectID](),
					TargetTableID:     20,
					FrozenNow:         ids.EpochMicros(700),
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

func TestDMLJobSpecSlotTableIDs(t *testing.T) {
	base := jobfmt.DMLJobSpec{
		Scope:             jobfmt.DMLCrossTenant{},
		Statement:         jobfmt.DMLUpdate{},
		TargetNamespaceID: opt.None[ids.ObjectID](),
		TargetTableID:     20,
		FrozenNow:         0,
	}
	if got, err := base.SlotTableIDs(); err != nil || !reflect.DeepEqual(got, []ids.ObjectID{20}) {
		t.Fatalf("update SlotTableIDs = (%v, %v), want [20]", got, err)
	}
	insDesc := base
	insDesc.Statement = jobfmt.DMLInsertSelect{Source: 10, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}
	if got, err := insDesc.SlotTableIDs(); err != nil || !reflect.DeepEqual(got, []ids.ObjectID{10, 20}) {
		t.Fatalf("insert source<target SlotTableIDs = (%v, %v), want [10 20]", got, err)
	}
	insAsc := base
	insAsc.Statement = jobfmt.DMLInsertSelect{Source: 30, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}
	if got, err := insAsc.SlotTableIDs(); err != nil || !reflect.DeepEqual(got, []ids.ObjectID{20, 30}) {
		t.Fatalf("insert source>target SlotTableIDs = (%v, %v), want [20 30]", got, err)
	}
	insSame := base
	insSame.Statement = jobfmt.DMLInsertSelect{Source: 20, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}
	if got, err := insSame.SlotTableIDs(); err != nil || !reflect.DeepEqual(got, []ids.ObjectID{20}) {
		t.Fatalf("insert source==target SlotTableIDs = (%v, %v), want [20]", got, err)
	}
	for name, spec := range map[string]jobfmt.DMLJobSpec{
		"zero target": {Scope: jobfmt.DMLCrossTenant{}, Statement: jobfmt.DMLUpdate{}, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: 0, FrozenNow: 0},
		"zero source": {Scope: jobfmt.DMLCrossTenant{}, Statement: jobfmt.DMLInsertSelect{Source: 0, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: 20, FrozenNow: 0},
		"nil stmt":    {Scope: jobfmt.DMLCrossTenant{}, Statement: nil, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: 20, FrozenNow: 0},
	} {
		if _, err := spec.SlotTableIDs(); err == nil {
			t.Fatalf("%s: expected error from SlotTableIDs", name)
		}
	}
	// Proto rejections for source_namespace_id and has_conflict_update on non-INSERT_SELECT
	// and source_namespace_id = 0 on INSERT_SELECT.
	badProtos := []struct {
		name string
		spec *internalv1.DMLJobSpec
	}{
		{
			name: "update with source_namespace_id",
			spec: &internalv1.DMLJobSpec{
				Scope:             internalv1.DMLJobScope_DML_JOB_SCOPE_CROSS_TENANT,
				RegistrationScope: internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND,
				Kind:              internalv1.DMLStatementKind_DML_STATEMENT_KIND_UPDATE,
				TargetTableId:     10,
				SourceNamespaceId: new(uint64(2)),
				FrozenNowMicros:   new(int64(1)),
			},
		},
		{
			name: "update with has_conflict_update",
			spec: &internalv1.DMLJobSpec{
				Scope:             internalv1.DMLJobScope_DML_JOB_SCOPE_CROSS_TENANT,
				RegistrationScope: internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND,
				Kind:              internalv1.DMLStatementKind_DML_STATEMENT_KIND_UPDATE,
				TargetTableId:     10,
				HasConflictUpdate: true,
				FrozenNowMicros:   new(int64(1)),
			},
		},
		{
			name: "delete with source_namespace_id",
			spec: &internalv1.DMLJobSpec{
				Scope:             internalv1.DMLJobScope_DML_JOB_SCOPE_CROSS_TENANT,
				RegistrationScope: internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND,
				Kind:              internalv1.DMLStatementKind_DML_STATEMENT_KIND_DELETE,
				TargetTableId:     10,
				SourceNamespaceId: new(uint64(2)),
				FrozenNowMicros:   new(int64(1)),
			},
		},
		{
			name: "delete with has_conflict_update",
			spec: &internalv1.DMLJobSpec{
				Scope:             internalv1.DMLJobScope_DML_JOB_SCOPE_CROSS_TENANT,
				RegistrationScope: internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND,
				Kind:              internalv1.DMLStatementKind_DML_STATEMENT_KIND_DELETE,
				TargetTableId:     10,
				HasConflictUpdate: true,
				FrozenNowMicros:   new(int64(1)),
			},
		},
		{
			name: "insert select with zero source_namespace_id",
			spec: &internalv1.DMLJobSpec{
				Scope:             internalv1.DMLJobScope_DML_JOB_SCOPE_CROSS_TENANT,
				RegistrationScope: internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND,
				Kind:              internalv1.DMLStatementKind_DML_STATEMENT_KIND_INSERT_SELECT,
				TargetTableId:     10,
				SourceTableId:     new(uint64(11)),
				SourceNamespaceId: new(uint64(0)),
				FrozenNowMicros:   new(int64(1)),
			},
		},
		{
			name: "missing frozen_now_micros",
			spec: &internalv1.DMLJobSpec{
				Scope:             internalv1.DMLJobScope_DML_JOB_SCOPE_CROSS_TENANT,
				RegistrationScope: internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND,
				Kind:              internalv1.DMLStatementKind_DML_STATEMENT_KIND_UPDATE,
				TargetTableId:     10,
				FrozenNowMicros:   nil,
			},
		},
	}
	for _, tc := range badProtos {
		t.Run(tc.name, func(t *testing.T) {
			jid := mustJobID(t, "019512ef-0000-7000-8000-000000000077").Bytes()
			raw, err := proto.Marshal(&internalv1.JobRecord{
				JobId: jid[:],
				State: internalv1.JobState_JOB_STATE_RUNNING,
				Owner: &internalv1.JobOwner{Kind: internalv1.JobOwnerKind_JOB_OWNER_KIND_USER},
				Spec:  &internalv1.JobRecord_DmlSpec{DmlSpec: tc.spec},
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := jobfmt.DecodeJobRecord(raw); err == nil {
				t.Fatalf("%s: expected DecodeJobRecord error", tc.name)
			}
		})
	}
}

func TestDMLJobRecordRejections(t *testing.T) {
	digest := sha256.Sum256([]byte("fence"))
	tn := jobfmt.JobTenantRef{TypeID: 1, ID: "acme", TypeName: opt.None[string]()}
	validCross := jobfmt.DMLJobSpec{
		Scope:             jobfmt.DMLCrossTenant{},
		Statement:         jobfmt.DMLDelete{},
		TargetNamespaceID: opt.None[ids.ObjectID](),
		TargetTableID:     20,
		FrozenNow:         1,
	}
	validSingle := jobfmt.DMLJobSpec{
		Scope: jobfmt.DMLSingleTenant{
			Tenant:                tn,
			Registration:          jobfmt.DMLRegistrationUnbound{},
			LeaseEpoch:            ids.LeaseEpoch(1),
			CredentialTenantBound: false,
		},
		Statement:         jobfmt.DMLDelete{},
		TargetNamespaceID: opt.None[ids.ObjectID](),
		TargetTableID:     1,
		FrozenNow:         0,
	}
	validGlobal := jobfmt.DMLJobSpec{
		Scope:             jobfmt.DMLGlobal{LeaseEpoch: ids.LeaseEpoch(1)},
		Statement:         jobfmt.DMLDelete{},
		TargetNamespaceID: opt.None[ids.ObjectID](),
		TargetTableID:     1,
		FrozenNow:         0,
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
		{"nil scope", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: nil, Statement: jobfmt.DMLDelete{}, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: 1, FrozenNow: 0,
		})},
		{"nil statement", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLCrossTenant{}, Statement: nil, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: 1, FrozenNow: 0,
		})},
		{"zero target table ID", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLCrossTenant{}, Statement: jobfmt.DMLDelete{}, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: 0, FrozenNow: 0,
		})},
		{"insert select zero source", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLGlobal{LeaseEpoch: ids.LeaseEpoch(1)}, Statement: jobfmt.DMLInsertSelect{Source: 0, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: 1, FrozenNow: 0,
		})},
		{"insert select zero source namespace", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLGlobal{LeaseEpoch: ids.LeaseEpoch(1)}, Statement: jobfmt.DMLInsertSelect{Source: 2, SourceNamespaceID: opt.Some(ids.ObjectID(0)), HasConflictUpdate: false}, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: 1, FrozenNow: 0,
		})},
		{"single tenant zero type ID", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                jobfmt.JobTenantRef{TypeID: 0, ID: "acme", TypeName: opt.None[string]()},
				Registration:          jobfmt.DMLRegistrationUnbound{},
				LeaseEpoch:            ids.LeaseEpoch(1),
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLDelete{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     1,
			FrozenNow:         0,
		})},
		{"single tenant empty tenant ID", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                jobfmt.JobTenantRef{TypeID: 1, ID: "", TypeName: opt.None[string]()},
				Registration:          jobfmt.DMLRegistrationUnbound{},
				LeaseEpoch:            ids.LeaseEpoch(1),
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLDelete{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     1,
			FrozenNow:         0,
		})},
		{"single tenant zero lease epoch", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                tn,
				Registration:          jobfmt.DMLRegistrationUnbound{},
				LeaseEpoch:            0,
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLDelete{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     1,
			FrozenNow:         0,
		})},
		{"global zero lease epoch", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLGlobal{LeaseEpoch: 0},
			Statement:         jobfmt.DMLDelete{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     1,
			FrozenNow:         0,
		})},
		{"single tenant nil registration", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                tn,
				Registration:          nil,
				LeaseEpoch:            ids.LeaseEpoch(1),
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLDelete{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     1,
			FrozenNow:         0,
		})},
		{"bound tenant zero digest", baseDMLRecord(t, jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                tn,
				Registration:          jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: [32]byte{}},
				LeaseEpoch:            ids.LeaseEpoch(1),
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLDelete{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     1,
			FrozenNow:         0,
		})},
		{"dml failed with finished_at", func() jobfmt.JobRecord {
			r := baseDMLRecord(t, validCross)
			r.Status = jobfmt.StatusFailed{FinishedAt: opt.Some(ids.EpochMicros(5)), Failure: jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "x"}, FailedTenant: opt.None[jobfmt.JobTenantRef]()}
			return r
		}()},
		{"failed_tenant on single tenant dml", func() jobfmt.JobRecord {
			r := baseDMLRecord(t, validSingle)
			r.Status = jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: jobfmt.JobFailure{Reason: reasons.TenantFenced, Message: "x"}, FailedTenant: opt.Some(tn)}
			return r
		}()},
		{"failed_tenant on global dml", func() jobfmt.JobRecord {
			r := baseDMLRecord(t, validGlobal)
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
		t.Run("encode/"+tc.name, func(t *testing.T) {
			if _, err := jobfmt.EncodeJobRecord(tc.rec); err == nil {
				t.Fatalf("EncodeJobRecord accepted invalid case %q", tc.name)
			}
		})
	}

	// Wire-level decode rejections for states that cannot be built as Go structs
	// and for invalid zero sentinels.
	marshalRec := func(t *testing.T, base jobfmt.DMLJobSpec, edit func(*internalv1.JobRecord)) []byte {
		t.Helper()
		raw, err := jobfmt.EncodeJobRecord(baseDMLRecord(t, base))
		if err != nil {
			t.Fatal(err)
		}
		var pb internalv1.JobRecord
		if err := proto.Unmarshal(raw, &pb); err != nil {
			t.Fatal(err)
		}
		edit(&pb)
		out, err := proto.Marshal(&pb)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	pbTenant := &internalv1.TenantScope{TenantTypeId: 1, TenantId: "acme"}
	wireCases := []struct {
		name string
		base jobfmt.DMLJobSpec
		edit func(*internalv1.JobRecord)
	}{
		{"failed_tenant on RUNNING cross-tenant", validCross, func(m *internalv1.JobRecord) {
			m.FailedTenant = &internalv1.FailedTenantRef{TenantTypeId: 1, TenantId: "acme"}
		}},
		{"zero target table ID", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().TargetTableId = 0
		}},
		{"single tenant missing tenant", validSingle, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().Tenant = nil
		}},
		{"single tenant zero type ID", validSingle, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().Tenant.TenantTypeId = 0
		}},
		{"single tenant empty tenant ID", validSingle, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().Tenant.TenantId = ""
		}},
		{"single tenant short digest", validSingle, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().RegistrationScope = internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_BOUND_TENANT
			m.GetDmlSpec().BoundFenceTokenSha256 = bytes.Clone(digest[:sha256.Size-1])
		}},
		{"single tenant zero lease epoch", validSingle, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().LeaseEpoch = 0
		}},
		{"single tenant unbound with digest", validSingle, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().BoundFenceTokenSha256 = bytes.Clone(digest[:])
		}},
		{"single tenant bound zero digest", validSingle, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().RegistrationScope = internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_BOUND_TENANT
			m.GetDmlSpec().BoundFenceTokenSha256 = make([]byte, sha256.Size)
		}},
		{"global with tenant", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().Tenant = pbTenant
		}},
		{"global zero lease epoch", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().LeaseEpoch = 0
		}},
		{"global bound tenant", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().RegistrationScope = internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_BOUND_TENANT
			m.GetDmlSpec().BoundFenceTokenSha256 = bytes.Clone(digest[:])
		}},
		{"global credential_tenant_bound", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().CredentialTenantBound = true
		}},
		{"cross tenant with tenant", validCross, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().Tenant = pbTenant
		}},
		{"cross tenant credential_tenant_bound", validCross, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().CredentialTenantBound = true
		}},
		{"cross tenant bound tenant", validCross, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().RegistrationScope = internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_BOUND_TENANT
			m.GetDmlSpec().BoundFenceTokenSha256 = bytes.Clone(digest[:])
		}},
		{"cross tenant non-zero lease epoch", validCross, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().LeaseEpoch = 1
		}},
		{"cross tenant unbound with digest", validCross, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().BoundFenceTokenSha256 = bytes.Clone(digest[:])
		}},
		{"insert select missing source", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().Kind = internalv1.DMLStatementKind_DML_STATEMENT_KIND_INSERT_SELECT
			m.GetDmlSpec().SourceTableId = nil
		}},
		{"insert select zero source", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().Kind = internalv1.DMLStatementKind_DML_STATEMENT_KIND_INSERT_SELECT
			m.GetDmlSpec().SourceTableId = new(uint64(0))
		}},
		{"update with source", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().Kind = internalv1.DMLStatementKind_DML_STATEMENT_KIND_UPDATE
			m.GetDmlSpec().SourceTableId = new(uint64(2))
		}},
		{"delete with source", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().SourceTableId = new(uint64(2))
		}},
		{"unspecified scope", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().Scope = internalv1.DMLJobScope_DML_JOB_SCOPE_UNSPECIFIED
		}},
		{"unspecified statement kind", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().Kind = internalv1.DMLStatementKind_DML_STATEMENT_KIND_UNSPECIFIED
		}},
		{"missing frozen_now_micros", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().FrozenNowMicros = nil
		}},
		{"unspecified registration scope", validGlobal, func(m *internalv1.JobRecord) {
			m.GetDmlSpec().RegistrationScope = internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNSPECIFIED
		}},
	}
	for _, tc := range wireCases {
		t.Run("decode/"+tc.name, func(t *testing.T) {
			raw := marshalRec(t, tc.base, tc.edit)
			if _, err := jobfmt.DecodeJobRecord(raw); err == nil {
				t.Errorf("DecodeJobRecord accepted %s", tc.name)
			}
			if _, err := jobfmt.DecodeJobRecordSummary(raw); err == nil {
				t.Errorf("DecodeJobRecordSummary accepted %s", tc.name)
			}
		})
	}
}

func TestJobDataValueCodecsRoundTripAndLimits(t *testing.T) {
	payload := jobfmt.DMLExecPayload{
		RawSQL: "START JOB UPDATE public.t SET x = $x WHERE y = $y",
		Params: []jobfmt.NamedParamValue{
			{Name: "x", ValueBytes: []byte{0x08, 0x00}},
			{Name: "y", ValueBytes: []byte{0x18, 0x07}},
		},
		ReferencedTableIDs: nil}
	encP, err := jobfmt.EncodeDMLExecPayload(payload)
	if err != nil {
		t.Fatal(err)
	}
	gotP, err := jobfmt.DecodeDMLExecPayload(encP)
	if err != nil || !reflect.DeepEqual(gotP, payload) {
		t.Fatalf("DMLExecPayload round-trip = (%#v, %v), want %#v", gotP, err, payload)
	}
	if _, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL:             "SELECT 1",
		Params:             []jobfmt.NamedParamValue{{Name: "b", ValueBytes: []byte{1}}, {Name: "a", ValueBytes: []byte{1}}},
		ReferencedTableIDs: nil}); err == nil {
		t.Error("EncodeDMLExecPayload accepted unsorted params")
	}
	unsortedParamsRaw, err := proto.Marshal(&internalv1.DMLExecPayload{
		RawSql: "SELECT 1",
		Params: []*internalv1.NamedParamValue{{Name: "b", ValueBytes: []byte{1}}, {Name: "a", ValueBytes: []byte{1}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobfmt.DecodeDMLExecPayload(unsortedParamsRaw); err == nil {
		t.Error("DecodeDMLExecPayload accepted unsorted params")
	}
	if _, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL:             "SELECT 1",
		Params:             []jobfmt.NamedParamValue{{Name: "a", ValueBytes: nil}},
		ReferencedTableIDs: nil}); err == nil {
		t.Error("EncodeDMLExecPayload accepted empty param value bytes")
	}
	emptyParamValRaw, err := proto.Marshal(&internalv1.DMLExecPayload{
		RawSql: "SELECT 1",
		Params: []*internalv1.NamedParamValue{{Name: "a", ValueBytes: nil}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobfmt.DecodeDMLExecPayload(emptyParamValRaw); err == nil {
		t.Error("DecodeDMLExecPayload accepted empty param value bytes")
	}
	if _, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL:             "SELECT 1",
		Params:             []jobfmt.NamedParamValue{{Name: "big", ValueBytes: bytes.Repeat([]byte{1}, jobfmt.MaxParamsBytes+1)}},
		ReferencedTableIDs: nil}); err == nil {
		t.Error("EncodeDMLExecPayload accepted params exceeding MaxParamsBytes")
	}

	// Parameter name length boundary: 63 bytes allowed, 64 bytes rejected on encode and decode.
	if jobfmt.MaxParamNameBytes != 63 {
		t.Fatalf("MaxParamNameBytes = %d, want 63", jobfmt.MaxParamNameBytes)
	}
	okName := jobfmt.DMLExecPayload{
		RawSQL:             "SELECT 1",
		Params:             []jobfmt.NamedParamValue{{Name: strings.Repeat("a", 63), ValueBytes: []byte{1}}},
		ReferencedTableIDs: nil}
	okNameRaw, err := jobfmt.EncodeDMLExecPayload(okName)
	if err != nil {
		t.Fatalf("EncodeDMLExecPayload rejected 63-byte param name: %v", err)
	}
	if _, err := jobfmt.DecodeDMLExecPayload(okNameRaw); err != nil {
		t.Fatalf("DecodeDMLExecPayload rejected 63-byte param name: %v", err)
	}
	badName := jobfmt.DMLExecPayload{
		RawSQL:             "SELECT 1",
		Params:             []jobfmt.NamedParamValue{{Name: strings.Repeat("a", 64), ValueBytes: []byte{1}}},
		ReferencedTableIDs: nil}
	if _, err := jobfmt.EncodeDMLExecPayload(badName); err == nil {
		t.Error("EncodeDMLExecPayload accepted 64-byte param name")
	}
	badNameRaw, err := proto.Marshal(&internalv1.DMLExecPayload{
		RawSql: "SELECT 1",
		Params: []*internalv1.NamedParamValue{{Name: strings.Repeat("a", 64), ValueBytes: []byte{1}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobfmt.DecodeDMLExecPayload(badNameRaw); err == nil {
		t.Error("DecodeDMLExecPayload accepted 64-byte param name")
	}

	// Params wire-framing boundary with 1 MiB raw_sql: each 4-char name + 2-byte
	// value entry takes 10 inner bytes + 2 framing bytes (tag + length) = 12 bytes.
	const digits = "0123456789_abcdefghijklmnopqrstuvwxyz"
	makeSmallParams := func(n int) []jobfmt.NamedParamValue {
		ps := make([]jobfmt.NamedParamValue, n)
		for i := range ps {
			ps[i] = jobfmt.NamedParamValue{
				Name:       fmt.Sprintf("%c%c%c%c", digits[11+i/(37*37*37)], digits[i/(37*37)%37], digits[i/37%37], digits[i%37]),
				ValueBytes: []byte{0x18, 1},
			}
		}
		return ps
	}
	fullSQL := strings.Repeat("a", jobfmt.MaxStatementBytes)
	fitCount := jobfmt.MaxParamsBytes / 12
	fitParams := makeSmallParams(fitCount)
	// Pad the last entry by the exact remainder (4 bytes) so total wire size == MaxParamsBytes.
	rem := jobfmt.MaxParamsBytes - fitCount*12
	fitParams[fitCount-1].ValueBytes = bytes.Repeat([]byte{1}, 2+rem)
	fitRaw, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{RawSQL: fullSQL, Params: fitParams, ReferencedTableIDs: nil})
	if err != nil {
		t.Fatalf("EncodeDMLExecPayload rejected 1 MiB raw_sql + exact MaxParamsBytes params: %v", err)
	}
	if _, err := jobfmt.DecodeDMLExecPayload(fitRaw); err != nil {
		t.Fatalf("DecodeDMLExecPayload rejected 1 MiB raw_sql + exact MaxParamsBytes params: %v", err)
	}
	overParams := makeSmallParams(fitCount)
	overParams[fitCount-1].ValueBytes = bytes.Repeat([]byte{1}, 2+rem+1)
	if _, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{RawSQL: fullSQL, Params: overParams, ReferencedTableIDs: nil}); err == nil || !strings.Contains(err.Error(), "params wire size") {
		t.Fatalf("EncodeDMLExecPayload(MaxParamsBytes+1) err = %v, want params wire size error", err)
	}
	overPB := &internalv1.DMLExecPayload{RawSql: fullSQL, Params: make([]*internalv1.NamedParamValue, len(overParams))}
	for i, p := range overParams {
		overPB.Params[i] = &internalv1.NamedParamValue{Name: p.Name, ValueBytes: p.ValueBytes}
	}
	overRaw, err := proto.Marshal(overPB)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobfmt.DecodeDMLExecPayload(overRaw); err == nil || !strings.Contains(err.Error(), "params wire size") {
		t.Fatalf("DecodeDMLExecPayload(MaxParamsBytes+1) err = %v, want params wire size error", err)
	}
	manyOver := makeSmallParams(fitCount + 1)
	if _, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{RawSQL: fullSQL, Params: manyOver, ReferencedTableIDs: nil}); err == nil || !strings.Contains(err.Error(), "params wire size") {
		t.Fatalf("EncodeDMLExecPayload(fitCount+1 params) err = %v, want params wire size error", err)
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
	for _, pk := range [][]byte{nil, {}} {
		if _, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 1, ProcessedRows: 1, PrimaryKey: pk}); err == nil {
			t.Errorf("EncodeJobRowCursor accepted empty primary key (nil=%t)", pk == nil)
		}
	}
	emptyCurRaw, err := proto.Marshal(&internalv1.JobRowCursor{StopSeq: 1, ProcessedRows: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobfmt.DecodeJobRowCursor(emptyCurRaw); err == nil {
		t.Error("DecodeJobRowCursor accepted empty primary key")
	}
	if _, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 0, ProcessedRows: 0, PrimaryKey: make([]byte, jobfmt.MaxPrimaryKeyBytes+1)}); err == nil {
		t.Error("EncodeJobRowCursor accepted oversized primary key")
	}
	oversizedCurRaw, err := proto.Marshal(&internalv1.JobRowCursor{StopSeq: 1, ProcessedRows: 1, PrimaryKey: make([]byte, jobfmt.MaxPrimaryKeyBytes+1)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobfmt.DecodeJobRowCursor(oversizedCurRaw); err == nil || !strings.Contains(err.Error(), "primary key") {
		t.Errorf("DecodeJobRowCursor(oversized primary key) err = %v, want primary key error", err)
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

func TestDMLJobSpecCredentialTenantBoundAndNamespaceIDRoundTrip(t *testing.T) {
	tn := jobfmt.JobTenantRef{TypeID: 1, ID: "acme", TypeName: opt.None[string]()}
	rec := baseDMLRecord(t, jobfmt.DMLJobSpec{
		Scope: jobfmt.DMLSingleTenant{
			Tenant:                tn,
			Registration:          jobfmt.DMLRegistrationUnbound{},
			LeaseEpoch:            ids.LeaseEpoch(2),
			CredentialTenantBound: true,
		},
		Statement:         jobfmt.DMLUpdate{},
		TargetNamespaceID: opt.Some(ids.ObjectID(42)),
		TargetTableID:     ids.ObjectID(10),
		FrozenNow:         ids.EpochMicros(12345),
	})
	raw, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatalf("EncodeJobRecord: %v", err)
	}
	got, err := jobfmt.DecodeJobRecord(raw)
	if err != nil {
		t.Fatalf("DecodeJobRecord: %v", err)
	}
	if !reflect.DeepEqual(got, rec) {
		t.Fatalf("round-trip mismatch:\ngot:  %#v\nwant: %#v", got, rec)
	}
	sp := got.Spec.(jobfmt.DMLJobSpec)
	sc := sp.Scope.(jobfmt.DMLSingleTenant)
	if !sc.CredentialTenantBound || sp.TargetNamespaceID != opt.Some(ids.ObjectID(42)) {
		t.Fatalf("decoded fields = (CredentialTenantBound=%t, TargetNamespaceID=%v), want (true, Some(42))", sc.CredentialTenantBound, sp.TargetNamespaceID)
	}
	if _, err := jobfmt.DecodeJobRecordSummary(raw); err != nil {
		t.Fatalf("DecodeJobRecordSummary: %v", err)
	}

	// Reject Some(0) TargetNamespaceID and Some("") TypeName.
	zeroNS := rec
	zsp := zeroNS.Spec.(jobfmt.DMLJobSpec)
	zsp.TargetNamespaceID = opt.Some(ids.ObjectID(0))
	zeroNS.Spec = zsp
	if _, err := jobfmt.EncodeJobRecord(zeroNS); err == nil {
		t.Error("EncodeJobRecord accepted TargetNamespaceID=Some(0)")
	}
	namedTN := jobfmt.JobTenantRef{TypeID: 1, ID: "acme", TypeName: opt.Some("public.tk_string")}
	withName := rec
	wnsp := withName.Spec.(jobfmt.DMLJobSpec)
	wnsc := wnsp.Scope.(jobfmt.DMLSingleTenant)
	wnsc.Tenant = namedTN
	wnsp.Scope = wnsc
	withName.Spec = wnsp
	wnRaw, err := jobfmt.EncodeJobRecord(withName)
	if err != nil {
		t.Fatalf("EncodeJobRecord with TypeName: %v", err)
	}
	wnGot, err := jobfmt.DecodeJobRecord(wnRaw)
	if err != nil || !reflect.DeepEqual(wnGot, withName) {
		t.Fatalf("TypeName round-trip = (%#v, %v), want %#v", wnGot, err, withName)
	}
	emptyName := withName
	ensp := emptyName.Spec.(jobfmt.DMLJobSpec)
	ensc := ensp.Scope.(jobfmt.DMLSingleTenant)
	ensc.Tenant.TypeName = opt.Some("")
	ensp.Scope = ensc
	emptyName.Spec = ensp
	if _, err := jobfmt.EncodeJobRecord(emptyName); err == nil {
		t.Error("EncodeJobRecord accepted empty TypeName Some(\"\")")
	}

	// ReferencedTableIDs round-trip and validation (reject zero, duplicate, unsorted).
	refPayload := jobfmt.DMLExecPayload{RawSQL: "DELETE FROM g", Params: nil, ReferencedTableIDs: []ids.ObjectID{3, 7, 19}}
	refRaw, err := jobfmt.EncodeDMLExecPayload(refPayload)
	if err != nil {
		t.Fatalf("EncodeDMLExecPayload(ReferencedTableIDs): %v", err)
	}
	refGot, err := jobfmt.DecodeDMLExecPayload(refRaw)
	if err != nil || !reflect.DeepEqual(refGot, refPayload) {
		t.Fatalf("ReferencedTableIDs round-trip = (%#v, %v), want %#v", refGot, err, refPayload)
	}
	for name, badIDs := range map[string][]ids.ObjectID{
		"zero":      {0, 1},
		"duplicate": {5, 5},
		"unsorted":  {9, 4},
	} {
		if _, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{RawSQL: "DELETE FROM g", Params: nil, ReferencedTableIDs: badIDs}); err == nil {
			t.Errorf("EncodeDMLExecPayload accepted %s referenced_table_ids %v", name, badIDs)
		}
		badPB, merr := proto.Marshal(&internalv1.DMLExecPayload{RawSql: "DELETE FROM g", ReferencedTableIds: func() []uint64 {
			out := make([]uint64, len(badIDs))
			for i, id := range badIDs {
				out[i] = uint64(id)
			}
			return out
		}()})
		if merr != nil {
			t.Fatal(merr)
		}
		if _, err := jobfmt.DecodeDMLExecPayload(badPB); err == nil {
			t.Errorf("DecodeDMLExecPayload accepted %s referenced_table_ids %v", name, badIDs)
		}
	}
}
