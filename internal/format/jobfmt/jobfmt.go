// Package jobfmt encodes and decodes persisted job records (0x06), job
// progress records (0x27), tenant_job records (0x28), active_dml_job records
// (0x2a), and job_data records (0x2b: DMLExecPayload, JobRowCursor, and
// JobStatement).
//
// Each value is encoded with deterministic Protobuf serialization and decoded
// with DiscardUnknown enabled, enforcing upfront byte-length caps and
// symmetric validation on every field.
//
// # Invariants
//
//   - Every JobID in an encoded or decoded record is non-zero.
//   - JobStatus, JobOrigin, JobSpec, JobCredential, ProgressCursor, DMLScope,
//     DMLStatement, and DMLRegistrationScope are sealed interfaces with
//     unexported marker methods; nil values and unknown protobuf oneofs or
//     enums are rejected.
//   - JobCredential absence (nil protobuf message) decodes to NoCredential; a
//     present JobCredential message with a nil or unknown kind oneof is
//     rejected.
//   - JobKind is derived from JobSpec so record kind and spec cannot disagree.
//   - JobRecord.Statement is non-empty for DDL jobs and empty for DML jobs,
//     which store their normalized statement in job_data (0x2b) subkey 0x03.
//   - StatusFailed.FinishedAt is present if and only if the job kind is
//     terminal on FAILED (DDL). StatusFailed.FailedTenant is allowed only for
//     FAILED cross-tenant DML jobs.
//   - DMLSingleTenant and DMLGlobal require a non-zero LeaseEpoch;
//     DMLCrossTenant carries no LeaseEpoch field and decodes only wire
//     lease_epoch 0.
//   - DMLJobSpec.TargetTableID and DMLInsertSelect.Source are non-zero;
//     source_table_id, source_namespace_id, and has_conflict_update are
//     allowed only for DMLInsertSelect; SourceNamespaceID cannot be opt.Some(0).
//   - DMLRegistrationBoundTenant is allowed only on DMLSingleTenant and holds
//     a non-zero 32-byte SHA-256 digest; it never holds a raw token.
//   - DMLExecPayload.Params entries are strictly sorted by Name, each Name is
//     1..MaxParamNameBytes (63) bytes of valid UTF-8, each ValueBytes is
//     non-empty, and the sum of each entry's protobuf wire size (including
//     tag and length framing) is at most MaxParamsBytes so that any valid
//     raw_sql and params fit within MaxExecPayloadBytes.
//   - JobRowCursor.PrimaryKey is non-empty and at most MaxPrimaryKeyBytes.
//   - CursorAfterRow.PrimaryKey must be non-empty when TenantID is absent
//     (Global Shard); on a Tenant Shard (TenantID present), PrimaryKey is
//     empty when the mid-tenant PK cursor lives in job_data (0x2b) subkey 0x02,
//     and non-empty values are accepted to decode older-form progress records.
//   - JobStatement.Statement is non-empty valid UTF-8 and at most
//     MaxStatementBytes.
//   - JobRole.ID is opt.None[ids.ObjectID]() for built-in or legacy roles
//     without an object ID; opt.Some(0) is rejected on encode.
//   - JobFailure.Reason holds either the zero reasons.Error (no reason string,
//     for code-only errors such as PERMISSION_DENIED) or a defined
//     reasons.Error with a non-empty reason string, decoded via reasons.Parse.
//     Code-only non-zero reasons.Error values are rejected on encode so error
//     identity is never silently lost.
//   - DecodeJobRecordSummary accepts 0x06, 0x28, and 0x2a JobRecord values.
//   - PlaceholderCommitTime (ids.EpochMicros(math.MaxInt64)) marks commit
//     timestamps awaiting replacement at the byte offsets returned by
//     EncodeJobRecordWithCommitTimeOffsets.
//   - JobEvent, ReservationEffect, CommitTimeFill, and Command are sealed
//     interfaces with unexported marker methods. Next rejects nil or unknown
//     Command values, and EncodeJobRecordWithCommitTimeOffsets rejects nil or
//     unknown CommitTimeFill values. JobEvent and ReservationEffect are
//     output-only types.
//   - Each field of Effects applies independently; Reservation can be
//     non-empty even when WriteRecord is false (for example,
//     StopCrossTenantDML on FAILED).
//   - StartDDL, StartDML, Next, and EncodeJobRecordWithCommitTimeOffsets
//     validate input and written records with EncodeJobRecord so every
//     WriteRecord: true output encodes and decodes cleanly.
//   - Live StopSeq bumps saturate at math.MaxUint64; RestorePause and
//     RestoreKill evaluate no-write and invalid-state outcomes before
//     rejecting an increment from math.MaxUint64 with "stop_seq exhausted".
//   - Active PauseDDL and ResumeDDL writes reject HeaderStopSeq < rec.StopSeq.
//   - FailDDL, FailDML, and FailCrossTenantDML sanitize failure messages to
//     valid UTF-8 of at most MaxFailureMessageBytes (defaulting empty messages
//     to "job failed") and replace code-only non-zero reasons.Error values
//     with the zero reasons.Error.
//   - Error messages returned by this package never include statements, JWT
//     subjects, tenant IDs, primary keys, parameter values, or failure
//     messages.
package jobfmt

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/proto"
)

const (
	// MaxRecordBytes is the maximum encoded size of a JobRecord value.
	MaxRecordBytes = 2 << 20
	// MaxStatementBytes is the maximum UTF-8 byte length of a stored job
	// statement.
	MaxStatementBytes = 1 << 20
	// MaxFailureMessageBytes is the maximum UTF-8 byte length of a stored job
	// failure message.
	MaxFailureMessageBytes = 2048
	// MaxIdentityNameBytes is the maximum UTF-8 byte length of a role name,
	// static token name, or JWT issuer name stored on a job owner.
	MaxIdentityNameBytes = 63
	// MaxSubjectBytes is the maximum UTF-8 byte length of a JWT subject stored
	// on a job owner.
	MaxSubjectBytes = keyspace.FenceCallerSubjectMaxBytes
)

// JobKind identifies the domain kind of a job.
type JobKind uint8

const (
	// JobKindDDL is a background schema-change job owned by the Meta Shard.
	JobKindDDL JobKind = iota + 1
	// JobKindDML is a background data-change job.
	JobKindDML
)

// String returns the canonical system-view name of k.
func (k JobKind) String() string {
	switch k {
	case JobKindDDL:
		return "DDL"
	case JobKindDML:
		return "DML"
	default:
		return ""
	}
}

// JobState is the persisted lifecycle state of a job.
type JobState uint8

const (
	// JobStateRunning means the job may execute chunks.
	JobStateRunning JobState = iota + 1
	// JobStatePaused means execution is paused until resumed or killed.
	JobStatePaused
	// JobStateSucceeded means the job completed successfully.
	JobStateSucceeded
	// JobStateFailed means the job stopped due to an error.
	JobStateFailed
	// JobStateKilled means the job was terminated by KILL JOB or DROP CASCADE.
	JobStateKilled
)

// String returns the canonical system-view name of s.
func (s JobState) String() string {
	switch s {
	case JobStateRunning:
		return "RUNNING"
	case JobStatePaused:
		return "PAUSED"
	case JobStateSucceeded:
		return "SUCCEEDED"
	case JobStateFailed:
		return "FAILED"
	case JobStateKilled:
		return "KILLED"
	default:
		return ""
	}
}

// IsTerminal reports whether s is a terminal state for a job of kind k.
func (s JobState) IsTerminal(k JobKind) bool {
	switch s {
	case JobStateSucceeded, JobStateKilled:
		return true
	case JobStateFailed:
		return k == JobKindDDL
	case JobStateRunning, JobStatePaused:
		return false
	default:
		return false
	}
}

// JobOwnerKind distinguishes user-initiated jobs from migration-owned jobs.
type JobOwnerKind uint8

const (
	// JobOwnerUser is a job registered directly through StartJob.
	JobOwnerUser JobOwnerKind = iota + 1
	// JobOwnerMigration is a job registered through ApplyMigration.
	JobOwnerMigration
)

// JobRole identifies one role held by the credential that registered a job.
// ID is absent for built-in or legacy roles without an object ID.
//
//exhaustruct:enforce
type JobRole struct {
	ID   opt.Val[ids.ObjectID]
	Name string
}

// JobOrigin is the sealed set of ownership origins stored on a JobOwner.
//
//sumtype:decl
type JobOrigin interface {
	jobOrigin()
	Kind() JobOwnerKind
}

// OriginUser represents a job registered directly through StartJob.
type OriginUser struct{}

func (OriginUser) jobOrigin() {}

// Kind returns JobOwnerUser.
func (OriginUser) Kind() JobOwnerKind { return JobOwnerUser }

// OriginMigration represents a job registered through ApplyMigration.
//
//exhaustruct:enforce
type OriginMigration struct {
	Version uint64
}

func (OriginMigration) jobOrigin() {}

// Kind returns JobOwnerMigration.
func (OriginMigration) Kind() JobOwnerKind { return JobOwnerMigration }

// JobCredential is the sealed set of caller credential identities stored on a
// JobOwner.
//
//sumtype:decl
type JobCredential interface {
	jobCredential()
}

// NoCredential represents a job registered without authentication.
type NoCredential struct{}

func (NoCredential) jobCredential() {}

// TokenCredential represents a job registered with a static DB-issued token.
type TokenCredential struct {
	Name string
}

func (TokenCredential) jobCredential() {}

// JWTCredential represents a job registered with an external JWT.
type JWTCredential struct {
	IssuerName string
	Subject    string
}

func (JWTCredential) jobCredential() {}

// JobOwner records ownership, executing roles, and caller credential metadata
// for a job.
//
//exhaustruct:enforce
type JobOwner struct {
	Origin     JobOrigin
	Roles      []JobRole
	Credential JobCredential
}

// Kind returns the JobOwnerKind of o.Origin, or 0 when o.Origin is nil.
func (o JobOwner) Kind() JobOwnerKind {
	if o.Origin == nil {
		return 0
	}
	return o.Origin.Kind()
}

// JobFailure records the reason and sanitized error message of a FAILED job.
// Reason is either the zero reasons.Error (for errors without a reason string)
// or a defined reasons.Error with a non-empty Reason().
//
//exhaustruct:enforce
type JobFailure struct {
	Reason  reasons.Error
	Message string
}

// JobStatus is the sealed set of lifecycle states and their associated fields
// carried by a JobRecord.
//
//sumtype:decl
type JobStatus interface {
	jobStatus()
	State() JobState
}

// StatusRunning represents a job allowed to execute chunks.
type StatusRunning struct{}

func (StatusRunning) jobStatus() {}

// State returns JobStateRunning.
func (StatusRunning) State() JobState { return JobStateRunning }

// StatusPaused represents a job paused until resumed or killed.
type StatusPaused struct{}

func (StatusPaused) jobStatus() {}

// State returns JobStatePaused.
func (StatusPaused) State() JobState { return JobStatePaused }

// StatusSucceeded represents a job that completed successfully.
//
//exhaustruct:enforce
type StatusSucceeded struct {
	FinishedAt ids.EpochMicros
}

func (StatusSucceeded) jobStatus() {}

// State returns JobStateSucceeded.
func (StatusSucceeded) State() JobState { return JobStateSucceeded }

// StatusFailed represents a job stopped by an error. FinishedAt is present if
// and only if the job kind is terminal on FAILED (DDL). FailedTenant is
// allowed only for cross-tenant DML jobs that failed inside a tenant chunk.
//
//exhaustruct:enforce
type StatusFailed struct {
	FinishedAt   opt.Val[ids.EpochMicros]
	Failure      JobFailure
	FailedTenant opt.Val[JobTenantRef]
}

func (StatusFailed) jobStatus() {}

// State returns JobStateFailed.
func (StatusFailed) State() JobState { return JobStateFailed }

// StatusKilled represents a job terminated by KILL JOB or DROP CASCADE.
//
//exhaustruct:enforce
type StatusKilled struct {
	FinishedAt ids.EpochMicros
}

func (StatusKilled) jobStatus() {}

// State returns JobStateKilled.
func (StatusKilled) State() JobState { return JobStateKilled }

// JobSpec is the sealed set of job specifications carried by a JobRecord.
//
//sumtype:decl
type JobSpec interface {
	jobSpec()
	Kind() JobKind
}

// DDLJobSpec identifies the target table and registration catalog version of a
// background ALTER TABLE job.
//
//exhaustruct:enforce
type DDLJobSpec struct {
	NamespaceID    ids.ObjectID
	TableID        ids.ObjectID
	CatalogVersion ids.CatalogVersion
}

func (DDLJobSpec) jobSpec() {}

// Kind returns JobKindDDL.
func (DDLJobSpec) Kind() JobKind { return JobKindDDL }

// JobRecord is the decoded value of a job key (0x06), tenant_job key (0x28),
// or active_dml_job key (0x2a). Statement is non-empty for DDL jobs and empty
// for DML jobs, which store their normalized statement in job_data (0x2b)
// subkey 0x03.
//
//exhaustruct:enforce
type JobRecord struct {
	ID            ids.JobID
	Statement     string
	Status        JobStatus
	ProcessedRows uint64
	StartedAt     ids.EpochMicros
	StopSeq       uint64
	Owner         JobOwner
	Spec          JobSpec
}

// State returns the JobState of r.Status, or 0 when r.Status is nil.
func (r JobRecord) State() JobState {
	if r.Status == nil {
		return 0
	}
	return r.Status.State()
}

// EncodeJobRecord validates and deterministically encodes rec as a
// proto/internal/v1.JobRecord.
func EncodeJobRecord(rec JobRecord) ([]byte, error) {
	if rec.ID.IsZero() {
		return nil, errors.New("encode job record: job ID is zero")
	}
	if rec.Spec == nil {
		return nil, errors.New("encode job record: spec is nil")
	}
	kind := rec.Spec.Kind()
	if kind == JobKindDDL {
		if err := validateText("statement", rec.Statement, MaxStatementBytes); err != nil {
			return nil, fmt.Errorf("encode job record: %w", err)
		}
	} else if rec.Statement != "" {
		return nil, errors.New("encode job record: DML job record must have empty statement")
	}

	var pbState internalv1.JobState
	var pbFinishedAt *int64
	var pbFailure *internalv1.JobFailure
	var pbFailedTenant *internalv1.FailedTenantRef
	var err error
	switch st := rec.Status.(type) {
	case StatusRunning:
		pbState = internalv1.JobState_JOB_STATE_RUNNING
	case StatusPaused:
		pbState = internalv1.JobState_JOB_STATE_PAUSED
	case StatusSucceeded:
		pbState = internalv1.JobState_JOB_STATE_SUCCEEDED
		pbFinishedAt = new(int64(st.FinishedAt))
	case StatusFailed:
		finishedAt, hasFinished := st.FinishedAt.Get()
		if wantFinished := JobStateFailed.IsTerminal(kind); hasFinished != wantFinished {
			return nil, fmt.Errorf("encode job record: state %s has finished_at=%t, want %t", JobStateFailed, hasFinished, wantFinished)
		}
		pbFailure, err = failureToProto(st.Failure)
		if err != nil {
			return nil, fmt.Errorf("encode job record: %w", err)
		}
		if ft, hasFT := st.FailedTenant.Get(); hasFT {
			if !isCrossTenantDML(rec.Spec) {
				return nil, errors.New("encode job record: failed_tenant is allowed only for FAILED cross-tenant DML jobs")
			}
			if err := validateJobTenantRef(ft); err != nil {
				return nil, fmt.Errorf("encode job record: %w", err)
			}
			pbFailedTenant = &internalv1.FailedTenantRef{
				TenantTypeId:   uint64(ft.TypeID),
				TenantId:       ft.ID,
				TenantTypeName: tenantTypeNameProto(ft.TypeName),
			}
		}
		pbState = internalv1.JobState_JOB_STATE_FAILED
		if hasFinished {
			pbFinishedAt = new(int64(finishedAt))
		}
	case StatusKilled:
		pbState = internalv1.JobState_JOB_STATE_KILLED
		pbFinishedAt = new(int64(st.FinishedAt))
	case nil:
		return nil, errors.New("encode job record: status is nil")
	default:
		return nil, fmt.Errorf("encode job record: unsupported status %T", rec.Status)
	}

	pbOwner, err := ownerToProto(rec.Owner)
	if err != nil {
		return nil, fmt.Errorf("encode job record: %w", err)
	}

	idBytes := rec.ID.Bytes()
	msg := &internalv1.JobRecord{
		JobId:            idBytes[:],
		Statement:        rec.Statement,
		State:            pbState,
		ProcessedRows:    rec.ProcessedRows,
		StartedAtMicros:  int64(rec.StartedAt),
		FinishedAtMicros: pbFinishedAt,
		StopSeq:          rec.StopSeq,
		Owner:            pbOwner,
		Failure:          pbFailure,
		FailedTenant:     pbFailedTenant,
	}
	switch sp := rec.Spec.(type) {
	case DDLJobSpec:
		if sp.NamespaceID == 0 {
			return nil, errors.New("encode job record: DDL namespace ID is zero")
		}
		if sp.TableID == 0 {
			return nil, errors.New("encode job record: DDL table ID is zero")
		}
		msg.Spec = &internalv1.JobRecord_Ddl{
			Ddl: &internalv1.DDLJobSpec{
				NamespaceId:    uint64(sp.NamespaceID),
				TableId:        uint64(sp.TableID),
				CatalogVersion: uint64(sp.CatalogVersion),
			},
		}
	case DMLJobSpec:
		pbDML, err := dmlSpecToProto(sp)
		if err != nil {
			return nil, fmt.Errorf("encode job record: %w", err)
		}
		msg.Spec = &internalv1.JobRecord_DmlSpec{DmlSpec: pbDML}
	case nil:
		return nil, errors.New("encode job record: spec is nil")
	default:
		return nil, fmt.Errorf("encode job record: unsupported spec %T", rec.Spec)
	}

	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode job record: %w", err)
	}
	if len(b) > MaxRecordBytes {
		return nil, fmt.Errorf("encode job record: %d bytes exceeds limit %d", len(b), MaxRecordBytes)
	}
	return b, nil
}

// DecodeJobRecord validates the upfront byte limit, unmarshals data with
// DiscardUnknown, and validates every field of the resulting JobRecord.
func DecodeJobRecord(data []byte) (JobRecord, error) {
	if len(data) > MaxRecordBytes {
		return JobRecord{}, fmt.Errorf("decode job record: %d bytes exceeds limit %d", len(data), MaxRecordBytes)
	}
	var msg internalv1.JobRecord
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return JobRecord{}, fmt.Errorf("decode job record: %w", err)
	}
	id, err := ids.JobIDFromBytes(msg.GetJobId())
	if err != nil {
		return JobRecord{}, fmt.Errorf("decode job record: %w", err)
	}
	state, err := jobStateFromProto(msg.GetState())
	if err != nil {
		return JobRecord{}, fmt.Errorf("decode job record: %w", err)
	}
	spec, err := jobSpecFromProto(msg.GetSpec())
	if err != nil {
		return JobRecord{}, fmt.Errorf("decode job record: %w", err)
	}
	if spec.Kind() == JobKindDDL {
		if err := validateText("statement", msg.GetStatement(), MaxStatementBytes); err != nil {
			return JobRecord{}, fmt.Errorf("decode job record: %w", err)
		}
	} else if msg.GetStatement() != "" {
		return JobRecord{}, errors.New("decode job record: DML job record must have empty statement")
	}
	owner, err := ownerFromProto(msg.GetOwner())
	if err != nil {
		return JobRecord{}, fmt.Errorf("decode job record: %w", err)
	}

	hasFinished := msg.FinishedAtMicros != nil
	var rawFinished ids.EpochMicros
	if hasFinished {
		rawFinished = ids.EpochMicros(*msg.FinishedAtMicros)
	}
	finOpt, err := validateJobState(state, spec.Kind(), hasFinished, rawFinished, msg.GetFailure() != nil)
	if err != nil {
		return JobRecord{}, fmt.Errorf("decode job record: %w", err)
	}
	if state != JobStateFailed && msg.GetFailedTenant() != nil {
		return JobRecord{}, fmt.Errorf("decode job record: state %s must not set failed_tenant", state)
	}
	var status JobStatus
	switch state {
	case JobStateRunning:
		status = StatusRunning{}
	case JobStatePaused:
		status = StatusPaused{}
	case JobStateSucceeded:
		status = StatusSucceeded{FinishedAt: rawFinished}
	case JobStateFailed:
		f, err := failureFromProto(msg.GetFailure())
		if err != nil {
			return JobRecord{}, fmt.Errorf("decode job record: %w", err)
		}
		var failedTenant opt.Val[JobTenantRef]
		if msg.GetFailedTenant() != nil {
			if !isCrossTenantDML(spec) {
				return JobRecord{}, errors.New("decode job record: failed_tenant is allowed only for FAILED cross-tenant DML jobs")
			}
			ft, err := failedTenantFromProto(msg.GetFailedTenant())
			if err != nil {
				return JobRecord{}, fmt.Errorf("decode job record: %w", err)
			}
			failedTenant = opt.Some(ft)
		}
		status = StatusFailed{FinishedAt: finOpt, Failure: f, FailedTenant: failedTenant}
	case JobStateKilled:
		status = StatusKilled{FinishedAt: rawFinished}
	}

	return JobRecord{
		ID:            id,
		Statement:     msg.GetStatement(),
		Status:        status,
		ProcessedRows: msg.GetProcessedRows(),
		StartedAt:     ids.EpochMicros(msg.GetStartedAtMicros()),
		StopSeq:       msg.GetStopSeq(),
		Owner:         owner,
		Spec:          spec,
	}, nil
}

func jobStateFromProto(s internalv1.JobState) (JobState, error) {
	switch s {
	case internalv1.JobState_JOB_STATE_RUNNING:
		return JobStateRunning, nil
	case internalv1.JobState_JOB_STATE_PAUSED:
		return JobStatePaused, nil
	case internalv1.JobState_JOB_STATE_SUCCEEDED:
		return JobStateSucceeded, nil
	case internalv1.JobState_JOB_STATE_FAILED:
		return JobStateFailed, nil
	case internalv1.JobState_JOB_STATE_KILLED:
		return JobStateKilled, nil
	case internalv1.JobState_JOB_STATE_UNSPECIFIED:
		return 0, fmt.Errorf("invalid job state %d", s)
	default:
		return 0, fmt.Errorf("invalid job state %d", s)
	}
}

func jobSpecFromProto(spec any) (JobSpec, error) {
	switch s := spec.(type) {
	case *internalv1.JobRecord_Ddl:
		if s.Ddl == nil {
			return nil, errors.New("DDL spec is nil")
		}
		if s.Ddl.GetNamespaceId() == 0 {
			return nil, errors.New("DDL namespace ID is zero")
		}
		if s.Ddl.GetTableId() == 0 {
			return nil, errors.New("DDL table ID is zero")
		}
		return DDLJobSpec{
			NamespaceID:    ids.ObjectID(s.Ddl.GetNamespaceId()),
			TableID:        ids.ObjectID(s.Ddl.GetTableId()),
			CatalogVersion: ids.CatalogVersion(s.Ddl.GetCatalogVersion()),
		}, nil
	case *internalv1.JobRecord_DmlSpec:
		return dmlSpecFromProto(s.DmlSpec)
	case nil:
		return nil, errors.New("job spec is missing")
	default:
		return nil, fmt.Errorf("unsupported job spec %T", spec)
	}
}

func ownerToProto(o JobOwner) (*internalv1.JobOwner, error) {
	var pbKind internalv1.JobOwnerKind
	var pbMigVer *uint64
	switch orig := o.Origin.(type) {
	case OriginUser:
		pbKind = internalv1.JobOwnerKind_JOB_OWNER_KIND_USER
	case OriginMigration:
		pbKind = internalv1.JobOwnerKind_JOB_OWNER_KIND_MIGRATION
		pbMigVer = new(orig.Version)
	case nil:
		return nil, errors.New("job owner origin is nil")
	default:
		return nil, fmt.Errorf("unsupported job owner origin %T", o.Origin)
	}

	var pbRoles []*internalv1.JobRole
	if len(o.Roles) > 0 {
		pbRoles = make([]*internalv1.JobRole, len(o.Roles))
		for i, r := range o.Roles {
			if err := validateText("role name", r.Name, MaxIdentityNameBytes); err != nil {
				return nil, fmt.Errorf("owner role %d: %w", i, err)
			}
			var roleID uint64
			if id, ok := r.ID.Get(); ok {
				if id == 0 {
					return nil, fmt.Errorf("owner role %d: role ID is zero", i)
				}
				roleID = uint64(id)
			}
			pbRoles[i] = &internalv1.JobRole{RoleId: roleID, Name: r.Name}
		}
	}

	var pbCred *internalv1.JobCredential
	switch c := o.Credential.(type) {
	case NoCredential:
		pbCred = nil
	case TokenCredential:
		if err := validateText("token name", c.Name, MaxIdentityNameBytes); err != nil {
			return nil, err
		}
		pbCred = &internalv1.JobCredential{
			Kind: &internalv1.JobCredential_TokenName{TokenName: c.Name},
		}
	case JWTCredential:
		if err := validateText("token issuer name", c.IssuerName, MaxIdentityNameBytes); err != nil {
			return nil, err
		}
		if err := validateText("subject", c.Subject, MaxSubjectBytes); err != nil {
			return nil, err
		}
		pbCred = &internalv1.JobCredential{
			Kind: &internalv1.JobCredential_Jwt{
				Jwt: &internalv1.JobJWTCredential{
					IssuerName: c.IssuerName,
					Subject:    c.Subject,
				},
			},
		}
	case nil:
		return nil, errors.New("job owner credential is nil")
	default:
		return nil, fmt.Errorf("unsupported job credential %T", o.Credential)
	}

	return &internalv1.JobOwner{
		Kind:             pbKind,
		MigrationVersion: pbMigVer,
		Roles:            pbRoles,
		Credential:       pbCred,
	}, nil
}

func ownerFromProto(o *internalv1.JobOwner) (JobOwner, error) {
	if o == nil {
		return JobOwner{}, errors.New("job owner is missing")
	}
	var origin JobOrigin
	switch o.GetKind() {
	case internalv1.JobOwnerKind_JOB_OWNER_KIND_USER:
		if o.MigrationVersion != nil {
			return JobOwner{}, errors.New("user job owner must not set migration version")
		}
		origin = OriginUser{}
	case internalv1.JobOwnerKind_JOB_OWNER_KIND_MIGRATION:
		if o.MigrationVersion == nil {
			return JobOwner{}, errors.New("migration job owner requires migration version")
		}
		origin = OriginMigration{Version: *o.MigrationVersion}
	case internalv1.JobOwnerKind_JOB_OWNER_KIND_UNSPECIFIED:
		return JobOwner{}, fmt.Errorf("invalid job owner kind %d", o.GetKind())
	default:
		return JobOwner{}, fmt.Errorf("invalid job owner kind %d", o.GetKind())
	}

	rawRoles := o.GetRoles()
	var roles []JobRole
	if len(rawRoles) > 0 {
		roles = make([]JobRole, len(rawRoles))
		for i, r := range rawRoles {
			if r == nil {
				return JobOwner{}, fmt.Errorf("owner role %d is nil", i)
			}
			if err := validateText("role name", r.GetName(), MaxIdentityNameBytes); err != nil {
				return JobOwner{}, fmt.Errorf("owner role %d: %w", i, err)
			}
			var roleID opt.Val[ids.ObjectID]
			if rawID := r.GetRoleId(); rawID != 0 {
				roleID = opt.Some(ids.ObjectID(rawID))
			}
			roles[i] = JobRole{ID: roleID, Name: r.GetName()}
		}
	}

	var cred JobCredential = NoCredential{}
	if pbCred := o.GetCredential(); pbCred != nil {
		switch c := pbCred.GetKind().(type) {
		case nil:
			return JobOwner{}, errors.New("job credential kind is missing")
		case *internalv1.JobCredential_TokenName:
			if err := validateText("token name", c.TokenName, MaxIdentityNameBytes); err != nil {
				return JobOwner{}, err
			}
			cred = TokenCredential{Name: c.TokenName}
		case *internalv1.JobCredential_Jwt:
			if c.Jwt == nil {
				return JobOwner{}, errors.New("JWT credential is nil")
			}
			if err := validateText("token issuer name", c.Jwt.GetIssuerName(), MaxIdentityNameBytes); err != nil {
				return JobOwner{}, err
			}
			if err := validateText("subject", c.Jwt.GetSubject(), MaxSubjectBytes); err != nil {
				return JobOwner{}, err
			}
			cred = JWTCredential{IssuerName: c.Jwt.GetIssuerName(), Subject: c.Jwt.GetSubject()}
		default:
			return JobOwner{}, fmt.Errorf("unsupported job credential %T", c)
		}
	}

	return JobOwner{
		Origin:     origin,
		Roles:      roles,
		Credential: cred,
	}, nil
}

func failureToProto(f JobFailure) (*internalv1.JobFailure, error) {
	if err := validateText("failure message", f.Message, MaxFailureMessageBytes); err != nil {
		return nil, err
	}
	reasonStr := ""
	if f.Reason != (reasons.Error{}) {
		reasonStr = f.Reason.Reason()
		if reasonStr == "" {
			return nil, errors.New("job failure has code-only non-zero reasons.Error; use zero reasons.Error when no reason string applies")
		}
	}
	return &internalv1.JobFailure{Reason: reasonStr, Message: f.Message}, nil
}

func failureFromProto(f *internalv1.JobFailure) (JobFailure, error) {
	if err := validateText("failure message", f.GetMessage(), MaxFailureMessageBytes); err != nil {
		return JobFailure{}, err
	}
	var errVal reasons.Error
	if rs := f.GetReason(); rs != "" {
		found, ok := reasons.Parse(rs)
		if !ok {
			return JobFailure{}, errors.New("unknown failure reason")
		}
		errVal = found
	}
	return JobFailure{Reason: errVal, Message: f.GetMessage()}, nil
}

func validateText(field, s string, maxBytes int) error {
	if s == "" {
		return fmt.Errorf("%s is empty", field)
	}
	if len(s) > maxBytes {
		return fmt.Errorf("%s has %d bytes, exceeding limit %d", field, len(s), maxBytes)
	}
	if !utf8.ValidString(s) {
		return fmt.Errorf("%s is not valid UTF-8", field)
	}
	return nil
}
