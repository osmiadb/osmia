// Package jobfmt encodes and decodes persisted job records (0x06), job
// progress records (0x27), and the bounded uint16 tenant-type prefix used by
// job_progress keys.
//
// Each value is encoded with deterministic Protobuf serialization and decoded
// with DiscardUnknown enabled, enforcing upfront byte-length caps and
// symmetric validation on every field.
//
// # Invariants
//
//   - CheckedTenantTypePrefix maps ids.NoTenantType to 0, allows 1..math.MaxUint16
//     without truncation, and rejects any value above math.MaxUint16.
//   - Every JobID in an encoded or decoded record is non-zero.
//   - JobSpec, JobCredential, and ProgressCursor are sealed interfaces with
//     unexported marker methods; nil values and unknown protobuf oneofs are
//     rejected.
//   - JobKind is derived from JobSpec so record kind and spec cannot disagree.
//   - FinishedAt is present if and only if State is terminal for the job's
//     JobKind (SUCCEEDED, KILLED, or DDL FAILED). Failure is present if and
//     only if State is FAILED.
//   - JobOwner.MigrationVersion is present if and only if Kind is
//     JobOwnerMigration.
//   - JobFailure.Reason holds either the zero reasons.Error (no reason string,
//     for code-only errors such as PERMISSION_DENIED) or a defined
//     reasons.Error with a non-empty reason string. Code-only non-zero
//     reasons.Error values are rejected on encode so error identity is never
//     silently lost.
//   - Error messages returned by this package never include statements, JWT
//     subjects, tenant IDs, primary keys, or failure messages.
package jobfmt

import (
	"errors"
	"fmt"
	"math"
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

// CheckedTenantTypePrefix converts a TenantTypeID into the 2-byte big-endian
// prefix stored in job_progress keys (0x27). ids.NoTenantType maps to 0 (for
// the Global Shard). Any ID above math.MaxUint16 is rejected rather than
// truncated. Note that math.MaxUint16 is strictly below
// keyspace.MaxTenantTypeID.
func CheckedTenantTypePrefix(id ids.TenantTypeID) (uint16, error) {
	if id == ids.NoTenantType {
		return 0, nil
	}
	if id > math.MaxUint16 {
		return 0, fmt.Errorf("tenant type ID %d exceeds uint16 prefix limit %d", id, uint16(math.MaxUint16))
	}
	return uint16(id), nil
}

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

// Valid reports whether s is a defined JobState.
func (s JobState) Valid() bool {
	switch s {
	case JobStateRunning, JobStatePaused, JobStateSucceeded, JobStateFailed, JobStateKilled:
		return true
	default:
		return false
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
// ID is 0 when unset (for built-in or legacy roles).
type JobRole struct {
	ID   uint64
	Name string
}

// JobCredential is the sealed set of caller credential identities stored on a
// JobOwner.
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
	Kind             JobOwnerKind
	MigrationVersion opt.Val[uint64]
	Roles            []JobRole
	Credential       JobCredential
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

// JobSpec is the sealed set of job specifications carried by a JobRecord.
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

// JobRecord is the decoded value of a job key (0x06).
//
//exhaustruct:enforce
type JobRecord struct {
	ID            ids.JobID
	Statement     string
	State         JobState
	ProcessedRows uint64
	StartedAt     ids.EpochMicros
	FinishedAt    opt.Val[ids.EpochMicros]
	StopSeq       uint64
	Owner         JobOwner
	Failure       opt.Val[JobFailure]
	Spec          JobSpec
}

// EncodeJobRecord validates and deterministically encodes rec as a
// proto/internal/v1.JobRecord.
func EncodeJobRecord(rec JobRecord) ([]byte, error) {
	if rec.ID.IsZero() {
		return nil, errors.New("encode job record: job ID is zero")
	}
	if err := validateText("statement", rec.Statement, MaxStatementBytes); err != nil {
		return nil, fmt.Errorf("encode job record: %w", err)
	}
	if rec.Spec == nil {
		return nil, errors.New("encode job record: spec is nil")
	}
	if !rec.State.Valid() {
		return nil, fmt.Errorf("encode job record: invalid state %d", rec.State)
	}
	pbState, err := jobStateToProto(rec.State)
	if err != nil {
		return nil, fmt.Errorf("encode job record: %w", err)
	}
	kind := rec.Spec.Kind()
	finishedAt, hasFinished := rec.FinishedAt.Get()
	if wantFinished := rec.State.IsTerminal(kind); hasFinished != wantFinished {
		return nil, fmt.Errorf("encode job record: state %s has finished_at=%t, want %t", rec.State, hasFinished, wantFinished)
	}
	failure, hasFailure := rec.Failure.Get()
	if wantFailure := rec.State == JobStateFailed; hasFailure != wantFailure {
		return nil, fmt.Errorf("encode job record: state %s has failure=%t, want %t", rec.State, hasFailure, wantFailure)
	}

	pbOwner, err := ownerToProto(rec.Owner)
	if err != nil {
		return nil, fmt.Errorf("encode job record: %w", err)
	}
	var pbFailure *internalv1.JobFailure
	if hasFailure {
		pbFailure, err = failureToProto(failure)
		if err != nil {
			return nil, fmt.Errorf("encode job record: %w", err)
		}
	}

	idBytes := rec.ID.Bytes()
	msg := &internalv1.JobRecord{
		JobId:           idBytes[:],
		Statement:       rec.Statement,
		State:           pbState,
		ProcessedRows:   rec.ProcessedRows,
		StartedAtMicros: int64(rec.StartedAt),
		StopSeq:         rec.StopSeq,
		Owner:           pbOwner,
		Failure:         pbFailure,
	}
	if hasFinished {
		msg.FinishedAtMicros = new(int64(finishedAt))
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
	if err := validateText("statement", msg.GetStatement(), MaxStatementBytes); err != nil {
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
	owner, err := ownerFromProto(msg.GetOwner())
	if err != nil {
		return JobRecord{}, fmt.Errorf("decode job record: %w", err)
	}

	var finishedAt opt.Val[ids.EpochMicros]
	hasFinished := msg.FinishedAtMicros != nil
	if hasFinished {
		finishedAt = opt.Some(ids.EpochMicros(*msg.FinishedAtMicros))
	}
	if wantFinished := state.IsTerminal(spec.Kind()); hasFinished != wantFinished {
		return JobRecord{}, fmt.Errorf("decode job record: state %s has finished_at=%t, want %t", state, hasFinished, wantFinished)
	}

	var failure opt.Val[JobFailure]
	hasFailure := msg.GetFailure() != nil
	if wantFailure := state == JobStateFailed; hasFailure != wantFailure {
		return JobRecord{}, fmt.Errorf("decode job record: state %s has failure=%t, want %t", state, hasFailure, wantFailure)
	}
	if hasFailure {
		f, err := failureFromProto(msg.GetFailure())
		if err != nil {
			return JobRecord{}, fmt.Errorf("decode job record: %w", err)
		}
		failure = opt.Some(f)
	}

	return JobRecord{
		ID:            id,
		Statement:     msg.GetStatement(),
		State:         state,
		ProcessedRows: msg.GetProcessedRows(),
		StartedAt:     ids.EpochMicros(msg.GetStartedAtMicros()),
		FinishedAt:    finishedAt,
		StopSeq:       msg.GetStopSeq(),
		Owner:         owner,
		Failure:       failure,
		Spec:          spec,
	}, nil
}

func jobStateToProto(s JobState) (internalv1.JobState, error) {
	switch s {
	case JobStateRunning:
		return internalv1.JobState_JOB_STATE_RUNNING, nil
	case JobStatePaused:
		return internalv1.JobState_JOB_STATE_PAUSED, nil
	case JobStateSucceeded:
		return internalv1.JobState_JOB_STATE_SUCCEEDED, nil
	case JobStateFailed:
		return internalv1.JobState_JOB_STATE_FAILED, nil
	case JobStateKilled:
		return internalv1.JobState_JOB_STATE_KILLED, nil
	default:
		return internalv1.JobState_JOB_STATE_UNSPECIFIED, fmt.Errorf("invalid job state %d", s)
	}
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
	case nil:
		return nil, errors.New("job spec is missing")
	default:
		return nil, fmt.Errorf("unsupported job spec %T", spec)
	}
}

func ownerToProto(o JobOwner) (*internalv1.JobOwner, error) {
	var pbKind internalv1.JobOwnerKind
	migVer, hasMigVer := o.MigrationVersion.Get()
	switch o.Kind {
	case JobOwnerUser:
		if hasMigVer {
			return nil, errors.New("user job owner must not set migration version")
		}
		pbKind = internalv1.JobOwnerKind_JOB_OWNER_KIND_USER
	case JobOwnerMigration:
		if !hasMigVer {
			return nil, errors.New("migration job owner requires migration version")
		}
		pbKind = internalv1.JobOwnerKind_JOB_OWNER_KIND_MIGRATION
	default:
		return nil, fmt.Errorf("invalid job owner kind %d", o.Kind)
	}

	var pbRoles []*internalv1.JobRole
	if len(o.Roles) > 0 {
		pbRoles = make([]*internalv1.JobRole, len(o.Roles))
		for i, r := range o.Roles {
			if err := validateText("role name", r.Name, MaxIdentityNameBytes); err != nil {
				return nil, fmt.Errorf("owner role %d: %w", i, err)
			}
			pbRoles[i] = &internalv1.JobRole{RoleId: r.ID, Name: r.Name}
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

	out := &internalv1.JobOwner{
		Kind:       pbKind,
		Roles:      pbRoles,
		Credential: pbCred,
	}
	if hasMigVer {
		out.MigrationVersion = new(migVer)
	}
	return out, nil
}

func ownerFromProto(o *internalv1.JobOwner) (JobOwner, error) {
	if o == nil {
		return JobOwner{}, errors.New("job owner is missing")
	}
	var kind JobOwnerKind
	var migVer opt.Val[uint64]
	switch o.GetKind() {
	case internalv1.JobOwnerKind_JOB_OWNER_KIND_USER:
		if o.MigrationVersion != nil {
			return JobOwner{}, errors.New("user job owner must not set migration version")
		}
		kind = JobOwnerUser
	case internalv1.JobOwnerKind_JOB_OWNER_KIND_MIGRATION:
		if o.MigrationVersion == nil {
			return JobOwner{}, errors.New("migration job owner requires migration version")
		}
		kind = JobOwnerMigration
		migVer = opt.Some(*o.MigrationVersion)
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
			roles[i] = JobRole{ID: r.GetRoleId(), Name: r.GetName()}
		}
	}

	var cred JobCredential = NoCredential{}
	if pbCred := o.GetCredential(); pbCred != nil {
		switch c := pbCred.GetKind().(type) {
		case nil:
			cred = NoCredential{}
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
		Kind:             kind,
		MigrationVersion: migVer,
		Roles:            roles,
		Credential:       cred,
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
		found, ok := lookupReason(rs)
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

func lookupReason(s string) (reasons.Error, bool) {
	// Exhaustive compile-time check so adding a new error to defs/reasons.txtpb
	// forces this switch to be updated.
	var _ = reasons.Cases[struct{}]{
		TxConflict:            struct{}{},
		LeaderUnavailable:     struct{}{},
		IssuerKeysUnavailable: struct{}{},
		CommitResultUnknown:   struct{}{},
		QueryKilled:           struct{}{},
		AssertionFailed:       struct{}{},
		ReceiptInvalid:        struct{}{},
		WatermarkInvalid:      struct{}{},
		IdempotencyKeyReused:  struct{}{},
		CheckViolation:        struct{}{},
		NotNullViolation:      struct{}{},
		ReferenceViolation:    struct{}{},
		DependentsExist:       struct{}{},
		JobInProgress:         struct{}{},
		InvalidState:          struct{}{},
		TenantNotDrained:      struct{}{},
		TenantFenced:          struct{}{},
		UniqueViolation:       struct{}{},
		NamedEventExists:      struct{}{},
		ObjectAlreadyExists:   struct{}{},
		ObjectNotFound:        struct{}{},
		SqlSyntax:             struct{}{},
		TypeMismatch:          struct{}{},
		TenantMismatch:        struct{}{},
		InvalidRequest:        struct{}{},
		InvalidValue:          struct{}{},
		ValueOutOfRange:       struct{}{},
		DivisionByZero:        struct{}{},
		BufferFull:            struct{}{},
		TenantQuotaExceeded:   struct{}{},
		DiskFull:              struct{}{},
		TxTooLarge:            struct{}{},
		SnapshotExpired:       struct{}{},
		SizeLimitExceeded:     struct{}{},
		ServerBusy:            struct{}{},
		DeadlineExceeded:      struct{}{},
		Cancelled:             struct{}{},
		PermissionDenied:      struct{}{},
		Unauthenticated:       struct{}{},
		Unimplemented:         struct{}{},
		Internal:              struct{}{},
	}

	switch s {
	case reasons.TxConflict.Reason():
		return reasons.TxConflict, true
	case reasons.LeaderUnavailable.Reason():
		return reasons.LeaderUnavailable, true
	case reasons.IssuerKeysUnavailable.Reason():
		return reasons.IssuerKeysUnavailable, true
	case reasons.CommitResultUnknown.Reason():
		return reasons.CommitResultUnknown, true
	case reasons.QueryKilled.Reason():
		return reasons.QueryKilled, true
	case reasons.AssertionFailed.Reason():
		return reasons.AssertionFailed, true
	case reasons.ReceiptInvalid.Reason():
		return reasons.ReceiptInvalid, true
	case reasons.WatermarkInvalid.Reason():
		return reasons.WatermarkInvalid, true
	case reasons.IdempotencyKeyReused.Reason():
		return reasons.IdempotencyKeyReused, true
	case reasons.CheckViolation.Reason():
		return reasons.CheckViolation, true
	case reasons.NotNullViolation.Reason():
		return reasons.NotNullViolation, true
	case reasons.ReferenceViolation.Reason():
		return reasons.ReferenceViolation, true
	case reasons.DependentsExist.Reason():
		return reasons.DependentsExist, true
	case reasons.JobInProgress.Reason():
		return reasons.JobInProgress, true
	case reasons.InvalidState.Reason():
		return reasons.InvalidState, true
	case reasons.TenantNotDrained.Reason():
		return reasons.TenantNotDrained, true
	case reasons.TenantFenced.Reason():
		return reasons.TenantFenced, true
	case reasons.UniqueViolation.Reason():
		return reasons.UniqueViolation, true
	case reasons.NamedEventExists.Reason():
		return reasons.NamedEventExists, true
	case reasons.ObjectAlreadyExists.Reason():
		return reasons.ObjectAlreadyExists, true
	case reasons.ObjectNotFound.Reason():
		return reasons.ObjectNotFound, true
	case reasons.SqlSyntax.Reason():
		return reasons.SqlSyntax, true
	case reasons.TypeMismatch.Reason():
		return reasons.TypeMismatch, true
	case reasons.TenantMismatch.Reason():
		return reasons.TenantMismatch, true
	case reasons.InvalidRequest.Reason():
		return reasons.InvalidRequest, true
	case reasons.InvalidValue.Reason():
		return reasons.InvalidValue, true
	case reasons.ValueOutOfRange.Reason():
		return reasons.ValueOutOfRange, true
	case reasons.DivisionByZero.Reason():
		return reasons.DivisionByZero, true
	case reasons.BufferFull.Reason():
		return reasons.BufferFull, true
	case reasons.TenantQuotaExceeded.Reason():
		return reasons.TenantQuotaExceeded, true
	case reasons.DiskFull.Reason():
		return reasons.DiskFull, true
	case reasons.TxTooLarge.Reason():
		return reasons.TxTooLarge, true
	case reasons.SnapshotExpired.Reason():
		return reasons.SnapshotExpired, true
	case reasons.SizeLimitExceeded.Reason():
		return reasons.SizeLimitExceeded, true
	case reasons.ServerBusy.Reason():
		return reasons.ServerBusy, true
	default:
		return reasons.Error{}, false
	}
}
