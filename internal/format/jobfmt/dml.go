package jobfmt

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/proto"
)

const (
	// MaxParamsBytes is the maximum total serialized byte size of named
	// parameters stored in a DMLExecPayload.
	MaxParamsBytes = 1 << 20
	// MaxExecPayloadBytes is the maximum encoded size of a DMLExecPayload
	// value (0x2b subkey 0x01).
	MaxExecPayloadBytes = MaxStatementBytes + MaxParamsBytes + (64 << 10)
	// MaxJobRowCursorBytes is the maximum encoded size of a JobRowCursor value
	// (0x2b subkey 0x02).
	MaxJobRowCursorBytes = MaxPrimaryKeyBytes + (4 << 10)
	// MaxJobStatementBytes is the maximum encoded size of a JobStatement value
	// (0x2b subkey 0x03).
	MaxJobStatementBytes = MaxStatementBytes + (64 << 10)
	// MaxParamNameBytes is the maximum UTF-8 byte length of a named parameter.
	MaxParamNameBytes = 1024
)

// DMLJobScope classifies the partition ownership of a DML job.
type DMLJobScope uint8

const (
	// DMLScopeSingleTenant is a DML job scoped to one tenant on its Tenant Shard.
	DMLScopeSingleTenant DMLJobScope = iota + 1
	// DMLScopeGlobal is a non-tenant DML job running on the Global Shard.
	DMLScopeGlobal
	// DMLScopeCrossTenant is a Meta-owned DML job spanning every tenant.
	DMLScopeCrossTenant
)

// DMLStatementKind identifies the SQL statement kind executed by a DML job.
type DMLStatementKind uint8

const (
	// DMLStmtUpdate is a background UPDATE job.
	DMLStmtUpdate DMLStatementKind = iota + 1
	// DMLStmtDelete is a background DELETE job.
	DMLStmtDelete
	// DMLStmtInsertSelect is a background INSERT ... SELECT job.
	DMLStmtInsertSelect
)

// DMLRegistrationScope is the sealed set of fence-binding states recorded on
// a DMLJobSpec.
type DMLRegistrationScope interface {
	dmlRegistrationScope()
}

// DMLRegistrationUnbound marks a DML job not bound to any tenant fence token.
type DMLRegistrationUnbound struct{}

func (DMLRegistrationUnbound) dmlRegistrationScope() {}

// DMLRegistrationBoundTenant marks a single-tenant DML job bound to the
// SHA-256 digest of a fence token.
//
//exhaustruct:enforce
type DMLRegistrationBoundTenant struct {
	FenceTokenSHA256 [sha256.Size]byte
}

func (DMLRegistrationBoundTenant) dmlRegistrationScope() {}

// JobTenantRef identifies a tenant by its type ID and canonical string ID.
//
//exhaustruct:enforce
type JobTenantRef struct {
	TypeID ids.TenantTypeID
	ID     string
}

// DMLJobSpec identifies the scope, target objects, fence binding, frozen NOW()
// timestamp, and table lease epoch of a background DML job.
//
//exhaustruct:enforce
type DMLJobSpec struct {
	Scope             DMLJobScope
	RegistrationScope DMLRegistrationScope
	StatementKind     DMLStatementKind
	TargetTableID     ids.ObjectID
	SourceTableID     opt.Val[ids.ObjectID]
	Tenant            opt.Val[JobTenantRef]
	FrozenNow         ids.EpochMicros
	LeaseEpoch        ids.LeaseEpoch
}

func (DMLJobSpec) jobSpec() {}

// Kind returns JobKindDML.
func (DMLJobSpec) Kind() JobKind { return JobKindDML }

func isCrossTenantDML(spec JobSpec) bool {
	dml, ok := spec.(DMLJobSpec)
	return ok && dml.Scope == DMLScopeCrossTenant
}

func validateJobTenantRef(ref JobTenantRef) error {
	if ref.TypeID == ids.NoTenantType || ref.TypeID >= keyspace.MaxTenantTypeID {
		return fmt.Errorf("tenant type ID %d is outside 1..%d", ref.TypeID, keyspace.MaxTenantTypeID-1)
	}
	return validateTenantID(ref.ID)
}

func dmlSpecToProto(sp DMLJobSpec) (*internalv1.DMLJobSpec, error) {
	var pbScope internalv1.DMLJobScope
	switch sp.Scope {
	case DMLScopeSingleTenant:
		pbScope = internalv1.DMLJobScope_DML_JOB_SCOPE_SINGLE_TENANT
	case DMLScopeGlobal:
		pbScope = internalv1.DMLJobScope_DML_JOB_SCOPE_GLOBAL
	case DMLScopeCrossTenant:
		pbScope = internalv1.DMLJobScope_DML_JOB_SCOPE_CROSS_TENANT
	default:
		return nil, fmt.Errorf("invalid DML job scope %d", sp.Scope)
	}
	var pbKind internalv1.DMLStatementKind
	switch sp.StatementKind {
	case DMLStmtUpdate:
		pbKind = internalv1.DMLStatementKind_DML_STATEMENT_KIND_UPDATE
	case DMLStmtDelete:
		pbKind = internalv1.DMLStatementKind_DML_STATEMENT_KIND_DELETE
	case DMLStmtInsertSelect:
		pbKind = internalv1.DMLStatementKind_DML_STATEMENT_KIND_INSERT_SELECT
	default:
		return nil, fmt.Errorf("invalid DML statement kind %d", sp.StatementKind)
	}
	if sp.TargetTableID == 0 {
		return nil, errors.New("DML target table ID is zero")
	}
	var pbSource *uint64
	if srcID, hasSrc := sp.SourceTableID.Get(); hasSrc {
		if sp.StatementKind != DMLStmtInsertSelect {
			return nil, errors.New("DML source table ID is allowed only for INSERT_SELECT")
		}
		if srcID == 0 {
			return nil, errors.New("DML source table ID is zero")
		}
		pbSource = new(uint64(srcID))
	} else if sp.StatementKind == DMLStmtInsertSelect {
		return nil, errors.New("DML INSERT_SELECT requires source table ID")
	}

	var pbTenant *internalv1.TenantScope
	if tn, hasTn := sp.Tenant.Get(); hasTn {
		if sp.Scope != DMLScopeSingleTenant {
			return nil, errors.New("DML tenant is allowed only for SINGLE_TENANT scope")
		}
		if err := validateJobTenantRef(tn); err != nil {
			return nil, err
		}
		pbTenant = &internalv1.TenantScope{
			TenantTypeId: uint64(tn.TypeID),
			TenantId:     tn.ID,
		}
	} else if sp.Scope == DMLScopeSingleTenant {
		return nil, errors.New("DML SINGLE_TENANT scope requires tenant")
	}

	var pbReg internalv1.DMLRegistrationScope
	var pbDigest []byte
	switch reg := sp.RegistrationScope.(type) {
	case DMLRegistrationUnbound:
		pbReg = internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND
	case DMLRegistrationBoundTenant:
		if sp.Scope != DMLScopeSingleTenant {
			return nil, errors.New("DML BOUND_TENANT registration scope is allowed only for SINGLE_TENANT jobs")
		}
		if reg.FenceTokenSHA256 == ([sha256.Size]byte{}) {
			return nil, errors.New("DML bound fence token digest is all zeros")
		}
		pbReg = internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_BOUND_TENANT
		pbDigest = bytes.Clone(reg.FenceTokenSHA256[:])
	case nil:
		return nil, errors.New("DML registration scope is nil")
	default:
		return nil, fmt.Errorf("unsupported DML registration scope %T", sp.RegistrationScope)
	}

	if sp.Scope == DMLScopeCrossTenant && sp.LeaseEpoch != 0 {
		return nil, errors.New("cross-tenant DML job must have lease epoch 0")
	}

	return &internalv1.DMLJobSpec{
		Scope:                 pbScope,
		RegistrationScope:     pbReg,
		Kind:                  pbKind,
		TargetTableId:         uint64(sp.TargetTableID),
		SourceTableId:         pbSource,
		Tenant:                pbTenant,
		BoundFenceTokenSha256: pbDigest,
		FrozenNowUnixMicros:   int64(sp.FrozenNow),
		LeaseEpoch:            uint64(sp.LeaseEpoch),
	}, nil
}

func dmlSpecFromProto(msg *internalv1.DMLJobSpec) (DMLJobSpec, error) {
	if msg == nil {
		return DMLJobSpec{}, errors.New("DML spec is nil")
	}
	var scope DMLJobScope
	switch msg.GetScope() {
	case internalv1.DMLJobScope_DML_JOB_SCOPE_SINGLE_TENANT:
		scope = DMLScopeSingleTenant
	case internalv1.DMLJobScope_DML_JOB_SCOPE_GLOBAL:
		scope = DMLScopeGlobal
	case internalv1.DMLJobScope_DML_JOB_SCOPE_CROSS_TENANT:
		scope = DMLScopeCrossTenant
	case internalv1.DMLJobScope_DML_JOB_SCOPE_UNSPECIFIED:
		return DMLJobSpec{}, fmt.Errorf("invalid DML job scope %d", msg.GetScope())
	default:
		return DMLJobSpec{}, fmt.Errorf("invalid DML job scope %d", msg.GetScope())
	}
	var stmtKind DMLStatementKind
	switch msg.GetKind() {
	case internalv1.DMLStatementKind_DML_STATEMENT_KIND_UPDATE:
		stmtKind = DMLStmtUpdate
	case internalv1.DMLStatementKind_DML_STATEMENT_KIND_DELETE:
		stmtKind = DMLStmtDelete
	case internalv1.DMLStatementKind_DML_STATEMENT_KIND_INSERT_SELECT:
		stmtKind = DMLStmtInsertSelect
	case internalv1.DMLStatementKind_DML_STATEMENT_KIND_UNSPECIFIED:
		return DMLJobSpec{}, fmt.Errorf("invalid DML statement kind %d", msg.GetKind())
	default:
		return DMLJobSpec{}, fmt.Errorf("invalid DML statement kind %d", msg.GetKind())
	}
	targetID := ids.ObjectID(msg.GetTargetTableId())
	if targetID == 0 {
		return DMLJobSpec{}, errors.New("DML target table ID is zero")
	}
	var sourceID opt.Val[ids.ObjectID]
	if msg.SourceTableId != nil {
		if stmtKind != DMLStmtInsertSelect {
			return DMLJobSpec{}, errors.New("DML source table ID is allowed only for INSERT_SELECT")
		}
		if *msg.SourceTableId == 0 {
			return DMLJobSpec{}, errors.New("DML source table ID is zero")
		}
		sourceID = opt.Some(ids.ObjectID(*msg.SourceTableId))
	} else if stmtKind == DMLStmtInsertSelect {
		return DMLJobSpec{}, errors.New("DML INSERT_SELECT requires source table ID")
	}

	var tenant opt.Val[JobTenantRef]
	if msg.Tenant != nil {
		if scope != DMLScopeSingleTenant {
			return DMLJobSpec{}, errors.New("DML tenant is allowed only for SINGLE_TENANT scope")
		}
		ref := JobTenantRef{
			TypeID: ids.TenantTypeID(msg.Tenant.GetTenantTypeId()),
			ID:     msg.Tenant.GetTenantId(),
		}
		if err := validateJobTenantRef(ref); err != nil {
			return DMLJobSpec{}, err
		}
		tenant = opt.Some(ref)
	} else if scope == DMLScopeSingleTenant {
		return DMLJobSpec{}, errors.New("DML SINGLE_TENANT scope requires tenant")
	}

	var reg DMLRegistrationScope
	switch msg.GetRegistrationScope() {
	case internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND:
		if msg.BoundFenceTokenSha256 != nil {
			return DMLJobSpec{}, errors.New("DML UNBOUND registration scope must not set bound fence token digest")
		}
		reg = DMLRegistrationUnbound{}
	case internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_BOUND_TENANT:
		if scope != DMLScopeSingleTenant {
			return DMLJobSpec{}, errors.New("DML BOUND_TENANT registration scope is allowed only for SINGLE_TENANT jobs")
		}
		if msg.BoundFenceTokenSha256 == nil || len(msg.BoundFenceTokenSha256) != sha256.Size {
			return DMLJobSpec{}, fmt.Errorf("DML bound fence token digest must be %d bytes", sha256.Size)
		}
		digest := [sha256.Size]byte(msg.BoundFenceTokenSha256)
		if digest == ([sha256.Size]byte{}) {
			return DMLJobSpec{}, errors.New("DML bound fence token digest is all zeros")
		}
		reg = DMLRegistrationBoundTenant{FenceTokenSHA256: digest}
	case internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNSPECIFIED:
		return DMLJobSpec{}, fmt.Errorf("invalid DML registration scope %d", msg.GetRegistrationScope())
	default:
		return DMLJobSpec{}, fmt.Errorf("invalid DML registration scope %d", msg.GetRegistrationScope())
	}

	leaseEpoch := ids.LeaseEpoch(msg.GetLeaseEpoch())
	if scope == DMLScopeCrossTenant && leaseEpoch != 0 {
		return DMLJobSpec{}, errors.New("cross-tenant DML job must have lease epoch 0")
	}

	return DMLJobSpec{
		Scope:             scope,
		RegistrationScope: reg,
		StatementKind:     stmtKind,
		TargetTableID:     targetID,
		SourceTableID:     sourceID,
		Tenant:            tenant,
		FrozenNow:         ids.EpochMicros(msg.GetFrozenNowUnixMicros()),
		LeaseEpoch:        leaseEpoch,
	}, nil
}

func failedTenantFromProto(msg *internalv1.FailedTenantRef) (JobTenantRef, error) {
	if msg == nil {
		return JobTenantRef{}, errors.New("failed tenant is nil")
	}
	ref := JobTenantRef{
		TypeID: ids.TenantTypeID(msg.GetTenantTypeId()),
		ID:     msg.GetTenantId(),
	}
	if err := validateJobTenantRef(ref); err != nil {
		return JobTenantRef{}, err
	}
	return ref, nil
}

// NamedParamValue stores one named parameter bound to a DML job. Parameters
// must be strictly sorted by Name.
//
//exhaustruct:enforce
type NamedParamValue struct {
	Name       string
	ValueBytes []byte
}

// DMLExecPayload is the decoded value of a job_data (0x2b) subkey 0x01 record.
//
//exhaustruct:enforce
type DMLExecPayload struct {
	RawSQL string
	Params []NamedParamValue
}

// EncodeDMLExecPayload validates and deterministically encodes p as a
// proto/internal/v1.DMLExecPayload.
func EncodeDMLExecPayload(p DMLExecPayload) ([]byte, error) {
	if err := validateText("raw_sql", p.RawSQL, MaxStatementBytes); err != nil {
		return nil, fmt.Errorf("encode DML exec payload: %w", err)
	}
	var pbParams []*internalv1.NamedParamValue
	if len(p.Params) > 0 {
		pbParams = make([]*internalv1.NamedParamValue, len(p.Params))
		paramsBytes := 0
		prevName := ""
		for i, param := range p.Params {
			if err := validateText("parameter name", param.Name, MaxParamNameBytes); err != nil {
				return nil, fmt.Errorf("encode DML exec payload: param %d: %w", i, err)
			}
			if i > 0 && param.Name <= prevName {
				return nil, fmt.Errorf("encode DML exec payload: param %d is not strictly sorted by name", i)
			}
			prevName = param.Name
			if len(param.ValueBytes) == 0 {
				return nil, fmt.Errorf("encode DML exec payload: param %d has empty value bytes", i)
			}
			entry := &internalv1.NamedParamValue{
				Name:       param.Name,
				ValueBytes: bytes.Clone(param.ValueBytes),
			}
			paramsBytes += proto.Size(entry)
			if paramsBytes > MaxParamsBytes {
				return nil, fmt.Errorf("encode DML exec payload: params size %d exceeds limit %d", paramsBytes, MaxParamsBytes)
			}
			pbParams[i] = entry
		}
	}
	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&internalv1.DMLExecPayload{
		RawSql: p.RawSQL,
		Params: pbParams,
	})
	if err != nil {
		return nil, fmt.Errorf("encode DML exec payload: %w", err)
	}
	if len(b) > MaxExecPayloadBytes {
		return nil, fmt.Errorf("encode DML exec payload: %d bytes exceeds limit %d", len(b), MaxExecPayloadBytes)
	}
	return b, nil
}

// DecodeDMLExecPayload validates byte limits, unmarshals data with
// DiscardUnknown, and validates every field of the resulting DMLExecPayload.
func DecodeDMLExecPayload(data []byte) (DMLExecPayload, error) {
	if len(data) > MaxExecPayloadBytes {
		return DMLExecPayload{}, fmt.Errorf("decode DML exec payload: %d bytes exceeds limit %d", len(data), MaxExecPayloadBytes)
	}
	var msg internalv1.DMLExecPayload
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return DMLExecPayload{}, fmt.Errorf("decode DML exec payload: %w", err)
	}
	if err := validateText("raw_sql", msg.GetRawSql(), MaxStatementBytes); err != nil {
		return DMLExecPayload{}, fmt.Errorf("decode DML exec payload: %w", err)
	}
	rawParams := msg.GetParams()
	var params []NamedParamValue
	if len(rawParams) > 0 {
		params = make([]NamedParamValue, len(rawParams))
		paramsBytes := 0
		prevName := ""
		for i, p := range rawParams {
			if p == nil {
				return DMLExecPayload{}, fmt.Errorf("decode DML exec payload: param %d is nil", i)
			}
			name := p.GetName()
			if err := validateText("parameter name", name, MaxParamNameBytes); err != nil {
				return DMLExecPayload{}, fmt.Errorf("decode DML exec payload: param %d: %w", i, err)
			}
			if i > 0 && name <= prevName {
				return DMLExecPayload{}, fmt.Errorf("decode DML exec payload: param %d is not strictly sorted by name", i)
			}
			prevName = name
			val := p.GetValueBytes()
			if len(val) == 0 {
				return DMLExecPayload{}, fmt.Errorf("decode DML exec payload: param %d has empty value bytes", i)
			}
			paramsBytes += proto.Size(p)
			if paramsBytes > MaxParamsBytes {
				return DMLExecPayload{}, fmt.Errorf("decode DML exec payload: params size %d exceeds limit %d", paramsBytes, MaxParamsBytes)
			}
			params[i] = NamedParamValue{Name: name, ValueBytes: bytes.Clone(val)}
		}
	}
	return DMLExecPayload{RawSQL: msg.GetRawSql(), Params: params}, nil
}

// JobRowCursor is the decoded value of a job_data (0x2b) subkey 0x02 record.
//
//exhaustruct:enforce
type JobRowCursor struct {
	StopSeq       uint64
	ProcessedRows uint64
	PrimaryKey    []byte
}

// EncodeJobRowCursor validates and deterministically encodes c as a
// proto/internal/v1.JobRowCursor.
func EncodeJobRowCursor(c JobRowCursor) ([]byte, error) {
	if len(c.PrimaryKey) > MaxPrimaryKeyBytes {
		return nil, fmt.Errorf("encode job row cursor: primary key has %d bytes, exceeding limit %d", len(c.PrimaryKey), MaxPrimaryKeyBytes)
	}
	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&internalv1.JobRowCursor{
		StopSeq:       c.StopSeq,
		ProcessedRows: c.ProcessedRows,
		PrimaryKey:    bytes.Clone(c.PrimaryKey),
	})
	if err != nil {
		return nil, fmt.Errorf("encode job row cursor: %w", err)
	}
	if len(b) > MaxJobRowCursorBytes {
		return nil, fmt.Errorf("encode job row cursor: %d bytes exceeds limit %d", len(b), MaxJobRowCursorBytes)
	}
	return b, nil
}

// DecodeJobRowCursor validates byte limits, unmarshals data with
// DiscardUnknown, and validates the resulting JobRowCursor.
func DecodeJobRowCursor(data []byte) (JobRowCursor, error) {
	if len(data) > MaxJobRowCursorBytes {
		return JobRowCursor{}, fmt.Errorf("decode job row cursor: %d bytes exceeds limit %d", len(data), MaxJobRowCursorBytes)
	}
	var msg internalv1.JobRowCursor
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return JobRowCursor{}, fmt.Errorf("decode job row cursor: %w", err)
	}
	pk := msg.GetPrimaryKey()
	if len(pk) > MaxPrimaryKeyBytes {
		return JobRowCursor{}, fmt.Errorf("decode job row cursor: primary key has %d bytes, exceeding limit %d", len(pk), MaxPrimaryKeyBytes)
	}
	return JobRowCursor{
		StopSeq:       msg.GetStopSeq(),
		ProcessedRows: msg.GetProcessedRows(),
		PrimaryKey:    bytes.Clone(pk),
	}, nil
}

// JobStatement is the decoded value of a job_data (0x2b) subkey 0x03 record.
//
//exhaustruct:enforce
type JobStatement struct {
	Statement string
}

// EncodeJobStatement validates and deterministically encodes s as a
// proto/internal/v1.JobStatement.
func EncodeJobStatement(s JobStatement) ([]byte, error) {
	if err := validateText("statement", s.Statement, MaxStatementBytes); err != nil {
		return nil, fmt.Errorf("encode job statement: %w", err)
	}
	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&internalv1.JobStatement{
		Statement: s.Statement,
	})
	if err != nil {
		return nil, fmt.Errorf("encode job statement: %w", err)
	}
	if len(b) > MaxJobStatementBytes {
		return nil, fmt.Errorf("encode job statement: %d bytes exceeds limit %d", len(b), MaxJobStatementBytes)
	}
	return b, nil
}

// DecodeJobStatement validates byte limits, unmarshals data with
// DiscardUnknown, and validates the resulting JobStatement.
func DecodeJobStatement(data []byte) (JobStatement, error) {
	if len(data) > MaxJobStatementBytes {
		return JobStatement{}, fmt.Errorf("decode job statement: %d bytes exceeds limit %d", len(data), MaxJobStatementBytes)
	}
	var msg internalv1.JobStatement
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return JobStatement{}, fmt.Errorf("decode job statement: %w", err)
	}
	if err := validateText("statement", msg.GetStatement(), MaxStatementBytes); err != nil {
		return JobStatement{}, fmt.Errorf("decode job statement: %w", err)
	}
	return JobStatement{Statement: msg.GetStatement()}, nil
}
