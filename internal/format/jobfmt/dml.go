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
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	// dmlExecParamsField is the protobuf field number of DMLExecPayload.params.
	dmlExecParamsField protowire.Number = 2

	// MaxParamsBytes is the maximum total protobuf wire size (including each
	// entry's tag and length framing) of named parameters stored in a
	// DMLExecPayload.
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
	// MaxParamNameBytes is the maximum UTF-8 byte length of a named parameter,
	// matching the 63-byte identifier limit.
	MaxParamNameBytes = 63
	// MaxTenantTypeNameBytes bounds the canonical <schema>.<type> name stored
	// on a JobTenantRef (allowing identifier quoting).
	MaxTenantTypeNameBytes = 512
)

// DMLScope is the sealed set of partition ownership scopes carried by a
// DMLJobSpec.
//
//sumtype:decl
type DMLScope interface {
	dmlScope()
}

// DMLSingleTenant is a DML job scoped to one tenant on its Tenant Shard.
// LeaseEpoch must be non-zero. CredentialTenantBound is true iff the job was
// registered by a tenant-bound JWT, independent of fence-token binding
// (Registration).
//
//exhaustruct:enforce
type DMLSingleTenant struct {
	Tenant                JobTenantRef
	Registration          DMLRegistrationScope
	LeaseEpoch            ids.LeaseEpoch
	CredentialTenantBound bool
}

func (DMLSingleTenant) dmlScope() {}

// DMLGlobal is a non-tenant DML job running on the Global Shard. LeaseEpoch
// must be non-zero.
//
//exhaustruct:enforce
type DMLGlobal struct {
	LeaseEpoch ids.LeaseEpoch
}

func (DMLGlobal) dmlScope() {}

// DMLCrossTenant is a Meta-owned DML job spanning every tenant.
type DMLCrossTenant struct{}

func (DMLCrossTenant) dmlScope() {}

// DMLStatement is the sealed set of SQL statement shapes executed by a DML
// job.
//
//sumtype:decl
type DMLStatement interface {
	dmlStatement()
}

// DMLUpdate is a background UPDATE job.
type DMLUpdate struct{}

func (DMLUpdate) dmlStatement() {}

// DMLDelete is a background DELETE job.
type DMLDelete struct{}

func (DMLDelete) dmlStatement() {}

// DMLInsertSelect is a background INSERT ... SELECT job. Source must be
// non-zero. SourceNamespaceID records the source table's namespace ID at
// registration time (when known) for ControlJob ALL/DROP fallback after DROP.
// HasConflictUpdate is true when the statement uses ON CONFLICT ... DO UPDATE.
//
//exhaustruct:enforce
type DMLInsertSelect struct {
	Source            ids.ObjectID
	SourceNamespaceID opt.Val[ids.ObjectID]
	HasConflictUpdate bool
}

func (DMLInsertSelect) dmlStatement() {}

// DMLRegistrationScope is the sealed set of fence-binding states recorded on
// a DMLSingleTenant scope.
//
//sumtype:decl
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

// JobTenantRef identifies a tenant by its type ID, canonical string ID, and
// optional canonical tenant type name (<schema>.<type>) for display after
// DROP TYPE removes the catalog descriptor.
//
//exhaustruct:enforce
type JobTenantRef struct {
	TypeID   ids.TenantTypeID
	ID       string
	TypeName opt.Val[string]
}

// DMLJobSpec identifies the scope, statement shape, target table (and its
// registration-time namespace ID when known), and frozen NOW() timestamp of a
// background DML job.
//
//exhaustruct:enforce
type DMLJobSpec struct {
	Scope             DMLScope
	Statement         DMLStatement
	TargetNamespaceID opt.Val[ids.ObjectID]
	TargetTableID     ids.ObjectID
	FrozenNow         ids.EpochMicros
}

func (DMLJobSpec) jobSpec() {}

// Kind returns JobKindDML.
func (DMLJobSpec) Kind() JobKind { return JobKindDML }

// SlotTableIDs returns the sorted, deduplicated table IDs whose DML job slots
// this job holds.
func (sp DMLJobSpec) SlotTableIDs() ([]ids.ObjectID, error) {
	if sp.TargetTableID == 0 {
		return nil, errors.New("DML target table ID is zero")
	}
	switch stmt := sp.Statement.(type) {
	case DMLUpdate, DMLDelete:
		return []ids.ObjectID{sp.TargetTableID}, nil
	case DMLInsertSelect:
		if stmt.Source == 0 {
			return nil, errors.New("DML source table ID is zero")
		}
		if stmt.Source == sp.TargetTableID {
			return []ids.ObjectID{sp.TargetTableID}, nil
		}
		if stmt.Source < sp.TargetTableID {
			return []ids.ObjectID{stmt.Source, sp.TargetTableID}, nil
		}
		return []ids.ObjectID{sp.TargetTableID, stmt.Source}, nil
	case nil:
		return nil, errors.New("DML statement is nil")
	default:
		return nil, fmt.Errorf("unsupported DML statement %T", sp.Statement)
	}
}

func isCrossTenantDML(spec JobSpec) bool {
	dml, ok := spec.(DMLJobSpec)
	if !ok {
		return false
	}
	_, cross := dml.Scope.(DMLCrossTenant)
	return cross
}

func validateJobTenantRef(ref JobTenantRef) error {
	if ref.TypeID == ids.NoTenantType || ref.TypeID >= keyspace.MaxTenantTypeID {
		return fmt.Errorf("tenant type ID %d is outside 1..%d", ref.TypeID, keyspace.MaxTenantTypeID-1)
	}
	if name, ok := ref.TypeName.Get(); ok {
		if err := validateText("tenant type name", name, MaxTenantTypeNameBytes); err != nil {
			return err
		}
	}
	return validateTenantID(ref.ID)
}

func tenantTypeNameProto(name opt.Val[string]) *string {
	if s, ok := name.Get(); ok {
		return new(s)
	}
	return nil
}

func dmlSpecToProto(sp DMLJobSpec) (*internalv1.DMLJobSpec, error) {
	if sp.TargetTableID == 0 {
		return nil, errors.New("DML target table ID is zero")
	}
	var targetNS uint64
	if ns, hasNS := sp.TargetNamespaceID.Get(); hasNS {
		if ns == 0 {
			return nil, errors.New("DML target namespace ID is zero")
		}
		targetNS = uint64(ns)
	}
	var pbKind internalv1.DMLStatementKind
	var pbSource *uint64
	var pbSourceNS *uint64
	var pbHasConflictUpdate bool
	switch stmt := sp.Statement.(type) {
	case DMLUpdate:
		pbKind = internalv1.DMLStatementKind_DML_STATEMENT_KIND_UPDATE
	case DMLDelete:
		pbKind = internalv1.DMLStatementKind_DML_STATEMENT_KIND_DELETE
	case DMLInsertSelect:
		if stmt.Source == 0 {
			return nil, errors.New("DML source table ID is zero")
		}
		if srcNS, hasSrcNS := stmt.SourceNamespaceID.Get(); hasSrcNS {
			if srcNS == 0 {
				return nil, errors.New("DML source namespace ID is zero")
			}
			pbSourceNS = new(uint64(srcNS))
		}
		pbKind = internalv1.DMLStatementKind_DML_STATEMENT_KIND_INSERT_SELECT
		pbSource = new(uint64(stmt.Source))
		pbHasConflictUpdate = stmt.HasConflictUpdate
	case nil:
		return nil, errors.New("DML statement is nil")
	default:
		return nil, fmt.Errorf("unsupported DML statement %T", sp.Statement)
	}

	var pbScope internalv1.DMLJobScope
	var pbReg internalv1.DMLRegistrationScope
	var pbTenant *internalv1.TenantScope
	var pbDigest []byte
	var leaseEpoch uint64
	var credTenantBound bool
	switch sc := sp.Scope.(type) {
	case DMLSingleTenant:
		if err := validateJobTenantRef(sc.Tenant); err != nil {
			return nil, err
		}
		if sc.LeaseEpoch == 0 {
			return nil, errors.New("single-tenant DML job requires non-zero lease epoch")
		}
		switch reg := sc.Registration.(type) {
		case DMLRegistrationUnbound:
			pbReg = internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND
		case DMLRegistrationBoundTenant:
			if reg.FenceTokenSHA256 == ([sha256.Size]byte{}) {
				return nil, errors.New("DML bound fence token digest is all zeros")
			}
			pbReg = internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_BOUND_TENANT
			pbDigest = bytes.Clone(reg.FenceTokenSHA256[:])
		case nil:
			return nil, errors.New("DML registration scope is nil")
		default:
			return nil, fmt.Errorf("unsupported DML registration scope %T", sc.Registration)
		}
		pbScope = internalv1.DMLJobScope_DML_JOB_SCOPE_SINGLE_TENANT
		pbTenant = &internalv1.TenantScope{
			TenantTypeId:   uint64(sc.Tenant.TypeID),
			TenantId:       sc.Tenant.ID,
			TenantTypeName: tenantTypeNameProto(sc.Tenant.TypeName),
		}
		leaseEpoch = uint64(sc.LeaseEpoch)
		credTenantBound = sc.CredentialTenantBound
	case DMLGlobal:
		if sc.LeaseEpoch == 0 {
			return nil, errors.New("global DML job requires non-zero lease epoch")
		}
		pbScope = internalv1.DMLJobScope_DML_JOB_SCOPE_GLOBAL
		pbReg = internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND
		leaseEpoch = uint64(sc.LeaseEpoch)
	case DMLCrossTenant:
		pbScope = internalv1.DMLJobScope_DML_JOB_SCOPE_CROSS_TENANT
		pbReg = internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND
	case nil:
		return nil, errors.New("DML job scope is nil")
	default:
		return nil, fmt.Errorf("unsupported DML job scope %T", sp.Scope)
	}

	return &internalv1.DMLJobSpec{
		Scope:                 pbScope,
		RegistrationScope:     pbReg,
		Kind:                  pbKind,
		TargetTableId:         uint64(sp.TargetTableID),
		SourceTableId:         pbSource,
		Tenant:                pbTenant,
		BoundFenceTokenSha256: pbDigest,
		FrozenNowMicros:       new(int64(sp.FrozenNow)),
		LeaseEpoch:            leaseEpoch,
		CredentialTenantBound: credTenantBound,
		TargetNamespaceId:     targetNS,
		SourceNamespaceId:     pbSourceNS,
		HasConflictUpdate:     pbHasConflictUpdate,
	}, nil
}

func dmlSpecFromProto(msg *internalv1.DMLJobSpec) (DMLJobSpec, error) {
	if msg == nil {
		return DMLJobSpec{}, errors.New("DML spec is nil")
	}
	targetID := ids.ObjectID(msg.GetTargetTableId())
	if targetID == 0 {
		return DMLJobSpec{}, errors.New("DML target table ID is zero")
	}
	var stmt DMLStatement
	switch msg.GetKind() {
	case internalv1.DMLStatementKind_DML_STATEMENT_KIND_UPDATE:
		if msg.SourceTableId != nil {
			return DMLJobSpec{}, errors.New("DML source table ID is allowed only for INSERT_SELECT")
		}
		if msg.SourceNamespaceId != nil {
			return DMLJobSpec{}, errors.New("DML source namespace ID is allowed only for INSERT_SELECT")
		}
		if msg.GetHasConflictUpdate() {
			return DMLJobSpec{}, errors.New("DML has_conflict_update is allowed only for INSERT_SELECT")
		}
		stmt = DMLUpdate{}
	case internalv1.DMLStatementKind_DML_STATEMENT_KIND_DELETE:
		if msg.SourceTableId != nil {
			return DMLJobSpec{}, errors.New("DML source table ID is allowed only for INSERT_SELECT")
		}
		if msg.SourceNamespaceId != nil {
			return DMLJobSpec{}, errors.New("DML source namespace ID is allowed only for INSERT_SELECT")
		}
		if msg.GetHasConflictUpdate() {
			return DMLJobSpec{}, errors.New("DML has_conflict_update is allowed only for INSERT_SELECT")
		}
		stmt = DMLDelete{}
	case internalv1.DMLStatementKind_DML_STATEMENT_KIND_INSERT_SELECT:
		if msg.SourceTableId == nil {
			return DMLJobSpec{}, errors.New("DML INSERT_SELECT requires source table ID")
		}
		if *msg.SourceTableId == 0 {
			return DMLJobSpec{}, errors.New("DML source table ID is zero")
		}
		srcNS := opt.None[ids.ObjectID]()
		if msg.SourceNamespaceId != nil {
			if *msg.SourceNamespaceId == 0 {
				return DMLJobSpec{}, errors.New("DML source namespace ID is zero")
			}
			srcNS = opt.Some(ids.ObjectID(*msg.SourceNamespaceId))
		}
		stmt = DMLInsertSelect{
			Source:            ids.ObjectID(*msg.SourceTableId),
			SourceNamespaceID: srcNS,
			HasConflictUpdate: msg.GetHasConflictUpdate(),
		}
	case internalv1.DMLStatementKind_DML_STATEMENT_KIND_UNSPECIFIED:
		return DMLJobSpec{}, fmt.Errorf("invalid DML statement kind %d", msg.GetKind())
	default:
		return DMLJobSpec{}, fmt.Errorf("invalid DML statement kind %d", msg.GetKind())
	}

	leaseEpoch := ids.LeaseEpoch(msg.GetLeaseEpoch())
	var scope DMLScope
	switch msg.GetScope() {
	case internalv1.DMLJobScope_DML_JOB_SCOPE_SINGLE_TENANT:
		if msg.Tenant == nil {
			return DMLJobSpec{}, errors.New("DML SINGLE_TENANT scope requires tenant")
		}
		typeName := opt.None[string]()
		if msg.Tenant.TenantTypeName != nil {
			typeName = opt.Some(*msg.Tenant.TenantTypeName)
		}
		ref := JobTenantRef{
			TypeID:   ids.TenantTypeID(msg.Tenant.GetTenantTypeId()),
			ID:       msg.Tenant.GetTenantId(),
			TypeName: typeName,
		}
		if err := validateJobTenantRef(ref); err != nil {
			return DMLJobSpec{}, err
		}
		if leaseEpoch == 0 {
			return DMLJobSpec{}, errors.New("single-tenant DML job requires non-zero lease epoch")
		}
		var reg DMLRegistrationScope
		switch msg.GetRegistrationScope() {
		case internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND:
			if msg.BoundFenceTokenSha256 != nil {
				return DMLJobSpec{}, errors.New("DML UNBOUND registration scope must not set bound fence token digest")
			}
			reg = DMLRegistrationUnbound{}
		case internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_BOUND_TENANT:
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
		scope = DMLSingleTenant{
			Tenant:                ref,
			Registration:          reg,
			LeaseEpoch:            leaseEpoch,
			CredentialTenantBound: msg.GetCredentialTenantBound(),
		}
	case internalv1.DMLJobScope_DML_JOB_SCOPE_GLOBAL:
		if msg.Tenant != nil {
			return DMLJobSpec{}, errors.New("DML tenant is allowed only for SINGLE_TENANT scope")
		}
		if msg.GetCredentialTenantBound() {
			return DMLJobSpec{}, errors.New("DML credential_tenant_bound is allowed only for SINGLE_TENANT scope")
		}
		if err := requireUnboundRegistration(msg); err != nil {
			return DMLJobSpec{}, err
		}
		if leaseEpoch == 0 {
			return DMLJobSpec{}, errors.New("global DML job requires non-zero lease epoch")
		}
		scope = DMLGlobal{LeaseEpoch: leaseEpoch}
	case internalv1.DMLJobScope_DML_JOB_SCOPE_CROSS_TENANT:
		if msg.Tenant != nil {
			return DMLJobSpec{}, errors.New("DML tenant is allowed only for SINGLE_TENANT scope")
		}
		if msg.GetCredentialTenantBound() {
			return DMLJobSpec{}, errors.New("DML credential_tenant_bound is allowed only for SINGLE_TENANT scope")
		}
		if err := requireUnboundRegistration(msg); err != nil {
			return DMLJobSpec{}, err
		}
		if leaseEpoch != 0 {
			return DMLJobSpec{}, errors.New("cross-tenant DML job must have lease epoch 0")
		}
		scope = DMLCrossTenant{}
	case internalv1.DMLJobScope_DML_JOB_SCOPE_UNSPECIFIED:
		return DMLJobSpec{}, fmt.Errorf("invalid DML job scope %d", msg.GetScope())
	default:
		return DMLJobSpec{}, fmt.Errorf("invalid DML job scope %d", msg.GetScope())
	}

	if msg.FrozenNowMicros == nil {
		return DMLJobSpec{}, errors.New("DML spec is missing frozen_now_micros")
	}
	targetNS := opt.None[ids.ObjectID]()
	if v := msg.GetTargetNamespaceId(); v != 0 {
		targetNS = opt.Some(ids.ObjectID(v))
	}
	return DMLJobSpec{
		Scope:             scope,
		Statement:         stmt,
		TargetNamespaceID: targetNS,
		TargetTableID:     targetID,
		FrozenNow:         ids.EpochMicros(msg.GetFrozenNowMicros()),
	}, nil
}

func requireUnboundRegistration(msg *internalv1.DMLJobSpec) error {
	switch msg.GetRegistrationScope() {
	case internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNBOUND:
		if msg.BoundFenceTokenSha256 != nil {
			return errors.New("DML UNBOUND registration scope must not set bound fence token digest")
		}
		return nil
	case internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_BOUND_TENANT:
		return errors.New("DML BOUND_TENANT registration scope is allowed only for SINGLE_TENANT jobs")
	case internalv1.DMLRegistrationScope_DML_REGISTRATION_SCOPE_UNSPECIFIED:
		return fmt.Errorf("invalid DML registration scope %d", msg.GetRegistrationScope())
	default:
		return fmt.Errorf("invalid DML registration scope %d", msg.GetRegistrationScope())
	}
}

func paramWireSize(entry *internalv1.NamedParamValue) int {
	return protowire.SizeTag(dmlExecParamsField) + protowire.SizeBytes(proto.Size(entry))
}

// ParamsWireSize returns the total protobuf wire size of params in a
// DMLExecPayload, including each entry's field tag and length framing.
func ParamsWireSize(params []NamedParamValue) int {
	total := 0
	for _, p := range params {
		total += paramWireSize(&internalv1.NamedParamValue{
			Name:       p.Name,
			ValueBytes: p.ValueBytes,
		})
	}
	return total
}

func failedTenantFromProto(msg *internalv1.FailedTenantRef) (JobTenantRef, error) {
	if msg == nil {
		return JobTenantRef{}, errors.New("failed tenant is nil")
	}
	typeName := opt.None[string]()
	if msg.TenantTypeName != nil {
		typeName = opt.Some(*msg.TenantTypeName)
	}
	ref := JobTenantRef{
		TypeID:   ids.TenantTypeID(msg.GetTenantTypeId()),
		ID:       msg.GetTenantId(),
		TypeName: typeName,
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
// ReferencedTableIDs lists non-target table IDs read by subqueries, WITH CTEs,
// and LINK paths, strictly sorted ascending.
//
//exhaustruct:enforce
type DMLExecPayload struct {
	RawSQL             string
	Params             []NamedParamValue
	ReferencedTableIDs []ids.ObjectID
}

func validateReferencedTableIDs(list []ids.ObjectID) error {
	var prev ids.ObjectID
	for i, id := range list {
		if id == 0 {
			return fmt.Errorf("referenced_table_ids[%d] is zero", i)
		}
		if i > 0 && id <= prev {
			return fmt.Errorf("referenced_table_ids[%d] is not strictly ascending", i)
		}
		prev = id
	}
	return nil
}

// EncodeDMLExecPayload validates and deterministically encodes p as a
// proto/internal/v1.DMLExecPayload.
func EncodeDMLExecPayload(p DMLExecPayload) ([]byte, error) {
	if err := validateText("raw_sql", p.RawSQL, MaxStatementBytes); err != nil {
		return nil, fmt.Errorf("encode DML exec payload: %w", err)
	}
	if err := validateReferencedTableIDs(p.ReferencedTableIDs); err != nil {
		return nil, fmt.Errorf("encode DML exec payload: %w", err)
	}
	var pbRefIDs []uint64
	if len(p.ReferencedTableIDs) > 0 {
		pbRefIDs = make([]uint64, len(p.ReferencedTableIDs))
		for i, id := range p.ReferencedTableIDs {
			pbRefIDs[i] = uint64(id)
		}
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
			if len(param.ValueBytes) > MaxParamsBytes {
				return nil, fmt.Errorf("encode DML exec payload: param %d value size %d exceeds limit %d", i, len(param.ValueBytes), MaxParamsBytes)
			}
			entry := &internalv1.NamedParamValue{
				Name:       param.Name,
				ValueBytes: bytes.Clone(param.ValueBytes),
			}
			entrySize := paramWireSize(entry)
			if entrySize > MaxParamsBytes-paramsBytes {
				return nil, fmt.Errorf("encode DML exec payload: params wire size %d exceeds limit %d", paramsBytes+entrySize, MaxParamsBytes)
			}
			paramsBytes += entrySize
			pbParams[i] = entry
		}
	}
	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&internalv1.DMLExecPayload{
		RawSql:             p.RawSQL,
		Params:             pbParams,
		ReferencedTableIds: pbRefIDs,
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
	rawRefIDs := msg.GetReferencedTableIds()
	var refIDs []ids.ObjectID
	if len(rawRefIDs) > 0 {
		refIDs = make([]ids.ObjectID, len(rawRefIDs))
		for i, raw := range rawRefIDs {
			refIDs[i] = ids.ObjectID(raw)
		}
		if err := validateReferencedTableIDs(refIDs); err != nil {
			return DMLExecPayload{}, fmt.Errorf("decode DML exec payload: %w", err)
		}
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
			entrySize := paramWireSize(p)
			if entrySize > MaxParamsBytes-paramsBytes {
				return DMLExecPayload{}, fmt.Errorf("decode DML exec payload: params wire size %d exceeds limit %d", paramsBytes+entrySize, MaxParamsBytes)
			}
			paramsBytes += entrySize
			params[i] = NamedParamValue{Name: name, ValueBytes: bytes.Clone(val)}
		}
	}
	return DMLExecPayload{RawSQL: msg.GetRawSql(), Params: params, ReferencedTableIDs: refIDs}, nil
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
	if len(c.PrimaryKey) == 0 {
		return nil, errors.New("encode job row cursor: primary key is empty")
	}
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
	if len(pk) == 0 {
		return JobRowCursor{}, errors.New("decode job row cursor: primary key is empty")
	}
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
