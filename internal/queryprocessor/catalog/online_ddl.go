package catalog

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// SchemaStage is the online schema transition stage of a table member or
// pending DDL operation. Its zero value is StagePublic so descriptors built
// without specifying Stage remain public.
type SchemaStage uint8

const (
	// StagePublic marks a member visible to all reads and writes.
	StagePublic SchemaStage = iota
	// StageDeleteOnly marks a member that maintains deletions without serving
	// reads or backfilling inserts.
	StageDeleteOnly
	// StageWriteOnly marks a member that enforces rules and maintains writes
	// without serving reads.
	StageWriteOnly
)

// Valid reports whether s is a defined SchemaStage value.
func (s SchemaStage) Valid() bool {
	return s == StagePublic || s == StageDeleteOnly || s == StageWriteOnly
}

// String returns the canonical uppercase stage name.
func (s SchemaStage) String() string {
	switch s {
	case StagePublic:
		return "PUBLIC"
	case StageDeleteOnly:
		return "DELETE_ONLY"
	case StageWriteOnly:
		return "WRITE_ONLY"
	}
	return fmt.Sprintf("SchemaStage(%d)", uint8(s))
}

func isActiveDDLStage(s SchemaStage) bool {
	return s == StageDeleteOnly || s == StageWriteOnly
}

// schemaStageMessage encodes a member stage; StagePublic encodes as
// UNSPECIFIED (0) so existing descriptors omit the field on the wire.
func schemaStageMessage(s SchemaStage) internalv1.SchemaStage {
	switch s {
	case StagePublic:
		return internalv1.SchemaStage_SCHEMA_STAGE_UNSPECIFIED
	case StageDeleteOnly:
		return internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY
	case StageWriteOnly:
		return internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY
	}
	return internalv1.SchemaStage_SCHEMA_STAGE_ABSENT
}

// pendingStageMessage encodes an active PendingDDL stage explicitly.
func pendingStageMessage(s SchemaStage) internalv1.SchemaStage {
	switch s {
	case StageDeleteOnly:
		return internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY
	case StageWriteOnly:
		return internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY
	case StagePublic:
		return internalv1.SchemaStage_SCHEMA_STAGE_UNSPECIFIED
	}
	return internalv1.SchemaStage_SCHEMA_STAGE_ABSENT
}

func memberStageOf(s internalv1.SchemaStage, what string) (SchemaStage, error) {
	switch s {
	case internalv1.SchemaStage_SCHEMA_STAGE_UNSPECIFIED, internalv1.SchemaStage_SCHEMA_STAGE_PUBLIC:
		return StagePublic, nil
	case internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY:
		return StageDeleteOnly, nil
	case internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY:
		return StageWriteOnly, nil
	case internalv1.SchemaStage_SCHEMA_STAGE_ABSENT:
		return 0, fmt.Errorf("%s has invalid stage %s", what, s)
	}
	return 0, fmt.Errorf("%s has unknown stage %d", what, int32(s))
}

func pendingStageOf(s internalv1.SchemaStage) (SchemaStage, error) {
	switch s {
	case internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY:
		return StageDeleteOnly, nil
	case internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY:
		return StageWriteOnly, nil
	case internalv1.SchemaStage_SCHEMA_STAGE_UNSPECIFIED, internalv1.SchemaStage_SCHEMA_STAGE_PUBLIC, internalv1.SchemaStage_SCHEMA_STAGE_ABSENT:
		return 0, fmt.Errorf("pending DDL has invalid stage %s", s)
	}
	return 0, fmt.Errorf("pending DDL has unknown stage %d", int32(s))
}

// PendingDDLHeader carries the common state of every PendingDDL variant.
type PendingDDLHeader struct {
	JobID   ids.JobID
	Stage   SchemaStage
	StopSeq uint64
	Paused  bool
}

// PendingDDL is the closed set of in-progress staged ALTER TABLE operations
// attached to a Table descriptor. MatchPendingDDL dispatches exhaustively over
// all 9 variants.
type PendingDDL interface {
	DDLHeader() PendingDDLHeader
	withHeader(PendingDDLHeader) PendingDDL
	acceptPendingDDL(pendingDDLVisitor)
}

// PendingDDLCases holds one handler for each PendingDDL variant.
//
//exhaustruct:enforce
type PendingDDLCases[R any] struct {
	AddIndex            func(PendingAddIndex) R
	AddUnique           func(PendingAddUnique) R
	AddCheck            func(PendingAddCheck) R
	AddLink             func(PendingAddLink) R
	AddOnDelete         func(PendingAddOnDelete) R
	SetNotNull          func(PendingSetNotNull) R
	SetColumnTenantType func(PendingSetColumnTenantType) R
	BackfillColumn      func(PendingBackfillColumn) R
	RebuildKey          func(PendingRebuildKey) R
}

// MatchPendingDDL returns the result of the case matching p, which must be non-nil.
func MatchPendingDDL[R any](p PendingDDL, c PendingDDLCases[R]) R {
	m := &pendingDDLMatcher[R]{cases: c}
	p.acceptPendingDDL(m)
	return m.out
}

type pendingDDLVisitor interface {
	addIndex(PendingAddIndex)
	addUnique(PendingAddUnique)
	addCheck(PendingAddCheck)
	addLink(PendingAddLink)
	addOnDelete(PendingAddOnDelete)
	setNotNull(PendingSetNotNull)
	setColumnTenantType(PendingSetColumnTenantType)
	backfillColumn(PendingBackfillColumn)
	rebuildKey(PendingRebuildKey)
}

type pendingDDLMatcher[R any] struct {
	cases PendingDDLCases[R]
	out   R
}

func (m *pendingDDLMatcher[R]) addIndex(p PendingAddIndex)       { m.out = m.cases.AddIndex(p) }
func (m *pendingDDLMatcher[R]) addUnique(p PendingAddUnique)     { m.out = m.cases.AddUnique(p) }
func (m *pendingDDLMatcher[R]) addCheck(p PendingAddCheck)       { m.out = m.cases.AddCheck(p) }
func (m *pendingDDLMatcher[R]) addLink(p PendingAddLink)         { m.out = m.cases.AddLink(p) }
func (m *pendingDDLMatcher[R]) addOnDelete(p PendingAddOnDelete) { m.out = m.cases.AddOnDelete(p) }
func (m *pendingDDLMatcher[R]) setNotNull(p PendingSetNotNull)   { m.out = m.cases.SetNotNull(p) }
func (m *pendingDDLMatcher[R]) setColumnTenantType(p PendingSetColumnTenantType) {
	m.out = m.cases.SetColumnTenantType(p)
}
func (m *pendingDDLMatcher[R]) backfillColumn(p PendingBackfillColumn) {
	m.out = m.cases.BackfillColumn(p)
}
func (m *pendingDDLMatcher[R]) rebuildKey(p PendingRebuildKey) { m.out = m.cases.RebuildKey(p) }

// PendingAddIndex tracks an index being added online.
type PendingAddIndex struct {
	Header  PendingDDLHeader
	IndexID IndexID
}

// PendingAddUnique tracks a UNIQUE constraint being added online.
type PendingAddUnique struct {
	Header       PendingDDLHeader
	ConstraintID ConstraintID
}

// PendingAddCheck tracks a CHECK constraint being added online.
type PendingAddCheck struct {
	Header       PendingDDLHeader
	ConstraintID ConstraintID
}

// PendingAddLink tracks an ENFORCED LINK being added online.
type PendingAddLink struct {
	Header PendingDDLHeader
	LinkID LinkID
}

// PendingAddOnDelete tracks an ON DELETE EMIT INTO hook being validated online.
type PendingAddOnDelete struct {
	Header PendingDDLHeader
	HookID ids.DeleteHookID
}

// PendingSetNotNull tracks a column being validated for NOT NULL.
type PendingSetNotNull struct {
	Header   PendingDDLHeader
	ColumnID ColumnID
}

// TenantNullChange records whether PendingSetColumnTenantType changes the
// column's nullability when finalized to StagePublic.
type TenantNullChange uint8

const (
	// TenantNullKeep preserves the column's current nullability.
	TenantNullKeep TenantNullChange = iota
	// TenantNullForbid changes Nullable(STRING) to a non-null tenant type.
	TenantNullForbid
	// TenantNullAllow changes non-null STRING to a Nullable tenant type on
	// finalize while continuing to reject NULL writes during StageWriteOnly.
	TenantNullAllow
)

// Valid reports whether c is a defined TenantNullChange value.
func (c TenantNullChange) Valid() bool {
	return c == TenantNullKeep || c == TenantNullForbid || c == TenantNullAllow
}

// String returns the canonical name of c.
func (c TenantNullChange) String() string {
	switch c {
	case TenantNullKeep:
		return "KEEP"
	case TenantNullForbid:
		return "NOT_NULL"
	case TenantNullAllow:
		return "ALLOW_NULL"
	}
	return fmt.Sprintf("TenantNullChange(%d)", uint8(c))
}

func pendingNullChangeMessage(c TenantNullChange) internalv1.PendingNullChange {
	switch c {
	case TenantNullKeep:
		return internalv1.PendingNullChange_PENDING_NULL_CHANGE_UNSPECIFIED
	case TenantNullForbid:
		return internalv1.PendingNullChange_PENDING_NULL_CHANGE_NOT_NULL
	case TenantNullAllow:
		return internalv1.PendingNullChange_PENDING_NULL_CHANGE_ALLOW_NULL
	}
	return internalv1.PendingNullChange_PENDING_NULL_CHANGE_UNSPECIFIED
}

func pendingNullChangeOf(c internalv1.PendingNullChange) (TenantNullChange, error) {
	switch c {
	case internalv1.PendingNullChange_PENDING_NULL_CHANGE_UNSPECIFIED:
		return TenantNullKeep, nil
	case internalv1.PendingNullChange_PENDING_NULL_CHANGE_NOT_NULL:
		return TenantNullForbid, nil
	case internalv1.PendingNullChange_PENDING_NULL_CHANGE_ALLOW_NULL:
		return TenantNullAllow, nil
	}
	return 0, fmt.Errorf("pending set_column_tenant_type has unknown null_change %d", int32(c))
}

// PendingSetColumnTenantType tracks a STRING column being validated for
// conversion to a STRING-backed tenant type.
type PendingSetColumnTenantType struct {
	Header       PendingDDLHeader
	ColumnID     ColumnID
	TenantTypeID ids.TenantTypeID
	Schema       string
	Name         string
	NullChange   TenantNullChange
}

// Target returns the nominal target descriptor identity carried by p.
func (p PendingSetColumnTenantType) Target() types.NominalTarget {
	return types.NominalTarget{
		ID:       ids.ObjectID(p.TenantTypeID),
		Schema:   p.Schema,
		Name:     p.Name,
		IsTenant: true,
	}
}

// PendingBackfillColumn tracks a column being backfilled online.
type PendingBackfillColumn struct {
	Header   PendingDDLHeader
	ColumnID ColumnID
}

// RebuildKeyTarget is the closed set of targets for PendingRebuildKey and
// StartRebuildKey.
type RebuildKeyTarget interface {
	acceptRebuildKeyTarget(rebuildKeyTargetVisitor)
}

// RebuildKeyTargetCases holds one handler for each RebuildKeyTarget variant.
//
//exhaustruct:enforce
type RebuildKeyTargetCases[R any] struct {
	Index  func(RebuildIndexTarget) R
	Unique func(RebuildUniqueTarget) R
}

// MatchRebuildKeyTarget dispatches exhaustively over target, which must be non-nil.
func MatchRebuildKeyTarget[R any](target RebuildKeyTarget, c RebuildKeyTargetCases[R]) R {
	m := &rebuildKeyTargetMatcher[R]{cases: c}
	target.acceptRebuildKeyTarget(m)
	return m.out
}

type rebuildKeyTargetVisitor interface {
	index(RebuildIndexTarget)
	unique(RebuildUniqueTarget)
}

type rebuildKeyTargetMatcher[R any] struct {
	cases RebuildKeyTargetCases[R]
	out   R
}

func (m *rebuildKeyTargetMatcher[R]) index(t RebuildIndexTarget)   { m.out = m.cases.Index(t) }
func (m *rebuildKeyTargetMatcher[R]) unique(t RebuildUniqueTarget) { m.out = m.cases.Unique(t) }

// RebuildIndexTarget names a secondary index for PendingRebuildKey or StartRebuildKey.
type RebuildIndexTarget struct{ IndexID IndexID }

// RebuildUniqueTarget names a UNIQUE constraint for PendingRebuildKey or StartRebuildKey.
type RebuildUniqueTarget struct{ ConstraintID ConstraintID }

func (t RebuildIndexTarget) acceptRebuildKeyTarget(v rebuildKeyTargetVisitor)  { v.index(t) }
func (t RebuildUniqueTarget) acceptRebuildKeyTarget(v rebuildKeyTargetVisitor) { v.unique(t) }

// PendingRebuildKey tracks a shadow index or UNIQUE constraint being built at
// KeyVersion to replace its public counterpart.
type PendingRebuildKey struct {
	Header     PendingDDLHeader
	Target     RebuildKeyTarget
	KeyVersion KeyVersion
}

func (p PendingAddIndex) DDLHeader() PendingDDLHeader            { return p.Header }
func (p PendingAddUnique) DDLHeader() PendingDDLHeader           { return p.Header }
func (p PendingAddCheck) DDLHeader() PendingDDLHeader            { return p.Header }
func (p PendingAddLink) DDLHeader() PendingDDLHeader             { return p.Header }
func (p PendingAddOnDelete) DDLHeader() PendingDDLHeader         { return p.Header }
func (p PendingSetNotNull) DDLHeader() PendingDDLHeader          { return p.Header }
func (p PendingSetColumnTenantType) DDLHeader() PendingDDLHeader { return p.Header }
func (p PendingBackfillColumn) DDLHeader() PendingDDLHeader      { return p.Header }
func (p PendingRebuildKey) DDLHeader() PendingDDLHeader          { return p.Header }

func (p PendingAddIndex) withHeader(h PendingDDLHeader) PendingDDL            { p.Header = h; return p }
func (p PendingAddUnique) withHeader(h PendingDDLHeader) PendingDDL           { p.Header = h; return p }
func (p PendingAddCheck) withHeader(h PendingDDLHeader) PendingDDL            { p.Header = h; return p }
func (p PendingAddLink) withHeader(h PendingDDLHeader) PendingDDL             { p.Header = h; return p }
func (p PendingAddOnDelete) withHeader(h PendingDDLHeader) PendingDDL         { p.Header = h; return p }
func (p PendingSetNotNull) withHeader(h PendingDDLHeader) PendingDDL          { p.Header = h; return p }
func (p PendingSetColumnTenantType) withHeader(h PendingDDLHeader) PendingDDL { p.Header = h; return p }
func (p PendingBackfillColumn) withHeader(h PendingDDLHeader) PendingDDL      { p.Header = h; return p }
func (p PendingRebuildKey) withHeader(h PendingDDLHeader) PendingDDL          { p.Header = h; return p }

func (p PendingAddIndex) acceptPendingDDL(v pendingDDLVisitor)            { v.addIndex(p) }
func (p PendingAddUnique) acceptPendingDDL(v pendingDDLVisitor)           { v.addUnique(p) }
func (p PendingAddCheck) acceptPendingDDL(v pendingDDLVisitor)            { v.addCheck(p) }
func (p PendingAddLink) acceptPendingDDL(v pendingDDLVisitor)             { v.addLink(p) }
func (p PendingAddOnDelete) acceptPendingDDL(v pendingDDLVisitor)         { v.addOnDelete(p) }
func (p PendingSetNotNull) acceptPendingDDL(v pendingDDLVisitor)          { v.setNotNull(p) }
func (p PendingSetColumnTenantType) acceptPendingDDL(v pendingDDLVisitor) { v.setColumnTenantType(p) }
func (p PendingBackfillColumn) acceptPendingDDL(v pendingDDLVisitor)      { v.backfillColumn(p) }
func (p PendingRebuildKey) acceptPendingDDL(v pendingDDLVisitor)          { v.rebuildKey(p) }

// clonePendingDDLs returns a shallow copy of src.
func clonePendingDDLs(src []PendingDDL) []PendingDDL {
	return slices.Clone(src)
}

func pendingDDLMessages(list []PendingDDL) ([]*internalv1.PendingDdl, error) {
	if len(list) == 0 {
		return nil, nil
	}
	out := make([]*internalv1.PendingDdl, len(list))
	for i, p := range list {
		if p == nil {
			return nil, fmt.Errorf("pending DDL entry %d is nil", i)
		}
		h := p.DDLHeader()
		jb := h.JobID.Bytes()
		msg := &internalv1.PendingDdl{
			JobId:   jb[:],
			Stage:   pendingStageMessage(h.Stage),
			StopSeq: h.StopSeq,
			Paused:  h.Paused,
		}
		var err error
		msg.Op = MatchPendingDDL(p, PendingDDLCases[*internalv1.PendingDdl]{
			AddIndex: func(op PendingAddIndex) *internalv1.PendingDdl {
				return &internalv1.PendingDdl{Op: &internalv1.PendingDdl_AddIndex{AddIndex: &internalv1.PendingAddIndex{IndexId: uint32(op.IndexID)}}}
			},
			AddUnique: func(op PendingAddUnique) *internalv1.PendingDdl {
				return &internalv1.PendingDdl{Op: &internalv1.PendingDdl_AddUnique{AddUnique: &internalv1.PendingAddUnique{ConstraintId: uint32(op.ConstraintID)}}}
			},
			AddCheck: func(op PendingAddCheck) *internalv1.PendingDdl {
				return &internalv1.PendingDdl{Op: &internalv1.PendingDdl_AddCheck{AddCheck: &internalv1.PendingAddCheck{ConstraintId: uint32(op.ConstraintID)}}}
			},
			AddLink: func(op PendingAddLink) *internalv1.PendingDdl {
				return &internalv1.PendingDdl{Op: &internalv1.PendingDdl_AddLink{AddLink: &internalv1.PendingAddLink{LinkId: uint32(op.LinkID)}}}
			},
			AddOnDelete: func(op PendingAddOnDelete) *internalv1.PendingDdl {
				return &internalv1.PendingDdl{Op: &internalv1.PendingDdl_AddOnDelete{AddOnDelete: &internalv1.PendingAddOnDelete{HookId: uint32(op.HookID)}}}
			},
			SetNotNull: func(op PendingSetNotNull) *internalv1.PendingDdl {
				return &internalv1.PendingDdl{Op: &internalv1.PendingDdl_SetNotNull{SetNotNull: &internalv1.PendingSetNotNull{ColumnId: uint32(op.ColumnID)}}}
			},
			SetColumnTenantType: func(op PendingSetColumnTenantType) *internalv1.PendingDdl {
				return &internalv1.PendingDdl{Op: &internalv1.PendingDdl_SetColumnTenantType{SetColumnTenantType: &internalv1.PendingSetColumnTenantType{
					ColumnId:     uint32(op.ColumnID),
					TenantTypeId: uint64(op.TenantTypeID),
					SchemaName:   op.Schema,
					TypeName:     op.Name,
					NullChange:   pendingNullChangeMessage(op.NullChange),
				}}}
			},
			BackfillColumn: func(op PendingBackfillColumn) *internalv1.PendingDdl {
				return &internalv1.PendingDdl{Op: &internalv1.PendingDdl_BackfillColumn{BackfillColumn: &internalv1.PendingBackfillColumn{ColumnId: uint32(op.ColumnID)}}}
			},
			RebuildKey: func(op PendingRebuildKey) *internalv1.PendingDdl {
				if op.Target == nil {
					err = fmt.Errorf("pending DDL entry %d rebuild_key has nil target", i)
					return &internalv1.PendingDdl{}
				}
				rk := &internalv1.PendingRebuildKey{KeyVersion: uint32(op.KeyVersion)}
				rk.Target = MatchRebuildKeyTarget(op.Target, RebuildKeyTargetCases[*internalv1.PendingRebuildKey]{
					Index: func(t RebuildIndexTarget) *internalv1.PendingRebuildKey {
						return &internalv1.PendingRebuildKey{Target: &internalv1.PendingRebuildKey_IndexId{IndexId: uint32(t.IndexID)}}
					},
					Unique: func(t RebuildUniqueTarget) *internalv1.PendingRebuildKey {
						return &internalv1.PendingRebuildKey{Target: &internalv1.PendingRebuildKey_ConstraintId{ConstraintId: uint32(t.ConstraintID)}}
					},
				}).Target
				return &internalv1.PendingDdl{Op: &internalv1.PendingDdl_RebuildKey{RebuildKey: rk}}
			},
		}).Op
		if err != nil {
			return nil, err
		}
		out[i] = msg
	}
	return out, nil
}

func pendingDDLsOf(msgs []*internalv1.PendingDdl) ([]PendingDDL, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	out := make([]PendingDDL, len(msgs))
	for i, m := range msgs {
		if m == nil {
			return nil, fmt.Errorf("pending DDL entry %d is nil", i)
		}
		jid, err := ids.JobIDFromBytes(m.GetJobId())
		if err != nil {
			return nil, fmt.Errorf("pending DDL entry %d: %w", i, err)
		}
		stage, err := pendingStageOf(m.GetStage())
		if err != nil {
			return nil, fmt.Errorf("pending DDL entry %d: %w", i, err)
		}
		h := PendingDDLHeader{
			JobID:   jid,
			Stage:   stage,
			StopSeq: m.GetStopSeq(),
			Paused:  m.GetPaused(),
		}
		switch op := m.GetOp().(type) {
		case *internalv1.PendingDdl_AddIndex:
			if op.AddIndex == nil {
				return nil, fmt.Errorf("pending DDL entry %d has nil add_index payload", i)
			}
			out[i] = PendingAddIndex{Header: h, IndexID: IndexID(op.AddIndex.GetIndexId())}
		case *internalv1.PendingDdl_AddUnique:
			if op.AddUnique == nil {
				return nil, fmt.Errorf("pending DDL entry %d has nil add_unique payload", i)
			}
			out[i] = PendingAddUnique{Header: h, ConstraintID: ConstraintID(op.AddUnique.GetConstraintId())}
		case *internalv1.PendingDdl_AddCheck:
			if op.AddCheck == nil {
				return nil, fmt.Errorf("pending DDL entry %d has nil add_check payload", i)
			}
			out[i] = PendingAddCheck{Header: h, ConstraintID: ConstraintID(op.AddCheck.GetConstraintId())}
		case *internalv1.PendingDdl_AddLink:
			if op.AddLink == nil {
				return nil, fmt.Errorf("pending DDL entry %d has nil add_link payload", i)
			}
			out[i] = PendingAddLink{Header: h, LinkID: LinkID(op.AddLink.GetLinkId())}
		case *internalv1.PendingDdl_AddOnDelete:
			if op.AddOnDelete == nil {
				return nil, fmt.Errorf("pending DDL entry %d has nil add_on_delete payload", i)
			}
			out[i] = PendingAddOnDelete{Header: h, HookID: ids.DeleteHookID(op.AddOnDelete.GetHookId())}
		case *internalv1.PendingDdl_SetNotNull:
			if op.SetNotNull == nil {
				return nil, fmt.Errorf("pending DDL entry %d has nil set_not_null payload", i)
			}
			out[i] = PendingSetNotNull{Header: h, ColumnID: ColumnID(op.SetNotNull.GetColumnId())}
		case *internalv1.PendingDdl_SetColumnTenantType:
			if op.SetColumnTenantType == nil {
				return nil, fmt.Errorf("pending DDL entry %d has nil set_column_tenant_type payload", i)
			}
			nc, err := pendingNullChangeOf(op.SetColumnTenantType.GetNullChange())
			if err != nil {
				return nil, fmt.Errorf("pending DDL entry %d: %w", i, err)
			}
			out[i] = PendingSetColumnTenantType{
				Header:       h,
				ColumnID:     ColumnID(op.SetColumnTenantType.GetColumnId()),
				TenantTypeID: ids.TenantTypeID(op.SetColumnTenantType.GetTenantTypeId()),
				Schema:       op.SetColumnTenantType.GetSchemaName(),
				Name:         op.SetColumnTenantType.GetTypeName(),
				NullChange:   nc,
			}
		case *internalv1.PendingDdl_BackfillColumn:
			if op.BackfillColumn == nil {
				return nil, fmt.Errorf("pending DDL entry %d has nil backfill_column payload", i)
			}
			out[i] = PendingBackfillColumn{Header: h, ColumnID: ColumnID(op.BackfillColumn.GetColumnId())}
		case *internalv1.PendingDdl_RebuildKey:
			if op.RebuildKey == nil {
				return nil, fmt.Errorf("pending DDL entry %d has nil rebuild_key payload", i)
			}
			var target RebuildKeyTarget
			switch rt := op.RebuildKey.GetTarget().(type) {
			case *internalv1.PendingRebuildKey_IndexId:
				target = RebuildIndexTarget{IndexID: IndexID(rt.IndexId)}
			case *internalv1.PendingRebuildKey_ConstraintId:
				target = RebuildUniqueTarget{ConstraintID: ConstraintID(rt.ConstraintId)}
			default:
				return nil, fmt.Errorf("pending DDL entry %d rebuild_key has unknown or missing target", i)
			}
			out[i] = PendingRebuildKey{
				Header:     h,
				Target:     target,
				KeyVersion: KeyVersion(op.RebuildKey.GetKeyVersion()),
			}
		default:
			return nil, fmt.Errorf("pending DDL entry %d has unknown or missing op", i)
		}
	}
	return out, nil
}

type pendingOwnership struct {
	rebuildIndexes map[IndexID]bool
	rebuildUniques map[ConstraintID]bool
}

func validatePendingDDL(t *Table) (pendingOwnership, error) {
	own := pendingOwnership{
		rebuildIndexes: map[IndexID]bool{},
		rebuildUniques: map[ConstraintID]bool{},
	}
	seenJobs := make(map[ids.JobID]bool, len(t.PendingDDL))
	ownedCols := map[ColumnID]SchemaStage{}
	alteredCols := map[ColumnID]bool{}
	ownedIndexes := map[IndexID]SchemaStage{}
	ownedUniques := map[ConstraintID]SchemaStage{}
	ownedChecks := map[ConstraintID]SchemaStage{}
	ownedLinks := map[LinkID]SchemaStage{}
	ownedHooks := map[ids.DeleteHookID]SchemaStage{}

	indexByID := func(id IndexID) (Index, bool) {
		for _, ix := range t.Indexes {
			if ix.ID == id {
				return ix, true
			}
		}
		return Index{}, false
	}
	uniqueByID := func(id ConstraintID) (Unique, bool) {
		for _, u := range t.Uniques {
			if u.ID == id {
				return u, true
			}
		}
		return Unique{}, false
	}
	checkByID := func(id ConstraintID) (Check, bool) {
		for _, c := range t.Checks {
			if c.ID == id {
				return c, true
			}
		}
		return Check{}, false
	}
	linkByID := func(id LinkID) (Link, bool) {
		for _, l := range t.Links {
			if l.ID == id {
				return l, true
			}
		}
		return Link{}, false
	}
	hookByID := func(id ids.DeleteHookID) (OnDeleteEmit, bool) {
		for _, h := range t.OnDeleteEmits {
			if h.ID == id {
				return h, true
			}
		}
		return OnDeleteEmit{}, false
	}
	checkOwnedCol := func(id ColumnID, stage SchemaStage) error {
		if id == 0 {
			return fmt.Errorf("the table %d has a pending DDL with column ID 0", t.ID)
		}
		if _, dup := ownedCols[id]; dup {
			return fmt.Errorf("the table %d has two pending DDL operations on column %d", t.ID, id)
		}
		ownedCols[id] = stage
		return nil
	}
	checkAlteredCol := func(id ColumnID) (Column, error) {
		if id == 0 {
			return Column{}, fmt.Errorf("the table %d has a pending DDL with column ID 0", t.ID)
		}
		if alteredCols[id] {
			return Column{}, fmt.Errorf("the table %d has two pending DDL operations altering column %d", t.ID, id)
		}
		pos, found := t.ColumnIndex(id)
		if !found {
			return Column{}, fmt.Errorf("the table %d has a pending DDL targeting missing column %d", t.ID, id)
		}
		c := t.Columns[pos]
		if c.Stage != StagePublic {
			return Column{}, fmt.Errorf("the table %d has a pending DDL altering non-public column %d", t.ID, id)
		}
		alteredCols[id] = true
		return c, nil
	}

	for i, p := range t.PendingDDL {
		if p == nil {
			return own, fmt.Errorf("the table %d has a nil pending DDL at index %d", t.ID, i)
		}
		h := p.DDLHeader()
		if h.JobID.IsZero() {
			return own, fmt.Errorf("the table %d has a pending DDL with zero job ID", t.ID)
		}
		if seenJobs[h.JobID] {
			return own, fmt.Errorf("the table %d has two pending DDL entries with job ID %s", t.ID, h.JobID)
		}
		seenJobs[h.JobID] = true
		if !isActiveDDLStage(h.Stage) {
			return own, fmt.Errorf("the table %d pending DDL %s has invalid stage %s", t.ID, h.JobID, h.Stage)
		}
		err := MatchPendingDDL(p, PendingDDLCases[error]{
			AddIndex: func(op PendingAddIndex) error {
				if op.IndexID == 0 {
					return fmt.Errorf("the table %d pending add_index has index ID 0", t.ID)
				}
				if _, dup := ownedIndexes[op.IndexID]; dup {
					return fmt.Errorf("the table %d has two pending DDL entries for index %d", t.ID, op.IndexID)
				}
				ix, found := indexByID(op.IndexID)
				if !found {
					return fmt.Errorf("the table %d pending add_index references missing index %d", t.ID, op.IndexID)
				}
				if ix.Stage != h.Stage {
					return fmt.Errorf("the table %d pending add_index %d stage %s disagrees with index stage %s", t.ID, op.IndexID, h.Stage, ix.Stage)
				}
				ownedIndexes[op.IndexID] = h.Stage
				return nil
			},
			AddUnique: func(op PendingAddUnique) error {
				if op.ConstraintID == 0 {
					return fmt.Errorf("the table %d pending add_unique has constraint ID 0", t.ID)
				}
				if _, dup := ownedUniques[op.ConstraintID]; dup {
					return fmt.Errorf("the table %d has two pending DDL entries for unique constraint %d", t.ID, op.ConstraintID)
				}
				u, found := uniqueByID(op.ConstraintID)
				if !found {
					return fmt.Errorf("the table %d pending add_unique references missing unique constraint %d", t.ID, op.ConstraintID)
				}
				if u.Stage != h.Stage {
					return fmt.Errorf("the table %d pending add_unique %d stage %s disagrees with constraint stage %s", t.ID, op.ConstraintID, h.Stage, u.Stage)
				}
				ownedUniques[op.ConstraintID] = h.Stage
				return nil
			},
			AddCheck: func(op PendingAddCheck) error {
				if h.Stage != StageWriteOnly {
					return fmt.Errorf("the table %d pending add_check must be WRITE_ONLY, got %s", t.ID, h.Stage)
				}
				if op.ConstraintID == 0 {
					return fmt.Errorf("the table %d pending add_check has constraint ID 0", t.ID)
				}
				if _, dup := ownedChecks[op.ConstraintID]; dup {
					return fmt.Errorf("the table %d has two pending DDL entries for CHECK constraint %d", t.ID, op.ConstraintID)
				}
				c, found := checkByID(op.ConstraintID)
				if !found {
					return fmt.Errorf("the table %d pending add_check references missing CHECK constraint %d", t.ID, op.ConstraintID)
				}
				if c.Stage != h.Stage {
					return fmt.Errorf("the table %d pending add_check %d stage %s disagrees with constraint stage %s", t.ID, op.ConstraintID, h.Stage, c.Stage)
				}
				ownedChecks[op.ConstraintID] = h.Stage
				return nil
			},
			AddLink: func(op PendingAddLink) error {
				if h.Stage != StageWriteOnly {
					return fmt.Errorf("the table %d pending add_link must be WRITE_ONLY, got %s", t.ID, h.Stage)
				}
				if op.LinkID == 0 {
					return fmt.Errorf("the table %d pending add_link has link ID 0", t.ID)
				}
				if _, dup := ownedLinks[op.LinkID]; dup {
					return fmt.Errorf("the table %d has two pending DDL entries for link %d", t.ID, op.LinkID)
				}
				l, found := linkByID(op.LinkID)
				if !found {
					return fmt.Errorf("the table %d pending add_link references missing link %d", t.ID, op.LinkID)
				}
				if !l.Enforced {
					return fmt.Errorf("the table %d pending add_link %d must be ENFORCED", t.ID, op.LinkID)
				}
				if l.Stage != h.Stage {
					return fmt.Errorf("the table %d pending add_link %d stage %s disagrees with link stage %s", t.ID, op.LinkID, h.Stage, l.Stage)
				}
				ownedLinks[op.LinkID] = h.Stage
				return nil
			},
			AddOnDelete: func(op PendingAddOnDelete) error {
				if h.Stage != StageWriteOnly {
					return fmt.Errorf("the table %d pending add_on_delete must be WRITE_ONLY, got %s", t.ID, h.Stage)
				}
				if op.HookID == 0 {
					return fmt.Errorf("the table %d pending add_on_delete has hook ID 0", t.ID)
				}
				if _, dup := ownedHooks[op.HookID]; dup {
					return fmt.Errorf("the table %d has two pending DDL entries for delete hook %d", t.ID, op.HookID)
				}
				hook, found := hookByID(op.HookID)
				if !found {
					return fmt.Errorf("the table %d pending add_on_delete references missing delete hook %d", t.ID, op.HookID)
				}
				if hook.Stage != h.Stage {
					return fmt.Errorf("the table %d pending add_on_delete %d stage %s disagrees with delete hook stage %s", t.ID, op.HookID, h.Stage, hook.Stage)
				}
				ownedHooks[op.HookID] = h.Stage
				return nil
			},
			SetNotNull: func(op PendingSetNotNull) error {
				if h.Stage != StageWriteOnly {
					return fmt.Errorf("the table %d pending set_not_null must be WRITE_ONLY, got %s", t.ID, h.Stage)
				}
				c, err := checkAlteredCol(op.ColumnID)
				if err != nil {
					return err
				}
				if !c.Type.Nullable() {
					return fmt.Errorf("the table %d pending set_not_null targets non-nullable column %d", t.ID, op.ColumnID)
				}
				return nil
			},
			SetColumnTenantType: func(op PendingSetColumnTenantType) error {
				if h.Stage != StageWriteOnly {
					return fmt.Errorf("the table %d pending set_column_tenant_type must be WRITE_ONLY, got %s", t.ID, h.Stage)
				}
				if op.TenantTypeID == 0 {
					return fmt.Errorf("the table %d pending set_column_tenant_type has tenant type ID 0", t.ID)
				}
				if err := types.CheckName("schema", op.Schema); err != nil {
					return fmt.Errorf("the table %d pending set_column_tenant_type %d: %w", t.ID, op.TenantTypeID, err)
				}
				if err := types.CheckName("type", op.Name); err != nil {
					return fmt.Errorf("the table %d pending set_column_tenant_type %d: %w", t.ID, op.TenantTypeID, err)
				}
				if !op.NullChange.Valid() {
					return fmt.Errorf("the table %d pending set_column_tenant_type has invalid null change %d", t.ID, op.NullChange)
				}
				c, err := checkAlteredCol(op.ColumnID)
				if err != nil {
					return err
				}
				if c.Type.Kind() != types.String {
					return fmt.Errorf("the table %d pending set_column_tenant_type targets column %d of type %s, want STRING or Nullable(STRING)", t.ID, op.ColumnID, c.Type)
				}
				if op.NullChange == TenantNullForbid && !c.Type.Nullable() {
					return fmt.Errorf("the table %d pending set_column_tenant_type NOT_NULL targets non-nullable column %d", t.ID, op.ColumnID)
				}
				if op.NullChange == TenantNullAllow && c.Type.Nullable() {
					return fmt.Errorf("the table %d pending set_column_tenant_type ALLOW_NULL targets nullable column %d", t.ID, op.ColumnID)
				}
				return nil
			},
			BackfillColumn: func(op PendingBackfillColumn) error {
				if err := checkOwnedCol(op.ColumnID, h.Stage); err != nil {
					return err
				}
				pos, found := t.ColumnIndex(op.ColumnID)
				if !found {
					return fmt.Errorf("the table %d pending backfill_column references missing column %d", t.ID, op.ColumnID)
				}
				c := t.Columns[pos]
				if c.Stage != h.Stage {
					return fmt.Errorf("the table %d pending backfill_column %d stage %s disagrees with column stage %s", t.ID, op.ColumnID, h.Stage, c.Stage)
				}
				if c.Default == nil && c.Generated == nil && !c.AutoIncrement {
					return fmt.Errorf("the table %d pending backfill_column %d has no DEFAULT, generated expression, or AUTO_INCREMENT", t.ID, op.ColumnID)
				}
				if inKeyOf(t, c.ID) {
					return fmt.Errorf("the table %d pending backfill_column %d is in the primary key or is the tenant column", t.ID, op.ColumnID)
				}
				return nil
			},
			RebuildKey: func(op PendingRebuildKey) error {
				if op.Target == nil {
					return fmt.Errorf("the table %d pending rebuild_key has nil target", t.ID)
				}
				if op.KeyVersion != KeyVersion1 {
					return fmt.Errorf("the table %d pending rebuild_key has unknown key version %d", t.ID, op.KeyVersion)
				}
				return MatchRebuildKeyTarget(op.Target, RebuildKeyTargetCases[error]{
					Index: func(rt RebuildIndexTarget) error {
						if rt.IndexID == 0 {
							return fmt.Errorf("the table %d pending rebuild_key has index ID 0", t.ID)
						}
						if _, dup := ownedIndexes[rt.IndexID]; dup {
							return fmt.Errorf("the table %d has two pending DDL entries for index %d", t.ID, rt.IndexID)
						}
						shadow, found := indexByID(rt.IndexID)
						if !found {
							return fmt.Errorf("the table %d pending rebuild_key references missing index %d", t.ID, rt.IndexID)
						}
						if shadow.Stage != h.Stage {
							return fmt.Errorf("the table %d pending rebuild_key index %d stage %s disagrees with pending stage %s", t.ID, rt.IndexID, shadow.Stage, h.Stage)
						}
						if shadow.KeyVersion != op.KeyVersion {
							return fmt.Errorf("the table %d pending rebuild_key index %d key version %d disagrees with %d", t.ID, rt.IndexID, shadow.KeyVersion, op.KeyVersion)
						}
						if _, _, err := rebuildIndexCounterparts(t, rt.IndexID); err != nil {
							return fmt.Errorf("the table %d pending rebuild_key index %d has no public counterpart on column %d", t.ID, rt.IndexID, shadow.Column)
						}
						ownedIndexes[rt.IndexID] = h.Stage
						own.rebuildIndexes[rt.IndexID] = true
						return nil
					},
					Unique: func(rt RebuildUniqueTarget) error {
						if rt.ConstraintID == 0 {
							return fmt.Errorf("the table %d pending rebuild_key has constraint ID 0", t.ID)
						}
						if _, dup := ownedUniques[rt.ConstraintID]; dup {
							return fmt.Errorf("the table %d has two pending DDL entries for unique constraint %d", t.ID, rt.ConstraintID)
						}
						shadow, found := uniqueByID(rt.ConstraintID)
						if !found {
							return fmt.Errorf("the table %d pending rebuild_key references missing unique constraint %d", t.ID, rt.ConstraintID)
						}
						if shadow.Stage != h.Stage {
							return fmt.Errorf("the table %d pending rebuild_key unique %d stage %s disagrees with pending stage %s", t.ID, rt.ConstraintID, shadow.Stage, h.Stage)
						}
						if shadow.KeyVersion != op.KeyVersion {
							return fmt.Errorf("the table %d pending rebuild_key unique %d key version %d disagrees with %d", t.ID, rt.ConstraintID, shadow.KeyVersion, op.KeyVersion)
						}
						if _, _, err := rebuildUniqueCounterparts(t, rt.ConstraintID); err != nil {
							return fmt.Errorf("the table %d pending rebuild_key unique %d has no public counterpart", t.ID, rt.ConstraintID)
						}
						ownedUniques[rt.ConstraintID] = h.Stage
						own.rebuildUniques[rt.ConstraintID] = true
						return nil
					},
				})
			},
		})
		if err != nil {
			return own, err
		}
	}

	// Ensure no non-public member exists without a matching PendingDDL entry
	// and no public or pending member references a non-public column.
	for _, c := range t.Columns {
		if !c.Stage.Valid() {
			return own, fmt.Errorf("the column %q of the table %d has invalid stage %d", c.Name, t.ID, c.Stage)
		}
		if c.Stage != StagePublic {
			if st, ok := ownedCols[c.ID]; !ok || st != c.Stage {
				return own, fmt.Errorf("the non-public column %q of the table %d has no matching pending DDL", c.Name, t.ID)
			}
		}
	}
	isPublicCol := func(id ColumnID) bool {
		pos, found := t.ColumnIndex(id)
		return found && t.Columns[pos].Stage == StagePublic
	}
	for _, ix := range t.Indexes {
		if !ix.Stage.Valid() {
			return own, fmt.Errorf("the index %d of the table %d has invalid stage %d", ix.ID, t.ID, ix.Stage)
		}
		if ix.Stage != StagePublic {
			if st, ok := ownedIndexes[ix.ID]; !ok || st != ix.Stage {
				return own, fmt.Errorf("the non-public index %d of the table %d has no matching pending DDL", ix.ID, t.ID)
			}
		}
		if !isPublicCol(ix.Column) {
			return own, fmt.Errorf("the index %d of the table %d references non-public column %d", ix.ID, t.ID, ix.Column)
		}
	}
	for _, u := range t.Uniques {
		if !u.Stage.Valid() {
			return own, fmt.Errorf("the unique constraint %q of the table %d has invalid stage %d", u.Name, t.ID, u.Stage)
		}
		if u.Stage != StagePublic {
			if st, ok := ownedUniques[u.ID]; !ok || st != u.Stage {
				return own, fmt.Errorf("the non-public unique constraint %q of the table %d has no matching pending DDL", u.Name, t.ID)
			}
		}
		for _, cid := range u.Columns {
			if !isPublicCol(cid) {
				return own, fmt.Errorf("the unique constraint %q of the table %d references non-public column %d", u.Name, t.ID, cid)
			}
		}
	}
	for _, c := range t.Checks {
		if !c.Stage.Valid() {
			return own, fmt.Errorf("the CHECK constraint %q of the table %d has invalid stage %d", c.Name, t.ID, c.Stage)
		}
		if c.Stage != StagePublic {
			if st, ok := ownedChecks[c.ID]; !ok || st != c.Stage {
				return own, fmt.Errorf("the non-public CHECK constraint %q of the table %d has no matching pending DDL", c.Name, t.ID)
			}
		}
	}
	for _, l := range t.Links {
		if !l.Stage.Valid() {
			return own, fmt.Errorf("the link %q of the table %d has invalid stage %d", l.Name, t.ID, l.Stage)
		}
		if l.Stage != StagePublic {
			if st, ok := ownedLinks[l.ID]; !ok || st != l.Stage {
				return own, fmt.Errorf("the non-public link %q of the table %d has no matching pending DDL", l.Name, t.ID)
			}
		}
		for _, cid := range l.Columns {
			if !isPublicCol(cid) {
				return own, fmt.Errorf("the link %q of the table %d references non-public column %d", l.Name, t.ID, cid)
			}
		}
	}
	for _, h := range t.OnDeleteEmits {
		if h.Stage != StagePublic {
			if st, ok := ownedHooks[h.ID]; !ok || st != h.Stage {
				return own, fmt.Errorf("the non-public delete hook %q of the table %d has no matching pending DDL", h.Name, t.ID)
			}
		}
		for _, cid := range h.ReferencedColumnIDs {
			if !isPublicCol(cid) {
				return own, fmt.Errorf("the delete hook %q of the table %d references non-public column %d", h.Name, t.ID, cid)
			}
		}
	}
	for _, in := range t.IncomingTableLinks {
		if in.Stage != StagePublic && in.Stage != StageWriteOnly {
			return own, fmt.Errorf("the incoming link %q of the table %d has invalid stage %s", in.LinkName, t.ID, in.Stage)
		}
		if in.Stage != StagePublic && (!in.Enforced || in.ChildKind != KindTable) {
			return own, fmt.Errorf("the non-public incoming link %q of the table %d must be an enforced table link", in.LinkName, t.ID)
		}
	}
	return own, nil
}
