package exec

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

var deleteHookMetaReasons = reasons.NewTable(reasons.Cases[bool]{
	ValueOutOfRange:       true,
	DivisionByZero:        true,
	NotNullViolation:      true,
	CheckViolation:        true,
	InvalidValue:          true,
	SizeLimitExceeded:     true,
	TxConflict:            false,
	LeaderUnavailable:     false,
	IssuerKeysUnavailable: false,
	CommitResultUnknown:   false,
	QueryKilled:           false,
	AssertionFailed:       false,
	ReceiptInvalid:        false,
	WatermarkInvalid:      false,
	IdempotencyKeyReused:  false,
	ReferenceViolation:    false,
	DependentsExist:       false,
	JobInProgress:         false,
	InvalidState:          false,
	TenantNotDrained:      false,
	TenantFenced:          false,
	UniqueViolation:       false,
	NamedEventExists:      false,
	ObjectAlreadyExists:   false,
	ObjectNotFound:        false,
	SqlSyntax:             false,
	TypeMismatch:          false,
	TenantMismatch:        false,
	InvalidRequest:        false,
	BufferFull:            false,
	TenantQuotaExceeded:   false,
	DiskFull:              false,
	TxTooLarge:            false,
	SnapshotExpired:       false,
	ServerBusy:            false,
	DeadlineExceeded:      false,
	Cancelled:             false,
	PermissionDenied:      false,
	Unauthenticated:       false,
	Unimplemented:         false,
	Internal:              false,
})

// recordDeleteHookUses records descriptor and column-part uses for every
// target Stream or Queue referenced by hooks.
func recordDeleteHookUses(uses SchemaUseRecorder, hooks []bind.DeleteHook) {
	for _, h := range hooks {
		if h.Target.Kind == catalog.KindQueue {
			uses.UseQueue(h.Target.ID, h.TargetSchema, h.TargetObject, h.Target.NameIdent)
		} else {
			uses.UseStream(h.Target.ID, h.TargetSchema, h.TargetObject, h.Target.NameIdent)
		}
		var defIDs, genIDs []catalog.ColumnID
		if len(h.Defaults) > 0 {
			defIDs = make([]catalog.ColumnID, len(h.Defaults))
			for i, d := range h.Defaults {
				defIDs[i] = h.Target.Events.Columns[d.Pos].ID
			}
		}
		if len(h.Generated) > 0 {
			genIDs = make([]catalog.ColumnID, len(h.Generated))
			for i, g := range h.Generated {
				genIDs[i] = h.Target.Events.Columns[g.Pos].ID
			}
		}
		uses.UseStreamColumns(h.Target, h.TargetSchema, h.TargetObject, h.Target.NameIdent, txn.ColumnUse{
			Defaults:  defIDs,
			Generated: genIDs,
		})
	}
}

// validateDeleteHooks evaluates every StagePublic and StageWriteOnly ON DELETE
// EMIT INTO hook attached to table for row, enforcing event validation, single
// event size (1 MiB), and cumulative per-row delete write cap (64 MiB),
// without emitting any event.
func (d *tableDML) validateDeleteHooks(table bind.Table, ct codec.Table, row codec.Row, env *bind.Env) error {
	if len(table.DeleteHooks) == 0 {
		return nil
	}
	total, err := rowwrite.DeleteWriteSize(d.acct, ct, row)
	if err != nil {
		return err
	}
	for _, h := range table.DeleteHooks {
		ev, matched, err := buildDeleteHookEvent(h, d.tenant, row.Values, env, [16]byte{})
		if err != nil {
			return wrapDeleteHookErr(err, table.NameIdent, h)
		}
		if !matched {
			continue
		}
		total += int64(access.EventWriteSize(ev))
		if total > account.WritesMax {
			return rowDeleteWritesLimitErr(table.NameIdent, h, total)
		}
	}
	return nil
}

// emitDeleteHooks evaluates and stages every matching StagePublic ON DELETE
// EMIT INTO hook in declaration order per deleted row in removed. It must be
// invoked inside a transaction savepoint when len(removed) > 0 so any failure
// discards both row deletions and earlier staged hook events.
func (d *tableDML) emitDeleteHooks(table bind.Table, ct codec.Table, removed []rowwrite.Change, env *bind.Env) error {
	wroteTarget := map[catalog.ObjectID]bool{}
	for _, ch := range removed {
		row := *ch.Old
		total, err := rowwrite.DeleteWriteSize(d.acct, ct, row)
		if err != nil {
			return err
		}
		for _, h := range table.DeleteHooks {
			if h.Stage != catalog.StagePublic {
				continue
			}
			ev, matched, err := buildDeleteHookEvent(h, d.tenant, row.Values, env, d.lead.NewV7())
			if err != nil {
				return wrapDeleteHookErr(err, table.NameIdent, h)
			}
			if !matched {
				continue
			}
			total += int64(access.EventWriteSize(ev))
			if total > account.WritesMax {
				return rowDeleteWritesLimitErr(table.NameIdent, h, total)
			}
			targetRef := streamInTenant(h.Target, d.tenant)
			if _, err := emitEvent(d.events, d.lead, targetRef, ev, Visibility{Kind: bind.VisibleAtCommit}); err != nil {
				return err
			}
			if !wroteTarget[targetRef.ID] {
				wroteTarget[targetRef.ID] = true
				access.WroteStream(d.precond, targetRef)
			}
		}
	}
	return nil
}

func buildDeleteHookEvent(h bind.DeleteHook, tn tenant.Key, row []types.Value, env *bind.Env, evID [16]byte) (logentry.StreamEvent, bool, error) {
	if where, hasWhere := h.Where.Get(); hasWhere {
		v, err := where.Eval(row, env)
		if err != nil {
			return logentry.StreamEvent{}, false, err
		}
		if v.IsNull() || !v.AsBool() {
			return logentry.StreamEvent{}, false, nil
		}
	}
	values := make([]types.Value, len(h.Target.Events.Columns))
	for i := range values {
		values[i] = types.Null()
	}
	if h.FillsTenant {
		values[h.DstTenantPos] = row[h.SrcTenantPos]
	}
	for i, pos := range h.TargetPos {
		v, err := h.Values[i].Eval(row, env)
		if err != nil {
			return logentry.StreamEvent{}, false, err
		}
		values[pos] = v
	}
	for _, def := range h.Defaults {
		v, err := def.Value.Eval(nil, env)
		if err != nil {
			return logentry.StreamEvent{}, false, err
		}
		values[def.Pos] = v
	}
	for _, g := range h.Generated {
		v, err := g.Value.Eval(values, env)
		if err != nil {
			return logentry.StreamEvent{}, false, err
		}
		values[g.Pos] = v
	}
	e := access.Event{Values: values}
	if ord, hasOrd := h.OrderingKey.Get(); hasOrd {
		v, err := ord.Eval(row, env)
		if err != nil {
			return logentry.StreamEvent{}, false, err
		}
		if !v.IsNull() {
			e.HasOrderingKey, e.OrderingKey = true, v.AsString()
		}
	}
	if hdr, hasHdr := h.Headers.Get(); hasHdr {
		v, err := hdr.Eval(row, env)
		if err != nil {
			return logentry.StreamEvent{}, false, err
		}
		if v.IsNull() {
			return logentry.StreamEvent{}, false, dberr.New(reasons.InvalidValue, "the HEADERS of the event are NULL; write a Map(STRING, STRING), or no HEADERS for an event with no headers")
		}
		for i := range v.Entries() {
			name, val := v.Entry(i)
			e.Headers = append(e.Headers, logentry.StreamHeader{Name: name.AsString(), Value: logentry.NewEventText(val.AsString())})
		}
	}
	ev, err := access.NewEvent(streamInTenant(h.Target, tn), e, evID)
	if err != nil {
		return logentry.StreamEvent{}, false, err
	}
	if err := checkDeleteHookChecks(h, e.Values, env); err != nil {
		return logentry.StreamEvent{}, false, err
	}
	return ev, true, nil
}

func checkDeleteHookChecks(h bind.DeleteHook, values []types.Value, env *bind.Env) error {
	s := h.Target
	for _, c := range h.Checks {
		ok, err := c.Holds(values, env)
		if err != nil {
			if e, isDB := errors.AsType[*dberr.Error](err); isDB {
				return e.WithinMsg(dberr.Sprintf("the condition of the CHECK constraint %s of the %s %s", c.NameIdent, dberr.IdentOf(s.Kind), s.NameIdent))
			}
			return fmt.Errorf("evaluate the CHECK constraint %q of the %s %d: %w", c.Name, s.ObjectType(), s.ID, err)
		}
		if !ok {
			fields := []dberr.FieldValue{
				dberr.FieldIdent(reasons.MetadataObjectName, s.NameIdent),
				dberr.FieldIdent(reasons.MetadataConstraint, c.NameIdent),
			}
			if fv, ok := catalog.ObjectTypeField(s.ObjectType()); ok {
				fields = append(fields, fv)
			}
			return dberr.NewMsg(reasons.CheckViolation, dberr.Sprintf("an event of the %s %s breaks the CHECK constraint %s", dberr.IdentOf(s.Kind), s.NameIdent, c.NameIdent), fields...)
		}
	}
	return nil
}

func wrapDeleteHookErr(err error, tableName dberr.Ident, h bind.DeleteHook) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return err
	}
	prefix := dberr.Sprintf("the delete hook %s of the table %s emitting into %s", h.NameIdent, tableName, h.Target.NameIdent)
	if !deleteHookMetaReasons.Get(e.Reason()) {
		return e.WithinMsg(prefix)
	}
	return e.WithinMsg(prefix).Replace(
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
		dberr.FieldIdent(reasons.MetadataObjectName, tableName),
		dberr.FieldIdent(reasons.MetadataOnDelete, h.NameIdent),
		dberr.FieldIdent(reasons.MetadataTarget, h.Target.NameIdent),
	)
}

func rowDeleteWritesLimitErr(tableName dberr.Ident, h bind.DeleteHook, total int64) error {
	return dberr.NewMsg(reasons.SizeLimitExceeded, dberr.Sprintf("the delete hook %s of the table %s emitting into %s brings the row delete writes to %d bytes, more than the limit of %d bytes", h.NameIdent, tableName, h.Target.NameIdent, total, account.WritesMax),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
		dberr.FieldIdent(reasons.MetadataObjectName, tableName),
		dberr.Field(reasons.MetadataLimit, "row_delete_writes"),
		dberr.FieldIdent(reasons.MetadataOnDelete, h.NameIdent),
		dberr.FieldIdent(reasons.MetadataTarget, h.Target.NameIdent),
	)
}
