package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A Schedule is a Queue of ticks on the Global Shard: its ticks have no
// column and no tenant, so a request with a tenant, and a CROSS TENANT
// query, cannot reach them, and fail with INVALID_REQUEST. Only the
// automatic firing and TRIGGER SCHEDULE add ticks: EMIT and CANCEL on a
// Schedule fail with INVALID_REQUEST, and so does FROM <schedule>, which
// points to unsettled_events() and dead_letters(). A Schedule has no
// scheduled events and no Consumers, and INSERT INTO dead_letters() does
// not take it: those statements find no object of their kind, and fail
// with OBJECT_NOT_FOUND.

// TriggerSchedule is a TRIGGER SCHEDULE, which adds one tick to the
// Schedule at the commit. The row of the tick that RETURNING reads has the
// columns of catalog.TickReturningColumns.
type TriggerSchedule struct {
	Nested
	// Schedule is the Schedule, with the definition of its ticks, which
	// have no column.
	Schedule Stream
	// At is the expression of AT, of the type TIMESTAMP, or nil when the
	// statement has no AT: the scheduled time of the tick is then the commit
	// time.
	At *Expr
	Returning
	// Deferred says, for each item of Returning, that the item reads a
	// column whose value the commit gives: _seq, _emitted_at, _visible_at,
	// _caused_by, and _scheduled_at without AT.
	Deferred []bool
}

func (*TriggerSchedule) bound()                       {}
func (s *TriggerSchedule) accept(v statementVisitors) { v.stream.triggerSchedule(s) }

// bindTriggerSchedule binds TRIGGER SCHEDULE <schedule> [AT <time>]
// [RETURNING <item>, ...]. The request has no tenant, as for every
// statement on a Schedule. AT takes TIMESTAMP, or NULL, which the statement
// checks when it runs.
func (b eventBinder) bindTriggerSchedule(s *syntax.TriggerSchedule) (Statement, error) {
	sc, err := b.useSchedule(s.Name)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventPriv(authz.PrivTrigger, eventSchedule, sc.Schema, sc.Object); err != nil {
		return nil, err
	}
	out := &TriggerSchedule{Schedule: sc}
	if s.Time != nil {
		x, err := exprBinder(b).compileAs(s.Time, &scope{}, typerule.Expect{T: types.Of(types.Timestamp)})
		if err != nil {
			return nil, err
		}
		if !typerule.IsNull(x.typ) && x.typ.Kind() != types.Timestamp {
			return nil, typerule.Mismatch(s.Time.Pos(), dberr.Sprintf("AT of TRIGGER SCHEDULE takes TIMESTAMP, and the expression has the type %s", dberr.IdentOf(x.typ)))
		}
		out.At = x
	}
	if s.Returning != nil {
		committed := committedColumns
		if s.Time == nil {
			committed = append(committed[:len(committed):len(committed)], catalog.ScheduledAtColumn)
		}
		r := eventRelation(sc, catalog.TickReturningColumns(), true, nil)
		if out.Returning, out.Deferred, err = b.committedReturning(s.Returning, r, committed); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// useSchedule returns the Schedule name, as a statement that adds its ticks
// uses it. It reads the names and the definition from the catalog Uses. A
// name that no Schedule has fails with OBJECT_NOT_FOUND, and a request with
// a tenant with INVALID_REQUEST.
func (b eventBinder) useSchedule(name *syntax.ObjectName) (Stream, error) {
	target, nsName, found, err := lookupObject(name, b.s.cfg.catalog.Uses)
	if err != nil {
		return Stream{}, typerule.At(err, name.Pos())
	}
	full := nsName + "." + name.Name.Name
	if !found || target.Kind != catalog.KindSchedule {
		return Stream{}, typerule.At(catalog.NotFound(catalog.ObjectSchedule, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name))), name.Pos())
	}
	d, found, err := b.s.cfg.catalog.Uses.Descriptor(target.ID)
	if err != nil {
		return Stream{}, err
	}
	def, ok := d.(*catalog.Schedule)
	if !found || !ok {
		return Stream{}, fmt.Errorf("the name of the schedule %d names no definition of a schedule", target.ID)
	}
	ref := catalog.StreamRef{Kind: catalog.KindSchedule, ID: target.ID, Events: def.Events(), Name: full, NameIdent: qualifiedIdent(full), Every: b.s.ec.cross}
	across, err := b.checkEventsAccess(ref)
	if err != nil {
		return Stream{}, err
	}
	b.s.out.readsAcross(across)
	return Stream{StreamRef: ref, Schema: nsName, Object: name.Name.Name, SchemaIdent: schemaIdent(name.Schema), ObjectIdent: dberr.IdentOf(name.Name), As: name.Name.Name, Reads: newColumnSet(0)}, nil
}

// noScheduleEvents fails with INVALID_REQUEST when the name name of the
// statement stmt, which adds events or cancels a scheduled event, names a
// Schedule: only the automatic firing and TRIGGER SCHEDULE add ticks.
func (b eventBinder) noScheduleEvents(name *syntax.ObjectName, stmt dberr.ConstMsg) error {
	target, _, found, err := lookupObject(name, b.s.cfg.catalog.Uses)
	if err != nil || !found || target.Kind != catalog.KindSchedule {
		return nil
	}
	fullID := dberr.Qualified(schemaIdent(name.Schema), dberr.IdentOf(name.Name))
	return typerule.At(dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s does not take the schedule %s, whose ticks only its automatic firing and TRIGGER SCHEDULE add", dberr.Const(stmt), fullID),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchedule), dberr.FieldIdent(reasons.MetadataObjectName, fullID)), name.Pos())
}
