package bind

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A Stream and a Queue share the names of a namespace with the tables, so a
// name names one of them. A statement on a Stream that names a table, and a
// statement on a table that names a Stream, find no object: they fail with
// OBJECT_NOT_FOUND, with the type of the object that the statement wanted.
//
// A statement reads the events of a Stream or a Queue as rows: the system
// columns of the read first, in a fixed order, and then the columns of the
// EventSchema in the order of their definition. The LINKs of the events lead
// from the row of an event as the LINKs of a table lead from its row. The
// events of an object with TENANT KEY are in the partition of their tenant,
// and the events of an object without it in the partition with no tenant,
// as the rows of a table are: a request with a tenant reads and writes the
// events of its tenant of an object of its tenant type, a request without a
// tenant the events of an object without TENANT KEY, and a CROSS TENANT
// query the events of every tenant of an object with TENANT KEY. A request
// out of the partition of the object fails with INVALID_REQUEST.

// Stream is a Stream or a Queue whose events a statement reads or writes.
type Stream struct {
	catalog.StreamRef
	// Schema is the name of the namespace of the object, and Object the name
	// of the object in it.
	Schema, Object           string
	SchemaIdent, ObjectIdent dberr.Ident
	// As is the name by which the statement reads the events: the alias
	// that AS gives in FROM, or Object. AsIdent carries the same name as
	// a validated dberr.Ident.
	As      string
	AsIdent dberr.Ident
	// Reads holds the columns of the events that the statement reads, by
	// their positions in Events.Columns: in a read of the events, in
	// RETURNING, and in the expressions of the generated columns and the
	// CHECK constraints of an EMIT.
	Reads *ColumnSet
}

func (*Stream) source() {}

// CreateStream is a CREATE STREAM of a Stream whose name no object has.
type CreateStream struct {
	// Namespace is the namespace of the Stream, Name the name of the
	// Stream in it, and Full the name with the namespace.
	Namespace  catalog.ObjectID
	Name, Full string
	// Def is the definition of the Stream, with the object ID 0. The
	// Stream gets its object ID when the statement runs.
	Def *catalog.Stream
}

// DropStream is a DROP STREAM of a Stream that exists, or a DROP QUEUE of a
// Queue that exists.
type DropStream struct {
	// Kind is KindStream or KindQueue.
	Kind catalog.ObjectKind
	// Namespace is the namespace of the object, Name the name of the object
	// in it, Full the name with the namespace, and ID its object ID.
	Namespace  catalog.ObjectID
	Name, Full string
	ID         catalog.ObjectID
	// Cascade is true when the statement drops the Consumers of the Stream
	// with it. Nothing depends on a Queue.
	Cascade bool
}

// TruncateStream is a TRUNCATE STREAM.
type TruncateStream struct {
	Stream Stream
}

// Emit is an EMIT, which emits one event for each row of Rows or of Query.
// The row of an event has the values of Targets before the tenant column
// that the statement fills, and then the value of ORDERING KEY when the
// statement writes it, then the value of HEADERS when the statement writes
// it, then the time of VISIBLE AT or the period of VISIBLE AFTER, and last
// the value of NAMED, when the statement writes them.
type Emit struct {
	Nested
	Stream Stream
	// Checks are the CHECK constraints of the events of Stream: the
	// DEFAULTs, the generated columns, and the checks of the values of an
	// event take the rules of a row of a table.
	Checks []Check
	// Targets holds the position in the columns of the events of each
	// column that the statement writes, with the tenant column at the end
	// when FillsTenant is set.
	Targets []int
	// FillsTenant says that the statement fills the tenant column, the last
	// target, with the tenant ID of the transaction.
	FillsTenant bool
	// Defaults holds the DEFAULT of each column that the statement does not
	// write, and Generated the expression of each generated column.
	Defaults, Generated []ColumnExpr
	// Rows holds the rows of a statement with no FROM: one for each tuple of
	// VALUES, or one row when the statement writes no VALUES. Each
	// expression reads no column. Rows is nil when Query is set.
	Rows [][]*Expr
	// Query gives the rows of a statement with FROM: one row for each event.
	// Its last item is a constant that no event reads when the statement has
	// no other item.
	Query *Query
	// HasOrderingKey says that the statement writes ORDERING KEY.
	HasOrderingKey bool
	// HasHeaders says that the statement writes HEADERS.
	HasHeaders bool
	// Visible says when the events become visible. Named says that the
	// statement writes NAMED, and IgnoreConflict that it writes ON CONFLICT
	// IGNORE.
	Visible        Visible
	Named          bool
	IgnoreConflict bool
	// Returning holds the items of RETURNING, which read the row of an
	// event: the system columns of the events, _receipt, and then the
	// columns of the events.
	Returning
	// Deferred says, for each item of Returning, that the item reads _seq,
	// _emitted_at, _visible_at, or _caused_by, whose values the commit
	// gives: the statement evaluates it when the transaction commits.
	Deferred []bool
	// RowIndexed says that each input row of the statement has a position
	// from 0: the statement has no FROM and one or more tuples of VALUES,
	// or its Query gives one event for each element of the array of a
	// standalone FROM unnest(<parameter>), in the order of the array.
	// ErrorRowIndexed says that an error of an event names its input row by
	// rowIndex: the statement has no FROM and two or more tuples of VALUES,
	// or its Query gives the events of a standalone FROM unnest.
	RowIndexed, ErrorRowIndexed bool
	// OnRowErrorSkip says that the statement has ON ROW ERROR SKIP: it
	// skips an input row whose event fails with an error of the row, and
	// emits the events of the other rows.
	OnRowErrorSkip bool
	// Async says that the statement is EMIT ASYNC INTO: it adds its events
	// to the outbox of the shard of the transaction, for the receiver that
	// the column of TENANT KEY of each event names, or for the Global Shard
	// for a target without TENANT KEY. Its Targets then have the column of
	// TENANT KEY, which the statement writes, and Tenant is nil.
	Async bool
}

// Visible is when the events of an EMIT become visible.
type Visible uint8

// The times at which the events of an EMIT become visible.
const (
	// VisibleAtCommit makes them visible at the commit.
	VisibleAtCommit Visible = iota
	// VisibleAt makes them visible at the time of VISIBLE AT.
	VisibleAt
	// VisibleAfter makes them visible the period of VISIBLE AFTER after
	// the commit.
	VisibleAfter
)

// Cancel is a CANCEL, which deletes the scheduled event of the Stream or the
// Queue Target that the receipt names, or that has the name.
type Cancel struct {
	Nested
	Target EventTarget
	// Receipt is the expression of the receipt, of the type STRING, or nil
	// when the statement names the event by its name. Name is the
	// expression of the name, of the type STRING, when Receipt is nil.
	Receipt *Expr
	Name    *Expr
}

func (*CreateStream) bound()   {}
func (*AlterStream) bound()    {}
func (*DropStream) bound()     {}
func (*TruncateStream) bound() {}
func (*Emit) bound()           {}
func (*Cancel) bound()         {}

func (s *CreateStream) accept(v statementVisitors)   { v.stream.createStream(s) }
func (s *AlterStream) accept(v statementVisitors)    { v.stream.alterStream(s) }
func (s *DropStream) accept(v statementVisitors)     { v.stream.dropStream(s) }
func (s *TruncateStream) accept(v statementVisitors) { v.stream.truncateStream(s) }
func (s *Emit) accept(v statementVisitors)           { v.stream.emit(s) }
func (s *Cancel) accept(v statementVisitors)         { v.stream.cancel(s) }

func (*CreateStream) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))   {}
func (*AlterStream) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))    {}
func (*DropStream) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))     {}
func (*TruncateStream) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}

// lookupObject returns the object that name names, and the name of its
// namespace. found is false when the namespace has no such name. It reads
// the names from c, and fails with OBJECT_NOT_FOUND when the namespace does
// not exist.
func lookupObject(name *syntax.ObjectName, c catalog.Reader) (target catalog.NameTarget, nsName string, found bool, err error) {
	ns, nsName, err := namespace(name.Schema, c)
	if err != nil {
		return catalog.NameTarget{}, "", false, err
	}
	target, found, err = c.Name(ns, name.Name.Name)
	return target, nsName, found, err
}

// stream returns the definition of the Stream name, and the name of its
// namespace. It reads the names and the definition from c. It returns
// OBJECT_NOT_FOUND when the namespace or the Stream does not exist, also
// when the name names a table.
func stream(name *syntax.ObjectName, c catalog.Reader) (*catalog.Stream, string, error) {
	target, nsName, found, err := lookupObject(name, c)
	if err != nil {
		return nil, "", err
	}
	if !found || target.Kind != catalog.KindStream {
		return nil, "", catalog.NotFound(catalog.ObjectStream, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name)))
	}
	d, found, err := c.Descriptor(target.ID)
	if err != nil {
		return nil, "", err
	}
	s, ok := d.(*catalog.Stream)
	if !found || !ok {
		return nil, "", fmt.Errorf("the name of the stream %d names no definition of a stream", target.ID)
	}
	return s, nsName, nil
}

// useEvents returns the Stream or the Queue name, of a kind among kinds,
// which the statement only uses, with the tenant of the transaction: the
// events of the tenant, the events with no tenant for a request without a
// tenant, or the events of every tenant for a CROSS TENANT query, whose
// target the object is. It reads the names and the definition from the
// catalog Uses. The definition is shared, so no stage changes it. A name
// that no object of kinds has fails with OBJECT_NOT_FOUND of the type
// notFoundType, and a request out of the partition of the events of the
// object with INVALID_REQUEST.
func (b binder) useEvents(name *syntax.ObjectName, notFoundType string, kinds ...catalog.ObjectKind) (Stream, error) {
	target, nsName, found, err := lookupObject(name, b.s.cfg.catalog.Uses)
	if err != nil {
		return Stream{}, err
	}
	full := nsName + "." + name.Name.Name
	if !found || !slices.Contains(kinds, target.Kind) {
		return Stream{}, notFoundIdent(notFoundType, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name)))
	}
	d, found, err := b.s.cfg.catalog.Uses.Descriptor(target.ID)
	if err != nil {
		return Stream{}, err
	}
	if !found {
		return Stream{}, fmt.Errorf("the name of the object %d names no definition", target.ID)
	}
	events, ok := catalog.EventsOf(d)
	if !ok {
		return Stream{}, fmt.Errorf("the name of the object %d names no definition of a stream or a queue", target.ID)
	}
	ref := catalog.StreamRef{Kind: target.Kind, ID: target.ID, Events: events, Name: full, NameIdent: qualifiedIdent(full), Every: b.s.ec.cross}
	across, err := b.checkEventsAccess(ref)
	if err != nil {
		return Stream{}, err
	}
	b.s.out.readsAcross(across)
	return Stream{StreamRef: ref, Schema: nsName, Object: name.Name.Name, SchemaIdent: schemaIdent(name.Schema), ObjectIdent: dberr.IdentOf(name.Name), As: name.Name.Name, AsIdent: dberr.IdentOf(name.Name), Reads: newColumnSet(len(events.Columns))}, nil
}

// checkEventsAccess fails with INVALID_REQUEST when the request is out of
// the partition of the events of s, as checkTableAccess does for a table: a
// request with a tenant reads and writes the events of an object with
// TENANT KEY of its tenant type, a request without a tenant those of an
// object without TENANT KEY, and a CROSS TENANT query those of an object
// with TENANT KEY. across reports whether s is a target of a CROSS TENANT
// query.
func (b binder) checkEventsAccess(s catalog.StreamRef) (across bool, err error) {
	word := objectKindWord(s.Kind)
	sID := qualifiedIdent(s.Name)
	tenantKey := s.Events.HasTenant()
	typeID, has := b.s.cfg.scope.TenantType.Get()
	switch {
	case has && !tenantKey:
		return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a request with a tenant ID cannot access the %s %s without TENANT KEY; send it without a tenant ID", word, sID))
	case has && s.Events.TenantType != typeID:
		return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the TENANT KEY %s %s has another tenant type than the tenant of the request; a request with a tenant accesses only the objects of its tenant type", word, sID))
	case has:
		return false, nil
	case b.s.ec.cross && !tenantKey:
		return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a CROSS TENANT query cannot read the %s %s without TENANT KEY; read it with a query without CROSS TENANT", word, sID))
	case b.s.ec.cross:
		return true, nil
	case tenantKey:
		return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a request without a tenant cannot access the TENANT KEY %s %s; specify the tenant on the request, or read the events of every tenant with CROSS TENANT on Query", word, sID))
	}
	return false, nil
}

// useStream returns the Stream name, as useEvents does.
func (b binder) useStream(name *syntax.ObjectName) (Stream, error) {
	return b.useEvents(name, catalog.ObjectStream, catalog.KindStream)
}

// eventColumns returns the columns of a read of the events of e: the system
// columns system, and then the columns of e.
func eventColumns(system []catalog.StreamColumn, e *catalog.EventSchema) ([]Column, []dberr.Ident) {
	out := make([]Column, 0, len(system)+len(e.Columns))
	ids := make([]dberr.Ident, 0, len(system)+len(e.Columns))
	for _, c := range system {
		out = append(out, Column{Name: c.Name, Type: c.Type})
		ids = append(ids, nameIdent("column", c.Name))
	}
	for _, c := range e.Columns {
		out = append(out, Column{Name: c.Name, Type: c.Type})
		ids = append(ids, dberr.IdentOf(c))
	}
	return out, ids
}

// eventRelation returns the relation of the events of s, with the system
// columns system and then the columns of the events, and the LINKs of the
// events. alias is the name that AS gives, or nil. Without alias, the name
// of the relation is the name of the object s, which qualifies its columns
// alone, and with qualified also with its namespace.
func eventRelation(s Stream, system []catalog.StreamColumn, qualified bool, alias *syntax.Ident) *relation {
	e := s.Events
	nameID := nameIdent("object", s.Object)
	if alias != nil {
		nameID = dberr.IdentOf(alias)
	}
	cols, colIDs := eventColumns(system, e)
	r := &relation{name: opt.Some(nameID), columns: cols, colIDs: colIDs, reads: s.Reads, schema: s.Schema, object: s.Object, events: e, eventBase: len(system), eventsID: s.ID, eventsName: s.Schema + "." + s.Object}
	if len(e.Links) > 0 {
		r.links = make(map[string]*catalog.Link, len(e.Links))
		for i := range e.Links {
			r.links[e.Links[i].Name] = &e.Links[i]
		}
	}
	if s.Every && e.HasTenant() {
		pos, _ := e.ColumnIndex(e.TenantColumn)
		r.tenant = len(system) + int(pos) + 1
	}
	switch {
	case alias != nil:
		r.qualifiers = []qualifier{{name: alias.Name}}
	case qualified:
		r.qualifiers = []qualifier{{name: s.Object}, {schema: s.Schema, name: s.Object}}
	default:
		r.qualifiers = []qualifier{{name: s.Object}}
	}
	return r
}

// streamSource binds the item name of FROM, which names a Stream, and adds
// its relation to the scope sc.
func (b binder) streamSource(name *syntax.TableName, sc *scope) (Source, error) {
	s, err := b.useStream(name.Name)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventRead(s.Kind, s.Schema, s.Object, s.Events, s.Every, b.s.ec.crossPriv()); err != nil {
		return nil, err
	}
	r := eventRelation(s, catalog.EventSystemColumns(), true, name.Alias)
	r.at = name.Pos()
	if err := sc.add(r, name.Pos()); err != nil {
		return nil, err
	}
	if name.Alias != nil {
		s.As = name.Alias.Name
		s.AsIdent = dberr.IdentOf(name.Alias)
	}
	return &s, nil
}

// bareEvents fails with INVALID_REQUEST for the item name of FROM, which
// names a Queue, a Consumer, or a Schedule, of the kind kind: their events
// have a state of delivery, which the table functions of the object read.
func bareEvents(name *syntax.TableName, kind catalog.ObjectKind, c catalog.Reader) error {
	_, nsName, _, err := lookupObject(name.Name, c)
	if err != nil {
		return err
	}
	full := nsName + "." + name.Name.Name.Name
	objectType := objQueue
	switch kind {
	case catalog.KindConsumer:
		objectType = objConsumer
	case catalog.KindSchedule:
		objectType = objSchedule
	case catalog.KindNamespace, catalog.KindTable, catalog.KindStream, catalog.KindType, catalog.KindQueue, catalog.KindEvent:
	}
	fullID := qualifiedIdent(full)
	shortID := dberr.IdentOf(name.Name.Name)
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("FROM %s names the %s %s, whose events FROM does not read; read them with unsettled_events(%s) or dead_letters(%s)", shortID, objectType.word(), fullID, shortID, shortID),
		objectType.field(), dberr.FieldIdent(reasons.MetadataObjectName, fullID))
}

// bindCreateStream binds CREATE STREAM [IF NOT EXISTS] <stream> [(<column,
// constraint, or link>, ...) [TENANT KEY (<column>)]] [SET <setting> =
// <value>, ...]. A statement that writes no elements makes a Stream whose
// events have no column and no tenant. It reads the names of the namespace
// and of the Stream through Reads, so the transaction reads that the name is
// not used. With IF NOT EXISTS, a name that an object already has binds to
// Nothing, and the statement does not check its definition.
func (b ddlBinder) bindCreateStream(s *syntax.CreateStream) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivCreate, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	if err := b.recordLinkSchemas(s.Links); err != nil {
		return nil, err
	}
	n, err := b.newObject(s.Name, s.IfNotExists, objStream)
	if err != nil || n == nil {
		return nothingOr(n, err, statements.CreateStream)
	}
	def := catalog.NewStream(0)
	if def.Schema, err = b.eventSchema(&s.EventDef, n.full, catalog.KindStream); err != nil {
		return nil, err
	}
	if err := setEventSettings(def, s.Settings, ddlsettings.Create); err != nil {
		return nil, err
	}
	return &CreateStream{Namespace: n.ns, Name: n.name, Full: n.full, Def: def}, nil
}

// newName is the name of an object that a CREATE makes: its namespace and
// the name of it, its name in it, and its name with the namespace.
type newName struct {
	ns                 catalog.ObjectID
	schema, name, full string
}

// newObject returns the name name of the object of the type objectType that
// a CREATE makes, or nil when IF NOT EXISTS finds an object with the name,
// as ifNotExists says. It reads the names of the namespace and of the
// object through Reads, so the transaction reads that the name is not used.
// A name that an object already has fails with OBJECT_ALREADY_EXISTS
// without IF NOT EXISTS, and a name that breaks the rules of names fails
// with INVALID_VALUE.
func (b ddlBinder) newObject(name *syntax.ObjectName, ifNotExists bool, objectType bindObjectType) (*newName, error) {
	ns, nsName, err := namespace(name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	n := &newName{ns: ns, schema: nsName, name: name.Name.Name, full: nsName + "." + name.Name.Name}
	_, found, err := b.s.cfg.catalog.Reads.Name(ns, n.name)
	if err != nil {
		return nil, err
	}
	if found {
		if ifNotExists {
			return nil, nil
		}
		nsID := schemaIdent(name.Schema)
		fullID := dberr.Qualified(nsID, dberr.IdentOf(name.Name))
		return nil, dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the namespace %s already has an object with the name of the %s %s", nsID, objectType.word(), fullID),
			objectType.field(),
			dberr.FieldIdent(reasons.MetadataObjectName, fullID))
	}
	if err := types.CheckNameMsg(objectType.word(), n.name); err != nil {
		return nil, err
	}
	return n, nil
}

// nothingOr returns Nothing of kind when newObject found the name and IF NOT
// EXISTS, which n nil and no err say, and err otherwise.
func nothingOr(n *newName, err error, kind statements.Kind) (Statement, error) {
	if err == nil && n == nil {
		return &Nothing{Kind: kind}, nil
	}
	return nil, err
}

// bindAlterStream binds ALTER STREAM <stream> SET <setting> = <value>,
// ... and ALTER STREAM <stream> <action>, as bindAlterEvents does.
func (b ddlBinder) bindAlterStream(s *syntax.AlterStream) (Statement, error) {
	return b.bindAlterEvents(catalog.KindStream, &s.AlterEvents)
}

// setStream sets the settings values of a CREATE STREAM or an ALTER STREAM in
// the definition def, by their names.
func setStream(def *catalog.Stream, values map[string]ddlsettings.Value) error {
	for name, v := range values {
		switch name {
		case "max_age":
			if v.Null {
				def.MaxAge = opt.None[ids.DurationMicros]()
			} else {
				def.MaxAge = opt.Some(ids.DurationMicros(v.Interval.Micros()))
			}
		case "max_bytes":
			if v.Null {
				def.MaxSize = opt.None[uint64]()
			} else {
				def.MaxSize = opt.Some(v.Size)
			}
		case "max_bytes_per_tenant":
			if v.Null {
				def.MaxSizePerTenant = opt.None[uint64]()
			} else {
				def.MaxSizePerTenant = opt.Some(v.Size)
			}
		case "on_full":
			def.OnFull = catalog.OnFullReject
			if v.Enum == "DROP_OLDEST" {
				def.OnFull = catalog.OnFullDropOldest
			}
		default:
			return fmt.Errorf("the settings of a stream have the setting %q, which a stream does not have", name)
		}
	}
	return nil
}

// bindDropStream binds DROP STREAM [IF EXISTS] <stream> [CASCADE]. It reads
// the names of the namespace and of the Stream, and the definition of the
// Stream, through Reads, so the transaction reads the definition that it
// changes. With IF EXISTS, a Stream that does not exist binds to Nothing.
func (b ddlBinder) bindDropStream(s *syntax.DropStream) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivDrop, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	def, nsName, err := stream(s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{Kind: statements.DropStream}, nil
		}
		return nil, err
	}
	ns, _, err := namespace(s.Name.Schema, b.s.cfg.catalog.Uses)
	if err != nil {
		return nil, err
	}
	if s.Cascade {
		if err := b.recordStreamConsumerDrops(def); err != nil {
			return nil, err
		}
	}
	return &DropStream{Kind: catalog.KindStream, Namespace: ns, Name: s.Name.Name.Name, Full: nsName + "." + s.Name.Name.Name, ID: def.ID, Cascade: s.Cascade}, nil
}

// bindTruncateStream binds TRUNCATE STREAM <stream>. The statement only uses
// the definition of the Stream. It truncates the events of the tenant of the
// transaction, or the events with no tenant in a transaction without a
// tenant ID.
func (b binder) bindTruncateStream(s *syntax.TruncateStream) (Statement, error) {
	st, err := b.useStream(s.Stream)
	if err != nil {
		return nil, err
	}
	ek, err := eventKindOf(st.Kind)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventPriv(authz.PrivTruncate, ek, st.Schema, st.Object); err != nil {
		return nil, err
	}
	return &TruncateStream{Stream: st}, nil
}

// The positions of the columns of an event that the commit gives.
var committedColumns = []int{catalog.SeqColumn, catalog.EmittedAtColumn, catalog.VisibleAtColumn, catalog.CausedByColumn}

// bindEmit binds EMIT INTO <stream|queue> [(<column>, ...) VALUES (<expr>,
// ...), ...] [ORDERING KEY ...] [HEADERS ...] [{VISIBLE AT ... | VISIBLE
// AFTER ...} [NAMED ... [ON CONFLICT ...]]] [FROM ... [WHERE ...] [ORDER BY
// ...]] [RETURNING ...]. The events of the target take the rules of the rows
// of a table without a primary key: a column that the statement does not
// write gets its DEFAULT or NULL, each generated column the value of its
// expression, and the values follow NOT NULL and the CHECK constraints. The
// statement fills the column of TENANT KEY with the tenant ID of the
// transaction when it does not write it. Without (<column>, ...), each
// column but the column of TENANT KEY allows NULL or has a DEFAULT, or the
// statement fails with INVALID_REQUEST.
//
// Without FROM, the statement emits one event for each tuple of VALUES, or
// one event without VALUES. With FROM, the parts of the event are the items
// of a query: the query has the FROM, the WHERE, and the ORDER BY of the
// statement, and gives one row for each event, and the statement takes at
// most one tuple of VALUES. ORDERING KEY and NAMED take STRING, HEADERS
// takes Map(STRING, STRING), VISIBLE AT takes TIMESTAMP, and VISIBLE AFTER
// takes INTERVAL. ON CONFLICT is REJECT when the statement does not write
// it.
//
// ON ROW ERROR SKIP takes a statement whose input rows have positions
// (Emit.RowIndexed), and fails with INVALID_REQUEST on another statement.
// The value of a literal of a tuple of VALUES of a statement with ON ROW
// ERROR SKIP that fails fails its row, and not the statement.
func (b binder) bindEmit(s *syntax.Emit) (Statement, error) {
	if err := b.noScheduleEvents(s.Stream, "EMIT"); err != nil {
		return nil, err
	}
	if target, _, found, err := lookupObject(s.Stream, b.s.cfg.catalog.Uses); err == nil && found && target.Kind == catalog.KindEvent {
		if s.Async {
			return nil, dberr.NewMsg(reasons.InvalidRequest,
				dberr.Sprintf("EMIT ASYNC INTO cannot target the event %s; emit synchronously with EMIT INTO", dberr.Qualified(schemaIdent(s.Stream.Schema), dberr.IdentOf(s.Stream.Name))),
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectEvent),
				dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(schemaIdent(s.Stream.Schema), dberr.IdentOf(s.Stream.Name))))
		}
		return b.bindEmitEvent(s)
	}
	use := b.useEvents
	if s.Async {
		if s.Visibility != nil {
			return nil, dberr.New(reasons.InvalidRequest, "EMIT ASYNC INTO takes no VISIBLE AT, VISIBLE AFTER, NAMED, or ON CONFLICT; emit the event without them, and let the worker of the receiver emit a timed event with EMIT INTO")
		}
		use = b.asyncTarget
	}
	st, err := use(s.Stream, catalog.ObjectStream, catalog.KindStream, catalog.KindQueue)
	if err != nil {
		return nil, err
	}
	priv := authz.PrivEmit
	if s.Async {
		priv = authz.PrivEmitAsync
	}
	ek, err := eventKindOf(st.Kind)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventPriv(priv, ek, st.Schema, st.Object); err != nil {
		return nil, err
	}
	if s.Query != nil {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("EMIT INTO the %s %s does not accept a query source; write VALUES or FROM", objectKindWord(st.Kind), qualifiedIdent(st.Name)))
	}
	if slices.ContainsFunc(s.Columns, func(id *syntax.Ident) bool { return id.Name == "_headers" }) {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("EMIT INTO the %s %s does not accept _headers in the column list; write the HEADERS clause", objectKindWord(st.Kind), qualifiedIdent(st.Name)))
	}
	out := &Emit{Stream: st, HasOrderingKey: s.OrderingKey != nil, HasHeaders: s.Headers != nil, OnRowErrorSkip: s.OnRowErrorSkip, Async: s.Async}
	t := eventRow(st)
	if out.Checks, err = b.rowChecks(t); err != nil {
		return nil, err
	}
	targets, err := insertColumns(s.Columns, t)
	if err != nil {
		return nil, err
	}
	if s.Async && st.Events.HasTenant() {
		if pos, _ := st.Events.ColumnIndex(st.Events.TenantColumn); !slices.Contains(targets, int(pos)) {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("EMIT ASYNC INTO the TENANT KEY %s %s does not write its column %s, which names the receiver tenant; write the column in (<column>, ...)", objectKindWord(st.Kind), qualifiedIdent(st.Name), dberr.IdentOf(st.Events.Columns[pos])))
		}
	}
	if s.Columns == nil {
		if err := checkOmittable(st); err != nil {
			return nil, err
		}
	}
	if s.From != nil && len(s.Values) > 1 {
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("an EMIT with FROM takes at most one tuple of VALUES, and the statement has %d", len(s.Values)))
	}
	for i, row := range s.Values {
		if len(row) != len(targets) {
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the tuple %d of VALUES has %d values, and the statement writes %d columns", i+1, len(row), len(targets)))
		}
	}
	parts, partTargets := emitParts(s, out)
	if s.From == nil {
		if out.Rows, err = b.emitRows(s, t, targets, parts, partTargets); err != nil {
			return nil, err
		}
		out.RowIndexed, out.ErrorRowIndexed = len(s.Values) > 0, len(s.Values) > 1
	} else {
		if out.Query, out.RowIndexed, err = b.emitQuery(s, t, targets, parts, partTargets); err != nil {
			return nil, err
		}
		out.ErrorRowIndexed = out.RowIndexed
	}
	if s.OnRowErrorSkip && !out.RowIndexed {
		return nil, dberr.New(reasons.InvalidRequest, "ON ROW ERROR SKIP takes an EMIT with one or more tuples of VALUES and no FROM, or an EMIT whose FROM is a standalone unnest(<parameter>) with no WHERE and no ORDER BY")
	}
	out.Targets = targets
	if !s.Async {
		out.Targets, out.FillsTenant = b.fillTenant(t, targets)
	}
	if out.Defaults, err = b.insertDefaults(t, out.Targets); err != nil {
		return nil, err
	}
	if out.Generated, err = b.generatedColumns(t); err != nil {
		return nil, err
	}
	bindReturning := b.bindEmitReturning
	if s.Async {
		bindReturning = b.bindAsyncReturning
	}
	if out.Returning, out.Deferred, err = bindReturning(s.Returning, st); err != nil {
		return nil, err
	}
	return out, nil
}

// asyncTarget returns the Stream or the Queue name, of a kind among kinds,
// as the target of an EMIT ASYNC INTO, which the statement only uses: the
// events of any partition, from a transaction of any partition, so its
// StreamRef has no tenant. It reads the names and the definition from the
// catalog Uses, and fails as useEvents does on a name that no object of
// kinds has.
func (b binder) asyncTarget(name *syntax.ObjectName, notFoundType string, kinds ...catalog.ObjectKind) (Stream, error) {
	target, nsName, found, err := lookupObject(name, b.s.cfg.catalog.Uses)
	if err != nil {
		return Stream{}, err
	}
	full := nsName + "." + name.Name.Name
	if !found || !slices.Contains(kinds, target.Kind) {
		return Stream{}, notFoundIdent(notFoundType, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name)))
	}
	d, found, err := b.s.cfg.catalog.Uses.Descriptor(target.ID)
	if err != nil {
		return Stream{}, err
	}
	if !found {
		return Stream{}, fmt.Errorf("the name of the object %d names no definition", target.ID)
	}
	events, ok := catalog.EventsOf(d)
	if !ok {
		return Stream{}, fmt.Errorf("the name of the object %d names no definition of a stream or a queue", target.ID)
	}
	ref := catalog.StreamRef{Kind: target.Kind, ID: target.ID, Events: events, Name: full, NameIdent: qualifiedIdent(full)}
	return Stream{StreamRef: ref, Schema: nsName, Object: name.Name.Name, SchemaIdent: schemaIdent(name.Schema), ObjectIdent: dberr.IdentOf(name.Name), As: name.Name.Name, AsIdent: dberr.IdentOf(name.Name), Reads: newColumnSet(len(events.Columns))}, nil
}

// canOmitColumn reports whether a column of s can be left out by an EMIT that
// does not name it: it is generated, has a DEFAULT, allows NULL, or is the
// TENANT KEY column.
func canOmitColumn(s *catalog.ColumnSchema, c catalog.Column) bool {
	return c.Generated != nil || c.Default != nil || c.Type.Nullable() || (s.HasTenant() && c.ID == s.TenantColumn)
}

// firstRequiredColumn returns the first column of s that cannot be left out by
// an EMIT without a column list, if any.
func firstRequiredColumn(s *catalog.ColumnSchema) (catalog.Column, bool) {
	for _, c := range s.Columns {
		if !canOmitColumn(s, c) {
			return c, true
		}
	}
	return catalog.Column{}, false
}

// checkOmittable fails with INVALID_REQUEST when the events of the target
// s have a column that an EMIT without (<column>, ...) cannot leave out: a
// column that is not generated, is not the column of TENANT KEY, does not
// allow NULL, and has no DEFAULT.
func checkOmittable(s Stream) error {
	c, blocked := firstRequiredColumn(&s.Events.ColumnSchema)
	if !blocked {
		return nil
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the EMIT writes no column, and the column %s of the %s %s allows no NULL and has no DEFAULT; write (<column>, ...) VALUES (...)", dberr.IdentOf(c), objectKindWord(s.Kind), qualifiedIdent(s.Name)))
}

// emitParts returns the expressions of the parts of the events of the EMIT
// s other than the values of its columns, in the order of the row of an
// event, and the type that each takes. It sets the parts that out has.
func emitParts(s *syntax.Emit, out *Emit) ([]syntax.Expr, []types.Type) {
	var parts []syntax.Expr
	var targets []types.Type
	str := types.Of(types.String)
	if s.OrderingKey != nil {
		parts, targets = append(parts, s.OrderingKey), append(targets, str)
	}
	if s.Headers != nil {
		parts, targets = append(parts, s.Headers), append(targets, headersType())
	}
	if v := s.Visibility; v != nil {
		out.Visible, out.Named, out.IgnoreConflict = VisibleAt, v.Named != nil, v.OnConflict == syntax.ConflictIgnore
		target := types.Of(types.Timestamp)
		if v.After {
			out.Visible, target = VisibleAfter, types.Of(types.Interval)
		}
		parts, targets = append(parts, v.Time), append(targets, target)
		if v.Named != nil {
			parts, targets = append(parts, v.Named), append(targets, str)
		}
	}
	return parts, targets
}

// emitRows binds the rows of the EMIT s without FROM into the columns
// targets of the event t: one row for each tuple of VALUES, or one row
// without VALUES, each with the values of the tuple and then the parts
// parts of the event, which take the types partTargets. With two or more
// tuples, an error of a tuple names it by rowIndex.
func (b binder) emitRows(s *syntax.Emit, t writeRow, targets []int, parts []syntax.Expr, partTargets []types.Type) ([][]*Expr, error) {
	tail := make([]*Expr, len(parts))
	for i, e := range parts {
		x, err := b.emitPart(e, &scope{}, partTargets[i])
		if err != nil {
			return nil, err
		}
		tail[i] = x
	}
	if len(s.Values) == 0 {
		return [][]*Expr{tail}, nil
	}
	rowB := b
	rowB.s.ec.deferRowLiteral = s.OnRowErrorSkip
	values, err := rowB.insertValues(s.Values, t, targets)
	if err != nil {
		return nil, err
	}
	rows := make([][]*Expr, len(values))
	for i, row := range values {
		rows[i] = append(row, tail...)
	}
	return rows, nil
}

// emitPart binds the expression e of a part of an event, in the scope sc,
// which takes the type target. A part of another type fails with
// TYPE_MISMATCH.
func (b binder) emitPart(e syntax.Expr, sc *scope, target types.Type) (*Expr, error) {
	x, err := b.compileAs(e, sc, typerule.Expect{T: target})
	if err != nil {
		return nil, err
	}
	if err := checkPartType(e, x.typ, target); err != nil {
		return nil, err
	}
	return x, nil
}

// checkPartType fails with TYPE_MISMATCH when the expression e of a part of
// an event, of the type typ, does not have the type target of the part.
func checkPartType(e syntax.Expr, typ, target types.Type) error {
	if typerule.IsNull(typ) {
		return nil
	}
	if target.Kind() == types.Map {
		if !typ.NonNull().Equal(target) {
			return typerule.Mismatch(e.Pos(), dberr.Sprintf("HEADERS takes %s, and the expression has the type %s", dberr.IdentOf(target), dberr.IdentOf(typ)))
		}
		return nil
	}
	if typ.Kind() != target.Kind() {
		return typerule.Mismatch(e.Pos(), dberr.Sprintf("the clause takes %s, and the expression has the type %s", dberr.IdentOf(target), dberr.IdentOf(typ)))
	}
	return nil
}

// emitQuery binds the query of the EMIT s with FROM: its items are the
// values of the tuple of VALUES, written to the columns targets of the
// event t, and then the parts parts of the event, which take the types
// partTargets. A query with no item gets the item 1, which no event reads.
// It also reports whether the query is row-indexed, as bindRowQuery does.
func (b binder) emitQuery(s *syntax.Emit, t writeRow, targets []int, parts []syntax.Expr, partTargets []types.Type) (*Query, bool, error) {
	var items []*syntax.SelectItem
	var want []types.Type
	if len(s.Values) == 1 {
		for i, e := range s.Values[0] {
			items = append(items, &syntax.SelectItem{At: e.Pos(), Expr: e})
			want = append(want, t.cols[targets[i]].Type)
		}
	}
	for i, e := range parts {
		items = append(items, &syntax.SelectItem{At: e.Pos(), Expr: e})
		want = append(want, partTargets[i])
	}
	if len(items) == 0 {
		items = []*syntax.SelectItem{{At: s.At, Expr: &syntax.Literal{At: s.At, Kind: syntax.LiteralInt, Text: syntax.NewLiteralText("1")}}}
		want = []types.Type{types.Of(types.Int64)}
	}
	q := &syntax.Query{At: s.At, Selects: []*syntax.Select{{At: s.At, Items: items, From: s.From, Where: s.Where}}, OrderBy: s.OrderBy, OrderSwitch: s.OrderSwitch}
	sc := newScope(nil)
	sc.level.targets = want
	out, indexed, _, err := b.bindRowQuery(q, sc)
	if err != nil {
		return nil, false, err
	}
	if len(out.Columns) != len(items) {
		return nil, false, fmt.Errorf("the query of EMIT gives %d columns for %d parts of the event", len(out.Columns), len(items))
	}
	n := 0
	if len(s.Values) == 1 {
		n = len(targets)
	}
	for i := range n {
		if col := t.cols[targets[i]]; !col.Type.Accepts(out.Columns[i].Type) {
			return nil, false, typerule.Mismatch(items[i].At, dberr.Sprintf("the expression has the type %s, and the column %s has the type %s", dberr.IdentOf(out.Columns[i].Type), dberr.IdentOf(col), dberr.IdentOf(col.Type)))
		}
	}
	for i, e := range parts {
		if err := checkPartType(e, out.Columns[n+i].Type, partTargets[i]); err != nil {
			return nil, false, err
		}
	}
	return out, indexed, nil
}

// headersType returns the type of the headers of an event.
func headersType() types.Type { return catalog.EventSystemColumns()[catalog.HeadersColumn].Type }

// bindCancel binds CANCEL ON <target> { RECEIPT <receipt> | NAMED <name> }.
// The target is a Stream or a Queue whose events are in the partition of
// the transaction. The receipt and the name take STRING.
func (b binder) bindCancel(s *syntax.Cancel) (Statement, error) {
	if err := b.noScheduleEvents(s.Target, "CANCEL"); err != nil {
		return nil, err
	}
	if err := b.noEventLog(s.Target, "CANCEL"); err != nil {
		return nil, err
	}
	target, err := b.eventTarget(s.Target, dberr.Sprintf("CANCEL"), catalog.ObjectStream, catalog.KindStream, catalog.KindQueue)
	if err != nil {
		return nil, err
	}
	ek, err := eventKindOf(target.Kind)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventPriv(authz.PrivEmit, ek, target.Schema, target.Object); err != nil {
		return nil, err
	}
	what, expr := dberr.Sprintf("RECEIPT"), s.Receipt
	if expr == nil {
		what, expr = dberr.Sprintf("NAMED"), s.Name
	}
	x, err := b.compileForParam(expr, &scope{}, types.Of(types.String))
	if err != nil {
		return nil, err
	}
	if !typerule.IsNull(x.typ) && x.typ.Kind() != types.String {
		return nil, typerule.Mismatch(expr.Pos(), dberr.Sprintf("%s of CANCEL takes STRING, and the expression has the type %s", what, dberr.IdentOf(x.typ)))
	}
	if s.Receipt != nil {
		return &Cancel{Target: target, Receipt: x}, nil
	}
	return &Cancel{Target: target, Name: x}, nil
}

// bindEmitReturning binds the items of RETURNING of an EMIT into the Stream
// or the Queue s. items is nil when the statement has no RETURNING. The
// items read the system columns of the event, _receipt, and the columns of
// the event, by the rules of the items of a SELECT. It returns, for each
// item, whether it reads a column whose value the commit gives, as
// committedReturning says.
func (b binder) bindEmitReturning(items []*syntax.SelectItem, s Stream) (Returning, []bool, error) {
	if items == nil {
		return Returning{}, nil, nil
	}
	return b.committedReturning(items, eventRelation(s, emitReturningColumns(), true, nil), committedColumns)
}

// The positions of the columns of an event of EMIT ASYNC INTO that the
// commit gives, and of those that the receiver gives or that the event does
// not have, which RETURNING of the statement cannot read.
var (
	asyncCommittedColumns = []int{catalog.EmittedAtColumn, catalog.CausedByColumn}
	asyncReceiverColumns  = []int{catalog.SeqColumn, catalog.VisibleAtColumn, catalog.ReceiptColumn}
)

// bindAsyncReturning binds the items of RETURNING of an EMIT ASYNC INTO the
// Stream or the Queue s, as bindEmitReturning does. An item that reads
// _seq, _visible_at, or _receipt, which the receiver gives or which the
// event does not have, fails with INVALID_REQUEST, and so does RETURNING *,
// which reads them. An item that follows a LINK of the event fails with
// INVALID_REQUEST too: the LINK leads to the rows of the partition of the
// receiver, and the transaction reads its own partition. An item that reads
// _emitted_at or _caused_by reads a value that the commit gives.
func (b binder) bindAsyncReturning(items []*syntax.SelectItem, s Stream) (Returning, []bool, error) {
	if items == nil {
		return Returning{}, nil, nil
	}
	for _, item := range items {
		if item.Star {
			return Returning{}, nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("RETURNING of EMIT ASYNC INTO at the offset %d reads *, which has _seq, _visible_at, and _receipt; name the columns that it returns", item.At))
		}
	}
	r := eventRelation(s, emitReturningColumns(), true, nil)
	r.asyncEvent = true
	return b.returningOf(items, r, asyncCommittedColumns, asyncReceiverColumns)
}

// committedReturning binds the items of RETURNING of a statement that adds
// events, which read the relation r of an event, and returns, for each
// item, whether it reads one of the columns committed, whose values the
// commit gives. The statement evaluates such an item at the commit, when no
// statement runs, so it must not run a subquery, follow a path, or call a
// volatile function: such an item fails with INVALID_REQUEST.
func (b binder) committedReturning(items []*syntax.SelectItem, r *relation, committed []int) (Returning, []bool, error) {
	return b.returningOf(items, r, committed, nil)
}

// returningOf binds the items of RETURNING as committedReturning does, and
// fails with INVALID_REQUEST on an item that reads one of the columns
// refused, whose values the statement does not have.
func (b binder) returningOf(items []*syntax.SelectItem, r *relation, committed, refused []int) (Returning, []bool, error) {
	sc := newScope(nil)
	sc.put(r)
	qb := b
	qb.s.ec.returning = true
	var out Returning
	var deferred []bool
	for _, item := range items {
		sc.level.reads = map[int]bool{}
		subqueries, paths := len(b.s.out.subqueries), len(b.s.out.paths)
		res, err := qb.selectItems([]*syntax.SelectItem{item}, sc)
		if err != nil {
			return Returning{}, nil, err
		}
		for _, slot := range refused {
			if sc.level.reads[slot] {
				return Returning{}, nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("RETURNING of EMIT ASYNC INTO at the offset %d reads _seq, _visible_at, or _receipt, which the receiver of the event gives later or the event does not have", item.At))
			}
		}
		for _, x := range res.items {
			d := false
			for _, slot := range committed {
				localSlot, isLocal := x.LocalSlot()
				if item.Star && isLocal && localSlot == slot || !item.Star && sc.level.reads[slot] {
					d = true
				}
			}
			if d && (x.Volatile || len(b.s.out.subqueries) > subqueries || len(b.s.out.paths) > paths) {
				return Returning{}, nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the item of RETURNING at the offset %d reads a column whose value the commit gives, such as _seq, with a subquery, a path, or a volatile function; compute it from the values that the statement returns", item.At))
			}
			deferred = append(deferred, d)
		}
		out.Columns = append(out.Columns, res.cols...)
		out.Items = append(out.Items, res.items...)
	}
	sc.level.reads = nil
	return out, deferred, nil
}

// emitReturningColumns returns the system columns of the row of an event
// that RETURNING of an EMIT reads: those of EventSystemColumns, and then
// _receipt, which is NULL for an event without VISIBLE AT and VISIBLE
// AFTER.
func emitReturningColumns() []catalog.StreamColumn {
	sched := catalog.ScheduledSystemColumns()
	out := slices.Clone(sched)
	receipt := &out[catalog.ReceiptColumn]
	receipt.Type = mustNullable(receipt.Type)
	return out
}

// mustNullable returns Nullable(t) for a type t that can be Nullable.
func mustNullable(t types.Type) types.Type {
	n, err := types.NullableOf(t)
	if err != nil {
		panic("bind: the type " + t.String() + " cannot be Nullable: " + err.Error()) // unreachable: called only on STRING (_receipt)
	}
	return n
}
