package bind

import (
	"errors"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A Stream shares the names of a namespace with the tables, so a name names
// a table or a Stream. A statement on a Stream that names a table, and a
// statement on a table that names a Stream, find no object: they fail with
// OBJECT_NOT_FOUND, with the type of the object that the statement wanted.
//
// A statement reads the events of a Stream as the rows of the columns of
// catalog.StreamColumns. A transaction with a tenant ID reads the events of
// its tenant, a transaction without one the events with no tenant, and a
// Query without one the events of every tenant.

// Stream is a Stream that a statement reads or writes.
type Stream struct {
	catalog.StreamRef
	// Schema is the name of the namespace of the Stream, and Object the
	// name of the Stream in it.
	Schema, Object string
	// As is the name by which the statement reads the Stream: the alias
	// that AS gives it in FROM, or Object.
	As string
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

// Emit is an EMIT, which emits one event for each row of Query.
type Emit struct {
	Nested
	Stream Stream
	// Query gives the parts of the events: one row for each event, with
	// the value of TYPE, then the value of ORDERING KEY when the statement
	// writes it, then the value of HEADERS when the statement writes it,
	// then the value of PAYLOAD when the statement writes it, then the time of VISIBLE AT or the period
	// of VISIBLE AFTER, and last the value of NAMED, when the statement
	// writes them. A statement with no FROM has one row.
	Query *Query
	// HasOrderingKey says that the statement writes ORDERING KEY.
	HasOrderingKey bool
	// HasHeaders says that the statement writes HEADERS.
	HasHeaders bool
	// HasPayload says that the statement writes PAYLOAD. An event of a
	// statement without PAYLOAD has an empty payload.
	HasPayload bool
	// Visible says when the events become visible. Named says that the
	// statement writes NAMED, and IgnoreConflict that it writes ON CONFLICT
	// IGNORE.
	Visible        Visible
	Named          bool
	IgnoreConflict bool
	// Returning holds the items of RETURNING, which read the row of an
	// event, in the columns of catalog.StreamColumns, and then receipt.
	Returning
	// Deferred says, for each item of Returning, that the item reads seq,
	// emitted_at, or visible_at, whose values the commit gives: the
	// statement evaluates it when the transaction commits.
	Deferred []bool
	// RowIndexed says that Query gives one event for each element of the
	// array of a standalone FROM unnest(<parameter>), in the order of the
	// array: an error of an event names its element by rowIndex.
	RowIndexed bool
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

// Cancel is a CANCEL, which deletes the scheduled event that the receipt
// names, or the scheduled event of the Stream with the name.
type Cancel struct {
	Nested
	// Receipt is the expression of the receipt, of the type STRING, or nil
	// when the statement names the event by Stream and name.
	Receipt *Expr
	// Stream is the Stream of the event, and Name the expression of its
	// name, of the type STRING, when Receipt is nil.
	Stream Stream
	Name   *Expr
}

func (*CreateStream) bound()   {}
func (*AlterStream) bound()    {}
func (*DropStream) bound()     {}
func (*TruncateStream) bound() {}
func (*Emit) bound()           {}
func (*Cancel) bound()         {}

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
	full := nsName + "." + name.Name.Name
	if !found || target.Kind != catalog.KindStream {
		return nil, "", notFound(catalog.ObjectStream, full)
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

// useStream returns the Stream name, which the statement only uses, with
// the tenant of the transaction: the events of the tenant, the events with
// no tenant for a request without a tenant, or the events of every tenant
// for a CROSS TENANT query, whose target the Stream is. It reads the names
// and the definition from the catalog Uses. The definition is shared, so no
// stage changes it.
func (b *binder) useStream(name *syntax.ObjectName) (Stream, error) {
	s, schema, err := stream(name, b.catalog.Uses)
	if err != nil {
		return Stream{}, err
	}
	full := schema + "." + name.Name.Name
	if b.cross {
		b.crossTargets++
	}
	return Stream{
		StreamRef: catalog.StreamRef{Def: s, Name: full, Tenant: b.tenant, Every: b.cross},
		Schema:    schema,
		Object:    name.Name.Name,
		As:        name.Name.Name,
	}, nil
}

// StreamNamed returns the Stream of the name name in the namespace schema,
// which a structured Emit names, as a statement of a transaction with the
// tenant ID tn uses it. It reads the names and the definition from c. A
// name that no Stream has fails with OBJECT_NOT_FOUND, also a name that
// breaks the rules of names.
func StreamNamed(c catalog.Reader, schema, name string, tn tenant.Key) (Stream, error) {
	b := &binder{catalog: Catalog{Uses: c}, tenant: tn}
	return b.useStream(&syntax.ObjectName{Schema: &syntax.Ident{Name: schema}, Name: &syntax.Ident{Name: name}})
}

// streamColumns returns the columns of the events of a Stream.
func streamColumns() []Column {
	cols := catalog.StreamColumns()
	out := make([]Column, len(cols))
	for i, c := range cols {
		out[i] = Column{Name: c.Name, Type: c.Type}
	}
	return out
}

// streamRelation returns the relation of the events of the Stream s, with
// the columns cols. alias is the name that AS gives, or nil.
func streamRelation(s Stream, cols []Column, alias *syntax.Ident) *relation {
	r := &relation{name: s.Object, columns: cols}
	if alias != nil {
		r.name = alias.Name
		r.qualifiers = []qualifier{{name: alias.Name}}
		return r
	}
	r.qualifiers = []qualifier{{name: s.Object}, {schema: s.Schema, name: s.Object}}
	return r
}

// streamSource binds the item name of FROM, which names a Stream, and adds
// its relation to the scope sc.
func (b *binder) streamSource(name *syntax.TableName, sc *scope) (Source, error) {
	s, err := b.useStream(name.Name)
	if err != nil {
		return nil, err
	}
	r := streamRelation(s, streamColumns(), name.Alias)
	r.at = name.Pos()
	if err := sc.add(r, name.Pos()); err != nil {
		return nil, err
	}
	if name.Alias != nil {
		s.As = name.Alias.Name
	}
	return &s, nil
}

// bindCreateStream binds CREATE STREAM [IF NOT EXISTS] <stream> [(<column,
// constraint, or link>, ...) [TENANT KEY (<column>)]] [WITH (<setting> =
// <value>, ...)], and the untyped form CREATE STREAM <stream> (<setting> =
// <value>, ...), whose events have no columns and the tenant of the
// transaction that emits them. A statement that writes neither the
// elements nor WITH has the form of either, which give the same Stream. It
// reads the names of the namespace and of the Stream through Reads, so the
// transaction reads that the name is not used. With IF NOT EXISTS, a name
// that an object already has binds to Nothing, and the statement does not
// check its definition.
func (b *binder) bindCreateStream(s *syntax.CreateStream) (Statement, error) {
	n, err := b.newObject(s.Name, s.IfNotExists, catalog.ObjectStream)
	if err != nil || n == nil {
		return nothingOr(n, err)
	}
	def := catalog.NewStream(0)
	if !s.Elements && !s.WithSettings {
		values, err := ddlsettings.UntypedStream.Check(ddlsettings.Create, s.Settings)
		if err != nil {
			return nil, err
		}
		if err := setStream(def, values); err != nil {
			return nil, err
		}
		return &CreateStream{Namespace: n.ns, Name: n.name, Full: n.full, Def: def}, nil
	}
	if def.Schema, err = b.eventSchema(&s.EventDef, s.Name, n.full, catalog.KindStream); err != nil {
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
func (b *binder) newObject(name *syntax.ObjectName, ifNotExists bool, objectType string) (*newName, error) {
	ns, nsName, err := namespace(name.Schema, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	n := &newName{ns: ns, schema: nsName, name: name.Name.Name, full: nsName + "." + name.Name.Name}
	_, found, err := b.catalog.Reads.Name(ns, n.name)
	if err != nil {
		return nil, err
	}
	word := strings.ToLower(objectType)
	if found {
		if ifNotExists {
			return nil, nil
		}
		//msgcheck:allow the message and the metadata hold the type and the name of an object, which the rule allows
		return nil, dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the namespace %s already has an object with the name of the %s %s", nsName, word, n.full),
			//msgcheck:allow the type of an object is a constant of the callers
			dberr.Field(reasons.MetadataObjectType, objectType),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, n.full))
	}
	if err := types.CheckName(word, n.name); err != nil {
		return nil, err
	}
	return n, nil
}

// nothingOr returns Nothing when newObject found the name and IF NOT EXISTS,
// which n nil and no err say, and err otherwise.
func nothingOr(n *newName, err error) (Statement, error) {
	if err == nil && n == nil {
		return &Nothing{}, nil
	}
	return nil, err
}

// bindAlterStream binds ALTER STREAM <stream> SET (<setting> = <value>,
// ...) and ALTER STREAM <stream> <action>, as bindAlterEvents does.
func (b *binder) bindAlterStream(s *syntax.AlterStream) (Statement, error) {
	return b.bindAlterEvents(catalog.KindStream, &s.AlterEvents)
}

// setStream sets the settings values of a CREATE STREAM or an ALTER STREAM in
// the definition def, by their names.
func setStream(def *catalog.Stream, values map[string]ddlsettings.Value) error {
	for name, v := range values {
		switch name {
		case "retention":
			def.Retention = catalog.RetentionLimits
			if v.Enum == "WORKQUEUE" {
				def.Retention = catalog.RetentionWorkQueue
			}
		case "max_age":
			def.HasMaxAge, def.MaxAgeMicros = !v.Null, 0
			if !v.Null {
				def.MaxAgeMicros = v.Interval.Micros()
			}
		case "max_size":
			def.HasMaxSize, def.MaxSizeBytes = !v.Null, v.Size
		case "max_size_per_tenant":
			def.HasMaxSizePerTenant, def.MaxSizePerTenantBytes = !v.Null, v.Size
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
func (b *binder) bindDropStream(s *syntax.DropStream) (Statement, error) {
	def, nsName, err := stream(s.Name, b.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{}, nil
		}
		return nil, err
	}
	ns, _, err := namespace(s.Name.Schema, b.catalog.Uses)
	if err != nil {
		return nil, err
	}
	return &DropStream{Kind: catalog.KindStream, Namespace: ns, Name: s.Name.Name.Name, Full: nsName + "." + s.Name.Name.Name, ID: def.ID, Cascade: s.Cascade}, nil
}

// bindTruncateStream binds TRUNCATE STREAM <stream>. The statement only uses
// the definition of the Stream. It truncates the events of the tenant of the
// transaction, or the events with no tenant in a transaction without a
// tenant ID.
func (b *binder) bindTruncateStream(s *syntax.TruncateStream) (Statement, error) {
	st, err := b.useStream(s.Stream)
	if err != nil {
		return nil, err
	}
	return &TruncateStream{Stream: st}, nil
}

// The positions of the columns of an event that the commit gives.
var committedColumns = []int{catalog.SeqColumn, catalog.EmittedAtColumn, catalog.VisibleAtColumn}

// receiptColumn is the column of RETURNING of an EMIT after the columns of
// the event: the receipt of an event with VISIBLE AT or VISIBLE AFTER, and
// NULL for an event without them.
const receiptColumn = "receipt"

// bindEmit binds EMIT INTO <stream> TYPE ... [PAYLOAD ...] [{VISIBLE AT ... |
// VISIBLE AFTER ...} [NAMED ... [ON CONFLICT ...]]] [FROM ... [WHERE ...]
// [ORDER BY ...]] [RETURNING ...]. The parts of the event are the items of a
// query: the query has the FROM, the WHERE, and the ORDER BY of the
// statement, and gives one row for each event. TYPE, ORDERING KEY, and
// NAMED take STRING, HEADERS takes the type of the column headers, PAYLOAD
// takes BYTES, VISIBLE AT takes TIMESTAMP, and VISIBLE AFTER takes
// INTERVAL. ON CONFLICT is REJECT when the statement does not write it.
func (b *binder) bindEmit(s *syntax.Emit) (Statement, error) {
	if s.Async {
		return nil, notBuilt("this server does not build EMIT ASYNC INTO")
	}
	if s.OnRowErrorSkip {
		return nil, notBuilt("this server does not build ON ROW ERROR SKIP")
	}
	if s.Type == nil {
		return nil, notBuilt("this server does not build typed EMIT")
	}
	st, err := b.useStream(s.Stream)
	if err != nil {
		return nil, err
	}
	str, bytesType := types.Of(types.String), types.Of(types.Bytes)
	items := []*syntax.SelectItem{{At: s.Type.Pos(), Expr: s.Type}}
	targets := []types.Type{str}
	if s.OrderingKey != nil {
		items = append(items, &syntax.SelectItem{At: s.OrderingKey.Pos(), Expr: s.OrderingKey})
		targets = append(targets, str)
	}
	out := &Emit{Stream: st, HasOrderingKey: s.OrderingKey != nil, HasHeaders: s.Headers != nil, HasPayload: s.Payload != nil}
	if s.Headers != nil {
		items = append(items, &syntax.SelectItem{At: s.Headers.Pos(), Expr: s.Headers})
		targets = append(targets, headersType())
	}
	if s.Payload != nil {
		items = append(items, &syntax.SelectItem{At: s.Payload.Pos(), Expr: s.Payload})
		targets = append(targets, bytesType)
	}
	if v := s.Visibility; v != nil {
		out.Visible, out.Named, out.IgnoreConflict = VisibleAt, v.Named != nil, v.OnConflict == syntax.ConflictIgnore
		target := types.Of(types.Timestamp)
		if v.After {
			out.Visible, target = VisibleAfter, types.Of(types.Interval)
		}
		items = append(items, &syntax.SelectItem{At: v.Time.Pos(), Expr: v.Time})
		targets = append(targets, target)
		if v.Named != nil {
			items = append(items, &syntax.SelectItem{At: v.Named.Pos(), Expr: v.Named})
			targets = append(targets, str)
		}
	}
	q := &syntax.Query{At: s.At, Selects: []*syntax.Select{{At: s.At, Items: items, From: s.From, Where: s.Where}}, OrderBy: s.OrderBy, OrderSwitch: s.OrderSwitch}
	sc := newScope(nil)
	sc.level.targets = targets
	if out.Query, out.RowIndexed, _, err = b.bindRowQuery(q, sc); err != nil {
		return nil, err
	}
	if err := checkEmitTypes(s, out, items); err != nil {
		return nil, err
	}
	if out.Returning, out.Deferred, err = b.bindEmitReturning(s.Returning, st); err != nil {
		return nil, err
	}
	return out, nil
}

// headersType returns the type of the headers of an event.
func headersType() types.Type { return catalog.StreamColumns()[catalog.HeadersColumn].Type }

// checkEmitTypes checks the types of the parts of the event of the EMIT s,
// which the items of the query of out give.
func checkEmitTypes(s *syntax.Emit, out *Emit, items []*syntax.SelectItem) error {
	cols := out.Query.Columns
	if len(cols) != len(items) {
		return fmt.Errorf("the query of EMIT gives %d columns for %d parts of the event", len(cols), len(items))
	}
	at := 0
	check := func(clause string, kinds ...types.Kind) error {
		t := cols[at].Type
		e := items[at].Expr
		at++
		if isNull(t) {
			return nil
		}
		for _, k := range kinds {
			if t.Kind() == k {
				return nil
			}
		}
		return mismatch(e.Pos(), fmt.Sprintf("%s takes %s, and the expression has the type %s", clause, kindNames(kinds), t))
	}
	if err := check("TYPE", types.String); err != nil {
		return err
	}
	if s.OrderingKey != nil {
		if err := check("ORDERING KEY", types.String); err != nil {
			return err
		}
	}
	if out.HasHeaders {
		want := headersType()
		t := cols[at].Type
		e := items[at].Expr
		at++
		if !isNull(t) && !t.NonNull().Equal(want) {
			return mismatch(e.Pos(), fmt.Sprintf("HEADERS takes %s, and the expression has the type %s", want, t))
		}
	}
	if out.HasPayload {
		if err := check("PAYLOAD", types.Bytes); err != nil {
			return err
		}
	}
	switch out.Visible {
	case VisibleAtCommit:
		return nil
	case VisibleAt:
		if err := check("VISIBLE AT", types.Timestamp); err != nil {
			return err
		}
	case VisibleAfter:
		if err := check("VISIBLE AFTER", types.Interval); err != nil {
			return err
		}
	}
	if out.Named {
		return check("NAMED", types.String)
	}
	return nil
}

// bindCancel binds CANCEL <receipt> and CANCEL FROM <stream> NAMED <name>.
// The receipt and the name take STRING. A statement with a receipt names no
// Stream: the receipt names it when the statement runs.
func (b *binder) bindCancel(s *syntax.Cancel) (Statement, error) {
	if s.On {
		return nil, notBuilt("this server does not build CANCEL ON <stream>")
	}
	if s.Stream == nil {
		x, err := b.compileForParam(s.Receipt, &scope{}, types.Of(types.String))
		if err != nil {
			return nil, err
		}
		if !isNull(x.typ) && x.typ.Kind() != types.String {
			return nil, mismatch(s.Receipt.Pos(), fmt.Sprintf("CANCEL takes a receipt of the type STRING, and the expression has the type %s", x.typ))
		}
		return &Cancel{Receipt: x}, nil
	}
	st, err := b.useStream(s.Stream)
	if err != nil {
		return nil, err
	}
	x, err := b.compileForParam(s.Name, &scope{}, types.Of(types.String))
	if err != nil {
		return nil, err
	}
	if !isNull(x.typ) && x.typ.Kind() != types.String {
		return nil, mismatch(s.Name.Pos(), fmt.Sprintf("NAMED takes STRING, and the expression has the type %s", x.typ))
	}
	return &Cancel{Stream: st, Name: x}, nil
}

// kindNames returns the names of the types of the kinds ks, such as "STRING,
// UUID, or INT64".
func kindNames(ks []types.Kind) string {
	out := ""
	for i, k := range ks {
		switch {
		case i == 0:
		case i == len(ks)-1:
			out += ", or "
		default:
			out += ", "
		}
		out += k.String()
	}
	return out
}

// bindEmitReturning binds the items of RETURNING of an EMIT into the Stream
// s. items is nil when the statement has no RETURNING. The items read the
// columns of the event and receipt, by the rules of the items of a SELECT.
// It returns, for each item, whether it reads a column whose value the
// commit gives. The statement evaluates such an item at the commit, when no
// statement runs, so it must not run a subquery, follow a path, or call a
// volatile function: such an item fails with INVALID_REQUEST.
func (b *binder) bindEmitReturning(items []*syntax.SelectItem, s Stream) (Returning, []bool, error) {
	if items == nil {
		return Returning{}, nil, nil
	}
	nullableString, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		return Returning{}, nil, err
	}
	cols := append(streamColumns(), Column{Name: receiptColumn, Type: nullableString})
	sc := newScope(nil)
	sc.put(streamRelation(s, cols, nil))
	prevReturning := b.returning
	b.returning = true
	defer func() { b.returning = prevReturning }()
	var out Returning
	var deferred []bool
	for _, item := range items {
		sc.level.reads = map[int]bool{}
		subqueries, paths := len(b.subqueries), len(b.paths)
		c, xs, _, err := b.selectItems([]*syntax.SelectItem{item}, sc)
		if err != nil {
			return Returning{}, nil, err
		}
		for _, x := range xs {
			d := false
			for _, slot := range committedColumns {
				if item.Star && x.Slot == slot || !item.Star && sc.level.reads[slot] {
					d = true
				}
			}
			if d && (x.Volatile || len(b.subqueries) > subqueries || len(b.paths) > paths) {
				return Returning{}, nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the item of RETURNING at the offset %d reads seq, emitted_at, or visible_at, whose values the commit gives, with a subquery or a volatile function; compute it from the values that the statement returns", item.At))
			}
			deferred = append(deferred, d)
		}
		out.Columns = append(out.Columns, c...)
		out.Items = append(out.Items, xs...)
	}
	sc.level.reads = nil
	return out, deferred, nil
}
