package bind

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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
// access.StreamColumns. A transaction with a tenant ID reads the events of
// its tenant, a transaction without one the events with no tenant, and a
// Query without one the events of every tenant.

// Stream is a Stream that a statement reads or writes.
type Stream struct {
	access.Stream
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

// AlterStream is an ALTER STREAM of a Stream that exists.
type AlterStream struct {
	// Full is the name of the Stream with its namespace.
	Full string
	// Def is the definition of the Stream after the statement: the
	// definition that the statement read, with the settings of the
	// statement.
	Def *catalog.Stream
}

// DropStream is a DROP STREAM of a Stream that exists.
type DropStream struct {
	// Namespace is the namespace of the Stream, Name the name of the
	// Stream in it, Full the name with the namespace, and ID its object ID.
	Namespace  catalog.ObjectID
	Name, Full string
	ID         catalog.ObjectID
	// Cascade is true when the statement drops the Consumers of the Stream
	// with it.
	Cascade bool
}

// TruncateStream is a TRUNCATE STREAM.
type TruncateStream struct {
	Stream Stream
	// Tenant is the tenant ID of FOR TENANT, or nil when the statement has
	// no FOR TENANT. NoTenant is true for FOR NO TENANT.
	Tenant   *Expr
	NoTenant bool
}

// Emit is an EMIT, which emits one event for each row of Query.
type Emit struct {
	Nested
	Stream Stream
	// Query gives the parts of the events: one row for each event, with
	// the value of TYPE, then the values of TENANT and of ORDERING KEY when
	// the statement writes them, then the value of each header in the
	// order of Headers, then the value of PAYLOAD, then the time of VISIBLE
	// AT or the period of VISIBLE AFTER, and last the value of NAMED, when
	// the statement writes them. A statement with no FROM has one row.
	Query *Query
	// HasTenant and HasOrderingKey say that the statement writes TENANT and
	// ORDERING KEY.
	HasTenant, HasOrderingKey bool
	// Headers are the names of the headers that the statement writes.
	Headers []string
	// Visible says when the events become visible. Named says that the
	// statement writes NAMED, and IgnoreConflict that it writes ON CONFLICT
	// IGNORE.
	Visible        Visible
	Named          bool
	IgnoreConflict bool
	// Returning holds the items of RETURNING, which read the row of an
	// event, in the columns of access.StreamColumns, and then receipt.
	Returning
	// Deferred says, for each item of Returning, that the item reads seq,
	// emitted_at, or visible_at, whose values the commit gives: the
	// statement evaluates it when the transaction commits.
	Deferred []bool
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
// names.
type Cancel struct {
	Nested
	// Receipt is the expression of the receipt, of the type STRING.
	Receipt *Expr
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
		return nil, "", notFound("stream", full)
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
// the tenant ID of the transaction. It reads the names and the definition
// from the catalog Uses. The definition is shared, so no stage changes it.
func (b *binder) useStream(name *syntax.ObjectName) (Stream, error) {
	s, schema, err := stream(name, b.catalog.Uses)
	if err != nil {
		return Stream{}, err
	}
	full := schema + "." + name.Name.Name
	_, tenanted := b.tenant.Get()
	return Stream{
		Stream: access.Stream{Def: s, Name: full, Tenant: b.tenant, Every: b.query && !tenanted},
		Schema: schema,
		Object: name.Name.Name,
		As:     name.Name.Name,
	}, nil
}

// StreamNamed returns the Stream of the name name in the namespace schema,
// which a structured Emit names, as a statement of a transaction with the
// tenant ID tn uses it. It reads the names and the definition from c. A
// name that no Stream has fails with OBJECT_NOT_FOUND, also a name that
// breaks the rules of names.
func StreamNamed(c catalog.Reader, schema, name string, tn tenant.ID) (Stream, error) {
	b := &binder{catalog: Catalog{Uses: c}, tenant: tn}
	return b.useStream(&syntax.ObjectName{Schema: &syntax.Ident{Name: schema}, Name: &syntax.Ident{Name: name}})
}

// streamColumns returns the columns of the events of a Stream.
func streamColumns() []Column {
	cols := access.StreamColumns()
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

// bindCreateStream binds CREATE STREAM [IF NOT EXISTS] <stream> [(<setting>
// = <value>, ...)]. It reads the names of the namespace and of the Stream
// through Reads, so the transaction reads that the name is not used. With IF
// NOT EXISTS, a name that an object already has binds to Nothing, and the
// statement does not check its settings.
func (b *binder) bindCreateStream(s *syntax.CreateStream) (Statement, error) {
	ns, nsName, err := namespace(s.Name.Schema, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	name := s.Name.Name.Name
	full := nsName + "." + name
	_, found, err := b.catalog.Reads.Name(ns, name)
	if err != nil {
		return nil, err
	}
	if found {
		if s.IfNotExists {
			return &Nothing{}, nil
		}
		//msgcheck:allow the message and the metadata hold the type and the name of an object, which the rule allows
		return nil, dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the namespace %s already has an object with the name of the stream %s", nsName, full),
			dberr.Field(reasons.MetadataObjectType, "stream"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full))
	}
	if err := types.CheckName("stream", name); err != nil {
		return nil, err
	}
	values, err := ddlsettings.Stream.Check(ddlsettings.Create, s.Settings)
	if err != nil {
		return nil, err
	}
	def := catalog.NewStream(0)
	if err := setStream(def, values); err != nil {
		return nil, err
	}
	return &CreateStream{Namespace: ns, Name: name, Full: full, Def: def}, nil
}

// bindAlterStream binds ALTER STREAM <stream> SET (<setting> = <value>,
// ...). It reads the names and the definition of the Stream through Reads,
// so the transaction reads the definition that it changes. retention does
// not change after CREATE STREAM.
func (b *binder) bindAlterStream(s *syntax.AlterStream) (Statement, error) {
	old, nsName, err := stream(s.Name, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	values, err := ddlsettings.Stream.Check(ddlsettings.Alter, s.Settings)
	if err != nil {
		return nil, err
	}
	def := old.Clone()
	if err := setStream(def, values); err != nil {
		return nil, err
	}
	return &AlterStream{Full: nsName + "." + s.Name.Name.Name, Def: def}, nil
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
	return &DropStream{Namespace: ns, Name: s.Name.Name.Name, Full: nsName + "." + s.Name.Name.Name, ID: def.ID, Cascade: s.Cascade}, nil
}

// bindTruncateStream binds TRUNCATE STREAM <stream> [FOR { TENANT
// <expression> | NO TENANT }]. The statement only uses the definition of
// the Stream. A transaction with a tenant ID truncates the events of its
// tenant, so FOR NO TENANT fails with TENANT_MISMATCH, and FOR TENANT with
// another tenant ID fails when it runs. A transaction without one truncates
// the events with no tenant, so FOR TENANT fails with INVALID_REQUEST.
func (b *binder) bindTruncateStream(s *syntax.TruncateStream) (Statement, error) {
	st, err := b.useStream(s.Stream)
	if err != nil {
		return nil, err
	}
	_, tenanted := b.tenant.Get()
	switch {
	case tenanted && s.NoTenant:
		return nil, dberr.New(reasons.TenantMismatch, "TRUNCATE STREAM with FOR NO TENANT names the events with no tenant, and a transaction with a tenant ID truncates only the events of its tenant")
	case !tenanted && s.Tenant != nil:
		return nil, dberr.New(reasons.InvalidRequest, "a transaction without a tenant ID cannot truncate the events of a tenant; specify the tenant ID on the request")
	}
	out := &TruncateStream{Stream: st, NoTenant: s.NoTenant}
	if s.Tenant != nil {
		if out.Tenant, err = b.tenantID(s.Tenant, "FOR TENANT"); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// The positions of the columns of an event that the commit gives.
var committedColumns = []int{access.SeqColumn, access.EmittedAtColumn, access.VisibleAtColumn}

// receiptColumn is the column of RETURNING of an EMIT after the columns of
// the event: the receipt of an event with VISIBLE AT or VISIBLE AFTER, and
// NULL for an event without them.
const receiptColumn = "receipt"

// bindEmit binds EMIT INTO <stream> TYPE ... PAYLOAD ... [{VISIBLE AT ... |
// VISIBLE AFTER ...} [NAMED ... [ON CONFLICT ...]]] [FROM ... [WHERE ...]
// [ORDER BY ...]] [RETURNING ...]. The parts of the event are the items of a
// query: the query has the FROM, the WHERE, and the ORDER BY of the
// statement, and gives one row for each event. TYPE, ORDERING KEY, NAMED,
// and the values of the headers take STRING, PAYLOAD takes BYTES, VISIBLE
// AT takes TIMESTAMP, VISIBLE AFTER takes INTERVAL, and TENANT takes a
// tenant ID, as FOR TENANT does. The names of the headers are string
// literals, and two headers of one name fail with INVALID_REQUEST. ON
// CONFLICT is REJECT when the statement does not write it.
func (b *binder) bindEmit(s *syntax.Emit) (Statement, error) {
	st, err := b.useStream(s.Stream)
	if err != nil {
		return nil, err
	}
	st.Every = false
	str, bytesType := types.Of(types.String), types.Of(types.Bytes)
	items := []*syntax.SelectItem{{At: s.Type.Pos(), Expr: s.Type}}
	targets := []types.Type{str}
	if s.Tenant != nil {
		items = append(items, &syntax.SelectItem{At: s.Tenant.Pos(), Expr: s.Tenant})
		targets = append(targets, str)
	}
	if s.OrderingKey != nil {
		items = append(items, &syntax.SelectItem{At: s.OrderingKey.Pos(), Expr: s.OrderingKey})
		targets = append(targets, str)
	}
	out := &Emit{Stream: st, HasTenant: s.Tenant != nil, HasOrderingKey: s.OrderingKey != nil}
	for _, h := range s.Headers {
		for _, seen := range out.Headers {
			if seen == h.Name.Text {
				//msgcheck:allow the name of a header is a name that the statement writes, as the name of a column is
				return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("HEADERS names the header %s twice; a header has one value", h.Name.Text))
			}
		}
		out.Headers = append(out.Headers, h.Name.Text)
		items = append(items, &syntax.SelectItem{At: h.Value.Pos(), Expr: h.Value})
		targets = append(targets, str)
	}
	items = append(items, &syntax.SelectItem{At: s.Payload.Pos(), Expr: s.Payload})
	targets = append(targets, bytesType)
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
	q := &syntax.Query{At: s.At, Selects: []*syntax.Select{{At: s.At, Items: items, From: s.From, Where: s.Where}}, OrderBy: s.OrderBy}
	sc := newScope(nil)
	sc.level.targets = targets
	if out.Query, err = b.bindQuery(q, sc); err != nil {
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
	if s.Tenant != nil {
		if err := check("TENANT", types.String, types.UUID, types.Int64); err != nil {
			return err
		}
	}
	if s.OrderingKey != nil {
		if err := check("ORDERING KEY", types.String); err != nil {
			return err
		}
	}
	for range s.Headers {
		if err := check("the value of a header", types.String); err != nil {
			return err
		}
	}
	if err := check("PAYLOAD", types.Bytes); err != nil {
		return err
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

// bindCancel binds CANCEL <receipt>. The receipt takes STRING. The
// statement names no Stream: the receipt names it when the statement runs.
func (b *binder) bindCancel(s *syntax.Cancel) (Statement, error) {
	x, err := b.compile(s.Receipt, &scope{})
	if err != nil {
		return nil, err
	}
	if !isNull(x.typ) && x.typ.Kind() != types.String {
		return nil, mismatch(s.Receipt.Pos(), fmt.Sprintf("CANCEL takes a receipt of the type STRING, and the expression has the type %s", x.typ))
	}
	return &Cancel{Receipt: x}, nil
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
