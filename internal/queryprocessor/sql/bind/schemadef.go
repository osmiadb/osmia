package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// schemaDef is the definition whose columns, CHECK constraints, LINKs, and
// TENANT KEY a statement binds: the definition of a table, or the events of
// a Stream or a Queue. The set is closed: tableDef and eventsDef. The binder
// binds the parts that both have against the catalog.ColumnSchema of either,
// and reads the parts that only a table has, such as its keys, through
// table.
type schemaDef interface {
	// objectID returns the object ID of the table, the Stream, or the
	// Queue.
	objectID() catalog.ObjectID
	// columns returns the columns, the CHECK constraints, the LINKs, and
	// TENANT KEY of the definition.
	columns() *catalog.ColumnSchema
	// table returns the definition of the table. It returns false for the
	// events of a Stream or a Queue.
	table() (*catalog.Table, bool)
	// hasConstraint reports whether the definition has a constraint with
	// the name name: the constraints of a table share one set of names, and
	// the events have CHECK constraints alone.
	hasConstraint(name string) bool
	// own makes r, a relation of a row of the definition, the relation of
	// the table or of the events. full is the name of the object with its
	// namespace.
	own(r *relation, full string)
}

// tableDef is the definition of a table.
type tableDef struct{ t *catalog.Table }

func (d tableDef) objectID() catalog.ObjectID     { return d.t.ID }
func (d tableDef) columns() *catalog.ColumnSchema { return &d.t.ColumnSchema }
func (d tableDef) table() (*catalog.Table, bool)  { return d.t, true }
func (d tableDef) hasConstraint(name string) bool { return d.t.HasConstraint(name) }
func (d tableDef) own(r *relation, _ string)      { r.table = d.t }

// eventsDef is the definition of the events of the Stream or the Queue id.
type eventsDef struct {
	id catalog.ObjectID
	e  *catalog.EventSchema
}

func (d eventsDef) objectID() catalog.ObjectID     { return d.id }
func (d eventsDef) columns() *catalog.ColumnSchema { return &d.e.ColumnSchema }
func (eventsDef) table() (*catalog.Table, bool)    { return nil, false }
func (d eventsDef) hasConstraint(name string) bool { return d.e.HasCheck(name) }
func (d eventsDef) own(r *relation, full string) {
	r.events, r.eventsID, r.eventsName = d.e, d.id, full
}

// scopeOf returns the scope of d: the scope of a table, or for the events
// of a Stream or a Queue, the scope of a tenant table with TENANT KEY and of
// a table with neither TENANT KEY nor SHARED without it.
func scopeOf(d schemaDef) catalog.TableScope {
	if t, ok := d.table(); ok {
		return t.Scope()
	}
	if d.columns().HasTenant() {
		return catalog.ScopeTenant
	}
	return catalog.ScopeGlobal
}

// defRelation returns the relation of a row of d, whose namespace is schema
// and whose name in it is object: the columns of d, at the slots of their
// positions, and its LINKs. reads, when it is not nil, receives the
// position of each column that the expressions of the relation read.
// everyTenant says that the statement reads the rows of every tenant of d.
// The relation has no name in front of a column; the caller adds them.
func defRelation(d schemaDef, schema, object string, reads *ColumnSet, everyTenant bool) *relation {
	cs := d.columns()
	r := &relation{
		columns: make([]Column, len(cs.Columns)),
		colIDs:  make([]dberr.Ident, len(cs.Columns)),
		reads:   reads,
		schema:  schema,
		object:  object,
	}
	if object != "" {
		r.name = opt.Some(nameIdent("table", object))
	}
	d.own(r, schema+"."+object)
	for i, c := range cs.Columns {
		r.columns[i] = Column{Name: c.Name, Type: c.Type}
		r.colIDs[i] = dberr.IdentOf(c)
		if c.Stage != catalog.StagePublic {
			if r.hidden == nil {
				r.hidden = make([]bool, len(cs.Columns))
			}
			r.hidden[i] = true
		}
	}
	if len(cs.Links) > 0 {
		for i := range cs.Links {
			if cs.Links[i].Stage != catalog.StagePublic {
				continue
			}
			if r.links == nil {
				r.links = make(map[string]*catalog.Link, len(cs.Links))
			}
			r.links[cs.Links[i].Name] = &cs.Links[i]
		}
	}
	if spec, has := cs.TenantSpec(); has && everyTenant {
		pos, _ := cs.ColumnIndex(spec.Column)
		r.tenant = int(pos) + 1
	}
	return r
}

// writeRow is the row that a write binds its values against: the row of a
// table that an INSERT writes, or the event that an EMIT or an INSERT INTO
// dead_letters() writes. A statement that creates or alters a definition
// checks its CHECK constraints on such a row too. Its columns are the columns of def, at their
// positions, and then, for an INSERT INTO dead_letters(), the system
// columns of DeadLetterWritable, which have no DEFAULT, no generated
// expression, and no CHECK constraint.
type writeRow struct {
	def  schemaDef
	cols []catalog.Column
	// schema is the name of the namespace of the object, and object its
	// name in it.
	schema, object string
	// reads holds the columns of def that the statement reads.
	reads *ColumnSet
}

// defRow returns the row of d, whose name with its namespace is full, that
// a statement that creates or alters d checks.
func defRow(d schemaDef, full string) writeRow {
	schema, object := catalog.SplitName(full)
	return writeRow{def: d, cols: d.columns().Columns, schema: schema, object: object}
}

// full returns the name of the object of w with its namespace.
func (w writeRow) full() string { return w.schema + "." + w.object }

// row returns the row of t that a write of t binds.
func (t Table) row() writeRow {
	return writeRow{def: tableDef{t.Def}, cols: t.Def.Columns, schema: t.Schema, object: t.Object, reads: t.Reads}
}

// eventRow returns the event of the Stream or the Queue s that an EMIT
// writes.
func eventRow(s Stream) writeRow {
	return writeRow{def: eventsDef{id: s.ID, e: s.Events}, cols: s.Events.Columns, schema: s.Schema, object: s.Object, reads: s.Reads}
}
