package sqlmodel

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Rename is a change of a name of a table, of a Stream or a Queue of the
// changes, or of a column of one, that a committed entry made.
type Rename struct {
	LSN      logentry.LSN
	From, To string
}

// AlteredTable is a table that the ALTER TABLE statements of a batch change:
// its definition before the batch, and the shape that the statements give
// it so far.
type AlteredTable struct {
	Before *catalog.Table
	Shape  *TableShape
}

// DDLBatch holds the logical catalog overlay of the DDL statements of one
// batch over a base Catalog: the tables and nominal types that the batch
// creates, drops, alters, or renames, and the Stream and Queue creations and
// drops that affect the schema of the batch. Physical key deletes, range
// deletes, and commit-entry verification stay with the caller.
type DDLBatch struct {
	base             *Catalog
	names            map[string]*catalog.Table
	created          map[string]*syntax.CreateTable
	createdAlters    map[string][]*syntax.AlterTable
	createdTypes     map[string]*syntax.CreateType
	droppedTypes     map[string]bool
	batchTypes       map[string]*catalog.NominalType
	createdStreams   map[string]*syntax.CreateStream
	createdQueues    map[string]*syntax.CreateQueue
	droppedStreams   map[string]bool
	createdEventLogs map[string]*syntax.CreateEvent
	droppedEventLogs map[string]bool
	alteredEventLogs map[catalog.ObjectID]*AlteredEvents
	eventLogNames    map[string]opt.Val[catalog.ObjectID]
	altered          map[catalog.ObjectID]*AlteredTable
	renamed          map[string]catalog.ObjectID
	events           *EventBatch
	cat              *Catalog
}

// NewDDLBatch returns a DDLBatch over the base catalog base.
func NewDDLBatch(base *Catalog) *DDLBatch {
	return &DDLBatch{
		base:             base,
		names:            map[string]*catalog.Table{},
		created:          map[string]*syntax.CreateTable{},
		createdAlters:    map[string][]*syntax.AlterTable{},
		createdTypes:     map[string]*syntax.CreateType{},
		droppedTypes:     map[string]bool{},
		batchTypes:       map[string]*catalog.NominalType{},
		createdStreams:   map[string]*syntax.CreateStream{},
		createdQueues:    map[string]*syntax.CreateQueue{},
		droppedStreams:   map[string]bool{},
		createdEventLogs: map[string]*syntax.CreateEvent{},
		droppedEventLogs: map[string]bool{},
		alteredEventLogs: map[catalog.ObjectID]*AlteredEvents{},
		eventLogNames:    map[string]opt.Val[catalog.ObjectID]{},
		altered:          map[catalog.ObjectID]*AlteredTable{},
		renamed:          map[string]catalog.ObjectID{},
		events:           NewEventBatch(),
	}
}

// Events returns the event-object DDL overlay of b.
func (b *DDLBatch) Events() *EventBatch { return b.events }

// CreatedTables returns the CREATE TABLE statements of b by table name.
// The caller does not change the map.
func (b *DDLBatch) CreatedTables() map[string]*syntax.CreateTable { return b.created }

// CreatedAlters returns the same-batch ALTER TABLE ADD LINK statements on the
// newly created table name.
func (b *DDLBatch) CreatedAlters(name string) []*syntax.AlterTable { return b.createdAlters[name] }

// CreatedTypes returns the CREATE TYPE statements of b by type name.
// The caller does not change the map.
func (b *DDLBatch) CreatedTypes() map[string]*syntax.CreateType { return b.createdTypes }

// CreatedStreams returns the CREATE STREAM statements of b by name.
// The caller does not change the map.
func (b *DDLBatch) CreatedStreams() map[string]*syntax.CreateStream { return b.createdStreams }

// CreatedQueues returns the CREATE QUEUE statements of b by name.
// The caller does not change the map.
func (b *DDLBatch) CreatedQueues() map[string]*syntax.CreateQueue { return b.createdQueues }

// DroppedStreams returns the names of the Streams dropped by b.
// The caller does not change the map.
func (b *DDLBatch) DroppedStreams() map[string]bool { return b.droppedStreams }

// CreatedEventLogs returns the CREATE EVENT statements of b by name.
// The caller does not change the map.
func (b *DDLBatch) CreatedEventLogs() map[string]*syntax.CreateEvent { return b.createdEventLogs }

// DroppedEventLogs returns the names of the EVENT objects dropped by b.
// The caller does not change the map.
func (b *DDLBatch) DroppedEventLogs() map[string]bool { return b.droppedEventLogs }

// AlteredEventLogs returns the EVENT objects changed by ALTER EVENT statements of b.
// The caller does not change the map.
func (b *DDLBatch) AlteredEventLogs() map[catalog.ObjectID]*AlteredEvents { return b.alteredEventLogs }

// RenamedEventLogs returns the name changes recorded by ALTER EVENT ... RENAME TO
// in b (none for removed names). The caller does not change the map.
func (b *DDLBatch) RenamedEventLogs() map[string]opt.Val[catalog.ObjectID] { return b.eventLogNames }

// EventLogDropped reports whether b dropped the EVENT named name and no later
// rename in b assigned that name to another EVENT.
func (b *DDLBatch) EventLogDropped(name string) bool { return b.droppedEventLogs[name] }

// RecordCreateEventLog records the CREATE EVENT statement s in b.
func (b *DDLBatch) RecordCreateEventLog(s *syntax.CreateEvent) {
	b.createdEventLogs[s.Name.Name.Name] = s
}

// AlterEventLog executes ALTER EVENT s against b using lookup for the pre-batch
// EVENT definitions. For RENAME TO it returns renamed=true along with oldName
// and newName.
func (b *DDLBatch) AlterEventLog(
	s *syntax.AlterEvent,
	lookup func(string) (catalog.ObjectID, *catalog.Event, bool),
	origin func(catalog.Column) (Value, error),
	resolveTable func(string) (*catalog.Table, error),
) (oldName, newName string, renamed bool, err error) {
	name := s.Name.Name.Name
	if _, created := b.createdEventLogs[name]; created {
		return "", "", false, NotRunForm("ALTER of an EVENT that the batch creates")
	}
	id, ev, ok := lookup(name)
	if !ok || ev == nil {
		return "", "", false, fmt.Errorf("no EVENT has the name %s", name)
	}
	a := b.alteredEventLogs[id]
	if a == nil {
		def := NewEventLogEventDef(ev)
		shape, serr := ShapeOf(EventTable(id, def.Schema()), origin)
		if serr != nil {
			return "", "", false, serr
		}
		a = &AlteredEvents{Before: def, From: name, To: name, Shape: shape, Settings: def.Clone()}
		b.alteredEventLogs[id] = a
	}
	if s.Alter == nil {
		return "", "", false, ApplyEventSettings(a.Settings, s.Settings)
	}
	return applyAlterEventsAction(a, s.Alter, name, id,
		func(oldN, newN string, oid catalog.ObjectID) {
			b.eventLogNames[oldN], b.eventLogNames[newN] = opt.None[catalog.ObjectID](), opt.Some(oid)
			delete(b.droppedEventLogs, newN)
		},
		func(candidate string) bool {
			_, _, taken := lookup(candidate)
			return taken
		},
		b.ResolveType, resolveTable,
	)
}

// DropEventLog executes DROP EVENT s against b using lookup for the pre-batch
// EVENT IDs.
func (b *DDLBatch) DropEventLog(s *syntax.DropEvent, lookup func(string) (catalog.ObjectID, bool)) (id catalog.ObjectID, skip bool, err error) {
	name := s.Name.Name.Name
	var ok bool
	if !b.droppedEventLogs[name] {
		id, ok = lookup(name)
	}
	switch {
	case !ok && s.IfExists:
		return 0, true, nil
	case !ok:
		return 0, false, fmt.Errorf("no EVENT has the name %s", name)
	}
	if _, created := b.createdEventLogs[name]; created {
		return 0, false, NotRunForm("a DROP EVENT of an EVENT that the batch creates")
	}
	b.droppedEventLogs[name] = true
	delete(b.alteredEventLogs, id)
	maps.DeleteFunc(b.eventLogNames, func(_ string, target opt.Val[catalog.ObjectID]) bool {
		return target == opt.Some(id)
	})
	return id, false, nil
}

// Altered returns the tables changed by ALTER TABLE statements of b.
// The caller does not change the map.
func (b *DDLBatch) Altered() map[catalog.ObjectID]*AlteredTable { return b.altered }

// Renamed returns the target table ID for each table name written by RENAME
// TO in b. The caller does not change the map.
func (b *DDLBatch) Renamed() map[string]catalog.ObjectID { return b.renamed }

// StreamDropped reports whether b dropped the Stream name.
func (b *DDLBatch) StreamDropped(name string) bool { return b.droppedStreams[name] }

// Dropped reports whether b dropped the table t (by its pre-batch name in
// base).
func (b *DDLBatch) Dropped(t *catalog.Table) bool {
	for _, name := range slices.Sorted(maps.Keys(b.names)) {
		if b.names[name] == nil {
			if old, ok := b.base.Table(name); ok && old.ID == t.ID {
				return true
			}
		}
	}
	return false
}

// ResolveType resolves a nominal type name in the namespace public on the
// state of b (including types created or dropped by earlier statements of b).
func (b *DDLBatch) ResolveType(name string) (*catalog.NominalType, bool) {
	if nt, ok := b.batchTypes[name]; ok {
		return nt, nt != nil
	}
	if b.droppedTypes[name] {
		return nil, false
	}
	return b.base.Type(name)
}

// Catalog returns the catalog of the state of b: the base catalog with the
// tables and nominal types that the statements so far create, drop, and
// rename.
func (b *DDLBatch) Catalog() (*Catalog, error) {
	if b.cat != nil {
		return b.cat, nil
	}
	cat := b.base.Clone()
	for _, name := range slices.Sorted(maps.Keys(b.names)) {
		if b.names[name] == nil {
			if old, ok := cat.Table(name); ok {
				cat.DropTable(old.ID)
			}
		}
	}
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(b.names)) {
		if t := b.names[name]; t != nil {
			if old, ok := cat.Table(name); ok && old.ID != t.ID {
				cat.DropTable(old.ID)
			}
			if err := cat.PutTable(name, t); err != nil {
				errs = append(errs, err)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(b.batchTypes)) {
		if nt := b.batchTypes[name]; nt != nil {
			cat.PutType(name, nt)
		} else if old, ok := cat.Type(name); ok {
			cat.DropType(old.ID)
		}
	}
	if len(errs) > 0 {
		return cat, errors.Join(errs...)
	}
	b.cat = cat
	return cat, nil
}

// Table returns the table of name on the state of b.
func (b *DDLBatch) Table(name string) (*catalog.Table, error) {
	cat, err := b.Catalog()
	if err != nil {
		return nil, err
	}
	t, ok := cat.Table(name)
	if !ok {
		return nil, fmt.Errorf("%w %s", ErrNoTable, name)
	}
	return t, nil
}

// changed invalidates the cached overlay catalog.
func (b *DDLBatch) changed() { b.cat = nil }

// HasTypeDependents reports whether any live table in b still references the
// nominal type id in any column (directly or inside Array/Map/Struct).
// afterTables, when non-nil, supplies the post-alter definitions of altered
// tables.
func (b *DDLBatch) HasTypeDependents(id catalog.ObjectID, afterTables map[catalog.ObjectID]*catalog.Table) bool {
	baseTables := b.base.Tables()
	for _, tid := range slices.Sorted(maps.Keys(baseTables)) {
		t := baseTables[tid]
		if b.Dropped(t) {
			continue
		}
		if _, altered := b.altered[tid]; altered && afterTables[tid] != nil {
			if TableUsesType(afterTables[tid], id) {
				return true
			}
			continue
		}
		if TableUsesType(t, id) {
			return true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(b.names)) {
		if ct := b.names[name]; ct != nil && TableUsesType(ct, id) {
			return true
		}
	}
	return false
}

// TableUsesType reports whether any column of t references the nominal type id
// directly or inside Array, Map, or Struct types.
func TableUsesType(t *catalog.Table, id catalog.ObjectID) bool {
	var uses func(typ types.Type) bool
	uses = func(typ types.Type) bool {
		switch typ.Kind() {
		case types.Nominal:
			return typ.NominalTarget().ID == id
		case types.Array:
			return uses(typ.Elem())
		case types.Map:
			return uses(typ.Key()) || uses(typ.Value())
		case types.Struct:
			for _, f := range typ.Fields() {
				if uses(f.Type) {
					return true
				}
			}
		case types.Int64, types.String, types.Bool, types.Uint64, types.Float64,
			types.Decimal, types.Bytes, types.UUID, types.Timestamp, types.Date,
			types.Interval, types.JSON:
		}
		return false
	}
	for _, c := range t.Columns {
		if uses(c.Type) {
			return true
		}
	}
	return false
}

// CheckCreateType validates CREATE TYPE s against b and reports whether
// IF NOT EXISTS turns it into a no-op.
func (b *DDLBatch) CheckCreateType(s *syntax.CreateType) (skip bool, err error) {
	name := s.Name.Name.Name
	if _, ok := b.ResolveType(name); ok {
		if s.IfNotExists {
			return true, nil
		}
		return false, fmt.Errorf("a nominal type has the name %s", name)
	}
	if _, err := b.Table(name); err == nil {
		if s.IfNotExists {
			return true, nil
		}
		return false, fmt.Errorf("a table has the name %s", name)
	} else if !errors.Is(err, ErrNoTable) {
		return false, err
	}
	return false, nil
}

// RecordCreateType records the created nominal type nt for s in b.
func (b *DDLBatch) RecordCreateType(s *syntax.CreateType, nt *catalog.NominalType) {
	name := s.Name.Name.Name
	b.batchTypes[name], b.createdTypes[name] = nt, s
	delete(b.droppedTypes, name)
	b.changed()
}

// DropType executes DROP TYPE s against b, returning the dropped nominal type
// (or skip=true for IF EXISTS on a missing type).
func (b *DDLBatch) DropType(s *syntax.DropType, afterTables map[catalog.ObjectID]*catalog.Table) (nt *catalog.NominalType, skip bool, err error) {
	name := s.Name.Name.Name
	nt, ok := b.ResolveType(name)
	switch {
	case !ok && s.IfExists:
		return nil, true, nil
	case !ok:
		return nil, false, fmt.Errorf("no nominal type has the name %s", name)
	}
	if _, created := b.createdTypes[name]; created {
		return nil, false, NotRunForm("a DROP TYPE of a type that the batch creates")
	}
	if b.HasTypeDependents(nt.ID, afterTables) {
		return nil, false, &FailError{Fails: FailDependents, What: "the DROP TYPE of " + name}
	}
	b.droppedTypes[name] = true
	b.batchTypes[name] = nil
	b.changed()
	return nt, false, nil
}

// CheckCreateTable validates CREATE TABLE s against b and reports whether
// IF NOT EXISTS turns it into a no-op.
func (b *DDLBatch) CheckCreateTable(s *syntax.CreateTable) (skip bool, err error) {
	name := s.Name.Name.Name
	if _, err := b.Table(name); err == nil {
		if s.IfNotExists {
			return true, nil
		}
		return false, fmt.Errorf("a table has the name %s", name)
	} else if !errors.Is(err, ErrNoTable) {
		return false, err
	}
	return false, nil
}

// RecordCreateTable records the created table t for s in b.
func (b *DDLBatch) RecordCreateTable(s *syntax.CreateTable, t *catalog.Table) {
	name := s.Name.Name.Name
	b.names[name], b.created[name] = t, s
	b.changed()
}

// DropTable executes DROP TABLE s against b, returning the dropped table (or
// skip=true for IF EXISTS on a missing table).
func (b *DDLBatch) DropTable(s *syntax.DropTable) (t *catalog.Table, skip bool, err error) {
	name := s.Name.Name.Name
	t, err = b.Table(name)
	if errors.Is(err, ErrNoTable) && s.IfExists {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	if _, ok := b.created[name]; ok {
		return nil, false, NotRunForm("a DROP TABLE of a table that the batch creates")
	}
	b.names[name] = nil
	b.changed()
	return t, false, nil
}

// CheckCreateStream validates CREATE STREAM s against b and exists, reporting
// whether IF NOT EXISTS turns it into a no-op.
func (b *DDLBatch) CheckCreateStream(s *syntax.CreateStream, exists bool) (skip bool, err error) {
	name := s.Name.Name.Name
	if exists {
		if s.IfNotExists {
			return true, nil
		}
		return false, fmt.Errorf("a Stream has the name %s", name)
	}
	return false, nil
}

// RecordCreateStream records the CREATE STREAM statement s in b.
func (b *DDLBatch) RecordCreateStream(s *syntax.CreateStream) {
	b.createdStreams[s.Name.Name.Name] = s
}

// DropStream executes DROP STREAM s against b using lookup for the pre-batch
// stream IDs.
func (b *DDLBatch) DropStream(s *syntax.DropStream, lookup func(string) (catalog.ObjectID, bool)) (id catalog.ObjectID, skip bool, err error) {
	name := s.Name.Name.Name
	var ok bool
	if !b.droppedStreams[name] {
		id, ok = lookup(name)
	}
	switch {
	case !ok && s.IfExists:
		return 0, true, nil
	case !ok:
		return 0, false, fmt.Errorf("no Stream has the name %s", name)
	}
	if _, created := b.createdStreams[name]; created {
		return 0, false, NotRunForm("a DROP STREAM of a Stream that the batch creates")
	}
	b.droppedStreams[name] = true
	return id, false, nil
}

// RecordCreateQueue records the CREATE QUEUE statement s in b.
func (b *DDLBatch) RecordCreateQueue(s *syntax.CreateQueue) {
	b.createdQueues[s.Name.Name.Name] = s
}

// AlterTable applies ALTER TABLE s to b. For RENAME TO it returns the old and
// new names (renamed=true) so the caller updates catalog key deletes.
func (b *DDLBatch) AlterTable(s *syntax.AlterTable, origin func(catalog.Column) (Value, error)) (oldName, newName string, renamed bool, err error) {
	name := s.Name.Name.Name
	t, err := b.Table(name)
	if err != nil {
		return "", "", false, err
	}
	if _, ok := b.created[name]; ok {
		if s.Action == syntax.AlterAddLink {
			b.createdAlters[name] = append(b.createdAlters[name], s)
			return "", "", false, nil
		}
		return "", "", false, NotRunForm("ALTER TABLE of a table that the batch creates")
	}
	a := b.altered[t.ID]
	if a == nil {
		shape, err := ShapeOf(t, origin)
		if err != nil {
			return "", "", false, err
		}
		a = &AlteredTable{Before: t, Shape: shape}
		b.altered[t.ID] = a
	}
	next := a.Shape.Clone()
	if err := next.Alter(&s.SchemaAlteration, AlterOrigin, b.ResolveType, b.Table); err != nil {
		return "", "", false, err
	}
	a.Shape = next
	if s.Action == syntax.AlterRenameTable {
		to := s.NewName.Name
		if _, err := b.Table(to); err == nil {
			return "", "", false, fmt.Errorf("a table has the name %s", to)
		} else if !errors.Is(err, ErrNoTable) {
			return "", "", false, err
		}
		b.names[name], b.names[to] = nil, t
		b.changed()
		delete(b.renamed, name)
		b.renamed[to] = t.ID
		return name, to, true, nil
	}
	return "", "", false, nil
}

// UnlinkedIncoming returns the links to the table id that the ALTER TABLE
// statements of b take away: each link of an altered table that its
// definition in afterTables no longer has.
func (b *DDLBatch) UnlinkedIncoming(id catalog.ObjectID, afterTables map[catalog.ObjectID]*catalog.Table) []catalog.IncomingTableLink {
	var out []catalog.IncomingTableLink
	for _, aid := range slices.Sorted(maps.Keys(b.altered)) {
		after := afterTables[aid]
		for _, l := range b.altered[aid].Before.Links {
			if l.TargetTable != id {
				continue
			}
			if after != nil {
				if _, ok := after.LinkByID(l.ID); ok {
					continue
				}
			}
			out = append(out, catalog.IncomingTableLink{Table: aid, Link: l.ID})
		}
	}
	return out
}

// AddedIncoming returns the links to the table id that the ALTER TABLE ADD
// LINK or CREATE TABLE statements of b added.
func (b *DDLBatch) AddedIncoming(id catalog.ObjectID, afterTables map[catalog.ObjectID]*catalog.Table, createdIDs map[string]catalog.ObjectID) []catalog.IncomingTableLink {
	var out []catalog.IncomingTableLink
	for _, aid := range slices.Sorted(maps.Keys(b.altered)) {
		after := afterTables[aid]
		if after == nil {
			continue
		}
		before := b.altered[aid].Before
		for _, l := range after.Links {
			if l.TargetTable != id {
				continue
			}
			if _, existed := before.LinkByID(l.ID); existed {
				continue
			}
			out = append(out, catalog.IncomingTableLink{Table: aid, Link: l.ID})
		}
	}
	for _, name := range slices.Sorted(maps.Keys(b.created)) {
		cid, ok := createdIDs[name]
		if !ok {
			continue
		}
		after := afterTables[cid]
		if after == nil {
			continue
		}
		for _, l := range after.Links {
			if l.TargetTable == id {
				out = append(out, catalog.IncomingTableLink{Table: cid, Link: l.ID})
			}
		}
	}
	return out
}

// RenamedPeer reports whether a RENAME TO of b gives a new name to a table
// that before links to, or that links to before.
func (b *DDLBatch) RenamedPeer(before *catalog.Table) bool {
	if before == nil {
		return false
	}
	for _, name := range slices.Sorted(maps.Keys(b.renamed)) {
		rid := b.renamed[name]
		if rid == before.ID {
			continue
		}
		if slices.ContainsFunc(before.Links, func(l catalog.Link) bool { return l.TargetTable == rid }) ||
			slices.ContainsFunc(before.IncomingTableLinks, func(in catalog.IncomingTableLink) bool { return in.Table == rid }) {
			return true
		}
	}
	return false
}

// AlterOrigin returns the text of the value that the rows from before the
// column d of the type typ, which ADD COLUMN adds, hold: its DEFAULT, or NULL
// without one. A DEFAULT of NOW() gives OriginNow. A column that does not
// allow NULL needs a DEFAULT.
func AlterOrigin(d *syntax.ColumnDef, typ types.Type) (string, error) {
	switch {
	case d.Generated != nil || d.AutoIncrement:
		return "", NotRunForm("ADD COLUMN of a generated or AUTO_INCREMENT column")
	case d.Default == nil && !typ.Nullable():
		return "", fmt.Errorf("the column %s does not allow NULL, and has no DEFAULT", d.Name.Name)
	case d.Default == nil:
		return history.RowText([]Value{history.NullValue()}), nil
	case strings.EqualFold(strings.TrimSpace(d.DefaultText), "NOW()"):
		return OriginNow, nil
	}
	v, err := DefaultValue(d, typ)
	if err != nil {
		return "", err
	}
	return history.RowText([]Value{v}), nil
}

// DefaultValue returns the value of the DEFAULT of the column d of the type
// typ, which reads no row (Eval).
func DefaultValue(d *syntax.ColumnDef, typ types.Type) (Value, error) {
	v, fails, ok, err := Eval(nil, nil, d.Default, typ)
	if err != nil {
		return Value{}, fmt.Errorf("the DEFAULT of the column %s: %w", d.Name.Name, err)
	}
	if !ok {
		return Value{}, fmt.Errorf("the DEFAULT of the column %s fails with %s", d.Name.Name, fails)
	}
	return StoreValue(v, typ)
}

// RowProjector projects rows from before onto after by column and Struct
// field IDs, filling columns added in after with their origin values.
type RowProjector struct {
	before *catalog.Table
	after  *catalog.Table
	from   []opt.Val[int]
	added  []Value
}

// NewRowProjector builds a RowProjector from before to after, calling origin
// for each column added in after that carries HasOriginDefault.
func NewRowProjector(before, after *catalog.Table, origin func(catalog.Column) (Value, error)) (*RowProjector, error) {
	index := make(map[catalog.ColumnID]int, len(before.Columns))
	for i, c := range before.Columns {
		index[c.ID] = i
	}
	p := &RowProjector{
		before: before,
		after:  after,
		from:   make([]opt.Val[int], len(after.Columns)),
		added:  make([]Value, len(after.Columns)),
	}
	for i, c := range after.Columns {
		if j, ok := index[c.ID]; ok {
			p.from[i] = opt.Some(j)
			continue
		}
		v := history.NullValue()
		if c.HasOriginDefault {
			var err error
			if v, err = origin(c); err != nil {
				return nil, fmt.Errorf("the column %s of the table %d: %w", c.Name, after.ID, err)
			}
		}
		p.added[i] = v
	}
	return p, nil
}

// Project returns values in the layout of after.
func (p *RowProjector) Project(values []Value) []Value {
	out := make([]Value, len(p.after.Columns))
	for i, c := range p.after.Columns {
		j, ok := p.from[i].Get()
		if !ok {
			out[i] = p.added[i]
			continue
		}
		out[i] = ProjectValue(values[j], p.before.Columns[j].Type, c.Type)
	}
	return out
}

// ProjectEventValue returns the value that the column col gives an event
// whose columns had the definitions cols and the values values: the value of
// the column of the same ID through the changes of its type, or the origin
// value for a column added later.
func ProjectEventValue(cols []catalog.Column, values []Value, col catalog.Column, origin func(catalog.Column) (Value, error)) (Value, error) {
	k := slices.IndexFunc(cols, func(c catalog.Column) bool { return c.ID == col.ID })
	if k >= 0 {
		return ProjectValue(values[k], cols[k].Type, col.Type), nil
	}
	if !col.HasOriginDefault {
		return history.NullValue(), nil
	}
	return origin(col)
}

// TableRenames returns the table and column renames made by an entry at lsn.
func TableRenames(lsn logentry.LSN, oldTables map[catalog.ObjectID]*catalog.Table, oldNames map[string]catalog.ObjectID, deletedKeys [][]byte, newNames map[string]catalog.ObjectID, newTables map[catalog.ObjectID]*catalog.Table) []Rename {
	var out []Rename
	for _, key := range deletedKeys {
		ns, name, err := catalog.DecodeNameKey(key)
		if err != nil || ns != catalog.PublicID {
			continue
		}
		id, ok := oldNames[name]
		if !ok {
			continue
		}
		for _, to := range slices.Sorted(maps.Keys(newNames)) {
			if newNames[to] == id && to != name {
				out = append(out, Rename{LSN: lsn, From: name, To: to})
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(newTables)) {
		def := newTables[id]
		old := oldTables[id]
		if old == nil {
			continue
		}
		for _, c := range def.Columns {
			if i, ok := old.ColumnIndex(c.ID); ok && old.Columns[i].Name != c.Name {
				out = append(out, Rename{LSN: lsn, From: old.Columns[i].Name, To: c.Name})
			}
		}
	}
	slices.SortFunc(out, func(a, b Rename) int { return strings.Compare(a.From, b.From) })
	return out
}

// Fromless reports whether the query q reads no table: a SELECT of
// expressions without FROM.
func Fromless(q *syntax.Query) bool {
	names, err := QueryNames(q)
	return err == nil && len(names) == 0 && !slices.ContainsFunc(q.Selects, func(s *syntax.Select) bool { return s.From != nil })
}

// SelfLinked reports whether rows of t contain a row and another row whose
// enforced self-link names it, in the tenant of the row under l.
func (l TenantLayout) SelfLinked(t *catalog.Table, rows [][]Value) bool {
	keys := map[string]bool{}
	for _, row := range rows {
		for _, lnk := range t.Links {
			if lnk.TargetTable != t.ID || !lnk.Enforced {
				continue
			}
			if key, ok, err := l.OwnedKey(t, lnk.TargetUnique, row); err == nil && ok {
				keys[key] = true
			}
		}
	}
	for _, row := range rows {
		tn, _ := l.RowTenant(t, row)
		for _, lnk := range t.Links {
			if lnk.TargetTable != t.ID || !lnk.Enforced {
				continue
			}
			vals := make([]Value, len(lnk.Columns))
			anyNull := false
			missing := false
			for i, colID := range lnk.Columns {
				pos, ok := t.ColumnIndex(colID)
				if !ok {
					missing = true
					break
				}
				if row[pos].IsNull() {
					anyNull = true
					break
				}
				vals[i] = row[pos]
			}
			if anyNull || missing {
				continue
			}
			if key, err := LinkKey(t, lnk.TargetUnique, tn, vals); err == nil && keys[key] {
				if own, _, _ := l.OwnedKey(t, lnk.TargetUnique, row); own != key {
					return true
				}
			}
		}
	}
	return false
}
