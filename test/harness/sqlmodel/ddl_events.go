package sqlmodel

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/history"
)

// EventDefKind is the sealed set of Stream, Queue, and EVENT definitions.
type EventDefKind interface {
	eventDefKind()
}

// StreamEventDef wraps a *catalog.Stream variant of EventDef.
type StreamEventDef struct{ Stream *catalog.Stream }

// QueueEventDef wraps a *catalog.Queue variant of EventDef.
type QueueEventDef struct{ Queue *catalog.Queue }

// EventLogEventDef wraps a *catalog.Event variant of EventDef.
type EventLogEventDef struct{ Event *catalog.Event }

func (StreamEventDef) eventDefKind()   {}
func (QueueEventDef) eventDefKind()    {}
func (EventLogEventDef) eventDefKind() {}

// EventDefCases holds one handler per EventDefKind variant.
//
//exhaustruct:enforce
type EventDefCases[R any] struct {
	Stream func(*catalog.Stream) R
	Queue  func(*catalog.Queue) R
	Event  func(*catalog.Event) R
}

// EventDef holds one sealed definition of a Stream, a Queue, or an EVENT.
// Its zero value is invalid: Valid returns false and Kind returns 0.
type EventDef struct {
	kind EventDefKind
}

// NewStreamEventDef wraps s in EventDef, or returns the invalid zero EventDef if s is nil.
func NewStreamEventDef(s *catalog.Stream) EventDef {
	if s == nil {
		return EventDef{}
	}
	return EventDef{kind: StreamEventDef{Stream: s}}
}

// NewQueueEventDef wraps q in EventDef, or returns the invalid zero EventDef if q is nil.
func NewQueueEventDef(q *catalog.Queue) EventDef {
	if q == nil {
		return EventDef{}
	}
	return EventDef{kind: QueueEventDef{Queue: q}}
}

// NewEventLogEventDef wraps e in EventDef, or returns the invalid zero EventDef if e is nil.
func NewEventLogEventDef(e *catalog.Event) EventDef {
	if e == nil {
		return EventDef{}
	}
	return EventDef{kind: EventLogEventDef{Event: e}}
}

// Valid reports whether d holds a Stream, Queue, or EVENT definition.
func (d EventDef) Valid() bool { return d.kind != nil }

// Match runs the handler in c matching d's variant, returning false for the
// invalid zero EventDef.
func (d EventDef) Match[R any](c EventDefCases[R]) (R, bool) {
	switch k := d.kind.(type) {
	case StreamEventDef:
		return c.Stream(k.Stream), true
	case QueueEventDef:
		return c.Queue(k.Queue), true
	case EventLogEventDef:
		return c.Event(k.Event), true
	default:
		var zero R
		return zero, false
	}
}

// ID returns the object ID of d, or 0 for an invalid zero EventDef.
func (d EventDef) ID() catalog.ObjectID {
	id, _ := d.Match(EventDefCases[catalog.ObjectID]{
		Stream: func(s *catalog.Stream) catalog.ObjectID { return s.ID },
		Queue:  func(q *catalog.Queue) catalog.ObjectID { return q.ID },
		Event:  func(e *catalog.Event) catalog.ObjectID { return e.ID },
	})
	return id
}

// Kind returns KindStream, KindQueue, or KindEvent, or 0 for an invalid zero EventDef.
func (d EventDef) Kind() catalog.ObjectKind {
	kind, _ := d.Match(EventDefCases[catalog.ObjectKind]{
		Stream: func(*catalog.Stream) catalog.ObjectKind { return catalog.KindStream },
		Queue:  func(*catalog.Queue) catalog.ObjectKind { return catalog.KindQueue },
		Event:  func(*catalog.Event) catalog.ObjectKind { return catalog.KindEvent },
	})
	return kind
}

// Schema returns the definition of the events of d, or an empty EventSchema
// for an invalid zero EventDef.
func (d EventDef) Schema() catalog.EventSchema {
	schema, _ := d.Match(EventDefCases[catalog.EventSchema]{
		Stream: func(s *catalog.Stream) catalog.EventSchema { return s.Schema },
		Queue:  func(q *catalog.Queue) catalog.EventSchema { return q.Schema },
		Event:  func(e *catalog.Event) catalog.EventSchema { return EventLogSchema(e) },
	})
	return schema
}

// Clone returns a copy of d that a change can edit, or an invalid zero EventDef.
func (d EventDef) Clone() EventDef {
	cloned, _ := d.Match(EventDefCases[EventDef]{
		Stream: func(s *catalog.Stream) EventDef { return NewStreamEventDef(s.Clone()) },
		Queue:  func(q *catalog.Queue) EventDef { return NewQueueEventDef(q.Clone()) },
		Event:  func(e *catalog.Event) EventDef { return NewEventLogEventDef(e.Clone()) },
	})
	return cloned
}

// Settings returns the text of the settings of d: its definition without its
// events and its Consumers.
func (d EventDef) Settings() string {
	text, _ := d.Match(EventDefCases[string]{
		Stream: func(s *catalog.Stream) string {
			cp := *s
			cp.Schema, cp.Consumers = catalog.EventSchema{}, nil
			return fmt.Sprintf("%+v", cp)
		},
		Queue: func(q *catalog.Queue) string {
			cp := *q
			cp.Schema = catalog.EventSchema{}
			return fmt.Sprintf("%+v", cp)
		},
		Event: func(e *catalog.Event) string {
			cp := *e
			cp.Columns, cp.Checks, cp.MaxColumnID, cp.MaxConstraintID, cp.TenantKey = nil, nil, 0, 0, opt.None[catalog.TenantKeySpec]()
			return fmt.Sprintf("%+v", cp)
		},
	})
	return text
}

// Limits returns the max_bytes and max_bytes_per_tenant of d in bytes, or 0
// for no limit.
func (d EventDef) Limits() (size, perTenant uint64) {
	type pair struct{ s, p uint64 }
	got, _ := d.Match(EventDefCases[pair]{
		Stream: func(s *catalog.Stream) pair {
			sz, _ := s.MaxSize.Get()
			pt, _ := s.MaxSizePerTenant.Get()
			return pair{s: sz, p: pt}
		},
		Queue: func(q *catalog.Queue) pair {
			sz, _ := q.MaxSize.Get()
			pt, _ := q.MaxSizePerTenant.Get()
			return pair{s: sz, p: pt}
		},
		Event: func(e *catalog.Event) pair {
			sz, _ := e.MaxSize.Get()
			pt, _ := e.MaxSizePerTenant.Get()
			return pair{s: sz, p: pt}
		},
	})
	return got.s, got.p
}

// DropsOldest reports whether d deletes its oldest visible events to make
// room for an event.
func (d EventDef) DropsOldest() bool {
	drops, _ := d.Match(EventDefCases[bool]{
		Stream: func(s *catalog.Stream) bool { return s.OnFull == catalog.OnFullDropOldest },
		Queue:  func(*catalog.Queue) bool { return false },
		Event:  func(*catalog.Event) bool { return false },
	})
	return drops
}

// EventVersion is a definition of an event object from the entry at LSN on,
// with the table of its events (EventTable).
type EventVersion struct {
	LSN   logentry.LSN
	Def   EventDef
	Table *catalog.Table
}

// EventName is a name of an event object from the entry at From up to the
// entry at To, or 0 while the object has it.
type EventName struct {
	Name     string
	ID       catalog.ObjectID
	From, To logentry.LSN
}

// EventHistory tracks the versioned definitions and names of event objects
// across committed entries.
type EventHistory struct {
	versions map[catalog.ObjectID][]EventVersion
	names    map[string]catalog.ObjectID
	named    []EventName
}

// NewEventHistory returns an empty EventHistory.
func NewEventHistory() *EventHistory {
	return &EventHistory{
		versions: map[catalog.ObjectID][]EventVersion{},
		names:    map[string]catalog.ObjectID{},
	}
}

// Seed registers an initial version and name of an event object at lsn.
func (h *EventHistory) Seed(name string, lsn logentry.LSN, d EventDef) {
	id := d.ID()
	h.versions[id] = []EventVersion{{LSN: lsn, Def: d, Table: EventTable(id, d.Schema())}}
	h.names[name] = id
	h.named = append(h.named, EventName{Name: name, ID: id, From: lsn})
}

// Owns reports whether id is tracked by h.
func (h *EventHistory) Owns(id catalog.ObjectID) bool { return len(h.versions[id]) > 0 }

// NameID returns the current object ID for name.
func (h *EventHistory) NameID(name string) (catalog.ObjectID, bool) {
	id, ok := h.names[name]
	return id, ok
}

// Named returns the recorded name intervals of h. The caller does not modify
// the slice.
func (h *EventHistory) Named() []EventName { return h.named }

// Current returns the last definition of the object id.
func (h *EventHistory) Current(id catalog.ObjectID) (EventVersion, bool) {
	vs := h.versions[id]
	if len(vs) == 0 {
		return EventVersion{}, false
	}
	return vs[len(vs)-1], true
}

// VersionAt returns the definition of the object id at lsn.
func (h *EventHistory) VersionAt(id catalog.ObjectID, lsn logentry.LSN) (EventVersion, bool) {
	vs := h.versions[id]
	k, _ := slices.BinarySearchFunc(vs, lsn+1, func(v EventVersion, at logentry.LSN) int { return cmp.Compare(v.LSN, at) })
	if k == 0 {
		return EventVersion{}, false
	}
	return vs[k-1], true
}

// Within returns the definitions of the object id that hold at some LSN from
// lower to upper.
func (h *EventHistory) Within(id catalog.ObjectID, lower, upper logentry.LSN) []EventVersion {
	var out []EventVersion
	vs := h.versions[id]
	for k, v := range vs {
		if v.LSN > upper {
			break
		}
		if k+1 < len(vs) && vs[k+1].LSN <= lower {
			continue
		}
		out = append(out, v)
	}
	return out
}

// IDsOf returns the objects that had name from lower to upper.
func (h *EventHistory) IDsOf(name string, lower, upper logentry.LSN) []catalog.ObjectID {
	var out []catalog.ObjectID
	for _, n := range h.named {
		if n.Name == name && n.From <= upper && (n.To == 0 || n.To > lower) && !slices.Contains(out, n.ID) {
			out = append(out, n.ID)
		}
	}
	return out
}

// Apply applies the name deletions, new names, and Stream/Queue descriptors
// of the entry at lsn to h for objects matching trackName, returning any
// object or column renames made by the entry.
func (h *EventHistory) Apply(lsn logentry.LSN, deletedKeys [][]byte, streamNames map[string]catalog.ObjectID, streams map[catalog.ObjectID]*catalog.Stream, queues map[catalog.ObjectID]*catalog.Queue, trackName func(string) bool) ([]Rename, error) {
	renames, err := h.RenamesOf(lsn, deletedKeys, streamNames, streams, queues)
	if err != nil {
		return nil, err
	}
	for _, key := range deletedKeys {
		if !bytes.HasPrefix(key, keys.Name.Tag()) {
			continue
		}
		ns, name, err := catalog.DecodeNameKey(key)
		if err != nil {
			return nil, err
		}
		if _, ok := h.names[name]; !ok || ns != catalog.PublicID {
			continue
		}
		delete(h.names, name)
		for k := range h.named {
			if h.named[k].Name == name && h.named[k].To == 0 {
				h.named[k].To = lsn
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(streamNames)) {
		if !trackName(name) {
			continue
		}
		id := streamNames[name]
		h.names[name] = id
		h.named = append(h.named, EventName{Name: name, ID: id, From: lsn})
		if !h.Owns(id) {
			h.versions[id] = []EventVersion{}
		}
	}
	defs := map[catalog.ObjectID]EventDef{}
	for _, id := range slices.Sorted(maps.Keys(streams)) {
		defs[id] = NewStreamEventDef(streams[id])
	}
	for _, id := range slices.Sorted(maps.Keys(queues)) {
		defs[id] = NewQueueEventDef(queues[id])
	}
	for _, id := range slices.Sorted(maps.Keys(defs)) {
		if _, ours := h.versions[id]; ours {
			d := defs[id]
			h.versions[id] = append(h.versions[id], EventVersion{LSN: lsn, Def: d, Table: EventTable(id, d.Schema())})
		}
	}
	return renames, nil
}

// RenamesOf returns the renames made at lsn on objects tracked by h.
func (h *EventHistory) RenamesOf(lsn logentry.LSN, deletedKeys [][]byte, streamNames map[string]catalog.ObjectID, streams map[catalog.ObjectID]*catalog.Stream, queues map[catalog.ObjectID]*catalog.Queue) ([]Rename, error) {
	var out []Rename
	for _, key := range deletedKeys {
		if !bytes.HasPrefix(key, keys.Name.Tag()) {
			continue
		}
		ns, name, err := catalog.DecodeNameKey(key)
		if err != nil {
			return nil, err
		}
		id, ok := h.names[name]
		if !ok || ns != catalog.PublicID {
			continue
		}
		for _, to := range slices.Sorted(maps.Keys(streamNames)) {
			if streamNames[to] == id && to != name {
				out = append(out, Rename{LSN: lsn, From: name, To: to})
			}
		}
	}
	cols := func(id catalog.ObjectID) []catalog.Column {
		switch {
		case streams[id] != nil:
			return streams[id].Schema.Columns
		case queues[id] != nil:
			return queues[id].Schema.Columns
		}
		return nil
	}
	for _, id := range slices.Sorted(maps.Keys(h.versions)) {
		old, ok := h.Current(id)
		if !ok {
			continue
		}
		for _, c := range cols(id) {
			if i, ok := old.Table.ColumnIndex(c.ID); ok && old.Table.Columns[i].Name != c.Name {
				out = append(out, Rename{LSN: lsn, From: old.Table.Columns[i].Name, To: c.Name})
			}
		}
	}
	slices.SortFunc(out, func(a, b Rename) int { return strings.Compare(a.From, b.From) })
	return out, nil
}

// AlteredEvents is an event object whose definition the ALTER STREAM or ALTER
// QUEUE statements of a batch change: its definition before the batch, its
// name before and after the statements so far, the shape of its events, its
// settings, and the columns added in the batch with their origin values.
type AlteredEvents struct {
	Before   EventDef
	From, To string
	Shape    *TableShape
	Settings EventDef
	Added    []catalog.Column
	Origins  []Value
}

// AddCheck applies ADD CONSTRAINT ck of the object name to the shape of its
// events. Its condition reads only columns added in the batch and holds for
// their origin values, or fails with FailCheck.
func (a *AlteredEvents) AddCheck(ck *syntax.Constraint, name string) error {
	if ck.Kind != syntax.ConstraintCheck || ck.Name == nil {
		return NotRunForm("ADD CONSTRAINT of another kind than a named CHECK")
	}
	t := &catalog.Table{ColumnSchema: catalog.ColumnSchema{Columns: a.Added}}
	v, fails, ok, err := Eval(t, slices.Clone(a.Origins), ck.Check, types.Of(types.Bool))
	if err != nil {
		return fmt.Errorf("the condition of the CHECK constraint %s: %w", ck.Name.Name, err)
	}
	if !ok || v.Bool != nil && !*v.Bool {
		return &FailError{Fails: fails | FailCheck, What: fmt.Sprintf("the CHECK constraint %s of %s on the values of the events from before its columns", ck.Name.Name, name)}
	}
	a.Shape.AddCheck(ck.Name.Name, ck.CheckText)
	return nil
}

// EventBatch holds what the statements of a batch do to tracked event objects.
type EventBatch struct {
	created map[string]syntax.Statement
	altered map[catalog.ObjectID]*AlteredEvents
	names   map[string]catalog.ObjectID
}

// NewEventBatch returns an empty EventBatch.
func NewEventBatch() *EventBatch {
	return &EventBatch{
		created: map[string]syntax.Statement{},
		altered: map[catalog.ObjectID]*AlteredEvents{},
		names:   map[string]catalog.ObjectID{},
	}
}

// Created returns the CREATE STREAM / CREATE QUEUE statements of e by name.
// The caller does not change the map.
func (e *EventBatch) Created() map[string]syntax.Statement { return e.created }

// HasCreated reports whether e created an event object with name.
func (e *EventBatch) HasCreated(name string) bool { _, ok := e.created[name]; return ok }

// Altered returns the event objects changed by ALTER statements of e.
// The caller does not change the map.
func (e *EventBatch) Altered() map[catalog.ObjectID]*AlteredEvents { return e.altered }

// Names returns the name changes recorded by RENAME TO in e (0 for removed
// names). The caller does not change the map.
func (e *EventBatch) Names() map[string]catalog.ObjectID { return e.names }

// Object returns the ID and pre-batch definition of the tracked event object
// named name on the state of e over hist.
func (e *EventBatch) Object(name string, hist *EventHistory) (catalog.ObjectID, EventDef, bool) {
	id, ok := e.names[name]
	if !ok {
		id, ok = hist.NameID(name)
	}
	if !ok || id == 0 {
		return 0, EventDef{}, false
	}
	if a := e.altered[id]; a != nil {
		return id, a.Before, true
	}
	v, ok := hist.Current(id)
	return id, v.Def, ok
}

// RecordCreate records the creation of the tracked event object name.
func (e *EventBatch) RecordCreate(name string, s syntax.Statement) {
	e.created[name] = s
}

// Alter applies ALTER STREAM or ALTER QUEUE s of kind over hist. For RENAME
// TO it returns renamed=true along with oldName and newName.
func (e *EventBatch) Alter(
	kind catalog.ObjectKind,
	s *syntax.AlterEvents,
	hist *EventHistory,
	origin func(catalog.Column) (Value, error),
	resolveType TypeResolver,
	resolveTable func(string) (*catalog.Table, error),
) (oldName, newName string, renamed bool, err error) {
	name := s.Name.Name.Name
	if _, created := e.created[name]; created {
		return "", "", false, NotRunForm("ALTER of a Stream or a Queue that the batch creates")
	}
	id, def, ok := e.Object(name, hist)
	if !ok || def.Kind() != kind {
		return "", "", false, fmt.Errorf("%w %s of the kind %s", ErrNoTable, name, kind)
	}
	a := e.altered[id]
	if a == nil {
		shape, err := ShapeOf(EventTable(id, def.Schema()), origin)
		if err != nil {
			return "", "", false, err
		}
		a = &AlteredEvents{Before: def, From: name, To: name, Shape: shape, Settings: def.Clone()}
		e.altered[id] = a
	}
	if s.Alter == nil {
		return "", "", false, ApplyEventSettings(a.Settings, s.Settings)
	}
	return applyAlterEventsAction(a, s.Alter, name, id,
		func(oldName, newName string, oid catalog.ObjectID) {
			e.names[oldName], e.names[newName] = 0, oid
		},
		func(candidate string) bool {
			_, _, taken := e.Object(candidate, hist)
			return taken
		},
		resolveType, resolveTable,
	)
}

func applyAlterEventsAction(
	a *AlteredEvents,
	alter *syntax.SchemaAlteration,
	name string,
	id catalog.ObjectID,
	setName func(oldName, newName string, oid catalog.ObjectID),
	exists func(name string) bool,
	resolveType TypeResolver,
	resolveTable func(string) (*catalog.Table, error),
) (oldName, newName string, renamed bool, err error) {
	switch alter.Action {
	case syntax.AlterRenameTable:
		to := alter.NewName.Name
		if exists(to) {
			return "", "", false, fmt.Errorf("an object of the changes has the name %s", to)
		}
		setName(name, to, id)
		a.To = to
		return name, to, true, nil
	case syntax.AlterAddConstraint:
		return "", "", false, a.AddCheck(alter.Constraint, name)
	case syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterSetDataType,
		syntax.AlterDropExpression, syntax.AlterAddField, syntax.AlterRenameField,
		syntax.AlterDropField,
		syntax.AlterAddIndex, syntax.AlterDropIndex, syntax.AlterRebuildIndex,
		syntax.AlterDropConstraint, syntax.AlterRebuildConstraint,
		syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterAddLink, syntax.AlterDropLink:
	}
	next := a.Shape.Clone()
	if err := next.Alter(alter, AlterOrigin, resolveType, resolveTable); err != nil {
		return "", "", false, err
	}
	if alter.Action == syntax.AlterAddColumn {
		d := alter.ColumnDef
		typ, err := TypeOfWith(d.Type, resolveType)
		if err != nil {
			return "", "", false, err
		}
		v := history.NullValue()
		if d.Default != nil && !strings.EqualFold(strings.TrimSpace(d.DefaultText), "NOW()") {
			if v, err = DefaultValue(d, typ); err != nil {
				return "", "", false, err
			}
		}
		colName, perr := types.ParseName("column", d.Name.Name)
		if perr != nil {
			return "", "", false, perr
		}
		a.Added = append(a.Added, catalog.NewColumn(next.MaxColumn(), colName, typ))
		a.Origins = append(a.Origins, v)
	}
	a.Shape = next
	return "", "", false, nil
}

// ApplyEventSettings applies the settings of SET to d. An unsupported
// setting fails with an error that NotRun reports.
func ApplyEventSettings(d EventDef, settings []*syntax.Setting) error {
	if !d.Valid() {
		return fmt.Errorf("event definition is missing")
	}
	for _, st := range settings {
		lit, ok := st.Value.(*syntax.Literal)
		if !ok {
			return NotRunForm("the setting %s of another value than a literal", st.Name.Name)
		}
		isNull := lit.Kind == syntax.LiteralNull
		raw := lit.Text.Raw()
		size := func() (opt.Val[uint64], error) {
			if isNull {
				return opt.None[uint64](), nil
			}
			if lit.Kind != syntax.LiteralSize {
				return opt.None[uint64](), fmt.Errorf("the size %q is not a size literal", raw)
			}
			n, err := ParseSizeBytes(raw)
			if err != nil {
				return opt.None[uint64](), err
			}
			return opt.Some(n), nil
		}
		micros := func() (int64, error) {
			if lit.Kind != syntax.LiteralInterval {
				return 0, fmt.Errorf("the period %q is not an interval literal", raw)
			}
			iv, err := timeval.ParseInterval(raw)
			if err != nil {
				return 0, err
			}
			return iv.Micros(), nil
		}
		count := func() (opt.Val[uint64], error) {
			if lit.Kind != syntax.LiteralInt {
				return opt.None[uint64](), fmt.Errorf("the count %q is not an integer literal", raw)
			}
			return settingCount(raw)
		}
		name := st.Name.Name
		err, _ := d.Match(EventDefCases[error]{
			Event: func(ev *catalog.Event) error {
				switch {
				case name == "max_bytes":
					var e error
					ev.MaxSize, e = size()
					return e
				case name == "max_bytes_per_tenant":
					var e error
					ev.MaxSizePerTenant, e = size()
					return e
				case name == "max_age" && isNull:
					ev.MaxAge = opt.None[ids.DurationMicros]()
					return nil
				case name == "max_age":
					age, e := micros()
					if e == nil {
						ev.MaxAge = opt.Some(ids.DurationMicros(age))
					}
					return e
				default:
					return NotRunForm("the setting %s = %s of a %s", name, raw, catalog.KindEvent)
				}
			},
			Stream: func(sm *catalog.Stream) error {
				switch {
				case name == "max_bytes":
					var e error
					sm.MaxSize, e = size()
					return e
				case name == "max_bytes_per_tenant":
					var e error
					sm.MaxSizePerTenant, e = size()
					return e
				case name == "max_age" && isNull:
					sm.MaxAge = opt.None[ids.DurationMicros]()
					return nil
				case name == "max_age":
					age, e := micros()
					if e == nil {
						sm.MaxAge = opt.Some(ids.DurationMicros(age))
					}
					return e
				case name == "on_full" && lit.Kind == syntax.LiteralString && raw == "REJECT":
					sm.OnFull = catalog.OnFullReject
					return nil
				case name == "on_full" && lit.Kind == syntax.LiteralString && raw == "DROP_OLDEST":
					sm.OnFull = catalog.OnFullDropOldest
					return nil
				default:
					return NotRunForm("the setting %s = %s of a %s", name, raw, catalog.KindStream)
				}
			},
			Queue: func(q *catalog.Queue) error {
				switch name {
				case "max_bytes":
					var e error
					q.MaxSize, e = size()
					return e
				case "max_bytes_per_tenant":
					var e error
					q.MaxSizePerTenant, e = size()
					return e
				case "max_delivering":
					var e error
					q.MaxInflight, e = count()
					return e
				case "max_delivering_per_tenant":
					var e error
					q.MaxInflightPerTenant, e = count()
					return e
				case "max_deliver":
					if lit.Kind != syntax.LiteralInt {
						return NotRunForm("the setting %s = %s of a %s", name, raw, catalog.KindQueue)
					}
					var e error
					q.MaxDeliver, e = strconv.ParseUint(raw, 10, 64)
					return e
				case "ack_wait":
					wait, e := micros()
					q.AckWait = ids.DurationMicros(wait)
					return e
				case "retry_delay_min":
					delay, e := micros()
					q.RetryDelayMin = ids.DurationMicros(delay)
					return e
				case "retry_delay_max":
					delay, e := micros()
					q.RetryDelayMax = ids.DurationMicros(delay)
					return e
				case "dead_letter_max_bytes":
					var e error
					q.DeadLetterMaxSize, e = size()
					return e
				default:
					return NotRunForm("the setting %s = %s of a %s", name, raw, catalog.KindQueue)
				}
			},
		})
		if err != nil {
			if NotRun(err) {
				return err
			}
			return fmt.Errorf("the setting %s: %w", name, err)
		}
	}
	return nil
}

// settingCount returns the count of a setting, such as 16.
func settingCount(text string) (opt.Val[uint64], error) {
	n, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return opt.None[uint64](), err
	}
	return opt.Some(n), nil
}

// SameCreatedEvents returns an error when d is not the definition that the
// CREATE STREAM, CREATE QUEUE, or CREATE EVENT statement s gives: the kind,
// the column names in order, TENANT KEY, and the settings written in s.
func SameCreatedEvents(s syntax.Statement, d EventDef) error {
	if !d.Valid() {
		return fmt.Errorf("event definition is missing")
	}
	var def *syntax.EventDef
	kind := catalog.KindStream
	switch s := s.(type) {
	case *syntax.CreateStream:
		def = &s.EventDef
	case *syntax.CreateQueue:
		def, kind = &s.EventDef, catalog.KindQueue
	case *syntax.CreateEvent:
		def, kind = &s.EventDef, catalog.KindEvent
	default:
		return fmt.Errorf("unsupported CREATE statement %T", s)
	}
	if d.Kind() != kind {
		return fmt.Errorf("the definition is of a %s, and the statement creates a %s", d.Kind(), kind)
	}
	var want, got []string
	for _, c := range def.Columns {
		want = append(want, c.Name.Name)
	}
	schema := d.Schema()
	for _, c := range schema.Columns {
		got = append(got, c.Name)
	}
	if !slices.Equal(want, got) {
		return fmt.Errorf("the events have the columns %v, and the statement gives %v", got, want)
	}
	tenant := ""
	if pos, ok := EventTable(d.ID(), schema).ColumnIndex(schema.TenantColumn); ok && schema.HasTenant() {
		tenant = schema.Columns[pos].Name
	}
	if def.TenantKey != nil && def.TenantKey.Name != tenant || def.TenantKey == nil && tenant != "" {
		return fmt.Errorf("the events have the TENANT KEY %q, and the statement gives another", tenant)
	}
	set := d.Clone()
	if err := ApplyEventSettings(set, def.Settings); err != nil {
		return err
	}
	if w, g := set.Settings(), d.Settings(); w != g {
		return fmt.Errorf("the settings are %s, and the statement gives %s", g, w)
	}
	return nil
}
