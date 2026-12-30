package sqlmodel

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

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

// EventDef is a definition of a Stream or of a Queue: one of the two is set.
type EventDef struct {
	Stream *catalog.Stream
	Queue  *catalog.Queue
}

// ID returns the object ID of d.
func (d EventDef) ID() catalog.ObjectID {
	if d.Stream != nil {
		return d.Stream.ID
	}
	return d.Queue.ID
}

// Kind returns KindStream or KindQueue.
func (d EventDef) Kind() catalog.ObjectKind {
	if d.Stream != nil {
		return catalog.KindStream
	}
	return catalog.KindQueue
}

// Schema returns the definition of the events of d.
func (d EventDef) Schema() catalog.EventSchema {
	if d.Stream != nil {
		return d.Stream.Schema
	}
	return d.Queue.Schema
}

// Clone returns a copy of d that a change can edit.
func (d EventDef) Clone() EventDef {
	if d.Stream != nil {
		return EventDef{Stream: d.Stream.Clone()}
	}
	return EventDef{Queue: d.Queue.Clone()}
}

// Settings returns the text of the settings of d: its definition without its
// events and its Consumers.
func (d EventDef) Settings() string {
	if d.Stream != nil {
		s := *d.Stream
		s.Schema, s.Consumers = catalog.EventSchema{}, nil
		return fmt.Sprintf("%+v", s)
	}
	q := *d.Queue
	q.Schema = catalog.EventSchema{}
	return fmt.Sprintf("%+v", q)
}

// Limits returns the max_bytes and max_bytes_per_tenant of d in bytes, or 0
// for no limit.
func (d EventDef) Limits() (size, perTenant uint64) {
	if d.Stream != nil {
		s, _ := d.Stream.MaxSize.Get()
		p, _ := d.Stream.MaxSizePerTenant.Get()
		return s, p
	}
	s, _ := d.Queue.MaxSize.Get()
	p, _ := d.Queue.MaxSizePerTenant.Get()
	return s, p
}

// DropsOldest reports whether d deletes its oldest visible events to make
// room for an event.
func (d EventDef) DropsOldest() bool {
	return d.Stream != nil && d.Stream.OnFull == catalog.OnFullDropOldest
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
		defs[id] = EventDef{Stream: streams[id]}
	}
	for _, id := range slices.Sorted(maps.Keys(queues)) {
		defs[id] = EventDef{Queue: queues[id]}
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
	switch s.Alter.Action {
	case syntax.AlterRenameTable:
		to := s.Alter.NewName.Name
		if _, _, taken := e.Object(to, hist); taken {
			return "", "", false, fmt.Errorf("an object of the changes has the name %s", to)
		}
		e.names[name], e.names[to], a.To = 0, id, to
		return name, to, true, nil
	case syntax.AlterAddConstraint:
		return "", "", false, a.AddCheck(s.Alter.Constraint, name)
	case syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterSetDataType,
		syntax.AlterDropExpression, syntax.AlterAddField, syntax.AlterRenameField,
		syntax.AlterDropField, syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL,
		syntax.AlterAddIndex, syntax.AlterDropIndex, syntax.AlterRebuildIndex,
		syntax.AlterDropConstraint, syntax.AlterRebuildConstraint,
		syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterAddLink, syntax.AlterDropLink:
	case syntax.AlterAddOnDelete, syntax.AlterDropOnDelete:
		return "", "", false, fmt.Errorf("events do not support %s", s.Alter.Action)
	}
	next := a.Shape.Clone()
	if err := next.Alter(s.Alter, AlterOrigin, resolveType, resolveTable); err != nil {
		return "", "", false, err
	}
	if s.Alter.Action == syntax.AlterAddColumn {
		d := s.Alter.ColumnDef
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
	for _, st := range settings {
		lit, ok := st.Value.(*syntax.Literal)
		if !ok {
			return NotRunForm("the setting %s of another value than a literal", st.Name.Name)
		}
		isNull := lit.Kind == syntax.LiteralNull
		raw := lit.Text.Raw()
		size := func(allowLegacyString bool) (opt.Val[uint64], error) {
			if isNull {
				return opt.None[uint64](), nil
			}
			switch lit.Kind {
			case syntax.LiteralSize:
				n, err := ParseSizeBytes(raw)
				if err != nil {
					return opt.None[uint64](), err
				}
				return opt.Some(n), nil
			case syntax.LiteralString:
				if !allowLegacyString {
					return opt.None[uint64](), fmt.Errorf("the size %q is not a size literal", raw)
				}
				n, err := settingBytes(raw)
				if err != nil {
					return opt.None[uint64](), err
				}
				return opt.Some(n), nil
			case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat,
				syntax.LiteralBytes, syntax.LiteralBool, syntax.LiteralNull, syntax.LiteralInterval:
				return opt.None[uint64](), fmt.Errorf("the size %q is not a size literal", raw)
			}
			return opt.None[uint64](), fmt.Errorf("the size %q is not a size literal", raw)
		}
		micros := func() (int64, error) {
			switch lit.Kind {
			case syntax.LiteralInterval:
				iv, err := timeval.ParseUnitInterval(raw)
				if err != nil {
					return 0, err
				}
				return iv.Micros(), nil
			case syntax.LiteralString:
				return settingMicros(raw)
			case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat,
				syntax.LiteralBytes, syntax.LiteralBool, syntax.LiteralNull, syntax.LiteralSize:
				return 0, fmt.Errorf("the period %q is not an interval literal", raw)
			}
			return 0, fmt.Errorf("the period %q is not an interval literal", raw)
		}
		count := func() (opt.Val[uint64], error) {
			if lit.Kind != syntax.LiteralInt {
				return opt.None[uint64](), fmt.Errorf("the count %q is not an integer literal", raw)
			}
			return settingCount(raw)
		}
		var err error
		switch q, name := d.Queue, st.Name.Name; {
		case (name == "max_bytes" || name == "max_size") && q != nil:
			q.MaxSize, err = size(name == "max_size")
		case (name == "max_bytes" || name == "max_size") && q == nil:
			d.Stream.MaxSize, err = size(name == "max_size")
		case (name == "max_bytes_per_tenant" || name == "max_size_per_tenant") && q != nil:
			q.MaxSizePerTenant, err = size(name == "max_size_per_tenant")
		case (name == "max_bytes_per_tenant" || name == "max_size_per_tenant") && q == nil:
			d.Stream.MaxSizePerTenant, err = size(name == "max_size_per_tenant")
		case name == "max_age" && q == nil && isNull:
			d.Stream.MaxAge = opt.None[ids.DurationMicros]()
		case name == "max_age" && q == nil:
			var age int64
			age, err = micros()
			if err == nil {
				d.Stream.MaxAge = opt.Some(ids.DurationMicros(age))
			}
		case name == "on_full" && q == nil && lit.Kind == syntax.LiteralString && raw == "REJECT":
			d.Stream.OnFull = catalog.OnFullReject
		case name == "on_full" && q == nil && lit.Kind == syntax.LiteralString && raw == "DROP_OLDEST":
			d.Stream.OnFull = catalog.OnFullDropOldest
		case (name == "max_delivering" || name == "max_inflight") && q != nil:
			q.MaxInflight, err = count()
		case (name == "max_delivering_per_tenant" || name == "max_inflight_per_tenant") && q != nil:
			q.MaxInflightPerTenant, err = count()
		case name == "max_deliver" && q != nil && lit.Kind == syntax.LiteralInt:
			q.MaxDeliver, err = strconv.ParseUint(raw, 10, 64)
		case name == "ack_wait" && q != nil:
			var wait int64
			wait, err = micros()
			q.AckWait = ids.DurationMicros(wait)
		case name == "retry_delay_min" && q != nil:
			var delay int64
			delay, err = micros()
			q.RetryDelayMin = ids.DurationMicros(delay)
		case name == "retry_delay_max" && q != nil:
			var delay int64
			delay, err = micros()
			q.RetryDelayMax = ids.DurationMicros(delay)
		case (name == "dead_letter_max_bytes" || name == "dead_letter_max_size") && q != nil:
			q.DeadLetterMaxSize, err = size(name == "dead_letter_max_size")
		case name == "completed_max_age" && q != nil && isNull:
			q.CompletedMaxAge = opt.None[ids.DurationMicros]()
		case name == "completed_max_age" && q != nil:
			var age int64
			age, err = micros()
			if err == nil {
				q.CompletedMaxAge = opt.Some(ids.DurationMicros(age))
			}
		case (name == "completed_max_bytes" || name == "completed_max_size") && q != nil:
			q.CompletedMaxSize, err = size(name == "completed_max_size")
		default:
			return NotRunForm("the setting %s = %s of a %s", name, raw, d.Kind())
		}
		if err != nil {
			return fmt.Errorf("the setting %s: %w", st.Name.Name, err)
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

// settingBytes returns the bytes of a size setting, such as '4 MiB'.
func settingBytes(text string) (uint64, error) {
	n, unit, ok := strings.Cut(text, " ")
	shift := map[string]uint{"B": 0, "KiB": 10, "MiB": 20, "GiB": 30}[unit]
	v, err := strconv.ParseUint(n, 10, 64)
	if !ok || err != nil || (shift == 0 && unit != "B") {
		return 0, fmt.Errorf("the size %q is not one of the load", text)
	}
	return v << shift, nil
}

// settingMicros returns the microseconds of a period setting, such as
// '10 seconds' or '1 hour'.
func settingMicros(text string) (int64, error) {
	n, unit, ok := strings.Cut(text, " ")
	per := map[string]time.Duration{"second": time.Second, "seconds": time.Second, "hour": time.Hour, "hours": time.Hour}[unit]
	v, err := strconv.ParseInt(n, 10, 64)
	if !ok || err != nil || per == 0 {
		return 0, fmt.Errorf("the period %q is not one of the load", text)
	}
	return (time.Duration(v) * per).Microseconds(), nil
}

// SameCreatedEvents returns an error when d is not the definition that the
// CREATE STREAM or CREATE QUEUE statement s gives: the kind, the column names
// in order, TENANT KEY, and the settings written in s.
func SameCreatedEvents(s syntax.Statement, d EventDef) error {
	var def *syntax.EventDef
	kind := catalog.KindStream
	switch s := s.(type) {
	case *syntax.CreateStream:
		def = &s.EventDef
	case *syntax.CreateQueue:
		def, kind = &s.EventDef, catalog.KindQueue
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
