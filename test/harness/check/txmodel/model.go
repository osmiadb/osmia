package txmodel

import (
	"bytes"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// Model is the content of the tables of the load, as the committed entries
// build it, at each LSN.
//
//exhaustruct:enforce
type Model struct {
	layout sqlmodel.TenantLayout
	// tables holds the definition of each table, and names the ID of the
	// table of each name of the namespace public. types and typeNames hold the
	// nominal types of the namespace public.
	tables    map[catalog.ObjectID]*catalog.Table
	names     map[string]catalog.ObjectID
	types     map[catalog.ObjectID]*catalog.NominalType
	typeNames map[string]catalog.ObjectID
	// rows holds the rows of each table, by their keys in the Table / State
	// layer, rawRows holds the latest raw row bytes for field-presence checks
	// during BackfillColumn verification, and keys holds the key of each row
	// of a table by the text of the key of the row.
	rows    map[catalog.ObjectID]map[string]StoredRow
	rawRows map[catalog.ObjectID]map[string][]byte
	keys    map[catalog.ObjectID]map[string]string
	// cells holds the latest committed raw 0x2c row_cell payloads by raw key.
	cells map[string][]byte
	// jobRecords tracks the latest committed Meta job record (0x06) by job ID.
	jobRecords map[ids.JobID]jobfmt.JobRecord
	// jobLeases tracks live committed table_job_lease (0x29) raw keys by table ID.
	jobLeases map[catalog.ObjectID]map[string]bool
	// jobProgress tracks the latest committed Data Shard 0x27 job_progress by
	// shard and raw key.
	jobProgress map[shardProgressKey]appliedProgress
	// jobRowCursors tracks the latest committed Data Shard 0x2b subkey 0x02
	// row cursor by shard and raw key.
	jobRowCursors map[shardProgressKey]jobfmt.JobRowCursor
	// jobSince holds the LSN that registered each job, and rowSince the LSN
	// that inserted each row of rows.
	jobSince map[ids.JobID]logentry.LSN
	rowSince map[catalog.ObjectID]map[string]logentry.LSN
	// versions holds the states of each name, in LSN order, after each
	// commit that changed it. Before its first version, a name has no
	// table.
	versions map[string][]*TableVersion
	// cat is the catalog of the tables and the types of the state, which
	// catalog builds when a check first needs it after a change.
	cat *sqlmodel.Catalog
	// catalogs holds the catalog of the state at each LSN that a check
	// bound a statement against (catalogAt).
	catalogs map[logentry.LSN]*sqlmodel.Catalog
	// fwdChunks holds the committed 0x00 forward bitmap chunk bytes by raw key.
	// revEntries holds 0x01 reverse bitmap entry bytes, uniqueEntries holds
	// live 0x03 unique entry keys, and rowIDMaps holds live 0x19 row_id_map
	// values (primary key bytes).
	fwdChunks     map[string][]byte
	revEntries    map[string][]byte
	uniqueEntries map[string]bool
	rowIDMaps     map[string][]byte
	// streams holds the object ID of each Stream and Queue name of the
	// namespace public, streamDefs holds the latest committed Stream
	// descriptor, and queues holds the latest committed Queue descriptor.
	streams    map[string]catalog.ObjectID
	streamDefs map[catalog.ObjectID]*catalog.Stream
	queues     map[catalog.ObjectID]*catalog.Queue
	// eventLogNames holds the object ID of each EVENT name of namespace public,
	// eventLogDefs holds the latest committed EVENT descriptor, and
	// eventEntryKeys holds live committed 0x2e event_entry raw keys.
	eventLogNames  map[string]catalog.ObjectID
	eventLogDefs   map[catalog.ObjectID]*catalog.Event
	eventEntryKeys map[string]bool
	// consumers holds the object ID of each Consumer name of the namespace
	// public, and consumerDefs holds the latest committed Consumer descriptor.
	consumers    map[string]catalog.ObjectID
	consumerDefs map[catalog.ObjectID]*catalog.Consumer
	// schedules holds the object ID of the Schedule of each name of the
	// namespace public.
	schedules map[string]catalog.ObjectID
	// roles, grants, tokens, tokenIDs, tokenHashes, issuers, and issuerIDs
	// hold the committed auth catalog state (0x0d..0x11) applied from ch.Auth.
	roles       map[string]catalog.RoleRecord
	grants      map[authGrantEntry]bool
	tokens      map[ids.ObjectID]catalog.TokenRecord
	tokenIDs    map[string]ids.ObjectID
	tokenHashes map[[32]byte]ids.ObjectID
	issuers     map[ids.ObjectID]catalog.TokenIssuerRecord
	issuerIDs   map[string]ids.ObjectID
	// renames are the renames of the tables and of the columns that the
	// committed entries made, in their order.
	renames []sqlmodel.Rename
	// linkedTo holds the tables that a definition of each table linked to,
	// in any version of the table so far: a change of a definition can take
	// a link away, and a state before the change still has it.
	linkedTo map[catalog.ObjectID]map[catalog.ObjectID]bool
	// named holds the names that each table had so far, and ids the tables
	// that each name named so far: a read of a state before a drop or a
	// rename follows the links of the tables of that state.
	named map[catalog.ObjectID]map[string]bool
	ids   map[string]map[catalog.ObjectID]bool
}

// StoredRow is a row that the Table / State layer holds: the text of its key,
// which sqlmodel.RowKey returns, and its values.
//
//exhaustruct:enforce
type StoredRow struct {
	Key    string
	Values []history.Value
	RowID  uint64
}

// TableVersion is the state of a name from LSN up to the next version: the
// table of the name and its rows, or no table.
//
//exhaustruct:enforce
type TableVersion struct {
	LSN   logentry.LSN
	Table *catalog.Table
	Rows  [][]history.Value
	// all is the set of the texts of all the rows, which allRows computes
	// when a read first needs it, and seen holds the rows that a read with
	// each tenant ID sees, which keyed computes when a read first needs
	// them.
	all    []string
	seen   map[string][]sqlmodel.Row
	layout sqlmodel.TenantLayout
}

// AllRows returns the set of the texts of all the rows of v.
func (v *TableVersion) AllRows() []string {
	if v.all == nil {
		v.all = history.RowSet(v.Rows)
	}
	return v.all
}

// Keyed returns the rows of v that a read with the tenant ID tn sees, or with
// none when tn is "", in the order of the texts of their keys.
func (v *TableVersion) Keyed(tn string) []sqlmodel.Row {
	if out, ok := v.seen[tn]; ok {
		return out
	}
	if v.seen == nil {
		v.seen = map[string][]sqlmodel.Row{}
	}
	out := v.rowsOf(v.layout, tn)
	v.seen[tn] = out
	return out
}

func (v *TableVersion) rowsOf(layout sqlmodel.TenantLayout, tn string) []sqlmodel.Row {
	var out []sqlmodel.Row
	for _, row := range v.Rows {
		if tn != "" && !rowTenantIs(layout, v.Table, row, tn) {
			continue
		}
		key, err := sqlmodel.RowKey(v.Table, row)
		if err != nil {
			key = history.RowText(row)
		}
		out = append(out, sqlmodel.Row{Key: key, Values: row})
	}
	slices.SortFunc(out, func(a, b sqlmodel.Row) int { return strings.Compare(a.Key, b.Key) })
	return out
}

// NewModel returns an empty Model under layout.
func NewModel(layout sqlmodel.TenantLayout) *Model {
	return &Model{
		layout:         layout,
		tables:         map[catalog.ObjectID]*catalog.Table{},
		names:          map[string]catalog.ObjectID{},
		types:          map[catalog.ObjectID]*catalog.NominalType{},
		typeNames:      map[string]catalog.ObjectID{},
		rows:           map[catalog.ObjectID]map[string]StoredRow{},
		rawRows:        map[catalog.ObjectID]map[string][]byte{},
		keys:           map[catalog.ObjectID]map[string]string{},
		cells:          map[string][]byte{},
		jobRecords:     map[ids.JobID]jobfmt.JobRecord{},
		jobLeases:      map[catalog.ObjectID]map[string]bool{},
		jobProgress:    map[shardProgressKey]appliedProgress{},
		jobRowCursors:  map[shardProgressKey]jobfmt.JobRowCursor{},
		jobSince:       map[ids.JobID]logentry.LSN{},
		rowSince:       map[catalog.ObjectID]map[string]logentry.LSN{},
		versions:       map[string][]*TableVersion{},
		catalogs:       map[logentry.LSN]*sqlmodel.Catalog{},
		fwdChunks:      map[string][]byte{},
		revEntries:     map[string][]byte{},
		uniqueEntries:  map[string]bool{},
		rowIDMaps:      map[string][]byte{},
		streams:        map[string]catalog.ObjectID{},
		streamDefs:     map[catalog.ObjectID]*catalog.Stream{},
		queues:         map[catalog.ObjectID]*catalog.Queue{},
		eventLogNames:  map[string]catalog.ObjectID{},
		eventLogDefs:   map[catalog.ObjectID]*catalog.Event{},
		eventEntryKeys: map[string]bool{},
		consumers:      map[string]catalog.ObjectID{},
		consumerDefs:   map[catalog.ObjectID]*catalog.Consumer{},
		schedules:      map[string]catalog.ObjectID{},
		roles:          map[string]catalog.RoleRecord{},
		grants:         map[authGrantEntry]bool{},
		tokens:         map[ids.ObjectID]catalog.TokenRecord{},
		tokenIDs:       map[string]ids.ObjectID{},
		tokenHashes:    map[[32]byte]ids.ObjectID{},
		issuers:        map[ids.ObjectID]catalog.TokenIssuerRecord{},
		issuerIDs:      map[string]ids.ObjectID{},
		renames:        nil,
		linkedTo:       map[catalog.ObjectID]map[catalog.ObjectID]bool{},
		named:          map[catalog.ObjectID]map[string]bool{},
		ids:            map[string]map[catalog.ObjectID]bool{},
		cat:            sqlmodel.NewCatalog(layout),
	}
}

// Layout returns the TenantLayout of m.
func (m *Model) Layout() sqlmodel.TenantLayout { return m.layout }

// TableDef returns the current definition of table id, if present.
func (m *Model) TableDef(id catalog.ObjectID) (*catalog.Table, bool) {
	t := m.tables[id]
	return t, t != nil
}

// AllTableIDs returns the object IDs of all live table definitions in m,
// including tables that currently hold no rows.
func (m *Model) AllTableIDs() iter.Seq[catalog.ObjectID] {
	return slices.Values(slices.Sorted(maps.Keys(m.tables)))
}

// TypeDef returns the current definition of nominal type id, if present.
func (m *Model) TypeDef(id catalog.ObjectID) (*catalog.NominalType, bool) {
	nt := m.types[id]
	return nt, nt != nil
}

// NamedTables returns the current map of public table names to object IDs.
func (m *Model) NamedTables() iter.Seq2[string, catalog.ObjectID] {
	return func(yield func(string, catalog.ObjectID) bool) {
		for _, name := range slices.Sorted(maps.Keys(m.names)) {
			if !yield(name, m.names[name]) {
				return
			}
		}
	}
}

// StreamNamesOf yields every public stream or queue name currently mapped to id.
func (m *Model) StreamNamesOf(id catalog.ObjectID) iter.Seq[string] {
	return func(yield func(string) bool) {
		for _, name := range slices.Sorted(maps.Keys(m.streams)) {
			if m.streams[name] == id && !yield(name) {
				return
			}
		}
	}
}

// TypeNamesOf yields every public nominal type name currently mapped to id.
func (m *Model) TypeNamesOf(id catalog.ObjectID) iter.Seq[string] {
	return func(yield func(string) bool) {
		for _, name := range slices.Sorted(maps.Keys(m.typeNames)) {
			if m.typeNames[name] == id && !yield(name) {
				return
			}
		}
	}
}

// HasStreamName reports whether name is mapped to a non-zero stream or queue ID.
func (m *Model) HasStreamName(name string) bool { return m.streams[name] != 0 }

// EventLogID returns the object ID of EVENT name, if present.
func (m *Model) EventLogID(name string) (catalog.ObjectID, bool) {
	id, ok := m.eventLogNames[name]
	return id, ok && id != 0
}

// EventLogDef returns the current definition of EVENT id, if present.
func (m *Model) EventLogDef(id catalog.ObjectID) (*catalog.Event, bool) {
	ev := m.eventLogDefs[id]
	return ev, ev != nil
}

// HasEventEntryKeysForTenant reports whether any live 0x2e event_entry key in m
// belongs to tenant ref tn under m.layout.
func (m *Model) HasEventEntryKeysForTenant(tn string) bool {
	want := m.layout.Keyspace(tn)
	for k := range m.eventEntryKeys {
		_, kt, _, err := eventkey.DecodeEventEntryPrefix([]byte(k))
		if err != nil {
			continue
		}
		if id, ok := kt.ID(); ok {
			if wid, wok := want.ID(); wok && kt.TypeID() == want.TypeID() && id == wid {
				return true
			}
		}
	}
	return false
}

// HasTypeName reports whether name is mapped to a non-zero nominal type ID.
func (m *Model) HasTypeName(name string) bool { return m.typeNames[name] != 0 }

// ScheduleID returns the object ID of Schedule name, if present.
func (m *Model) ScheduleID(name string) (catalog.ObjectID, bool) {
	id, ok := m.schedules[name]
	return id, ok
}

// PutRow inserts or replaces row r in table id at raw key.
func (m *Model) PutRow(id catalog.ObjectID, key string, r StoredRow) {
	if m.rows[id] == nil {
		m.rows[id], m.keys[id] = map[string]StoredRow{}, map[string]string{}
	}
	m.rows[id][key] = r
	m.keys[id][r.Key] = key
}

// removeRow removes the row of the table id at the key key.
func (m *Model) removeRow(id catalog.ObjectID, key string) {
	r, ok := m.rows[id][key]
	if !ok {
		return
	}
	delete(m.rows[id], key)
	delete(m.rawRows[id], key)
	delete(m.rowSince[id], key)
	if m.keys[id][r.Key] == key {
		delete(m.keys[id], r.Key)
	}
}

// AuthWrite records one write or delete of an auth catalog key (0x0d..0x11).
//
//exhaustruct:enforce
type AuthWrite struct {
	Key     []byte
	Value   []byte
	Deleted bool
}

// EntryChanges are the changes of one entry to the catalog and the rows.
//
//exhaustruct:enforce
type EntryChanges struct {
	// Names holds the tables of the names of the namespace public that the
	// entry writes, and Tables the definitions of the tables that it writes.
	// TypeNames and Types hold the nominal types that it writes.
	Names     map[string]catalog.ObjectID
	Tables    map[catalog.ObjectID]*catalog.Table
	TypeNames map[string]catalog.ObjectID
	Types     map[catalog.ObjectID]*catalog.NominalType
	// Counter says that the entry writes the id_counter.
	Counter bool
	// Puts holds the value of each row that the entry writes, by its key,
	// and RowTables the table of each such key. Stored holds the row that
	// each such key and value decode to, and Broken why a key and a value do
	// not decode.
	Puts      map[string][]byte
	RowTables map[string]*catalog.Table
	Stored    map[string]StoredRow
	Broken    map[string]error
	// Orphans are the keys of the rows that the entry writes into a table
	// that has no descriptor, in the order of the entry. The model has no
	// table to hold them.
	Orphans [][]byte
	// Deletes are the keys that the entry deletes, and Other the keys of
	// any other write. DeletedRows holds the row of each key of Deletes that
	// is the key of a row of a table with a descriptor, and that decodes.
	Deletes, Other [][]byte
	DeletedRows    map[string]RowRef
	// Cells holds point mutations on 0x2c row_cell keys, in the order of the
	// entry. Range deletes covering 0x2c keys stay in Ranges.
	Cells []logentry.Mutation
	// Records holds the value of each record of an idempotency key that the
	// entry writes, by its key, and RecordDeletes are the keys of the
	// records that it deletes.
	Records       map[string][]byte
	RecordDeletes [][]byte
	// Ranges are the ranges of the keys that the entry deletes, in the
	// order of its mutations.
	Ranges []logentry.TableDeleteRange
	// System says that the entry writes the catalog of the instance: the
	// namespaces.
	System bool
	// Entries holds the writes of the entry to the keys of unique entries,
	// 0x00/0x01 bitmap index entries, and row_id_map entries: true for a write,
	// and false for a delete. EntryValues holds the raw value of each write.
	Entries     map[string]bool
	EntryValues map[string][]byte
	// Counters holds the values of the counters of the AUTO_INCREMENT
	// columns that the entry writes, by their keys.
	Counters map[string][]byte
	// RowIDCounters holds the values of the row_id_counter keys written by the entry.
	RowIDCounters map[string][]byte
	// Streams holds the definitions of the Streams that the entry writes,
	// and StreamNames the Stream of each name of the namespace public that
	// it writes.
	Streams     map[catalog.ObjectID]*catalog.Stream
	StreamNames map[string]catalog.ObjectID
	// Queues holds the definitions of the Queues that the entry writes,
	// whose names StreamNames holds with those of the Streams.
	Queues map[catalog.ObjectID]*catalog.Queue
	// Events are the mutations of the entry on the events of the Streams,
	// in the order of the entry: the appends to the Stream layer and its
	// deletes, and the writes and the deletes of the keys of the Streams.
	Events []logentry.Mutation
	// EventLogs holds the definitions of EVENT objects written by the entry,
	// EventLogNames maps public EVENT names to object IDs, and EventEntries
	// holds mutations on 0x2e event_entry and 0x2f event_meta keys and ranges.
	EventLogs     map[catalog.ObjectID]*catalog.Event
	EventLogNames map[string]catalog.ObjectID
	EventEntries  []logentry.Mutation
	// DroppedObjects are the objects whose definitions the entry deletes.
	DroppedObjects []catalog.ObjectID
	// Consumers holds the definitions of the Consumers that the entry
	// writes, ConsumerNames the Consumer of each name of the namespace
	// public that it writes, and CState the writes and the deletes of the
	// keys of the state of the Consumers, and the ranges of them, in the
	// order of the entry.
	Consumers     map[catalog.ObjectID]*catalog.Consumer
	ConsumerNames map[string]catalog.ObjectID
	CState        []logentry.Mutation
	// Fences are the writes and the deletes of the keys of the fences of
	// the tenants, in the order of the entry.
	Fences []checkcore.FenceWrite
	// Schedules holds the definitions of the Schedules that the entry
	// writes, ScheduleNames the Schedule of each name of the namespace
	// public that it writes, and SchedState the writes and the deletes of
	// the keys of the state of the firing of the Schedules, in the order of
	// the entry.
	Schedules     map[catalog.ObjectID]*catalog.Schedule
	ScheduleNames map[string]catalog.ObjectID
	SchedState    []logentry.Mutation
	// Outbox are the writes and the deletes of the keys of the events of
	// EMIT ASYNC INTO and of the state of the operational controls, and the
	// ranges of the keys of those events, in the order of the entry.
	Outbox []logentry.Mutation
	// Stats holds mutations on statement_stats (0x07) and tenant_stats (0x25)
	// keys, in the order of the entry.
	Stats []logentry.Mutation
	// JobProgress holds mutations on job_progress (0x27) keys, in the order
	// of the entry.
	JobProgress []logentry.Mutation
	// Jobs holds mutations on job (0x06) keys, in the order of the entry.
	Jobs []logentry.Mutation
	// TenantJobs holds mutations on tenant_job (0x28) keys.
	TenantJobs []logentry.Mutation
	// JobLeases holds point mutations on table_job_lease (0x29) keys.
	JobLeases []logentry.Mutation
	// ActiveDMLJobs holds mutations on active_dml_job (0x2a) keys.
	ActiveDMLJobs []logentry.Mutation
	// JobData holds point mutations on job_data (0x2b) keys.
	JobData []logentry.Mutation
	// Auth holds the writes and the deletes of auth catalog keys (0x0d..0x11),
	// in the order of the entry.
	Auth []AuthWrite
}

// DecodedCommit is a commit as the first pass decodes it: the entry, its
// changes on the state before it, its markers, and whether it is an entry
// that catches a Data Shard up with a version of the catalog of Meta.
//
//exhaustruct:enforce
type DecodedCommit struct {
	Commit  history.Commit
	Entry   logentry.Entry
	Ch      *EntryChanges
	Markers []int64
	Sync    bool
}

// NewEntryChanges returns an empty EntryChanges with all maps initialized.
func NewEntryChanges() *EntryChanges {
	return &EntryChanges{
		Names:          map[string]catalog.ObjectID{},
		Tables:         map[catalog.ObjectID]*catalog.Table{},
		TypeNames:      map[string]catalog.ObjectID{},
		Types:          map[catalog.ObjectID]*catalog.NominalType{},
		Counter:        false,
		Puts:           map[string][]byte{},
		RowTables:      map[string]*catalog.Table{},
		Stored:         map[string]StoredRow{},
		Broken:         map[string]error{},
		Orphans:        nil,
		Deletes:        nil,
		Other:          nil,
		DeletedRows:    map[string]RowRef{},
		Cells:          nil,
		Records:        map[string][]byte{},
		RecordDeletes:  nil,
		Ranges:         nil,
		System:         false,
		Entries:        map[string]bool{},
		EntryValues:    map[string][]byte{},
		Counters:       map[string][]byte{},
		RowIDCounters:  map[string][]byte{},
		Streams:        map[catalog.ObjectID]*catalog.Stream{},
		StreamNames:    map[string]catalog.ObjectID{},
		Queues:         map[catalog.ObjectID]*catalog.Queue{},
		Events:         nil,
		EventLogs:      map[catalog.ObjectID]*catalog.Event{},
		EventLogNames:  map[string]catalog.ObjectID{},
		EventEntries:   nil,
		DroppedObjects: nil,
		Consumers:      map[catalog.ObjectID]*catalog.Consumer{},
		ConsumerNames:  map[string]catalog.ObjectID{},
		CState:         nil,
		Fences:         nil,
		Schedules:      map[catalog.ObjectID]*catalog.Schedule{},
		ScheduleNames:  map[string]catalog.ObjectID{},
		SchedState:     nil,
		Outbox:         nil,
		Stats:          nil,
		JobProgress:    nil,
		Jobs:           nil,
		TenantJobs:     nil,
		JobLeases:      nil,
		ActiveDMLJobs:  nil,
		JobData:        nil,
		Auth:           nil,
	}
}

// Decode returns the changes of the entry e on the state of m.
func (m *Model) Decode(e logentry.Entry) (*EntryChanges, error) {
	ch := NewEntryChanges()
	var rowPuts []logentry.TablePut
	for _, eff := range e.Mutations {
		switch eff := eff.(type) {
		case logentry.TablePut:
			switch {
			case bytes.HasPrefix(eff.Key, keys.Descriptor.Tag()):
				id, err := catalog.DecodeDescriptorKey(eff.Key)
				if err != nil {
					return nil, err
				}
				d, err := catalog.DecodeDescriptor(id, eff.Value)
				if err != nil {
					return nil, err
				}
				switch d := d.(type) {
				case *catalog.Table:
					ch.Tables[id] = d
				case *catalog.NominalType:
					ch.Types[id] = d
				case *catalog.Stream:
					ch.Streams[id] = d
				case *catalog.Queue:
					ch.Queues[id] = d
				case *catalog.Consumer:
					ch.Consumers[id] = d
				case *catalog.Schedule:
					ch.Schedules[id] = d
				case *catalog.Event:
					ch.EventLogs[id] = d
				case *catalog.Namespace:
					ch.System = true
				default:
					ch.System = true
				}
			case bytes.HasPrefix(eff.Key, keys.Name.Tag()):
				ns, name, err := catalog.DecodeNameKey(eff.Key)
				if err != nil {
					return nil, err
				}
				target, err := catalog.DecodeNameTarget(eff.Value)
				if err != nil {
					return nil, err
				}
				if ns == catalog.PublicID && target.Kind == catalog.KindType {
					ch.TypeNames[name] = target.ID
					continue
				}
				if ns == catalog.PublicID && (target.Kind == catalog.KindStream || target.Kind == catalog.KindQueue) {
					ch.StreamNames[name] = target.ID
					continue
				}
				if ns == catalog.PublicID && target.Kind == catalog.KindEvent {
					ch.EventLogNames[name] = target.ID
					continue
				}
				if ns == catalog.PublicID && target.Kind == catalog.KindConsumer {
					ch.ConsumerNames[name] = target.ID
					continue
				}
				if ns == catalog.PublicID && target.Kind == catalog.KindSchedule {
					ch.ScheduleNames[name] = target.ID
					continue
				}
				if ns != catalog.PublicID || target.Kind != catalog.KindTable {
					ch.System = true
					continue
				}
				ch.Names[name] = target.ID
			case bytes.HasPrefix(eff.Key, keys.IdCounter.Tag()):
				ch.Counter = true
			case bytes.HasPrefix(eff.Key, keys.TableRow.Tag()):
				rowPuts = append(rowPuts, eff)
			case bytes.HasPrefix(eff.Key, keys.RowCell.Tag()):
				ch.Cells = append(ch.Cells, eff)
			case bytes.HasPrefix(eff.Key, keys.IdempotencyKey.Tag()):
				ch.Records[string(eff.Key)] = eff.Value
			case IsEntryKey(eff.Key), bytes.HasPrefix(eff.Key, keys.RowIdMap.Tag()):
				ch.Entries[string(eff.Key)] = true
				ch.EntryValues[string(eff.Key)] = eff.Value
			case bytes.HasPrefix(eff.Key, keys.AutoIncrement.Tag()):
				ch.Counters[string(eff.Key)] = eff.Value
			case bytes.HasPrefix(eff.Key, keys.RowIdCounter.Tag()):
				ch.RowIDCounters[string(eff.Key)] = eff.Value
			case checkcore.IsStreamKey(eff.Key):
				ch.Events = append(ch.Events, eff)
				continue
			case checkcore.IsEventKey(eff.Key):
				ch.EventEntries = append(ch.EventEntries, eff)
			case checkcore.IsConsumerKey(eff.Key):
				ch.CState = append(ch.CState, eff)
			case bytes.HasPrefix(eff.Key, keys.ScheduleState.Tag()):
				ch.SchedState = append(ch.SchedState, eff)
			case bytes.HasPrefix(eff.Key, keys.TenantFence.Tag()):
				ch.Fences = append(ch.Fences, checkcore.FenceWrite{Key: string(eff.Key), Value: eff.Value})
			case checkcore.IsOutboxKey(eff.Key):
				ch.Outbox = append(ch.Outbox, eff)
			case checkcore.IsStatsKey(eff.Key):
				ch.Stats = append(ch.Stats, eff)
			case checkcore.IsJobProgressKey(eff.Key):
				ch.JobProgress = append(ch.JobProgress, eff)
			case checkcore.IsJobKey(eff.Key):
				ch.Jobs = append(ch.Jobs, eff)
			case bytes.HasPrefix(eff.Key, keys.TenantJob.Tag()):
				ch.TenantJobs = append(ch.TenantJobs, eff)
			case bytes.HasPrefix(eff.Key, keys.TableJobLease.Tag()):
				ch.JobLeases = append(ch.JobLeases, eff)
			case bytes.HasPrefix(eff.Key, keys.ActiveDmlJob.Tag()):
				ch.ActiveDMLJobs = append(ch.ActiveDMLJobs, eff)
			case bytes.HasPrefix(eff.Key, keys.JobData.Tag()):
				ch.JobData = append(ch.JobData, eff)
			case checkcore.IsAuthKey(eff.Key):
				ch.Auth = append(ch.Auth, AuthWrite{Key: eff.Key, Value: eff.Value, Deleted: false})
			default:
				ch.Other = append(ch.Other, eff.Key)
			}
		case logentry.TableDelete:
			switch {
			case checkcore.IsStreamKey(eff.Key):
				ch.Events = append(ch.Events, eff)
				continue
			case checkcore.IsEventKey(eff.Key):
				ch.EventEntries = append(ch.EventEntries, eff)
				continue
			case checkcore.IsConsumerKey(eff.Key):
				ch.CState = append(ch.CState, eff)
				continue
			case bytes.HasPrefix(eff.Key, keys.ScheduleState.Tag()):
				ch.SchedState = append(ch.SchedState, eff)
				continue
			case bytes.HasPrefix(eff.Key, keys.IdempotencyKey.Tag()):
				ch.RecordDeletes = append(ch.RecordDeletes, eff.Key)
				continue
			case bytes.HasPrefix(eff.Key, keys.TenantFence.Tag()):
				ch.Fences = append(ch.Fences, checkcore.FenceWrite{Key: string(eff.Key), Deleted: true})
				continue
			case checkcore.IsOutboxKey(eff.Key):
				ch.Outbox = append(ch.Outbox, eff)
				continue
			case checkcore.IsStatsKey(eff.Key):
				ch.Stats = append(ch.Stats, eff)
				continue
			case checkcore.IsJobProgressKey(eff.Key):
				ch.JobProgress = append(ch.JobProgress, eff)
				continue
			case checkcore.IsJobKey(eff.Key):
				ch.Jobs = append(ch.Jobs, eff)
				continue
			case bytes.HasPrefix(eff.Key, keys.TenantJob.Tag()):
				ch.TenantJobs = append(ch.TenantJobs, eff)
				continue
			case bytes.HasPrefix(eff.Key, keys.TableJobLease.Tag()):
				ch.JobLeases = append(ch.JobLeases, eff)
				continue
			case bytes.HasPrefix(eff.Key, keys.ActiveDmlJob.Tag()):
				ch.ActiveDMLJobs = append(ch.ActiveDMLJobs, eff)
				continue
			case bytes.HasPrefix(eff.Key, keys.JobData.Tag()):
				ch.JobData = append(ch.JobData, eff)
				continue
			case checkcore.IsAuthKey(eff.Key):
				ch.Auth = append(ch.Auth, AuthWrite{Key: eff.Key, Value: nil, Deleted: true})
				continue
			case bytes.HasPrefix(eff.Key, keys.RowCell.Tag()):
				ch.Cells = append(ch.Cells, eff)
				continue
			case IsEntryKey(eff.Key), bytes.HasPrefix(eff.Key, keys.RowIdMap.Tag()):
				ch.Entries[string(eff.Key)] = false
				delete(ch.EntryValues, string(eff.Key))
				continue
			}
			if id, ok := checkcore.DroppedObject(eff.Key); ok {
				ch.DroppedObjects = append(ch.DroppedObjects, id)
			}
			ch.Deletes = append(ch.Deletes, eff.Key)
		case logentry.TableDeleteRange:
			if checkcore.IsStatsRange(eff) {
				ch.Stats = append(ch.Stats, eff)
				if checkcore.IsStatsRangeOnly(eff) {
					continue
				}
			}
			if checkcore.IsJobProgressRange(eff) {
				ch.JobProgress = append(ch.JobProgress, eff)
				if checkcore.IsJobProgressRangeOnly(eff) {
					continue
				}
			}
			if checkcore.IsStreamRange(eff) {
				ch.Events = append(ch.Events, eff)
				continue
			}
			if checkcore.IsEventRange(eff) {
				ch.EventEntries = append(ch.EventEntries, eff)
				continue
			}
			if checkcore.IsConsumerRange(eff) {
				ch.CState = append(ch.CState, eff)
				continue
			}
			if checkcore.IsOutboxRange(eff) {
				ch.Outbox = append(ch.Outbox, eff)
				continue
			}
			ch.Ranges = append(ch.Ranges, eff)
		case logentry.StreamAppend, logentry.StreamDelete:
			ch.Events = append(ch.Events, eff)
		default:
			return nil, fmt.Errorf("a mutation of the type %T, which the load does not cause", eff)
		}
	}
	look := ch.cellLookup(m)
	for _, p := range rowPuts {
		id, err := checkcore.RowTable(p.Key)
		if err != nil {
			return nil, err
		}
		t, ok := ch.Tables[id]
		if !ok {
			t, ok = m.tables[id]
		}
		if !ok {
			ch.Orphans = append(ch.Orphans, p.Key)
			continue
		}
		ch.Puts[string(p.Key)] = p.Value
		ch.RowTables[string(p.Key)] = t
		if r, err := DecodeRowWithLookup(t, p.Key, p.Value, look); err != nil {
			ch.Broken[string(p.Key)] = err
		} else {
			ch.Stored[string(p.Key)] = r
		}
	}
	for _, key := range ch.Deletes {
		if !bytes.HasPrefix(key, keys.TableRow.Tag()) {
			continue
		}
		id, err := checkcore.RowTable(key)
		if err != nil {
			continue
		}
		t, ok := ch.Tables[id]
		if !ok {
			t, ok = m.tables[id]
		}
		if !ok {
			continue
		}
		if text, err := keyText(t, key); err == nil {
			ch.DeletedRows[string(key)] = RowRef{Table: id, Key: text}
		}
	}
	return ch, nil
}

// IsEntryKey reports whether key is the key of an entry of an index, of a
// unique constraint, or of the key of a link.
func IsEntryKey(key []byte) bool {
	return bytes.HasPrefix(key, keys.IndexEntry.Tag()) || bytes.HasPrefix(key, keys.UniqueEntry.Tag())
}

// Markers returns the markers that the entry with the changes ch inserts or
// records on the state of m.
func (ch *EntryChanges) Markers(m *Model) []int64 {
	var out []int64
	add := func(v int64) {
		if !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	tableID := func(name string) (catalog.ObjectID, bool) {
		if id, ok := ch.Names[name]; ok {
			return id, true
		}
		id, ok := m.names[name]
		return id, ok
	}
	if id, ok := tableID(workload.MarkerTable); ok {
		for _, key := range slices.Sorted(maps.Keys(ch.RowTables)) {
			t := ch.RowTables[key]
			r, ok := ch.Stored[key]
			if t.ID != id || !ok || len(r.Values) != 1 || r.Values[0].Int64 == nil {
				continue
			}
			add(*r.Values[0].Int64)
		}
	}
	for _, name := range workload.TenantMarkerTables() {
		id, ok := tableID(name)
		if !ok {
			continue
		}
		for _, key := range slices.Sorted(maps.Keys(ch.RowTables)) {
			t := ch.RowTables[key]
			r, ok := ch.Stored[key]
			if t.ID != id || !ok || len(r.Values) != 2 || r.Values[1].Int64 == nil {
				continue
			}
			add(*r.Values[1].Int64)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(ch.Records)) {
		tn, rest, err := keyspace.DecodeIdempotencyKeyPrefix([]byte(key))
		if err != nil {
			continue
		}
		if v, ok := workload.ParseReclaimMarker(string(rest)); ok {
			add(v)
		} else if !tn.HasTenant() {
			if v, ok := workload.ParseDDLMarker(string(rest)); ok {
				add(v)
			}
		}
	}
	slices.Sort(out)
	return out
}

// TableEffects returns the names of the tables whose names or rows the entry
// with the changes ch writes, and "rows" for writes to rows of tables that
// have no name.
func (ch *EntryChanges) TableEffects() []string {
	out := slices.Sorted(maps.Keys(ch.Names))
	if len(ch.Puts) > 0 || len(ch.Orphans) > 0 || len(ch.Deletes) > 0 || len(ch.Ranges) > 0 || len(ch.Entries) > 0 || len(ch.Cells) > 0 {
		out = append(out, "rows")
	}
	slices.Sort(out)
	return out
}

// NoDataOrCatalogEffects reports whether ch made no catalog or data mutations
// (at most idempotency record writes).
func (ch *EntryChanges) NoDataOrCatalogEffects() bool {
	return len(ch.Names) == 0 && len(ch.Tables) == 0 && len(ch.Types) == 0 && len(ch.TypeNames) == 0 && !ch.Counter && !ch.System &&
		len(ch.Puts) == 0 && len(ch.Orphans) == 0 && len(ch.Deletes) == 0 &&
		len(ch.Ranges) == 0 && len(ch.Entries) == 0 && len(ch.Cells) == 0 &&
		len(ch.Counters) == 0 && len(ch.RowIDCounters) == 0 && len(ch.Other) == 0 &&
		len(ch.Streams) == 0 && len(ch.StreamNames) == 0 && len(ch.Queues) == 0 && len(ch.Events) == 0 && len(ch.Fences) == 0 &&
		len(ch.EventLogs) == 0 && len(ch.EventLogNames) == 0 && len(ch.EventEntries) == 0 &&
		len(ch.Outbox) == 0 && len(ch.Stats) == 0 && len(ch.JobProgress) == 0 && len(ch.Jobs) == 0 && len(ch.TenantJobs) == 0 && len(ch.JobLeases) == 0 && len(ch.ActiveDMLJobs) == 0 && len(ch.JobData) == 0 && len(ch.Auth) == 0
}

// HasNonStatsEffects reports whether ch mutated any key or stream outside
// statement_stats (0x07) and tenant_stats (0x25).
func (ch *EntryChanges) HasNonStatsEffects() bool {
	return len(ch.Names) > 0 || len(ch.Tables) > 0 || len(ch.Types) > 0 || len(ch.TypeNames) > 0 || ch.Counter || ch.System ||
		len(ch.Puts) > 0 || len(ch.Orphans) > 0 || len(ch.Deletes) > 0 ||
		len(ch.Ranges) > 0 || len(ch.Entries) > 0 || len(ch.Cells) > 0 ||
		len(ch.Counters) > 0 || len(ch.RowIDCounters) > 0 || len(ch.Other) > 0 ||
		len(ch.Streams) > 0 || len(ch.StreamNames) > 0 || len(ch.Queues) > 0 || len(ch.Events) > 0 ||
		len(ch.EventLogs) > 0 || len(ch.EventLogNames) > 0 || len(ch.EventEntries) > 0 ||
		len(ch.Consumers) > 0 || len(ch.ConsumerNames) > 0 || len(ch.CState) > 0 || len(ch.Fences) > 0 ||
		len(ch.Schedules) > 0 || len(ch.ScheduleNames) > 0 || len(ch.SchedState) > 0 ||
		len(ch.Outbox) > 0 || len(ch.JobProgress) > 0 || len(ch.Jobs) > 0 || len(ch.TenantJobs) > 0 || len(ch.JobLeases) > 0 || len(ch.ActiveDMLJobs) > 0 || len(ch.JobData) > 0 || len(ch.Auth) > 0 ||
		len(ch.Records) > 0 || len(ch.RecordDeletes) > 0
}

// Apply applies the changes ch of the entry at lsn to m, records eventRenames
// from evolved Streams/Queues, and adds a version of each name that the
// changes change. The ranges come first, as in the entry, and then the
// deletes: the entry holds one write for each key, and a write after a range
// stays.
func (m *Model) Apply(lsn logentry.LSN, ch *EntryChanges, eventRenames []sqlmodel.Rename) error {
	return m.ApplyOnShard(opt.None[ids.ShardID](), lsn, ch, eventRenames)
}

// ApplyOnShard applies ch at lsn on shard, which is missing in a history of
// one log, to m, updating job progress keyed by shard alongside catalog, row, entry, and job record state.
func (m *Model) ApplyOnShard(shard opt.Val[ids.ShardID], lsn logentry.LSN, ch *EntryChanges, eventRenames []sqlmodel.Rename) error {
	m.renames = append(m.renames, eventRenames...)
	m.renames = append(m.renames, sqlmodel.TableRenames(lsn, m.tables, m.names, ch.Deletes, ch.Names, ch.Tables)...)
	changed := map[string]bool{}
	// tableChanged marks the names of the table id as changed.
	tableChanged := func(id catalog.ObjectID) {
		for _, name := range slices.Sorted(maps.Keys(m.names)) {
			if m.names[name] == id {
				changed[name] = true
			}
		}
	}
	for _, r := range ch.Ranges {
		span := keyspace.Span{Start: r.Lower, End: r.Upper}
		for _, id := range slices.Sorted(maps.Keys(m.rows)) {
			rows := m.rows[id]
			for _, key := range slices.Sorted(maps.Keys(rows)) {
				if span.Contains([]byte(key)) {
					m.removeRow(id, key)
					tableChanged(id)
				}
			}
		}
		for _, key := range slices.Sorted(maps.Keys(m.fwdChunks)) {
			if span.Contains([]byte(key)) {
				delete(m.fwdChunks, key)
			}
		}
		for _, key := range slices.Sorted(maps.Keys(m.revEntries)) {
			if span.Contains([]byte(key)) {
				delete(m.revEntries, key)
			}
		}
		for _, key := range slices.Sorted(maps.Keys(m.uniqueEntries)) {
			if span.Contains([]byte(key)) {
				delete(m.uniqueEntries, key)
			}
		}
		for _, key := range slices.Sorted(maps.Keys(m.rowIDMaps)) {
			if span.Contains([]byte(key)) {
				delete(m.rowIDMaps, key)
			}
		}
		for _, key := range slices.Sorted(maps.Keys(m.cells)) {
			if span.Contains([]byte(key)) {
				delete(m.cells, key)
			}
		}
		for _, pk := range slices.SortedFunc(maps.Keys(m.jobProgress), compareShardProgressKey) {
			if span.Contains([]byte(pk.key)) {
				delete(m.jobProgress, pk)
			}
		}
	}
	for _, key := range ch.Deletes {
		switch {
		case bytes.HasPrefix(key, keys.TableRow.Tag()):
			id, err := checkcore.RowTable(key)
			if err != nil {
				return err
			}
			m.removeRow(id, string(key))
			tableChanged(id)
		case bytes.HasPrefix(key, keys.Name.Tag()):
			ns, name, err := catalog.DecodeNameKey(key)
			if err != nil {
				return err
			}
			if _, ok := m.names[name]; ok && ns == catalog.PublicID {
				delete(m.names, name)
				changed[name] = true
			}
			if ns == catalog.PublicID {
				delete(m.streams, name)
				delete(m.eventLogNames, name)
				delete(m.typeNames, name)
				delete(m.consumers, name)
				delete(m.schedules, name)
			}
		case bytes.HasPrefix(key, keys.Descriptor.Tag()):
			id, err := catalog.DecodeDescriptorKey(key)
			if err != nil {
				return err
			}
			delete(m.tables, id)
			delete(m.types, id)
			delete(m.streamDefs, id)
			delete(m.eventLogDefs, id)
			delete(m.queues, id)
			delete(m.consumerDefs, id)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(ch.Types)) {
		m.types[id] = ch.Types[id]
	}
	for _, name := range slices.Sorted(maps.Keys(ch.TypeNames)) {
		m.typeNames[name] = ch.TypeNames[name]
	}
	for _, id := range slices.Sorted(maps.Keys(ch.Tables)) {
		t := ch.Tables[id]
		if old := m.tables[id]; old != nil {
			// A change of the definition writes no row: the rows of the
			// table follow it.
			rows, err := projectRows(old, t, m.rows[id])
			if err != nil {
				return err
			}
			if len(rows) > 0 {
				m.rows[id] = rows
			}
			tableChanged(id)
		}
		m.tables[id] = t
		for _, l := range t.Links {
			if m.linkedTo[id] == nil {
				m.linkedTo[id] = map[catalog.ObjectID]bool{}
			}
			m.linkedTo[id][l.TargetTable] = true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ch.Names)) {
		id := ch.Names[name]
		m.names[name] = id
		changed[name] = true
		if m.named[id] == nil {
			m.named[id] = map[string]bool{}
		}
		m.named[id][name] = true
		if m.ids[name] == nil {
			m.ids[name] = map[catalog.ObjectID]bool{}
		}
		m.ids[name][id] = true
	}
	for _, id := range slices.Sorted(maps.Keys(ch.Streams)) {
		m.streamDefs[id] = ch.Streams[id]
	}
	for _, id := range slices.Sorted(maps.Keys(ch.Queues)) {
		m.queues[id] = ch.Queues[id]
	}
	for _, name := range slices.Sorted(maps.Keys(ch.StreamNames)) {
		m.streams[name] = ch.StreamNames[name]
	}
	for _, id := range slices.Sorted(maps.Keys(ch.EventLogs)) {
		m.eventLogDefs[id] = ch.EventLogs[id]
	}
	for _, name := range slices.Sorted(maps.Keys(ch.EventLogNames)) {
		m.eventLogNames[name] = ch.EventLogNames[name]
	}
	for _, mut := range ch.EventEntries {
		switch mm := mut.(type) {
		case logentry.TableDeleteRange:
			span := keyspace.Span{Start: mm.Lower, End: mm.Upper}
			for _, k := range slices.Sorted(maps.Keys(m.eventEntryKeys)) {
				if span.Contains([]byte(k)) {
					delete(m.eventEntryKeys, k)
				}
			}
		case logentry.TableDelete:
			delete(m.eventEntryKeys, string(mm.Key))
		case logentry.TablePut:
			if bytes.HasPrefix(mm.Key, keys.EventEntry.Tag()) {
				m.eventEntryKeys[string(mm.Key)] = true
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(ch.Consumers)) {
		m.consumerDefs[id] = ch.Consumers[id]
	}
	for _, name := range slices.Sorted(maps.Keys(ch.ConsumerNames)) {
		m.consumers[name] = ch.ConsumerNames[name]
	}
	for _, aw := range ch.Auth {
		m.applyAuthWrite(aw)
	}
	for _, name := range slices.Sorted(maps.Keys(ch.ScheduleNames)) {
		m.schedules[name] = ch.ScheduleNames[name]
	}
	for _, key := range slices.Sorted(maps.Keys(ch.Puts)) {
		t := ch.RowTables[key]
		// The model keeps a NULL in a column that does not allow NULL, and
		// has no row at a key whose value does not decode: the check of TX-5
		// reports both.
		since, updated := m.rowSince[t.ID][key]
		if !updated {
			since = lsn
		}
		m.removeRow(t.ID, key)
		if r, ok := ch.Stored[key]; ok {
			m.PutRow(t.ID, key, r)
			if m.rowSince[t.ID] == nil {
				m.rowSince[t.ID] = map[string]logentry.LSN{}
			}
			m.rowSince[t.ID][key] = since
		}
		if m.rawRows[t.ID] == nil {
			m.rawRows[t.ID] = map[string][]byte{}
		}
		m.rawRows[t.ID][key] = bytes.Clone(ch.Puts[key])
		tableChanged(t.ID)
	}
	if err := m.applyJobMutations(lsn, ch.Jobs); err != nil {
		return err
	}
	if err := m.applyJobLeaseMutations(ch.JobLeases); err != nil {
		return err
	}
	if err := m.applyJobProgressMutations(shard, lsn, ch.JobProgress); err != nil {
		return err
	}
	if err := m.applyJobRowCursorMutations(shard, ch.JobData); err != nil {
		return err
	}
	for _, r := range ch.Ranges {
		m.deleteJobRowCursorsInRange(shard, r)
	}
	for _, mut := range ch.Cells {
		switch mm := mut.(type) {
		case logentry.TablePut:
			m.cells[string(mm.Key)] = bytes.Clone(mm.Value)
		case logentry.TableDelete:
			delete(m.cells, string(mm.Key))
		}
	}
	for _, key := range slices.Sorted(maps.Keys(ch.Entries)) {
		written := ch.Entries[key]
		kb := []byte(key)
		switch {
		case bytes.HasPrefix(kb, keys.RowIdMap.Tag()):
			if written {
				m.rowIDMaps[key] = bytes.Clone(ch.EntryValues[key])
			} else {
				delete(m.rowIDMaps, key)
			}
		case bytes.HasPrefix(kb, keys.UniqueEntry.Tag()):
			if written {
				m.uniqueEntries[key] = true
			} else {
				delete(m.uniqueEntries, key)
			}
		case bytes.HasPrefix(kb, keys.IndexEntry.Tag()):
			isRev := m.isReverseIndexEntryKey(kb)
			if isRev {
				if written {
					m.revEntries[key] = bytes.Clone(ch.EntryValues[key])
				} else {
					delete(m.revEntries, key)
				}
			} else {
				if written {
					m.fwdChunks[key] = bytes.Clone(ch.EntryValues[key])
				} else {
					delete(m.fwdChunks, key)
				}
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(changed)) {
		id, ok := m.names[name]
		if !ok {
			m.versions[name] = append(m.versions[name], &TableVersion{LSN: lsn, Table: nil, Rows: nil, all: nil, seen: nil, layout: m.layout})
			continue
		}
		var rows [][]history.Value
		for _, key := range slices.Sorted(maps.Keys(m.rows[id])) {
			rows = append(rows, m.rows[id][key].Values)
		}
		m.versions[name] = append(m.versions[name], &TableVersion{LSN: lsn, Table: m.tables[id], Rows: rows, all: nil, seen: nil, layout: m.layout})
	}
	return m.buildCatalog()
}

// projectRows returns the rows of the definition before, as the definition
// after gives them (sqlmodel.NewRowProjector).
func projectRows(before, after *catalog.Table, rows map[string]StoredRow) (map[string]StoredRow, error) {
	proj, err := sqlmodel.NewRowProjector(before, after, checkcore.OriginValue)
	if err != nil {
		return nil, err
	}
	out := make(map[string]StoredRow, len(rows))
	for _, key := range slices.Sorted(maps.Keys(rows)) {
		r := rows[key]
		r.Values = proj.Project(r.Values)
		out[key] = r
	}
	return out, nil
}

func (m *Model) applyJobLeaseMutations(muts []logentry.Mutation) error {
	for _, mut := range muts {
		switch mm := mut.(type) {
		case logentry.TablePut:
			tableID, _, err := keyspace.DecodeTableJobLeaseKey(mm.Key)
			if err != nil {
				return fmt.Errorf("invalid table_job_lease key %x: %w", mm.Key, err)
			}
			if _, err := keyspace.DecodeTableJobLeaseEpoch(mm.Value); err != nil {
				return fmt.Errorf("invalid table_job_lease value for key %x: %w", mm.Key, err)
			}
			if m.jobLeases[tableID] == nil {
				m.jobLeases[tableID] = map[string]bool{}
			}
			m.jobLeases[tableID][string(mm.Key)] = true
		case logentry.TableDelete:
			tableID, _, err := keyspace.DecodeTableJobLeaseKey(mm.Key)
			if err != nil {
				return fmt.Errorf("invalid deleted table_job_lease key %x: %w", mm.Key, err)
			}
			if live := m.jobLeases[tableID]; live != nil {
				delete(live, string(mm.Key))
				if len(live) == 0 {
					delete(m.jobLeases, tableID)
				}
			}
		default:
			return fmt.Errorf("unexpected table_job_lease mutation %T", mut)
		}
	}
	return nil
}
