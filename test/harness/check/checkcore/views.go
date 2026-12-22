package checkcore

import (
	"iter"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// TableVersionView is a read-only value view of one version of a table name.
type TableVersionView struct {
	LSN   logentry.LSN
	table *catalog.Table
	keyed func(tn string) []sqlmodel.Row
	rows  [][]history.Value
}

// NewTableVersionView builds a TableVersionView for one committed version of a
// table name. table may be nil when the table name did not exist at lsn.
func NewTableVersionView(lsn logentry.LSN, table *catalog.Table, keyed func(tn string) []sqlmodel.Row, rows [][]history.Value) TableVersionView {
	return TableVersionView{LSN: lsn, table: table, keyed: keyed, rows: rows}
}

// HasTable reports whether the table name existed at LSN.
func (v TableVersionView) HasTable() bool { return v.table != nil }

// Shared reports whether the table existed at LSN and is SHARED.
func (v TableVersionView) Shared() bool { return v.table != nil && v.table.Shared }

// HasTenant reports whether the table existed at LSN and has a tenant column.
func (v TableVersionView) HasTenant() bool { return v.table != nil && v.table.HasTenant() }

// TableID returns the object ID of the table at LSN, if present.
func (v TableVersionView) TableID() (catalog.ObjectID, bool) {
	if v.table == nil {
		return 0, false
	}
	return v.table.ID, true
}

// Table returns a cloned definition of the table at this version, or false
// when the table name did not exist at LSN.
func (v TableVersionView) Table() (catalog.Table, bool) {
	if v.table == nil {
		return catalog.Table{}, false
	}
	return *v.table.Clone(), true
}

// SameDef reports whether v and other reference the same table descriptor.
func (v TableVersionView) SameDef(other TableVersionView) bool { return v.table == other.table }

// Keyed returns the rows of this version that a read with tenant tn sees.
func (v TableVersionView) Keyed(tn string) []sqlmodel.Row {
	if v.keyed == nil {
		return nil
	}
	return v.keyed(tn)
}

// Rows returns the raw row values stored at this version.
func (v TableVersionView) Rows() [][]history.Value { return v.rows }

// ModelView is a read-only live view of the transaction checker's table model.
// Every infallible lookup returns a value (T, bool) with no pointer, map,
// interface, or zero-value sentinels.
type ModelView interface {
	TenantLayout() sqlmodel.TenantLayout
	CatalogClone() *sqlmodel.Catalog
	CatalogAt(lsn logentry.LSN) (*sqlmodel.Catalog, error)
	TypeNames() iter.Seq[string]
	TypeByName(name string) (catalog.NominalType, bool)
	TableID(name string) (catalog.ObjectID, bool)
	TableByID(id catalog.ObjectID) (catalog.Table, bool)
	LatestTable(name string) (catalog.Table, bool)
	NamedTableIDs() iter.Seq[catalog.ObjectID]
	TableIDs() iter.Seq[catalog.ObjectID]
	NamedTables(id catalog.ObjectID) []string
	IDsNamed(name string) []catalog.ObjectID
	Linked(names []string) []string
	Version(name string, lsn logentry.LSN) (TableVersionView, bool)
	VersionOf(id catalog.ObjectID, lsn logentry.LSN) (TableVersionView, bool)
	VersionLSNs(name string) iter.Seq[logentry.LSN]
	TenantColumn(name string) (col string, typeID uint64, ok bool)
	Renames() []sqlmodel.Rename
	FwdChunk(key string) ([]byte, bool)
	Rows(id catalog.ObjectID) iter.Seq2[string, uint64]
	RowIDOf(id catalog.ObjectID, rawKey string) (uint64, bool)
	HasRow(id catalog.ObjectID, rawKey string) bool
	Changes(obs []Observation, lower, upper logentry.LSN) []logentry.LSN
	MatchesWithSource(obs []Observation, srcOf func(tn string) Source, wholeLSN logentry.LSN, tokenBounds map[string]PageBoundary) (bool, error)
	Source(lsn logentry.LSN, tn string) Source
}

// EventSchemaView is a read-only live view of event, Stream, Queue, Consumer,
// and Schedule catalog metadata.
type EventSchemaView interface {
	EventsCatalog(tables *sqlmodel.Catalog, at logentry.LSN) (*sqlmodel.Catalog, error)
	StreamTable(name string) (catalog.Table, bool)
	StreamID(name string) (logentry.StreamID, bool)
	StreamIDsOf(name string) iter.Seq[logentry.StreamID]
	StreamName(id logentry.StreamID) (string, bool)
	QueueDef(id catalog.ObjectID) (catalog.Queue, bool)
	ConsumerDef(id ids.ObjectID) (catalog.Consumer, bool)
	ScheduleDef(id catalog.ObjectID) (catalog.Schedule, bool)
	EventDefAt(id catalog.ObjectID, at logentry.LSN) (sqlmodel.EventDef, bool)
}

// StreamEventView is a read-only snapshot of a committed event.
type StreamEventView struct {
	ID          [16]byte
	Stream      logentry.StreamID
	Shard       ids.ShardID
	LSN         logentry.LSN
	Seq         uint64
	EmittedAt   int64
	VisibleAt   int64
	ScheduledAt int64
	Size        uint64
	Tenant      opt.Val[string]
	OrderingKey opt.Val[string]
	RemovedAt   opt.Val[logentry.LSN]
	HeldAt      opt.Val[logentry.LSN]
	SchedAt     opt.Val[logentry.LSN]
	UnschedAt   opt.Val[logentry.LSN]
	CanceledAt  opt.Val[logentry.LSN]
	DLQOf       opt.Val[string]
	Tick        opt.Val[logentry.TickTrigger]
}

// HeldThrough reports whether the Stream index held e at every LSN in [lo, hi].
func (e StreamEventView) HeldThrough(lo, hi logentry.LSN) bool {
	held, ok := e.HeldAt.Get()
	if !ok || held > lo {
		return false
	}
	rem, hasRem := e.RemovedAt.Get()
	return !hasRem || hi < rem
}

// HeldIn reports whether the Stream index held e at some LSN in [lo, hi].
func (e StreamEventView) HeldIn(lo, hi logentry.LSN) bool {
	held, ok := e.HeldAt.Get()
	if !ok || held > hi {
		return false
	}
	rem, hasRem := e.RemovedAt.Get()
	return !hasRem || lo < rem
}

// ScheduledThrough reports whether the scheduled index held e at every LSN in [lo, hi].
func (e StreamEventView) ScheduledThrough(lo, hi logentry.LSN) bool {
	sched, ok := e.SchedAt.Get()
	if !ok || sched > lo {
		return false
	}
	unsched, hasUnsched := e.UnschedAt.Get()
	return !hasUnsched || hi < unsched
}

// ScheduledIn reports whether the scheduled index held e at some LSN in [lo, hi].
func (e StreamEventView) ScheduledIn(lo, hi logentry.LSN) bool {
	sched, ok := e.SchedAt.Get()
	if !ok || sched > hi {
		return false
	}
	unsched, hasUnsched := e.UnschedAt.Get()
	return !hasUnsched || lo < unsched
}

// HeldScope selects which held events on a Stream and shard HeldBytes counts:
// all events of the Stream, events with no tenant, or events of one tenant.
type HeldScope interface {
	heldScope()
}

// AllHeld selects all held events of a Stream on a shard.
type AllHeld struct{}

// NoTenantHeld selects held events that have no tenant.
type NoTenantHeld struct{}

// TenantHeld selects held events of Tenant.
type TenantHeld struct {
	Tenant string
}

func (AllHeld) heldScope()      {}
func (NoTenantHeld) heldScope() {}
func (TenantHeld) heldScope()   {}

// StreamView is a read-only live view of committed Stream and scheduled-event
// state.
type StreamView interface {
	EventByID(id [16]byte) (StreamEventView, bool)
	Events() iter.Seq[StreamEventView]
	AppendedAt(lsn logentry.LSN) iter.Seq[StreamEventView]
	ScheduledOn(shard ids.ShardID) iter.Seq[StreamEventView]
	HeldBytes(stream logentry.StreamID, shard ids.ShardID, scope HeldScope) (uint64, bool)
	EventTag(id [16]byte) (string, bool)
	EventType(id [16]byte) (string, bool)
	EventPayloadText(id [16]byte) (string, bool)
}

// FenceWrite is a committed write or delete of a tenant_fence key.
type FenceWrite struct {
	Key     string
	Value   []byte
	Deleted bool
}

// FenceView is a read-only live view of tenant fence state.
type FenceView interface {
	FenceAt(ref string, lsn logentry.LSN) (keyspace.TenantFence, bool)
	CurrentFence(ref string) (keyspace.TenantFence, bool)
	IsSetting(ref string) bool
	HasAnySetting() bool
}

// ConsumerView is a read-only live view of Consumer and Queue delivery state.
type ConsumerView interface {
	ConsumerName(id ids.ObjectID) (string, bool)
	ConsumerDef(id ids.ObjectID) (catalog.Consumer, bool)
	QueueDef(id catalog.ObjectID) (catalog.Queue, bool)
	HasOneTenant(name string) bool
	AckedAt(consumer ids.ObjectID, id [16]byte) (logentry.LSN, bool)
	DeadAt(consumer ids.ObjectID, id [16]byte) (logentry.LSN, bool)
	UnsettledTick(sched catalog.ObjectID, id [16]byte) bool
	UnsettledTicks(sched catalog.ObjectID) int
}

// TenantSharedSource returns a table Source serving SHARED tables from s0LSN
// and tenant-partitioned tables from tLSN, using catalog definitions from mLSN.
func TenantSharedSource(m ModelView, mLSN, tLSN, s0LSN logentry.LSN, tn string) Source {
	return func(name string) (*catalog.Table, []sqlmodel.Row, error) {
		mv, ok := m.Version(name, mLSN)
		if !ok || mv.table == nil {
			return nil, nil, errNoTable(name)
		}
		mt := mv.table
		if mt.Shared {
			gv, gok := m.VersionOf(mt.ID, s0LSN)
			if !gok {
				return mt, nil, nil
			}
			rows := gv.Keyed("")
			if gv.table != nil && gv.table != mt {
				var err error
				if rows, err = ProjectKeyed(gv.table, mt, rows); err != nil {
					return nil, nil, err
				}
			}
			return mt, rows, nil
		}
		tv, tok := m.VersionOf(mt.ID, tLSN)
		if !tok {
			return mt, nil, nil
		}
		rows := tv.Keyed(tn)
		if tv.table != nil && tv.table != mt {
			var err error
			if rows, err = ProjectKeyed(tv.table, mt, rows); err != nil {
				return nil, nil, err
			}
		}
		return mt, rows, nil
	}
}
