package checkcore

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// TableVersionView is a read-only view of one version of a table name.
type TableVersionView interface {
	LSN() logentry.LSN
	Table() (*catalog.Table, bool)
	Keyed(tn string) []sqlmodel.Row
	Rows() [][]history.Value
}

// ModelView is a read-only live view of the transaction checker's table model.
// Every infallible lookup returns (T, bool) with no nilable or zero-value
// sentinels.
type ModelView interface {
	Catalog() *sqlmodel.Catalog
	CatalogAt(lsn logentry.LSN) (*sqlmodel.Catalog, error)
	TypeNames() []string
	TableID(name string) (catalog.ObjectID, bool)
	TableByID(id catalog.ObjectID) (*catalog.Table, bool)
	LatestTable(name string) (*catalog.Table, bool)
	TableIDs() []catalog.ObjectID
	NamedTables(id catalog.ObjectID) []string
	IDsNamed(name string) []catalog.ObjectID
	Linked(names []string) []string
	Version(name string, lsn logentry.LSN) (TableVersionView, bool)
	VersionOf(id catalog.ObjectID, lsn logentry.LSN) (TableVersionView, bool)
	VersionLSNs(name string) []logentry.LSN
	TenantColumn(name string) (col string, typeID uint64, ok bool)
	Renames() []sqlmodel.Rename
	FwdChunk(key string) ([]byte, bool)
	RowKeys(id catalog.ObjectID) []string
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
	StreamTable(name string) (*catalog.Table, bool)
	StreamID(name string) (logentry.StreamID, bool)
	StreamName(id logentry.StreamID) (string, bool)
	QueueDef(id catalog.ObjectID) (*catalog.Queue, bool)
	ConsumerDef(id ids.ObjectID) (*catalog.Consumer, bool)
	ScheduleDef(id catalog.ObjectID) (*catalog.Schedule, bool)
	EventDefAt(id catalog.ObjectID, at logentry.LSN) (sqlmodel.EventDef, bool)
}

// StreamEventView is a read-only snapshot of a committed event.
type StreamEventView struct {
	ID        [16]byte
	Stream    logentry.StreamID
	LSN       logentry.LSN
	Seq       uint64
	EmittedAt int64
	VisibleAt int64
	Tenant    opt.Val[string]
	RemovedAt opt.Val[logentry.LSN]
	HeldAt    opt.Val[logentry.LSN]
	SchedAt   opt.Val[logentry.LSN]
	HasTick   bool
	Trigger   logentry.TickTrigger
}

// StreamView is a read-only live view of committed Stream and scheduled-event
// state.
type StreamView interface {
	EventByID(id [16]byte) (StreamEventView, bool)
	EventIDs() [][16]byte
	AppendedAt(lsn logentry.LSN) []StreamEventView
	ScheduledOn(shard ids.ShardID) []StreamEventView
	HeldBytes(stream logentry.StreamID, shard ids.ShardID, tenant opt.Val[string]) (uint64, bool)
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
	ConsumerDef(id ids.ObjectID) (*catalog.Consumer, bool)
	QueueDef(id ids.ObjectID) (*catalog.Queue, bool)
	HasOneTenant(name string) bool
	AckedAt(consumer ids.ObjectID, id [16]byte) (logentry.LSN, bool)
	DeadAt(consumer ids.ObjectID, id [16]byte) (logentry.LSN, bool)
}

// TenantSharedSource returns a table Source serving SHARED tables from s0LSN
// and tenant-partitioned tables from tLSN, using catalog definitions from mLSN.
func TenantSharedSource(m ModelView, mLSN, tLSN, s0LSN logentry.LSN, tn string) Source {
	return func(name string) (*catalog.Table, []sqlmodel.Row, error) {
		mv, ok := m.Version(name, mLSN)
		if !ok {
			return nil, nil, errNoTable(name)
		}
		mt, ok := mv.Table()
		if !ok {
			return nil, nil, errNoTable(name)
		}
		if mt.Shared {
			gv, gok := m.VersionOf(mt.ID, s0LSN)
			if !gok {
				return mt, nil, nil
			}
			rows := gv.Keyed("")
			if gt, hasGT := gv.Table(); hasGT && gt != mt {
				var err error
				if rows, err = ProjectKeyed(gt, mt, rows); err != nil {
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
		if tt, hasTT := tv.Table(); hasTT && tt != mt {
			var err error
			if rows, err = ProjectKeyed(tt, mt, rows); err != nil {
				return nil, nil, err
			}
		}
		return mt, rows, nil
	}
}
