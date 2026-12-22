package consumercheck

import (
	"iter"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	shardA                   = "shard_1"
	keepID logentry.StreamID = 10
)

func optWhen[T any](ok bool, v T) opt.Val[T] {
	if ok {
		return opt.Some(v)
	}
	return opt.None[T]()
}

func loadEventBytes(typ, payload string) []byte {
	data, err := codec.EncodeEventColumns(workload.EventDecodeColumns, []types.Value{types.StringValue(typ), types.BytesValue(payload)})
	if err != nil {
		panic(err)
	}
	return data
}

type fakeStreamView struct {
	byID     map[[16]byte]checkcore.StreamEventView
	appended map[logentry.LSN][]checkcore.StreamEventView
	sched    map[ids.ShardID]map[string]checkcore.StreamEventView
	names    map[logentry.StreamID]string
	ids      map[string]logentry.StreamID
	tables   map[string]*catalog.Table
	raw      map[[16]byte]logentry.StreamEvent
	lastLSN  logentry.LSN
}

func newFakeStreamView() *fakeStreamView {
	return &fakeStreamView{
		byID:     map[[16]byte]checkcore.StreamEventView{},
		appended: map[logentry.LSN][]checkcore.StreamEventView{},
		sched:    map[ids.ShardID]map[string]checkcore.StreamEventView{},
		names:    map[logentry.StreamID]string{},
		ids:      map[string]logentry.StreamID{},
		tables:   map[string]*catalog.Table{},
		raw:      map[[16]byte]logentry.StreamEvent{},
	}
}

func (f *fakeStreamView) EventByID(id [16]byte) (checkcore.StreamEventView, bool) {
	ev, ok := f.byID[id]
	return ev, ok
}
func (f *fakeStreamView) Events() iter.Seq[checkcore.StreamEventView] {
	return func(yield func(checkcore.StreamEventView) bool) {
		for _, ev := range f.byID {
			if !yield(ev) {
				return
			}
		}
	}
}
func (f *fakeStreamView) AppendedAt(lsn logentry.LSN) iter.Seq[checkcore.StreamEventView] {
	return func(yield func(checkcore.StreamEventView) bool) {
		for _, ev := range f.appended[lsn] {
			if !yield(ev) {
				return
			}
		}
	}
}
func (f *fakeStreamView) ScheduledOn(shard ids.ShardID) iter.Seq[checkcore.StreamEventView] {
	return func(yield func(checkcore.StreamEventView) bool) {
		for _, ev := range f.sched[shard] {
			if !yield(ev) {
				return
			}
		}
	}
}
func (f *fakeStreamView) HeldBytes(logentry.StreamID, ids.ShardID, checkcore.HeldScope) (uint64, bool) {
	return 0, false
}
func (f *fakeStreamView) EventTag(id [16]byte) (string, bool) {
	ev, ok := f.raw[id]
	if !ok {
		if _, ok2 := f.byID[id]; ok2 {
			return checkcore.TickTag(checkcore.EventIDText(id)), true
		}
		return "", false
	}
	if ev.HasTick {
		return checkcore.TickTag(checkcore.EventIDText(id)), true
	}
	_, payload := checkcore.EventText(ev)
	if payload == "" {
		for _, h := range ev.Headers {
			if h.Name == workload.TagHeader {
				payload = h.Value.Raw()
				break
			}
		}
	}
	return checkcore.PayloadTag([]byte(payload)), true
}
func (f *fakeStreamView) EventType(id [16]byte) (string, bool) {
	ev, ok := f.raw[id]
	if !ok {
		return "", false
	}
	typ, _ := checkcore.EventText(ev)
	return typ, true
}
func (f *fakeStreamView) EventPayloadText(id [16]byte) (string, bool) {
	ev, ok := f.raw[id]
	if !ok {
		return "", false
	}
	_, payload := checkcore.EventText(ev)
	if payload == "" {
		for _, h := range ev.Headers {
			if h.Name == workload.TagHeader {
				return h.Value.Raw(), true
			}
		}
	}
	return payload, true
}

func (f *fakeStreamView) EventsCatalog(*sqlmodel.Catalog, logentry.LSN) (*sqlmodel.Catalog, error) {
	return nil, nil
}
func (f *fakeStreamView) StreamTable(name string) (catalog.Table, bool) {
	t := f.tables[name]
	if t == nil {
		return catalog.Table{}, false
	}
	return *t.Clone(), true
}
func (f *fakeStreamView) StreamID(name string) (logentry.StreamID, bool) {
	id, ok := f.ids[name]
	return id, ok
}
func (f *fakeStreamView) StreamIDsOf(name string) iter.Seq[logentry.StreamID] {
	return func(yield func(logentry.StreamID) bool) {
		for id, n := range f.names {
			if n == name && !yield(id) {
				return
			}
		}
	}
}
func (f *fakeStreamView) StreamName(id logentry.StreamID) (string, bool) {
	n, ok := f.names[id]
	return n, ok
}
func (*fakeStreamView) QueueDef(catalog.ObjectID) (catalog.Queue, bool) {
	return catalog.Queue{}, false
}
func (*fakeStreamView) ConsumerDef(ids.ObjectID) (catalog.Consumer, bool) {
	return catalog.Consumer{}, false
}
func (*fakeStreamView) ScheduleDef(catalog.ObjectID) (catalog.Schedule, bool) {
	return catalog.Schedule{}, false
}
func (*fakeStreamView) EventDefAt(catalog.ObjectID, logentry.LSN) (sqlmodel.EventDef, bool) {
	return sqlmodel.EventDef{}, false
}

type fakeFenceView struct {
	current map[string]keyspace.TenantFence
	setting map[string]bool
}

func newFakeFenceView() *fakeFenceView {
	return &fakeFenceView{current: map[string]keyspace.TenantFence{}, setting: map[string]bool{}}
}

func (f *fakeFenceView) FenceAt(ref string, _ logentry.LSN) (keyspace.TenantFence, bool) {
	tf, ok := f.current[ref]
	return tf, ok
}
func (f *fakeFenceView) CurrentFence(ref string) (keyspace.TenantFence, bool) {
	tf, ok := f.current[ref]
	return tf, ok
}
func (f *fakeFenceView) IsSetting(ref string) bool { return f.setting[ref] }
func (f *fakeFenceView) HasAnySetting() bool       { return len(f.setting) > 0 }

type fakeModelView struct {
	cat  *sqlmodel.Catalog
	rows map[string][][]history.Value
}

func newFakeModelView() *fakeModelView {
	return &fakeModelView{cat: sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout()), rows: map[string][][]history.Value{}}
}

func (m *fakeModelView) CatalogClone() *sqlmodel.Catalog   { return m.cat.Clone() }
func (*fakeModelView) TenantLayout() sqlmodel.TenantLayout { return sqlmodel.DefaultTenantLayout() }
func (m *fakeModelView) CatalogAt(logentry.LSN) (*sqlmodel.Catalog, error) {
	return m.cat.Clone(), nil
}
func (*fakeModelView) TypeNames() iter.Seq[string] { return func(func(string) bool) {} }
func (*fakeModelView) TypeByName(string) (catalog.NominalType, bool) {
	return catalog.NominalType{}, false
}
func (*fakeModelView) TableID(string) (catalog.ObjectID, bool) { return 0, false }
func (*fakeModelView) TableByID(catalog.ObjectID) (catalog.Table, bool) {
	return catalog.Table{}, false
}
func (*fakeModelView) LatestTable(string) (catalog.Table, bool) { return catalog.Table{}, false }
func (*fakeModelView) NamedTableIDs() iter.Seq[catalog.ObjectID] {
	return func(func(catalog.ObjectID) bool) {}
}
func (*fakeModelView) TableIDs() iter.Seq[catalog.ObjectID] {
	return func(func(catalog.ObjectID) bool) {}
}
func (*fakeModelView) NamedTables(catalog.ObjectID) []string { return nil }
func (*fakeModelView) IDsNamed(string) []catalog.ObjectID    { return nil }
func (*fakeModelView) Linked([]string) []string              { return nil }
func (m *fakeModelView) Version(name string, _ logentry.LSN) (checkcore.TableVersionView, bool) {
	rs, ok := m.rows[name]
	if !ok {
		return checkcore.TableVersionView{}, false
	}
	return checkcore.NewTableVersionView(1, &catalog.Table{ID: 1}, nil, rs), true
}
func (*fakeModelView) VersionOf(catalog.ObjectID, logentry.LSN) (checkcore.TableVersionView, bool) {
	return checkcore.TableVersionView{}, false
}
func (*fakeModelView) VersionLSNs(string) iter.Seq[logentry.LSN] {
	return func(func(logentry.LSN) bool) {}
}
func (*fakeModelView) TenantColumn(string) (string, uint64, bool) { return "", 0, false }
func (*fakeModelView) Renames() []sqlmodel.Rename                 { return nil }
func (*fakeModelView) FwdChunk(string) ([]byte, bool)             { return nil, false }
func (*fakeModelView) Rows(catalog.ObjectID) iter.Seq2[string, uint64] {
	return func(func(string, uint64) bool) {}
}
func (*fakeModelView) RowIDOf(catalog.ObjectID, string) (uint64, bool) { return 0, false }
func (*fakeModelView) HasRow(catalog.ObjectID, string) bool            { return false }
func (*fakeModelView) Changes([]checkcore.Observation, logentry.LSN, logentry.LSN) []logentry.LSN {
	return nil
}
func (*fakeModelView) MatchesWithSource([]checkcore.Observation, func(string) checkcore.Source, logentry.LSN, map[string]checkcore.PageBoundary) (bool, error) {
	return false, nil
}
func (*fakeModelView) Source(logentry.LSN, string) checkcore.Source { return nil }
