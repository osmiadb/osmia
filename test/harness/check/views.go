package check

import (
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

var (
	_ checkcore.ModelView       = txModelView{}
	_ checkcore.EventSchemaView = eventSchemaView{}
	_ checkcore.StreamView      = (*streamChecker)(nil)
	_ checkcore.FenceView       = (*fenceChecker)(nil)
	_ checkcore.ConsumerView    = (*consumerChecker)(nil)
)

type tableVersionView struct {
	v *tableVersion
}

func (w tableVersionView) LSN() logentry.LSN { return w.v.lsn }

func (w tableVersionView) Table() (*catalog.Table, bool) {
	if w.v == nil || w.v.table == nil {
		return nil, false
	}
	return w.v.table, true
}

func (w tableVersionView) Keyed(tn string) []sqlmodel.Row { return w.v.keyed(tn) }
func (w tableVersionView) Rows() [][]history.Value        { return w.v.rows }

type txModelView struct {
	m *txModel
}

func (v txModelView) Catalog() *sqlmodel.Catalog { return v.m.catalog() }

func (v txModelView) CatalogAt(lsn logentry.LSN) (*sqlmodel.Catalog, error) {
	return v.m.catalogAt(lsn)
}

func (v txModelView) TypeNames() []string {
	return slices.Collect(maps.Keys(v.m.typeNames))
}

func (v txModelView) TableID(name string) (catalog.ObjectID, bool) {
	id, ok := v.m.names[name]
	return id, ok && id != 0
}

func (v txModelView) TableByID(id catalog.ObjectID) (*catalog.Table, bool) {
	t := v.m.tables[id]
	return t, t != nil
}

func (v txModelView) LatestTable(name string) (*catalog.Table, bool) {
	if id, ok := v.m.names[name]; ok {
		if t := v.m.tables[id]; t != nil {
			return t, true
		}
	}
	vs := v.m.versions[name]
	for k := len(vs) - 1; k >= 0; k-- {
		if vs[k].table != nil {
			return vs[k].table, true
		}
	}
	return nil, false
}

func (v txModelView) TableIDs() []catalog.ObjectID {
	return slices.Collect(maps.Keys(v.m.rows))
}

func (v txModelView) NamedTables(id catalog.ObjectID) []string {
	var out []string
	for name, tid := range v.m.names {
		if tid == id {
			out = append(out, name)
		}
	}
	return out
}

func (v txModelView) IDsNamed(name string) []catalog.ObjectID {
	return slices.Collect(maps.Keys(v.m.ids[name]))
}

func (v txModelView) Linked(names []string) []string {
	return v.m.linked(names)
}

func (v txModelView) Version(name string, lsn logentry.LSN) (checkcore.TableVersionView, bool) {
	tv := v.m.version(name, lsn)
	if tv.lsn == 0 && tv.table == nil {
		return nil, false
	}
	return tableVersionView{v: tv}, true
}

func (v txModelView) VersionOf(id catalog.ObjectID, lsn logentry.LSN) (checkcore.TableVersionView, bool) {
	for name := range v.m.named[id] {
		if tv := v.m.version(name, lsn); tv.table != nil && tv.table.ID == id {
			return tableVersionView{v: tv}, true
		}
	}
	return nil, false
}

func (v txModelView) VersionLSNs(name string) []logentry.LSN {
	vs := v.m.versions[name]
	if len(vs) == 0 {
		return nil
	}
	out := make([]logentry.LSN, len(vs))
	for i, tv := range vs {
		out[i] = tv.lsn
	}
	return out
}

func (v txModelView) TenantColumn(name string) (col string, typeID uint64, ok bool) {
	return v.m.tenantColumn(name)
}

func (v txModelView) Renames() []sqlmodel.Rename { return v.m.renames }

func (v txModelView) FwdChunk(key string) ([]byte, bool) {
	b, ok := v.m.fwdChunks[key]
	return b, ok
}

func (v txModelView) RowKeys(id catalog.ObjectID) []string {
	return slices.Collect(maps.Keys(v.m.rows[id]))
}

func (v txModelView) RowIDOf(id catalog.ObjectID, rawKey string) (uint64, bool) {
	sr, ok := v.m.rows[id][rawKey]
	if !ok {
		return 0, false
	}
	return sr.rowID, true
}

func (v txModelView) HasRow(id catalog.ObjectID, rawKey string) bool {
	_, ok := v.m.rows[id][rawKey]
	return ok
}

func (v txModelView) Changes(obs []checkcore.Observation, lower, upper logentry.LSN) []logentry.LSN {
	return v.m.changes(obs, lower, upper)
}

func (v txModelView) MatchesWithSource(obs []checkcore.Observation, srcOf func(tn string) checkcore.Source, wholeLSN logentry.LSN, tokenBounds map[string]checkcore.PageBoundary) (bool, error) {
	return v.m.matchesWithSource(obs, srcOf, wholeLSN, tokenBounds)
}

func (v txModelView) Source(lsn logentry.LSN, tn string) checkcore.Source {
	return v.m.source(lsn, tn)
}

type eventSchemaView struct {
	c *TxChecker
}

func (e eventSchemaView) EventsCatalog(tables *sqlmodel.Catalog, at logentry.LSN) (*sqlmodel.Catalog, error) {
	return e.c.eventsCatalog(tables, at)
}

func (e eventSchemaView) StreamTable(name string) (*catalog.Table, bool) {
	if e.c.streams == nil {
		return nil, false
	}
	t := e.c.streams.tables[name]
	return t, t != nil
}

func (e eventSchemaView) StreamID(name string) (logentry.StreamID, bool) {
	if e.c.streams == nil {
		return 0, false
	}
	id, ok := e.c.streams.ids[name]
	return id, ok
}

func (e eventSchemaView) StreamName(id logentry.StreamID) (string, bool) {
	if e.c.streams == nil {
		return "", false
	}
	name, ok := e.c.streams.names[id]
	return name, ok
}

func (e eventSchemaView) QueueDef(id catalog.ObjectID) (*catalog.Queue, bool) {
	if e.c.consumers == nil {
		return nil, false
	}
	q := e.c.consumers.queues[ids.ObjectID(id)]
	return q, q != nil
}

func (e eventSchemaView) ConsumerDef(id ids.ObjectID) (*catalog.Consumer, bool) {
	if e.c.consumers == nil {
		return nil, false
	}
	d := e.c.consumers.defs[id]
	return d, d != nil
}

func (e eventSchemaView) ScheduleDef(id catalog.ObjectID) (*catalog.Schedule, bool) {
	if e.c.schedules == nil {
		return nil, false
	}
	d := e.c.schedules.defs[id]
	return d, d != nil
}

func (e eventSchemaView) EventDefAt(id catalog.ObjectID, at logentry.LSN) (sqlmodel.EventDef, bool) {
	if e.c.model == nil || e.c.model.events == nil {
		return sqlmodel.EventDef{}, false
	}
	v, ok := e.c.model.events.hist.VersionAt(id, at)
	if !ok {
		return sqlmodel.EventDef{}, false
	}
	return v.Def, true
}

func streamEventView(ce *committedEvent) checkcore.StreamEventView {
	var tn opt.Val[string]
	if ce.event.HasTenant {
		tn = opt.Some(ce.event.Tenant)
	}
	var removed, held, sched opt.Val[logentry.LSN]
	if ce.removedAt != 0 {
		removed = opt.Some(ce.removedAt)
	}
	if ce.heldAt != 0 {
		held = opt.Some(ce.heldAt)
	}
	if ce.schedAt != 0 {
		sched = opt.Some(ce.schedAt)
	}
	return checkcore.StreamEventView{
		ID:        ce.event.EventID,
		Stream:    ce.stream,
		LSN:       ce.lsn,
		Seq:       ce.event.Seq,
		EmittedAt: ce.event.EmittedAt,
		VisibleAt: ce.event.VisibleAt,
		Tenant:    tn,
		RemovedAt: removed,
		HeldAt:    held,
		SchedAt:   sched,
		HasTick:   ce.event.HasTick,
		Trigger:   ce.event.Trigger,
	}
}

func (s *streamChecker) EventByID(id [16]byte) (checkcore.StreamEventView, bool) {
	if s == nil {
		return checkcore.StreamEventView{}, false
	}
	ce := s.byID[id]
	if ce == nil {
		return checkcore.StreamEventView{}, false
	}
	return streamEventView(ce), true
}

func (s *streamChecker) EventIDs() [][16]byte {
	if s == nil {
		return nil
	}
	return slices.Collect(maps.Keys(s.byID))
}

func (s *streamChecker) AppendedAt(lsn logentry.LSN) []checkcore.StreamEventView {
	if s == nil {
		return nil
	}
	evs := s.appended[lsn]
	if len(evs) == 0 {
		return nil
	}
	out := make([]checkcore.StreamEventView, len(evs))
	for i, ce := range evs {
		out[i] = streamEventView(ce)
	}
	return out
}

func (s *streamChecker) ScheduledOn(shard ids.ShardID) []checkcore.StreamEventView {
	if s == nil {
		return nil
	}
	m := s.sched[shard]
	if len(m) == 0 {
		return nil
	}
	out := make([]checkcore.StreamEventView, 0, len(m))
	for _, ce := range m {
		out = append(out, streamEventView(ce))
	}
	return out
}

func (s *streamChecker) HeldBytes(stream logentry.StreamID, shard ids.ShardID, tenant opt.Val[string]) (uint64, bool) {
	if s == nil {
		return 0, false
	}
	hs := heldScope{shard: shard, stream: stream}
	if tn, ok := tenant.Get(); ok {
		hs.tenant, hs.hasTenant, hs.id = true, true, tn
	}
	n, ok := s.bytes[hs]
	return n, ok
}

func (f *fenceChecker) FenceAt(ref string, lsn logentry.LSN) (keyspace.TenantFence, bool) {
	if f == nil {
		return keyspace.TenantFence{}, false
	}
	tf := f.fenceOf(ref, lsn)
	if tf == nil {
		return keyspace.TenantFence{}, false
	}
	return *tf, true
}

func (f *fenceChecker) CurrentFence(ref string) (keyspace.TenantFence, bool) {
	tf := f.current(ref)
	if tf == nil {
		return keyspace.TenantFence{}, false
	}
	return *tf, true
}

func (f *fenceChecker) IsSetting(ref string) bool {
	return f != nil && f.setting[ref]
}

func (f *fenceChecker) HasAnySetting() bool {
	return f != nil && len(f.setting) > 0
}

func (c *consumerChecker) ConsumerName(id ids.ObjectID) (string, bool) {
	if c == nil {
		return "", false
	}
	name, ok := c.names[id]
	return name, ok
}

func (c *consumerChecker) ConsumerDef(id ids.ObjectID) (*catalog.Consumer, bool) {
	if c == nil {
		return nil, false
	}
	d := c.defs[id]
	return d, d != nil
}

func (c *consumerChecker) QueueDef(id ids.ObjectID) (*catalog.Queue, bool) {
	if c == nil {
		return nil, false
	}
	q := c.queues[id]
	return q, q != nil
}

func (c *consumerChecker) HasOneTenant(name string) bool {
	return c != nil && c.oneTenant[name]
}

func (c *consumerChecker) AckedAt(consumer ids.ObjectID, id [16]byte) (logentry.LSN, bool) {
	if c == nil {
		return 0, false
	}
	lsn, ok := c.acked[cevent{consumer: consumer, id: id}]
	return lsn, ok
}

func (c *consumerChecker) DeadAt(consumer ids.ObjectID, id [16]byte) (logentry.LSN, bool) {
	if c == nil {
		return 0, false
	}
	lsn, ok := c.dead[cevent{consumer: consumer, id: id}]
	return lsn, ok
}

func (c *TxChecker) historyIndex() *checkcore.HistoryIndex {
	return &checkcore.HistoryIndex{
		Ops:           c.ops,
		Statements:    c.statements,
		Refused:       c.refused,
		Committed:     c.committed,
		CommitOp:      c.commitOp,
		MultiAssigned: c.multiAssigned,
		SkipSerial:    c.skipSerial,
		SendsOf:       c.sendsOf,
		LSNs:          c.lsns,
		LeaderTime:    c.leaderTime,
		MultiShard:    c.multiShard,
		ShardOf:       c.shardOf,
		BoundSteps:    c.boundSteps,
	}
}

func (c *TxChecker) idempotencyIndex() *checkcore.IdempotencyIndex {
	return &checkcore.IdempotencyIndex{
		Group:    c.group,
		Groups:   c.groups,
		Marker:   c.marker,
		ByMarker: c.byMarker,
	}
}

func (c *TxChecker) purgeIndex() *checkcore.PurgeIndex {
	return checkcore.NewPurgeIndex(c.historyIndex())
}

func (c *TxChecker) modelView() checkcore.ModelView {
	return txModelView{m: c.model}
}

func (c *TxChecker) withFindings(fn func(f *checkcore.Findings)) {
	f := checkcore.NewFindings(c.violations, c.scenes)
	fn(f)
	c.violations, c.scenes = f.Violations(), f.Scenes()
}
