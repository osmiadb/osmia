package check

import (
	"iter"
	"maps"
	"slices"
	"sort"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

var (
	_ checkcore.ModelView       = txModelView{}
	_ checkcore.EventSchemaView = eventSchemaView{}
	_ checkcore.StreamView      = (*streamChecker)(nil)
	_ checkcore.FenceView       = (*fenceChecker)(nil)
	_ checkcore.ConsumerView    = (*consumerChecker)(nil)
)

func makeTableVersionView(tv *tableVersion) checkcore.TableVersionView {
	return checkcore.NewTableVersionView(tv.lsn, tv.table, tv.keyed, tv.rows)
}

type txModelView struct {
	m *txModel
}

func (v txModelView) CatalogClone() *sqlmodel.Catalog { return v.m.catalog().Clone() }

func (v txModelView) CatalogAt(lsn logentry.LSN) (*sqlmodel.Catalog, error) {
	return v.m.catalogAt(lsn)
}

func (v txModelView) TypeNames() iter.Seq[string] {
	return maps.Keys(v.m.typeNames)
}

func (v txModelView) TypeByName(name string) (catalog.NominalType, bool) {
	id, ok := v.m.typeNames[name]
	if !ok {
		return catalog.NominalType{}, false
	}
	nt := v.m.types[id]
	if nt == nil {
		return catalog.NominalType{}, false
	}
	return *nt.Clone(), true
}

func (v txModelView) TableID(name string) (catalog.ObjectID, bool) {
	id, ok := v.m.names[name]
	return id, ok && id != 0
}

func (v txModelView) TableByID(id catalog.ObjectID) (catalog.Table, bool) {
	t := v.m.tables[id]
	if t == nil {
		return catalog.Table{}, false
	}
	return *t.Clone(), true
}

func (v txModelView) LatestTable(name string) (catalog.Table, bool) {
	if id, ok := v.m.names[name]; ok {
		if t := v.m.tables[id]; t != nil {
			return *t.Clone(), true
		}
	}
	vs := v.m.versions[name]
	for k := len(vs) - 1; k >= 0; k-- {
		if vs[k].table != nil {
			return *vs[k].table.Clone(), true
		}
	}
	return catalog.Table{}, false
}

func (v txModelView) NamedTableIDs() iter.Seq[catalog.ObjectID] {
	return maps.Values(v.m.names)
}

func (v txModelView) TableIDs() iter.Seq[catalog.ObjectID] {
	return maps.Keys(v.m.rows)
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
	vs := v.m.versions[name]
	k := sort.Search(len(vs), func(k int) bool { return vs[k].lsn > lsn })
	if k == 0 {
		return checkcore.TableVersionView{}, false
	}
	return makeTableVersionView(vs[k-1]), true
}

func (v txModelView) VersionOf(id catalog.ObjectID, lsn logentry.LSN) (checkcore.TableVersionView, bool) {
	for name := range v.m.named[id] {
		vs := v.m.versions[name]
		k := sort.Search(len(vs), func(k int) bool { return vs[k].lsn > lsn })
		if k > 0 && vs[k-1].table != nil && vs[k-1].table.ID == id {
			return makeTableVersionView(vs[k-1]), true
		}
	}
	return checkcore.TableVersionView{}, false
}

func (v txModelView) VersionLSNs(name string) iter.Seq[logentry.LSN] {
	return func(yield func(logentry.LSN) bool) {
		for _, tv := range v.m.versions[name] {
			if !yield(tv.lsn) {
				return
			}
		}
	}
}

func (v txModelView) TenantColumn(name string) (col string, typeID uint64, ok bool) {
	return v.m.tenantColumn(name)
}

func (v txModelView) Renames() []sqlmodel.Rename { return v.m.renames }

func (v txModelView) FwdChunk(key string) ([]byte, bool) {
	b, ok := v.m.fwdChunks[key]
	return b, ok
}

func (v txModelView) Rows(id catalog.ObjectID) iter.Seq2[string, uint64] {
	return func(yield func(string, uint64) bool) {
		for rawKey, sr := range v.m.rows[id] {
			if !yield(rawKey, sr.rowID) {
				return
			}
		}
	}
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

func (e eventSchemaView) StreamTable(name string) (catalog.Table, bool) {
	if e.c.streams == nil {
		return catalog.Table{}, false
	}
	t := e.c.streams.tables[name]
	if t == nil {
		return catalog.Table{}, false
	}
	return *t.Clone(), true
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

func (e eventSchemaView) QueueDef(id catalog.ObjectID) (catalog.Queue, bool) {
	if e.c.consumers == nil {
		return catalog.Queue{}, false
	}
	q := e.c.consumers.queues[ids.ObjectID(id)]
	if q == nil {
		return catalog.Queue{}, false
	}
	return *q.Clone(), true
}

func (e eventSchemaView) ConsumerDef(id ids.ObjectID) (catalog.Consumer, bool) {
	if e.c.consumers == nil {
		return catalog.Consumer{}, false
	}
	d := e.c.consumers.defs[id]
	if d == nil {
		return catalog.Consumer{}, false
	}
	return *d.Clone(), true
}

func (e eventSchemaView) ScheduleDef(id catalog.ObjectID) (catalog.Schedule, bool) {
	if e.c.schedules == nil {
		return catalog.Schedule{}, false
	}
	d := e.c.schedules.defs[id]
	if d == nil {
		return catalog.Schedule{}, false
	}
	return *d.Clone(), true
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
	var tick opt.Val[logentry.TickTrigger]
	if ce.event.HasTick {
		tick = opt.Some(ce.event.Trigger)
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
		Tick:      tick,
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

func (s *streamChecker) HeldBytes(stream logentry.StreamID, shard ids.ShardID, scope checkcore.HeldScope) (uint64, bool) {
	if s == nil {
		return 0, false
	}
	hs := heldScope{shard: shard, stream: stream}
	switch sc := scope.(type) {
	case checkcore.AllHeld:
	case checkcore.NoTenantHeld:
		hs.tenant = true
	case checkcore.TenantHeld:
		hs.tenant, hs.hasTenant, hs.id = true, true, sc.Tenant
	default:
		return 0, false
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

func (c *consumerChecker) ConsumerDef(id ids.ObjectID) (catalog.Consumer, bool) {
	if c == nil {
		return catalog.Consumer{}, false
	}
	d := c.defs[id]
	if d == nil {
		return catalog.Consumer{}, false
	}
	return *d.Clone(), true
}

func (c *consumerChecker) QueueDef(id catalog.ObjectID) (catalog.Queue, bool) {
	if c == nil {
		return catalog.Queue{}, false
	}
	q := c.queues[ids.ObjectID(id)]
	if q == nil {
		return catalog.Queue{}, false
	}
	return *q.Clone(), true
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
	c.hist = checkcore.HistoryIndex{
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
	return &c.hist
}

func (c *TxChecker) purgeIndex() *checkcore.PurgeIndex {
	if c.purgesIdx == nil {
		c.purgesIdx = checkcore.NewPurgeIndex(c.historyIndex())
	}
	return c.purgesIdx
}

func (c *TxChecker) modelView() checkcore.ModelView {
	return txModelView{m: c.model}
}

func (c *TxChecker) sharedEnv() sharedcheck.Env {
	return sharedcheck.Env{
		History:     c.historyIndex(),
		Idempotency: &c.idem,
		Model:       c.modelView(),
		TokenBounds: c.tokenBounds,
	}
}
