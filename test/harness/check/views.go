package check

import (
	"iter"
	"maps"
	"slices"
	"sort"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

var (
	_ checkcore.ModelView       = txModelView{}
	_ checkcore.EventSchemaView = eventSchemaView{}
	_ checkcore.StreamView      = (*streamcheck.Checker)(nil)
	_ checkcore.FenceView       = (*fencecheck.Checker)(nil)
	_ checkcore.ConsumerView    = (*consumercheck.Checker)(nil)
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
	return e.c.streams.StreamTable(name)
}

func (e eventSchemaView) StreamID(name string) (logentry.StreamID, bool) {
	return e.c.streams.StreamID(name)
}

func (e eventSchemaView) StreamIDsOf(name string) iter.Seq[logentry.StreamID] {
	return e.c.streams.StreamIDsOf(name)
}

func (e eventSchemaView) StreamName(id logentry.StreamID) (string, bool) {
	return e.c.streams.StreamName(id)
}

func (e eventSchemaView) QueueDef(id catalog.ObjectID) (catalog.Queue, bool) {
	return e.c.consumers.QueueDef(id)
}

func (e eventSchemaView) ConsumerDef(id ids.ObjectID) (catalog.Consumer, bool) {
	return e.c.consumers.ConsumerDef(id)
}

func (e eventSchemaView) ScheduleDef(id catalog.ObjectID) (catalog.Schedule, bool) {
	return e.c.schedules.ScheduleDef(id)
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
