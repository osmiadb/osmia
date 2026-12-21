package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type instrumentedShard struct {
	id          string
	log         *recordingLog
	machine     *statemachine.Machine
	run         *journaltest.Run
	adj         *adjudicator.Adjudicator
	proc        *Processor
	clock       clock.Clock
	viewsOpened atomic.Int64
	getsCalled  atomic.Int64
	scansCalled atomic.Int64
	keysScanned atomic.Int64
	inFlight    atomic.Int64
	inFlightMax atomic.Int64
	stopped     atomic.Bool
}

func (s *instrumentedShard) ID() ids.ShardID               { return ids.ShardID(s.id) }
func (s *instrumentedShard) Storage() Storage              { return instrumentedStorage{s: s} }
func (s *instrumentedShard) Journal() Journal              { return s.log }
func (s *instrumentedShard) LeaderTime() time.Time         { return s.clock.Now() }
func (s *instrumentedShard) Processor() (*Processor, bool) { return nil, false }

func (s *instrumentedShard) BeginInFlight() (func(), error) {
	if s.stopped.Load() {
		return nil, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	limit := s.inFlightMax.Load()
	for {
		cur := s.inFlight.Load()
		if limit > 0 && cur >= limit {
			return nil, dberr.New(reasons.ServerBusy, "the shard is busy",
				dberr.Field(reasons.MetadataLimit, "transactions_in_progress"))
		}
		if s.inFlight.CompareAndSwap(cur, cur+1) {
			return func() { s.inFlight.Add(-1) }, nil
		}
	}
}

func (s *instrumentedShard) resetCounters() {
	s.viewsOpened.Store(0)
	s.getsCalled.Store(0)
	s.scansCalled.Store(0)
	s.keysScanned.Store(0)
}

type instrumentedStorage struct {
	s *instrumentedShard
}

func (st instrumentedStorage) View() (View, error) {
	if st.s.stopped.Load() {
		return nil, snapshots.StateStopped()
	}
	v, err := st.s.machine.Views().View()
	if err != nil {
		return nil, err
	}
	st.s.viewsOpened.Add(1)
	return &instrumentedView{View: v, s: st.s}, nil
}

func (st instrumentedStorage) Wait(lsn logentry.LSN) <-chan struct{} {
	return st.s.machine.Views().Wait(lsn)
}

func (st instrumentedStorage) Applied() (logentry.LSN, error) {
	if st.s.stopped.Load() {
		return 0, snapshots.StateStopped()
	}
	return st.s.machine.Views().Applied()
}

type instrumentedView struct {
	View
	s *instrumentedShard
}

func (v *instrumentedView) Get(key []byte) ([]byte, bool, error) {
	v.s.getsCalled.Add(1)
	return v.View.Get(key)
}

func (v *instrumentedView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	v.s.scansCalled.Add(1)
	return v.View.Scan(lower, upper, func(key, value []byte) error {
		v.s.keysScanned.Add(1)
		return fn(key, value)
	})
}

func (v *instrumentedView) Cursor() (cursor.RangeCursor, error) {
	c, err := v.View.Cursor()
	if err != nil {
		return nil, err
	}
	return &instrumentedCursor{c: c, s: v.s}, nil
}

type instrumentedCursor struct {
	c cursor.RangeCursor
	s *instrumentedShard
}

func (c *instrumentedCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	c.s.scansCalled.Add(1)
	return c.c.Scan(lower, upper, func(key, value []byte) error {
		c.s.keysScanned.Add(1)
		return fn(key, value)
	})
}

func (c *instrumentedCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	c.s.scansCalled.Add(1)
	return c.c.ScanReverse(lower, upper, func(key, value []byte) error {
		c.s.keysScanned.Add(1)
		return fn(key, value)
	})
}

func (c *instrumentedCursor) Close() error { return c.c.Close() }

type catchUpCall struct {
	minVersion logentry.LSN
	shardIDs   []ids.ShardID
}

type multiRouter struct {
	meta         *instrumentedShard
	global       *instrumentedShard
	dataShards   []*instrumentedShard
	byID         map[ids.ShardID]*instrumentedShard
	placement    shardmap.Map
	catchUpErr   error
	catchUpCalls []catchUpCall
	onCatchUp    func(ctx context.Context) error
	// drops holds what each DropOutbox discarded, and dropped the counts
	// that it returns, or dropErr its error.
	drops   []OutboxDrop
	dropped []ShardDiscardCount
	dropErr error
}

func (r *multiRouter) Meta() Shard   { return r.meta }
func (r *multiRouter) Global() Shard { return r.global }

func (r *multiRouter) DataShards() []Shard {
	out := make([]Shard, len(r.dataShards))
	for i, s := range r.dataShards {
		out[i] = s
	}
	return out
}

func (r *multiRouter) ShardForTenant(typeID ids.TenantTypeID, tenantID string) (Shard, error) {
	id := r.placement.ShardForTenant(typeID, tenantID)
	sh, ok := r.byID[id]
	if !ok {
		return nil, fmt.Errorf("unknown shard %q for tenant %q", id, tenantID)
	}
	return sh, nil
}

func (r *multiRouter) MetaCatalogVersion(ctx context.Context) (logentry.LSN, error) {
	if r.meta.stopped.Load() {
		return 0, dberr.New(reasons.LeaderUnavailable, "the meta leader is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	lsn := r.meta.log.CommittedLSN()
	<-r.meta.machine.Views().Wait(lsn)
	v, err := r.meta.machine.Views().View()
	if err != nil {
		return 0, snapshots.StateStopped()
	}
	defer func() { _ = v.Close() }()
	return v.CatalogVersion(), nil
}

func (r *multiRouter) CatchUpCatalog(ctx context.Context, minVersion logentry.LSN, shardIDs ...ids.ShardID) error {
	r.catchUpCalls = append(r.catchUpCalls, catchUpCall{minVersion: minVersion, shardIDs: slices.Clone(shardIDs)})
	if r.onCatchUp != nil {
		if err := r.onCatchUp(ctx); err != nil {
			return err
		}
	}
	if r.catchUpErr != nil {
		return r.catchUpErr
	}
	committed, err := r.MetaCatalogVersion(ctx)
	if err != nil {
		return err
	}
	if minVersion > committed {
		return multiview.FutureCatalogVersionError(minVersion, committed)
	}
	return nil
}

func (r *multiRouter) DropOutbox(_ context.Context, d OutboxDrop) ([]ShardDiscardCount, error) {
	r.drops = append(r.drops, d)
	if r.dropErr != nil {
		return nil, r.dropErr
	}
	return r.dropped, nil
}

type multiEnv struct {
	t        testing.TB
	clock    *fixedClock
	metrics  *recordedMetrics
	catalogs *catalog.Versions
	router   *multiRouter
	query    *Processor
	ref      *Processor
	refEnv   *env
	shards   []*instrumentedShard
	// tenantType is the name of the tenant type of the tenants of
	// execTenant: tk_string, unless the test sets another.
	tenantType string
}

func openShardNode(t testing.TB, id string, clk clock.Clock, m testMetrics, catalogs *catalog.Versions) *instrumentedShard {
	t.Helper()
	machine, err := openStateMachine(vfs.NewMem(), "state_"+id, clock.Real{}, backgroundtest.New(t, clock.Real{}))
	if err != nil {
		t.Fatalf("open state machine %s: %v", id, err)
	}
	log := &recordingLog{Log: mem.New()}
	run := journaltest.Start(t.Context(), log, journaltest.WithoutSnapshots(machine))
	t.Cleanup(func() {
		if err := run.Stop(); !errors.Is(err, context.Canceled) {
			t.Errorf("stop journaltest %s: %v", id, err)
		}
		if err := machine.Close(); err != nil {
			t.Errorf("close state machine %s: %v", id, err)
		}
		if err := log.Close(); err != nil {
			t.Errorf("close log %s: %v", id, err)
		}
	})
	views := machine.Views()
	state := stateViews{views}
	highest, err := HighestObjectID(state)
	if err != nil {
		t.Fatalf("HighestObjectID %s: %v", id, err)
	}
	adj := adjudicator.Start(adjudicator.Config{
		Journal:    log,
		Closed:     journal.ErrClosed,
		Clock:      clk,
		LeaderTime: views.LeaderTime(),
		Floor:      log.CommittedLSN(),
		ObjectIDs:  uint64(highest),
		Metrics:    m,
		ReadChunk:  ReadChunk(state),
		ReadState:  stateReader(state),
	})
	proc, err := Start(t.Context(), Config{
		Storage:     state,
		Journal:     log,
		Adjudicator: &testAdjudicator{Adjudicator: adj},
		Clock:       clk,
		Metrics:     m,
		Catalogs:    catalogs,
	})
	if err != nil {
		t.Fatalf("Start %s: %v", id, err)
	}
	sh := &instrumentedShard{
		id:      id,
		log:     log,
		machine: machine,
		run:     run,
		adj:     adj,
		proc:    proc,
		clock:   clk,
	}
	sh.inFlightMax.Store(maxInProgress)
	return sh
}

func newMultiEnv(t testing.TB) *multiEnv {
	t.Helper()
	return newMultiEnvClocks(t, nil)
}

// newMultiEnvClocks returns a multiEnv whose shard with the ID id runs on
// the clock clocks[id], and on the clock of the env when clocks has none.
// Meta and the Processor of the queries run on the clock of the env.
func newMultiEnvClocks(t testing.TB, clocks map[string]clock.Clock) *multiEnv {
	t.Helper()
	clk := &fixedClock{t0}
	clockOf := func(id string) clock.Clock {
		if c, ok := clocks[id]; ok {
			return c
		}
		return clk
	}
	m := newRecordedMetrics()
	catalogs := catalog.NewVersions()

	meta := openShardNode(t, string(shardmap.MetaID), clk, nil, catalogs)
	global := openShardNode(t, string(shardmap.GlobalID), clockOf(string(shardmap.GlobalID)), nil, nil)
	dataIDs := shardmap.DefaultDataShardIDs()
	dataShards := make([]*instrumentedShard, len(dataIDs))
	byID := map[ids.ShardID]*instrumentedShard{
		ids.ShardID(string(shardmap.MetaID)):   meta,
		ids.ShardID(string(shardmap.GlobalID)): global,
	}
	allShards := []*instrumentedShard{meta, global}
	for i, id := range dataIDs {
		sh := openShardNode(t, string(id), clockOf(string(id)), nil, nil)
		dataShards[i] = sh
		byID[id] = sh
		allShards = append(allShards, sh)
	}

	router := &multiRouter{
		meta:       meta,
		global:     global,
		dataShards: dataShards,
		byID:       byID,
		placement:  shardmap.Default(),
	}

	refEnv := newEnv(t, true)
	ref, err := startOn(t.Context(), refEnv.log, refEnv.machine.Views(), clk, nil)
	if err != nil {
		t.Fatalf("start ref: %v", err)
	}

	// Build a query Processor wired to Meta + multiRouter + shared Catalogs.
	qProc, err := Start(t.Context(), Config{
		Storage:     instrumentedStorage{meta},
		Journal:     meta.log,
		Adjudicator: &testAdjudicator{Adjudicator: meta.adj},
		Clock:       clk,
		Metrics:     m,
		Router:      router,
		Catalogs:    catalogs,
		Ref:         testRef{global: func() *Processor { return global.proc }, history: adjudicator.NewCommitHistory(0)},
	})
	if err != nil {
		t.Fatalf("start multi query processor: %v", err)
	}

	return &multiEnv{
		t:        t,
		clock:    clk,
		metrics:  m,
		catalogs: catalogs,
		router:   router,
		query:    qProc,
		ref:      ref,
		refEnv:   refEnv,
		shards:   allShards,

		tenantType: "tk_string",
	}
}

func (e *multiEnv) resetCounters() {
	for _, s := range e.shards {
		s.resetCounters()
	}
}

func (e *multiEnv) ddl(steps ...Step) {
	e.t.Helper()
	if _, err := executeTx(e.query, e.t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
		e.t.Fatalf("meta ExecuteTx DDL: %v", err)
	}
	metaLSN := logentry.LSN(len(e.router.meta.log.entries))
	<-e.router.meta.machine.Views().Wait(metaLSN)
	ent, err := logentry.DecodeEntry(metaLSN, e.router.meta.log.entries[metaLSN-1])
	if err != nil {
		e.t.Fatalf("decode meta DDL entry %d: %v", metaLSN, err)
	}
	var writes []commitrequest.Range
	for _, m := range ent.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			writes = append(writes, commitrequest.Point(m.Key))
		case logentry.TableDelete:
			writes = append(writes, commitrequest.Point(m.Key))
		case logentry.TableDeleteRange:
			writes = append(writes, commitrequest.Range{Lower: m.Lower, Upper: m.Upper})
		}
	}
	for _, s := range e.shards[1:] {
		<-s.machine.Views().Wait(s.log.CommittedLSN())
		ans, err := s.adj.Commit(e.t.Context(), commitrequest.Request{
			Snapshot:           s.log.CommittedLSN(),
			Writes:             writes,
			Mutations:          ent.Mutations,
			BaseCatalogVersion: ids.CatalogVersion(s.machine.CatalogVersion()),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(metaLSN))}),
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			e.t.Fatalf("shard %s sync DDL %d = (%+v, %v)", s.id, metaLSN, ans, err)
		}
		<-s.machine.Views().Wait(ans.LSN)
		s.adj.Release(ans.Ticket)
	}
	if _, err := executeTx(e.ref, e.t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
		e.t.Fatalf("ref ExecuteTx DDL: %v", err)
	}
}

func (e *multiEnv) execShared(steps ...Step) {
	e.t.Helper()
	if _, err := executeTx(e.router.global.proc, e.t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
		e.t.Fatalf("shard_0 ExecuteTx: %v", err)
	}
	if _, err := executeTx(e.ref, e.t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
		e.t.Fatalf("ref ExecuteTx: %v", err)
	}
}

func (e *multiEnv) execTenant(tnStr string, steps ...Step) {
	e.t.Helper()
	tn, err := e.query.ResolveTenant(context.Background(), e.tenantType, tnStr, dberr.Sprintf("the tenant of the test"))
	if err != nil {
		e.t.Fatal(err)
	}
	sh, err := e.router.ShardForTenant(tn.TypeID(), tnStr)
	if err != nil {
		e.t.Fatal(err)
	}
	inst := sh.(*instrumentedShard)
	if _, err := executeTx(inst.proc, e.t.Context(), tn, steps, nil, nil); err != nil {
		e.t.Fatalf("shard %s ExecuteTx(%q): %v", inst.id, tnStr, err)
	}
	if _, err := executeTx(e.ref, e.t.Context(), tn, steps, nil, nil); err != nil {
		e.t.Fatalf("ref ExecuteTx(%q): %v", tnStr, err)
	}
}

// tenantsAcrossAllDataShards picks countPerShard distinct tenant IDs mapped to
// each of the 8 Data Shards in placement, as tenants of the tenant type typeID.
func tenantsAcrossAllDataShards(placement shardmap.Map, typeID uint64, countPerShard int) map[ids.ShardID][]string {
	got := map[ids.ShardID][]string{}
	need := shardmap.DefaultDataShards * countPerShard
	have := 0
	for i := 0; have < need; i++ {
		id := fmt.Sprintf("tn_%04d", i)
		sid := placement.ShardForTenant(ids.TenantTypeID(typeID), id)
		if len(got[sid]) < countPerShard {
			got[sid] = append(got[sid], id)
			have++
		}
	}
	return got
}

func runQueryResult(ctx context.Context, p *Processor, tn tenant.Key, sql string, params ...types.Value) (exec.Result, error) {
	res := &queryRows{Result: exec.Result{Rows: [][]types.Value{}}}
	err := p.Query(ctx, tn, sql, paramsOf(params...), res)
	return res.Result, err
}

func assertSameQuery(t *testing.T, e *multiEnv, sql string, params ...types.Value) exec.Result {
	t.Helper()
	got, err := runQueryResult(t.Context(), e.query, tenant.Key{}, sql, params...)
	if err != nil {
		t.Fatalf("multi query %q failed: %v", sql, err)
	}
	want, err := runQueryResult(t.Context(), e.ref, tenant.Key{}, sql, params...)
	if err != nil {
		t.Fatalf("ref query %q failed: %v", sql, err)
	}
	if !reflect.DeepEqual(got.Columns, want.Columns) {
		t.Fatalf("query %q columns = %+v, want %+v", sql, got.Columns, want.Columns)
	}
	if !reflect.DeepEqual(got.Rows, want.Rows) {
		t.Fatalf("query %q rows (%d) != ref rows (%d):\ngot:  %v\nwant: %v", sql, len(got.Rows), len(want.Rows), got.Rows, want.Rows)
	}
	return got
}

func TestMultiViewEquivalence(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TABLE plans (id INT64, name STRING, tier INT64, PRIMARY KEY (id)) SHARED"),
		step("CREATE TABLE plan_notes (id INT64, plan_id INT64, note STRING, PRIMARY KEY (id), LINK plan (plan_id) TO plans) SHARED"),
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE users (tn tk_string, id INT64, name STRING, plan_id INT64, mgr_id Nullable(INT64), score INT64, PRIMARY KEY (id), INDEX (score), LINK mgr (mgr_id) TO users) TENANT KEY (tn)"),
	)

	e.execShared(
		step("INSERT INTO plans (id, name, tier) VALUES (1, 'free', 0), (2, 'pro', 10), (3, 'ent', 20)"),
		step("INSERT INTO plan_notes (id, plan_id, note) VALUES (1, 2, 'popular')"),
	)

	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 2)
	allTenants := make([]string, 0, 17)
	for _, sid := range shardmap.DefaultDataShardIDs() {
		allTenants = append(allTenants, byShard[sid]...)
	}
	// Pin one tenant explicitly to shard_3 to verify pinned ShardMap routing.
	pinnedTenant := "pinned_vip"
	e.router.placement.Pins = map[shardmap.Tenant]ids.ShardID{{TypeID: ids.TenantTypeID(tkStringID(t, e.query)), ID: pinnedTenant}: "shard_3"}
	allTenants = append(allTenants, pinnedTenant)

	for i, tn := range allTenants {
		id1 := int64((i+1)*10 + 1)
		id2 := int64((i+1)*10 + 2)
		id3 := int64((i+1)*10 + 3)
		planID := int64((i % 3) + 1)
		e.execTenant(tn,
			step(fmt.Sprintf("INSERT INTO users (id, name, plan_id, mgr_id, score) VALUES (%d, 'u_%d_1', %d, NULL, %d), (%d, 'u_%d_2', %d, %d, %d), (%d, 'u_%d_3', %d, %d, %d)",
				id1, i, planID, (i%5)+1,
				id2, i, ((i+1)%3)+1, id1, (i%5)+2,
				id3, i, ((i+2)%3)+1, id2, (i%5)+3)),
		)
	}
	targetTn := byShard["shard_2"][0]
	targetID := int64(33) // id3 of shard_2[0] (i=2 -> (2+1)*10+3 = 33), mgr->32->31

	// 1. Shared-only query opens shard_0 only (zero Data Shard views opened).
	e.resetCounters()
	assertSameQuery(t, e, "SELECT id, name, tier FROM plans ORDER BY id")
	if e.router.global.viewsOpened.Load() != 1 {
		t.Errorf("shared-only query opened %d views on shard_0, want 1", e.router.global.viewsOpened.Load())
	}
	for _, sh := range e.router.dataShards {
		if got := sh.viewsOpened.Load(); got != 0 {
			t.Errorf("shared-only query opened %d views on %s, want 0", got, sh.id)
		}
	}

	// 2. TENANT KEY-only query opens Data Shards only (zero shard_0 views opened).
	e.resetCounters()
	assertSameQuery(t, e, "CROSS TENANT SELECT tn, id, name, score FROM users")
	if got := e.router.global.viewsOpened.Load(); got != 0 {
		t.Errorf("TENANT KEY-only query opened %d views on shard_0, want 0", got)
	}
	for _, sh := range e.router.dataShards {
		if got := sh.viewsOpened.Load(); got != 1 {
			t.Errorf("TENANT KEY-only query opened %d views on %s, want 1", got, sh.id)
		}
	}

	// 3. Joins (shared + TENANT KEY in both orders + self-join), GROUP BY, HAVING,
	// DISTINCT, ORDER BY + LIMIT, WITH, UNION ALL, IN (<query>), ARRAY(<query>).
	queries := []string{
		"CROSS TENANT SELECT u.tn, u.id, (SELECT p.name FROM plans AS p WHERE p.id = u.plan_id) AS plan_name, (SELECT p.tier FROM plans AS p WHERE p.id = u.plan_id) AS tier FROM users AS u ORDER BY u.tn, u.id",
		"CROSS TENANT SELECT u.plan_id, COUNT(*) FROM users AS u GROUP BY u.plan_id ORDER BY u.plan_id",
		"CROSS TENANT SELECT u.tn, u.id FROM users AS u WHERE EXISTS (SELECT 1 FROM plans AS p WHERE p.id = u.plan_id AND p.tier >= 10) ORDER BY u.tn, u.id",
		"SELECT pn.id, pn.plan.name, pn.note FROM plan_notes AS pn ORDER BY pn.id",
		"CROSS TENANT SELECT score, COUNT(*), SUM(id) FROM users GROUP BY score HAVING COUNT(*) > 1 ORDER BY score",
		"CROSS TENANT SELECT DISTINCT score FROM users ORDER BY score DESC",
		"CROSS TENANT SELECT tn, id, score FROM users ORDER BY score DESC, id ASC LIMIT 5",
		"CROSS TENANT SELECT u.id, u.mgr.name, u.mgr.mgr.name FROM users AS u ORDER BY u.tn, u.id",
		"CROSS TENANT SELECT id FROM users WHERE plan_id IN (SELECT id FROM plans WHERE tier >= 10) ORDER BY tn, id",
		"CROSS TENANT SELECT id FROM users WHERE score IN (SELECT score FROM users WHERE id = 33) ORDER BY tn, id",
		"CROSS TENANT SELECT u.id, ARRAY(SELECT m.id FROM users AS m WHERE m.tn = u.tn AND m.mgr_id = u.id ORDER BY m.id) FROM users AS u ORDER BY u.tn, u.id",
		"CROSS TENANT WITH high AS (SELECT id, score FROM users WHERE score >= 4) SELECT id, score FROM high ORDER BY id",
		"CROSS TENANT SELECT id, name FROM plans UNION ALL SELECT id, name FROM users ORDER BY id, name",
		"SELECT schema_name, built_in FROM system.schemas ORDER BY schema_name",
		"SELECT schema_name, object_name, column_name FROM system.columns ORDER BY schema_name, object_name, ordinal_position",
		"SELECT schema_name, object_name, column_name FROM system.indexes ORDER BY schema_name, object_name, column_name",
		"SELECT schema_name, object_name, constraint_name FROM system.constraints ORDER BY schema_name, object_name, constraint_name",
		"SELECT schema_name, table_name, scope, tenant_type, tenant_key_column FROM system.tables ORDER BY schema_name, table_name",
		"SELECT schema_name, table_name, scope, row_count, size_bytes FROM system.table_stats ORDER BY schema_name, table_name",
		"CROSS TENANT SELECT schema_name, table_name, tenant_type, tenant, row_count, size_bytes FROM system.table_tenants ORDER BY schema_name, table_name, tenant",
	}
	for _, sql := range queries {
		assertSameQuery(t, e, sql)
	}

	// 4. O(1) REF path routing: following mgr.mgr on a single row belonging to
	// targetTn (shard_2) performs the REF hops on ONLY shard_2, with zero extra
	// REF hop scans on sibling Data Shards. The scan reads the fence of
	// targetTn alone, on its shard.
	e.resetCounters()
	gotPath := assertSameQuery(t, e, "CROSS TENANT SELECT u.id, u.mgr.name, u.mgr.mgr.name FROM users AS u WHERE u.id = $p1 AND u.tn = $p2", i64(targetID), types.StringValue(targetTn))
	if len(gotPath.Rows) != 1 || gotPath.Rows[0][1].AsString() != "u_2_2" || gotPath.Rows[0][2].AsString() != "u_2_1" {
		t.Fatalf("REF path result = %v, want [[33, 'u_2_2', 'u_2_1']]", gotPath.Rows)
	}
	if got := e.router.byID["shard_2"].getsCalled.Load(); got != 1 {
		t.Errorf("shard_2 getsCalled = %d, want 1 (1 point lookup of the fence of targetTn)", got)
	}
	if got := e.router.byID["shard_2"].scansCalled.Load(); got != 3 {
		t.Errorf("shard_2 scansCalled = %d, want 3 (1 table scan + 2 O(1) REF hops)", got)
	}
	for _, sid := range []string{"shard_1", "shard_3", "shard_4", "shard_5", "shard_6", "shard_7", "shard_8"} {
		if got := e.router.byID[ids.ShardID(sid)].getsCalled.Load(); got != 0 {
			t.Errorf("%s getsCalled = %d, want 0: u.tn = $p2 reads the fence of targetTn alone", sid, got)
		}
		if got := e.router.byID[ids.ShardID(sid)].scansCalled.Load(); got != 0 {
			t.Errorf("%s scansCalled = %d, want 0: u.tn = $p2 reads the rows of targetTn alone, and the REF hops read its shard", sid, got)
		}
	}

	// 5. Single-tenant Query routes in O(1) to ONLY ShardForTenant(pinnedTenant).
	e.resetCounters()
	ptn, _ := tkString(e.query, pinnedTenant)
	gotPinned, err := runQueryResult(t.Context(), e.query, ptn, "SELECT id, name FROM users ORDER BY id")
	if err != nil {
		t.Fatalf("single-tenant Query(%q): %v", pinnedTenant, err)
	}
	wantPinned, err := runQueryResult(t.Context(), e.ref, ptn, "SELECT id, name FROM users ORDER BY id")
	if err != nil {
		t.Fatalf("ref single-tenant Query(%q): %v", pinnedTenant, err)
	}
	if !reflect.DeepEqual(gotPinned.Rows, wantPinned.Rows) || len(gotPinned.Rows) != 3 {
		t.Fatalf("pinned single-tenant rows = %v, want %v", gotPinned.Rows, wantPinned.Rows)
	}
	if got := e.router.byID["shard_3"].viewsOpened.Load(); got != 1 {
		t.Errorf("pinned query opened %d views on shard_3, want 1", got)
	}
	for _, sh := range e.router.dataShards {
		if sh.id != "shard_3" && sh.viewsOpened.Load() != 0 {
			t.Errorf("pinned query opened %d views on non-owning shard %s, want 0", sh.viewsOpened.Load(), sh.id)
		}
	}

	// 6. system.cluster and system.shards remain UNIMPLEMENTED.
	for _, view := range []string{"system.cluster", "system.shards"} {
		_, err := runQueryResult(t.Context(), e.query, tenant.Key{}, "SELECT * FROM "+view)
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.Unimplemented {
			t.Errorf("SELECT * FROM %s = %v, want UNIMPLEMENTED", view, err)
		}
	}
}

// Each view of the namespace system opens the shards of its source in the
// mode of the Query: a view of the catalog opens no Data Shard, a view of
// totals the Global Shard and every Tenant Shard, a view of the tenants
// every Tenant Shard and not the Global Shard in a CROSS TENANT query. A
// mode that the view does not take fails with INVALID_REQUEST.
func TestSystemViewsOpenTheShardsOfTheirSource(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE users (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE STREAM events (type Nullable(STRING), payload Nullable(BYTES))"),
		step("CREATE CONSUMER w ON events"),
		step("CREATE QUEUE jobs (tn tk_string, n INT64) TENANT KEY (tn)"),
	)
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	for _, tns := range byShard {
		e.execTenant(tns[0], step("INSERT INTO users (id) VALUES (1)"))
	}
	opened := func(sql string) (global int64, data []int64) {
		t.Helper()
		e.resetCounters()
		assertSameQuery(t, e, sql)
		for _, sh := range e.router.dataShards {
			data = append(data, sh.viewsOpened.Load())
		}
		return e.router.global.viewsOpened.Load(), data
	}
	every := func(n int64) []int64 {
		out := make([]int64, len(e.router.dataShards))
		for i := range out {
			out[i] = n
		}
		return out
	}
	for _, tc := range []struct {
		sql    string
		global int64
		data   []int64
	}{
		{"SELECT schema_name, table_name, scope, tenant_type, tenant_key_column FROM system.tables ORDER BY table_name", 0, every(0)},
		{"SELECT t.table_name, (SELECT COUNT(*) FROM system.columns AS c WHERE c.object_name = t.table_name) FROM system.tables AS t ORDER BY t.table_name", 0, every(0)},
		{"SELECT schema_name, consumer_name FROM system.consumers", 0, every(0)},
		{"SELECT schema_name, queue_name, scope FROM system.queues", 0, every(0)},
		{"SELECT table_name, row_count FROM system.table_stats ORDER BY table_name", 1, every(1)},
		{"SELECT consumer_name, inflight_count FROM system.consumer_stats", 1, every(1)},
		{"SELECT queue_name, inflight_count FROM system.queue_stats", 1, every(1)},
		{"CROSS TENANT SELECT table_name, tenant_type, tenant, row_count FROM system.table_tenants ORDER BY tenant", 0, every(1)},
		{"CROSS TENANT SELECT consumer_name, tenant_type, tenant FROM system.consumer_tenants ORDER BY tenant", 0, every(1)},
		{"CROSS TENANT SELECT queue_name, tenant_type, tenant FROM system.queue_tenants ORDER BY tenant", 0, every(1)},
	} {
		if global, data := opened(tc.sql); global != tc.global || !slices.Equal(data, tc.data) {
			t.Errorf("%q opened %d views on the Global Shard and %v on the Tenant Shards, want %d and %v", tc.sql, global, data, tc.global, tc.data)
		}
	}
	got, err := runQueryResult(t.Context(), e.query, tenant.Key{}, "CROSS TENANT SELECT tenant_type, tenant FROM system.table_tenants ORDER BY tenant")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Rows) != len(byShard) {
		t.Errorf("system.table_tenants has %d rows, want one for each of the %d tenants", len(got.Rows), len(byShard))
	}
	for _, row := range got.Rows {
		if row[0].IsNull() || row[0].AsString() != "public.tk_string" || row[1].IsNull() {
			t.Errorf("a row of system.table_tenants has the tenant %v of the type %v, want a tenant of public.tk_string", row[1], row[0])
		}
	}

	tn, err := tkString(e.query, byShard["shard_1"][0])
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		tn  tenant.Key
		sql string
	}{
		{tn, "SELECT * FROM system.tables"},
		{tn, "SELECT * FROM system.table_stats"},
		{tn, "SELECT * FROM system.server"},
		{tenant.Key{}, "CROSS TENANT SELECT * FROM system.tables"},
		{tenant.Key{}, "CROSS TENANT SELECT * FROM system.stream_stats"},
		{tenant.Key{}, "CROSS TENANT SELECT * FROM system.table_tenants WHERE schema_name IN (SELECT schema_name FROM system.schemas)"},
		{tenant.Key{}, "SELECT * FROM system.table_tenants"},
		{tenant.Key{}, "SELECT * FROM system.consumer_tenants"},
		{tenant.Key{}, "SELECT * FROM system.queue_tenants"},
		{tn, "SELECT * FROM system.queue_stats"},
		{tenant.Key{}, "CROSS TENANT SELECT * FROM system.queues"},
		{tenant.Key{}, "CROSS TENANT EXCLUDING FENCED SELECT * FROM system.table_tenants"},
	} {
		_, err := runQueryResult(t.Context(), e.query, tc.tn, tc.sql)
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.InvalidRequest {
			t.Errorf("%q with the tenant %v = %v, want INVALID_REQUEST", tc.sql, tc.tn.TypeID() != 0, err)
		}
	}
	rows, err := runQueryResult(t.Context(), e.query, tn, "SELECT tenant_type, tenant FROM system.table_tenants")
	if err != nil {
		t.Fatal(err)
	}
	if id, _ := tn.Get(); len(rows.Rows) != 1 || rows.Rows[0][1].AsString() != id {
		t.Errorf("system.table_tenants of one tenant = %v, want the row of %s alone", rows.Rows, id)
	}
}

// An EXPLAIN reads the catalog alone, as a Query of the views of the catalog
// does: with the Global Shard and every Tenant Shard stopped, EXPLAIN of a
// read of a view of the catalog, of a table, and of a Stream opens no view
// of them, and answers.
func TestAnExplainOpensNoDataShard(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE users (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE plans (id INT64, PRIMARY KEY (id))"),
		step("CREATE STREAM events (n INT64)"),
	)
	e.router.global.stopped.Store(true)
	for _, sh := range e.router.dataShards {
		sh.stopped.Store(true)
	}
	t.Cleanup(func() {
		e.router.global.stopped.Store(false)
		for _, sh := range e.router.dataShards {
			sh.stopped.Store(false)
		}
	})
	if _, err := runQueryResult(t.Context(), e.query, tenant.Key{}, "SELECT * FROM system.tables"); err != nil {
		t.Fatalf("SELECT * FROM system.tables with the data shards stopped = %v, want rows", err)
	}
	for _, sql := range []string{
		"EXPLAIN SELECT * FROM system.tables",
		"EXPLAIN SELECT * FROM plans WHERE id = 1",
		"EXPLAIN CROSS TENANT SELECT * FROM users",
		"EXPLAIN SELECT * FROM events",
	} {
		e.resetCounters()
		if _, err := runQueryResult(t.Context(), e.query, tenant.Key{}, sql); err != nil {
			t.Errorf("%q with the data shards stopped = %v, want its rows", sql, err)
		}
		opened := e.router.global.viewsOpened.Load()
		for _, sh := range e.router.dataShards {
			opened += sh.viewsOpened.Load()
		}
		if opened != 0 {
			t.Errorf("%q opened %d views of the data shards, want none", sql, opened)
		}
	}
}

func populateMultiItems(e *multiEnv, rowsPerShard int) map[ids.ShardID][]string {
	e.t.Helper()
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE items (tn tk_string, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(e.t, e.query), 1)
	for _, sid := range shardmap.DefaultDataShardIDs() {
		tn := byShard[sid][0]
		for batchStart := 0; batchStart < rowsPerShard; batchStart += 500 {
			var b strings.Builder
			b.WriteString("INSERT INTO items (id, body) VALUES ")
			count := min(500, rowsPerShard-batchStart)
			for k := 0; k < count; k++ {
				if k > 0 {
					b.WriteByte(',')
				}
				id := batchStart + k + 1
				fmt.Fprintf(&b, "(%d, 'row_%04d')", id, id)
			}
			e.execTenant(tn, step(b.String()))
		}
	}
	return byShard
}

func TestMultiViewLimitAndCancelStopsSiblingScans(t *testing.T) {
	e := newMultiEnv(t)
	// Insert 2,500 rows per shard (20,000 total) to span multiple 1,024-key chunks per shard.
	const rowsPerShard = 2500
	byShard := populateMultiItems(e, rowsPerShard)

	// LIMIT 5 stops after the first chunk and cancels sibling shard scans early.
	e.resetCounters()
	got := assertSameQuery(t, e, "CROSS TENANT SELECT tn, id FROM items LIMIT 5")
	if len(got.Rows) != 5 {
		t.Fatalf("LIMIT 5 returned %d rows, want 5", len(got.Rows))
	}
	const maxKeysPerShard = int64(2 * (multiview.ChunkKeys + 1))
	var totalKeys int64
	for _, sh := range e.router.dataShards {
		scanned := sh.keysScanned.Load()
		totalKeys += scanned
		if scanned > maxKeysPerShard {
			t.Errorf("LIMIT 5 scanned %d keys on %s, want at most %d", scanned, sh.id, maxKeysPerShard)
		}
	}
	// At most 2 chunks per shard should be read before sibling cancellation stops them.
	if totalKeys >= int64(len(e.router.dataShards)*rowsPerShard) {
		t.Errorf("LIMIT 5 scanned %d keys across shards, expected early cancellation below %d", totalKeys, len(e.router.dataShards)*rowsPerShard)
	}

	// Cancel context mid-stream inside out.Row and verify clean abort.
	qctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stoppedOut := &cancelAfterRows{limit: 3, cancel: cancel}
	err := e.query.Query(qctx, tenant.Key{}, "CROSS TENANT SELECT tn, id FROM items", nil, stoppedOut)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("canceled mid-stream Query = %v, want context.Canceled", err)
	}
	if stoppedOut.count != 3 {
		t.Errorf("canceled Query delivered %d rows, want 3", stoppedOut.count)
	}

	// Byte-bounded chunk check (> 256 KiB per shard in < 1024 keys).
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE wide (tn tk_string, id INT64, payload STRING, PRIMARY KEY (id)) TENANT KEY (tn)"))
	pad := strings.Repeat("w", 32<<10)
	for _, sid := range shardmap.DefaultDataShardIDs() {
		tn := byShard[sid][0]
		var b strings.Builder
		b.WriteString("INSERT INTO wide (id, payload) VALUES ")
		params := make([]types.Value, 0, 12)
		for k := 1; k <= 12; k++ {
			if k > 1 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d, $p%d)", k, k)
			params = append(params, types.StringValue(pad))
		}
		e.execTenant(tn, step(b.String(), params...))
	}
	assertSameQuery(t, e, "CROSS TENANT SELECT tn, id FROM wide")
}

func TestMultiViewLimitStopsSiblingScansAtChunkBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMultiEnv(t)
		const rowsPerShard = 2500
		populateMultiItems(e, rowsPerShard)

		e.resetCounters()
		var waited bool
		out := &queryRows{
			Result: exec.Result{Rows: [][]types.Value{}},
			wait: func() {
				if !waited {
					waited = true
					synctest.Wait()
				}
			},
		}
		if err := e.query.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT tn, id FROM items LIMIT 5", nil, out); err != nil {
			t.Fatalf("LIMIT 5 query failed: %v", err)
		}
		if len(out.Rows) != 5 {
			t.Fatalf("LIMIT 5 returned %d rows, want 5", len(out.Rows))
		}
		const maxKeysPerShard = int64(2 * (multiview.ChunkKeys + 1))
		var totalKeys int64
		for _, sh := range e.router.dataShards {
			scanned := sh.keysScanned.Load()
			totalKeys += scanned
			if scanned > maxKeysPerShard {
				t.Errorf("LIMIT 5 scanned %d keys on %s, want at most %d", scanned, sh.id, maxKeysPerShard)
			}
		}
		if totalKeys >= int64(len(e.router.dataShards)*rowsPerShard) {
			t.Errorf("LIMIT 5 scanned %d keys across shards, expected early cancellation below %d", totalKeys, len(e.router.dataShards)*rowsPerShard)
		}
	})
}

type cancelAfterRows struct {
	limit  int
	count  int
	cancel context.CancelFunc
}

func (c *cancelAfterRows) Columns([]exec.Column) error { return nil }
func (c *cancelAfterRows) Row([]types.Value) error {
	c.count++
	if c.count >= c.limit {
		c.cancel()
	}
	return nil
}

// A statement of MultiView counts the same working memory as a statement of
// a single store, and both reach the limit statement_memory at the same
// byte. Each statement holds all but budget bytes of the limit from its
// start, so that the rows of the test reach the limit with a few KiB.
func TestMultiViewStatementMemoryParity(t *testing.T) {
	const budget = 64 << 10
	e := newMultiEnv(t)
	e.query.held = account.MemoryMax - budget
	e.ref.held = account.MemoryMax - budget
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE big (tn tk_string, id INT64, payload STRING, PRIMARY KEY (id)) TENANT KEY (tn)"))

	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	sids := shardmap.DefaultDataShardIDs()

	// Insert 7 rows of ~8 KiB across shards 1..7, then size row 8 on shard_8 so
	// ORDER BY id holds exactly the budget, and so the limit, across both
	// MultiView and ref.
	chunk := strings.Repeat("m", (8<<10)-512)
	for i := range 7 {
		e.execTenant(byShard[sids[i]][0], step("INSERT INTO big (id, payload) VALUES ($p1, $p2)", i64(int64(i+1)), types.StringValue(chunk)))
	}
	probeTn := byShard[sids[7]][0]
	e.execTenant(probeTn, step("INSERT INTO big (id, payload) VALUES (8, '')"))
	// Compute exact working memory of 8 rows of (tn, id, payload) in Sort
	// (ORDER BY id, Slot >= 0): each row has
	// RowMemorySize = ValuesMemorySize([tn, id, payload])
	// plus SortRowOverhead (128) + ValueSlotBytes (64).
	usedMem := 0
	for i := range 7 {
		tn := byShard[sids[i]][0]
		usedMem += account.SortRowOverhead + account.ValueSlotBytes +
			account.ValuesMemorySize([]types.Value{
				types.StringValue(tn),
				types.Int64Value(int64(i + 1)),
				types.StringValue(chunk),
			})
	}
	row8Base := account.SortRowOverhead + account.ValueSlotBytes +
		account.ValuesMemorySize([]types.Value{
			types.StringValue(probeTn),
			types.Int64Value(8),
			types.StringValue(""),
		})
	payloadLen := budget - usedMem - row8Base
	e.execTenant(probeTn, step("UPDATE big SET payload = $p1 WHERE id = 8", types.StringValue(strings.Repeat("m", payloadLen))))

	// ORDER BY at exactly the limit succeeds on both MultiView and ref.
	assertSameQuery(t, e, "CROSS TENANT SELECT id FROM big ORDER BY id")

	// Add 1 byte -> ORDER BY fails with SIZE_LIMIT_EXCEEDED (statement_memory) on both.
	e.execTenant(probeTn, step("UPDATE big SET payload = $p1 WHERE id = 8", types.StringValue(strings.Repeat("m", payloadLen+1))))
	for _, pair := range []struct {
		name string
		p    *Processor
	}{{"multi", e.query}, {"ref", e.ref}} {
		_, err := runQueryResult(t.Context(), pair.p, tenant.Key{}, "CROSS TENANT SELECT id FROM big ORDER BY id")
		wantLimit(t, pair.name+" ORDER BY limit+1", err, reasons.SizeLimitExceeded, "statement_memory")
	}

	// Also verify GROUP BY, DISTINCT, IN (<query>), and ARRAY(<query>) exceed
	// statement_memory identically across both MultiView and single store when
	// holding more than the budget of distinct/grouped/array values across the
	// 8 shards.
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE vals (tn tk_string, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tn)"))
	valChunk := strings.Repeat("v", 9<<10)
	for i := range 8 {
		e.execTenant(byShard[sids[i]][0], step("INSERT INTO vals (id, v) VALUES ($p1, $p2)", i64(int64(i+1)), types.StringValue(fmt.Sprintf("%d_%s", i, valChunk))))
	}
	for _, sql := range []string{
		"CROSS TENANT SELECT v FROM vals GROUP BY v",
		"CROSS TENANT SELECT DISTINCT v FROM vals",
		"CROSS TENANT SELECT id FROM vals WHERE v IN (SELECT v FROM vals)",
		"CROSS TENANT SELECT ARRAY(SELECT v FROM vals ORDER BY v)",
	} {
		for _, pair := range []struct {
			name string
			p    *Processor
		}{{"multi", e.query}, {"ref", e.ref}} {
			_, err := runQueryResult(t.Context(), pair.p, tenant.Key{}, sql)
			wantLimit(t, pair.name+" "+sql, err, reasons.SizeLimitExceeded, "statement_memory")
		}
	}
}

func TestMultiViewMetricsAndInFlightSlots(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TABLE shared_m (id INT64, PRIMARY KEY (id))"),
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE tenant_m (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	e.execShared(step("INSERT INTO shared_m (id) VALUES (1)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	for _, sid := range shardmap.DefaultDataShardIDs() {
		e.execTenant(byShard[sid][0], step("INSERT INTO tenant_m (id) VALUES (1)"))
	}

	// Check active count == 1 in osmia_queries_active{kind="QUERY"} and per-shard
	// inFlight == 1 on accessed shards (0 on unaccessed shard_0) mid-query.
	obs := &inspectInFlight{e: e}
	if err := e.query.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT tn, id FROM tenant_m", nil, obs); err != nil {
		t.Fatalf("Query tenant_m: %v", err)
	}
	if obs.seenActive != 1 {
		t.Errorf("osmia_queries_active{kind=QUERY} mid-query = %d, want 1", obs.seenActive)
	}
	if obs.seenGlobal != 0 {
		t.Errorf("shard_0 inFlight during TENANT KEY query = %d, want 0", obs.seenGlobal)
	}
	for _, sid := range shardmap.DefaultDataShardIDs() {
		if obs.seenData[string(sid)] != 1 {
			t.Errorf("%s inFlight during TENANT KEY query = %d, want 1", sid, obs.seenData[string(sid)])
		}
	}
	// After query ends, every shard and top-level counter returns to 0.
	if got := e.metrics.inProgress[kindQuery]; got != 0 {
		t.Errorf("osmia_queries_active{kind=QUERY} after end = %d, want 0", got)
	}
	for _, sh := range e.shards {
		if got := sh.inFlight.Load(); got != 0 {
			t.Errorf("%s inFlight after end = %d, want 0", sh.id, got)
		}
	}

	// SERVER_BUSY on shard_4 rejects TENANT KEY query and releases sibling slots,
	// while a shared-only query (not touching shard_4) still succeeds.
	e.router.byID["shard_4"].inFlightMax.Store(1)
	releaseBusy, err := e.router.byID["shard_4"].BeginInFlight()
	if err != nil {
		t.Fatal(err)
	}
	_, err = runQueryResult(t.Context(), e.query, tenant.Key{}, "CROSS TENANT SELECT tn, id FROM tenant_m")
	wantLimit(t, "Query when shard_4 busy", err, reasons.ServerBusy, "transactions_in_progress")
	for _, sh := range e.shards {
		want := int64(0)
		if sh.id == "shard_4" {
			want = 1
		}
		if got := sh.inFlight.Load(); got != want {
			t.Errorf("%s inFlight after SERVER_BUSY failure = %d, want %d", sh.id, got, want)
		}
	}
	assertSameQuery(t, e, "SELECT id FROM shared_m")
	releaseBusy()
}

type inspectInFlight struct {
	e          *multiEnv
	checked    bool
	seenActive int
	seenGlobal int64
	seenData   map[string]int64
}

func (i *inspectInFlight) Columns([]exec.Column) error { return nil }
func (i *inspectInFlight) Row([]types.Value) error {
	if i.checked {
		return nil
	}
	i.checked = true
	i.e.metrics.mu.Lock()
	i.seenActive = i.e.metrics.inProgress[kindQuery]
	i.e.metrics.mu.Unlock()
	i.seenGlobal = i.e.router.global.inFlight.Load()
	i.seenData = map[string]int64{}
	for _, sh := range i.e.router.dataShards {
		i.seenData[sh.id] = sh.inFlight.Load()
	}
	return nil
}

func TestCatalogCatchUpHookAndExecuteCatalogTxMeta(t *testing.T) {
	e := newMultiEnv(t)
	_, meta, err := e.query.ExecuteCatalogTx(t.Context(), []Step{
		step("CREATE TABLE t1 (id INT64, PRIMARY KEY (id))"),
	}, nil, nil)
	if err != nil {
		t.Fatalf("ExecuteCatalogTx DDL: %v", err)
	}
	if !meta.DDL || meta.CatalogVersion == 0 {
		t.Fatalf("DDL meta = %+v, want DDL=true and non-zero CatalogVersion", meta)
	}
	v1 := uint64(meta.CatalogVersion)

	// IF NOT EXISTS no-op DDL still returns DDL=true and current CatalogVersion.
	_, noopMeta, err := e.query.ExecuteCatalogTx(t.Context(), []Step{
		step("CREATE TABLE IF NOT EXISTS t1 (id INT64, PRIMARY KEY (id))"),
	}, nil, nil)
	if err != nil {
		t.Fatalf("ExecuteCatalogTx no-op DDL: %v", err)
	}
	if !noopMeta.DDL || noopMeta.CatalogVersion != meta.CatalogVersion {
		t.Fatalf("no-op DDL meta = %+v, want DDL=true CatalogVersion=%d", noopMeta, meta.CatalogVersion)
	}

	// Non-DDL ExecuteTx returns DDL=false.
	_, dmlMeta, err := e.router.global.proc.ExecuteBatch(t.Context(), Batch{Steps: []Step{
		step("SELECT 1"),
	}})
	if err != nil || dmlMeta.DDL {
		t.Fatalf("non-DDL ExecuteCatalogTx = (%+v, %v), want DDL=false", dmlMeta, err)
	}

	// CatchUpCatalog receives minCatalogVersion and only the shards accessed by Query.
	e.router.catchUpCalls = nil
	ctx := WithMinCatalogVersion(t.Context(), v1)
	if _, err := runQueryResult(ctx, e.query, tenant.Key{}, "SELECT id FROM t1"); err != nil {
		t.Fatalf("Query with minCatalogVersion: %v", err)
	}
	if len(e.router.catchUpCalls) != 1 || e.router.catchUpCalls[0].minVersion != logentry.LSN(v1) || !slices.Equal(e.router.catchUpCalls[0].shardIDs, []ids.ShardID{shardmap.GlobalID}) {
		t.Errorf("catchUpCalls = %+v, want [{%d [%s]}]", e.router.catchUpCalls, v1, shardmap.GlobalID)
	}

	// Future version is rejected with INVALID_VALUE before snapshot open.
	e.resetCounters()
	futureCtx := WithMinCatalogVersion(t.Context(), v1+100)
	_, err = runQueryResult(futureCtx, e.query, tenant.Key{}, "SELECT id FROM t1")
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.InvalidValue {
		t.Errorf("future minCatalogVersion Query = %v, want INVALID_VALUE", err)
	}
	if e.router.global.viewsOpened.Load() != 0 {
		t.Errorf("future minCatalogVersion opened %d shard_0 views, want 0", e.router.global.viewsOpened.Load())
	}

	// Unreachable Meta returns LEADER_UNAVAILABLE.
	e.router.meta.stopped.Store(true)
	_, err = runQueryResult(ctx, e.query, tenant.Key{}, "SELECT id FROM t1")
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.LeaderUnavailable {
		t.Errorf("stopped Meta Query = %v, want LEADER_UNAVAILABLE", err)
	}
	e.router.meta.stopped.Store(false)

	// Verify ExecuteCatalogTx idempotent replay still returns Meta's current catalog version.
	key := &Idempotency{
		Key:      "ddl-replay-k1",
		TTL:      time.Minute,
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	_, firstMeta, err := e.query.ExecuteCatalogTx(t.Context(), []Step{
		step("CREATE TABLE t2 (id INT64, PRIMARY KEY (id))"),
	}, nil, key)
	if err != nil || !firstMeta.DDL || firstMeta.CatalogVersion <= meta.CatalogVersion {
		t.Fatalf("first idempotent DDL = (%+v, %v), want newer CatalogVersion > %d", firstMeta, err, meta.CatalogVersion)
	}
	_, advanceMeta, err := e.query.ExecuteCatalogTx(t.Context(), []Step{
		step("CREATE TABLE t3 (id INT64, PRIMARY KEY (id))"),
	}, nil, nil)
	if err != nil || advanceMeta.CatalogVersion <= firstMeta.CatalogVersion {
		t.Fatalf("advance DDL = (%+v, %v)", advanceMeta, err)
	}
	var replayed bool
	key.Replay = func([]byte) error { replayed = true; return nil }
	_, replayMeta, err := e.query.ExecuteCatalogTx(t.Context(), []Step{
		step("CREATE TABLE t2 (id INT64, PRIMARY KEY (id))"),
	}, nil, key)
	if err != nil || !replayed || !replayMeta.DDL || replayMeta.CatalogVersion != advanceMeta.CatalogVersion {
		t.Fatalf("replayed DDL meta = (%+v, replayed=%v, %v), want DDL=true CatalogVersion=%d", replayMeta, replayed, err, advanceMeta.CatalogVersion)
	}
}

func TestQueryScatterRetriesWhenTargetShardAdvancesCatalog(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TABLE d0 (k INT64, PRIMARY KEY (k))"))
	e.execShared(step("INSERT INTO d0 (k) VALUES (2)"))

	dropped := false
	e.router.onCatchUp = func(ctx context.Context) error {
		if dropped {
			return nil
		}
		dropped = true
		if _, err := executeTx(e.query, ctx, tenant.Key{}, []Step{step("DROP TABLE d0")}, nil, nil); err != nil {
			return err
		}
		if _, err := executeTx(e.router.global.proc, ctx, tenant.Key{}, []Step{step("DROP TABLE d0")}, nil, nil); err != nil {
			return err
		}
		return nil
	}

	got, err := runQueryResult(t.Context(), e.query, tenant.Key{}, "SELECT * FROM d0 WHERE k >= 2 AND k < 5")
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.ObjectNotFound {
		t.Fatalf("Query after concurrent DROP TABLE = (rows=%v, err=%v), want OBJECT_NOT_FOUND", got.Rows, err)
	}
}

// routing is a shared table and a table with a tenant column, two tenants
// that land on distinct Data Shards, and the catalog version that created
// the tables, for the tests of the routing of the keys of MultiView.
type routing struct {
	e                  *multiEnv
	catalog            logentry.LSN
	sharedID, tenantID uint64
	tA, tB             string
	shA, shB           *instrumentedShard
	// typeID is the object ID of the tenant type tk_string of the tenants.
	typeID uint64
}

// newRouting creates the tables shared_tbl and tenant_tbl, and picks the
// tenants.
func newRouting(t *testing.T) *routing {
	t.Helper()
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TABLE shared_tbl (id INT64, PRIMARY KEY (id))"),
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE tenant_tbl (tid tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tid)"),
	)

	// Look up the catalog table IDs from Meta.
	metaView, err := e.router.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	metaCatLSN := metaView.CatalogVersion()
	metaCatVer := e.catalogs.Take(metaCatLSN)
	cat := metaCatVer.Reader(metaView.Get)
	nsTarget, found, err := cat.Name(catalog.NoNamespace, catalog.PublicName)
	if err != nil || !found {
		t.Fatalf("Name(%s) = %v, %v", catalog.PublicName, found, err)
	}
	sharedTarget, found, err := cat.Name(nsTarget.ID, "shared_tbl")
	if err != nil || !found {
		t.Fatalf("Name(shared_tbl) = %v, %v", found, err)
	}
	tenantTarget, found, err := cat.Name(nsTarget.ID, "tenant_tbl")
	if err != nil || !found {
		t.Fatalf("Name(tenant_tbl) = %v, %v", found, err)
	}
	typeTarget, found, err := cat.Name(nsTarget.ID, "tk_string")
	if err != nil || !found {
		t.Fatalf("Name(tk_string) = %v, %v", found, err)
	}
	e.catalogs.Release(metaCatVer)
	if err := metaView.Close(); err != nil {
		t.Fatal(err)
	}
	r := &routing{e: e, catalog: metaCatLSN, sharedID: uint64(sharedTarget.ID), tenantID: uint64(tenantTarget.ID), typeID: uint64(typeTarget.ID)}

	// Pick two tenants that land on distinct Data Shards.
	r.tA = "tenant-a"
	shA, err := e.router.ShardForTenant(ids.TenantTypeID(r.typeID), r.tA)
	if err != nil {
		t.Fatal(err)
	}
	r.shA = shA.(*instrumentedShard)
	for i := range 100 {
		cand := fmt.Sprintf("tenant-b-%d", i)
		sh, err := e.router.ShardForTenant(ids.TenantTypeID(r.typeID), cand)
		if err != nil {
			t.Fatal(err)
		}
		if sh.ID() != shA.ID() {
			r.tB, r.shB = cand, sh.(*instrumentedShard)
			break
		}
	}
	if r.tB == "" {
		t.Fatal("failed to find two tenants on distinct data shards")
	}
	return r
}

// put commits a write of val at key on the shard sh, and waits until its
// State Machine applies it.
func (r *routing) put(t *testing.T, sh *instrumentedShard, key, val []byte) {
	t.Helper()
	ans, err := sh.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:           sh.log.CommittedLSN(),
		BaseCatalogVersion: ids.CatalogVersion(r.catalog),
		Writes:             []commitrequest.Range{commitrequest.Point(key)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: val}},
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("put on %s = %+v, %v", sh.id, ans, err)
	}
	sh.adj.Release(ans.Ticket)
	<-sh.machine.Views().Wait(ans.LSN)
}

func (r *routing) multiView(t *testing.T) *multiview.MultiView {
	t.Helper()
	return r.multiViewWith(t, nil)
}

func (r *routing) multiViewWith(t *testing.T, tweak func(*multiview.OpenConfig)) *multiview.MultiView {
	t.Helper()
	e := r.e
	router := mvRouterAdapter{e.router}
	metaSnap, err := multiview.OpenShardSnapshot(t.Context(), router.Meta())
	if err != nil {
		t.Fatal(err)
	}
	globalSnap, err := multiview.OpenShardSnapshot(t.Context(), router.Global())
	if err != nil {
		metaSnap.CloseView(multiview.ErrQueryEnded)
		t.Fatal(err)
	}
	var dataSnaps []*multiview.ShardSnap
	for _, ds := range router.DataShards() {
		sn, err := multiview.OpenShardSnapshot(t.Context(), ds)
		if err != nil {
			metaSnap.CloseView(multiview.ErrQueryEnded)
			globalSnap.CloseView(multiview.ErrQueryEnded)
			for _, open := range dataSnaps {
				open.CloseView(multiview.ErrQueryEnded)
			}
			t.Fatal(err)
		}
		dataSnaps = append(dataSnaps, sn)
	}
	cfg := multiview.OpenConfig{
		Router:   router,
		Meta:     metaSnap,
		Global:   globalSnap,
		Shared:   nil,
		Data:     dataSnaps,
		Cross:    false,
		Taken:    time.Time{},
		Catalogs: e.catalogs,
		Request:  newRequest(t.Context(), tenant.Key{}),
	}
	if tweak != nil {
		tweak(&cfg)
	}
	mv := multiview.Open(t.Context(), cfg)
	t.Cleanup(func() {
		if err := mv.Close(); err != nil {
			t.Errorf("mv.Close: %v", err)
		}
	})
	return mv
}

func TestMultiViewRoutesRowIdCounterAndRowIdMap(t *testing.T) {
	r := newRouting(t)
	e, sharedID, tenantID, tA, tB, shA, shB := r.e, r.sharedID, r.tenantID, r.tA, r.tB, r.shA, r.shB

	// Seed shared_tbl RowIdCounter and RowIdMap on Shard 0.
	sharedCtrKey, err := tablekey.RowIdCounterKey(ids.ObjectID(sharedID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	sharedMapKey, err := tablekey.RowIdMapKey(ids.ObjectID(sharedID), keyspace.NoTenant(), 1)
	if err != nil {
		t.Fatal(err)
	}
	r.put(t, e.router.global, sharedCtrKey, []byte{0x08, 0x01})
	r.put(t, e.router.global, sharedMapKey, []byte("pk-shared-1"))

	// Seed tenant_tbl RowIdCounter and RowIdMap on each tenant's owning Data Shard.
	tACtrKey, err := tablekey.RowIdCounterKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA))
	if err != nil {
		t.Fatal(err)
	}
	tAMap1, err := tablekey.RowIdMapKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA), 1)
	if err != nil {
		t.Fatal(err)
	}
	tAMap2, err := tablekey.RowIdMapKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA), 2)
	if err != nil {
		t.Fatal(err)
	}
	r.put(t, shA, tACtrKey, []byte{0x08, 0x02})
	r.put(t, shA, tAMap1, []byte("pk-a-1"))
	r.put(t, shA, tAMap2, []byte("pk-a-2"))

	tBCtrKey, err := tablekey.RowIdCounterKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tB))
	if err != nil {
		t.Fatal(err)
	}
	tBMap1, err := tablekey.RowIdMapKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tB), 1)
	if err != nil {
		t.Fatal(err)
	}
	r.put(t, shB, tBCtrKey, []byte{0x08, 0x01})
	r.put(t, shB, tBMap1, []byte("pk-b-1"))

	mv := r.multiView(t)

	// 1. Shared table Get routes strictly to Shard 0.
	e.resetCounters()
	for _, tc := range []struct {
		key  []byte
		want string
	}{
		{sharedCtrKey, "\x08\x01"},
		{sharedMapKey, "pk-shared-1"},
	} {
		val, found, err := mv.SnapshotLookup(tc.key)
		if err != nil || !found || string(val) != tc.want {
			t.Fatalf("shared Get(%x) = %q (%v), %v, want %q", tc.key, val, found, err, tc.want)
		}
	}
	if e.router.global.getsCalled.Load() != 2 {
		t.Fatalf("global getsCalled = %d, want 2", e.router.global.getsCalled.Load())
	}
	for _, ds := range e.router.dataShards {
		if ds.getsCalled.Load() != 0 {
			t.Fatalf("data shard %s unexpectedly got %d Get calls for shared table", ds.id, ds.getsCalled.Load())
		}
	}

	// 2. TENANT KEY Get routes in O(1) strictly to the single owning Data Shard.
	e.resetCounters()
	val, found, err := mv.SnapshotLookup(tACtrKey)
	if err != nil || !found || string(val) != "\x08\x02" {
		t.Fatalf("tA RowIdCounter Get = %x (%v), %v", val, found, err)
	}
	val, found, err = mv.SnapshotLookup(tAMap2)
	if err != nil || !found || string(val) != "pk-a-2" {
		t.Fatalf("tA RowIdMap Get = %q (%v), %v", val, found, err)
	}
	for _, ds := range e.router.dataShards {
		want := int64(0)
		if ids.ShardID(ds.id) == shA.ID() {
			want = 2
		}
		if ds.getsCalled.Load() != want {
			t.Fatalf("data shard %s getsCalled = %d, want %d", ds.id, ds.getsCalled.Load(), want)
		}
	}

	// 3. Tenant-scoped RowIdCounterSpan, RowIdMapSpan, and RowIdMap sub-range route in O(1) to shA only.
	tACtrSpan, err := tablekey.RowIdCounterSpan(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA).Scope())
	if err != nil {
		t.Fatal(err)
	}
	tAMapSpan, err := tablekey.RowIdMapSpan(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA).Scope())
	if err != nil {
		t.Fatal(err)
	}
	tAMap3, err := tablekey.RowIdMapKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA), 3)
	if err != nil {
		t.Fatal(err)
	}

	for _, sc := range []struct {
		name      string
		lo, hi    []byte
		wantCount int
	}{
		{"RowIdCounterSpan(tA)", tACtrSpan.Start, tACtrSpan.End, 1},
		{"RowIdMapSpan(tA)", tAMapSpan.Start, tAMapSpan.End, 2},
		{"RowIdMap subrange [1, 3)", tAMap1, tAMap3, 2},
	} {
		e.resetCounters()
		count := 0
		if err := mv.SnapshotLookupRange(sc.lo, sc.hi, func(_, _ []byte) error {
			count++
			return nil
		}); err != nil {
			t.Fatalf("%s Scan: %v", sc.name, err)
		}
		if count != sc.wantCount {
			t.Fatalf("%s Scan count = %d, want %d", sc.name, count, sc.wantCount)
		}
		for _, ds := range e.router.dataShards {
			wantScans := int64(0)
			if ids.ShardID(ds.id) == shA.ID() {
				wantScans = 1
			}
			if ds.scansCalled.Load() != wantScans {
				t.Fatalf("%s: shard %s scansCalled = %d, want %d", sc.name, ds.id, ds.scansCalled.Load(), wantScans)
			}
		}
	}

	// 4. Cross-tenant RowIdMapGroupSpan scatters across Data Shards and collects both tenants.
	groupSpan := tablekey.RowIdMapGroupSpan(ids.ObjectID(tenantID))
	var vals []string
	if err := mv.SnapshotLookupRange(groupSpan.Start, groupSpan.End, func(_, v []byte) error {
		vals = append(vals, string(v))
		return nil
	}); err != nil {
		t.Fatalf("RowIdMapGroupSpan Scan: %v", err)
	}
	slices.Sort(vals)
	if !slices.Equal(vals, []string{"pk-a-1", "pk-a-2", "pk-b-1"}) {
		t.Fatalf("RowIdMapGroupSpan values = %v, want [pk-a-1 pk-a-2 pk-b-1]", vals)
	}
}

// The key of the fence of a tenant routes to the Data Shard of the tenant,
// also in a scan of the range of one tenant, forward and in reverse. A scan
// of the fences of a tenant type, or of every tenant, reads every Data Shard
// and not Shard 0. A key of a fence with no tenant has no shard.
func TestMultiViewRoutesTheFencesOfTheTenants(t *testing.T) {
	r := newRouting(t)
	a, b := keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tA), keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tB)
	key := func(tn keyspace.Tenant) []byte {
		k, err := keyspace.TenantFenceKey(tn)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	r.put(t, r.shA, key(a), []byte("fence-a"))
	r.put(t, r.shB, key(b), []byte("fence-b"))
	mv := r.multiView(t)
	global := r.e.router.global
	onlyOn := func(what string, sh *instrumentedShard, calls func(*instrumentedShard) int64) {
		t.Helper()
		for _, s := range append([]*instrumentedShard{global}, r.e.router.dataShards...) {
			want := int64(0)
			if s == sh {
				want = 1
			}
			if got := calls(s); got != want {
				t.Fatalf("%s: shard %s got %d calls, want %d", what, s.id, got, want)
			}
		}
	}
	gets := func(s *instrumentedShard) int64 { return s.getsCalled.Load() }
	scans := func(s *instrumentedShard) int64 { return s.scansCalled.Load() }

	r.e.resetCounters()
	if v, found, err := mv.SnapshotLookup(key(b)); err != nil || !found || string(v) != "fence-b" {
		t.Fatalf("Get of the fence of b = %q, %t, %v", v, found, err)
	}
	onlyOn("Get of the fence of b", r.shB, gets)
	if _, _, err := mv.SnapshotLookup(key(keyspace.NoTenant())); err == nil {
		t.Fatal("Get of a fence with no tenant gave no error")
	}

	one, err := keyspace.TenantFenceSpan(a.Scope())
	if err != nil {
		t.Fatal(err)
	}
	for _, reverse := range []bool{false, true} {
		r.e.resetCounters()
		scan := mv.SnapshotLookupRange
		if reverse {
			scan = mv.SnapshotLookupRangeReverse
		}
		var vals []string
		if err := scan(one.Start, one.End, func(_, v []byte) error {
			vals = append(vals, string(v))
			return nil
		}); err != nil || !slices.Equal(vals, []string{"fence-a"}) {
			t.Fatalf("scan (reverse %t) of the fence of a gave %v, %v", reverse, vals, err)
		}
		// The test views count the forward scans alone. A reverse scan of
		// another shard finds no fence.
		if !reverse {
			onlyOn("Scan of the fence of a", r.shA, scans)
		}
	}

	typeSpan, err := keyspace.TenantFenceTypeSpan(ids.TenantTypeID(r.typeID))
	if err != nil {
		t.Fatal(err)
	}
	all, err := keyspace.TenantFenceSpan(keyspace.AllTenants())
	if err != nil {
		t.Fatal(err)
	}
	for _, sp := range []keyspace.Span{typeSpan, all} {
		r.e.resetCounters()
		var vals []string
		if err := mv.SnapshotLookupRange(sp.Start, sp.End, func(_, v []byte) error {
			vals = append(vals, string(v))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		slices.Sort(vals)
		if !slices.Equal(vals, []string{"fence-a", "fence-b"}) {
			t.Fatalf("Scan of [%x, %x) gave %v, want the fences of a and b", sp.Start, sp.End, vals)
		}
		if global.scansCalled.Load() != 0 {
			t.Fatalf("Scan of [%x, %x) read Shard 0", sp.Start, sp.End)
		}
		for _, s := range r.e.router.dataShards {
			if s.scansCalled.Load() != 1 {
				t.Fatalf("Scan of [%x, %x): shard %s got %d scans, want 1", sp.Start, sp.End, s.id, s.scansCalled.Load())
			}
		}
		if err := mv.SnapshotLookupRangeReverse(sp.Start, sp.End, func(_, _ []byte) error { return nil }); err == nil {
			t.Fatalf("ScanReverse of [%x, %x) across the shards gave no error", sp.Start, sp.End)
		}
	}
}

// The counters of a table without a tenant column are on the Global Shard
// alone. A view whose tables without a tenant column read another snapshot,
// the projection of the SHARED tables, reads their rows there, and their
// counters on the Global Shard, forward and in reverse.
func TestMultiViewReadsTheCountersOfATableWithoutTenantOnTheGlobalShard(t *testing.T) {
	r := newRouting(t)
	none := keyspace.NoTenant()
	auto, err := tablekey.AutoIncrementKey(ids.ObjectID(r.sharedID), 1, none)
	if err != nil {
		t.Fatal(err)
	}
	rowID, err := tablekey.RowIdCounterKey(ids.ObjectID(r.sharedID), none)
	if err != nil {
		t.Fatal(err)
	}
	rowMap, err := tablekey.RowIdMapKey(ids.ObjectID(r.sharedID), none, 1)
	if err != nil {
		t.Fatal(err)
	}
	global := r.e.router.global
	// The Data Shard of b stands for the projection of the SHARED tables.
	projection := r.shB
	r.put(t, global, auto, []byte("auto"))
	r.put(t, global, rowID, []byte("row-id"))
	r.put(t, projection, rowMap, []byte("row-map"))
	mv := r.multiViewWith(t, func(cfg *multiview.OpenConfig) {
		for _, sn := range cfg.Data {
			if sn.ID() == ids.ShardID(projection.id) {
				cfg.Shared = sn
				return
			}
		}
		t.Fatal("no snapshot stands for the projection")
	})
	for _, tc := range []struct {
		key  []byte
		on   *instrumentedShard
		want string
	}{{auto, global, "auto"}, {rowID, global, "row-id"}, {rowMap, projection, "row-map"}} {
		r.e.resetCounters()
		if v, found, err := mv.SnapshotLookup(tc.key); err != nil || !found || string(v) != tc.want {
			t.Fatalf("Get(%x) = %q, %t, %v, want %q", tc.key, v, found, err, tc.want)
		}
		if tc.on.getsCalled.Load() != 1 {
			t.Fatalf("Get(%x) did not read shard %s", tc.key, tc.on.id)
		}
	}
	autoSpan, err := tablekey.AutoIncrementSpan(ids.ObjectID(r.sharedID), 1, none.Scope())
	if err != nil {
		t.Fatal(err)
	}
	rowIDSpan, err := tablekey.RowIdCounterSpan(ids.ObjectID(r.sharedID), none.Scope())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		span keyspace.Span
		want string
	}{{autoSpan, "auto"}, {rowIDSpan, "row-id"}} {
		for i, scan := range []func([]byte, []byte, func(key, value []byte) error) error{mv.SnapshotLookupRange, mv.SnapshotLookupRangeReverse} {
			r.e.resetCounters()
			var vals []string
			if err := scan(tc.span.Start, tc.span.End, func(_, v []byte) error {
				vals = append(vals, string(v))
				return nil
			}); err != nil || !slices.Equal(vals, []string{tc.want}) {
				t.Fatalf("scan %d of [%x, %x) gave %v, %v, want [%s]", i, tc.span.Start, tc.span.End, vals, err, tc.want)
			}
			// The test views count the forward scans alone. A reverse scan
			// of the projection finds no counter.
			if i == 0 && (global.scansCalled.Load() != 1 || projection.scansCalled.Load() != 0) {
				t.Fatalf("scan of [%x, %x): Shard 0 got %d scans and the projection %d, want 1 and 0", tc.span.Start, tc.span.End, global.scansCalled.Load(), projection.scansCalled.Load())
			}
		}
	}
}

// The keys of the events of a Stream route by their tenants: the keys of a
// tenant to the Data Shard of the tenant, and the keys of the events with no
// tenant to Shard 0, also in a scan of the range of one of them. A scan of
// the range of the Stream gathers the keys of Shard 0 and of every Data
// Shard. Each of these shards has its own stream_meta keys, so a scan of
// them gathers the keys of each shard, and a Get of one has no shard.
func TestMultiViewRoutesStreamKeys(t *testing.T) {
	r := newRouting(t)
	key := func(k []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	span := func(s keyspace.Span, err error) keyspace.Span {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	const stream = 40
	a, b, none := keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tA), keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tB), keyspace.NoTenant()
	global := r.e.router.global
	seqA, timeA, statsA := key(streamkey.StreamBySeqKey(stream, a, 1)), key(streamkey.StreamByEmittedAtKey(stream, a, 5, 1)), key(streamkey.StreamTenantStatsKey(stream, a))
	seqB := key(streamkey.StreamBySeqKey(stream, b, 2))
	seqNone, statsNone := key(streamkey.StreamBySeqKey(stream, none, 1)), key(streamkey.StreamTenantStatsKey(stream, none))
	meta := streamkey.StreamShardStatsKey(stream)
	for _, k := range [][]byte{seqA, timeA, statsA, meta} {
		r.put(t, r.shA, k, []byte("a"))
	}
	for _, k := range [][]byte{seqB, meta} {
		r.put(t, r.shB, k, []byte("b"))
	}
	for _, k := range [][]byte{seqNone, statsNone, meta} {
		r.put(t, global, k, []byte("none"))
	}
	mv := r.multiView(t)

	wantCalls := func(what string, on *instrumentedShard, want int64, calls func(*instrumentedShard) int64) {
		t.Helper()
		for _, sh := range append([]*instrumentedShard{global}, r.e.router.dataShards...) {
			n := int64(0)
			if sh == on {
				n = want
			}
			if got := calls(sh); got != n {
				t.Fatalf("%s: the shard %s got %d calls, want %d", what, sh.id, got, n)
			}
		}
	}
	gets := func(sh *instrumentedShard) int64 { return sh.getsCalled.Load() }
	scans := func(sh *instrumentedShard) int64 { return sh.scansCalled.Load() }

	for _, tc := range []struct {
		name string
		key  []byte
		on   *instrumentedShard
		want string
	}{
		{"an event of a tenant by its sequence number", seqA, r.shA, "a"},
		{"an event of a tenant by its time", timeA, r.shA, "a"},
		{"the counts of a tenant", statsA, r.shA, "a"},
		{"an event of another tenant", seqB, r.shB, "b"},
		{"an event with no tenant", seqNone, global, "none"},
		{"the counts of the events with no tenant", statsNone, global, "none"},
	} {
		r.e.resetCounters()
		val, found, err := mv.SnapshotLookup(tc.key)
		if err != nil || !found || string(val) != tc.want {
			t.Fatalf("Get of %s = %q, %v, %v, want %q", tc.name, val, found, err, tc.want)
		}
		wantCalls("Get of "+tc.name, tc.on, 1, gets)
	}
	if _, _, err := mv.SnapshotLookup(meta); err == nil || !strings.Contains(err.Error(), "belongs to each shard") {
		t.Fatalf("Get of the counts of a shard: the error is %v, want one that it belongs to each shard", err)
	}

	for _, tc := range []struct {
		name string
		span keyspace.Span
		on   *instrumentedShard
		want []string
	}{
		{"the events of a tenant", span(streamkey.StreamEventSpan(stream, a.Scope())), r.shA, []string{"a", "a", "a"}},
		{"the index by sequence number of a tenant", span(streamkey.StreamBySeqSpan(stream, a)), r.shA, []string{"a"}},
		{"the events with no tenant", span(streamkey.StreamEventSpan(stream, none.Scope())), global, []string{"none", "none"}},
		{"the events of the Stream", streamkey.StreamEventGroupSpan(stream), nil, []string{"a", "a", "a", "b", "none", "none"}},
		{"the state of the shards", streamkey.StreamMetaGroupSpan(stream), nil, []string{"a", "b", "none"}},
	} {
		r.e.resetCounters()
		var vals []string
		if err := mv.SnapshotLookupRange(tc.span.Start, tc.span.End, func(_, v []byte) error {
			vals = append(vals, string(v))
			return nil
		}); err != nil {
			t.Fatalf("Scan of %s: %v", tc.name, err)
		}
		slices.Sort(vals)
		if !slices.Equal(vals, tc.want) {
			t.Fatalf("Scan of %s gave %v, want %v", tc.name, vals, tc.want)
		}
		if tc.on != nil {
			wantCalls("Scan of "+tc.name, tc.on, 1, scans)
		} else if global.scansCalled.Load() == 0 || r.shA.scansCalled.Load() == 0 || r.shB.scansCalled.Load() == 0 {
			t.Fatalf("Scan of %s: Shard 0 and the shards of the tenants got %d, %d, and %d scans, want each", tc.name, global.scansCalled.Load(), r.shA.scansCalled.Load(), r.shB.scansCalled.Load())
		}
	}
	tenantSpan := span(streamkey.StreamEventSpan(stream, a.Scope()))
	var reversed []string
	if err := mv.SnapshotLookupRangeReverse(tenantSpan.Start, tenantSpan.End, func(k, _ []byte) error {
		reversed = append(reversed, string(k))
		return nil
	}); err != nil || len(reversed) != 3 {
		t.Fatalf("ScanReverse of the events of a tenant gave %d keys, %v, want 3", len(reversed), err)
	}
	all := streamkey.StreamEventGroupSpan(stream)
	if err := mv.SnapshotLookupRangeReverse(all.Start, all.End, func(_, _ []byte) error { return nil }); err == nil {
		t.Fatal("ScanReverse of the events of the Stream across the shards gave no error")
	}
}

// A CROSS TENANT query reads the scheduled events of a Stream with TENANT
// KEY on every Data Shard, as one server that holds them all reads them. A
// Query without a tenant reads the scheduled events of a Stream without
// TENANT KEY on the Global Shard alone, also when it is paginated. A Query
// with a tenant reads the shard of that tenant alone.
func TestMultiViewReadsTheScheduledEventsOfEveryShard(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"), step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE STREAM tev (tn tk_string, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (tn)"))
	later := " VISIBLE AFTER INTERVAL '1 hour'"
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	var tenants []string
	for _, sid := range shardmap.DefaultDataShardIDs() {
		tn := byShard[sid][0]
		tenants = append(tenants, tn)
		e.execTenant(tn, step("EMIT INTO tev (type, payload) VALUES ('later', X'')"+later), step("EMIT INTO tev (type, payload) VALUES ('now', X'')"))
	}
	e.execShared(step("EMIT INTO ev (type, payload) VALUES ('none', X'')"+later), step("EMIT INTO ev (type, payload) VALUES ('n2', X'')"+later))

	all := assertSameQuery(t, e, "CROSS TENANT SELECT tn, type FROM scheduled_events(tev) ORDER BY tn, type")
	if len(all.Rows) != len(tenants) {
		t.Errorf("the scheduled events of every tenant are %d rows, want %d", len(all.Rows), len(tenants))
	}
	one := assertSameQuery(t, e, "CROSS TENANT SELECT tn, type FROM scheduled_events(tev) WHERE tn = $p1", types.StringValue(tenants[0]))
	if len(one.Rows) != 1 {
		t.Errorf("the scheduled events of the tenant %s are %v, want 1", tenants[0], one.Rows)
	}
	e.resetCounters()
	if got := assertSameQuery(t, e, "SELECT type FROM scheduled_events(ev) ORDER BY type"); len(got.Rows) != 2 {
		t.Errorf("the scheduled events with no tenant are %v, want 2", got.Rows)
	}
	for _, sh := range e.router.dataShards {
		if n := sh.scansCalled.Load(); n > 0 {
			t.Errorf("a Query without a tenant scanned the Data Shard %s %d times", sh.id, n)
		}
	}
	for _, tnStr := range tenants {
		e.resetCounters()
		tn, err := tkString(e.query, tnStr)
		if err != nil {
			t.Fatal(err)
		}
		got, err := runQueryResult(t.Context(), e.query, tn, "SELECT type FROM scheduled_events(tev)")
		if err != nil || len(got.Rows) != 1 || got.Rows[0][0].AsString() != "later" {
			t.Errorf("the scheduled events of the tenant %s are %v, %v, want the event later", tnStr, got.Rows, err)
		}
		own, err := e.router.ShardForTenant(tn.TypeID(), tnStr)
		if err != nil {
			t.Fatal(err)
		}
		for _, sh := range e.router.dataShards {
			if n := sh.scansCalled.Load(); (sh == own) != (n > 0) {
				t.Errorf("the read of the tenant %s scanned the shard %s %d times", tnStr, sh.id, n)
			}
		}
	}

	out := &queryRows{}
	if _, err := e.query.QueryPage(t.Context(), tenant.Key{}, "SELECT type FROM scheduled_events(ev) ORDER BY _visible_at", nil, 1, "", out); err != nil || len(out.Rows) != 1 {
		t.Errorf("the page of the events with no tenant = %v, %v, want one event", out.Rows, err)
	}
	_, err := e.query.QueryPage(t.Context(), tenant.Key{}, "CROSS TENANT SELECT type FROM scheduled_events(tev) ORDER BY _visible_at", nil, 1, "", &queryRows{})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
		t.Errorf("the page of every tenant = %v, want INVALID_REQUEST", err)
	}
}

// seedDLQEvents writes StreamEvent payloads and ConsumerDLQ/ConsumerDLQAge keys
// directly to the owning shard and to ref so dead_letters(c) queries exercise
// both NoTenant (shard_0) and tenanted (shard_1..8) DLQ entries identically.
func (e *multiEnv) seedDLQEvents(streamName, consumerName string, tnStr string, count int) {
	e.t.Helper()
	catVer := e.catalogs.Take(e.router.meta.machine.CatalogVersion())
	defer e.catalogs.Release(catVer)
	v, err := e.router.meta.machine.Views().View()
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	reader := catVer.Reader(v.Get)
	streamID, found, err := reader.Name(catalog.PublicID, streamName)
	if err != nil || !found {
		e.t.Fatalf("lookup stream %q: found=%v err=%v", streamName, found, err)
	}
	consumerID, found, err := reader.Name(catalog.PublicID, consumerName)
	if err != nil || !found {
		e.t.Fatalf("lookup consumer %q: found=%v err=%v", consumerName, found, err)
	}
	// Resolve the corresponding IDs on ref (identical DDL order, but look up directly).
	refV, err := e.refEnv.machine.Views().View()
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = refV.Close() }()
	refCat := catalog.NewVersions().Take(refV.CatalogVersion())
	refReader := refCat.Reader(refV.Get)
	refStreamID, found, err := refReader.Name(catalog.PublicID, streamName)
	if err != nil || !found {
		e.t.Fatalf("lookup ref stream %q: found=%v err=%v", streamName, found, err)
	}
	refConsumerID, found, err := refReader.Name(catalog.PublicID, consumerName)
	if err != nil || !found {
		e.t.Fatalf("lookup ref consumer %q: found=%v err=%v", consumerName, found, err)
	}

	kt := keyspace.NoTenant()
	targetShard := e.router.global
	var typeID ids.TenantTypeID
	if tnStr != "" {
		tn, err := e.query.ResolveTenant(context.Background(), e.tenantType, tnStr, dberr.Sprintf("the tenant of the test"))
		if err != nil {
			e.t.Fatal(err)
		}
		typeID = tn.TypeID()
		kt = keyspace.ForTenant(typeID, tnStr)
		sh, err := e.router.ShardForTenant(typeID, tnStr)
		if err != nil {
			e.t.Fatal(err)
		}
		targetShard = sh.(*instrumentedShard)
	}

	commitDLQ := func(proc *Processor, log *recordingLog, m *statemachine.Machine, sID, cID catalog.ObjectID) {
		var tn tenant.Key
		if tnStr != "" {
			var err error
			tn, err = tenant.Parse(typeID, tnStr, "the tenant ID")
			if err != nil {
				e.t.Fatal(err)
			}
		}
		// Emit real events via ExecuteTx so Adjudicator and State Machine stay in sync.
		var emitSteps []Step
		for i := range count {
			emitSteps = append(emitSteps, step(fmt.Sprintf("EMIT INTO %s (type, payload) VALUES ('dlq_%s_%d', X'70%02x')", streamName, tnStr, i+1, i+1)))
		}
		if _, err := executeTx(proc, e.t.Context(), tn, emitSteps, nil, nil); err != nil {
			e.t.Fatalf("emit DLQ backing events on %q: %v", tnStr, err)
		}

		<-m.Views().Wait(log.CommittedLSN())
		sv, err := m.Views().View()
		if err != nil {
			e.t.Fatal(err)
		}
		seqSpan, err := streamkey.StreamBySeqSpan(sID, kt)
		if err != nil {
			_ = sv.Close()
			e.t.Fatal(err)
		}
		type emittedRef struct {
			ref     streamkey.StreamEventRef
			eventID [16]byte
		}
		var refs []emittedRef
		err = sv.Scan(seqSpan.Start, seqSpan.End, func(_, val []byte) error {
			bySeq, decErr := streamkey.DecodeStreamBySeqValue(val)
			if decErr != nil {
				return decErr
			}
			rawEv, evErr := sv.StreamEvent(logentry.StreamID(sID), uint64(bySeq.Pos))
			if evErr != nil {
				return evErr
			}
			ev, decErr := logentry.DecodeStreamEvent(rawEv)
			if decErr != nil {
				return decErr
			}
			refs = append(refs, emittedRef{ref: bySeq.StreamEventRef, eventID: ev.EventID})
			return nil
		})
		_ = sv.Close()
		if err != nil {
			e.t.Fatal(err)
		}
		if len(refs) < count {
			e.t.Fatalf("expected at least %d emitted stream events for %q, got %d", count, tnStr, len(refs))
		}
		refs = refs[len(refs)-count:]

		var muts []logentry.Mutation
		var writes []commitrequest.Range
		var oldestAt int64
		for i := range count {
			seq := uint64(i + 1)
			evID := refs[i].eventID
			at := t0.UnixMicro() + int64(i+1)*1000
			if i == 0 || at < oldestAt {
				oldestAt = at
			}
			dl := consumerkey.ConsumerDeadLetter{
				Event: consumerkey.ConsumerEvent{
					StreamEventRef: refs[i].ref,
					Seq:            ids.StreamSeq(seq),
					EmittedAt:      ids.EpochMicros(at - 500),
					VisibleAt:      ids.EpochMicros(at - 500),
				},
				Reason:       consumerkey.DeadLetterTerm,
				DeliverCount: 1,
			}
			dlqKey, err := consumerkey.ConsumerDLQKey(cID, kt, ids.EpochMicros(at), evID)
			if err != nil {
				e.t.Fatal(err)
			}
			muts = append(muts, logentry.TablePut{Key: dlqKey, Value: consumerkey.EncodeConsumerDeadLetter(dl)})
			writes = append(writes, commitrequest.Point(dlqKey))
		}
		ageKey, err := consumerkey.ConsumerDLQAgeKey(cID, ids.EpochMicros(oldestAt), kt)
		if err != nil {
			e.t.Fatal(err)
		}
		muts = append(muts, logentry.TablePut{Key: ageKey, Value: []byte{}})
		writes = append(writes, commitrequest.Point(ageKey))

		ans, err := proc.committer.Commit(e.t.Context(), commitrequest.Request{
			Snapshot:           log.CommittedLSN(),
			Writes:             writes,
			Mutations:          muts,
			BaseCatalogVersion: ids.CatalogVersion(m.CatalogVersion()),
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			e.t.Fatalf("commit DLQ keys: ans=%+v err=%v", ans, err)
		}
		<-m.Views().Wait(ans.LSN)
		proc.waiter.Release(ans.Ticket)
	}

	commitDLQ(targetShard.proc, targetShard.log, targetShard.machine, streamID.ID, consumerID.ID)
	commitDLQ(e.ref, e.refEnv.log, e.refEnv.machine, refStreamID.ID, refConsumerID.ID)
}

// NoTenant ConsumerState per-tenant subranges (ConsumerTenantStateSpan,
// including ConsumerDLQSpan) live exclusively on shard_0. Reverse scans
// (ORDER BY dead_lettered_at DESC and prev_page_token) when dataShards are
// open must route exclusively to shard_0 instead of failing with INTERNAL,
// and forward scans must not touch shard_1..8.
func TestMultiViewRoutesNoTenantConsumerStateToGlobalOnly(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"),
		step("CREATE CONSUMER worker ON ev"),
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE STREAM tev (tn tk_string, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (tn)"),
		step("CREATE CONSUMER tworker ON tev"),
		step("CREATE TABLE items (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	sids := shardmap.DefaultDataShardIDs()
	t1 := byShard[sids[0]][0]
	e.execTenant(t1, step("INSERT INTO items (id) VALUES (1)"))
	e.execShared(step("EMIT INTO ev (type, payload) VALUES ('ping', X'')"))
	e.seedDLQEvents("ev", "worker", "", 4)
	e.seedDLQEvents("tev", "tworker", t1, 2)

	// 1. Reverse ORDER BY dead_lettered_at DESC with dataShards open via
	//    EXISTS over a Stream (pinnedStreamPage=true opens shard_0 and shard_1..8).
	const descSQL = "SELECT type, _dead_lettered_at FROM dead_letters(worker) WHERE EXISTS (SELECT 1 FROM ev) ORDER BY _dead_lettered_at DESC"
	descRef := &queryRows{}
	refTok1, err := e.ref.QueryPage(t.Context(), tenant.Key{}, descSQL, nil, 2, "", descRef)
	if err != nil {
		t.Fatalf("ref QueryPage DESC failed: %v", err)
	}
	e.resetCounters()
	descGot := &queryRows{}
	gotTok1, err := e.query.QueryPage(t.Context(), tenant.Key{}, descSQL, nil, 2, "", descGot)
	if err != nil {
		t.Fatalf("multi QueryPage DESC (NoTenant dead_letters with dataShards open) failed: %v", err)
	}
	if !reflect.DeepEqual(descGot.Rows, descRef.Rows) {
		t.Fatalf("DESC page 1 rows = %v, want %v", descGot.Rows, descRef.Rows)
	}
	if gotTok1.Next == "" || refTok1.Next == "" {
		t.Fatalf("DESC page 1 next token empty: got=%q ref=%q", gotTok1.Next, refTok1.Next)
	}

	// 2. Forward paginated walk + prev_page_token backward walk (which triggers
	//    ScanReverse on ConsumerDLQSpan(NoTenant)) with dataShards open.
	const ascSQL = "SELECT type, _dead_lettered_at FROM dead_letters(worker) WHERE EXISTS (SELECT 1 FROM ev) ORDER BY _dead_lettered_at ASC"
	p1 := &queryRows{}
	tok1, err := e.query.QueryPage(t.Context(), tenant.Key{}, ascSQL, nil, 2, "", p1)
	if err != nil {
		t.Fatalf("multi QueryPage ASC page 1 failed: %v", err)
	}
	p2 := &queryRows{}
	tok2, err := e.query.QueryPage(t.Context(), tenant.Key{}, ascSQL, nil, 2, tok1.Next, p2)
	if err != nil {
		t.Fatalf("multi QueryPage ASC page 2 failed: %v", err)
	}
	if tok2.Prev == "" {
		t.Fatal("ASC page 2 returned empty prev_page_token")
	}
	pBack := &queryRows{}
	if _, err := e.query.QueryPage(t.Context(), tenant.Key{}, ascSQL, nil, 2, tok2.Prev, pBack); err != nil {
		t.Fatalf("multi QueryPage prev_page_token (NoTenant dead_letters reverse scan) failed: %v", err)
	}
	if !reflect.DeepEqual(pBack.Rows, p1.Rows) {
		t.Fatalf("prev_page_token rows = %v, want page 1 rows %v", pBack.Rows, p1.Rows)
	}

	// 3. Direct MultiView routing: forward and reverse scans of NoTenant
	//    ConsumerState per-tenant submarks (ConsumerTenantStateSpan) must hit
	//    ONLY shard_0 (0 scans on shard_1..8), while shard-wide keys
	//    (ConsumerShardMeta, ConsumerDLQAgeSpan) still fan out across shard_0
	//    and shard_1..8.
	r := newRouting(t)
	global := r.e.router.global
	const consumerID = 77
	none := keyspace.NoTenant()
	dlqSpan, err := consumerkey.ConsumerDLQSpan(consumerID, none)
	if err != nil {
		t.Fatal(err)
	}
	tenantSpan, err := consumerkey.ConsumerTenantStateSpan(consumerID, none)
	if err != nil {
		t.Fatal(err)
	}
	dlqKey, err := consumerkey.ConsumerDLQKey(consumerID, none, 1000, [16]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	ageKey, err := consumerkey.ConsumerDLQAgeKey(consumerID, 1000, none)
	if err != nil {
		t.Fatal(err)
	}
	r.put(t, global, dlqKey, []byte("g"))
	r.put(t, global, ageKey, []byte("ga"))
	r.put(t, r.shA, ageKey, []byte("aa"))

	mv := r.multiView(t)
	for _, tc := range []struct {
		name string
		span keyspace.Span
	}{
		{"ConsumerDLQSpan(NoTenant)", dlqSpan},
		{"ConsumerTenantStateSpan(NoTenant)", tenantSpan},
	} {
		r.e.resetCounters()
		var got int
		if err := mv.SnapshotLookupRange(tc.span.Start, tc.span.End, func(_, _ []byte) error {
			got++
			return nil
		}); err != nil {
			t.Fatalf("forward Scan %s: %v", tc.name, err)
		}
		if got != 1 {
			t.Fatalf("forward Scan %s got %d keys, want 1", tc.name, got)
		}
		if global.scansCalled.Load() != 1 {
			t.Fatalf("forward Scan %s: shard_0 scansCalled = %d, want 1", tc.name, global.scansCalled.Load())
		}
		for _, sh := range r.e.router.dataShards {
			if n := sh.scansCalled.Load(); n != 0 {
				t.Fatalf("forward Scan %s: %s scansCalled = %d, want 0", tc.name, sh.id, n)
			}
		}

		r.e.resetCounters()
		got = 0
		if err := mv.SnapshotLookupRangeReverse(tc.span.Start, tc.span.End, func(_, _ []byte) error {
			got++
			return nil
		}); err != nil {
			t.Fatalf("ScanReverse %s: %v", tc.name, err)
		}
		if got != 1 {
			t.Fatalf("ScanReverse %s got %d keys, want 1", tc.name, got)
		}
	}

	// Shard-wide ConsumerDLQAgeSpan and ConsumerShardMeta still fan out.
	ageSpan := consumerkey.ConsumerDLQAgeSpan(consumerID)
	r.e.resetCounters()
	var ageCount int
	if err := mv.SnapshotLookupRange(ageSpan.Start, ageSpan.End, func(_, _ []byte) error {
		ageCount++
		return nil
	}); err != nil {
		t.Fatalf("Scan ConsumerDLQAgeSpan: %v", err)
	}
	if ageCount != 2 || global.scansCalled.Load() == 0 || r.shA.scansCalled.Load() == 0 {
		t.Fatalf("Scan ConsumerDLQAgeSpan: count=%d global=%d shA=%d, want 2 and scans on both", ageCount, global.scansCalled.Load(), r.shA.scansCalled.Load())
	}
}

// blobBytes is the size of the value of a row of newBlobsEnv. A merged scan
// leaves a value out of a chunk when the value is larger than
// multiview.ChunkBytes, and blobBytes is four times as large.
const blobBytes = 4 * multiview.ChunkBytes

// midScanBound is the most memory that a merged scan over the blobs of
// newBlobsEnv may hold at one time: one large row and its decoded copies.
// Eager multi-shard prefetch or buffering of the large values of the 8
// shards holds 8 rows or more.
const midScanBound = 13 * blobBytes / 2

// newBlobsEnv stores 2 rows of blobBytes in each of the 8 Data Shards. Each
// shard has its own bytes, so compression cannot hide the memory that a scan
// holds.
func newBlobsEnv(t *testing.T) *multiEnv {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE blobs (tn tk_string, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	for i, sid := range shardmap.DefaultDataShardIDs() {
		tn := byShard[sid][0]
		for r := range 2 {
			payload := strings.Repeat(string(byte('a'+i)), blobBytes)
			e.execTenant(tn, step("INSERT INTO blobs (id, body) VALUES ($p1, $p2)", i64(int64(r+1)), types.StringValue(payload)))
		}
	}
	for _, sh := range e.shards {
		if err := sh.machine.Checkpoint(); err != nil {
			t.Fatalf("checkpoint %s before baseline: %v", sh.id, err)
		}
	}
	return e
}

// scanHeldBytes returns the bytes in use whose allocation stack passes through
// the merged scan. The Data Shard stores run steps on their own goroutines
// during the scan, and these steps read large values too. A measure of the
// whole heap counts them; this measure does not. It also leaves out the
// blocks that the storage engine reads for the scan and keeps in its cache
// and its iterators: they are the memory of the store, which has bounds of
// its own. It needs runtime.MemProfileRate = 1, so that the profile records
// every allocation.
func scanHeldBytes(t *testing.T) uint64 {
	t.Helper()
	runtime.GC()
	runtime.GC()
	var recs []runtime.MemProfileRecord
	n, _ := runtime.MemProfile(nil, true)
	for {
		recs = make([]runtime.MemProfileRecord, n+64)
		var ok bool
		if n, ok = runtime.MemProfile(recs, true); ok {
			recs = recs[:n]
			break
		}
	}
	var held uint64
	for i := range recs {
		if b := recs[i].InUseBytes(); b > 0 && underMergedScan(recs[i].Stack()) {
			held += uint64(b)
		}
	}
	return held
}

// underMergedScan reports whether stack passes through the merged scan, and
// the function of this module that made the allocation is not one of the
// storage engine.
func underMergedScan(stack []uintptr) bool {
	frames := runtime.CallersFrames(stack)
	allocator := ""
	for {
		f, more := frames.Next()
		if allocator == "" && strings.HasPrefix(f.Function, "github.com/osmiadb/osmia/") {
			allocator = f.Function
			if strings.HasPrefix(allocator, "github.com/osmiadb/osmia/internal/storage/") {
				return false
			}
		}
		for _, name := range []string{
			"multiview.(*MultiView).scanMerged",
			"multiview.scanChunkFromSnap",
			"multiview.(*shardStream)",
		} {
			if strings.Contains(f.Function, name) {
				return true
			}
		}
		if !more {
			return false
		}
	}
}

// probeMergedScan streams every row of blobs through a multi-shard merged scan
// and returns the peak of scanHeldBytes over rows 1, 4, and 8. onRow runs for
// each row before the probe. Callers must remain non-parallel because
// runtime.MemProfileRate and runtime.MemProfile are process-global.
func probeMergedScan(t *testing.T, e *multiEnv, onRow func(row []types.Value)) (peak uint64, rows int) {
	t.Helper()
	prevRate := runtime.MemProfileRate
	runtime.MemProfileRate = 1
	defer func() { runtime.MemProfileRate = prevRate }()

	baseline := scanHeldBytes(t)
	probe := &callbackRows{
		onRow: func(row []types.Value) error {
			rows++
			onRow(row)
			if rows == 1 || rows == 4 || rows == 8 {
				if cur := scanHeldBytes(t); cur > baseline {
					peak = max(peak, cur-baseline)
				}
			}
			runtime.KeepAlive(row)
			return nil
		},
	}
	if err := e.query.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT tn, id, body FROM blobs", nil, probe); err != nil {
		t.Fatalf("streaming Query over the blobs of 8 shards failed: %v", err)
	}
	if want := 2 * len(shardmap.DefaultDataShardIDs()); rows != want {
		t.Fatalf("rows = %d, want %d", rows, want)
	}
	return peak, rows
}

// Layer 2 MidScanProbe for MultiView.scanMerged: streaming large rows across
// all 8 Data Shards must not amplify live heap via eager multi-shard chunk
// prefetching or buffering all 8 large values simultaneously in the merge heap.
// Another goroutine holds the memory of 10 rows during the probes, as the
// steps of the stores can, and the measure must not count it.
func TestMultiViewScanMergedMidScanProbeBoundedHeap(t *testing.T) {
	e := newBlobsEnv(t)

	grow, grown, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	other := testworkers.Start(1, func(int) error {
		<-grow
		held := make([]byte, 10*blobBytes)
		grown <- struct{}{}
		<-release
		runtime.KeepAlive(held)
		return nil
	})
	first := true
	peak, rows := probeMergedScan(t, e, func([]types.Value) {
		if first {
			first = false
			grow <- struct{}{}
			<-grown
		}
	})
	close(release)
	if err := other.Wait(); err != nil {
		t.Fatalf("other goroutine: %v", err)
	}

	t.Logf("MultiView.scanMerged MidScanProbe: rows=%d peakScanHeld=%d KiB (bound=%d KiB)", rows, peak>>10, midScanBound>>10)
	if peak > midScanBound {
		t.Fatalf("MultiView.scanMerged MidScanProbe scan held %d KiB, exceeds bound %d KiB (unbounded multi-shard chunk buffering/prefetch)", peak>>10, midScanBound>>10)
	}
}

// The probe of TestMultiViewScanMergedMidScanProbeBoundedHeap sees a buffer
// that grows without bound under the scan: here the row callback keeps every
// row.
func TestMultiViewScanMergedMidScanProbeSeesUnboundedBuffer(t *testing.T) {
	e := newBlobsEnv(t)
	var kept [][]types.Value
	peak, _ := probeMergedScan(t, e, func(row []types.Value) {
		kept = append(kept, slices.Clone(row))
	})
	runtime.KeepAlive(kept)
	t.Logf("MultiView.scanMerged MidScanProbe with kept rows: peakScanHeld=%d KiB (bound=%d KiB)", peak>>10, midScanBound>>10)
	if peak <= midScanBound {
		t.Fatalf("probe saw %d KiB with every row kept, want more than the bound %d KiB", peak>>10, midScanBound>>10)
	}
}

type callbackRows struct {
	onRow func([]types.Value) error
}

func (c *callbackRows) Columns([]exec.Column) error { return nil }
func (c *callbackRows) Row(v []types.Value) error   { return c.onRow(v) }

// countingRef is a Ref that counts its ReadIndex calls, and whose Check
// finds a write of a SHARED table after the snapshot moved times.
type countingRef struct {
	testRef
	reads atomic.Int32
	moved atomic.Int32
}

func (r *countingRef) ReadIndex(ctx context.Context) (logentry.LSN, error) {
	r.reads.Add(1)
	return r.testRef.ReadIndex(ctx)
}

func (r *countingRef) Check(snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	if r.moved.Add(-1) >= 0 {
		return commitrequest.Conflict, 0, true
	}
	return r.testRef.Check(snapshot, reads)
}

// A CROSS TENANT query that reads a SHARED table takes a snapshot g_1 of
// the projection of the SHARED tables, then the snapshot of each Data
// Shard, and then the position g_2 of the projection. When the Global
// Shard wrote a table that the query reads between g_1 and g_2, it takes
// every snapshot again from g_2 on. It reads the SHARED table from the
// projection, and opens no snapshot of the Global Shard.
func TestACrossTenantQueryOfASharedTableTakesItsSnapshotsAgainAfterAWrite(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED"),
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE items (tn tk_string, id INT64, plan INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	e.execShared(step("INSERT INTO plans (id, lim) VALUES (1, 10)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	for i, sid := range shardmap.DefaultDataShardIDs() {
		e.execTenant(byShard[sid][0], step(fmt.Sprintf("INSERT INTO items (id, plan) VALUES (%d, 1)", i+1)))
	}
	ref := &countingRef{testRef: e.query.sharedRefs.Ref().(testRef)}
	e.query.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
		IsTenantShard:     false,
		ShardID:           e.query.shardID,
		Barrier:           e.query.barrier,
		Ref:               ref,
		Snapshots:         e.query.snapshots,
		Catalogs:          e.query.catalogs,
		Now:               e.query.now,
		ReadLSN:           e.query.readLSN,
		ConfirmedSnapshot: e.query.confirmedSnapshot,
		SnapshotAt:        e.query.snapshot,
		CatchUpCatalog:    e.query.router.CatchUpCatalog,
		MinCatalogVersion: minCatalogVersion,
	})
	const sql = "CROSS TENANT SELECT i.id, (SELECT p.lim FROM plans AS p WHERE p.id = i.plan) FROM items AS i ORDER BY i.id"
	for _, moved := range []int32{0, 1} {
		ref.reads.Store(0)
		ref.moved.Store(moved)
		e.resetCounters()
		got, err := runQueryResult(t.Context(), e.query, tenant.Key{}, sql)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Rows) != shardmap.DefaultDataShards || got.Rows[0][1].AsInt64() != 10 {
			t.Fatalf("with %d writes between the snapshots, the query gives %v, want a row of each shard with the lim 10", moved, got.Rows)
		}
		if n := ref.reads.Load(); n != 2+moved {
			t.Errorf("with %d writes between the snapshots, the query took the position of the projection %d times, want %d", moved, n, 2+moved)
		}
		for _, sh := range e.router.dataShards {
			if n := sh.viewsOpened.Load(); n != 1+int64(moved) {
				t.Errorf("with %d writes between the snapshots, the query opened %d snapshots of %s, want %d", moved, n, sh.id, 1+moved)
			}
		}
		if n := e.router.global.viewsOpened.Load(); n != 0 {
			t.Errorf("the CROSS TENANT query opened %d snapshots of the Global Shard, want none", n)
		}
	}
}

// queryNow runs sql, whose first column is NOW(), and whose other columns
// are BOOL, and returns the NOW() of the first row. It fails t when a row
// has another NOW(), or a column that is not true.
func queryNow(t *testing.T, e *multiEnv, tn tenant.Key, sql string) time.Time {
	t.Helper()
	got, err := runQueryResult(t.Context(), e.query, tn, sql)
	if err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	if len(got.Rows) == 0 {
		t.Fatalf("query %q gives no row", sql)
	}
	now := got.Rows[0][0].AsTimestamp().Micros()
	for _, row := range got.Rows {
		if m := row[0].AsTimestamp().Micros(); m != now {
			t.Fatalf("query %q gives NOW() %v and %v in one result", sql, time.UnixMicro(now).UTC(), time.UnixMicro(m).UTC())
		}
		for i, v := range row[1:] {
			if !v.AsBool() {
				t.Errorf("query %q gives false in the column %d of the row %v", sql, i+2, row)
			}
		}
	}
	return time.UnixMicro(now).UTC()
}

// A Query without a tenant over Meta and the Global Shard takes its time
// from the clock of the Global Shard when that clock is ahead of the clock of
// Meta: NOW() is at or after the commit of each event that it reads.
func TestAQueryOverShardsTakesTheTimeOfTheGlobalShardWhenItIsAhead(t *testing.T) {
	global := &fixedClock{t0.Add(time.Hour)}
	e := newMultiEnvClocks(t, map[string]clock.Clock{string(shardmap.GlobalID): global})
	e.ddl(step("CREATE STREAM ev (n INT64)"))
	e.execShared(step("EMIT INTO ev (n) VALUES (1), (2)"))
	now := queryNow(t, e, tenant.Key{}, "SELECT NOW(), _emitted_at <= NOW(), _visible_at <= NOW() FROM ev")
	if leader := e.router.global.LeaderTime(); now.Before(leader) {
		t.Errorf("NOW() is %v, before the leader time %v of the Global Shard", now, leader)
	}
}

// A Query with a tenant over Meta and the Data Shard of the tenant takes its
// time from the clock of that shard when that clock is ahead of the clock of
// Meta.
func TestAQueryOverShardsTakesTheTimeOfTheTenantShardWhenItIsAhead(t *testing.T) {
	data := &fixedClock{t0.Add(time.Hour)}
	const sid = "shard_2"
	e := newMultiEnvClocks(t, map[string]clock.Clock{sid: data})
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE STREAM tev (tn tk_string, n INT64) TENANT KEY (tn)"))
	tnStr := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)[sid][0]
	e.execTenant(tnStr, step("EMIT INTO tev (n) VALUES (1), (2)"))
	tn, err := tkString(e.query, tnStr)
	if err != nil {
		t.Fatal(err)
	}
	now := queryNow(t, e, tn, "SELECT NOW(), _emitted_at <= NOW(), _visible_at <= NOW() FROM tev")
	if leader := e.router.byID[sid].LeaderTime(); now.Before(leader) {
		t.Errorf("NOW() is %v, before the leader time %v of the Data Shard %s", now, leader, sid)
	}
}

// A CROSS TENANT query over Data Shards whose clocks are ahead of the clock
// of Meta by different times takes the latest leader time of its snapshots
// in each row, also in an aggregate that runs on the views of ShardViews.
func TestACrossTenantQueryTakesTheLatestTimeOfItsShards(t *testing.T) {
	e := newMultiEnvClocks(t, map[string]clock.Clock{
		"shard_1": &fixedClock{t0.Add(time.Hour)},
		"shard_2": &fixedClock{t0.Add(2 * time.Hour)},
	})
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE items (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE STREAM tev (tn tk_string, n INT64) TENANT KEY (tn)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	var latest time.Time
	for i, sh := range e.router.dataShards {
		e.execTenant(byShard[ids.ShardID(sh.id)][0], step(fmt.Sprintf("INSERT INTO items (id) VALUES (%d)", i+1)), step("EMIT INTO tev (n) VALUES (1)"))
		if lt := sh.LeaderTime(); lt.After(latest) {
			latest = lt
		}
	}
	for _, sql := range []string{
		"CROSS TENANT SELECT NOW(), _emitted_at <= NOW(), _visible_at <= NOW() FROM tev",
		"CROSS TENANT SELECT NOW() FROM items",
		"CROSS TENANT SELECT MIN(NOW()), MAX(NOW()) = MIN(NOW()), COUNT(*) = 8 FROM items",
		"CROSS TENANT SELECT MIN(NOW()), MAX(NOW()) = MIN(NOW()) FROM items GROUP BY tn",
	} {
		if now := queryNow(t, e, tenant.Key{}, sql); !now.Equal(latest) {
			t.Errorf("query %q gives NOW() %v, want the latest leader time %v of the Data Shards", sql, now, latest)
		}
	}
}

// Each view of ShardViews has the time of the MultiView that returns it, so
// each shard of a CROSS TENANT query runs at one time.
func TestShardViewsHaveTheTimeOfTheirQuery(t *testing.T) {
	e := newMultiEnv(t)
	router := mvRouterAdapter{e.router}
	var snaps []*multiview.ShardSnap
	for _, sh := range router.DataShards() {
		sn, err := multiview.OpenShardSnapshot(t.Context(), sh)
		if err != nil {
			for _, open := range snaps {
				open.CloseView(multiview.ErrQueryEnded)
			}
			t.Fatal(err)
		}
		snaps = append(snaps, sn)
	}
	mv := multiview.Open(t.Context(), multiview.OpenConfig{
		Router:   router,
		Meta:     nil,
		Global:   nil,
		Shared:   nil,
		Data:     snaps,
		Cross:    true,
		Taken:    t0.Add(time.Hour),
		Catalogs: nil,
		Request:  account.NewRequest(t.Context(), tenant.Key{}, account.User),
	})
	t.Cleanup(func() { _ = mv.Close() })
	views := mv.ShardViews()
	if len(views) != len(snaps) {
		t.Fatalf("ShardViews gives %d views, want %d", len(views), len(snaps))
	}
	for i, v := range views {
		if got := v.Txn.Time(); !got.Equal(mv.Time()) {
			t.Errorf("the view of %s has the time %v, want the time %v of the query", snaps[i].ID(), got, mv.Time())
		}
	}
}
