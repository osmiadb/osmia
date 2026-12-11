package queryprocessor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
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
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/kv"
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

func (s *instrumentedShard) ID() string            { return s.id }
func (s *instrumentedShard) Storage() Storage      { return instrumentedStorage{s: s} }
func (s *instrumentedShard) Journal() Journal      { return s.log }
func (s *instrumentedShard) LeaderTime() time.Time { return s.clock.Now() }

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
		return nil, stateStopped()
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
		return 0, stateStopped()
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

func (v *instrumentedView) Cursor() (txn.Cursor, error) {
	c, err := v.View.Cursor()
	if err != nil {
		return nil, err
	}
	return &instrumentedCursor{c: c, s: v.s}, nil
}

type instrumentedCursor struct {
	c txn.Cursor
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
	shardIDs   []string
}

type multiRouter struct {
	meta         *instrumentedShard
	global       *instrumentedShard
	dataShards   []*instrumentedShard
	byID         map[string]*instrumentedShard
	placement    shardmap.Map
	catchUpErr   error
	catchUpCalls []catchUpCall
	onCatchUp    func(ctx context.Context) error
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

func (r *multiRouter) ShardForTenant(tenantID string) (Shard, error) {
	id := r.placement.ShardForTenant(tenantID)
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
		return 0, stateStopped()
	}
	defer func() { _ = v.Close() }()
	return v.CatalogVersion(), nil
}

func (r *multiRouter) CatchUpCatalog(ctx context.Context, minVersion logentry.LSN, shardIDs ...string) error {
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
		return futureCatalogVersionError(minVersion, committed)
	}
	return nil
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
}

func openShardNode(t testing.TB, id string, clk clock.Clock, m testMetrics, catalogs *catalog.Versions) *instrumentedShard {
	t.Helper()
	machine, err := openStateMachine(vfs.NewMem(), "state_"+id, clock.Real{}, backgroundtest.New(t, clock.Real{}))
	if err != nil {
		t.Fatalf("open state machine %s: %v", id, err)
	}
	log := &recordingLog{Log: mem.New()}
	run := journaltest.Start(t.Context(), log, machine)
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
		ObjectIDs:  highest,
		Metrics:    m,
		ReadChunk:  ReadChunk(state),
		ReadRange:  readRange(state),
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

// testColumnarAlters computes the logentry.ColumnarAlterTable mutations for any
// existing Append-Only table altered by descriptor TablePuts in mutations,
// matching internal/node/columnar.go so standalone queryprocessor harnesses
// update the Columnar Store's per-part OriginDefault and dropped-column layouts.
func testColumnarAlters(views *statemachine.Views, mutations []logentry.Mutation) ([]logentry.Mutation, error) {
	var v *statemachine.View
	defer func() {
		if v != nil {
			_ = v.Close()
		}
	}()
	var out []logentry.Mutation
	for _, m := range mutations {
		put, ok := m.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.Descriptor.Tag()) {
			continue
		}
		id, err := catalog.DecodeDescriptorKey(put.Key)
		if err != nil {
			return nil, err
		}
		d, err := catalog.DecodeDescriptor(id, put.Value)
		if err != nil {
			return nil, err
		}
		def, ok := d.(*catalog.Table)
		if !ok || !def.AppendOnly {
			continue
		}
		if v == nil {
			if v, err = views.View(); err != nil {
				return nil, err
			}
		}
		value, found, err := v.Get(put.Key)
		if err != nil || !found {
			if err != nil {
				return nil, err
			}
			continue
		}
		before, err := catalog.DecodeDescriptor(id, value)
		if err != nil {
			return nil, err
		}
		old, ok := before.(*catalog.Table)
		if !ok {
			continue
		}
		a, err := testColumnarAlter(old, def)
		if err != nil {
			return nil, err
		}
		was, err := testColumnarAlter(old, old)
		if err != nil {
			return nil, err
		}
		if len(a.DroppedColumnIDs) == 0 && reflect.DeepEqual(a.Columns, was.Columns) {
			continue
		}
		out = append(out, a)
	}
	return out, nil
}

func testColumnarAlter(old, def *catalog.Table) (logentry.ColumnarAlterTable, error) {
	a := logentry.ColumnarAlterTable{TableID: uint64(def.ID)}
	for _, c := range txn.ColumnarColumns(def) {
		col := logentry.ColumnarAlterColumn{ColumnID: c.ColumnID, Kind: c.Kind, Scale: c.Scale, Indexed: c.Indexed}
		pos, _ := def.ColumnIndex(catalog.ColumnID(c.ColumnID))
		if b := def.Columns[pos].OriginDefault; len(b) > 0 {
			header, n := binary.Uvarint(b)
			if n <= 0 || header == 0 || header-1 != uint64(len(b)-n) {
				return logentry.ColumnarAlterTable{}, fmt.Errorf("invalid origin default payload for column %d of table %d", c.ColumnID, def.ID)
			}
			col.HasOriginDefault, col.OriginDefault = true, b[n:]
		}
		a.Columns = append(a.Columns, col)
	}
	for _, c := range old.Columns {
		if _, found := def.ColumnIndex(c.ID); !found {
			a.DroppedColumnIDs = append(a.DroppedColumnIDs, uint32(c.ID))
		}
	}
	slices.Sort(a.DroppedColumnIDs)
	return a, nil
}

// columnarAlterAdjudicator attaches logentry.ColumnarAlterTable mutations when
// a single-shard test Processor commits catalog changes on Append-Only tables.
type columnarAlterAdjudicator struct {
	Adjudicator
	views *statemachine.Views
}

func (a *columnarAlterAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if req.ChangesCatalog && a.views != nil {
		alters, err := testColumnarAlters(a.views, req.Mutations)
		if err != nil {
			return commitrequest.Answer{}, err
		}
		if len(alters) > 0 {
			req.Mutations = slices.Concat(req.Mutations, alters)
		}
	}
	return a.Adjudicator.Commit(ctx, req)
}

func newMultiEnv(t testing.TB) *multiEnv {
	t.Helper()
	clk := &fixedClock{t0}
	m := newRecordedMetrics()
	catalogs := catalog.NewVersions()

	meta := openShardNode(t, shardmap.MetaID, clk, nil, catalogs)
	global := openShardNode(t, shardmap.GlobalID, clk, nil, nil)
	dataIDs := shardmap.DefaultDataShardIDs()
	dataShards := make([]*instrumentedShard, len(dataIDs))
	byID := map[string]*instrumentedShard{
		shardmap.MetaID:   meta,
		shardmap.GlobalID: global,
	}
	allShards := []*instrumentedShard{meta, global}
	for i, id := range dataIDs {
		sh := openShardNode(t, id, clk, nil, nil)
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
	ref.adj = &columnarAlterAdjudicator{Adjudicator: ref.adj, views: refEnv.machine.Views()}

	// Build a query Processor wired to Meta + multiRouter + shared Catalogs.
	qProc, err := Start(t.Context(), Config{
		Storage:     instrumentedStorage{meta},
		Journal:     meta.log,
		Adjudicator: &testAdjudicator{Adjudicator: meta.adj},
		Clock:       clk,
		Metrics:     m,
		Router:      router,
		Catalogs:    catalogs,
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
	}
}

func (e *multiEnv) resetCounters() {
	for _, s := range e.shards {
		s.resetCounters()
	}
}

func (e *multiEnv) ddl(steps ...Step) {
	e.t.Helper()
	if _, err := e.query.ExecuteTx(e.t.Context(), tenant.ID{}, steps, nil, nil); err != nil {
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
		alters, err := testColumnarAlters(s.machine.Views(), ent.Mutations)
		if err != nil {
			e.t.Fatalf("shard %s columnar alters for DDL %d: %v", s.id, metaLSN, err)
		}
		ans, err := s.adj.Commit(e.t.Context(), commitrequest.Request{
			Snapshot:       s.log.CommittedLSN(),
			Writes:         writes,
			Mutations:      slices.Concat(ent.Mutations, alters),
			Catalog:        s.machine.CatalogVersion(),
			ChangesCatalog: true,
			CatalogVersion: metaLSN,
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			e.t.Fatalf("shard %s sync DDL %d = (%+v, %v)", s.id, metaLSN, ans, err)
		}
		<-s.machine.Views().Wait(ans.LSN)
		s.adj.Release(ans.LSN)
	}
	if _, err := e.ref.ExecuteTx(e.t.Context(), tenant.ID{}, steps, nil, nil); err != nil {
		e.t.Fatalf("ref ExecuteTx DDL: %v", err)
	}
}

func (e *multiEnv) execShared(steps ...Step) {
	e.t.Helper()
	if _, err := e.router.global.proc.ExecuteTx(e.t.Context(), tenant.ID{}, steps, nil, nil); err != nil {
		e.t.Fatalf("shard_0 ExecuteTx: %v", err)
	}
	if _, err := e.ref.ExecuteTx(e.t.Context(), tenant.ID{}, steps, nil, nil); err != nil {
		e.t.Fatalf("ref ExecuteTx: %v", err)
	}
}

func (e *multiEnv) execTenant(tnStr string, steps ...Step) {
	e.t.Helper()
	tn, err := tenant.Parse(tnStr, "test tenant")
	if err != nil {
		e.t.Fatal(err)
	}
	sh, err := e.router.ShardForTenant(tnStr)
	if err != nil {
		e.t.Fatal(err)
	}
	inst := sh.(*instrumentedShard)
	if _, err := inst.proc.ExecuteTx(e.t.Context(), tn, steps, nil, nil); err != nil {
		e.t.Fatalf("shard %s ExecuteTx(%q): %v", inst.id, tnStr, err)
	}
	if _, err := e.ref.ExecuteTx(e.t.Context(), tn, steps, nil, nil); err != nil {
		e.t.Fatalf("ref ExecuteTx(%q): %v", tnStr, err)
	}
}

// tenantsAcrossAllDataShards picks countPerShard distinct tenant IDs mapped to
// each of the 8 Data Shards in placement.
func tenantsAcrossAllDataShards(placement shardmap.Map, countPerShard int) map[string][]string {
	got := map[string][]string{}
	need := shardmap.DefaultDataShards * countPerShard
	have := 0
	for i := 0; have < need; i++ {
		id := fmt.Sprintf("tn_%04d", i)
		sid := placement.ShardForTenant(id)
		if len(got[sid]) < countPerShard {
			got[sid] = append(got[sid], id)
			have++
		}
	}
	return got
}

func runQueryResult(ctx context.Context, p *Processor, tn tenant.ID, sql string, params ...types.Value) (exec.Result, error) {
	res := &queryRows{Result: exec.Result{Rows: [][]types.Value{}}}
	err := p.Query(ctx, tn, sql, params, res)
	return res.Result, err
}

func assertSameQuery(t *testing.T, e *multiEnv, sql string, params ...types.Value) exec.Result {
	t.Helper()
	got, err := runQueryResult(t.Context(), e.query, tenant.ID{}, sql, params...)
	if err != nil {
		t.Fatalf("multi query %q failed: %v", sql, err)
	}
	want, err := runQueryResult(t.Context(), e.ref, tenant.ID{}, sql, params...)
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
		step("CREATE TABLE plans (id INT64, name STRING, tier INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE plan_notes (id INT64, plan_id INT64, note STRING, PRIMARY KEY (id), LINK plan (plan_id) TO plans)"),
		step("CREATE TABLE users (tn STRING, id INT64, name STRING, plan_id INT64, mgr_id Nullable(INT64), score INT64, TENANT KEY (tn), PRIMARY KEY (id), INDEX (score), LINK mgr (mgr_id) TO users)"),
	)

	e.execShared(
		step("INSERT INTO plans (id, name, tier) VALUES (1, 'free', 0), (2, 'pro', 10), (3, 'ent', 20)"),
		step("INSERT INTO plan_notes (id, plan_id, note) VALUES (1, 2, 'popular')"),
	)

	byShard := tenantsAcrossAllDataShards(e.router.placement, 2)
	allTenants := make([]string, 0, 17)
	for _, sid := range shardmap.DefaultDataShardIDs() {
		allTenants = append(allTenants, byShard[sid]...)
	}
	// Pin one tenant explicitly to shard_3 to verify pinned ShardMap routing.
	pinnedTenant := "pinned_vip"
	e.router.placement.Pins = map[string]string{pinnedTenant: "shard_3"}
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
	assertSameQuery(t, e, "SELECT tn, id, name, score FROM users")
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
		"SELECT u.tn, u.id, (SELECT p.name FROM plans AS p WHERE p.id = u.plan_id) AS plan_name, (SELECT p.tier FROM plans AS p WHERE p.id = u.plan_id) AS tier FROM users AS u ORDER BY u.tn, u.id",
		"SELECT p.id, p.name, (SELECT COUNT(*) FROM users AS u WHERE u.plan_id = p.id) AS user_count FROM plans AS p ORDER BY p.id",
		"SELECT u.tn, u.id FROM users AS u WHERE EXISTS (SELECT 1 FROM plans AS p WHERE p.id = u.plan_id AND p.tier >= 10) ORDER BY u.tn, u.id",
		"SELECT pn.id, pn.plan.name, pn.note FROM plan_notes AS pn ORDER BY pn.id",
		"SELECT score, COUNT(*), SUM(id) FROM users GROUP BY score HAVING COUNT(*) > 1 ORDER BY score",
		"SELECT DISTINCT score FROM users ORDER BY score DESC",
		"SELECT tn, id, score FROM users ORDER BY score DESC, id ASC LIMIT 5",
		"SELECT u.id, u.mgr.name, u.mgr.mgr.name FROM users AS u ORDER BY u.tn, u.id",
		"SELECT id FROM users WHERE plan_id IN (SELECT id FROM plans WHERE tier >= 10) ORDER BY tn, id",
		"SELECT id FROM users WHERE score IN (SELECT score FROM users WHERE id = 33) ORDER BY tn, id",
		"SELECT p.id, ARRAY(SELECT u.id FROM users AS u WHERE u.plan_id = p.id ORDER BY u.id) FROM plans AS p ORDER BY p.id",
		"WITH high AS (SELECT id, score FROM users WHERE score >= 4) SELECT id, score FROM high ORDER BY id",
		"SELECT id, name FROM plans UNION ALL SELECT id, name FROM users ORDER BY id, name",
		"SELECT schema_name, built_in FROM system.schemas ORDER BY schema_name",
		"SELECT schema_name, table_name, column_name FROM system.columns ORDER BY schema_name, table_name, ordinal_position",
		"SELECT schema_name, table_name, column_name FROM system.indexes ORDER BY schema_name, table_name, column_name",
		"SELECT schema_name, table_name, constraint_name FROM system.constraints ORDER BY schema_name, table_name, constraint_name",
		"SELECT schema_name, table_name, tenant_column, row_count, size_bytes FROM system.tables ORDER BY schema_name, table_name",
		"SELECT schema_name, table_name, tenant, row_count, size_bytes FROM system.table_tenants ORDER BY schema_name, table_name, tenant",
	}
	for _, sql := range queries {
		assertSameQuery(t, e, sql)
	}

	// 4. O(1) REF path routing: following mgr.mgr on a single row belonging to
	// targetTn (shard_2) performs the REF hops on ONLY shard_2, with zero extra
	// REF hop scans on sibling Data Shards.
	e.resetCounters()
	gotPath := assertSameQuery(t, e, "SELECT u.id, u.mgr.name, u.mgr.mgr.name FROM users AS u WHERE u.id = ? AND u.tn = ?", i64(targetID), types.StringValue(targetTn))
	if len(gotPath.Rows) != 1 || gotPath.Rows[0][1].AsString() != "u_2_2" || gotPath.Rows[0][2].AsString() != "u_2_1" {
		t.Fatalf("REF path result = %v, want [[33, 'u_2_2', 'u_2_1']]", gotPath.Rows)
	}
	if got := e.router.byID["shard_2"].scansCalled.Load(); got != 3 {
		t.Errorf("shard_2 scansCalled = %d, want 3 (1 table scan + 2 O(1) REF hops)", got)
	}
	for _, sid := range []string{"shard_1", "shard_3", "shard_4", "shard_5", "shard_6", "shard_7", "shard_8"} {
		if got := e.router.byID[sid].scansCalled.Load(); got != 1 {
			t.Errorf("%s scansCalled = %d, want 1 (table scan only, 0 REF hop scans)", sid, got)
		}
	}

	// 5. Single-tenant Query routes in O(1) to ONLY ShardForTenant(pinnedTenant).
	e.resetCounters()
	ptn, _ := tenant.Parse(pinnedTenant, "pinned")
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

	// 6. system.tables inside a single-shard ExecuteTx on shard_0 aggregates
	// sizes across shard_0 (including uncommitted local writes) and shard_1..shard_8.
	shard0TxProc, err := Start(t.Context(), Config{
		Storage:     instrumentedStorage{e.router.global},
		Journal:     e.router.global.log,
		Adjudicator: &testAdjudicator{Adjudicator: e.router.global.adj},
		Clock:       e.clock,
		Router:      e.router,
		Catalogs:    e.catalogs,
	})
	if err != nil {
		t.Fatalf("start shard0TxProc: %v", err)
	}
	txRes, err := shard0TxProc.ExecuteTx(t.Context(), tenant.ID{}, []Step{
		step("INSERT INTO plans (id, name, tier) VALUES (4, 'uncommitted_check', 30)"),
		step("SELECT schema_name, table_name, row_count, size_bytes FROM system.tables ORDER BY schema_name, table_name"),
	}, nil, nil)
	if err != nil {
		t.Fatalf("single-shard ExecuteTx system.tables: %v", err)
	}
	refTxRes, err := e.ref.ExecuteTx(t.Context(), tenant.ID{}, []Step{
		step("INSERT INTO plans (id, name, tier) VALUES (4, 'uncommitted_check', 30)"),
		step("SELECT schema_name, table_name, row_count, size_bytes FROM system.tables ORDER BY schema_name, table_name"),
	}, nil, nil)
	if err != nil {
		t.Fatalf("ref ExecuteTx system.tables: %v", err)
	}
	if !reflect.DeepEqual(txRes[1].Rows, refTxRes[1].Rows) {
		t.Errorf("single-shard ExecuteTx system.tables = %v, want %v", txRes[1].Rows, refTxRes[1].Rows)
	}

	// 7. system.cluster and system.shards remain UNIMPLEMENTED.
	for _, view := range []string{"system.cluster", "system.shards"} {
		_, err := runQueryResult(t.Context(), e.query, tenant.ID{}, "SELECT * FROM "+view)
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.Unimplemented {
			t.Errorf("SELECT * FROM %s = %v, want UNIMPLEMENTED", view, err)
		}
	}
}

func populateMultiItems(e *multiEnv, rowsPerShard int) map[string][]string {
	e.t.Helper()
	e.ddl(step("CREATE TABLE items (tn STRING, id INT64, body STRING, TENANT KEY (tn), PRIMARY KEY (id))"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, 1)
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
	got := assertSameQuery(t, e, "SELECT tn, id FROM items LIMIT 5")
	if len(got.Rows) != 5 {
		t.Fatalf("LIMIT 5 returned %d rows, want 5", len(got.Rows))
	}
	const maxKeysPerShard = int64(2 * (queryChunkKeys + 1))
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
	err := e.query.Query(qctx, tenant.ID{}, "SELECT tn, id FROM items", nil, stoppedOut)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("canceled mid-stream Query = %v, want context.Canceled", err)
	}
	if stoppedOut.count != 3 {
		t.Errorf("canceled Query delivered %d rows, want 3", stoppedOut.count)
	}

	// Byte-bounded chunk check (> 256 KiB per shard in < 1024 keys).
	e.ddl(step("CREATE TABLE wide (tn STRING, id INT64, payload STRING, TENANT KEY (tn), PRIMARY KEY (id))"))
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
			fmt.Fprintf(&b, "(%d, ?)", k)
			params = append(params, types.StringValue(pad))
		}
		e.execTenant(tn, step(b.String(), params...))
	}
	assertSameQuery(t, e, "SELECT tn, id FROM wide")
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
		if err := e.query.Query(t.Context(), tenant.ID{}, "SELECT tn, id FROM items LIMIT 5", nil, out); err != nil {
			t.Fatalf("LIMIT 5 query failed: %v", err)
		}
		if len(out.Rows) != 5 {
			t.Fatalf("LIMIT 5 returned %d rows, want 5", len(out.Rows))
		}
		const maxKeysPerShard = int64(2 * (queryChunkKeys + 1))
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
	e.ddl(step("CREATE TABLE big (tn STRING, id INT64, payload STRING, TENANT KEY (tn), PRIMARY KEY (id))"))

	byShard := tenantsAcrossAllDataShards(e.router.placement, 1)
	sids := shardmap.DefaultDataShardIDs()

	// Insert 7 rows of ~8 KiB across shards 1..7, then size row 8 on shard_8 so
	// ORDER BY id holds exactly the budget, and so the limit, across both
	// MultiView and ref.
	chunk := strings.Repeat("m", (8<<10)-512)
	for i := range 7 {
		e.execTenant(byShard[sids[i]][0], step("INSERT INTO big (id, payload) VALUES (?, ?)", i64(int64(i+1)), types.StringValue(chunk)))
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
		usedMem += access.SortRowOverhead + access.ValueSlotBytes +
			access.ValuesMemorySize([]types.Value{
				types.StringValue(tn),
				types.Int64Value(int64(i + 1)),
				types.StringValue(chunk),
			})
	}
	row8Base := access.SortRowOverhead + access.ValueSlotBytes +
		access.ValuesMemorySize([]types.Value{
			types.StringValue(probeTn),
			types.Int64Value(8),
			types.StringValue(""),
		})
	payloadLen := budget - usedMem - row8Base
	e.execTenant(probeTn, step("UPDATE big SET payload = ? WHERE id = 8", types.StringValue(strings.Repeat("m", payloadLen))))

	// ORDER BY at exactly the limit succeeds on both MultiView and ref.
	assertSameQuery(t, e, "SELECT id FROM big ORDER BY id")

	// Add 1 byte -> ORDER BY fails with SIZE_LIMIT_EXCEEDED (statement_memory) on both.
	e.execTenant(probeTn, step("UPDATE big SET payload = ? WHERE id = 8", types.StringValue(strings.Repeat("m", payloadLen+1))))
	for _, pair := range []struct {
		name string
		p    *Processor
	}{{"multi", e.query}, {"ref", e.ref}} {
		_, err := runQueryResult(t.Context(), pair.p, tenant.ID{}, "SELECT id FROM big ORDER BY id")
		wantLimit(t, pair.name+" ORDER BY limit+1", err, reasons.SizeLimitExceeded, "statement_memory")
	}

	// Also verify GROUP BY, DISTINCT, IN (<query>), and ARRAY(<query>) exceed
	// statement_memory identically across both MultiView and single store when
	// holding more than the budget of distinct/grouped/array values across the
	// 8 shards.
	e.ddl(step("CREATE TABLE vals (tn STRING, id INT64, v STRING, TENANT KEY (tn), PRIMARY KEY (id))"))
	valChunk := strings.Repeat("v", 9<<10)
	for i := range 8 {
		e.execTenant(byShard[sids[i]][0], step("INSERT INTO vals (id, v) VALUES (?, ?)", i64(int64(i+1)), types.StringValue(fmt.Sprintf("%d_%s", i, valChunk))))
	}
	for _, sql := range []string{
		"SELECT v FROM vals GROUP BY v",
		"SELECT DISTINCT v FROM vals",
		"SELECT id FROM vals WHERE v IN (SELECT v FROM vals)",
		"SELECT ARRAY(SELECT v FROM vals ORDER BY v)",
	} {
		for _, pair := range []struct {
			name string
			p    *Processor
		}{{"multi", e.query}, {"ref", e.ref}} {
			_, err := runQueryResult(t.Context(), pair.p, tenant.ID{}, sql)
			wantLimit(t, pair.name+" "+sql, err, reasons.SizeLimitExceeded, "statement_memory")
		}
	}
}

func TestMultiViewMetricsAndInFlightSlots(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TABLE shared_m (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE tenant_m (tn STRING, id INT64, TENANT KEY (tn), PRIMARY KEY (id))"),
	)
	e.execShared(step("INSERT INTO shared_m (id) VALUES (1)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, 1)
	for _, sid := range shardmap.DefaultDataShardIDs() {
		e.execTenant(byShard[sid][0], step("INSERT INTO tenant_m (id) VALUES (1)"))
	}

	// Check active count == 1 in osmia_queries_active{kind="QUERY"} and per-shard
	// inFlight == 1 on accessed shards (0 on unaccessed shard_0) mid-query.
	obs := &inspectInFlight{e: e}
	if err := e.query.Query(t.Context(), tenant.ID{}, "SELECT tn, id FROM tenant_m", nil, obs); err != nil {
		t.Fatalf("Query tenant_m: %v", err)
	}
	if obs.seenActive != 1 {
		t.Errorf("osmia_queries_active{kind=QUERY} mid-query = %d, want 1", obs.seenActive)
	}
	if obs.seenGlobal != 0 {
		t.Errorf("shard_0 inFlight during TENANT KEY query = %d, want 0", obs.seenGlobal)
	}
	for _, sid := range shardmap.DefaultDataShardIDs() {
		if obs.seenData[sid] != 1 {
			t.Errorf("%s inFlight during TENANT KEY query = %d, want 1", sid, obs.seenData[sid])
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
	_, err = runQueryResult(t.Context(), e.query, tenant.ID{}, "SELECT tn, id FROM tenant_m")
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

func TestCatalogCatchUpHookAndExecuteTxMeta(t *testing.T) {
	e := newMultiEnv(t)
	_, meta, err := e.query.ExecuteTxMeta(t.Context(), tenant.ID{}, []Step{
		step("CREATE TABLE t1 (id INT64, PRIMARY KEY (id))"),
	}, nil, nil)
	if err != nil {
		t.Fatalf("ExecuteTxMeta DDL: %v", err)
	}
	if !meta.DDL || meta.CatalogVersion == 0 {
		t.Fatalf("DDL meta = %+v, want DDL=true and non-zero CatalogVersion", meta)
	}
	v1 := uint64(meta.CatalogVersion)

	// IF NOT EXISTS no-op DDL still returns DDL=true and current CatalogVersion.
	_, noopMeta, err := e.query.ExecuteTxMeta(t.Context(), tenant.ID{}, []Step{
		step("CREATE TABLE IF NOT EXISTS t1 (id INT64, PRIMARY KEY (id))"),
	}, nil, nil)
	if err != nil {
		t.Fatalf("ExecuteTxMeta no-op DDL: %v", err)
	}
	if !noopMeta.DDL || noopMeta.CatalogVersion != meta.CatalogVersion {
		t.Fatalf("no-op DDL meta = %+v, want DDL=true CatalogVersion=%d", noopMeta, meta.CatalogVersion)
	}

	// Non-DDL ExecuteTx returns DDL=false.
	_, dmlMeta, err := e.router.global.proc.ExecuteTxMeta(t.Context(), tenant.ID{}, []Step{
		step("SELECT * FROM system.schemas"),
	}, nil, nil)
	if err != nil || dmlMeta.DDL {
		t.Fatalf("non-DDL ExecuteTxMeta = (%+v, %v), want DDL=false", dmlMeta, err)
	}

	// CatchUpCatalog receives minCatalogVersion and only the shards accessed by Query.
	e.router.catchUpCalls = nil
	ctx := WithMinCatalogVersion(t.Context(), v1)
	if _, err := runQueryResult(ctx, e.query, tenant.ID{}, "SELECT id FROM t1"); err != nil {
		t.Fatalf("Query with minCatalogVersion: %v", err)
	}
	if len(e.router.catchUpCalls) != 1 || e.router.catchUpCalls[0].minVersion != logentry.LSN(v1) || !slices.Equal(e.router.catchUpCalls[0].shardIDs, []string{shardmap.GlobalID}) {
		t.Errorf("catchUpCalls = %+v, want [{%d [%s]}]", e.router.catchUpCalls, v1, shardmap.GlobalID)
	}

	// Future version is rejected with INVALID_VALUE before snapshot open.
	e.resetCounters()
	futureCtx := WithMinCatalogVersion(t.Context(), v1+100)
	_, err = runQueryResult(futureCtx, e.query, tenant.ID{}, "SELECT id FROM t1")
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.InvalidValue {
		t.Errorf("future minCatalogVersion Query = %v, want INVALID_VALUE", err)
	}
	if e.router.global.viewsOpened.Load() != 0 {
		t.Errorf("future minCatalogVersion opened %d shard_0 views, want 0", e.router.global.viewsOpened.Load())
	}

	// Unreachable Meta returns LEADER_UNAVAILABLE.
	e.router.meta.stopped.Store(true)
	_, err = runQueryResult(ctx, e.query, tenant.ID{}, "SELECT id FROM t1")
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.LeaderUnavailable {
		t.Errorf("stopped Meta Query = %v, want LEADER_UNAVAILABLE", err)
	}
	e.router.meta.stopped.Store(false)

	// Verify ExecuteTxMeta idempotent replay still returns Meta's current catalog version.
	key := &Idempotency{
		Key:      "ddl-replay-k1",
		TTL:      time.Minute,
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	_, firstMeta, err := e.query.ExecuteTxMeta(t.Context(), tenant.ID{}, []Step{
		step("CREATE TABLE t2 (id INT64, PRIMARY KEY (id))"),
	}, nil, key)
	if err != nil || !firstMeta.DDL || firstMeta.CatalogVersion <= meta.CatalogVersion {
		t.Fatalf("first idempotent DDL = (%+v, %v), want newer CatalogVersion > %d", firstMeta, err, meta.CatalogVersion)
	}
	_, advanceMeta, err := e.query.ExecuteTxMeta(t.Context(), tenant.ID{}, []Step{
		step("CREATE TABLE t3 (id INT64, PRIMARY KEY (id))"),
	}, nil, nil)
	if err != nil || advanceMeta.CatalogVersion <= firstMeta.CatalogVersion {
		t.Fatalf("advance DDL = (%+v, %v)", advanceMeta, err)
	}
	var replayed bool
	key.Replay = func([]byte) error { replayed = true; return nil }
	_, replayMeta, err := e.query.ExecuteTxMeta(t.Context(), tenant.ID{}, []Step{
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
		if _, err := e.query.ExecuteTx(ctx, tenant.ID{}, []Step{step("DROP TABLE d0")}, nil, nil); err != nil {
			return err
		}
		if _, err := e.router.global.proc.ExecuteTx(ctx, tenant.ID{}, []Step{step("DROP TABLE d0")}, nil, nil); err != nil {
			return err
		}
		return nil
	}

	got, err := runQueryResult(t.Context(), e.query, tenant.ID{}, "SELECT * FROM d0 WHERE k >= 2 AND k < 5")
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
}

// newRouting creates the tables shared_tbl and tenant_tbl, and picks the
// tenants.
func newRouting(t *testing.T) *routing {
	t.Helper()
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TABLE shared_tbl (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE tenant_tbl (tid STRING, id INT64, TENANT KEY (tid), PRIMARY KEY (id))"),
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
	e.catalogs.Release(metaCatVer)
	if err := metaView.Close(); err != nil {
		t.Fatal(err)
	}
	r := &routing{e: e, catalog: metaCatLSN, sharedID: uint64(sharedTarget.ID), tenantID: uint64(tenantTarget.ID)}

	// Pick two tenants that land on distinct Data Shards.
	r.tA = "tenant-a"
	shA, err := e.router.ShardForTenant(r.tA)
	if err != nil {
		t.Fatal(err)
	}
	r.shA = shA.(*instrumentedShard)
	for i := range 100 {
		cand := fmt.Sprintf("tenant-b-%d", i)
		sh, err := e.router.ShardForTenant(cand)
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
		Snapshot:  sh.log.CommittedLSN(),
		Catalog:   r.catalog,
		Writes:    []commitrequest.Range{commitrequest.Point(key)},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: key, Value: val}},
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("put on %s = %+v, %v", sh.id, ans, err)
	}
	sh.adj.Release(ans.LSN)
	<-sh.machine.Views().Wait(ans.LSN)
}

// putOwn writes value at key into the KV Store of the shard sh directly. The
// State Machine writes the keys of the parts and of the tombstones of the
// Columnar Store itself, and refuses an entry that writes one, so a test of
// the routing of reads puts them there.
func putOwn(t *testing.T, sh *instrumentedShard, key, value []byte) {
	t.Helper()
	tables, _ := sh.machine.Layers()
	var b kv.Batch
	b.Set(key, value)
	if err := tables.Write(&b); err != nil {
		t.Fatalf("write %x on %s: %v", key, sh.id, err)
	}
}

// multiView opens a MultiView covering Meta, Shard 0, and all Data Shards,
// which the test closes at its end.
func (r *routing) multiView(t *testing.T) *MultiView {
	t.Helper()
	e := r.e
	metaSnap, err := openShardSnapshot(t.Context(), e.router.Meta())
	if err != nil {
		t.Fatal(err)
	}
	globalSnap, err := openShardSnapshot(t.Context(), e.router.Global())
	if err != nil {
		metaSnap.closeView(errQueryEnded)
		t.Fatal(err)
	}
	qctx, qcancel := context.WithCancel(t.Context())
	mv := &MultiView{
		router:      e.router,
		ctx:         qctx,
		cancel:      qcancel,
		meta:        metaSnap,
		global:      globalSnap,
		byID:        map[string]*shardSnap{metaSnap.shard.ID(): metaSnap, globalSnap.shard.ID(): globalSnap},
		all:         []*shardSnap{metaSnap, globalSnap},
		catalog:     e.catalogs.Take(metaSnap.view.CatalogVersion()),
		catalogs:    e.catalogs,
		tableTenant: map[catalog.ObjectID]bool{},
	}
	for _, ds := range e.router.DataShards() {
		sn, err := openShardSnapshot(t.Context(), ds)
		if err != nil {
			_ = mv.close()
			t.Fatal(err)
		}
		mv.dataShards = append(mv.dataShards, sn)
		mv.byID[ds.ID()] = sn
		mv.all = append(mv.all, sn)
	}
	req := newRequest(t.Context(), tenant.ID{})
	mv.acct = req.Transaction(mv.checkExpired)
	t.Cleanup(func() {
		if err := mv.close(); err != nil {
			t.Errorf("mv.close: %v", err)
		}
	})
	return mv
}

func TestMultiViewRoutesRowIdCounterAndRowIdMap(t *testing.T) {
	r := newRouting(t)
	e, sharedID, tenantID, tA, tB, shA, shB := r.e, r.sharedID, r.tenantID, r.tA, r.tB, r.shA, r.shB

	// Seed shared_tbl RowIdCounter and RowIdMap on Shard 0.
	sharedCtrKey, err := keyspace.RowIdCounterKey(sharedID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	sharedMapKey, err := keyspace.RowIdMapKey(sharedID, keyspace.NoTenant(), 1)
	if err != nil {
		t.Fatal(err)
	}
	r.put(t, e.router.global, sharedCtrKey, []byte{0x08, 0x01})
	r.put(t, e.router.global, sharedMapKey, []byte("pk-shared-1"))

	// Seed tenant_tbl RowIdCounter and RowIdMap on each tenant's owning Data Shard.
	tACtrKey, err := keyspace.RowIdCounterKey(tenantID, keyspace.ForTenant(tA))
	if err != nil {
		t.Fatal(err)
	}
	tAMap1, err := keyspace.RowIdMapKey(tenantID, keyspace.ForTenant(tA), 1)
	if err != nil {
		t.Fatal(err)
	}
	tAMap2, err := keyspace.RowIdMapKey(tenantID, keyspace.ForTenant(tA), 2)
	if err != nil {
		t.Fatal(err)
	}
	r.put(t, shA, tACtrKey, []byte{0x08, 0x02})
	r.put(t, shA, tAMap1, []byte("pk-a-1"))
	r.put(t, shA, tAMap2, []byte("pk-a-2"))

	tBCtrKey, err := keyspace.RowIdCounterKey(tenantID, keyspace.ForTenant(tB))
	if err != nil {
		t.Fatal(err)
	}
	tBMap1, err := keyspace.RowIdMapKey(tenantID, keyspace.ForTenant(tB), 1)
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
		val, found, err := mv.Get(nil, tc.key)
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
	val, found, err := mv.Get(nil, tACtrKey)
	if err != nil || !found || string(val) != "\x08\x02" {
		t.Fatalf("tA RowIdCounter Get = %x (%v), %v", val, found, err)
	}
	val, found, err = mv.Get(nil, tAMap2)
	if err != nil || !found || string(val) != "pk-a-2" {
		t.Fatalf("tA RowIdMap Get = %q (%v), %v", val, found, err)
	}
	for _, ds := range e.router.dataShards {
		want := int64(0)
		if ds.id == shA.ID() {
			want = 2
		}
		if ds.getsCalled.Load() != want {
			t.Fatalf("data shard %s getsCalled = %d, want %d", ds.id, ds.getsCalled.Load(), want)
		}
	}

	// 3. Tenant-scoped RowIdCounterSpan, RowIdMapSpan, and RowIdMap sub-range route in O(1) to shA only.
	tACtrSpan, err := keyspace.RowIdCounterSpan(tenantID, keyspace.ForTenant(tA).Scope())
	if err != nil {
		t.Fatal(err)
	}
	tAMapSpan, err := keyspace.RowIdMapSpan(tenantID, keyspace.ForTenant(tA).Scope())
	if err != nil {
		t.Fatal(err)
	}
	tAMap3, err := keyspace.RowIdMapKey(tenantID, keyspace.ForTenant(tA), 3)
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
		if err := mv.Scan(nil, sc.lo, sc.hi, func(_, _ []byte) error {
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
			if ds.id == shA.ID() {
				wantScans = 1
			}
			if ds.scansCalled.Load() != wantScans {
				t.Fatalf("%s: shard %s scansCalled = %d, want %d", sc.name, ds.id, ds.scansCalled.Load(), wantScans)
			}
		}
	}

	// 4. Cross-tenant RowIdMapGroupSpan scatters across Data Shards and collects both tenants.
	groupSpan := keyspace.RowIdMapGroupSpan(tenantID)
	var vals []string
	if err := mv.Scan(nil, groupSpan.Start, groupSpan.End, func(_, v []byte) error {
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

// The keys of the Columnar Store route as the keys of the rows of their
// tables: the keys of a shared table to Shard 0, and the keys of a tenant
// of a table with a tenant column to the Data Shard of the tenant, also in
// a scan of the range of the tenant. A scan of the range of the table
// gathers the keys of every Data Shard. A columnar_part key and the key of
// a tombstone of the whole table of a table with a tenant column have no
// tenant, so each Data Shard has its own, and a Get of one has no shard.
func TestMultiViewRoutesColumnarKeys(t *testing.T) {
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
	a, b := keyspace.ForTenant(r.tA), keyspace.ForTenant(r.tB)
	const day = 20_000
	sharedSeq := key(keyspace.ColumnarSeqKey(r.sharedID, keyspace.NoTenant()))
	sharedTomb := key(keyspace.ColumnarTombstoneKey(r.sharedID, keyspace.NoTenant(), 5))
	sharedPart := keyspace.ColumnarPartKey(r.sharedID, day, sha256.Sum256([]byte("shared")))
	seqA, seqB := key(keyspace.ColumnarSeqKey(r.tenantID, a)), key(keyspace.ColumnarSeqKey(r.tenantID, b))
	tombA := key(keyspace.ColumnarTombstoneKey(r.tenantID, a, 7))
	tombAll := key(keyspace.ColumnarTombstoneKey(r.tenantID, keyspace.NoTenant(), 9))
	partA := keyspace.ColumnarPartKey(r.tenantID, day, sha256.Sum256([]byte("a")))
	partB := keyspace.ColumnarPartKey(r.tenantID, day, sha256.Sum256([]byte("b")))
	global := r.e.router.global
	r.put(t, global, sharedSeq, []byte("shared"))
	r.put(t, r.shA, seqA, []byte("a"))
	r.put(t, r.shB, seqB, []byte("b"))
	for _, k := range [][]byte{sharedTomb, sharedPart} {
		putOwn(t, global, k, []byte("shared"))
	}
	for _, k := range [][]byte{tombA, tombAll, partA} {
		putOwn(t, r.shA, k, []byte("a"))
	}
	for _, k := range [][]byte{tombAll, partB} {
		putOwn(t, r.shB, k, []byte("b"))
	}
	mv := r.multiView(t)

	// wantCalls fails the test unless only the shard on got the calls that
	// calls counts, want of them.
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
		{"the counter of a shared table", sharedSeq, global, "shared"},
		{"a tombstone of a shared table", sharedTomb, global, "shared"},
		{"a part of a shared table", sharedPart, global, "shared"},
		{"the counter of a tenant", seqA, r.shA, "a"},
		{"a tombstone of a tenant", tombA, r.shA, "a"},
		{"the counter of another tenant", seqB, r.shB, "b"},
	} {
		r.e.resetCounters()
		val, found, err := mv.Get(nil, tc.key)
		if err != nil || !found || string(val) != tc.want {
			t.Fatalf("Get of %s = %q, %v, %v, want %q", tc.name, val, found, err, tc.want)
		}
		wantCalls("Get of "+tc.name, tc.on, 1, gets)
	}
	for name, k := range map[string][]byte{"a part": partA, "a tombstone of the whole table": tombAll} {
		if _, _, err := mv.Get(nil, k); err == nil || !strings.Contains(err.Error(), "has no tenant ID") {
			t.Fatalf("Get of %s of a table with a tenant column: the error is %v, want one that it has no tenant", name, err)
		}
	}

	for _, tc := range []struct {
		name string
		span keyspace.Span
		on   *instrumentedShard
		want int
	}{
		{"the counters of a shared table", keyspace.ColumnarSeqGroupSpan(r.sharedID), global, 1},
		{"the parts of a shared table", keyspace.ColumnarPartGroupSpan(r.sharedID), global, 1},
		{"the counter of a tenant", span(keyspace.ColumnarSeqSpan(r.tenantID, a.Scope())), r.shA, 1},
		{"the tombstones of a tenant", span(keyspace.ColumnarTombstoneSpan(r.tenantID, a.Scope())), r.shA, 1},
		{"the tombstones of the whole table", span(keyspace.ColumnarTombstoneSpan(r.tenantID, keyspace.NoTenant().Scope())), nil, 2},
		{"the counters of the table", keyspace.ColumnarSeqGroupSpan(r.tenantID), nil, 2},
		{"the tombstones of the table", keyspace.ColumnarTombstoneGroupSpan(r.tenantID), nil, 3},
		{"the parts of the table", keyspace.ColumnarPartGroupSpan(r.tenantID), nil, 2},
		{"the parts of a day of the table", keyspace.ColumnarPartDaySpan(r.tenantID, day), nil, 2},
	} {
		r.e.resetCounters()
		var vals []string
		if err := mv.Scan(nil, tc.span.Start, tc.span.End, func(_, v []byte) error {
			vals = append(vals, string(v))
			return nil
		}); err != nil {
			t.Fatalf("Scan of %s: %v", tc.name, err)
		}
		if len(vals) != tc.want {
			t.Fatalf("Scan of %s gave %v, want %d keys", tc.name, vals, tc.want)
		}
		if tc.on != nil {
			wantCalls("Scan of "+tc.name, tc.on, 1, scans)
		} else if r.shA.scansCalled.Load() == 0 || r.shB.scansCalled.Load() == 0 || global.scansCalled.Load() != 0 {
			t.Fatalf("Scan of %s: the shards of the tenants got %d and %d scans, and Shard 0 %d, want both tenants and not Shard 0", tc.name, r.shA.scansCalled.Load(), r.shB.scansCalled.Load(), global.scansCalled.Load())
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
	a, b, none := keyspace.ForTenant(r.tA), keyspace.ForTenant(r.tB), keyspace.NoTenant()
	global := r.e.router.global
	seqA, timeA, statsA := key(keyspace.StreamBySeqKey(stream, a, 1)), key(keyspace.StreamByEmittedAtKey(stream, a, 5, 1)), key(keyspace.StreamTenantStatsKey(stream, a))
	seqB := key(keyspace.StreamBySeqKey(stream, b, 2))
	seqNone, statsNone := key(keyspace.StreamBySeqKey(stream, none, 1)), key(keyspace.StreamTenantStatsKey(stream, none))
	meta := keyspace.StreamShardStatsKey(stream)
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
		val, found, err := mv.Get(nil, tc.key)
		if err != nil || !found || string(val) != tc.want {
			t.Fatalf("Get of %s = %q, %v, %v, want %q", tc.name, val, found, err, tc.want)
		}
		wantCalls("Get of "+tc.name, tc.on, 1, gets)
	}
	if _, _, err := mv.Get(nil, meta); err == nil || !strings.Contains(err.Error(), "belongs to each shard") {
		t.Fatalf("Get of the counts of a shard: the error is %v, want one that it belongs to each shard", err)
	}

	for _, tc := range []struct {
		name string
		span keyspace.Span
		on   *instrumentedShard
		want []string
	}{
		{"the events of a tenant", span(keyspace.StreamEventSpan(stream, a.Scope())), r.shA, []string{"a", "a", "a"}},
		{"the index by sequence number of a tenant", span(keyspace.StreamBySeqSpan(stream, a)), r.shA, []string{"a"}},
		{"the events with no tenant", span(keyspace.StreamEventSpan(stream, none.Scope())), global, []string{"none", "none"}},
		{"the events of the Stream", keyspace.StreamEventGroupSpan(stream), nil, []string{"a", "a", "a", "b", "none", "none"}},
		{"the state of the shards", keyspace.StreamMetaGroupSpan(stream), nil, []string{"a", "b", "none"}},
	} {
		r.e.resetCounters()
		var vals []string
		if err := mv.Scan(nil, tc.span.Start, tc.span.End, func(_, v []byte) error {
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
	tenantSpan := span(keyspace.StreamEventSpan(stream, a.Scope()))
	var reversed []string
	if err := mv.ScanReverse(nil, tenantSpan.Start, tenantSpan.End, func(k, _ []byte) error {
		reversed = append(reversed, string(k))
		return nil
	}); err != nil || len(reversed) != 3 {
		t.Fatalf("ScanReverse of the events of a tenant gave %d keys, %v, want 3", len(reversed), err)
	}
	all := keyspace.StreamEventGroupSpan(stream)
	if err := mv.ScanReverse(nil, all.Start, all.End, func(_, _ []byte) error { return nil }); err == nil {
		t.Fatal("ScanReverse of the events of the Stream across the shards gave no error")
	}
}

// A Query without a tenant ID reads the scheduled events of Shard 0 and of
// every Data Shard, as one server that holds them all reads them, and a
// WHERE that pins the tenant reads the shard of that tenant alone. A
// paginated Query reads one tenant: without a pin it fails with
// INVALID_REQUEST.
func TestMultiViewReadsTheScheduledEventsOfEveryShard(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE STREAM ev"))
	later := " VISIBLE AFTER INTERVAL '1 hour'"
	byShard := tenantsAcrossAllDataShards(e.router.placement, 1)
	var tenants []string
	for _, sid := range shardmap.DefaultDataShardIDs() {
		tn := byShard[sid][0]
		tenants = append(tenants, tn)
		e.execTenant(tn, step("EMIT INTO ev TYPE 'later' PAYLOAD X''"+later), step("EMIT INTO ev TYPE 'now' PAYLOAD X''"))
	}
	e.execShared(step("EMIT INTO ev TYPE 'none' PAYLOAD X''"+later), step("EMIT INTO ev TYPE 'n2' PAYLOAD X''"+later))

	all := assertSameQuery(t, e, "SELECT tenant, type FROM scheduled_events(ev) ORDER BY tenant, type")
	if len(all.Rows) != len(tenants)+2 {
		t.Errorf("the scheduled events of every shard are %d rows, want %d", len(all.Rows), len(tenants)+2)
	}
	assertSameQuery(t, e, "SELECT type FROM scheduled_events(ev) WHERE tenant IS NULL ORDER BY type")
	for _, tn := range tenants {
		e.resetCounters()
		got := assertSameQuery(t, e, "SELECT type FROM scheduled_events(ev) WHERE tenant = ?", types.StringValue(tn))
		if len(got.Rows) != 1 || got.Rows[0][0].AsString() != "later" {
			t.Errorf("the scheduled events of the tenant %s are %v, want the event later", tn, got.Rows)
		}
		own, err := e.router.ShardForTenant(tn)
		if err != nil {
			t.Fatal(err)
		}
		for _, sh := range e.router.dataShards {
			if n := sh.scansCalled.Load(); (sh == own) != (n > 0) {
				t.Errorf("the read of the tenant %s scanned the shard %s %d times", tn, sh.id, n)
			}
		}
	}

	pinned := "SELECT type FROM scheduled_events(ev) WHERE tenant = ? ORDER BY visible_at"
	out := &queryRows{}
	if _, err := e.query.QueryPage(t.Context(), tenant.ID{}, pinned, []types.Value{types.StringValue(tenants[3])}, 1, "", out); err != nil || len(out.Rows) != 1 {
		t.Errorf("the page of the tenant %s = %v, %v, want its event", tenants[3], out.Rows, err)
	}
	_, err := e.query.QueryPage(t.Context(), tenant.ID{}, "SELECT type FROM scheduled_events(ev) ORDER BY visible_at", nil, 1, "", &queryRows{})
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
	if tnStr != "" {
		kt = keyspace.ForTenant(tnStr)
		sh, err := e.router.ShardForTenant(tnStr)
		if err != nil {
			e.t.Fatal(err)
		}
		targetShard = sh.(*instrumentedShard)
	}

	commitDLQ := func(proc *Processor, log *recordingLog, m *statemachine.Machine, sID, cID catalog.ObjectID) {
		var tn tenant.ID
		if tnStr != "" {
			var err error
			tn, err = tenant.Parse(tnStr, "dlq tenant")
			if err != nil {
				e.t.Fatal(err)
			}
		}
		// Emit real events via ExecuteTx so Adjudicator and State Machine stay in sync.
		var emitSteps []Step
		for i := range count {
			emitSteps = append(emitSteps, step(fmt.Sprintf("EMIT INTO %s TYPE 'dlq_%s_%d' PAYLOAD X'70%02x'", streamName, tnStr, i+1, i+1)))
		}
		if _, err := proc.ExecuteTx(e.t.Context(), tn, emitSteps, nil, nil); err != nil {
			e.t.Fatalf("emit DLQ backing events on %q: %v", tnStr, err)
		}

		<-m.Views().Wait(log.CommittedLSN())
		sv, err := m.Views().View()
		if err != nil {
			e.t.Fatal(err)
		}
		seqSpan, err := keyspace.StreamBySeqSpan(uint64(sID), kt)
		if err != nil {
			_ = sv.Close()
			e.t.Fatal(err)
		}
		type emittedRef struct {
			ref     keyspace.StreamEventRef
			eventID [16]byte
		}
		var refs []emittedRef
		err = sv.Scan(seqSpan.Start, seqSpan.End, func(_, val []byte) error {
			bySeq, decErr := keyspace.DecodeStreamBySeqValue(val)
			if decErr != nil {
				return decErr
			}
			rawEv, evErr := sv.StreamEvent(logentry.StreamID(sID), bySeq.Pos)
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
			dl := keyspace.ConsumerDeadLetter{
				Event: keyspace.ConsumerEvent{
					StreamEventRef: refs[i].ref,
					Seq:            seq,
					EmittedAt:      at - 500,
					VisibleAt:      at - 500,
					Type:           fmt.Sprintf("dlq_%s_%d", tnStr, i+1),
				},
				Reason:       keyspace.DeadLetterTerm,
				DeliverCount: 1,
			}
			dlqKey, err := keyspace.ConsumerDLQKey(uint64(cID), kt, at, evID)
			if err != nil {
				e.t.Fatal(err)
			}
			muts = append(muts, logentry.TablePut{Key: dlqKey, Value: keyspace.EncodeConsumerDeadLetter(dl)})
			writes = append(writes, commitrequest.Point(dlqKey))
		}
		ageKey, err := keyspace.ConsumerDLQAgeKey(uint64(cID), oldestAt, kt)
		if err != nil {
			e.t.Fatal(err)
		}
		muts = append(muts, logentry.TablePut{Key: ageKey, Value: []byte{}})
		writes = append(writes, commitrequest.Point(ageKey))

		ans, err := proc.adj.Commit(e.t.Context(), commitrequest.Request{
			Snapshot:  log.CommittedLSN(),
			Writes:    writes,
			Mutations: muts,
			Catalog:   m.CatalogVersion(),
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			e.t.Fatalf("commit DLQ keys: ans=%+v err=%v", ans, err)
		}
		<-m.Views().Wait(ans.LSN)
		proc.adj.Release(ans.LSN)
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
		step("CREATE STREAM ev"),
		step("CREATE CONSUMER worker ON ev"),
		step("CREATE TABLE items (tn STRING, id INT64, TENANT KEY (tn), PRIMARY KEY (id))"),
	)
	byShard := tenantsAcrossAllDataShards(e.router.placement, 1)
	sids := shardmap.DefaultDataShardIDs()
	t1 := byShard[sids[0]][0]
	e.execTenant(t1, step("INSERT INTO items (id) VALUES (1)"))
	e.execShared(step("EMIT INTO ev TYPE 'ping' PAYLOAD X''"))
	e.seedDLQEvents("ev", "worker", "", 4)
	e.seedDLQEvents("ev", "worker", t1, 2)

	// 1. Reverse ORDER BY dead_lettered_at DESC with dataShards open via
	//    EXISTS over a Stream (pinnedStreamPage=true opens shard_0 and shard_1..8).
	const descSQL = "SELECT type, dead_lettered_at FROM dead_letters(worker) WHERE tenant IS NULL AND EXISTS (SELECT 1 FROM ev) ORDER BY dead_lettered_at DESC"
	descRef := &queryRows{}
	refTok1, err := e.ref.QueryPage(t.Context(), tenant.ID{}, descSQL, nil, 2, "", descRef)
	if err != nil {
		t.Fatalf("ref QueryPage DESC failed: %v", err)
	}
	e.resetCounters()
	descGot := &queryRows{}
	gotTok1, err := e.query.QueryPage(t.Context(), tenant.ID{}, descSQL, nil, 2, "", descGot)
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
	const ascSQL = "SELECT type, dead_lettered_at FROM dead_letters(worker) WHERE tenant IS NULL AND EXISTS (SELECT 1 FROM ev) ORDER BY dead_lettered_at ASC"
	p1 := &queryRows{}
	tok1, err := e.query.QueryPage(t.Context(), tenant.ID{}, ascSQL, nil, 2, "", p1)
	if err != nil {
		t.Fatalf("multi QueryPage ASC page 1 failed: %v", err)
	}
	p2 := &queryRows{}
	tok2, err := e.query.QueryPage(t.Context(), tenant.ID{}, ascSQL, nil, 2, tok1.Next, p2)
	if err != nil {
		t.Fatalf("multi QueryPage ASC page 2 failed: %v", err)
	}
	if tok2.Prev == "" {
		t.Fatal("ASC page 2 returned empty prev_page_token")
	}
	pBack := &queryRows{}
	if _, err := e.query.QueryPage(t.Context(), tenant.ID{}, ascSQL, nil, 2, tok2.Prev, pBack); err != nil {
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
	dlqSpan, err := keyspace.ConsumerDLQSpan(consumerID, none)
	if err != nil {
		t.Fatal(err)
	}
	tenantSpan, err := keyspace.ConsumerTenantStateSpan(consumerID, none)
	if err != nil {
		t.Fatal(err)
	}
	dlqKey, err := keyspace.ConsumerDLQKey(consumerID, none, 1000, [16]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	ageKey, err := keyspace.ConsumerDLQAgeKey(consumerID, 1000, none)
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
		if err := mv.Scan(nil, tc.span.Start, tc.span.End, func(_, _ []byte) error {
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
		if err := mv.ScanReverse(nil, tc.span.Start, tc.span.End, func(_, _ []byte) error {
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
	ageSpan := keyspace.ConsumerDLQAgeSpan(consumerID)
	r.e.resetCounters()
	var ageCount int
	if err := mv.Scan(nil, ageSpan.Start, ageSpan.End, func(_, _ []byte) error {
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
// queryChunkBytes, and blobBytes is four times as large.
const blobBytes = 4 * queryChunkBytes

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
	e.ddl(step("CREATE TABLE blobs (tn STRING, id INT64, body STRING, TENANT KEY (tn), PRIMARY KEY (id))"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, 1)
	for i, sid := range shardmap.DefaultDataShardIDs() {
		tn := byShard[sid][0]
		for r := range 2 {
			payload := strings.Repeat(string(byte('a'+i)), blobBytes)
			e.execTenant(tn, step("INSERT INTO blobs (id, body) VALUES (?, ?)", i64(int64(r+1)), types.StringValue(payload)))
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
			"queryprocessor.(*MultiView).scanMerged",
			"queryprocessor.scanChunkFromSnap",
			"queryprocessor.(*shardStream)",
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
// each row before the probe.
func probeMergedScan(t *testing.T, e *multiEnv, onRow func(row []types.Value)) (peak uint64, rows int) {
	t.Helper()
	prevRate := runtime.MemProfileRate
	runtime.MemProfileRate = 1
	t.Cleanup(func() { runtime.MemProfileRate = prevRate })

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
	if err := e.query.Query(t.Context(), tenant.ID{}, "SELECT tn, id, body FROM blobs", nil, probe); err != nil {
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
