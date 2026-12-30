package harness

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/test/harness/workload"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// PurgeCost is the cost that the range deletions of PURGE TENANT add to the
// reads of the rows of a tenant that stays, while the storage engine keeps
// them before a rewrite. Before is the cost with the range deletions of one
// purge, and After the cost with PurgeCostFactor times as many.
//
// The storage engine keeps no record of a range deletion in its files. A
// deletion that cuts a slice of a data file in two leaves one more slice,
// which the metric osmia_storage_extra_slices counts, and which a read
// passes. The storage engine rewrites a data file with more than
// DataFileSlicesMax slices. So the measure spreads the gaps over two data
// files of rows, and times the reads of a tenant of the first one.
type PurgeCost struct {
	Before, After PurgeCostPoint
}

// PurgeCostPoint is one measure: the range deletions that the storage engine
// keeps, by its metric of the extra slices, and the mean time of a read by
// primary key and of a scan of the rows of the tenant that stays.
type PurgeCostPoint struct {
	RangeDeletions int
	Get, Scan      time.Duration
}

// String returns the measures and how they grew, on one line.
func (c PurgeCost) String() string {
	return fmt.Sprintf("range deletions before a rewrite (extra slices, at most %d for each data file of the measured rows): %d -> %d; read by primary key: %s -> %s (x%.2f); scan of the %d rows of a tenant that stays: %s -> %s (x%.2f)",
		storagefixed.DataFileSlicesMax, c.Before.RangeDeletions, c.After.RangeDeletions,
		c.Before.Get, c.After.Get, ratio(c.After.Get, c.Before.Get),
		purgeCostSmallRows, c.Before.Scan, c.After.Scan, ratio(c.After.Scan, c.Before.Scan))
}

// ratio returns a divided by b, or 0 when b is 0.
func ratio(a, b time.Duration) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

// PurgeCostFactor is how many times as many range deletions the second
// measure of MeasurePurgeCost has as the first.
const PurgeCostFactor = 10

// The rows of the measure. The table t holds the tenants k00 to k10, which
// stay, and after each of k00 to k09 a tenant with one row, k00g to k09g,
// which PURGE TENANT removes. The tenants k00 to k06 but k02 have
// purgeCostLargeRows rows each, so that the data file of the first
// DataFileSizeTarget bytes ends in k06: k00g to k05g are in the first data
// file, and k06g to k09g in the second. The first file never gets more than
// DataFileSlicesMax slices. The tenant k02, whose reads the measure times,
// and the tenants k07 to k10 have purgeCostSmallRows rows each. Each value
// has purgeCostValue random letters, which the compression of the files
// keeps as they are.
//
// The second file ends with the catalog and with the row ID counters and
// the row ID map of t, which the merge of fill writes into it after the
// rows. So a purge also cuts it at the gap's row ID counter and row ID map
// entries of t. Deletions in empty gaps (idempotency keys, and the rows and
// row ID counter of u, which hold no keys) do not split the file. Each purge
// keeps the same number of range deletions, 3 in all. The second file gets
// more than DataFileSlicesMax slices. The measure pauses the maintenance
// tasks after the merge of fill, so no rewrite runs, and the measure keeps
// both files as they are.
const (
	purgeCostGaps      = PurgeCostFactor
	purgeCostValue     = 4000
	purgeCostLargeRows = 3 << 20 / purgeCostValue
	purgeCostSmallRows = 100
	purgeCostGets      = 2000
	purgeCostScans     = 200
)

var purgeTargetShard = shardmap.DefaultDataShardIDs()[0]

// purgeTenants holds 2*purgeCostGaps+1 deterministic tenant names all mapped to
// the same Data Shard and sorted in KV key order (bucket_id, tenant_id), so
// even indices are kept tenants and odd indices are gap tenants strictly
// between two kept tenants in the same KV store.
var purgeTenants = func() []string {
	sm := shardmap.Default()
	want := 2*purgeCostGaps + 1
	names := make([]string, 0, want)
	for i := 0; len(names) < want; i++ {
		cand := fmt.Sprintf("k%03d", i)
		if sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), cand) == purgeTargetShard {
			names = append(names, cand)
		}
	}
	slices.SortFunc(names, func(a, b string) int {
		return cmp.Or(cmp.Compare(keyspace.BucketOf(ids.TenantTypeID(sqlmodel.TenantType), a), keyspace.BucketOf(ids.TenantTypeID(sqlmodel.TenantType), b)), strings.Compare(a, b))
	})
	return names
}()

// purgeKept returns the name of the tenant i that stays, and purgeGap the
// name of the tenant i, from 1, that the measure purges. The names alternate
// purgeKept(0), purgeGap(1), purgeKept(1), ... in the order of the keys.
func purgeKept(i int) string { return purgeTenants[2*i] }
func purgeGap(i int) string  { return purgeTenants[2*i-1] }

// measuredTenant is the tenant whose reads the measure times, in the first
// data file.
const measuredKept = 2

var measuredTenant = purgeKept(measuredKept)

// stoppedClock is a clock whose time does not move, and whose timers never
// fire. On it, the storage engine has no range deletion that grows old. In
// the stepped mode of the executor, the storage engine runs a step that
// waits for the background speed only when a write waits for it; in the free
// mode, such a step waits on the monotonic clock, which moves.
type stoppedClock struct{ now time.Time }

func (c stoppedClock) WallNow() clock.Wall                { return clock.WallOf(c.now) }
func (c stoppedClock) MonoNow() clock.Mono                { return clock.MonoFromElapsed(0) }
func (c stoppedClock) NewTimer(time.Duration) clock.Timer { return stoppedTimer{} }

// stoppedTimer is a timer that never fires.
type stoppedTimer struct{}

func (stoppedTimer) C() <-chan time.Time { return nil }
func (stoppedTimer) Stop() bool          { return true }

// Executors makes the executor of the background work of a node that a
// measure opens in the process, on the clock c of the node. A test gives one
// that makes the executors of backgroundtest, so that the background work of
// the node runs where the measure asks for it.
type Executors func(c clock.Clock) *background.Executor

// MeasurePurgeCost measures the cost that the range deletions of PURGE
// TENANT add to the reads of a tenant that stays, on a node in memory, whose
// background work runs on an executor of ex. It
// purges one tenant, measures, purges until the storage engine keeps
// PurgeCostFactor times as many range deletions as after that purge, and
// measures again. After fill, it pauses the maintenance tasks of the
// executor, and after each purge it waits for the flush of the deletion: so
// the storage engine runs no step after fill, in either mode of the
// executor, and what it runs is the same in each call; only the times
// change.
func MeasurePurgeCost(ctx context.Context, ex Executors) (_ PurgeCost, err error) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		return PurgeCost{}, err
	}
	stopped := stoppedClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	executor := ex(stopped)
	n, err := node.Open(node.Options{
		InMemory: true,
		Clock:    stopped,
		Metrics:  reg,
		Stop:     func(_ context.Context, err error) error { return err },
		Executor: executor,
	})
	if err != nil {
		return PurgeCost{}, err
	}
	defer func() {
		if cerr := n.Close(ctx, false); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the node: %w", cerr))
		}
	}()
	p, err := n.Lead(ctx)
	if err != nil {
		return PurgeCost{}, err
	}
	m := purgeCostRun{ctx: ctx, n: n, p: p, reg: reg, ex: executor}
	if err := m.fill(); err != nil {
		return PurgeCost{}, err
	}
	var c PurgeCost
	if c.Before, err = m.purgeTo(1); err != nil {
		return PurgeCost{}, err
	}
	if c.After, err = m.purgeTo(PurgeCostFactor * c.Before.RangeDeletions); err != nil {
		return PurgeCost{}, err
	}
	return c, nil
}

// purgeCostRun is the state of MeasurePurgeCost.
type purgeCostRun struct {
	ctx context.Context
	n   *node.Node
	p   *queryprocessor.Processor
	reg *metrics.Registry
	ex  *background.Executor
	// purged is the number of tenants that the run purged.
	purged int
}

// fill creates the tables, writes the rows of t in one batch, and waits
// until the storage engine holds them in data files apart from the keys of
// the catalog. The catalog and the rows each go into a run of level 0 of
// their own: one memtable holds all the rows, so its flush writes two data
// files. Then TRUNCATE TABLE u, which removes no key, flushes no item, and
// so lets the storage engine run the merge of level 0 at once. The merge
// writes the rows, the catalog, and the row ID keys of t into the base
// level, in data files of DataFileSizeTarget bytes. At the end, fill pauses
// the maintenance tasks, whose steps include the rewrites of the storage
// engine; the flushes of the storage engine are not tasks, and go on.
func (m *purgeCostRun) fill() error {
	if err := m.run(workload.CreateTenantType); err != nil {
		return err
	}
	if err := m.run("CREATE TABLE t (g h_tenant, k INT64, v STRING, PRIMARY KEY (k)) TENANT KEY (g)"); err != nil {
		return err
	}
	if err := m.run("CREATE TABLE u (g h_tenant, k INT64, PRIMARY KEY (k)) TENANT KEY (g)"); err != nil {
		return err
	}
	if err := m.runIn(purgeKept(0), "SELECT k FROM u WHERE k = 0"); err != nil {
		return err
	}
	if err := m.flush(); err != nil {
		return err
	}
	r := rand.New(rand.NewPCG(7, 8))
	insert := func(g string, rows int) error {
		tn, err := tenant.Parse(ids.TenantTypeID(sqlmodel.TenantType), g, "the tenant ID")
		if err != nil {
			return err
		}
		const maxBatchRows = 200
		for start := 0; start < rows; start += maxBatchRows {
			end := min(start+maxBatchRows, rows)
			steps := make([]queryprocessor.Step, 0, end-start)
			for k := start; k < end; k++ {
				v := make([]byte, purgeCostValue)
				for i := range v {
					v[i] = byte('a' + r.IntN(26))
				}
				steps = append(steps, queryprocessor.Step{SQL: "INSERT INTO t (k, v) VALUES ($p1, $p2)", Params: paramsOf(types.Int64Value(int64(k)), types.StringValue(string(v)))})
			}
			if _, err := executeTx(m.p, m.ctx, tn, steps, nil, nil); err != nil {
				return fmt.Errorf("insert the rows of tenant %s: %w", g, err)
			}
		}
		return nil
	}
	for i := 0; i <= purgeCostGaps; i++ {
		if i > 0 {
			if err := insert(purgeGap(i), 1); err != nil {
				return err
			}
		}
		rows := purgeCostLargeRows
		if i == measuredKept || i > purgeCostGaps/2+1 {
			rows = purgeCostSmallRows
		}
		if err := insert(purgeKept(i), rows); err != nil {
			return err
		}
	}
	if err := m.flush(); err != nil {
		return err
	}
	if err := m.runIn(purgeKept(0), "TRUNCATE TABLE u"); err != nil {
		return err
	}
	if err := m.flush(); err != nil {
		return err
	}
	if err := m.waitMerged(); err != nil {
		return err
	}
	m.ex.Pause(background.Maintenance)
	return nil
}

// run runs the statement sql in a batch with no tenant ID.
func (m *purgeCostRun) run(sql string, params ...types.Value) error {
	if _, err := executeTx(m.p, m.ctx, tenant.Key{}, []queryprocessor.Step{{SQL: sql, Params: paramsOf(params...)}}, nil, nil); err != nil {
		return fmt.Errorf("%s: %w", sql, err)
	}
	return nil
}

// runIn runs the statement sql in a batch with the tenant ID name.
func (m *purgeCostRun) runIn(name, sql string, params ...types.Value) error {
	tn, err := tenant.Parse(ids.TenantTypeID(sqlmodel.TenantType), name, "the tenant ID")
	if err != nil {
		return err
	}
	if _, err := executeTx(m.p, m.ctx, tn, []queryprocessor.Step{{SQL: sql, Params: paramsOf(params...)}}, nil, nil); err != nil {
		return fmt.Errorf("%s: %w", sql, err)
	}
	return nil
}

// flush waits until the target shard's storage engine flushed each batch that it
// took.
func (m *purgeCostRun) flush() error {
	tables, _ := m.n.ShardMachine(purgeTargetShard).Layers()
	if err := tables.Flush(); err != nil {
		return fmt.Errorf("flush the table / state layer: %w", err)
	}
	return nil
}

// waitMerged runs the background work of the node until it is quiet, and
// checks that level 0 of the target shard's storage engine then has no run:
// the merge of level 0 that fill starts ended. The storage engine then has no
// step to run.
func (m *purgeCostRun) waitMerged() error {
	m.ex.RunUntilQuiet()
	tables, _ := m.n.ShardMachine(purgeTargetShard).Layers()
	st, err := tables.Stats()
	if err != nil {
		return err
	}
	if st.Level0Runs != 0 {
		return fmt.Errorf("level 0 of the storage engine of %s has %d runs when the background work of the node is quiet, want none: the merge of level 0 did not run", purgeTargetShard, st.Level0Runs)
	}
	return nil
}

// purge runs PURGE TENANT for the tenant name, and waits until the storage
// engine flushed the deletion.
func (m *purgeCostRun) purge(name string) error {
	tn, err := tenant.Parse(ids.TenantTypeID(sqlmodel.TenantType), name, "the tenant ID")
	if err != nil {
		return err
	}
	if _, err := executeTx(m.p, m.ctx, tn, []queryprocessor.Step{{SQL: "PURGE TENANT"}}, nil, nil); err != nil {
		return fmt.Errorf("PURGE TENANT %s: %w", name, err)
	}
	return m.flush()
}

// purgeTo purges the next tenants until the storage engine keeps want range
// deletions, and measures the reads.
func (m *purgeCostRun) purgeTo(want int) (PurgeCostPoint, error) {
	got, err := m.extraSlices()
	for ; err == nil && got < want; got, err = m.extraSlices() {
		if m.purged == purgeCostGaps {
			return PurgeCostPoint{}, fmt.Errorf("after %d purges, the storage engine keeps %d range deletions, want %d", m.purged, got, want)
		}
		m.purged++
		err = m.purge(purgeGap(m.purged))
		if err != nil {
			break
		}
	}
	if err != nil {
		return PurgeCostPoint{}, err
	}
	pt := PurgeCostPoint{RangeDeletions: got}
	if pt.Get, err = m.timeGets(); err != nil {
		return PurgeCostPoint{}, err
	}
	if pt.Scan, err = m.timeScans(); err != nil {
		return PurgeCostPoint{}, err
	}
	return pt, nil
}

// extraSlices returns the value of the metric of the extra slices of the
// storage engine.
func (m *purgeCostRun) extraSlices() (int, error) {
	return m.metric("osmia_storage_extra_slices")
}

// metric returns the value of the metric name, which has no label, from
// the registry of the node.
func (m *purgeCostRun) metric(name string) (int, error) {
	rec := httptest.NewRecorder()
	m.reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(m.ctx, http.MethodGet, "/metrics", nil))
	sc := bufio.NewScanner(rec.Body)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), name+" "); ok {
			return strconv.Atoi(v)
		}
	}
	return 0, fmt.Errorf("the metrics have no %s", name)
}

// countRows counts the rows of a query.
type countRows struct{ n int }

func (c *countRows) Columns([]exec.Column) error { return nil }
func (c *countRows) Row([]types.Value) error     { c.n++; return nil }

// timeGets returns the mean time of a read by primary key of a row of the
// tenant that the measure times.
func (m *purgeCostRun) timeGets() (time.Duration, error) {
	return m.time(purgeCostGets, func(i int) (string, []types.Value, int) {
		return "SELECT v FROM t WHERE k = $p1", []types.Value{types.Int64Value(int64(i % purgeCostSmallRows))}, 1
	})
}

// timeScans returns the mean time of a scan of the rows of the tenant that
// the measure times.
func (m *purgeCostRun) timeScans() (time.Duration, error) {
	return m.time(purgeCostScans, func(int) (string, []types.Value, int) {
		return "SELECT k, v FROM t", nil, purgeCostSmallRows
	})
}

// time runs n queries in the tenant that the measure times, and returns
// their mean time. query returns the query i, its values, and the number
// of its rows.
func (m *purgeCostRun) time(n int, query func(i int) (string, []types.Value, int)) (time.Duration, error) {
	tn, err := tenant.Parse(ids.TenantTypeID(sqlmodel.TenantType), measuredTenant, "the tenant ID")
	if err != nil {
		return 0, err
	}
	start := clock.Real{}.MonoNow()
	for i := range n {
		sql, params, want := query(i)
		var rows countRows
		if err := m.p.Query(m.ctx, tn, sql, paramsOf(params...), &rows); err != nil {
			return 0, fmt.Errorf("%s in the tenant %s: %w", sql, measuredTenant, err)
		}
		if rows.n != want {
			return 0, fmt.Errorf("%s in the tenant %s returned %d rows, want %d", sql, measuredTenant, rows.n, want)
		}
	}
	return clock.Real{}.MonoNow().Sub(start) / time.Duration(n), nil
}
