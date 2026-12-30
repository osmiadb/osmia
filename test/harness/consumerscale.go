package harness

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The scale checks of the Consumers run on nodes in the process, whose data
// directories are on the disk of the operating system, with the small
// thresholds of the test-only build and a clock that moves only when a
// measure moves it, and whose timers never fire (scaleClock).
//
// The background work of a node runs on an executor in the stepped mode on
// that clock. A step runs only when a measure runs the work until it is
// quiet, on the goroutine of the measure. A step that waits for its pace,
// such as a merge of the storage engine, waits on the clock, so it runs only
// when a measure moves the clock. A measure reads the live heap or the data
// directory only when the node is quiet: no step runs, every stage caught
// up, and no step starts until the measure sends a request or moves the
// clock. So a reading never catches work in flight. In the free mode, the
// steps that wait for a pace would run on the monotonic clock of the
// operating system, whatever the clock of the node, and a reading would
// catch them at any point of their work.
//
// The node of MeasureConsumerDisk makes a checkpoint after each entry that
// it applies. So the storage engine of a shard flushes each entry of the
// shard alone, and the files that it holds when the measure reads the data
// directory depend only on the entries of the shard. With a checkpoint by
// the amount of the log, where a checkpoint cuts each shard would depend on
// the order in which the stages of the shards apply their entries, and a
// round could end with one run of level 0 more or less: at the small
// thresholds, up to half of the bytes of the data directory. The nodes of
// MeasureConsumerMemory make their checkpoints by the amount of the log, as
// a server does: the files of the storage engine are not in the live heap.
//
// MeasureConsumerMemory runs the same work on two nodes: the same number of
// batches, each of which emits one event, the deliveries of the events to
// the Consumer of a Stream, and their ACKs. The events of the
// first node have scaleIdleTenants tenants, and those of the second
// ConsumerScaleFactor times as many, which then have no event that waits or
// is in process. It measures the live heap of the process with each node
// after the work. Then each node gets the events of tenants whose events
// wait for their deliveries on another Consumer, each event with an ordering
// key of its own: scaleActiveTenants tenants on the first node, and ten times
// as many on the second, and the measure is the growth of the live heap.
//
// Two readings of the live heap on one node agree to a few bytes, but two
// nodes of the same work differ: a node keeps the memory of the most that
// its maps and buffers held, which depends on the order of the work of its
// goroutines, and the first node of a process finds less memory of the
// process allocated before it. Now and then one node holds hundreds of KiB
// more than the others. So MeasureConsumerMemory measures the four nodes
// scaleRounds times, a round of the four after another, and a measure is the
// median of its rounds, which no single node decides.
//
// MeasureConsumerDisk emits events to two Streams with max_age round after
// round, to one Consumer that starts at the latest event and one that starts
// at the earliest, ACKs them in a random order, and
// TERMs some of them into DLQs with dead_letter_max_age. After the
// settlements of each round, it moves the clock past both ages through each
// deadline of the background work, so that each step that comes due in that
// time runs at its time: the expiries, and the merges of the storage engine.
// Then it measures the bytes of the data directory. At the end it counts the
// segments of the Stream layer that the node compacted.

// ConsumerScaleFactor is how many times as many tenants the second node of
// the measure of the memory has as the first.
const ConsumerScaleFactor = 10

// The shape of the measures. The work of the memory measure is
// scaleIdleEvents events, and its first node has scaleIdleTenants tenants
// for them, and scaleActiveTenants tenants with scaleActiveEvents events
// that wait each. The disk measure has diskRounds rounds of diskEvents events
// of diskPayload bytes each to each Stream, one in diskTermOneIn of which
// the worker TERMs.
const (
	scaleIdleEvents    = 400
	scaleIdleTenants   = scaleIdleEvents / ConsumerScaleFactor
	scaleActiveTenants = 40
	scaleActiveEvents  = 3
	scaleRounds        = 3
	diskRounds         = 12
	diskEvents         = 90
	diskPayload        = 200
	diskTermOneIn      = 8
)

// ConsumerMemory is what MeasureConsumerMemory measured, in bytes of the live
// heap of the process after a collection of the garbage.
type ConsumerMemory struct {
	// Heaps holds the live heap of each round for each of the four nodes:
	// with scaleIdleTenants idle tenants, with ConsumerScaleFactor times as
	// many, with scaleIdleTenants idle tenants and scaleActiveTenants active
	// tenants, and with scaleIdleTenants idle tenants and
	// ConsumerScaleFactor times as many active tenants.
	Heaps [4][]int64
}

// heap returns the median of the live heaps of the node k over the rounds.
func (m ConsumerMemory) heap(k int) int64 {
	h := slices.Sorted(slices.Values(m.Heaps[k]))
	return h[len(h)/2]
}

// Idle returns the live heap of the node with scaleIdleTenants idle tenants,
// and of the node with ConsumerScaleFactor times as many.
func (m ConsumerMemory) Idle() [2]int64 { return [2]int64{m.heap(0), m.heap(1)} }

// Active returns the growth of the live heap over the first of Idle of the
// node with scaleActiveTenants active tenants, and of the node with
// ConsumerScaleFactor times as many.
func (m ConsumerMemory) Active() [2]int64 {
	return [2]int64{m.heap(2) - m.heap(0), m.heap(3) - m.heap(0)}
}

// Check returns an error for each bound of the memory that m breaks, where
// heapError is the error of the difference of two of its live heaps:
//
//   - With ConsumerScaleFactor times as many idle tenants, the live heap
//     grows by at most heapError.
//   - With ConsumerScaleFactor times as many active tenants, the growth is
//     at most ConsumerScaleFactor times as much. The check is on
//     Active[1] - F*Active[0], with F for ConsumerScaleFactor, which is
//     h3 - F*h2 + (F-1)*h0 for the live heaps h of the nodes. Each live heap
//     has half the error of a difference, so the sum has F times the error
//     of a difference, and the bound is F*(Active[0] + heapError). A bound of
//     F*Active[0] + heapError would multiply the error of Active[0] by F but
//     allow for it once.
func (m ConsumerMemory) Check(heapError int64) error {
	var errs []error
	idle, active := m.Idle(), m.Active()
	if grown := idle[1] - idle[0]; grown > heapError {
		errs = append(errs, fmt.Errorf("with %d times as many idle tenants, the live heap grew by %d bytes, more than the error of %d bytes", ConsumerScaleFactor, grown, heapError))
	}
	if limit := ConsumerScaleFactor * (max(active[0], 0) + heapError); active[1] > limit {
		errs = append(errs, fmt.Errorf("with %d times as many active tenants, the live heap grew by %d bytes, more than %d times the %d bytes with fewer plus the error of %d bytes", ConsumerScaleFactor, active[1], ConsumerScaleFactor, active[0], heapError))
	}
	return errors.Join(errs...)
}

// String returns the measures on one line, and the live heaps of the rounds.
func (m ConsumerMemory) String() string {
	idle, active := m.Idle(), m.Active()
	return fmt.Sprintf("live heap after %d events of %d idle tenants: %d bytes, of %d: %d bytes; growth with %d active tenants: %d bytes, with %d: %d bytes; live heaps of the rounds: %v",
		scaleIdleEvents, scaleIdleTenants, idle[0], ConsumerScaleFactor*scaleIdleTenants, idle[1],
		scaleActiveTenants, active[0], ConsumerScaleFactor*scaleActiveTenants, active[1], m.Heaps)
}

// ConsumerDisk is what MeasureConsumerDisk measured: after each round, the
// total bytes of the files under the data directory, the bytes of all files
// whose names do not end in ".manifest", and the bytes of all files whose
// names end in ".manifest", together with the number of segments of the
// Stream layer that the node compacted. Bytes[i] equals
// DataBytes[i] + ManifestBytes[i].
type ConsumerDisk struct {
	Bytes         []int64
	DataBytes     []int64
	ManifestBytes []int64
	Compacted     uint64
}

// scaleClock is a clock whose time moves only when a measure moves it, and
// whose timers never fire.
type scaleClock struct {
	mu      sync.Mutex
	now     time.Time
	elapsed time.Duration
}

func (c *scaleClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.now)
}

func (c *scaleClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.elapsed)
}

func (*scaleClock) NewTimer(time.Duration) clock.Timer { return stoppedTimer{} }

// advance moves the clock forward by d, and returns its time after the move.
func (c *scaleClock) advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	c.elapsed += d
	return c.now
}

// scaleNode is a node in the process for a measure, with the Processor of
// its leader, its clock, and the executor of its background work.
type scaleNode struct {
	ctx   context.Context
	n     *node.Node
	p     *queryprocessor.Processor
	clock *scaleClock
	ex    *background.Executor
	rng   *rand.Rand
}

// openScaleNode opens a node with the small thresholds in the directory dir
// on the disk of the operating system, with its background work on an
// executor in the stepped mode, and runs the statements setup on it. The
// node makes a checkpoint when the log holds checkpointAmount bytes that no
// checkpoint covers, or at the small threshold for 0. closeNode closes it and
// its executor, and turns the small thresholds off.
func openScaleNode(ctx context.Context, dir string, checkpointAmount int64, setup ...string) (_ *scaleNode, closeNode func() error, err error) {
	testport.SetSmallThresholds(true)
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		testport.SetSmallThresholds(false)
		return nil, nil, err
	}
	c := &scaleClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	ex := background.New(background.Options{Clock: c, Stepped: true})
	n, err := node.Open(node.Options{
		FS: vfs.OS{}, Dir: dir, Clock: c, Metrics: reg, Executor: ex, CheckpointAmount: checkpointAmount,
		Stop: func(_ context.Context, err error) error { return err },
	})
	if err != nil {
		testport.SetSmallThresholds(false)
		return nil, nil, errors.Join(err, ex.Close())
	}
	closeNode = func() error {
		defer testport.SetSmallThresholds(false)
		if err := n.Close(ctx, true); err != nil {
			return fmt.Errorf("close the node: %w", err)
		}
		if err := ex.Close(); err != nil {
			return fmt.Errorf("close the executor of the node: %w", err)
		}
		return nil
	}
	p, err := n.Lead(ctx)
	if err != nil {
		return nil, nil, errors.Join(err, closeNode())
	}
	s := &scaleNode{ctx: ctx, n: n, p: p, clock: c, ex: ex, rng: rand.New(rand.NewPCG(5, 6))}
	for _, sql := range setup {
		if err := s.run("", queryprocessor.Step{SQL: sql}); err != nil {
			return nil, nil, errors.Join(err, closeNode())
		}
	}
	if err := s.pass(); err != nil {
		return nil, nil, errors.Join(err, closeNode())
	}
	return s, closeNode, nil
}

// run runs the statements in a batch with the tenant ID tn, or with none.
func (s *scaleNode) run(tn string, steps ...queryprocessor.Step) error {
	var id tenant.Key
	if tn != "" {
		var err error
		if id, err = tenant.Parse(ids.TenantTypeID(sqlmodel.TenantType), tn, "the tenant ID"); err != nil {
			return err
		}
	}
	if _, err := executeTx(s.p, s.ctx, id, steps, nil, nil); err != nil {
		return fmt.Errorf("%s: %w", steps[0].SQL, err)
	}
	return nil
}

// emit emits n events of payload bytes each to the Stream stream in a batch
// with the tenant ID tn, each with the ordering key key, or with none for
// "".
func (s *scaleNode) emit(tn, stream string, n, payload int, key string) error {
	sql := "EMIT INTO " + stream + " (type, payload) VALUES ('scale', $p1)"
	params := []types.Value{types.BytesValue(string(make([]byte, payload)))}
	if key != "" {
		sql += " ORDERING KEY $p2"
		params = append(params, types.StringValue(key))
	}
	steps := make([]queryprocessor.Step, n)
	for i := range steps {
		steps[i] = queryprocessor.Step{SQL: sql, Params: paramsOf(params...)}
	}
	return s.run(tn, steps...)
}

// pass runs a pass of the node over the times of its Streams and Consumers:
// the backfill of a new Consumer, among others. Then the node is quiet.
func (s *scaleNode) pass() error {
	return s.n.AdvanceTransitions(s.ctx, s.clock.WallNow().Time())
}

// quiet runs the background work of the node until it is quiet: no step
// runs, no step can run at the time of the clock, and every stage caught up.
func (s *scaleNode) quiet() { s.ex.RunUntilQuiet() }

// runFor moves the clock by d. On the way, it moves the clock to each
// deadline of the background work, and runs the work there until it is
// quiet, so that each step runs at its time, as on a node whose clock runs.
func (s *scaleNode) runFor(d time.Duration) {
	end := s.clock.WallNow().Add(d)
	for {
		s.quiet()
		now := s.clock.WallNow()
		if !now.Before(end) {
			return
		}
		_, next := s.ex.Quiet()
		nextWall := clock.WallOf(next)
		if nextWall.IsZero() || nextWall.After(end) {
			nextWall = end
		}
		s.clock.advance(nextWall.Time().Sub(now.Time()))
	}
}

// take attaches a worker to the Consumer name, takes n deliveries, and
// detaches it.
func (s *scaleNode) take(name string, n int) ([]delivery.Delivered, error) {
	w, err := s.n.Delivery().Subscribe(s.ctx, name, tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
	if err != nil {
		return nil, err
	}
	defer w.Close()
	// Subscribe caught each Data Shard up with the catalog of Meta, so the
	// pass runs the backfill of the Consumer on each.
	if err := s.pass(); err != nil {
		return nil, err
	}
	if err := w.AddCredits(uint64(n)); err != nil {
		return nil, err
	}
	// The dispatcher of the Consumer is a task of the executor, so it
	// delivers only while the work runs until quiet.
	s.quiet()
	out := make([]delivery.Delivered, 0, n)
	for range n {
		d, err := w.Next(s.ctx)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

// settle settles each delivery of ds of the Consumer consumer, each in a
// batch of its tenant, with the statement that kind gives: ACK or TERM.
func (s *scaleNode) settle(consumer string, ds []delivery.Delivered, kind func(delivery.Delivered) string) error {
	for i, d := range ds {
		step := queryprocessor.Step{SQL: kind(d) + " ON " + consumer + " $p1", Params: paramsOf(types.StringValue(d.Receipt))}
		dt, _ := d.Tenant.Get()
		if err := s.run(dt.ID, step); err != nil {
			return fmt.Errorf("settle the delivery %d of %d: %w", i, len(ds), err)
		}
	}
	return nil
}

// flush flushes the Table / State layer of each shard.
func (s *scaleNode) flush() error {
	for _, m := range s.n.Machines() {
		tables, _ := m.Layers()
		if err := tables.Flush(); err != nil {
			return fmt.Errorf("flush the table / state layer: %w", err)
		}
	}
	return nil
}

// liveHeap returns the bytes of the live heap of the process after a
// collection of the garbage. Callers must run without concurrent
// memory-intensive work in the same process because runtime.ReadMemStats
// observes the whole process heap.
func liveHeap() int64 {
	runtime.GC()
	runtime.GC()
	var st runtime.MemStats
	runtime.ReadMemStats(&st)
	return int64(st.HeapAlloc)
}

// scaleTenant returns the name of the tenant i of a measure of the kind
// kind.
func scaleTenant(kind string, i int) string { return fmt.Sprintf("%s-%05d", kind, i) }

// MeasureConsumerMemory measures the memory of the Consumers with idle and
// with active tenants, on four nodes in directories under dir in each of
// scaleRounds rounds: with scaleIdleTenants idle tenants and no active
// tenant, with ConsumerScaleFactor times as many idle tenants, with
// scaleActiveTenants active tenants, and with ConsumerScaleFactor times as
// many.
func MeasureConsumerMemory(ctx context.Context, dir string) (ConsumerMemory, error) {
	var m ConsumerMemory
	for r := range scaleRounds {
		for k, shape := range [4][2]int{
			{scaleIdleTenants, 0},
			{ConsumerScaleFactor * scaleIdleTenants, 0},
			{scaleIdleTenants, scaleActiveTenants},
			{scaleIdleTenants, ConsumerScaleFactor * scaleActiveTenants},
		} {
			h, err := measureNodeMemory(ctx, filepath.Join(dir, fmt.Sprintf("node-%d-%d", r, k)), shape[0], shape[1])
			if err != nil {
				return ConsumerMemory{}, err
			}
			m.Heaps[k] = append(m.Heaps[k], h)
		}
	}
	return m, nil
}

// measureNodeMemory runs the work of the memory measure on a node in the
// directory dir with the events of idle idle tenants and of active active
// tenants. It closes the node with a checkpoint, and opens it again, which
// starts a new term with no history of the writes and cold caches. Then a
// worker of each Consumer takes a delivery, and it returns the live heap of
// the node when it is quiet. The measure does not move the clock, so no step
// that waits for its pace runs.
func measureNodeMemory(ctx context.Context, dir string, idle, active int) (heap int64, err error) {
	setup := []string{
		workload.CreateTenantType,
		"CREATE STREAM idle_s " + workload.LoadEventColumns,
		"CREATE CONSUMER idle_c ON idle_s SET max_delivering_per_tenant = 1000",
		"CREATE STREAM active_s " + workload.LoadEventColumns,
		"CREATE CONSUMER active_c ON active_s",
	}
	if err := scaleWork(ctx, dir, setup, idle, active); err != nil {
		return 0, err
	}
	s, closeNode, err := openScaleNode(ctx, dir, 0)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, closeNode()) }()
	if err := s.emit(scaleTenant("idle", 0), "idle_s", 1, 16, ""); err != nil {
		return 0, err
	}
	if _, err := s.take("idle_c", 1); err != nil {
		return 0, err
	}
	if active > 0 {
		if _, err := s.take("active_c", 1); err != nil {
			return 0, err
		}
	}
	s.quiet()
	return liveHeap(), nil
}

// scaleWork runs the statements setup on a new node in the directory dir,
// emits scaleIdleEvents events of idle tenants to idle_s, takes them with
// idle_c and ACKs them, emits scaleActiveEvents events with ordering keys of
// their own for each of active tenants to active_s, and closes the node with
// a checkpoint.
func scaleWork(ctx context.Context, dir string, setup []string, idle, active int) (err error) {
	s, closeNode, err := openScaleNode(ctx, dir, 0, setup...)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, closeNode()) }()
	for i := range scaleIdleEvents {
		if err := s.emit(scaleTenant("idle", i%idle), "idle_s", 1, 16, ""); err != nil {
			return err
		}
	}
	ds, err := s.take("idle_c", scaleIdleEvents)
	if err != nil {
		return err
	}
	if err := s.settle("idle_c", ds, func(delivery.Delivered) string { return "ACK" }); err != nil {
		return err
	}
	for i := range active {
		for k := range scaleActiveEvents {
			if err := s.emit(scaleTenant("active", i), "active_s", 1, 16, fmt.Sprintf("key-%d", k)); err != nil {
				return err
			}
		}
	}
	return nil
}

// MeasureConsumerDisk measures the bytes of the data directory of a node in
// the directory dir while its Consumers take and settle the events of rounds
// of events. The node checkpoints each entry, so growth that only the
// checkpoint by the amount of the log makes is outside this measure.
func MeasureConsumerDisk(ctx context.Context, dir string) (ConsumerDisk, error) {
	return MeasureConsumerDiskWithFlushes(ctx, dir, nil)
}

// MeasureConsumerDiskWithFlushes is MeasureConsumerDisk, which also flushes
// the Table / State layer of every shard after the events of each round r
// for which flushAt(r) is true, from 0, as a checkpoint that falls there
// does. A nil flushAt flushes in no round.
func MeasureConsumerDiskWithFlushes(ctx context.Context, dir string, flushAt func(round int) bool) (_ ConsumerDisk, err error) {
	s, closeNode, err := openScaleNode(ctx, dir, 1,
		workload.CreateTenantType,
		"CREATE STREAM disk_w "+workload.LoadEventColumns+" SET max_age = 1s",
		"CREATE CONSUMER disk_wc ON disk_w SET max_delivering_per_tenant = 1000, dead_letter_max_age = 1s, completed_max_age = 1s",
		"CREATE STREAM disk_l "+workload.LoadEventColumns+" SET max_age = 1s",
		"CREATE CONSUMER disk_lc ON disk_l START AT EARLIEST SET max_delivering_per_tenant = 1000, dead_letter_max_age = 1s, completed_max_age = 1s",
	)
	if err != nil {
		return ConsumerDisk{}, err
	}
	defer func() { err = errors.Join(err, closeNode()) }()
	compacted := testport.SceneCount(check.SceneStreamSegmentCompacted)
	tenants := []string{scaleTenant("disk", 0), scaleTenant("disk", 1)}
	var d ConsumerDisk
	for round := range diskRounds {
		for _, stream := range []string{"disk_w", "disk_l"} {
			for _, tn := range tenants {
				for range diskEvents / len(tenants) {
					if err := s.emit(tn, stream, 1, diskPayload, ""); err != nil {
						return ConsumerDisk{}, err
					}
				}
			}
		}
		if flushAt != nil && flushAt(round) {
			if err := s.flush(); err != nil {
				return ConsumerDisk{}, err
			}
		}
		for _, c := range []string{"disk_wc", "disk_lc"} {
			ds, err := s.take(c, diskEvents)
			if err != nil {
				return ConsumerDisk{}, err
			}
			s.rng.Shuffle(len(ds), func(i, j int) { ds[i], ds[j] = ds[j], ds[i] })
			if err := s.settle(c, ds, func(delivery.Delivered) string {
				if s.rng.IntN(diskTermOneIn) == 0 {
					return "TERM"
				}
				return "ACK"
			}); err != nil {
				return ConsumerDisk{}, err
			}
		}
		s.runFor(2 * time.Second)
		total, data, manifest, err := dirDiskBytes(dir)
		if err != nil {
			return ConsumerDisk{}, err
		}
		d.Bytes = append(d.Bytes, total)
		d.DataBytes = append(d.DataBytes, data)
		d.ManifestBytes = append(d.ManifestBytes, manifest)
	}
	d.Compacted = testport.SceneCount(check.SceneStreamSegmentCompacted) - compacted
	return d, nil
}

// dirDiskBytes returns the total bytes, the bytes of non-manifest files, and
// the bytes of files whose names end in ".manifest" under dir. total equals
// data + manifest.
func dirDiskBytes(dir string) (total, data, manifest int64, err error) {
	err = filepath.WalkDir(dir, func(_ string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		info, err := e.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if strings.HasSuffix(e.Name(), ".manifest") {
			manifest += info.Size()
		} else {
			data += info.Size()
		}
		return nil
	})
	if err != nil {
		return 0, 0, 0, err
	}
	return data + manifest, data, manifest, nil
}
