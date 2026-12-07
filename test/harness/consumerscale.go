package harness

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The scale checks of the Consumers run on nodes in the process, whose data
// directories are on the disk of the operating system, with the small
// thresholds of the test-only build and a clock that moves only when a
// measure moves it, and whose timers never fire (scaleClock). The passes of
// a node over the times of its Streams and Consumers run only when a measure
// asks for them, so what a measure runs is the same in each call, and only
// the time that it takes changes.
//
// MeasureConsumerMemory runs the same work on two nodes: the same number of
// batches, each of which emits one event, the deliveries of the events to
// the Consumer of a 'WORKQUEUE' Stream, and their ACKs. The events of the
// first node have scaleIdleTenants tenants, and those of the second
// ConsumerScaleFactor times as many, which then have no event that waits or
// is in process. It measures the live heap of the process with each node
// after the work. Then each node gets the events of tenants whose events
// wait for their deliveries on another Consumer, each event with an ordering
// key of its own: scaleActiveTenants tenants on the first node, and ten times
// as many on the second, and the measure is the growth of the live heap.
//
// MeasureConsumerDisk emits events to a 'WORKQUEUE' Stream and to a 'LIMITS'
// Stream with max_age round after round, ACKs them in a random order, TERMs
// some of them into DLQs with dead_letter_max_age, moves the clock past both
// ages after each round, and measures the bytes of the data directory after
// each round, and the segments of the Stream layer that the node compacted.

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
	diskRounds         = 12
	diskEvents         = 90
	diskPayload        = 200
	diskTermOneIn      = 8
)

// ConsumerMemory is what MeasureConsumerMemory measured, in bytes of the live
// heap of the process after a collection of the garbage.
type ConsumerMemory struct {
	// Idle holds the live heap of the node with scaleIdleTenants idle
	// tenants, and of the node with ConsumerScaleFactor times as many.
	Idle [2]int64
	// Active holds the growth of the live heap over Idle[0] of the node with
	// scaleActiveTenants active tenants, and of the node with
	// ConsumerScaleFactor times as many.
	Active [2]int64
}

// String returns the measures on one line.
func (m ConsumerMemory) String() string {
	return fmt.Sprintf("live heap after %d events of %d idle tenants: %d bytes, of %d: %d bytes; growth with %d active tenants: %d bytes, with %d: %d bytes",
		scaleIdleEvents, scaleIdleTenants, m.Idle[0], ConsumerScaleFactor*scaleIdleTenants, m.Idle[1],
		scaleActiveTenants, m.Active[0], ConsumerScaleFactor*scaleActiveTenants, m.Active[1])
}

// ConsumerDisk is what MeasureConsumerDisk measured: the bytes of the files
// of the data directory after each round, and the number of the segments of
// the Stream layer that the node compacted.
type ConsumerDisk struct {
	Bytes     []int64
	Compacted uint64
}

// scaleClock is a clock whose time moves only when a measure moves it, and
// whose timers never fire.
type scaleClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *scaleClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (*scaleClock) NewTimer(time.Duration) clock.Timer { return stoppedTimer{} }

// advance moves the clock forward by d, and returns its time after the move.
func (c *scaleClock) advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

// scaleNode is a node in the process for a measure, with the Processor of
// its leader and its clock.
type scaleNode struct {
	ctx   context.Context
	n     *node.Node
	p     *queryprocessor.Processor
	clock *scaleClock
	rng   *rand.Rand
}

// openScaleNode opens a node with the small thresholds in the directory dir
// on the disk of the operating system, and runs the statements setup on it.
// closeNode closes it, and turns the small thresholds off.
func openScaleNode(ctx context.Context, dir string, setup ...string) (_ *scaleNode, closeNode func() error, err error) {
	testport.SetSmallThresholds(true)
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		testport.SetSmallThresholds(false)
		return nil, nil, err
	}
	c := &scaleClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	n, err := node.Open(node.Options{
		FS: vfs.OS{}, Dir: dir, Clock: c, Metrics: reg,
		Stop: func(_ context.Context, err error) error { return err },
	})
	if err != nil {
		testport.SetSmallThresholds(false)
		return nil, nil, err
	}
	closeNode = func() error {
		defer testport.SetSmallThresholds(false)
		if err := n.Close(ctx, true); err != nil {
			return fmt.Errorf("close the node: %w", err)
		}
		return nil
	}
	p, err := n.Lead(ctx)
	if err != nil {
		return nil, nil, errors.Join(err, closeNode())
	}
	s := &scaleNode{ctx: ctx, n: n, p: p, clock: c, rng: rand.New(rand.NewPCG(5, 6))}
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
	var id tenant.ID
	if tn != "" {
		var err error
		if id, err = tenant.Parse(tn, "the tenant"); err != nil {
			return err
		}
	}
	if _, err := s.p.ExecuteTx(s.ctx, id, steps, nil, nil); err != nil {
		return fmt.Errorf("%s: %w", steps[0].SQL, err)
	}
	return nil
}

// emit emits n events of payload bytes each to the Stream stream in a batch
// with the tenant ID tn, or with none, each with the ordering key key, or
// with none for "".
func (s *scaleNode) emit(tn, stream string, n, payload int, key string) error {
	sql := "EMIT INTO " + stream + " TYPE 'scale' PAYLOAD ?"
	params := []types.Value{types.BytesValue(string(make([]byte, payload)))}
	if key != "" {
		sql = "EMIT INTO " + stream + " TYPE 'scale' ORDERING KEY ? PAYLOAD ?"
		params = append([]types.Value{types.StringValue(key)}, params...)
	}
	steps := make([]queryprocessor.Step, n)
	for i := range steps {
		steps[i] = queryprocessor.Step{SQL: sql, Params: params}
	}
	return s.run(tn, steps...)
}

// pass runs a pass of the node over the times of its Streams and Consumers:
// the backfill of a new Consumer, among others.
func (s *scaleNode) pass() error {
	return s.n.AdvanceTransitions(s.ctx, s.clock.Now())
}

// take attaches a worker to the Consumer name, takes n deliveries, and
// detaches it.
func (s *scaleNode) take(name string, n int) ([]node.Delivered, error) {
	w, err := s.n.Subscribe(s.ctx, name, 0)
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
	out := make([]node.Delivered, 0, n)
	for range n {
		d, err := w.Next(s.ctx)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

// settle settles each delivery of ds with the action kind.
func (s *scaleNode) settle(ds []node.Delivered, kind func(node.Delivered) node.SettleKind) error {
	actions := make([]node.SettleAction, len(ds))
	for i, d := range ds {
		actions[i] = node.SettleAction{Receipt: d.Receipt, Kind: kind(d)}
	}
	for i, err := range s.n.Settle(s.ctx, actions) {
		if err != nil {
			return fmt.Errorf("settle the delivery %d of %d: %w", i, len(actions), err)
		}
	}
	return nil
}

// flush flushes the Table / State layer of each shard, so that the
// memtables hold nothing that a measure counts.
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
// collection of the garbage.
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
// with active tenants, on four nodes in directories under dir: with
// scaleIdleTenants idle tenants and no active tenant, with
// ConsumerScaleFactor times as many idle tenants, with scaleActiveTenants
// active tenants, and with ConsumerScaleFactor times as many.
func MeasureConsumerMemory(ctx context.Context, dir string) (ConsumerMemory, error) {
	var heaps [4]int64
	for k, shape := range [4][2]int{
		{scaleIdleTenants, 0},
		{ConsumerScaleFactor * scaleIdleTenants, 0},
		{scaleIdleTenants, scaleActiveTenants},
		{scaleIdleTenants, ConsumerScaleFactor * scaleActiveTenants},
	} {
		h, err := measureNodeMemory(ctx, filepath.Join(dir, fmt.Sprintf("node-%d", k)), shape[0], shape[1])
		if err != nil {
			return ConsumerMemory{}, err
		}
		heaps[k] = h
	}
	return ConsumerMemory{Idle: [2]int64{heaps[0], heaps[1]}, Active: [2]int64{heaps[2] - heaps[0], heaps[3] - heaps[0]}}, nil
}

// measureNodeMemory runs the work of the memory measure on a node in the
// directory dir with the events of idle idle tenants and of active active
// tenants. It closes the node with a checkpoint, and opens it again, which
// starts a new term with no history of the writes and cold caches. Then a
// worker of each Consumer takes a delivery, and it returns the live heap.
func measureNodeMemory(ctx context.Context, dir string, idle, active int) (heap int64, err error) {
	setup := []string{
		"CREATE STREAM idle_s (retention = 'WORKQUEUE')",
		"CREATE CONSUMER idle_c ON idle_s (max_inflight_per_tenant = 1000)",
		"CREATE STREAM active_s",
		"CREATE CONSUMER active_c ON active_s",
	}
	if err := scaleWork(ctx, dir, setup, idle, active); err != nil {
		return 0, err
	}
	s, closeNode, err := openScaleNode(ctx, dir)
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
	return liveHeap(), nil
}

// scaleWork runs the statements setup on a new node in the directory dir,
// emits scaleIdleEvents events of idle tenants to idle_s, takes them with
// idle_c and ACKs them, emits scaleActiveEvents events with ordering keys of
// their own for each of active tenants to active_s, and closes the node with
// a checkpoint.
func scaleWork(ctx context.Context, dir string, setup []string, idle, active int) (err error) {
	s, closeNode, err := openScaleNode(ctx, dir, setup...)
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
	if err := s.settle(ds, func(node.Delivered) node.SettleKind { return node.SettleAck }); err != nil {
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
// of events.
func MeasureConsumerDisk(ctx context.Context, dir string) (_ ConsumerDisk, err error) {
	s, closeNode, err := openScaleNode(ctx, dir,
		"CREATE STREAM disk_w (retention = 'WORKQUEUE')",
		"CREATE CONSUMER disk_wc ON disk_w (max_inflight_per_tenant = 1000, dead_letter_max_age = '1 second')",
		"CREATE STREAM disk_l (max_age = '1 second')",
		"CREATE CONSUMER disk_lc ON disk_l (start_at = 'EARLIEST', max_inflight_per_tenant = 1000, dead_letter_max_age = '1 second')",
	)
	if err != nil {
		return ConsumerDisk{}, err
	}
	defer func() { err = errors.Join(err, closeNode()) }()
	compacted := testport.SceneCount(SceneStreamSegmentCompacted)
	tenants := []string{"", scaleTenant("disk", 0)}
	var d ConsumerDisk
	for range diskRounds {
		for _, stream := range []string{"disk_w", "disk_l"} {
			for _, tn := range tenants {
				for range diskEvents / len(tenants) {
					if err := s.emit(tn, stream, 1, diskPayload, ""); err != nil {
						return ConsumerDisk{}, err
					}
				}
			}
		}
		for _, c := range []string{"disk_wc", "disk_lc"} {
			ds, err := s.take(c, diskEvents)
			if err != nil {
				return ConsumerDisk{}, err
			}
			s.rng.Shuffle(len(ds), func(i, j int) { ds[i], ds[j] = ds[j], ds[i] })
			if err := s.settle(ds, func(node.Delivered) node.SettleKind {
				if s.rng.IntN(diskTermOneIn) == 0 {
					return node.SettleTerm
				}
				return node.SettleAck
			}); err != nil {
				return ConsumerDisk{}, err
			}
		}
		s.clock.advance(2 * time.Second)
		if err := s.pass(); err != nil {
			return ConsumerDisk{}, err
		}
		if err := s.flush(); err != nil {
			return ConsumerDisk{}, err
		}
		n, err := dirBytes(dir)
		if err != nil {
			return ConsumerDisk{}, err
		}
		d.Bytes = append(d.Bytes, n)
	}
	d.Compacted = testport.SceneCount(SceneStreamSegmentCompacted) - compacted
	return d, nil
}

// dirBytes returns the bytes of the files under dir.
func dirBytes(dir string) (int64, error) {
	var n int64
	err := filepath.WalkDir(dir, func(_ string, e fs.DirEntry, err error) error {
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
		n += info.Size()
		return nil
	})
	return n, err
}
