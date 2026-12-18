package node

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// stopCalls records the calls of the stop function of a node.
type stopCalls struct {
	mu   sync.Mutex
	errs []error
}

func (s *stopCalls) stop(_ context.Context, err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errs = append(s.errs, err)
	return err
}

// with returns the errors of the calls whose message has part.
func (s *stopCalls) with(part string) []error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []error
	for _, err := range s.errs {
		if strings.Contains(err.Error(), part) {
			out = append(out, err)
		}
	}
	return out
}

// failingNode opens a node on fsys, or in memory when fsys is nil, whose
// stop function records its calls, and leads it. It closes the node, with
// no checkpoint, when the test ends.
func failingNode(t *testing.T, fsys vfs.FS) (*Node, *stopCalls) {
	t.Helper()
	calls := &stopCalls{}
	o := Options{InMemory: true, Clock: clock.Real{}, Stop: calls.stop}
	if fsys != nil {
		o.InMemory, o.FS, o.Dir = false, fsys, "data"
	}
	n, err := Open(withExecutor(t, o))
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), false); err != nil {
			t.Errorf("close the node: %v", err)
		}
	})
	if _, err := n.Lead(t.Context()); err != nil {
		t.Fatalf("lead: %v", err)
	}
	return n, calls
}

// A step of the transitions of the Streams, of the retirement of their
// positions, or of the dispatcher of a Consumer that meets committed data
// that it cannot read correctly, a catalog with a name of a Stream that has
// no definition, stops the process through the stop function of the node.
// The workers of the dispatcher are detached.
func TestAFailedStepOfTheTasksOfTheStreamsStopsTheProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, calls := failingNode(t, nil)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		w, err := n.Subscribe(t.Context(), "w", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		id, err := n.metaAdj.NewObjectID()
		if err != nil {
			t.Fatal(err)
		}
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "broken"), Value: mustEncode(catalog.EncodeNameTarget(catalog.NewStream(catalog.ObjectID(id)).Object()))},
		}, []commitrequest.Mark{{Key: catalog.IDCounterKey(), Prefix: catalog.IDCounterPrefix(), Value: commitrequest.HighestObjectID}})
		if err := n.AdvanceTransitions(t.Context(), clock.Real{}.Now()); err != nil {
			t.Fatal(err)
		}
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		for _, part := range []string{"run the transitions of the streams of shard", "retire the positions of the streams of shard", "deliver the events of the consumer public.w"} {
			if got := calls.with(part); len(got) != 1 || !strings.Contains(got[0].Error(), "names no definition of a stream") {
				t.Errorf("the stops with %q are %v, want one with the name that names no definition", part, got)
			}
		}
		if _, err := w.Next(t.Context()); !hasReasonOf(err, reasons.LeaderUnavailable) {
			t.Errorf("the worker of the dispatcher that failed gets %v, want LEADER_UNAVAILABLE", err)
		}
	})
}

// Close of the node waits for the dispatcher that the Close of its last
// worker closes, while a step of the dispatcher runs: the hook holds the
// step, which runs on a goroutine of the test, and the Close of the worker,
// which took the Consumer from the engine, waits for it. Close of the node
// returns after the step, and the executor closes with no task left.
func TestCloseWaitsForADispatcherThatTheCloseOfAWorkerCloses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open the node: %v", err)
		}
		if _, err := n.Lead(t.Context()); err != nil {
			t.Fatalf("lead: %v", err)
		}
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		emitEvents(t, n, def.ID, *def, "", 1)
		entered, release := make(chan struct{}), make(chan struct{})
		held := false
		n.consumers.asked = func(_ *shardUnit, ans commitrequest.Answer) {
			if len(ans.Deliveries) == 0 || held {
				return
			}
			held = true
			close(entered)
			<-release
		}
		w, err := n.Subscribe(t.Context(), "w", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		quiet := make(chan struct{})
		go func() {
			n.o.Executor.RunUntilQuiet()
			close(quiet)
		}()
		<-entered
		detached := make(chan struct{})
		go func() {
			w.Close()
			close(detached)
		}()
		synctest.Wait()
		closed := make(chan error, 1)
		go func() { closed <- n.Close(context.Background(), false) }()
		synctest.Wait()
		if len(closed) != 0 {
			t.Fatalf("Close of the node returned %v while a step of the dispatcher runs", <-closed)
		}
		close(release)
		<-detached
		if err := <-closed; err != nil {
			t.Errorf("close the node: %v", err)
		}
		<-quiet
		if len(*codes) != 0 {
			t.Errorf("the node stopped the process with the codes %v", *codes)
		}
	})
}

// A pass that the clock passes while it runs runs again at once, so the
// work that came on a shard after the pass left it is not left until the
// clock moves again. The clock stands, as the clock of the operating
// system that a test of the test-only build stops. The executor runs in the
// stepped mode, and the test moves the clock past the work between the
// step of the pass on the Global Shard and its steps on the other shards.
func TestAPassThatTheClockPassedRunsAgain(t *testing.T) {
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name string
		// pass is the pass, and move the move of the clock past the work.
		pass func(n *Node) *shardPass
		move time.Duration
		// work makes the work on the Global Shard. It returns what the test runs
		// after the step of the pass on the Global Shard, and whether the pass did
		// the work.
		work func(t *testing.T, n *Node) (after func(), done func() bool)
	}{
		{
			// The delivery comes after the step, so the time of the next
			// transition of the Global Shard does not have its deadline.
			name: "the expiry of a delivery",
			pass: func(n *Node) *shardPass { return &n.transitions },
			move: 2 * time.Second,
			work: func(t *testing.T, n *Node) (func(), func() bool) {
				def := testStream()
				def.ID = createStream(t, n, "jobs", *def)
				c := consumerDef()
				c.AckWaitMicros, c.MaxDeliver = 1_000_000, 1
				id := uint64(createConsumer(t, n, "w", def, "jobs", c))
				emitEvents(t, n, def.ID, *def, "", 1)
				return func() { deliverOne(t, n, def.ID, id) }, func() bool { return deadLetters(t, n, id) == 1 }
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(fixedClock{start})
				n, ex := steppedNode(t, clk)
				after, done := c.work(t, n)
				ex.RunUntilQuiet()
				p := c.pass(n)
				p.wake()
				stepTo(t, ex, p)
				after()
				if done() {
					t.Fatalf("the work is done before the clock passed it")
				}
				if _, err := clk.Advance(c.move); err != nil {
					t.Fatal(err)
				}
				ex.RunUntilQuiet()
				if !done() {
					t.Errorf("the clock passed the work while the %s ran, and the work is not done", p.name)
				}
			})
		})
	}
}

// mustEncode returns b, and panics on err.
func mustEncode(b []byte, err error) []byte {
	if err != nil {
		panic(err)
	}
	return b
}

// fixedClock is a clock that stays at one time, the base of a Virtual clock.
type fixedClock struct{ at time.Time }

func (c fixedClock) Now() time.Time { return c.at }

// commitMetaCatalog commits the catalog mutations on Meta alone, as a DDL
// does: the Data Shards keep the catalog before it until a sync.
func commitMetaCatalog(t *testing.T, n *Node, muts []logentry.Mutation) {
	t.Helper()
	var writes []commitrequest.Range
	for _, m := range muts {
		if p, ok := m.(logentry.TablePut); ok {
			writes = append(writes, commitrequest.Point(p.Key))
		}
	}
	ans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
		Snapshot: n.meta.log.CommittedLSN(), Writes: writes, Mutations: muts,
		BaseCatalogVersion: ids.CatalogVersion(n.meta.catalogVersion()), ChangesCatalog: true,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit the catalog = %+v, %v", ans, err)
	}
	n.metaAdj.Release(ans.Ticket)
	if err := waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
		t.Fatal(err)
	}
}
