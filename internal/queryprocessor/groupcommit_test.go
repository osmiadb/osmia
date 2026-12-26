package queryprocessor

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// gatedFS is an FS whose file syncs wait while its gate is shut. It counts
// the syncs.
type gatedFS struct {
	vfstest.HookFS
	mu    sync.Mutex
	syncs int
	// open is nil while the gate is open. A sync waits until it closes.
	open chan struct{}
}

func newGatedFS() *gatedFS {
	f := &gatedFS{}
	wrap := func(file vfs.File, err error) (vfs.File, error) {
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{Base: file, OnSync: f.sync}, nil
	}
	f.HookFS = vfstest.HookFS{
		Base:            vfs.NewMem(),
		OnCreate:        func(base vfs.FS, name string) (vfs.File, error) { return wrap(base.Create(name)) },
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) { return wrap(base.OpenReadWrite(name)) },
	}
	return f
}

// shut makes the next syncs wait until release.
func (f *gatedFS) shut() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.open = make(chan struct{})
}

// release lets the syncs that wait go on, and opens the gate.
func (f *gatedFS) release() {
	f.mu.Lock()
	defer f.mu.Unlock()
	close(f.open)
	f.open = nil
}

// count returns the number of the syncs so far.
func (f *gatedFS) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.syncs
}

func (f *gatedFS) sync(base vfs.File) error {
	f.mu.Lock()
	f.syncs++
	open := f.open
	f.mu.Unlock()
	if open != nil {
		<-open
	}
	return base.Sync()
}

// recordedMetrics keeps what the leader recorded.
type recordedMetrics struct {
	mu        sync.Mutex
	commits   map[string]int
	conflicts map[string]int
	durations []time.Duration
	// limited counts the conflicts that the limit of the history caused.
	limited map[string]int
	// history is the last size of the history.
	history int64
	// inProgress is the last number in progress of each kind.
	inProgress map[string]int
	// records and recordBytes are the last count of the records of the
	// idempotency keys.
	records, recordBytes int64
}

// newRecordedMetrics returns a recordedMetrics with nothing recorded.
func newRecordedMetrics() *recordedMetrics {
	return &recordedMetrics{commits: map[string]int{}, conflicts: map[string]int{}, limited: map[string]int{}, inProgress: map[string]int{}}
}

func (m *recordedMetrics) TxCommitted(kind string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commits[kind]++
}

func (m *recordedMetrics) TxConflicted(kind string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.conflicts[kind]++
}

func (m *recordedMetrics) TxCommitTook(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.durations = append(m.durations, d)
}

func (m *recordedMetrics) IdempotencyRecords(n, bytes int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records, m.recordBytes = n, bytes
}

func (m *recordedMetrics) TxHistoryLimitConflicted(kind string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.limited[kind]++
}

func (m *recordedMetrics) ConsumerCounted(ids.ObjectID, adjudicator.ConsumerCounts) {}

func (m *recordedMetrics) StreamEmitted(ids.ObjectID, uint64) {}

func (m *recordedMetrics) WriteStalled(time.Duration) {}

func (m *recordedMetrics) ScheduleSkipped(ids.ObjectID, adjudicator.ScheduleSkips) {}

func (m *recordedMetrics) OutboxDelivered(uint64) {}

func (m *recordedMetrics) OutboxDiscarded(string, uint64) {}

func (m *recordedMetrics) TxHistorySize(bytes int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.history = bytes
}

func (m *recordedMetrics) InProgress(kind string, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inProgress[kind] = n
}

// TestCommitsThatArriveTogetherShareOneSync holds the sync of the WAL for
// the entry of one batch. The batches that commit while it waits get their
// entries into the next group of the WAL, so they share one sync. Each
// batch counts as a commit in the metrics, with the time of its commit.
func TestCommitsThatArriveTogetherShareOneSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newGatedFS()
		ex := backgroundtest.New(t, clock.Real{})
		cl, err := commitlog.Open(fsys, "wal", commitlog.Options{Executor: ex, Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatal(err)
		}
		log, err := cl.Shard(shardmap.GlobalID)
		if err != nil {
			_ = cl.Close()
			t.Fatal(err)
		}
		m, err := openStateMachine(vfs.NewMem(), "state", clock.Real{}, ex)
		if err != nil {
			t.Fatal(err)
		}
		run := journaltest.Start(t.Context(), log, journaltest.WithoutSnapshots(m))
		defer func() {
			if err := log.Close(); err != nil {
				t.Errorf("close the log layer: %v", err)
			}
			if err := cl.Close(); err != nil {
				t.Errorf("close the CommitLog: %v", err)
			}
			if err := run.Wait(t.Context()); err == nil {
				t.Error("the run of the log layer ended with no error after the close")
			}
			if err := m.Close(); err != nil {
				t.Errorf("close the state machine: %v", err)
			}
		}()
		metrics := newRecordedMetrics()
		l, err := startOn(t.Context(), log, m.Views(), &fixedClock{t0}, metrics)
		if err != nil {
			t.Fatal(err)
		}
		batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))

		const n = 8
		before := fsys.count()
		fsys.shut()
		done := make(chan error, n)
		commit := func(id int) {
			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO t (id) VALUES ($p1)", i64(int64(id)))}, nil, nil)
			done <- err
		}
		go commit(0)
		synctest.Wait()
		if got := fsys.count() - before; got != 1 {
			t.Fatalf("the first batch made %d syncs before the gate, want 1", got)
		}
		for i := 1; i < n; i++ {
			go commit(i)
		}
		synctest.Wait()
		if len(done) != 0 {
			t.Fatalf("%d batches returned before the sync of their entries", len(done))
		}
		fsys.release()
		for range n {
			if err := <-done; err != nil {
				t.Errorf("ExecuteTx: %v", err)
			}
		}
		if got := fsys.count() - before; got != 2 {
			t.Errorf("%d batches made %d syncs, want 2: one for the first batch, and one for the others", n, got)
		}
		if got := query(t, l, "SELECT * FROM t"); len(got.Rows) != n {
			t.Errorf("t has %d rows, want %d", len(got.Rows), n)
		}
		metrics.mu.Lock()
		defer metrics.mu.Unlock()
		if metrics.commits[kindBatch] != n+1 || len(metrics.conflicts) != 0 || len(metrics.durations) != n+1 {
			t.Errorf("the metrics have %v commits, %v conflicts, and %d commit times, want %d commits of %s, no conflict, and %d times", metrics.commits, metrics.conflicts, len(metrics.durations), n+1, kindBatch, n+1)
		}
	})
}

// TestABatchThatOnlyReadsCountsAsACommitWithNoTime runs a batch that only
// reads. It counts as a commit, and it has no entry, so it has no time of a
// commit.
func TestABatchThatOnlyReadsCountsAsACommitWithNoTime(t *testing.T) {
	e := newEnv(t, true)
	metrics := newRecordedMetrics()
	l, err := startOn(t.Context(), e.log, e.machine.Views(), &fixedClock{t0}, metrics)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, step(createT))
	batch(t, l, step("SELECT * FROM t"))
	if metrics.commits[kindBatch] != 2 || len(metrics.durations) != 1 {
		t.Errorf("the metrics have %v commits and %d commit times, want 2 commits of %s and 1 time", metrics.commits, len(metrics.durations), kindBatch)
	}
}
