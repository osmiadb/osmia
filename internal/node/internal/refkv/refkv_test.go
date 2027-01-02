package refkv

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

type fakeGlobal struct {
	lsn     logentry.LSN
	catalog logentry.LSN
	rows    []kvPair
}

type kvPair struct{ k, v []byte }

func (f fakeGlobal) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	for _, r := range f.rows {
		if len(lower) > 0 && string(r.k) < string(lower) {
			continue
		}
		if len(upper) > 0 && string(r.k) >= string(upper) {
			continue
		}
		if err := fn(r.k, r.v); err != nil {
			return err
		}
	}
	return nil
}

func (f fakeGlobal) LSN() logentry.LSN              { return f.lsn }
func (f fakeGlobal) CatalogVersion() logentry.LSN   { return f.catalog }
func (f fakeGlobal) LeaderTime() opt.Val[ids.Stamp] { return opt.None[ids.Stamp]() }

func TestRootEncodeDecodeRoundTrip(t *testing.T) {
	want := Root{LastRef: 11, Published: 19, Catalog: 7, Bytes: 4096}
	got, ok := DecodeRoot(want.Encode())
	if !ok || got != want {
		t.Fatalf("DecodeRoot = (%+v, %v), want (%+v, true)", got, ok, want)
	}
	if _, ok := DecodeRoot([]byte{1, 2, 3}); ok {
		t.Fatal("DecodeRoot accepted truncated bytes")
	}
}

func TestStoreApplyOrderWaitAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, err := Open(vfs.NewMem(), Dir, kv.Options{Clock: clock.Real{}}, fakeGlobal{lsn: 5, catalog: 2})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if got := store.Root(); got.Published != 5 || got.Catalog != 2 {
			t.Fatalf("initial Root = %+v, want Published=5 Catalog=2", got)
		}
		if got, want := store.StepBytesMax(), store.store.StepBytesMax(); got <= 0 || got != want {
			t.Fatalf("StepBytesMax = %d, want positive match with store (%d)", got, want)
		}

		// Out-of-order LSN must be rejected without advancing Root.
		if _, err := store.apply(7, logentry.Entry{}, change{}); err == nil {
			t.Fatal("out-of-order apply succeeded, want error")
		}
		if got := store.PublishedLSN(); got != 5 {
			t.Fatalf("PublishedLSN after rejected apply = %d, want 5", got)
		}

		// Wait(6) stays blocked until LSN 6 is applied.
		wait6 := store.Wait(6)
		select {
		case <-wait6:
			t.Fatal("Wait(6) closed before LSN 6 was applied")
		default:
		}
		if _, err := store.apply(6, logentry.Entry{}, change{}); err != nil {
			t.Fatalf("apply(6): %v", err)
		}
		select {
		case <-wait6:
		default:
			t.Fatal("Wait(6) did not close after LSN 6 was applied")
		}

		// Wait(10) wakes with kv.ErrClosed behavior once Close is called.
		wait10 := store.Wait(10)
		if err := store.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		select {
		case <-wait10:
		default:
			t.Fatal("Wait(10) did not close on Store.Close")
		}
		if _, err := store.apply(7, logentry.Entry{}, change{}); !errors.Is(err, kv.ErrClosed) {
			t.Fatalf("apply after Close = %v, want kv.ErrClosed", err)
		}
		if _, err := store.View(); !errors.Is(err, kv.ErrClosed) {
			t.Fatalf("View after Close = %v, want kv.ErrClosed", err)
		}
	})
}

type fakeTicketLeader struct {
	acquired int
	released []struct {
		gen   uint64
		entry bool
	}
	appended logentry.LSN
	stopped  chan struct{}
}

func (f *fakeTicketLeader) AcquireRefTicket(keyspace.Tenant) uint64 {
	f.acquired++
	return uint64(f.acquired)
}

func (f *fakeTicketLeader) ReleaseRefTicket(_ keyspace.Tenant, gen uint64, entry bool) {
	f.released = append(f.released, struct {
		gen   uint64
		entry bool
	}{gen: gen, entry: entry})
}

func (f *fakeTicketLeader) AppendedLSN() logentry.LSN { return f.appended }
func (f *fakeTicketLeader) Stopped() <-chan struct{}  { return f.stopped }

func TestSourceCommitSharedReleasesTicketAndOrdersConflicts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, err := Open(vfs.NewMem(), Dir, kv.Options{Clock: clock.Real{}}, fakeGlobal{lsn: 1, catalog: 1})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if cerr := store.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		stopCh := make(chan struct{})
		src := NewSource(SourceConfig{
			Store:       store,
			ReadLSN:     func(context.Context) (logentry.LSN, error) { return 1, nil },
			AppendedLSN: func() logentry.LSN { return 1 },
			StopCh:      stopCh,
			FailureErr:  func() error { return errors.New("stopped") },
		})

		// Catch-up failure releases ticket with entry=false.
		tl := &fakeTicketLeader{stopped: make(chan struct{})}
		catchErr := errors.New("catchup failed")
		_, err = src.CommitShared(t.Context(), func(logentry.LSN) <-chan struct{} {
			ch := make(chan struct{})
			close(ch)
			return ch
		}, tl, commitrequest.Request{}, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			t.Fatal("commit called despite catch-up failure")
			return commitrequest.Answer{}, nil
		}, func(context.Context) error { return catchErr })
		if !errors.Is(err, catchErr) || len(tl.released) != 1 || tl.released[0].entry {
			t.Fatalf("catch-up err=%v released=%+v, want catchErr and entry=false release", err, tl.released)
		}

		// Local non-conflict abort takes precedence over shared conflict.
		store.history.Add(2, []commitrequest.Range{commitrequest.Point([]byte("k"))})
		tl2 := &fakeTicketLeader{appended: 5, stopped: make(chan struct{})}
		ans, err := src.CommitShared(t.Context(), func(logentry.LSN) <-chan struct{} {
			ch := make(chan struct{})
			close(ch)
			return ch
		}, tl2, commitrequest.Request{
			SharedSnapshot: opt.Some(logentry.LSN(1)),
			SharedReads:    []commitrequest.Range{commitrequest.Point([]byte("k"))},
		}, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.BeforeFloor, LSN: 9, Read: 3}, nil
		}, func(context.Context) error { return nil })
		if err != nil || ans.Kind != commitrequest.Aborted || ans.Reason != commitrequest.BeforeFloor || ans.SharedConflict || ans.Read != 0 || ans.LSN != 9 {
			t.Fatalf("shared conflict precedence = (%+v, %v), want local BeforeFloor Read=0 LSN=9", ans, err)
		}
		if len(tl2.released) != 1 || tl2.released[0].entry {
			t.Fatalf("conflict release = %+v, want single entry=false release", tl2.released)
		}

		// Shared conflict with smaller read index wins over local conflict with larger index.
		tl3 := &fakeTicketLeader{appended: 5, stopped: make(chan struct{})}
		ans, err = src.CommitShared(t.Context(), func(logentry.LSN) <-chan struct{} {
			ch := make(chan struct{})
			close(ch)
			return ch
		}, tl3, commitrequest.Request{
			SharedSnapshot: opt.Some(logentry.LSN(1)),
			SharedReads:    []commitrequest.Range{commitrequest.Point([]byte("k"))},
		}, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict, LSN: 10, Read: 2}, nil
		}, func(context.Context) error { return nil })
		if err != nil || !ans.SharedConflict || ans.Reason != commitrequest.Conflict || ans.Read != 0 || ans.LSN != 10 {
			t.Fatalf("shared read precedence = (%+v, %v), want SharedConflict Read=0 LSN=10", ans, err)
		}
	})
}

func TestApplyForwardsTableDeleteRangeElapsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vc := clock.NewVirtual(clock.Real{})
		start := vc.Freeze().Now.Time()
		ex := backgroundtest.New(t, vc)
		tl := kv.LiveTimeline{
			ID:  kv.TimelineID{1},
			Now: func() time.Duration { return 15*time.Hour + max(0, vc.WallNow().Time().Sub(start)) },
		}
		store, err := Open(vfs.NewMem(), Dir, kv.Options{Clock: vc, Timeline: tl, Executor: ex}, fakeGlobal{lsn: 1, catalog: 1})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if cerr := store.Close(); cerr != nil {
				t.Error(cerr)
			}
		})
		if _, err := store.apply(2, logentry.Entry{}, change{mutations: []logentry.Mutation{
			logentry.TablePut{Key: []byte("a"), Value: []byte("1")},
			logentry.TablePut{Key: []byte("b"), Value: []byte("2")},
			logentry.TablePut{Key: []byte("c"), Value: []byte("3")},
		}}); err != nil {
			t.Fatalf("apply put: %v", err)
		}
		if err := store.Flush(); err != nil {
			t.Fatalf("Flush 1: %v", err)
		}
		if _, err := store.apply(3, logentry.Entry{}, change{mutations: []logentry.Mutation{
			logentry.TableDeleteRange{Lower: []byte("b"), Upper: []byte("c"), Elapsed: 10 * time.Hour},
		}}); err != nil {
			t.Fatalf("apply delete range: %v", err)
		}
		if err := store.Flush(); err != nil {
			t.Fatalf("Flush 2: %v", err)
		}
		st, err := store.TableStats()
		if err != nil {
			t.Fatalf("TableStats: %v", err)
		}
		if st.DeletedDataFiles != 1 || st.DeletedDataOldestAge != 10*time.Hour {
			t.Fatalf("TableStats after Elapsed=10h delete = %+v, want DeletedDataFiles=1 DeletedDataOldestAge=10h", st)
		}
	})
}

func TestChangeOfTracksDescriptorAndNameAndSkipsOtherCatalogKinds(t *testing.T) {
	s := &Store{shared: map[ids.ObjectID]struct{}{}}
	descKey := append(keys.Descriptor.Tag(), 0, 0, 0, 0, 0, 0, 0, 99)
	nameKey := append(keys.Name.Tag(), "public\x00t"...)
	idCounterKey := keys.IdCounter.Tag()
	roleKey := append(keys.Role.Tag(), "admin"...)
	controlKey := keys.ControlState.Tag()

	e := logentry.Entry{
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: descKey, Value: []byte{}},
			logentry.TableDelete{Key: nameKey},
			logentry.TablePut{Key: idCounterKey, Value: []byte{1}},
			logentry.TablePut{Key: roleKey, Value: []byte{1}},
			logentry.TablePut{Key: controlKey, Value: []byte{1}},
			logentry.TableDeleteRange{Lower: keys.Role.Tag(), Upper: keys.Grant.Tag()},
			logentry.TableDeleteRange{Lower: keys.Descriptor.Tag(), Upper: keys.Name.Tag()},
		},
	}
	c, err := s.changeOf(e)
	if err != nil {
		t.Fatalf("changeOf: %v", err)
	}
	if !c.catalog || len(c.writes) != 3 {
		t.Fatalf("changeOf = (catalog=%v, len(writes)=%d %+v), want (true, 3)", c.catalog, len(c.writes), c.writes)
	}

	// Failed ApplyEntry (out-of-order LSN) must not record writes in s.history.
	store, err := Open(vfs.NewMem(), Dir, kv.Options{Clock: clock.Real{}}, fakeGlobal{lsn: 5, catalog: 1})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()
	raw, err := logentry.EncodeEntry(logentry.Entry{
		Mutations: []logentry.Mutation{logentry.TableDelete{Key: nameKey}},
	})
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	if _, err := store.ApplyEntry(8, raw, func(logentry.LSN, []byte) error { return nil }); err == nil {
		t.Fatal("out-of-order ApplyEntry succeeded, want error")
	}
	if got := store.history.Size(); got != 0 {
		t.Fatalf("history size after failed ApplyEntry = %d, want 0", got)
	}
}

type bulkGlobal struct {
	pool *kv.Pool
	peak *int64
	rows int
	val  []byte
}

func (g bulkGlobal) Scan(lower, _ []byte, fn func(k, v []byte) error) error {
	if !bytes.Equal(lower, keys.Name.Tag()) {
		return nil
	}
	for i := range g.rows {
		k := binary.BigEndian.AppendUint64(bytes.Clone(keys.Name.Tag()), uint64(i))
		if err := fn(k, g.val); err != nil {
			return err
		}
		*g.peak = max(*g.peak, g.pool.Stats().MemtableBytes)
	}
	return nil
}

func (bulkGlobal) LSN() logentry.LSN              { return 5 }
func (bulkGlobal) CatalogVersion() logentry.LSN   { return 2 }
func (bulkGlobal) LeaderTime() opt.Val[ids.Stamp] { return opt.None[ids.Stamp]() }

func TestOpenRebuildBoundsMemtableMemory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			memBudget = int64(128 << 20)
			rows      = 1536 // 96 MiB under a 32 MiB memtable limit
		)
		budget := memlimit.NewBudget(memBudget)
		pool := kv.NewPool(kv.PoolOptions{MemoryBudget: memBudget, Budget: budget})
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("Pool.Close: %v", err)
			}
		})
		var peak int64
		g := bulkGlobal{
			pool: pool,
			peak: &peak,
			rows: rows,
			val:  bytes.Repeat([]byte("v"), (64<<10)-64),
		}
		s, err := Open(vfs.NewMem(), Dir, kv.Options{Clock: clock.Real{}, Pool: pool, MemoryBudget: memBudget}, g)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		limit := pool.Stats().MemtableLimit
		if peak > limit {
			_ = s.Close()
			t.Fatalf("Rebuild peak memtable bytes = %d (%d MiB), want <= limit %d (%d MiB)", peak, peak>>20, limit, limit>>20)
		}
		if got := s.Root(); got.Published != 5 || got.Catalog != 2 {
			_ = s.Close()
			t.Fatalf("Root after Rebuild = %+v, want Published=5 Catalog=2", got)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

type stampedGlobal struct {
	fakeGlobal
	lt opt.Val[ids.Stamp]
}

func (g stampedGlobal) LeaderTime() opt.Val[ids.Stamp] { return g.lt }

func TestStoreViewCopiesLeaderTimeUnderLockAndUpdatesMonotonically(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g1 := stampedGlobal{fakeGlobal: fakeGlobal{lsn: 5, catalog: 2}, lt: opt.Some(ids.Stamp(100))}
		store, err := Open(vfs.NewMem(), Dir, kv.Options{Clock: clock.Real{}}, g1)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if cerr := store.Close(); cerr != nil {
				t.Error(cerr)
			}
		})
		v1, err := store.View()
		if err != nil {
			t.Fatalf("View 1: %v", err)
		}
		defer func() {
			if cerr := v1.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		if got := v1.LeaderTime(); got != opt.Some(ids.Stamp(100)) {
			t.Fatalf("v1.LeaderTime() = %v, want Some(100)", got)
		}

		// Advancing store via apply does not mutate already-pinned v1.
		if _, err := store.apply(6, logentry.Entry{LeaderTime: 250}, change{}); err != nil {
			t.Fatalf("apply(6): %v", err)
		}
		v2, err := store.View()
		if err != nil {
			t.Fatalf("View 2: %v", err)
		}
		defer func() {
			if cerr := v2.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		if got := v1.LeaderTime(); got != opt.Some(ids.Stamp(100)) {
			t.Fatalf("v1.LeaderTime() changed after apply: %v, want Some(100)", got)
		}
		if got := v2.LeaderTime(); got != opt.Some(ids.Stamp(250)) {
			t.Fatalf("v2.LeaderTime() = %v, want Some(250)", got)
		}

		// Rebuild with an older LeaderTime must not regress store's LeaderTime.
		gOld := stampedGlobal{fakeGlobal: fakeGlobal{lsn: 6, catalog: 2}, lt: opt.Some(ids.Stamp(150))}
		if err := store.Rebuild(gOld, false); err != nil {
			t.Fatalf("Rebuild(older): %v", err)
		}
		if got := store.LeaderTime(); got != opt.Some(ids.Stamp(250)) {
			t.Fatalf("store.LeaderTime() after older Rebuild = %v, want Some(250)", got)
		}

		// Rebuild with a newer LeaderTime advances it for subsequent views.
		gNew := stampedGlobal{fakeGlobal: fakeGlobal{lsn: 7, catalog: 2}, lt: opt.Some(ids.Stamp(400))}
		if err := store.Rebuild(gNew, false); err != nil {
			t.Fatalf("Rebuild(newer): %v", err)
		}
		v3, err := store.View()
		if err != nil {
			t.Fatalf("View 3: %v", err)
		}
		defer func() {
			if cerr := v3.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		if got := v3.LeaderTime(); got != opt.Some(ids.Stamp(400)) {
			t.Fatalf("v3.LeaderTime() = %v, want Some(400)", got)
		}
		if got := v2.LeaderTime(); got != opt.Some(ids.Stamp(250)) {
			t.Fatalf("v2.LeaderTime() changed after Rebuild: %v, want Some(250)", got)
		}
	})
}

func TestStoreApplyFailureLeavesLeaderTimeUnchanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := stampedGlobal{fakeGlobal: fakeGlobal{lsn: 5, catalog: 2}, lt: opt.Some(ids.Stamp(100))}
		store, err := Open(vfs.NewMem(), Dir, kv.Options{Clock: clock.Real{}}, g)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if cerr := store.Close(); cerr != nil {
				t.Error(cerr)
			}
		})

		// Negative elapsed duration causes s.store.Write to fail without closing store.
		badChange := change{
			mutations: []logentry.Mutation{
				logentry.TableDeleteRange{Lower: []byte("a"), Upper: []byte("b"), Elapsed: -time.Second},
			},
		}
		if _, err := store.apply(6, logentry.Entry{LeaderTime: 900}, badChange); err == nil {
			t.Fatal("apply with negative delete-range elapsed succeeded, want error")
		}
		if got := store.PublishedLSN(); got != 5 {
			t.Fatalf("PublishedLSN after failed apply = %d, want 5", got)
		}
		if got := store.LeaderTime(); got != opt.Some(ids.Stamp(100)) {
			t.Fatalf("LeaderTime after failed apply = %v, want Some(100)", got)
		}
		v, err := store.View()
		if err != nil {
			t.Fatalf("View after failed apply: %v", err)
		}
		if got := v.LSN(); got != 5 {
			_ = v.Close()
			t.Fatalf("View().LSN() after failed apply = %d, want 5", got)
		}
		if got := v.LeaderTime(); got != opt.Some(ids.Stamp(100)) {
			_ = v.Close()
			t.Fatalf("View().LeaderTime() after failed apply = %v, want Some(100)", got)
		}
		if err := v.Close(); err != nil {
			t.Fatalf("v.Close: %v", err)
		}

		// Subsequent valid apply advances both PublishedLSN and LeaderTime.
		if _, err := store.apply(6, logentry.Entry{LeaderTime: 300}, change{}); err != nil {
			t.Fatalf("valid apply(6): %v", err)
		}
		v2, err := store.View()
		if err != nil {
			t.Fatalf("View after valid apply: %v", err)
		}
		defer func() {
			if cerr := v2.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		if got := store.LeaderTime(); got != opt.Some(ids.Stamp(300)) {
			t.Fatalf("LeaderTime after valid apply = %v, want Some(300)", got)
		}
		if got := v2.LeaderTime(); got != opt.Some(ids.Stamp(300)) {
			t.Fatalf("View().LeaderTime() after valid apply = %v, want Some(300)", got)
		}
	})
}
