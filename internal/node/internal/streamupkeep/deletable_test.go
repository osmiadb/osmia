package streamupkeep

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/outbox"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

func TestStreamUpkeepDeleteDeadlineStaysIdleWhileDBehind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sc := &virtualShiftClock{base: v}
		base := ids.EpochMicrosOf(sc.WallNow().Time()).Time()
		tr, err := uptime.Open(nil, "", sc, true)
		if err != nil {
			t.Fatal(err)
		}
		ex := background.New(background.Options{Clock: v, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, v, ex)

		// Put a stream with max_age = 12h and one event created at base.
		// Over 10m of running, D gains at most 250m (~4.16h) < 12h, while W is +24h.
		const streamID = ids.ObjectID(10)
		sdef := catalog.NewStream(streamID)
		sdef.MaxAge = opt.Some(ids.DurationMicrosOf(12 * time.Hour))
		sraw, err := catalog.EncodeDescriptor(sdef)
		if err != nil {
			t.Fatal(err)
		}
		pubName, err := catalog.EncodeNameTarget(catalog.NameTarget{ID: catalog.PublicID, Kind: catalog.KindNamespace})
		if err != nil {
			t.Fatal(err)
		}
		sname, err := catalog.EncodeNameTarget(catalog.NameTarget{ID: streamID, Kind: catalog.KindStream})
		if err != nil {
			t.Fatal(err)
		}
		ageKey := streamkey.StreamShardAgeKey(streamID, ids.EpochMicrosOf(base), 1)
		entry, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime:     ids.StampOf(base),
			CatalogVersion: 1,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: keyspace.NameKey(catalog.NoNamespace, catalog.PublicName), Value: pubName},
				logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "s"), Value: sname},
				logentry.TablePut{Key: catalog.DescriptorKey(streamID), Value: sraw},
				logentry.TablePut{Key: ageKey, Value: nil},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(1, entry); err != nil {
			t.Fatal(err)
		}

		sc.shiftWall(24 * time.Hour)
		leader := &stubLeader{}
		var consumerCalls atomic.Int32
		sh := Shard{
			ID:           ids.ShardID("global"),
			IsGlobal:     true,
			Machine:      m,
			CommittedLSN: func() logentry.LSN { return 1 },
			Leading:      func() (shardcommit.Leader, error) { return leader, nil },
			LeaderTime:   func() (time.Time, error) { return sc.WallNow().Time(), nil },
			HasLeader:    func() bool { return true },
			WaitApplied:  func(context.Context) error { return nil },
		}
		r := New(Config{
			Clock:            sc,
			DeletableUpTo:    tr.DeletableUpTo,
			WaitFor:          tr.WaitFor,
			Executor:         ex,
			DataShards:       []Shard{sh},
			StopOnFailure:    func(err error) { t.Errorf("unexpected stop: %v", err) },
			DiskFull:         nil,
			WakeRoom:         func(outbox.Room) {},
			WakeUpkeep:       func() {},
			WakeEmit:         func(ids.ShardID) {},
			SyncSchedules:    func(context.Context) error { return nil },
			SyncControlState: func(context.Context, ids.ShardID) error { return nil },
			SyncDrops:        func(context.Context, ids.ShardID) error { return nil },
			Checkpoint:       func() error { return nil },
			RunConsumers: func(_ context.Context, _ Shard, _ *statemachine.View, _, deletable ids.EpochMicros, p *Pass) (bool, error) {
				consumerCalls.Add(1)
				if at := ids.EpochMicrosOf(base.Add(18 * time.Hour)); at > deletable {
					p.PendDelete(at)
				}
				return false, nil
			},
			RunSchedules: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error) {
				return false, nil
			},
		})
		r.Start()
		t.Cleanup(func() {
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		})
		ex.RunUntilQuiet()

		startCalls := consumerCalls.Load()
		for range 10 * 60 {
			if _, err := v.Advance(time.Second); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
		}
		if got := leader.commits; got != 0 {
			t.Fatalf("commits while D behind W = %d, want 0", got)
		}
		if got := consumerCalls.Load() - startCalls; got > 10 {
			t.Fatalf("consumerCalls in 10m = %d, want <= 10 (no 1s retry spin)", got)
		}
		// WakeIfDue must NOT wake while nextDelete > D (even though nextDelete <= W).
		r.WakeIfDue(sh.ID)
		if woke := r.transitions.woken(); woke {
			t.Fatal("transition pass woke while D < nextDelete")
		}
		// A concurrent wall-clock Date deadline still wakes on time while DeleteDate lags on D.
		st := r.byID[sh.ID]
		savedDate := st.nextTransition.Swap(sc.WallNow().Time().UnixMicro())
		r.WakeIfDue(sh.ID)
		if !r.transitions.woken() {
			t.Fatal("WakeIfDue did not wake for due wall-clock Date while DeleteDate lagged on D")
		}
		st.nextTransition.Store(savedDate)
		r.transitions.seen = r.transitions.wakes.Load()
		// A concurrent Mono deadline also wakes on time while DeleteDate lags on D.
		st.setNextMono(opt.Some(v.MonoNow()))
		r.WakeIfDue(sh.ID)
		if !r.transitions.woken() {
			t.Fatal("WakeIfDue did not wake for due Mono deadline while DeleteDate lagged on D")
		}
		st.setNextMono(opt.None[clock.Mono]())
		r.transitions.seen = r.transitions.wakes.Load()

		// Once D reaches base + 12h (after another 20 minutes -> 30m * 25 = 12h30m),
		// StreamExpire runs and commits.
		for range 20 {
			if _, err := v.Advance(time.Minute); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
		}
		if got := leader.commits; got == 0 {
			t.Fatal("expected StreamExpire commit once D passed max_age")
		}
	})
}

func TestSetNextTransitionDueDeleteSemantics(t *testing.T) {
	newRunner := func(t *testing.T, v *clock.Virtual, tr *uptime.Tracker) (*Runner, *shardState, *statemachine.Machine) {
		t.Helper()
		ex := background.New(background.Options{Clock: v, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, v, ex)
		st := &shardState{shard: Shard{
			ID:           ids.ShardID("global"),
			IsGlobal:     false,
			Machine:      m,
			CommittedLSN: nil,
			Leading:      nil,
			LeaderTime:   nil,
			HasLeader:    nil,
			WaitApplied:  nil,
		}}
		st.nextTransition.Store(noTransition)
		st.noted.Store(noTransition)
		st.nextDelete.Store(noTransition)
		st.notedDelete.Store(noTransition)
		r := &Runner{
			clock:         v,
			deletableUpTo: tr.DeletableUpTo,
			waitFor:       tr.WaitFor,
			shards:        []*shardState{st},
			byID:          map[ids.ShardID]*shardState{st.shard.ID: st},
		}
		r.transitions.started = v.MonoNow()
		return r, st, m
	}

	t.Run("readStreamTimes_due_backs_off_by_retryInterval", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			base := ids.EpochMicrosOf(v.WallNow().Time())
			tr, err := uptime.Open(nil, "", v, true)
			if err != nil {
				t.Fatal(err)
			}
			r, st, m := newRunner(t, v, tr)

			const streamID = ids.ObjectID(20)
			createdAt := base.Sub(ids.DurationMicrosOf(2 * time.Hour)).Time()
			ageKey := streamkey.StreamShardAgeKey(streamID, ids.EpochMicrosOf(createdAt), 1)
			entry, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: ids.StampOf(createdAt),
				Mutations:  []logentry.Mutation{logentry.TablePut{Key: ageKey, Value: nil}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, entry); err != nil {
				t.Fatal(err)
			}
			view, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = view.Close() }()

			defs := []eventObject{{id: streamID, maxAge: opt.Some(ids.DurationMicrosOf(time.Hour))}}
			if err := setNextTransition(st, view, defs, base, base, v.MonoNow(), noTransition, noTransition, opt.None[clock.Mono](), false); err != nil {
				t.Fatal(err)
			}
			if got := st.nextDelete.Load(); got != noTransition {
				t.Fatalf("st.nextDelete = %d, want noTransition (%d)", got, noTransition)
			}
			next := r.waitPass(r.nextPass())
			if next.More || next.After != retryInterval {
				t.Fatalf("waitPass = %+v, want (More: false, After: %s)", next, retryInterval)
			}
		})
	})

	t.Run("pendingDelete_due_preserved_without_retryMono", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			base := ids.EpochMicrosOf(v.WallNow().Time())
			tr, err := uptime.Open(nil, "", v, true)
			if err != nil {
				t.Fatal(err)
			}
			r, st, _ := newRunner(t, v, tr)

			// pendingDelete returned by a commit during the pass stays in
			// st.nextDelete without setting retryMono so the next pass runs
			// immediately without waiting retryInterval.
			pendingDelete := base.Sub(ids.DurationMicrosOf(time.Second))
			if err := setNextTransition(st, nil, nil, base, base, v.MonoNow(), noTransition, pendingDelete, opt.None[clock.Mono](), false); err != nil {
				t.Fatal(err)
			}
			if got := ids.EpochMicros(st.nextDelete.Load()); got != pendingDelete {
				t.Fatalf("st.nextDelete = %d, want pendingDelete (%d)", got, pendingDelete)
			}
			if mono := st.monoTransitionAt(); mono.IsSome() {
				t.Fatalf("st.monoTransitionAt = %v, want None (must not set retryMono)", mono)
			}
			next := r.waitPass(r.nextPass())
			if !next.More {
				t.Fatalf("waitPass = %+v, want More: true for pendingDelete <= deletable", next)
			}
		})
	})
}

type virtualShiftClock struct {
	base   *clock.Virtual
	mu     sync.Mutex
	offset time.Duration
}

func (c *virtualShiftClock) WallNow() clock.Wall {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return c.base.WallNow().Add(off)
}

func (c *virtualShiftClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func (c *virtualShiftClock) shiftWall(d time.Duration) {
	c.mu.Lock()
	c.offset += d
	c.mu.Unlock()
}
