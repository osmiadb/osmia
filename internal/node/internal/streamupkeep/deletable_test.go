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
		base := ids.EpochMicrosOf(sc.Now()).Time()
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
			LeaderTime:     base,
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
			LeaderTime:   func() (time.Time, error) { return sc.Now(), nil },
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
		// WakeIfDue must NOT wake while nextDelete > D.
		if woke := r.transitions.woken(); woke {
			t.Fatal("transition pass stayed woken while D < nextDelete")
		}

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

type virtualShiftClock struct {
	base   *clock.Virtual
	mu     sync.Mutex
	offset time.Duration
}

func (c *virtualShiftClock) Now() time.Time {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return c.base.Now().Add(off)
}

func (c *virtualShiftClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func (c *virtualShiftClock) shiftWall(d time.Duration) {
	c.mu.Lock()
	c.offset += d
	c.mu.Unlock()
}
