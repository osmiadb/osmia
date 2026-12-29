package adjudicator

import (
	"cmp"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/opt"
)

// countDecisions runs op once on a cold KV cache (preserving the loaded
// scheduler) and returns its answer and the number of decide attempts.
func countDecisions(e *consumerEnv, t *testing.T, op commitrequest.StreamOp) (Answer, int) {
	t.Helper()
	retries := 0
	e.a.afterRetry = func(context.Context) { retries++ }
	defer func() { e.a.afterRetry = nil }()
	ans := e.mustCommit(t, op)
	return ans, retries + 1
}

// deliverAll delivers n events of c in batches.
func deliverAll(e *consumerEnv, t *testing.T, c Consumer, n int) []commitrequest.Delivery {
	t.Helper()
	var out []commitrequest.Delivery
	for range 100 {
		out = append(out, e.deliver(t, c, n-len(out))...)
		if len(out) == n {
			return out
		}
	}
	t.Fatalf("delivered %d of %d events", len(out), n)
	return nil
}

// emitEvents emits n events to c (with distinct ordering keys when keyed is true).
func emitEvents(e *consumerEnv, t *testing.T, c Consumer, tenant string, n int, keyed bool) {
	t.Helper()
	for i := 0; i < n; i += 50 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(i+50, n); j++ {
			k := ""
			if keyed {
				k = fmt.Sprintf("k%d", j)
			}
			if c.IsQueue {
				ops = append(ops, e.queueEvent(c, tenant))
			} else {
				ops = append(ops, e.event(c.Stream, tenant, k))
			}
		}
		e.mustCommit(t, ops...)
	}
}

// insertTenantsMany inserts perTenant DLQ entries of payload size n into each
// of tenants distinct tenants, batched at 100 ops per commit.
func insertTenantsMany(e *consumerEnv, t *testing.T, c Consumer, prefix string, n, tenants, perTenant int, next *uint32) {
	t.Helper()
	var ops []commitrequest.StreamOp
	flush := func() {
		if len(ops) == 0 {
			return
		}
		e.mustCommit(t, ops...)
		ops = ops[:0]
	}
	for i := range tenants {
		tenant := fmt.Sprintf("%s%04d", prefix, i)
		for range perTenant {
			*next++
			ops = append(ops, insertDLQ(c, tenant, n, *next))
			if len(ops) == 100 {
				flush()
			}
		}
	}
	flush()
}

// TestConsumerExpireToDLQDecidesInConstantRounds checks that one
// ConsumerExpire moving or retrying N deliveries completes in a constant number
// of decide attempts independent of N on a cold KV cache.
func TestConsumerExpireToDLQDecidesInConstantRounds(t *testing.T) {
	const maxDecisions = 6
	for _, tc := range []struct {
		name         string
		maxDeliver   uint64
		keyed        bool
		queue        bool
		outOfStream  bool
		peer         bool
		tenantCap    bool
		shardCap     bool
		capFromZero  bool
		maxDecisions int
		sizes        []int
	}{
		{name: "dlq", maxDeliver: 1, sizes: []int{100, 250}},
		{name: "dlq+ordering-key", maxDeliver: 1, keyed: true, sizes: []int{50, 150}},
		{name: "retry", maxDeliver: 5, sizes: []int{100, 250}},
		{name: "retry+ordering-key", maxDeliver: 5, keyed: true, sizes: []int{50, 150}},
		{name: "queue-dlq", maxDeliver: 1, queue: true, sizes: []int{100, 250}},
		{name: "out-of-stream", maxDeliver: 1, outOfStream: true, sizes: []int{50, 150}},
		{name: "out-of-stream+ordering-key", maxDeliver: 1, keyed: true, outOfStream: true, sizes: []int{50, 150}},
		{name: "out-of-stream+peer-evict", maxDeliver: 1, outOfStream: true, peer: true, capFromZero: true, maxDecisions: 4, sizes: []int{50, 150}},
		{name: "dlq+tenant-cap", maxDeliver: 1, tenantCap: true, sizes: []int{100, 250}},
		{name: "dlq+shard-cap", maxDeliver: 1, shardCap: true, sizes: []int{100, 250}},
		{name: "dlq+tenant-cap-from-empty", maxDeliver: 1, capFromZero: true, sizes: []int{100, 250}},
	} {
		for _, n := range tc.sizes {
			t.Run(fmt.Sprintf("%s/n=%d", tc.name, n), func(t *testing.T) {
				c := testConsumer(10, 1)
				if tc.queue {
					c = testQueue(1, commitrequest.StreamLimits{})
				}
				c.MaxInflight = uint64(n)
				c.MaxInflightPerTenant = uint64(n)
				c.MaxDeliver = tc.maxDeliver
				c.AckWaitMicros = ids.DurationMicros((10 * time.Second).Microseconds())
				set := newTestSet().add(c)
				var peer Consumer
				if tc.peer {
					peer = testConsumer(11, 1)
					set = set.add(peer)
				}
				e := newConsumerEnv(set)
				if tc.peer {
					var pid uint32
					e.insertMany(t, peer, "other", 1, 1, &pid)
				}
				if tc.outOfStream {
					emitEvents(e, t, c, "a", n, tc.keyed)
					ds := deliverAll(e, t, c, n)
					e.settleAll(t, c, commitrequest.SettleTerm, ds...)
					for i := 0; i < len(ds); i += 100 {
						e.mustCommit(t, e.redriveOf(t, c, ds[i:min(i+100, len(ds))]...))
					}
					e.clk.add(time.Hour)
					e.mustCommit(t, commitrequest.StreamExpire{Stream: c.Stream, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
					if tc.capFromZero {
						c.DeadLetterMaxSizePerTenant = opt.Some(uint64(1))
						e.alter(t, c)
					}
					// Ensure the redriven events are in BandOutOfStream before delivery.
					deliverAll(e, t, c, n)
				} else {
					var next uint32
					if tc.tenantCap || tc.shardCap {
						if tc.shardCap {
							insertTenantsMany(e, t, c, "old-", 10, n, 1, &next)
							held := e.readConsumer(t, c).meta.ShardDLQBytes
							c.DeadLetterMaxSize = opt.Some(held)
						} else {
							e.insertMany(t, c, "a", 10, n, &next)
							held := e.readConsumer(t, c).meta.ShardDLQBytes
							c.DeadLetterMaxSizePerTenant = opt.Some(held)
						}
						e.alter(t, c)
					}
					if tc.capFromZero {
						c.DeadLetterMaxSizePerTenant = opt.Some(uint64(1))
						e.alter(t, c)
					}
					emitEvents(e, t, c, "a", n, tc.keyed)
					deliverAll(e, t, c, n)
				}
				e.clk.add(20 * time.Second)
				e.dropStreamCache()
				ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
				t.Logf("%s n=%d decisions=%d more=%v dlq=%d dropped=%d", tc.name, n, decisions, ans.More, e.readConsumer(t, c).meta.ShardDLQCount, e.readConsumer(t, c).meta.DLQDroppedCount)
				limit := cmp.Or(tc.maxDecisions, maxDecisions)
				if decisions > limit {
					t.Errorf("%s n=%d took %d decisions, want <= %d", tc.name, n, decisions, limit)
				}
				if tc.peer {
					if got := e.readConsumer(t, c).meta.DLQDroppedCount; got != uint64(n) {
						t.Errorf("dropped = %d, want %d", got, n)
					}
				}
				e.checkConsumer(t, c)
			})
		}
	}
}

// TestDLQEvictionsDecideInConstantRounds checks that DLQ evictions across
// enforceDLQAge, enforceDLQSize, enforceTenantDLQSize, convergeTenantDLQ, and
// deleteDLQ complete in a constant number of decide attempts independent of N
// on a cold KV cache.
func TestDLQEvictionsDecideInConstantRounds(t *testing.T) {
	const maxDecisions = 6
	for _, n := range []int{80, 250} {
		t.Run(fmt.Sprintf("age-single-tenant/n=%d", n), func(t *testing.T) {
			c := testConsumer(10, 1)
			c.DeadLetterMaxAge = opt.Some(ids.DurationMicros((5 * time.Second).Microseconds()))
			peer := testConsumer(11, 1)
			e := newConsumerEnv(newTestSet().add(c).add(peer))
			var id uint32
			e.insertMany(t, c, "a", 1, n, &id)
			e.clk.add(20 * time.Second)
			e.dropStreamCache()
			e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
			t.Logf("age-single-tenant n=%d decisions=%d more=%v dlq=%d", n, decisions, ans.More, e.readConsumer(t, c).meta.ShardDLQCount)
			if decisions > maxDecisions {
				t.Errorf("age-single-tenant n=%d took %d decisions, want <= %d", n, decisions, maxDecisions)
			}
			if got := e.readConsumer(t, c).meta.ShardDLQCount; got != 0 {
				t.Errorf("dlq count = %d, want 0", got)
			}
			e.checkConsumer(t, c)
		})

		t.Run(fmt.Sprintf("age-multi-tenant/n=%d", n), func(t *testing.T) {
			c := testConsumer(10, 1)
			c.DeadLetterMaxAge = opt.Some(ids.DurationMicros((5 * time.Second).Microseconds()))
			e := newConsumerEnv(newTestSet().add(c))
			var id uint32
			insertTenantsMany(e, t, c, "t", 1, n, 1, &id)
			e.clk.add(20 * time.Second)
			e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
			t.Logf("age-multi-tenant n=%d decisions=%d more=%v dlq=%d", n, decisions, ans.More, e.readConsumer(t, c).meta.ShardDLQCount)
			if decisions > maxDecisions {
				t.Errorf("age-multi-tenant n=%d took %d decisions, want <= %d", n, decisions, maxDecisions)
			}
			if got := e.readConsumer(t, c).meta.ShardDLQCount; got != 0 {
				t.Errorf("dlq count = %d, want 0", got)
			}
			e.checkConsumer(t, c)
		})

		t.Run(fmt.Sprintf("age-skewed-tenants/n=%d", n), func(t *testing.T) {
			c := testConsumer(10, 1)
			c.DeadLetterMaxAge = opt.Some(ids.DurationMicros((5 * time.Second).Microseconds()))
			e := newConsumerEnv(newTestSet().add(c))
			var id uint32
			e.insertMany(t, c, "a", 1, n-1, &id)
			e.clk.add(time.Second)
			e.insertMany(t, c, "b", 1, 1, &id)
			e.clk.add(20 * time.Second)
			e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
			t.Logf("age-skewed-tenants n=%d decisions=%d more=%v dlq=%d", n, decisions, ans.More, e.readConsumer(t, c).meta.ShardDLQCount)
			if decisions > maxDecisions {
				t.Errorf("age-skewed-tenants n=%d took %d decisions, want <= %d", n, decisions, maxDecisions)
			}
			if got := e.readConsumer(t, c).meta.ShardDLQCount; got != 0 {
				t.Errorf("dlq count = %d, want 0", got)
			}
			e.checkConsumer(t, c)
		})

		t.Run(fmt.Sprintf("size-single-tenant/n=%d", n), func(t *testing.T) {
			c := testConsumer(10, 1)
			e := newConsumerEnv(newTestSet().add(c))
			var id uint32
			e.insertMany(t, c, "a", 1, n, &id)
			c.DeadLetterMaxSize = opt.Some(smallSize)
			e.alter(t, c)
			e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
			t.Logf("size-single-tenant n=%d decisions=%d more=%v dlq=%d", n, decisions, ans.More, e.readConsumer(t, c).meta.ShardDLQCount)
			if decisions > maxDecisions {
				t.Errorf("size-single-tenant n=%d took %d decisions, want <= %d", n, decisions, maxDecisions)
			}
			if got := e.readConsumer(t, c).meta.ShardDLQCount; got != 1 {
				t.Errorf("dlq count = %d, want 1", got)
			}
			e.checkConsumer(t, c)
		})

		t.Run(fmt.Sprintf("size-multi-tenant/n=%d", n), func(t *testing.T) {
			c := testConsumer(10, 1)
			e := newConsumerEnv(newTestSet().add(c))
			var id uint32
			insertTenantsMany(e, t, c, "t", 1, n, 1, &id)
			c.DeadLetterMaxSize = opt.Some(smallSize)
			e.alter(t, c)
			e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
			t.Logf("size-multi-tenant n=%d decisions=%d more=%v dlq=%d", n, decisions, ans.More, e.readConsumer(t, c).meta.ShardDLQCount)
			if decisions > maxDecisions {
				t.Errorf("size-multi-tenant n=%d took %d decisions, want <= %d", n, decisions, maxDecisions)
			}
			if got := e.readConsumer(t, c).meta.ShardDLQCount; got != 1 {
				t.Errorf("dlq count = %d, want 1", got)
			}
			e.checkConsumer(t, c)
		})

		t.Run(fmt.Sprintf("tenant-cap-insert/n=%d", n), func(t *testing.T) {
			c := testConsumer(10, 1)
			e := newConsumerEnv(newTestSet().add(c))
			var id uint32
			e.insertMany(t, c, "a", 1, n, &id)
			c.DeadLetterMaxSizePerTenant = opt.Some(uint64(n) * smallSize)
			e.alter(t, c)
			big := insertDLQ(c, "a", int(uint64(n)*smallSize-smallSize/2), 1<<30)
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, big)
			t.Logf("tenant-cap-insert n=%d decisions=%d more=%v dlq=%d", n, decisions, ans.More, e.readConsumer(t, c).meta.ShardDLQCount)
			if decisions > maxDecisions {
				t.Errorf("tenant-cap-insert n=%d took %d decisions, want <= %d", n, decisions, maxDecisions)
			}
			if got := e.readConsumer(t, c).meta.ShardDLQCount; got != 1 {
				t.Errorf("dlq count = %d, want 1", got)
			}
			e.checkConsumer(t, c)
		})

		t.Run(fmt.Sprintf("tenant-cap-converge-single/n=%d", n), func(t *testing.T) {
			c := testConsumer(10, 1)
			e := newConsumerEnv(newTestSet().add(c))
			var id uint32
			e.insertMany(t, c, "a", 1, n, &id)
			e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
			c.DeadLetterMaxSizePerTenant = opt.Some(smallSize)
			e.alter(t, c)
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
			t.Logf("tenant-cap-converge-single n=%d decisions=%d more=%v dlq=%d", n, decisions, ans.More, e.readConsumer(t, c).meta.ShardDLQCount)
			if decisions > maxDecisions {
				t.Errorf("tenant-cap-converge-single n=%d took %d decisions, want <= %d", n, decisions, maxDecisions)
			}
			if got := e.readConsumer(t, c).meta.ShardDLQCount; got != 1 {
				t.Errorf("dlq count = %d, want 1", got)
			}
			e.checkConsumer(t, c)
		})

		t.Run(fmt.Sprintf("delete-dlq/n=%d", n), func(t *testing.T) {
			c := testConsumer(10, 1)
			c.MaxInflight = uint64(n)
			c.MaxInflightPerTenant = uint64(n)
			peer := testConsumer(11, 1)
			e := newConsumerEnv(newTestSet().add(c).add(peer))
			var pid uint32
			e.insertMany(t, peer, "other", 1, 1, &pid)
			emitEvents(e, t, c, "a", n, false)
			ds := deliverAll(e, t, c, n)
			e.settleAll(t, c, commitrequest.SettleTerm, ds...)
			del := e.deleteOf(t, c, ds...)
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, del)
			t.Logf("delete-dlq n=%d decisions=%d more=%v dlq=%d", n, decisions, ans.More, e.readConsumer(t, c).meta.ShardDLQCount)
			if decisions > maxDecisions {
				t.Errorf("delete-dlq n=%d took %d decisions, want <= %d", n, decisions, maxDecisions)
			}
			if got := e.readConsumer(t, c).meta.ShardDLQCount; got != 0 {
				t.Errorf("dlq count = %d, want 0", got)
			}
			e.checkConsumer(t, c)
		})
	}

	t.Run("tenant-cap-converge-multi/n=200", func(t *testing.T) {
		c := testConsumer(10, 1)
		e := newConsumerEnv(newTestSet().add(c))
		var id uint32
		insertTenantsMany(e, t, c, "t", 1, 200, 2, &id)
		e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
		c.DeadLetterMaxSizePerTenant = opt.Some(smallSize)
		e.alter(t, c)
		e.dropStreamCache()
		ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
		t.Logf("tenant-cap-converge-multi n=200 decisions=%d more=%v dlq=%d", decisions, ans.More, e.readConsumer(t, c).meta.ShardDLQCount)
		if decisions > maxDecisions {
			t.Errorf("tenant-cap-converge-multi n=200 took %d decisions, want <= %d", decisions, maxDecisions)
		}
		if got := e.readConsumer(t, c).meta.ShardDLQCount; got != 200 {
			t.Errorf("dlq count = %d, want 200", got)
		}
		e.checkConsumer(t, c)
	})

	t.Run("age-partial-survival", func(t *testing.T) {
		c := testConsumer(10, 1)
		c.DeadLetterMaxAge = opt.Some(ids.DurationMicros((5 * time.Second).Microseconds()))
		e := newConsumerEnv(newTestSet().add(c))
		var id uint32
		e.insertMany(t, c, "a", 1, 150, &id)
		e.clk.add(10 * time.Second)
		e.insertMany(t, c, "a", 1, 50, &id)
		e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
		e.dropStreamCache()
		_, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
		if decisions > maxDecisions {
			t.Errorf("age-partial-survival took %d decisions, want <= %d", decisions, maxDecisions)
		}
		st := e.checkConsumer(t, c)
		if st.meta.ShardDLQCount != 50 {
			t.Errorf("dlq count = %d, want 50", st.meta.ShardDLQCount)
		}
	})
}

// TestDLQMultiHeavyTenantsDecideInConstantRounds checks that eviction prefetch
// grows all short tenant windows together when many tenants hold more entries
// than the initial per-tenant slice (200 tenants x 8 entries > limit 1000).
func TestDLQMultiHeavyTenantsDecideInConstantRounds(t *testing.T) {
	const (
		maxDecisions = 8
		tenants      = 200
		perTenant    = 8
	)
	for _, tc := range []struct {
		name string
		cfg  func(*Consumer)
		want uint64
	}{
		{
			name: "age",
			cfg: func(c *Consumer) {
				c.DeadLetterMaxAge = opt.Some(ids.DurationMicros((5 * time.Second).Microseconds()))
			},
			want: tenants*perTenant - maxConsumerChanges,
		},
		{
			name: "size",
			cfg: func(c *Consumer) {
				c.DeadLetterMaxSize = opt.Some(smallSize)
			},
			want: tenants*perTenant - maxConsumerChanges,
		},
		{
			name: "converge",
			cfg: func(c *Consumer) {
				c.DeadLetterMaxSizePerTenant = opt.Some(smallSize)
			},
			want: tenants*perTenant - maxConsumerChanges,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testConsumer(10, 1)
			e := newConsumerEnv(newTestSet().add(c))
			var id uint32
			insertTenantsMany(e, t, c, "h", 1, tenants, perTenant, &id)
			if tc.name == "age" {
				tc.cfg(&c)
				e.alter(t, c)
				e.clk.add(20 * time.Second)
				e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
			} else {
				e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
				tc.cfg(&c)
				e.alter(t, c)
			}
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
			st := e.readConsumer(t, c)
			t.Logf("%s decisions=%d more=%v dlq=%d dropped=%d", tc.name, decisions, ans.More, st.meta.ShardDLQCount, st.meta.DLQDroppedCount)
			if decisions > maxDecisions {
				t.Errorf("%s took %d decisions, want <= %d", tc.name, decisions, maxDecisions)
			}
			if !ans.More || st.meta.ShardDLQCount != tc.want {
				t.Errorf("%s more=%v dlq=%d, want more=true dlq=%d", tc.name, ans.More, st.meta.ShardDLQCount, tc.want)
			}
			e.checkConsumer(t, c)
		})
	}
}

// TestQueueMultiTenantDLQDecidesInConstantRounds checks that moving expired
// deliveries to a Queue DLQ across many tenants (with surviving events and
// scheduled events) gathers Queue stream-layer keys in constant rounds.
func TestQueueMultiTenantDLQDecidesInConstantRounds(t *testing.T) {
	const (
		maxDecisions = 6
		tenants      = 150
	)
	for _, scheduled := range []bool{false, true} {
		name := "visible-survivor"
		if scheduled {
			name = "scheduled-survivor"
		}
		t.Run(name, func(t *testing.T) {
			c := testQueue(1, commitrequest.StreamLimits{})
			c.MaxInflight = tenants
			c.MaxInflightPerTenant = 2
			c.MaxDeliver = 1
			c.AckWaitMicros = ids.DurationMicros((10 * time.Second).Microseconds())
			e := newConsumerEnv(newTestSet().add(c))
			for i := 0; i < tenants; i += 50 {
				var ops []commitrequest.StreamOp
				for j := i; j < min(i+50, tenants); j++ {
					ops = append(ops, e.queueEvent(c, fmt.Sprintf("q%04d", j)))
				}
				e.mustCommit(t, ops...)
			}
			deliverAll(e, t, c, tenants)
			for i := 0; i < tenants; i += 50 {
				var ops []commitrequest.StreamOp
				for j := i; j < min(i+50, tenants); j++ {
					ev := e.queueEvent(c, fmt.Sprintf("q%04d", j))
					if scheduled {
						ev.Schedule = commitrequest.Schedule{
							Kind:         commitrequest.ScheduleAfter,
							AfterMicros:  ids.DurationMicros(time.Hour.Microseconds()),
							LatestMicros: latestMicros,
						}
					}
					ops = append(ops, ev)
				}
				e.mustCommit(t, ops...)
			}
			e.clk.add(20 * time.Second)
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
			st := e.readConsumer(t, c)
			t.Logf("%s decisions=%d more=%v dlq=%d", name, decisions, ans.More, st.meta.ShardDLQCount)
			if decisions > maxDecisions {
				t.Errorf("%s took %d decisions, want <= %d", name, decisions, maxDecisions)
			}
			if st.meta.ShardDLQCount != tenants {
				t.Errorf("dlq count = %d, want %d", st.meta.ShardDLQCount, tenants)
			}
			e.checkConsumer(t, c)
		})
	}
	t.Run("schedule-tick", func(t *testing.T) {
		s := testSchedule(t, 20, "* * * * *", 1<<20)
		s.MaxDeliver = 1
		s.AckWaitMicros = ids.DurationMicros((10 * time.Second).Microseconds())
		e, _ := scheduleEnv(t, s)
		e.clk.add(time.Minute)
		e.mustCommit(t, commitrequest.ScheduleFire{Schedule: s.ID})
		deliverAll(e, t, s, 1)
		e.clk.add(20 * time.Second)
		e.dropStreamCache()
		ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: s.Stream, Consumer: s.ID})
		st := e.readConsumer(t, s)
		t.Logf("schedule-tick decisions=%d more=%v dlq=%d", decisions, ans.More, st.meta.ShardDLQCount)
		if decisions > 3 {
			t.Errorf("schedule-tick took %d decisions, want <= 3", decisions)
		}
		if st.meta.ShardDLQCount != 1 {
			t.Errorf("dlq count = %d, want 1", st.meta.ShardDLQCount)
		}
		e.checkConsumer(t, s)
	})
}

// TestOutOfStreamMultiTenantDLQEvictDecidesInConstantRounds checks that
// moving and immediately evicting multiple out-of-stream deliveries per tenant
// across many tenants completes in constant rounds.
func TestOutOfStreamMultiTenantDLQEvictDecidesInConstantRounds(t *testing.T) {
	const (
		maxDecisions = 6
		tenants      = 150
		perTenant    = 2
		total        = tenants * perTenant
	)
	c := testConsumer(10, 1)
	c.MaxInflight = total
	c.MaxInflightPerTenant = perTenant
	c.MaxDeliver = 1
	c.AckWaitMicros = ids.DurationMicros((10 * time.Second).Microseconds())
	e := newConsumerEnv(newTestSet().add(c))
	for i := 0; i < tenants; i += 25 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(i+25, tenants); j++ {
			tenant := fmt.Sprintf("o%04d", j)
			for range perTenant {
				ops = append(ops, e.event(c.Stream, tenant, ""))
			}
		}
		e.mustCommit(t, ops...)
	}
	ds := deliverAll(e, t, c, total)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	byTenant := map[keyspace.Tenant][]commitrequest.Delivery{}
	for _, d := range ds {
		byTenant[d.Tenant] = append(byTenant[d.Tenant], d)
	}
	var redrives []commitrequest.StreamOp
	for i := range tenants {
		tenant := keyspace.ForTenant(testTenantType, fmt.Sprintf("o%04d", i))
		redrives = append(redrives, e.redriveOf(t, c, byTenant[tenant]...))
		if len(redrives) == 50 {
			e.mustCommit(t, redrives...)
			redrives = redrives[:0]
		}
	}
	if len(redrives) > 0 {
		e.mustCommit(t, redrives...)
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: c.Stream, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
	c.DeadLetterMaxSizePerTenant = opt.Some(uint64(1))
	e.alter(t, c)
	deliverAll(e, t, c, total)
	e.clk.add(20 * time.Second)
	e.dropStreamCache()
	ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
	st := e.readConsumer(t, c)
	t.Logf("out-of-stream-multi-tenant decisions=%d more=%v dlq=%d dropped=%d", decisions, ans.More, st.meta.ShardDLQCount, st.meta.DLQDroppedCount)
	if decisions > maxDecisions {
		t.Errorf("out-of-stream-multi-tenant took %d decisions, want <= %d", decisions, maxDecisions)
	}
	if st.meta.DLQDroppedCount != total || st.meta.ShardDLQCount != 0 {
		t.Errorf("dropped=%d dlq=%d, want dropped=%d dlq=0", st.meta.DLQDroppedCount, st.meta.ShardDLQCount, total)
	}
	e.checkConsumer(t, c)
}

// TestDLQBatchEvictionOverLimitDecidesInConstantRounds checks that expiring a
// batch of large deliveries whose combined eviction demand exceeds
// maxConsumerChanges (1,200 old entries evicted by 150 deliveries) completes
// in constant rounds.
func TestDLQBatchEvictionOverLimitDecidesInConstantRounds(t *testing.T) {
	const (
		maxDecisions = 8
		oldEntries   = maxConsumerChanges + 200
		moves        = 150
	)
	payloadSize := int(8 * smallSize)
	for _, tc := range []struct {
		name     string
		shardCap bool
	}{
		{name: "shard-cap", shardCap: true},
		{name: "tenant-cap", shardCap: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testConsumer(10, 1)
			c.MaxInflight = moves
			c.MaxInflightPerTenant = moves
			c.MaxDeliver = 1
			c.AckWaitMicros = ids.DurationMicros((10 * time.Second).Microseconds())
			e := newConsumerEnv(newTestSet().add(c))
			var next uint32
			if tc.shardCap {
				insertTenantsMany(e, t, c, "s", 1, oldEntries, 1, &next)
				c.DeadLetterMaxSize = opt.Some(e.readConsumer(t, c).meta.ShardDLQBytes)
			} else {
				e.insertMany(t, c, "a", 1, oldEntries, &next)
				c.DeadLetterMaxSizePerTenant = opt.Some(e.readConsumer(t, c).meta.ShardDLQBytes)
			}
			e.alter(t, c)
			for i := 0; i < moves; i += 50 {
				var ops []commitrequest.StreamOp
				for range min(50, moves-i) {
					ops = append(ops, e.emit(c.Stream, "a", payloadSize, commitrequest.StreamLimits{}))
				}
				e.mustCommit(t, ops...)
			}
			deliverAll(e, t, c, moves)
			e.clk.add(20 * time.Second)
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
			st := e.readConsumer(t, c)
			t.Logf("%s decisions=%d more=%v dlq=%d dropped=%d", tc.name, decisions, ans.More, st.meta.ShardDLQCount, st.meta.DLQDroppedCount)
			if decisions > maxDecisions {
				t.Errorf("%s took %d decisions, want <= %d", tc.name, decisions, maxDecisions)
			}
			if st.meta.DLQDroppedCount != oldEntries || st.meta.ShardDLQCount != moves {
				t.Errorf("%s dropped=%d dlq=%d, want dropped=%d dlq=%d", tc.name, st.meta.DLQDroppedCount, st.meta.ShardDLQCount, oldEntries, moves)
			}
			e.checkConsumer(t, c)
		})
	}
}

// TestDLQRedriveDecidesInConstantRounds checks that redriving N DLQ entries in
// one request completes in constant rounds for both in-stream and out-of-stream
// events.
func TestDLQRedriveDecidesInConstantRounds(t *testing.T) {
	const (
		maxDecisions = 6
		n            = 200
	)
	for _, outOfStream := range []bool{false, true} {
		name := "in-stream"
		if outOfStream {
			name = "out-of-stream"
		}
		t.Run(name, func(t *testing.T) {
			c := testConsumer(10, 1)
			c.MaxInflight = n
			c.MaxInflightPerTenant = n
			e := newConsumerEnv(newTestSet().add(c))
			emitEvents(e, t, c, "a", n, false)
			ds := deliverAll(e, t, c, n)
			e.settleAll(t, c, commitrequest.SettleTerm, ds...)
			if outOfStream {
				e.clk.add(time.Hour)
				e.mustCommit(t, commitrequest.StreamExpire{Stream: c.Stream, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
			}
			op := e.redriveOf(t, c, ds...)
			e.dropStreamCache()
			_, decisions := countDecisions(e, t, op)
			st := e.readConsumer(t, c)
			t.Logf("%s n=%d decisions=%d dlq=%d redriven=%d", name, n, decisions, st.meta.ShardDLQCount, st.meta.RedrivenCount)
			if decisions > maxDecisions {
				t.Errorf("%s n=%d took %d decisions, want <= %d", name, n, decisions, maxDecisions)
			}
			if st.meta.ShardDLQCount != 0 || st.meta.RedrivenCount != n {
				t.Errorf("%s dlq=%d redriven=%d, want dlq=0 redriven=%d", name, st.meta.ShardDLQCount, st.meta.RedrivenCount, n)
			}
			e.checkConsumer(t, c)
		})
	}
}

// TestDLQRedrivenExpireAtShardCapDecidesInConstantRounds checks that expiring
// redriven deliveries (in-stream or out-of-stream) of a non-Queue Consumer at
// dead_letter_max_bytes does not trigger eviction prefetches or drop entries.
func TestDLQRedrivenExpireAtShardCapDecidesInConstantRounds(t *testing.T) {
	const (
		maxDecisions = 4
		oldEntries   = maxConsumerChanges + 200
		moves        = 50
	)
	payloadSize := int(30 * smallSize)
	for _, outOfStream := range []bool{false, true} {
		name := "in-stream-redriven"
		if outOfStream {
			name = "out-of-stream"
		}
		t.Run(name, func(t *testing.T) {
			c := testConsumer(10, 1)
			c.MaxInflight = moves
			c.MaxInflightPerTenant = moves
			c.MaxDeliver = 1
			c.AckWaitMicros = ids.DurationMicros((10 * time.Second).Microseconds())
			e := newConsumerEnv(newTestSet().add(c))
			var next uint32
			insertTenantsMany(e, t, c, "s", 1, oldEntries, 1, &next)
			var ops []commitrequest.StreamOp
			for range moves {
				ops = append(ops, e.emit(c.Stream, "a", payloadSize, commitrequest.StreamLimits{}))
			}
			e.mustCommit(t, ops...)
			ds := deliverAll(e, t, c, moves)
			e.settleAll(t, c, commitrequest.SettleTerm, ds...)
			e.mustCommit(t, e.redriveOf(t, c, ds...))
			if outOfStream {
				e.clk.add(time.Hour)
				e.mustCommit(t, commitrequest.StreamExpire{Stream: c.Stream, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
			}
			deliverAll(e, t, c, moves)
			meta := e.readConsumer(t, c).meta
			if outOfStream {
				if meta.ShardOutOfStreamBytes == 0 {
					t.Fatalf("ShardOutOfStreamBytes = 0, want > 0")
				}
			} else if meta.ShardInStreamRedrivenBytes == 0 {
				t.Fatalf("ShardInStreamRedrivenBytes = 0, want > 0")
			}
			c.DeadLetterMaxSize = opt.Some(meta.HeldBytes())
			e.alter(t, c)
			e.clk.add(20 * time.Second)
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
			st := e.readConsumer(t, c)
			t.Logf("%s decisions=%d more=%v dlq=%d dropped=%d", name, decisions, ans.More, st.meta.ShardDLQCount, st.meta.DLQDroppedCount)
			if decisions > maxDecisions {
				t.Errorf("%s took %d decisions, want <= %d", name, decisions, maxDecisions)
			}
			if st.meta.DLQDroppedCount != 0 || st.meta.ShardDLQCount != oldEntries+moves {
				t.Errorf("%s dropped=%d dlq=%d, want dropped=0 dlq=%d", name, st.meta.DLQDroppedCount, st.meta.ShardDLQCount, oldEntries+moves)
			}
			e.checkConsumer(t, c)
		})
	}
}

// TestPrefetchHoldsCorruptDLQKeyReturnsFault checks that prefetchHolds surfaces
// a corrupt DLQ key as a fault instead of skipping it silently.
func TestPrefetchHoldsCorruptDLQKeyReturnsFault(t *testing.T) {
	c := &runConsumer{id: 10}
	rt := &runCTenant{tenant: keyspace.ForTenant(testTenantType, "a")}
	rt.stats.DLQCount = 1
	rt.stats.OldestDLQAt = 1
	badKey := []byte{0x01}
	_, _, _, _, wantErr := consumerkey.DecodeConsumerDLQKey(badKey)
	if wantErr == nil {
		t.Fatal("DecodeConsumerDLQKey accepted corrupt key")
	}
	val := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{Reason: consumerkey.DeadLetterTerm})
	var core consumerDecider
	core.set = newTestSet()
	d := &consumerDLQ{core: &core, holds: nil, comp: nil}
	_, ab, ok := d.prefetchHolds(c, rt, []commitrequest.KeyValue{{Key: badKey, Value: val}}, true).Unwrap()
	if ok || !ab.IsFault() || ab.Err() == nil || ab.Err().Error() != wantErr.Error() {
		t.Fatalf("prefetchHolds on corrupt DLQ key = (ok=%v, fault=%v, err=%v), want fault %q", ok, ab.IsFault(), ab.Err(), wantErr)
	}
}
