package adjudicator

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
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

// TestConsumerExpireToDLQDecidesInConstantRounds checks that one
// ConsumerExpire moving or retrying N deliveries completes in a constant number
// of decide attempts independent of N on a cold KV cache.
func TestConsumerExpireToDLQDecidesInConstantRounds(t *testing.T) {
	const maxDecisions = 6
	for _, tc := range []struct {
		name        string
		maxDeliver  uint64
		keyed       bool
		queue       bool
		outOfStream bool
		tenantCap   bool
		shardCap    bool
		capFromZero bool
	}{
		{name: "dlq", maxDeliver: 1},
		{name: "dlq+ordering-key", maxDeliver: 1, keyed: true},
		{name: "retry", maxDeliver: 5},
		{name: "retry+ordering-key", maxDeliver: 5, keyed: true},
		{name: "queue-dlq", maxDeliver: 1, queue: true},
		{name: "out-of-stream", maxDeliver: 1, outOfStream: true},
		{name: "out-of-stream+ordering-key", maxDeliver: 1, keyed: true, outOfStream: true},
		{name: "dlq+tenant-cap", maxDeliver: 1, tenantCap: true},
		{name: "dlq+shard-cap", maxDeliver: 1, shardCap: true},
		{name: "dlq+tenant-cap-from-empty", maxDeliver: 1, capFromZero: true},
	} {
		for _, n := range []int{250, 1000} {
			t.Run(fmt.Sprintf("%s/n=%d", tc.name, n), func(t *testing.T) {
				c := testConsumer(10, 1)
				if tc.queue {
					c = testQueue(1, commitrequest.StreamLimits{})
				}
				c.MaxInflight = uint64(n)
				c.MaxInflightPerTenant = uint64(n)
				c.MaxDeliver = tc.maxDeliver
				c.AckWaitMicros = ids.DurationMicros((10 * time.Second).Microseconds())
				e := newConsumerEnv(newTestSet().add(c))
				if tc.outOfStream {
					emitEvents(e, t, c, "a", n, tc.keyed)
					ds := deliverAll(e, t, c, n)
					e.settleAll(t, c, commitrequest.SettleTerm, ds...)
					for i := 0; i < len(ds); i += 100 {
						e.mustCommit(t, e.redriveOf(t, c, ds[i:min(i+100, len(ds))]...))
					}
					e.clk.add(time.Hour)
					e.mustCommit(t, commitrequest.StreamExpire{Stream: c.Stream, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
					// Ensure the redriven events are in BandOutOfStream before delivery.
					deliverAll(e, t, c, n)
				} else {
					var next uint32
					if tc.tenantCap || tc.shardCap {
						if tc.shardCap {
							for i := range n {
								e.insertMany(t, c, fmt.Sprintf("old-%04d", i), 10, 1, &next)
							}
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
				if decisions > maxDecisions {
					t.Errorf("%s n=%d took %d decisions, want <= %d", tc.name, n, decisions, maxDecisions)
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
	for _, n := range []int{100, 400} {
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
			for i := range n {
				e.insertMany(t, c, fmt.Sprintf("t%04d", i), 1, 1, &id)
			}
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
			for i := range n {
				e.insertMany(t, c, fmt.Sprintf("t%04d", i), 1, 1, &id)
			}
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
		for i := range 200 {
			e.insertMany(t, c, fmt.Sprintf("t%04d", i), 1, 2, &id)
		}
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

	// Sanity check dead_letter_max_age still records exact dropped/held state
	// when a consumer has an expired batch and a surviving batch.
	t.Run("age-partial-survival", func(t *testing.T) {
		c := testConsumer(10, 1)
		c.DeadLetterMaxAge = opt.Some(ids.DurationMicros((5 * time.Second).Microseconds()))
		e := newConsumerEnv(newTestSet().add(c))
		var id uint32
		e.insertMany(t, c, "a", 1, 200, &id)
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
