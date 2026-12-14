package metrics

import (
	"fmt"
	"time"
)

// Consumer is the numbers of the metrics osmia_consumer_* of one Consumer,
// summed over the shards that the node leads.
type Consumer struct {
	SchemaName, ConsumerName string
	// Workers is the number of the Consume streams connected to the
	// Consumer.
	Workers uint64
	// LagEvents is the number of the events that wait for a delivery, and
	// OldestPendingAge how long the oldest of them has waited, when
	// HasOldestPending is true.
	LagEvents        uint64
	HasOldestPending bool
	OldestPendingAge time.Duration
	// Inflight is the number of the events in process on each shard.
	Inflight []ShardCount
	// BlockedOrderingKeys is the number of the ordering keys that wait for
	// a settlement.
	BlockedOrderingKeys uint64
	// DeadLetterEvents is the number of the events in the DLQ, and
	// DeadLetterSizeBytes their size.
	DeadLetterEvents, DeadLetterSizeBytes uint64
	// The counters below count since the node began to lead: Delivered the
	// deliveries, Acked, Naked, and Termed the settlements of each action,
	// Expired the deliveries whose ack_wait passed, and
	// DeadLetteredMaxDeliver and DeadLetteredTerm the events that moved to
	// the DLQ for each reason.
	Delivered, Acked, Naked, Termed, Expired uint64
	DeadLetteredMaxDeliver, DeadLetteredTerm uint64
	// DroppedUnconsumed and DeadLetterDropped are the totals of the events
	// that the limits of the Stream and of the DLQ removed, and Redriven the
	// total of the events that REDRIVE moved back from the DLQ, which the
	// state of the Consumer keeps.
	DroppedUnconsumed, DeadLetterDropped, Redriven uint64
}

// ShardCount is a number of one shard.
type ShardCount struct {
	ShardID string
	N       uint64
}

// The values of the labels action and dead_letter_reason of the metrics of
// the Consumers.
const (
	actionAck        = "ACK"
	actionNak        = "NAK"
	actionTerm       = "TERM"
	reasonMaxDeliver = "MAX_DELIVER"
	reasonTerm       = "TERM"
)

// ObserveConsumers makes the metrics osmia_consumer_* return the numbers
// that read returns, at each scrape: one series for each Consumer, and for
// osmia_consumer_inflight_events one for each Consumer and shard. A
// Consumer with no event that waits for a delivery has no series of
// osmia_consumer_oldest_pending_age_seconds. No Consumer is paused. Before
// the server sets it, the metrics have no series. When read fails, /metrics
// answers 500.
func (r *Registry) ObserveConsumers(read func() ([]Consumer, error)) { r.consumers.Store(&read) }

// ObserveConsumeStreams makes osmia_consume_streams_active return the
// number that open returns, at each scrape. Before the server sets it, the
// gauge is 0.
func (r *Registry) ObserveConsumeStreams(open func() int) { r.consumeStreams.Store(&open) }

// eachConsumer calls fn with the numbers of each Consumer.
func (r *Registry) eachConsumer(fn func(c Consumer)) error {
	read := r.consumers.Load()
	if read == nil {
		return nil
	}
	consumers, err := (*read)()
	if err != nil {
		return err
	}
	for _, c := range consumers {
		fn(c)
	}
	return nil
}

func (r *Registry) registerConsumers() error {
	err := r.reg.RegisterOsmiaConsumeStreamsActiveFunc(func() (float64, error) {
		if f := r.consumeStreams.Load(); f != nil {
			return float64((*f)()), nil
		}
		return 0, nil
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_consume_streams_active", err)
	}
	plain := []struct {
		name     string
		register func(f func(add func(schemaName, consumerName string, n float64)) error) error
		value    func(c Consumer) (float64, bool)
	}{
		{"osmia_consumer_workers", r.reg.RegisterOsmiaConsumerWorkersFunc, func(c Consumer) (float64, bool) { return float64(c.Workers), true }},
		{"osmia_consumer_lag_events", r.reg.RegisterOsmiaConsumerLagEventsFunc, func(c Consumer) (float64, bool) { return float64(c.LagEvents), true }},
		{"osmia_consumer_oldest_pending_age_seconds", r.reg.RegisterOsmiaConsumerOldestPendingAgeSecondsFunc, func(c Consumer) (float64, bool) {
			return c.OldestPendingAge.Seconds(), c.HasOldestPending
		}},
		{"osmia_consumer_blocked_ordering_keys", r.reg.RegisterOsmiaConsumerBlockedOrderingKeysFunc, func(c Consumer) (float64, bool) { return float64(c.BlockedOrderingKeys), true }},
		{"osmia_consumer_dead_letter_events", r.reg.RegisterOsmiaConsumerDeadLetterEventsFunc, func(c Consumer) (float64, bool) { return float64(c.DeadLetterEvents), true }},
		{"osmia_consumer_dead_letter_size_bytes", r.reg.RegisterOsmiaConsumerDeadLetterSizeBytesFunc, func(c Consumer) (float64, bool) { return float64(c.DeadLetterSizeBytes), true }},
		{"osmia_consumer_paused", r.reg.RegisterOsmiaConsumerPausedFunc, func(Consumer) (float64, bool) { return 0, true }},
		{"osmia_consumer_delivered_events_total", r.reg.RegisterOsmiaConsumerDeliveredEventsTotalFunc, func(c Consumer) (float64, bool) { return float64(c.Delivered), true }},
		{"osmia_consumer_expired_deliveries_total", r.reg.RegisterOsmiaConsumerExpiredDeliveriesTotalFunc, func(c Consumer) (float64, bool) { return float64(c.Expired), true }},
		{"osmia_consumer_dropped_unconsumed_events_total", r.reg.RegisterOsmiaConsumerDroppedUnconsumedEventsTotalFunc, func(c Consumer) (float64, bool) {
			return float64(c.DroppedUnconsumed), true
		}},
		{"osmia_consumer_dead_letter_dropped_events_total", r.reg.RegisterOsmiaConsumerDeadLetterDroppedEventsTotalFunc, func(c Consumer) (float64, bool) {
			return float64(c.DeadLetterDropped), true
		}},
		{"osmia_consumer_redriven_events_total", r.reg.RegisterOsmiaConsumerRedrivenEventsTotalFunc, func(c Consumer) (float64, bool) { return float64(c.Redriven), true }},
	}
	for _, g := range plain {
		value := g.value
		err := g.register(func(add func(schemaName, consumerName string, n float64)) error {
			return r.eachConsumer(func(c Consumer) {
				if n, ok := value(c); ok {
					add(c.SchemaName, c.ConsumerName, n)
				}
			})
		})
		if err != nil {
			return fmt.Errorf("register %s: %w", g.name, err)
		}
	}
	err = r.reg.RegisterOsmiaConsumerInflightEventsFunc(func(add func(schemaName, consumerName, shardID string, n float64)) error {
		return r.eachConsumer(func(c Consumer) {
			for _, s := range c.Inflight {
				add(c.SchemaName, c.ConsumerName, s.ShardID, float64(s.N))
			}
		})
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_consumer_inflight_events", err)
	}
	err = r.reg.RegisterOsmiaConsumerSettledEventsTotalFunc(func(add func(schemaName, consumerName, action string, n float64)) error {
		return r.eachConsumer(func(c Consumer) {
			add(c.SchemaName, c.ConsumerName, actionAck, float64(c.Acked))
			add(c.SchemaName, c.ConsumerName, actionNak, float64(c.Naked))
			add(c.SchemaName, c.ConsumerName, actionTerm, float64(c.Termed))
		})
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_consumer_settled_events_total", err)
	}
	err = r.reg.RegisterOsmiaConsumerDeadLetteredEventsTotalFunc(func(add func(schemaName, consumerName, reason string, n float64)) error {
		return r.eachConsumer(func(c Consumer) {
			add(c.SchemaName, c.ConsumerName, reasonMaxDeliver, float64(c.DeadLetteredMaxDeliver))
			add(c.SchemaName, c.ConsumerName, reasonTerm, float64(c.DeadLetteredTerm))
		})
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_consumer_dead_lettered_events_total", err)
	}
	return nil
}
