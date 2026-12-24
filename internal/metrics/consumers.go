package metrics

import (
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// Delivery is the numbers of the metrics osmia_delivery_* and of the
// counters of the deliveries of one Consumer, Queue, or Schedule, summed
// over the shards that the node leads.
type Delivery struct {
	// ObjectType is ObjectConsumer, ObjectQueue, or ObjectSchedule.
	ObjectType, SchemaName, ObjectName string
	// Paused is true while PAUSE holds the deliveries of the Consumer or
	// the Queue. PAUSE SCHEDULE holds no delivery, so a Schedule has no
	// series of osmia_delivery_paused.
	Paused bool
	// Workers is the number of the Consume streams connected to it.
	Workers uint64
	// PendingEvents is the number of the events that wait for a delivery,
	// and OldestPendingAge how long the oldest of them has waited, when set.
	PendingEvents    uint64
	OldestPendingAge opt.Val[time.Duration]
	// Inflight is the number of the events in process on each shard, in
	// each of their states.
	Inflight []ShardInflight
	// BlockedOrderingKeys is the number of the ordering keys that wait for
	// a settlement.
	BlockedOrderingKeys uint64
	// DeadLetterEvents is the number of the events in the DLQ, and
	// DeadLetterSizeBytes their size.
	DeadLetterEvents, DeadLetterSizeBytes uint64
	// The counters below count since the node began to lead: Delivered the
	// deliveries, Acked, Naked, Deferred, and Termed the settlements of each
	// action, Expired the deliveries whose ack_wait passed, and
	// DeadLetteredMaxDeliver, DeadLetteredMaxDefer, and DeadLetteredTerm
	// the events that moved to the DLQ for each reason.
	Delivered, Acked, Naked, Deferred, Termed, Expired             uint64
	DeadLetteredMaxDeliver, DeadLetteredMaxDefer, DeadLetteredTerm uint64
	// DroppedUnconsumed is the total of the events that the limits of the
	// Stream of a Consumer removed before it consumed them. A Queue has no
	// series of it. DeadLetterDropped is the total of the events that the
	// limits of the DLQ removed, and Redriven the total of the events that
	// REDRIVE moved back from the DLQ. The state of the Consumer or the
	// Queue keeps these totals.
	DroppedUnconsumed, DeadLetterDropped, Redriven uint64
}

// ShardInflight is the number of the events in process on one shard, in
// each of their states (delivering, waiting for a redelivery, and deferred),
// plus the count and 0x02 byte size of kept completed_event records on that
// shard.
type ShardInflight struct {
	ShardID                            ids.ShardID
	Delivering, RetryWaiting, Deferred uint64
	CompletedEvents                    uint64
	CompletedSizeBytes                 uint64
}

// The values of the labels state, action, and dead_letter_reason of the
// metrics of the deliveries.
const (
	stateInflight     = "INFLIGHT"
	stateRetryWaiting = "RETRY_WAITING"
	stateDeferred     = "DEFERRED"
	actionAck         = "ACK"
	actionNak         = "NAK"
	actionDefer       = "DEFER"
	actionTerm        = "TERM"
	reasonMaxDeliver  = "MAX_DELIVER"
	reasonMaxDefer    = "MAX_DEFER"
	reasonTerm        = "TERM"
)

// ObserveDeliveries makes the metrics osmia_delivery_*, the counters of the
// deliveries, and osmia_consumer_dropped_unconsumed_events_total return the
// numbers that read returns, at each scrape: one series for each Consumer
// and each Queue, and for osmia_delivery_inflight_events one for each of
// them, shard, and state, whose sum over the states is the number of the
// events in process on the shard. One with no event that waits for a
// delivery has no series of osmia_delivery_oldest_pending_age_seconds, and
// a Queue has no series of osmia_consumer_dropped_unconsumed_events_total.
// osmia_delivery_paused is 1 for one that is paused, and 0 for another,
// and a Schedule has no series of it.
// Before the server sets it, the metrics have no series.
// When read fails, /metrics answers 500.
func (r *Registry) ObserveDeliveries(read func() ([]Delivery, error)) { r.deliveries.Store(&read) }

// ObserveConsumeStreams makes osmia_consume_streams_active return the
// number that open returns, at each scrape. Before the server sets it, the
// gauge is 0.
func (r *Registry) ObserveConsumeStreams(open func() int) { r.consumeStreams.Store(&open) }

// eachDelivery calls fn with the numbers of each Consumer and each Queue.
func (r *Registry) eachDelivery(fn func(d Delivery)) error {
	read := r.deliveries.Load()
	if read == nil {
		return nil
	}
	deliveries, err := (*read)()
	if err != nil {
		return err
	}
	for _, d := range deliveries {
		fn(d)
	}
	return nil
}

func (r *Registry) registerDeliveries() error {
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
		register func(f func(add func(objectType, schemaName, objectName string, n float64)) error) error
		value    func(d Delivery) (float64, bool)
	}{
		{"osmia_delivery_workers", r.reg.RegisterOsmiaDeliveryWorkersFunc, func(d Delivery) (float64, bool) { return float64(d.Workers), true }},
		{"osmia_delivery_pending_events", r.reg.RegisterOsmiaDeliveryPendingEventsFunc, func(d Delivery) (float64, bool) { return float64(d.PendingEvents), true }},
		{"osmia_delivery_oldest_pending_age_seconds", r.reg.RegisterOsmiaDeliveryOldestPendingAgeSecondsFunc, func(d Delivery) (float64, bool) {
			age, ok := d.OldestPendingAge.Get()
			return age.Seconds(), ok
		}},
		{"osmia_delivery_blocked_ordering_keys", r.reg.RegisterOsmiaDeliveryBlockedOrderingKeysFunc, func(d Delivery) (float64, bool) { return float64(d.BlockedOrderingKeys), true }},
		{"osmia_delivery_paused", r.reg.RegisterOsmiaDeliveryPausedFunc, func(d Delivery) (float64, bool) {
			if d.Paused {
				return 1, true
			}
			return 0, d.ObjectType != ObjectSchedule
		}},
		{"osmia_delivered_events_total", r.reg.RegisterOsmiaDeliveredEventsTotalFunc, func(d Delivery) (float64, bool) { return float64(d.Delivered), true }},
		{"osmia_expired_deliveries_total", r.reg.RegisterOsmiaExpiredDeliveriesTotalFunc, func(d Delivery) (float64, bool) { return float64(d.Expired), true }},
		{"osmia_dead_letter_events", r.reg.RegisterOsmiaDeadLetterEventsFunc, func(d Delivery) (float64, bool) { return float64(d.DeadLetterEvents), true }},
		{"osmia_dead_letter_size_bytes", r.reg.RegisterOsmiaDeadLetterSizeBytesFunc, func(d Delivery) (float64, bool) { return float64(d.DeadLetterSizeBytes), true }},
		{"osmia_dead_letter_dropped_events_total", r.reg.RegisterOsmiaDeadLetterDroppedEventsTotalFunc, func(d Delivery) (float64, bool) {
			return float64(d.DeadLetterDropped), true
		}},
		{"osmia_redriven_events_total", r.reg.RegisterOsmiaRedrivenEventsTotalFunc, func(d Delivery) (float64, bool) { return float64(d.Redriven), true }},
	}
	for _, g := range plain {
		value := g.value
		err := g.register(func(add func(objectType, schemaName, objectName string, n float64)) error {
			return r.eachDelivery(func(d Delivery) {
				if n, ok := value(d); ok {
					add(d.ObjectType, d.SchemaName, d.ObjectName, n)
				}
			})
		})
		if err != nil {
			return fmt.Errorf("register %s: %w", g.name, err)
		}
	}
	err = r.reg.RegisterOsmiaConsumerDroppedUnconsumedEventsTotalFunc(func(add func(schemaName, consumerName string, n float64)) error {
		return r.eachDelivery(func(d Delivery) {
			if d.ObjectType == ObjectConsumer {
				add(d.SchemaName, d.ObjectName, float64(d.DroppedUnconsumed))
			}
		})
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_consumer_dropped_unconsumed_events_total", err)
	}
	err = r.reg.RegisterOsmiaDeliveryInflightEventsFunc(func(add func(objectType, schemaName, objectName, shardID, state string, n float64)) error {
		return r.eachDelivery(func(d Delivery) {
			for _, s := range d.Inflight {
				add(d.ObjectType, d.SchemaName, d.ObjectName, string(s.ShardID), stateInflight, float64(s.Delivering))
				add(d.ObjectType, d.SchemaName, d.ObjectName, string(s.ShardID), stateRetryWaiting, float64(s.RetryWaiting))
				add(d.ObjectType, d.SchemaName, d.ObjectName, string(s.ShardID), stateDeferred, float64(s.Deferred))
			}
		})
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_delivery_inflight_events", err)
	}
	err = r.reg.RegisterOsmiaSettledEventsTotalFunc(func(add func(objectType, schemaName, objectName, action string, n float64)) error {
		return r.eachDelivery(func(d Delivery) {
			add(d.ObjectType, d.SchemaName, d.ObjectName, actionAck, float64(d.Acked))
			add(d.ObjectType, d.SchemaName, d.ObjectName, actionNak, float64(d.Naked))
			add(d.ObjectType, d.SchemaName, d.ObjectName, actionDefer, float64(d.Deferred))
			add(d.ObjectType, d.SchemaName, d.ObjectName, actionTerm, float64(d.Termed))
		})
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_settled_events_total", err)
	}
	err = r.reg.RegisterOsmiaDeadLetteredEventsTotalFunc(func(add func(objectType, schemaName, objectName, reason string, n float64)) error {
		return r.eachDelivery(func(d Delivery) {
			add(d.ObjectType, d.SchemaName, d.ObjectName, reasonMaxDeliver, float64(d.DeadLetteredMaxDeliver))
			add(d.ObjectType, d.SchemaName, d.ObjectName, reasonMaxDefer, float64(d.DeadLetteredMaxDefer))
			add(d.ObjectType, d.SchemaName, d.ObjectName, reasonTerm, float64(d.DeadLetteredTerm))
		})
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_dead_lettered_events_total", err)
	}
	err = r.reg.RegisterOsmiaCompletedEventsFunc(func(add func(shardID, objectType, schemaName, objectName string, n float64)) error {
		return r.eachDelivery(func(d Delivery) {
			for _, s := range d.Inflight {
				add(string(s.ShardID), d.ObjectType, d.SchemaName, d.ObjectName, float64(s.CompletedEvents))
			}
		})
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_completed_events", err)
	}
	err = r.reg.RegisterOsmiaCompletedSizeBytesFunc(func(add func(shardID, objectType, schemaName, objectName string, n float64)) error {
		return r.eachDelivery(func(d Delivery) {
			for _, s := range d.Inflight {
				add(string(s.ShardID), d.ObjectType, d.SchemaName, d.ObjectName, float64(s.CompletedSizeBytes))
			}
		})
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_completed_size_bytes", err)
	}
	return nil
}
