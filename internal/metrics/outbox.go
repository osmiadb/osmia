package metrics

import (
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// Outbox is the numbers of the metrics osmia_outbox_*: whether PAUSE OUTBOX
// pauses the delivery of the events of EMIT ASYNC INTO, and the numbers of
// the outbox of each Data Shard.
type Outbox struct {
	Paused bool
	Shards []OutboxShard
}

// OutboxShard is the numbers of the outbox of one Data Shard.
type OutboxShard struct {
	ShardID ids.ShardID
	// PendingEvents is the number of the events that the shard holds and
	// has not delivered yet, and PendingBytes their size. OldestAge is the
	// time since the commit of the oldest of them, or 0 when the shard holds
	// none.
	PendingEvents, PendingBytes uint64
	OldestAge                   time.Duration
	// Delivered counts the events that the receivers stored, and Discarded
	// the events discarded without delivery, by their cause, since the node
	// began to lead the shard.
	Delivered uint64
	Discarded map[string]uint64
}

// The causes of the discards of the events of EMIT ASYNC INTO, the values of
// the label cause of osmia_outbox_discarded_events_total.
const (
	// OutboxTargetDropped is the cause of the discard of an event whose
	// target Stream or Queue was dropped.
	OutboxTargetDropped = "target_dropped"
	// OutboxManualDrop is the cause of the discard of an event by DROP
	// OUTBOX.
	OutboxManualDrop = "manual_drop"
)

// outboxCauses are the causes of osmia_outbox_discarded_events_total: it has
// a series of each for each Data Shard, also before a discard.
var outboxCauses = []string{OutboxTargetDropped, OutboxManualDrop}

// ObserveOutbox makes the metrics osmia_outbox_* return the numbers that
// read returns, at each scrape: osmia_outbox_paused one series, and the
// others one series for each Data Shard, and for
// osmia_outbox_discarded_events_total one for each Data Shard and cause.
// Before the server sets it, osmia_outbox_paused is 0 and the others have
// no series. When read fails, /metrics answers 500.
func (r *Registry) ObserveOutbox(read func() (Outbox, error)) { r.outbox.Store(&read) }

// readOutbox returns the numbers of the outbox, or the zero Outbox before
// the server sets them.
func (r *Registry) readOutbox() (Outbox, error) {
	read := r.outbox.Load()
	if read == nil {
		return Outbox{}, nil
	}
	return (*read)()
}

// eachOutboxShard calls fn with the numbers of the outbox of each Data
// Shard.
func (r *Registry) eachOutboxShard(fn func(s OutboxShard)) error {
	o, err := r.readOutbox()
	if err != nil {
		return err
	}
	for _, s := range o.Shards {
		fn(s)
	}
	return nil
}

func (r *Registry) registerOutbox() error {
	err := r.reg.RegisterOsmiaOutboxPausedFunc(func() (float64, error) {
		o, err := r.readOutbox()
		if err != nil || !o.Paused {
			return 0, err
		}
		return 1, nil
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_outbox_paused", err)
	}
	err = r.reg.RegisterOsmiaOutboxPendingEventsFunc(func(add func(shardID string, n float64)) error {
		return r.eachOutboxShard(func(s OutboxShard) { add(string(s.ShardID), float64(s.PendingEvents)) })
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_outbox_pending_events", err)
	}
	err = r.reg.RegisterOsmiaOutboxPendingBytesFunc(func(add func(shardID string, n float64)) error {
		return r.eachOutboxShard(func(s OutboxShard) { add(string(s.ShardID), float64(s.PendingBytes)) })
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_outbox_pending_bytes", err)
	}
	err = r.reg.RegisterOsmiaOutboxOldestAgeSecondsFunc(func(add func(shardID string, n float64)) error {
		return r.eachOutboxShard(func(s OutboxShard) { add(string(s.ShardID), s.OldestAge.Seconds()) })
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_outbox_oldest_age_seconds", err)
	}
	err = r.reg.RegisterOsmiaOutboxDeliveredEventsTotalFunc(func(add func(shardID string, n float64)) error {
		return r.eachOutboxShard(func(s OutboxShard) { add(string(s.ShardID), float64(s.Delivered)) })
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_outbox_delivered_events_total", err)
	}
	err = r.reg.RegisterOsmiaOutboxDiscardedEventsTotalFunc(func(add func(shardID, cause string, n float64)) error {
		return r.eachOutboxShard(func(s OutboxShard) {
			for _, cause := range outboxCauses {
				add(string(s.ShardID), cause, float64(s.Discarded[cause]))
			}
		})
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_outbox_discarded_events_total", err)
	}
	return nil
}
