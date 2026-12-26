package adjudicator

import (
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// Metrics records the metrics of the Adjudicator. Its methods are safe for
// concurrent use.
type Metrics interface {
	// TxHistorySize records the size of the history, counted as its budget
	// counts it.
	TxHistorySize(bytes int64)
	// WriteStalled records the time for which writes waited in front of the
	// log for a checkpoint or a memtable flush.
	WriteStalled(d time.Duration)
	// ConsumerCounted records what an appended entry did to the events of
	// the Consumer consumerID.
	ConsumerCounted(consumerID ids.ObjectID, n ConsumerCounts)
	// StreamEmitted records that an appended entry emitted n events into
	// the Stream or the Queue streamID. An event that an INSERT INTO
	// dead_letters() puts in a DLQ is not emitted, though it takes a
	// position of the stream.
	StreamEmitted(streamID ids.ObjectID, n uint64)
	// ScheduleSkipped records that an appended entry skipped the scheduled
	// times n of the automatic firing of the Schedule scheduleID.
	ScheduleSkipped(scheduleID ids.ObjectID, n ScheduleSkips)
	// OutboxDelivered records that an appended entry removed from the
	// outbox of the shard n events of EMIT ASYNC INTO that their receivers
	// stored.
	OutboxDelivered(n uint64)
	// OutboxDiscarded records that an appended entry discarded n events of
	// EMIT ASYNC INTO of the outbox of the shard without delivery, for the
	// cause cause.
	OutboxDiscarded(cause string, n uint64)
}

// noMetrics records nothing.
type noMetrics struct{}

func (noMetrics) TxHistorySize(int64)                          {}
func (noMetrics) WriteStalled(time.Duration)                   {}
func (noMetrics) ConsumerCounted(ids.ObjectID, ConsumerCounts) {}
func (noMetrics) StreamEmitted(ids.ObjectID, uint64)           {}
func (noMetrics) ScheduleSkipped(ids.ObjectID, ScheduleSkips)  {}
func (noMetrics) OutboxDelivered(uint64)                       {}
func (noMetrics) OutboxDiscarded(string, uint64)               {}
