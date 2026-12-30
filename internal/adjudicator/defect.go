package adjudicator

import "github.com/osmiadb/osmia/internal/testkit/testport"

// The defect switches of the test-only build that a test turns on through
// the port of the defects, also in a server process. Each one breaks one
// rule of the decisions of the Adjudicator, so that a test shows that the
// check of that rule reports the break. The release build has none of them.
// The code of a switch whose break takes more than one line is only in the
// test-only build, and the release build has a stub in its place.
//
// The defects of the Streams:
const (
	// defectSeqNotMonotonic gives an event after the first of a stream on a
	// shard the sequence number of the event before it (EV-1).
	defectSeqNotMonotonic = "stream_seq_not_monotonic"
	// defectIgnoresMaxSize makes an EMIT check neither max_bytes nor
	// max_bytes_per_tenant (EV-9).
	defectIgnoresMaxSize = "stream_ignores_max_size"
	// defectPurgeKeepsEvents makes PURGE TENANT keep the events of the
	// tenant (TN-2).
	defectPurgeKeepsEvents = "purge_keeps_stream_events"
	// defectPurgeKeepsConsumerState makes PURGE TENANT keep the state of
	// each Consumer for the tenant (TN-2).
	defectPurgeKeepsConsumerState = "purge_keeps_consumer_state"
	// defectVisibleEarly makes a StreamPromote make each scheduled event
	// visible, also before its visible_at (EV-5).
	defectVisibleEarly = "stream_visible_early"
	// defectCancelMakesVisible makes a CANCEL make its scheduled event
	// visible in place of deleting it (EV-5).
	defectCancelMakesVisible = "cancel_makes_event_visible"
	// defectCancelAfterVisible makes a CANCEL whose receipt names no
	// scheduled event succeed and change nothing (EV-5).
	defectCancelAfterVisible = "cancel_after_visible"
	// defectNameNotHeld makes a scheduled event write no key of its name
	// (EV-5).
	defectNameNotHeld = "stream_name_not_held"
)

// The defects of the Consumers:
const (
	// defectAckAfterExpiry makes a settlement of a delivery whose ack_wait
	// passed still take effect (EV-4).
	defectAckAfterExpiry = "ack_after_expiry"
	// defectCapBlocksRedelivery makes the delivery of an event that waits
	// for a redelivery or is deferred wait while the tenant is at its
	// max_delivering_per_tenant, as a first delivery does.
	defectCapBlocksRedelivery = "cap_blocks_redelivery"
	// defectDropsExpired ends a delivery whose ack_wait passed as an ACK
	// ends it (EV-2).
	defectDropsExpired = "consumer_drops_expired_delivery"
	// defectRedeliversAcked makes an ACK make its event wait for a
	// redelivery that is due at once (EV-3).
	defectRedeliversAcked = "consumer_redelivers_acked_event"
	// defectOutOfOrder makes a first delivery of a tenant take the newest
	// event that it can take among the events that one read of the scan
	// holds (EV-5).
	defectOutOfOrder = "consumer_delivers_out_of_order"
	// defectIgnoresOrderingKey makes a first delivery take an event whose
	// ordering key an event in process holds (EV-6).
	defectIgnoresOrderingKey = "consumer_ignores_ordering_key"
	// defectIgnoresMaxInflight makes a first delivery of an event of a
	// tenant not check max_delivering_per_tenant (EV-7).
	defectIgnoresMaxInflight = "consumer_ignores_max_inflight"
	// defectStarvesTenants makes a decision of the deliveries go on with the
	// tenant that it delivered to while the tenant can take a delivery, and
	// the next decision start at the same tenant (EV-8).
	defectStarvesTenants = "consumer_starves_other_tenants"
	// defectIgnoresDLQMaxSize makes the DLQ delete no event for its
	// dead_letter_max_bytes (EV-9).
	defectIgnoresDLQMaxSize = "consumer_ignores_dlq_max_size"
	// defectSeekKeepsReceipts makes a SEEK forget only the events of its
	// tenant that wait for a delivery: the events in process keep their
	// state, and the tenant keeps the epoch that their receipts name (EV-4).
	defectSeekKeepsReceipts = "seek_accepts_stale_receipt"
	// defectSeekRequeuesDLQ makes a SEEK give the events in the DLQ again
	// (EV-3).
	defectSeekRequeuesDLQ = "seek_requeues_dlq_events"
	// defectRedriveKeepsCount makes a REDRIVE move an event back with the
	// redrive_count that it had in the DLQ (EV-1).
	defectRedriveKeepsCount = "redrive_keeps_redrive_count"
	// defectDeliversWhilePaused makes a decision of the deliveries of a
	// paused Consumer deliver as if it were not paused (EV-10).
	defectDeliversWhilePaused = "consumer_delivers_while_paused"
)

// The defects of the automatic firing of the Schedules:
const (
	// defectFiresBeforeScheduledAt makes a firing with no time that passed
	// add a tick for the next time, before it comes.
	defectFiresBeforeScheduledAt = "schedule_fires_before_scheduled_at"
	// defectReplaysLastScheduled makes a firing that adds a tick not move
	// the last counted time, so the next firing adds a tick for the same
	// time again.
	defectReplaysLastScheduled = "schedule_replays_last_scheduled_at"
	// defectFiresOverdueBacklog makes a firing add a tick for each time that
	// passed, and count none as missed.
	defectFiresOverdueBacklog = "schedule_fires_overdue_backlog"
	// defectSkipsWhenBufferFull makes a firing with no room count the times
	// as missed in place of waiting.
	defectSkipsWhenBufferFull = "schedule_skips_when_buffer_full"
	// defectScheduleSkipsWhenDiskFull makes a firing during DISK_FULL count
	// the times as missed in place of waiting with blocked_reason = 'DISK_FULL'.
	defectScheduleSkipsWhenDiskFull = "schedule_skips_when_disk_full"
	// defectFiresWhilePaused makes a firing ignore the pause.
	defectFiresWhilePaused = "schedule_fires_while_paused"
	// defectFiresWhileStillRunning makes a firing ignore the last tick that
	// is not settled.
	defectFiresWhileStillRunning = "schedule_fires_while_still_running"
	// defectRedriveOrManualBlocks makes a tick of TRIGGER SCHEDULE or of
	// REDRIVE become the last tick of the firing, which holds the next
	// firing back.
	defectRedriveOrManualBlocks = "schedule_redrive_or_manual_blocks_still_running"
)

// The defects of the outboxes of EMIT ASYNC INTO:
const (
	// defectPurgeKeepsDedup makes PURGE TENANT keep the records of the
	// events that the tenant stored as a receiver (TN-2).
	defectPurgeKeepsDedup = "purge_keeps_outbox_or_dedup"
	// defectSkipsHLCAdvance makes the receiver of a delivery not advance
	// its clock past the stamps of the events of the sender (EV-11).
	defectSkipsHLCAdvance = testport.OutboxSkipsHlcAdvance
)

// The defects of the leader clock:
const (
	// defectLeaderTimeGoesBack makes Now return the time of the clock under
	// the LeaderClock, also when that time is before the last time that Now
	// returned. The leader time then goes back with that clock (TX-7).
	defectLeaderTimeGoesBack = "leader_time_goes_back"
	// defectUUIDv7GoesBack makes NewV7 take the millisecond of the clock
	// under the LeaderClock, with a random counter, at each call. The UUIDs
	// then go back with that clock, and do not follow the order of the calls
	// inside a millisecond.
	defectUUIDv7GoesBack = "uuidv7_goes_back"
)

// The defects of the disk-full admission gate:
const (
	// defectDiskFullAllowsWrites lets DiskFullRejectClient writes commit while
	// free disk space is below disk_write_stop_bytes.
	defectDiskFullAllowsWrites = testport.DiskFullAllowsWrites
	// defectDiskFullBlocksReclaim rejects DiskFullAdmitClient writes with
	// DISK_FULL while free disk space is below disk_write_stop_bytes.
	defectDiskFullBlocksReclaim = testport.DiskFullBlocksReclaim
)

// The defects of the instance-wide background pause:
const (
	// defectBackgroundPausedIgnored lets autonomous entries proceed while
	// background_paused is true.
	defectBackgroundPausedIgnored = testport.BackgroundPausedIgnored
)

// The defects of completed_event recording and accounting:
const (
	// defectCompletedSkipsUnderDiskFull skips writing 0x26 completed_event
	// records while free disk space is below disk_write_stop_bytes.
	defectCompletedSkipsUnderDiskFull = testport.CompletedSkipsUnderDiskFull
	// defectCompletedWrongSizeBytes overcounts each 0x02 record byte size in
	// 0x00 and 0x01 completed_event metadata by 1 byte.
	defectCompletedWrongSizeBytes = testport.CompletedWrongSizeBytes
)

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
