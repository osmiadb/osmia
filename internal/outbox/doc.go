// Package outbox runs the asynchronous delivery, upkeep, send gate, and
// DROP OUTBOX orchestration for events of EMIT ASYNC INTO across a node's
// Data Shards.
//
// The package isolates outbox orchestration behind narrow interfaces (KVView,
// Shard, Leader, Transport, ShardCommitter, and ShardPlacement) and depends
// only on format/keyspace and format/keyspace/outboxkey for key encoding. It
// does not import tablekey, streamkey, consumerkey, storage, queryprocessor,
// adjudicator, or node.
//
// # Delivery and upkeep protocol
//
// The leader of each Data Shard sends the events of EMIT ASYNC INTO that its
// outbox holds to their receivers:
//
//   - One delivery task per Data Shard (background.Autonomous,
//     "outbox delivery <shardID>") walks the shard's receiver-ordered group
//     index one group per step. It reads at most maxOutboxBatchEvents events
//     and maxOutboxBatchBytes bytes, delivers them via Transport.Deliver to the
//     receiver shard at a commit time T3 after their commit time T1, and
//     commits OutboxAck on the sender at a commit time T4 after T3. When the
//     receiver's catalog at or after the events' catalog version no longer has
//     the target, delivery commits OutboxDiscard and logs
//     outbox_event_discarded once per target on the shard. A waiting group of
//     a logged target keeps that target marked as seen in every pass until its
//     events are discarded.
//   - One upkeep task (background.Maintenance, "outbox upkeep") walks the Data
//     Shards one pending-retire key per step, retiring stored event IDs on the
//     receiver shard in chunks of at most commitrequest.MaxOutboxEvents via
//     Transport.Retire and then committing OutboxClearPendingRetire. Once per
//     hour of leader time, it commits OutboxSweep on each shard that still
//     holds hour reference counts or retired dedup records until none remain.
//     Pending-retire keys persist across restarts so the next leader finishes
//     what the previous one left.
//
// Neither task holds event payloads in memory between steps.
//
// # State ownership and locking
//
// Each Data Shard's sender splits its mutable state into two parts:
//
//   - senderShared (guarded by sender.mu): state shared between the shard's
//     delivery step, upkeep step, term reset (Reset), and system.outbox
//     (LastError). It holds the delivery scan cursor, at most activeMax
//     per-group wait states, the bounded overflow summary, logged dropped
//     targets mapped to the pass that last saw them, the upkeep retire scan
//     cursor, and the last swept hour.
//   - deliveryPassCursor (unguarded, owned solely by the shard's single
//     delivery task): pass-local bookkeeping that persists across steps of one
//     pass (inPass, seen, start, pass, progress, gateGen, retryAll). Reset
//     never touches it.
//
// Likewise, upkeepPassCursor is unguarded and owned solely by the single
// upkeep task (inPass, shard, seen, retry, retired, due).
//
// Per-shard atomic counters and bitsets (wakes, held, retries, waiting) and
// engine-wide atomic generation arrays (destGens, roomGens) let wakes proceed
// without taking any mutex.
//
// # Bounded wait tracking and overflow summary
//
// When a shard already tracks activeMax waiting groups, additional waiting
// groups spill into a bounded summary (overflow) that only decides whether
// an untracked group is due: one wait for paused groups, at most activeMax
// waits for fenced receivers, one backoff per receiver Data Shard for
// LEADER_UNAVAILABLE or DISK_FULL, and roomBuckets backoffs hashed by receiver
// and target for other errors and SendGate stops. The summary keeps no error
// reason so system.outbox never attributes another group's error to a group.
// A summary backoff started during the current pass does not hold back other
// groups in the same pass. When a pass finishes with fewer than activeMax
// tracked groups, it discards the summary and runs another pass immediately.
//
// # Room wakes and SendGate
//
// Commits that can free room in a target (Queue settlement, TRUNCATE or PURGE
// TENANT of a Stream or Queue, and Stream expiry) call WakeRoom with the Room
// returned by RoomOf. WakeRoom advances the bucket's generation and wakes only
// shards whose waiting bitset marks that bucket.
//
// SendGate serializes sends against operations that must see no send in flight
// (DROP OUTBOX, PURGE TENANT, FENCE TENANT) and prevents overlapping sends of
// the same group. Every send reads its group events after SendGate.Begin and
// records the group's wait generations before calling Begin, marking its room
// buckets first so wakes or room-freeing commits arriving during the try are
// not lost.
package outbox
