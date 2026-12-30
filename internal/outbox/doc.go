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
// outbox holds to their receivers, as the package documentation of
// commitrequest describes: OutboxDeliver on the shard of the receiver stores
// a group of events at a commit time T3 after their commit time T1, OutboxAck
// on the sender removes them at a commit time T4 after T3, OutboxRetireDedup
// on the receiver retires their records at a commit time at or after T4, and
// OutboxClearPendingRetire on the sender forgets them. Tasks of the executor
// run this protocol:
//
//   - One delivery task per Data Shard (background.Autonomous,
//     "outbox delivery <shardID>") walks the shard's receiver-ordered group
//     index one group per step. It reads the first events of the group, at
//     most maxBatchEvents events and maxBatchBytes bytes (a first event of
//     more bytes goes alone), delivers them via Transport.Deliver to the
//     receiver shard, and removes the decided ones with OutboxAck. Then it
//     moves on to the next group, so a group with many events takes no more
//     turns than the others. When a pass over the shard moved events, another
//     pass follows at once. The deliveries of the shards run at the same time
//     in the free mode of the executor. A group lives in the outbox of one
//     shard, and the steps of one task never overlap. SendGate also refuses
//     a send of a group whose send is in flight, so no two sends of one group
//     overlap. When the receiver's catalog at or after the events' catalog
//     version no longer has the target, delivery commits OutboxDiscard and
//     logs outbox_event_discarded once for the target on the shard. A waiting
//     group of a logged target keeps that target marked as seen in every pass
//     until its events are discarded.
//   - One upkeep task (background.Maintenance, "outbox upkeep") retires the
//     records of the stored events that each shard keeps after an OutboxAck,
//     an OutboxDiscard, or an OutboxDrop. It walks the Data Shards one
//     pending-retire key per step, sending OutboxRetireDedup requests of at
//     most commitrequest.MaxOutboxEvents events each via Transport.Retire and
//     then committing OutboxClearPendingRetire. It also sends an OutboxSweep
//     to each shard that holds hour reference counts or retired dedup
//     records, once each hour of leader time, until the sweep leaves no more.
//     A pass of the upkeep that leaves such a shard runs again at the next
//     hour on the clock of the node. Pending-retire keys survive a restart,
//     so the upkeep of the next leader finishes what the previous one left.
//
// Neither task holds event payloads in memory between steps.
//
// # State ownership and locking
//
// Each Data Shard's sender splits its mutable state into two parts:
//
//   - senderShared (guarded by sender.mu): state shared between the shard's
//     delivery step, upkeep step, Reset, and LastError (for system.outbox).
//     It holds the delivery scan cursor, at most activeMax per-group wait
//     states, the bounded overflow summary, logged dropped targets mapped to
//     the pass that last saw them, the upkeep retire scan cursor, the
//     partial-hour sweep continuation cursor, and the last swept hour.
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
// # Per-group wait state and overflow summary
//
// For each shard, delivery keeps the key of the group after which its pass
// goes on, and the state of at most activeMax (default
// maxActiveGroupsPerShard) groups whose last try waits:
//
//   - the time of the next try, with a backoff that doubles from RetryMin up
//     to RetryMax on the monotonic reading of the clock;
//   - the reason of the error of the last try, which system.outbox shows via
//     LastError;
//   - whether the group waits for a wake.
//
// A group without a state is due at once. The pass drops the state of a group
// that the shard no longer has, or whose sender is fenced.
//
// A group whose last try waits while the shard already tracks activeMax other
// groups gets no state of its own. Its wait goes into a bounded summary
// (overflow), which only decides whether a group without a state is due: one
// wait for a wake of the groups that PAUSE OUTBOX holds, the waits for a wake
// of the fenced receivers (at most activeMax of them), one backoff for each
// Data Shard of a receiver that reports LEADER_UNAVAILABLE or DISK_FULL, and
// roomBuckets backoffs by a hash of the receiver and the target for the other
// errors, fenced receivers past activeMax, and SendGate stops. The summary
// keeps no reason, so system.outbox shows no error for such a group, and
// never the error of another group. A group without a state can wait for the
// backoff of a summary that another group started, at most RetryMax. A
// backoff of the summary that a try of the pass started holds back no other
// group of the pass, so each group that shares it is tried once in each of
// its backoffs, and none waits forever behind the others. A backoff for a
// Data Shard of a receiver ends at a wake of that shard, not at a commit that
// leaves room. A pass forgets a backoff of the summary that ended before the
// pass started and that no try of the pass started again, because each group
// that it held back was due in the pass. The shard forgets the summary when
// it keeps the state of fewer than activeMax groups, and then runs another
// pass at once, which tries each group that the summary held back or gives
// it a state of its own.
//
// # Non-blocking delivery and caller obligations
//
// A group does not block the other groups. Delivery skips a group whose
// sender is fenced (and drops its state), and skips a group whose last try
// waits. A delivery that the Adjudicator of the receiver holds back because
// PAUSE OUTBOX paused delivery, or because the receiver is fenced, makes the
// group wait for a wake. A SendGate stop also makes the group wait for a
// wake. A full target, a quota, an unavailable leader, a full disk, or any
// other error of the DB makes the group wait for its backoff. A failure that
// is not an error of the DB, or cancellation of ctx, returns to the executor.
//
// Callers (such as node) must invoke the wake and reset methods on Engine
// when external state changes:
//
//   - Call WakeEmit(shardID) when a commit adds an event to the outbox of
//     shardID.
//   - Call WakeRetry() when an entry changes the catalog of a Data Shard
//     (such as RESUME OUTBOX, a change of the limits of a target, or its
//     drop), and when an unfence commits. WakeRetry wakes delivery on every
//     shard, ends waits for a wake and backoffs, and wakes upkeep.
//   - Call Reset(shardID) when a term of shardID ends. Call Reset(shardID)
//     and WakeShard(shardID) when a term of shardID starts or when shardID
//     installs a snapshot. WakeShard ends the backoffs of the groups of
//     shardID and of the groups whose receiver shardID holds, ends waits for
//     a wake, wakes delivery on every shard, and wakes upkeep. Without
//     WakeShard, a group held on a wake (or waiting on a receiver hosted by
//     shardID) waits indefinitely after a term start or snapshot install.
//   - Call WakeDiskRecovered(shardID) (which calls WakeShard) when the disk
//     of shardID has room again, or WakeAllDiskRecovered() when every Data
//     Shard has room again.
//   - Call WakeRoom(room) with the Room returned by RoomOf(shardID, op) when
//     a commit can leave room in a target.
//   - Call WakeUpkeep() when a commit such as TRUNCATE or PURGE TENANT can
//     leave records to retire or sweep.
//
// # Room wakes, SendGate, and wait generations
//
// A commit that can leave room in a target ends the backoffs of the groups
// that wait for that room alone, and wakes only the deliveries that have such
// a group: a settlement of an event of a Queue, and a TRUNCATE or a PURGE
// TENANT of a Stream or a Queue, for the target and the receiver; an expiry
// of the events of a Stream, for the target and each receiver of the shard.
// A settlement of an event of a Stream leaves no room, because the events of
// a Stream stay after their Consumers settle them, so it wakes nothing. The
// backoffs and the deliveries go by roomBuckets buckets of a hash: a commit
// in one bucket can end the backoff of a group of another target that shares
// it, which only tries the group sooner.
//
// Each send of a group runs between SendGate.Begin and the end function it
// returns, and reads the events of the group after Begin: an operation that
// stops the sends of its sender or of its receiver then sees no send of an
// event that it removes. A group whose sender or receiver a stop holds waits
// for a wake, and the release of the last stop of a sender or a receiver
// wakes the delivery. When the generation of the gate changes
// (SendGate.Invalidate), the delivery of each shard restarts its pass from
// the first group of the shard.
//
// A try of a group reads the generations of the waits and of the backoffs
// before it starts, and the wait that it records ends at a wake after that
// read: a wake during the try, such as a RESUME OUTBOX or an unfence that
// commits while the receiver holds the events back, makes the group due at
// the next pass. A try marks the bucket of its group before it reads the
// generations, so a commit that leaves room during the try wakes the
// delivery of the shard.
package outbox
