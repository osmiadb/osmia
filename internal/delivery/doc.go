// Package delivery manages worker subscriptions, pull-credit dispatching,
// event column decoding, and deadline extension (Extend) for Consumers, Queues,
// and Schedules across a node's Data Shards.
//
// The package isolates consumer delivery behind narrow interfaces
// (ShardAccess, MetaView, and ShardView) and imports only format/ids,
// format/keyspace, format/keyspace/streamkey, format/logentry,
// commitrequest, queryprocessor/access, queryprocessor/auth,
// queryprocessor/authz, queryprocessor/catalog, queryprocessor/types, and
// queryprocessor/types/tenant. It does not import consumerkey, tablekey,
// outboxkey, storage, adjudicator, or node.
//
// # Subscriptions and dispatching
//
// A worker attaches to a Consumer, a Queue, or a Schedule with Subscribe,
// passing an auth.ConsumeCap bound to the request tenant and a sealed
// StreamBinding (LoopbackBinding with a non-nil evict callback for
// unauthenticated loopback paths, or RegisteredBinding with non-nil register
// and evict callbacks for authenticated streams). A zero or mismatched
// binding, a nil callback, or a loopback cap while AuthEnabled is true, fails
// closed with INTERNAL. Authorization is
// verified against Meta's live auth snapshot strictly before shard resolution,
// Data Shard catch-up, or worker attachment. A worker requests events by
// adding credits with Worker.AddCredits. A worker that attaches for one tenant
// gets a subscription of its own that polls only the shard owning that tenant.
// A worker with the zero tenant.Key polls only the Global Shard for a Schedule
// or a target without TENANT KEY, and every tenant Data Shard (excluding the
// Global Shard) for a target with TENANT KEY.
//
// Each shard that can hold a subscription's events owns one dispatcher task
// on the node's executor (background.Autonomous, "dispatcher of the consumer
// <name>" for a single-shard subscription, or "dispatcher of the consumer
// <name> on shard <shard>" when a subscription watches several shards),
// registered in sorted shard ID order when the first worker attaches so wakes
// and retires are deterministic. Under Service.mu, each active subscription
// keeps two fixed-capacity FIFO ring buffers (readyQueue and deliveredQueue)
// of ready shards awaiting round-robin credit reservation, and each ready
// shard is in exactly one of three states: queued in readyQueue or
// deliveredQueue (queued is true, reserved is 0, backoff is false),
// dispatched/in-flight (reserved > 0, queued is false, backoff is false), or
// backed off (backoff is true, queued is false, reserved is 0). When a shard
// is not ready, queued is false, reserved is 0, backoff is false, and
// emptyMore is false. Only dispatchLocked reserves credits (popping from
// readyQueue before deliveredQueue, assigning reserved > 0 via overflow-free
// ceiling division across competing ready shards, capped at maxDeliverBatch)
// and wakes shard tasks for delivery; inFlightCredits always equals the sum
// of reserved across shardsOrder so concurrent shard tasks never pull past
// worker credits. Before committing ConsumerDeliver, stepShard trims
// sd.reserved when sub.credits() has dropped below sub.inFlightCredits (such
// as after a worker closed between dispatch and step), re-enqueueing the shard
// and calling dispatchLocked without committing if its reservation reaches
// zero. Each dispatched shard task commits one ConsumerDeliver
// request through ShardAccess.Commit, waits for that LSN to apply, decodes
// event payloads via ShardView.StreamEvent (treating opt.None as an event
// already deleted by retention), distributes deliveries to workers with
// credits in round-robin order, releases its reservation, and re-enqueues
// itself only if More, a full batch, or a newer signal generation keeps it
// ready: deliveries go to the tail of deliveredQueue, while a single empty
// More continuation goes to the tail of readyQueue (clearing on the next
// consecutive empty More so a shard with no deliveries cannot starve others).
// Multiple shards run concurrently whenever credits allow so a slow shard
// does not stall other shards with reserved credits.
//
// A shard is marked ready when a worker attaches, when Ready notifies the
// service that the shard can deliver more, or when ConsumerDeliver reports
// More (or fills the requested batch limit). Clearing readiness compares the
// per-shard signal generation captured before the commit so a concurrent
// Ready signal is never lost. While diskFull reports true, dispatchLocked
// holds without reserving credits and dispatcher steps release any reservation,
// enqueue the shard, and call dispatchLocked without committing ConsumerDeliver
// (so a recovery before Service.mu is acquired dispatches immediately, as does
// a mid-flight DISK_FULL rejection when WakeAll or Ready bumped the shard's
// signal generation while Commit was returning); WakeAll clears backoff, bumps
// each shard's signal generation, enqueues ready shards, and calls
// dispatchLocked once per subscription when disk space recovers. On any
// other *dberr.Error (when the step context has not ended), if a newer Ready
// signal arrived during the failing commit, the shard is re-enqueued at the
// tail immediately without backing off; otherwise the shard stays ready, is
// marked in backoff atomically as its reservation is released (freeing its
// credits for other queued shards), and retries after deliveryRetryInterval
// (monotonic in free mode, executor clock in stepped mode). When the backoff
// timer fires, stepShard clears backoff, enqueues the shard at the tail if
// ready, and calls dispatchLocked (leaving it queued with backoff cleared if
// no credits are available so a later AddCredits delivers). AddCredits and
// credit release dispatch only queued ready shards (popping from readyQueue
// before deliveredQueue), so they never wake backed-off or already-dispatched
// shards; Ready, WakeAll, and attach clear backoff and enqueue before calling
// dispatchLocked.
//
// # End of a dispatcher
//
// A subscription is in subs exactly while its dispatcher is not retired. What
// takes it out (the last Worker.Close or Worker.Fail, DetachInvalid,
// DetachShard, or Stop) retires the dispatcher, and only Stop waits for the
// last steps. The apply of an entry on Meta calls DetachInvalid, and
// Worker.Fail through the check of the credentials, so neither can wait for a
// step: the step commits, its commit can wait for the token of an Adjudicator,
// and a run alone that holds the token can wait until Meta applied its last
// entry. The background.Member of a dispatcher has no method that waits.
//
// The last step of a retired dispatcher can overlap a new dispatcher, also one
// of the same object. Its context ended. It asks for deliveries by object ID,
// so it takes nothing from an object that was created again under the same
// name, and a shard whose catalog no longer has the object gives it none. It
// finds no worker, so no worker receives what it took: those events stay in
// progress until their ack_wait passes, as after Worker.Close.
//
// # Locking, eviction, and shutdown invariants
//
// Locks across session, delivery, and connection tracking are acquired in the
// strict order session.Registry.mu -> delivery.Service.mu -> conns.Conns.mu.
// Locks are never inverted and never held across stream.Send or Receive.
//
// Service.mu guards subs, per-subscription
// worker/turn/readyQueue/deliveredQueue/inFlightCredits and per-shard
// ready/queued/signals/backoff/emptyMore/reserved state, and per-Worker
// credits/queue/closed/closeErr state. ShardAccess
// calls, WaitApplied, eviction callbacks, and the wait of Stop always run
// without holding Service.mu so deadline syscalls and the last steps of
// dispatchers never nest under Service.mu.
//
// Worker.Fail records the first non-nil terminal error monotonically, marks
// the worker closed, discards buffered deliveries, detaches the worker from
// its subscription (removing an empty subscription from subs), and runs the
// eviction callback after releasing Service.mu. Worker.Next checks closed ahead
// of queued deliveries and returns the first terminal error (or
// LEADER_UNAVAILABLE when closed without one). Subscribe rejects attaching an
// already-closed worker and, if a post-attach check (Leading or catalog
// revalidation) fails after the worker was concurrently terminated, preserves
// the worker's first terminal error.
//
// Worker.Close detaches the worker under Service.mu and, if it was the last
// worker of its subscription, removes the subscription from subs. Each
// subscription binds (id, kind, schema, object, tenant) so concurrent
// Subscribe calls under a new name of the same object ID stay isolated from
// stale name bindings. DetachInvalid snapshots distinct (id, kind, schema,
// object) bindings under Service.mu, validates them outside the lock (via
// SubscriptionValid against a committed Meta view), and detaches only matching
// invalid subscriptions with OBJECT_NOT_FOUND carrying the exact objectType.
// Stop cancels Service.ctx, detaches every worker, and waits for the last step
// of every dispatcher.
//
// # Deadline extension
//
// Extend checks cap.CheckTenant(l.Tenant) first and rejects loopback caps
// while AuthEnabled is true. It validates the target object in Meta and
// partition ownership before live authorization (for non-loopback caps),
// shard resolution, Data Shard catch-up, tenant fence lookup, or receipt
// decoding, rejecting mismatched partitions with TENANT_MISMATCH and
// malformed, wrong-kind, wrong-object, or inactive receipts with
// RECEIPT_INVALID.
package delivery
