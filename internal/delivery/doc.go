// Package delivery manages worker subscriptions, pull-credit dispatching,
// event column decoding, and lease extension (Extend) for Consumers, Queues,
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
// gets a subscription of its own that polls only the shard owning that tenant;
// a worker with the zero tenant.Key polls every Data Shard (or the Global
// Shard alone for a Schedule).
//
// Each active subscription owns one dispatcher task on the node's executor
// (background.Autonomous, "dispatcher of the consumer <name>"), registered
// when the first worker attaches. Each step selects the next ready shard in
// round-robin order while attached workers hold credits, commits one
// ConsumerDeliver request through ShardAccess.Commit, waits for that LSN to
// apply, decodes event payloads via ShardView.StreamEvent (treating opt.None
// as an event already deleted by retention), and distributes deliveries to
// workers with credits in round-robin order.
//
// A shard is marked ready when a worker attaches, when Ready notifies the
// service that the shard can deliver more, or when ConsumerDeliver reports
// More (or fills the requested batch limit). Clearing readiness compares the
// per-shard signal generation captured before the commit so a concurrent
// Ready signal is never lost. While diskFull reports true, dispatcher steps
// hold without committing ConsumerDeliver or clearing sub.ready[shID] (also
// on mid-flight DISK_FULL rejections), and WakeAll wakes every live
// dispatcher when disk space recovers.
//
// # Locking, eviction, and shutdown invariants
//
// Locks across session, delivery, and connection tracking are acquired in the
// strict order session.Registry.mu -> delivery.Service.mu -> conns.Conns.mu.
// Locks are never inverted and never held across stream.Send or Receive.
//
// Service.mu guards subs, live, per-subscription worker/turn/ready/signals
// state, and per-Worker credits/queue/closed/closeErr state. ShardAccess
// calls, WaitApplied, eviction callbacks, and task Close calls always run
// without holding Service.mu so deadline syscalls and dispatcher shutdown
// never nest under Service.mu.
//
// Worker.Fail records the first non-nil terminal error monotonically, marks
// the worker closed, discards buffered deliveries, detaches the worker from
// its subscription (removing an empty subscription from subs), and runs the
// eviction callback and any empty-subscription dispatcher shutdown after
// releasing Service.mu. Worker.Next checks closed ahead of queued deliveries
// and returns the first terminal error (or LEADER_UNAVAILABLE when closed
// without one). Subscribe rejects attaching an already-closed worker and, if
// a post-attach check (Leading or catalog revalidation) fails after the worker
// was concurrently terminated, preserves the worker's first terminal error.
//
// Worker.Close detaches the worker under Service.mu and, if it was the last
// worker of its subscription, removes the subscription from subs and closes
// the dispatcher outside the lock. Each subscription binds (id, kind, schema,
// object, tenant) so concurrent Subscribe calls under a new name of the same
// object ID stay isolated from stale name bindings. DetachInvalid snapshots
// distinct (id, kind, schema, object) bindings under Service.mu, validates
// them outside the lock (via SubscriptionValid against a committed Meta
// view), and detaches only matching invalid subscriptions with
// OBJECT_NOT_FOUND carrying the exact objectType, returning detached handles
// for CloseDispatchers after the caller releases any view or snapshot install
// lock. Stop cancels Service.ctx and closes every live dispatcher, including
// subscriptions that already left subs while closing.
//
// # Lease extension
//
// Extend checks cap.CheckTenant(l.Tenant) first and rejects loopback caps
// while AuthEnabled is true. It validates the target object in Meta and
// partition ownership before live authorization (for non-loopback caps),
// shard resolution, Data Shard catch-up, tenant fence lookup, or receipt
// decoding, rejecting mismatched partitions with TENANT_MISMATCH and
// malformed, wrong-kind, wrong-object, or inactive leases with
// RECEIPT_INVALID.
package delivery
