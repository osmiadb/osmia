// Package delivery manages worker subscriptions, pull-credit dispatching,
// event column decoding, and lease extension (Extend) for Consumers, Queues,
// and Schedules across a node's Data Shards.
//
// The package isolates consumer delivery behind narrow interfaces
// (ShardAccess, MetaView, and ShardView) and imports only format/ids,
// format/keyspace, format/keyspace/streamkey, format/logentry,
// commitrequest, queryprocessor/access, queryprocessor/catalog,
// queryprocessor/types, and queryprocessor/types/tenant. It does not import
// consumerkey, tablekey, outboxkey, storage, adjudicator, or node.
//
// # Subscriptions and dispatching
//
// A worker attaches to a Consumer, a Queue, or a Schedule with Subscribe and
// requests events by adding credits with Worker.AddCredits. A worker that
// attaches for one tenant gets a subscription of its own that polls only the
// shard owning that tenant; a worker with the zero tenant.Key polls every
// Data Shard (or the Global Shard alone for a Schedule).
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
// # Locking and shutdown invariants
//
// Service.mu guards subs, live, per-subscription worker/turn/ready/signals
// state, and per-Worker credits/queue/closed/closeErr state. ShardAccess
// calls, WaitApplied, and task Close calls always run without holding
// Service.mu.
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
// Extend validates the target object in Meta and partition ownership before
// inspecting the tenant fence or decoding the receipt, rejecting mismatched
// partitions with TENANT_MISMATCH and malformed, wrong-kind, wrong-object, or
// inactive leases with RECEIPT_INVALID.
package delivery
