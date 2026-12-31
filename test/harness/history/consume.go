package history

import "github.com/osmiadb/osmia/internal/opt"

// The kinds of the records of the Consumers.
const (
	// ConsumeSubscribed is the kind of a record of a SubscribeResult
	// handshake of a stream of Consume, recorded once per successful
	// subscription.
	ConsumeSubscribed = "subscribed"
	// ConsumeSubscribeIntent records pre-send intent before opening a Consume
	// stream so crash-truncated histories retain non-secret caller metadata.
	ConsumeSubscribeIntent = "subscribe_intent"
	ConsumeSubscribeFailed = "subscribe_failed"
	ConsumeDelivery        = "delivery"
	ConsumeSettle          = "settle"
	ConsumeDisconnect      = "disconnect"
	ConsumeProbe           = "probe"
	// ConsumeControl is the kind of a record of a statement that a client
	// sent with Control.
	ConsumeControl = "control"
	// ConsumeWalk and ConsumeReconcile are the kinds of the records of a
	// walk of the unsettled events and of a reconciliation of their counts.
	ConsumeWalk      = "unsettled_walk"
	ConsumeReconcile = "unsettled_reconcile"
)

// ConsumeRecord is one record of the Consumers: a SubscribeResult handshake
// of a stream of Consume, a delivery that a worker of the Consumers got, a
// settlement or an Extend that it sent in a request of its own (a lone
// settlement), an end of a stream of Consume that it made, a step of the
// probes of the limits, a PAUSE or a RESUME of the controller, or a read of
// the unsettled events or of their counts.
type ConsumeRecord struct {
	// Index is the place of the record in the record of the Consumers, and
	// At the number of the events of the history when the worker recorded
	// it: the record is after event At-1 and before event At.
	Index int `json:"index"`
	At    int `json:"at"`
	// Worker is the worker of the history of the worker of the Consumers,
	// Life its life, Consumer its Consumer, and Conn the number of its
	// stream of Consume.
	Worker   int    `json:"worker"`
	Life     int    `json:"life"`
	Kind     string `json:"kind"`
	Consumer string `json:"consumer"`
	Conn     int    `json:"conn"`
	// SubscribeIntent is the pre-send record of a Consume subscription attempt.
	SubscribeIntent *SubscribeIntentRecord `json:"subscribe_intent,omitempty"`
	// Subscribed is the SubscribeResult handshake of a stream of Consume.
	Subscribed *SubscribeRecord `json:"subscribed,omitempty"`
	// SubscribeFailure records a failed Consume subscription attempt.
	SubscribeFailure *SubscribeFailureRecord `json:"subscribe_failure,omitempty"`
	// Delivery is the delivery of a record of a delivery.
	Delivery *DeliveryRecord `json:"delivery,omitempty"`
	// Settle is the lone settlement of its record.
	Settle *SettleRecord `json:"settle,omitempty"`
	// Unsettled is the number of the deliveries of the stream that the
	// worker had not settled when it ended the stream.
	Unsettled int `json:"unsettled,omitempty"`
	// Probe is the step of the probes of the limits of its record.
	Probe *ProbeRecord `json:"probe,omitempty"`
	// Control is the statement that a client sent with Control of its record,
	// whose target Consumer names.
	Control *ControlRecord `json:"control,omitempty"`
	// OneTenant is the tenant ref of the tenant of SubscribeInit.tenant of
	// the stream of a delivery or of an end of a stream, or "" for a stream
	// of every tenant.
	OneTenant string `json:"one_tenant,omitempty"`
	// TokenName is the authenticated static token name, or None.
	TokenName opt.Val[string] `json:"token_name,omitzero"`
	// TokenGen is the credential generation presented by the caller, or None.
	TokenGen opt.Val[TokenGeneration] `json:"token_gen,omitzero"`
	// RoleNames are the roles held by the caller when the record ran.
	RoleNames []string `json:"role_names,omitempty"`
	// JWTCredential carries non-secret pre-send JWT metadata (never raw JWT strings).
	JWTCredential
	// Walk is the read of the unsettled events of its record, and
	// Reconcile the read of their counts after the load.
	Walk      *WalkRecord      `json:"walk,omitempty"`
	Reconcile *ReconcileRecord `json:"reconcile,omitempty"`
}

// SubscribeIntentRecord records the history event count immediately before
// starting a Consume subscription attempt.
type SubscribeIntentRecord struct {
	Invoked int `json:"invoked"`
}

// SubscribeRecord is the SubscribeResult handshake of a stream of Consume,
// recorded once per successful subscription for a life, worker, and
// connection. Invoked is the number of events in the history when the client
// started the subscription, and the enclosing ConsumeRecord.At is the number
// of events when the SubscribeResult frame was received.
type SubscribeRecord struct {
	SubscribedTarget     string `json:"subscribed_target"`
	SubscribedMaxDeliver uint64 `json:"subscribed_max_deliver"`
	Invoked              int    `json:"invoked"`
}

// SubscribeFailureRecord records a failed Consume subscription attempt: the
// history event count when Consume started, the error code and reason, and
// the error text.
type SubscribeFailureRecord struct {
	Invoked int    `json:"invoked"`
	Code    string `json:"code,omitempty"`
	Reason  string `json:"reason,omitempty"`
	Error   string `json:"error,omitempty"`
}

// DeliveryRecord is a delivery of an event, as the server sent it. Tenant is
// "" for an event of no tenant.
type DeliveryRecord struct {
	Receipt       string `json:"receipt"`
	EventID       string `json:"event_id"`
	Seq           uint64 `json:"seq"`
	Type          string `json:"type"`
	Tenant        string `json:"tenant,omitempty"`
	OrderingKey   string `json:"ordering_key,omitempty"`
	DeliverCount  uint64 `json:"deliver_count"`
	RedriveCount  uint64 `json:"redrive_count,omitempty"`
	AckWaitMicros int64  `json:"ack_wait_micros"`
	MaxDeliver    uint64 `json:"max_deliver"`
	// Tag is the tag at the start of the payload of the event, or the tag
	// of a tick of a Schedule.
	Tag string `json:"tag"`
	// Trigger and ScheduledAt are _trigger and _scheduled_at of a tick of a
	// Schedule, in microseconds since the Unix epoch.
	Trigger     string `json:"trigger,omitempty"`
	ScheduledAt int64  `json:"scheduled_at,omitempty"`
}

// SettleRecord is a lone settlement that a worker sent: its action, where
// it started in the history, and its answer. Reasons holds the reason of the
// failure of the receipt of the action, RECEIPT_INVALID, of a request that
// ran, or "" for an action that succeeded.
type SettleRecord struct {
	Invoked int          `json:"invoked"`
	Actions []Settlement `json:"actions"`
	Outcome Outcome      `json:"outcome"`
	Reasons []string     `json:"reasons,omitempty"`
	Reason  string       `json:"reason,omitempty"`
	Error   string       `json:"error,omitempty"`
}

// ProbeRecord is a step of the probes of the limits: its name, the reason of
// the error with which it fails, or "" for a step that succeeds, with the
// objectType and the objectName of the metadata of the error, and the
// pendingCategory of a refused PURGE TENANT, or "" for none, and what the
// server answered.
type ProbeRecord struct {
	Step string `json:"step"`
	// Invoked is the number of the events of the history when the worker
	// sent the request of the step.
	Invoked      opt.Val[int] `json:"invoked,omitzero"`
	Want         string       `json:"want,omitempty"`
	WantType     string       `json:"want_type,omitempty"`
	WantName     string       `json:"want_name,omitempty"`
	WantCategory string       `json:"want_category,omitempty"`
	Outcome      Outcome      `json:"outcome"`
	Reason       string       `json:"reason,omitempty"`
	ObjectType   string       `json:"object_type,omitempty"`
	ObjectName   string       `json:"object_name,omitempty"`
	Category     string       `json:"category,omitempty"`
}

// ControlRecord is a statement that a client sent with Control: its action,
// the kind of its target, its SQL, when it started, and its answer. Invoked
// is the number of the events of the history, and Before the number of the
// records of the Consumers, when the client sent it. The record itself
// comes after the answer.
type ControlRecord struct {
	Action  string  `json:"action"`
	Kind    string  `json:"kind"`
	SQL     string  `json:"sql,omitempty"`
	Invoked int     `json:"invoked"`
	Before  int     `json:"before"`
	Outcome Outcome `json:"outcome"`
	Count   uint64  `json:"count,omitempty"`
	Changed bool    `json:"changed,omitempty"`
	Reason  string  `json:"reason,omitempty"`
	Error   string  `json:"error,omitempty"`
}

// WalkRecord is a read of the unsettled events of a Consumer or a Queue: its
// target, the tenant ref of its request, or "" for none, its method, and
// what each path read. Start is the number of the events of the history
// when the read started, and the record of the Consumers holds it where it
// ended. A read whose outcome is not OK has the reason of its error.
type WalkRecord struct {
	Start   int        `json:"start"`
	Target  string     `json:"target"`
	Tenant  string     `json:"tenant,omitempty"`
	Method  string     `json:"method"`
	Outcome Outcome    `json:"outcome"`
	Reason  string     `json:"reason,omitempty"`
	Code    string     `json:"code,omitempty"`
	Paths   []WalkPath `json:"paths,omitempty"`
	// Links holds the rows of the table of the link that a read_only
	// Transaction read on its snapshot, by their key: the value of w, or nil
	// for no row.
	Links map[int64]*string `json:"links,omitempty"`
}

// WalkPath is what one path of a read returned: its key, the ordering key of
// ORDERING_KEY, the number of its pages, and its rows in their order.
// Truncated says that the read stopped before the last page.
type WalkPath struct {
	Path      string         `json:"path"`
	Key       string         `json:"key,omitempty"`
	Pages     int            `json:"pages"`
	Truncated bool           `json:"truncated,omitzero"`
	Rows      []UnsettledRow `json:"rows"`
}

// UnsettledRow is a row of unsettled_events(). Due is _due_at in
// microseconds since the Unix epoch, or nil for NULL, and Delivered says
// that _delivered_at is not NULL. Visible is _visible_at <= NOW(). LK is
// the column lk, and LinkW the column w of the row of the table of the link
// that its link names, for a target whose events have the link; HasLink
// says that the read has them.
type UnsettledRow struct {
	Seq          uint64  `json:"seq"`
	State        string  `json:"state"`
	Key          *string `json:"key,omitempty"`
	Delivered    bool    `json:"delivered,omitzero"`
	Due          *int64  `json:"due,omitempty"`
	DeliverCount uint64  `json:"deliver_count,omitzero"`
	DeferCount   uint64  `json:"defer_count,omitzero"`
	RedriveCount uint64  `json:"redrive_count,omitzero"`
	Visible      bool    `json:"visible"`
	HasLink      bool    `json:"has_link,omitzero"`
	LK           *int64  `json:"lk,omitempty"`
	LinkW        *string `json:"link_w,omitempty"`
}

// ReconcileRecord is a read of the counts of the unsettled events of a
// Consumer or a Queue after the load: by tenant, from unsettled_events() and
// from the system view of the tenants, and in all, from the system view of
// the stats and from the metrics of the server. The key of a tenant is its
// tenant ID, or "" for a target without TENANT KEY, which no view of the
// tenants has.
type ReconcileRecord struct {
	Target    string                    `json:"target"`
	Queue     bool                      `json:"queue,omitzero"`
	Global    bool                      `json:"global,omitzero"`
	Unsettled map[string]DeliveryCounts `json:"unsettled"`
	Tenants   map[string]DeliveryCounts `json:"tenants,omitempty"`
	Stats     DeliveryCounts            `json:"stats"`
	Metrics   DeliveryCounts            `json:"metrics"`
	// Workers is worker_count of the view of the stats, and MetricWorkers
	// osmia_delivery_workers.
	Workers       uint64 `json:"workers"`
	MetricWorkers uint64 `json:"metric_workers"`
	// Scheduled is scheduled_event_count of a Queue, and Buffer
	// osmia_buffer_events of a Queue.
	Scheduled uint64 `json:"scheduled,omitzero"`
	Buffer    uint64 `json:"buffer,omitzero"`
	// Server holds the metrics of the server as a whole: the streams of
	// Consume, the running Queries and transactions, and the age of the
	// oldest snapshot.
	Server ServerGauges `json:"server"`
	// Quiet says that the metrics of the deliveries were the same before
	// and after the reads, so that no event changed its state between them.
	Quiet bool `json:"quiet,omitzero"`
}

// DeliveryCounts are the counts of the unsettled events of a Consumer or a
// Queue: by state, and the ordering keys that the events in process hold.
type DeliveryCounts struct {
	Pending      uint64 `json:"pending"`
	Delivering   uint64 `json:"delivering"`
	RetryWaiting uint64 `json:"retry_waiting"`
	Deferred     uint64 `json:"deferred"`
	BlockedKeys  uint64 `json:"blocked_keys"`
}

// Add adds the counts of o to d.
func (d *DeliveryCounts) Add(o DeliveryCounts) {
	d.Pending += o.Pending
	d.Delivering += o.Delivering
	d.RetryWaiting += o.RetryWaiting
	d.Deferred += o.Deferred
	d.BlockedKeys += o.BlockedKeys
}

// Total returns the number of the unsettled events of d.
func (d DeliveryCounts) Total() uint64 { return d.Pending + d.Delivering + d.RetryWaiting + d.Deferred }

// ServerGauges are the gauges of the server as a whole that a server with
// no client open holds at 0.
type ServerGauges struct {
	ConsumeStreams  float64 `json:"consume_streams"`
	Queries         float64 `json:"queries"`
	OldestSnapshotS float64 `json:"oldest_snapshot_s"`
}
