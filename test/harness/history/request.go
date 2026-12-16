package history

import (
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The methods of the requests that the load of a server sends: a batch, a
// Query, and an interactive transaction, which sends its statements one at a
// time on one stream.
const (
	MethodExecuteTx   = "ExecuteTx"
	MethodQuery       = "Query"
	MethodTransaction = "Transaction"
)

// The entry points of a server. gRPC uses HTTP/2 without TLS. HTTP/JSON
// uses the Connect protocol with JSON over HTTP/1.1.
const (
	EntryGRPC     = "grpc"
	EntryHTTPJSON = "http_json"
)

// Request is a request that an operation sent to a server: a batch of
// ExecuteTx, a Query, or an interactive transaction of Transaction.
type Request struct {
	Method     string `json:"method"`
	EntryPoint string `json:"entry_point"`
	// Life is the life of the server that got the request, from 0.
	Life int `json:"life"`
	// Tenant is the tenant of the transaction or of the Query, as a tenant
	// ref: the tenant ID for the tenant type of the load, and <type>/<id>
	// for another tenant type. It is "" for none.
	Tenant string `json:"tenant,omitempty"`
	// FenceToken is the fence_token of the request, or "" for none.
	FenceToken string `json:"fence_token,omitempty"`
	// FenceRace is the kind of a Transaction whose client sends a change
	// of the fence of its tenant after its first statements, or "" for
	// another request.
	FenceRace string `json:"fence_race,omitempty"`
	// Key is the idempotency key of a batch or of a Transaction, or "" for
	// none, and TTLSeconds its idempotency_ttl in seconds, or 0 when the
	// request leaves it out. KeyReuseProbe says that the request intentionally
	// reuses an idempotency key with different content, TTL, or method
	// expecting IDEMPOTENCY_KEY_REUSED.
	Key        string `json:"key,omitempty"`
	TTLSeconds int64  `json:"ttl_seconds,omitzero"`
	// Fingerprint is the idempotency_fingerprint of the BeginTx of a
	// Transaction with a key, or "" for none.
	Fingerprint   string `json:"fingerprint,omitempty"`
	KeyReuseProbe bool   `json:"key_reuse_probe,omitempty"`
	// Forced is the kind of a Transaction of the load whose client sends a
	// batch of the same worker after its first statements, so that the
	// batch commits while the Transaction runs, or "" for another request.
	Forced string `json:"forced,omitempty"`
	// CommitSteps is the number of the last statements of a Transaction
	// that its client sent in CommitTx.steps, or 0 for none. Ops takes it
	// from the end of the operation.
	CommitSteps int `json:"commit_steps,omitzero"`
	// ReadOnly says that a batch or a Transaction is read_only: it reads one
	// snapshot, records no read, and writes nothing.
	ReadOnly bool `json:"read_only,omitempty"`
	// DryRun says that a batch has dry_run: it runs its statements and
	// commits nothing.
	DryRun bool `json:"dry_run,omitempty"`
	// MinCatalogVersion is the value sent in the x-osmia-min-catalog-version
	// header, or "" when the request omits it.
	MinCatalogVersion string `json:"min_catalog_version,omitempty"`
	// PageChain identifies a multi-request Query pagination walk, or 0 for none.
	PageChain int `json:"page_chain,omitzero"`
	// PageProbe says that the request intentionally sends an invalid or
	// mismatched page_token expecting INVALID_VALUE.
	PageProbe bool `json:"page_probe,omitempty"`
	// BitmapMemProbe says that the request intentionally exercises bitmap
	// combination over the 64 MiB statement_memory limit expecting
	// SIZE_LIMIT_EXCEEDED with limit=statement_memory.
	BitmapMemProbe bool `json:"bitmap_mem_probe,omitempty"`
	// RedriveProbe says that the batch REDRIVEs the events of a DLQ after
	// writes just under the limit of the writes of a transaction, expecting
	// TX_TOO_LARGE with limit=writes.
	RedriveProbe bool `json:"redrive_probe,omitempty"`
	// Steps are the statements of a batch, the one statement of a Query, or
	// the statements that a Transaction sent. A Transaction decides each
	// statement after the results of the statements before it, so the start
	// of a Transaction in the history has no statements, and Ops puts them in
	// from their own events.
	Steps []Step `json:"steps,omitempty"`
	// Emits are the events of a batch that the harness emits with an EMIT
	// statement of each, after the statements of Steps.
	Emits []Emit `json:"emits,omitempty"`
	// Settlements settle deliveries of the Consumers with the writes of a
	// batch, with an ACK, NAK, or TERM statement of each after the EMIT
	// statements of Emits.
	Settlements []Settlement `json:"settlements,omitempty"`
	// Straddle is the kind of a Transaction of the load that runs across a
	// change of a definition, which its client sends after its first
	// statements, or "" for another request.
	Straddle string `json:"straddle,omitempty"`
	// Planned says that the request is one of the worker of the changes of
	// the definitions, other than its Transactions across a change.
	// FailsWith is the reason of the error with which such a request fails
	// by its plan, or "" for a request that succeeds after the requests of
	// that worker before it succeeded.
	Planned   bool   `json:"planned,omitempty"`
	FailsWith string `json:"fails_with,omitempty"`
}

// DefaultTTL is the TTL of the record of an idempotency key whose request
// leaves out idempotency_ttl.
const DefaultTTL = time.Hour

// TTL returns the TTL of the record of the idempotency key of r.
func (r *Request) TTL() time.Duration {
	if r.TTLSeconds == 0 {
		return DefaultTTL
	}
	return time.Duration(r.TTLSeconds) * time.Second
}

// IsKeyReuseProbe reports whether r intentionally reuses an idempotency key
// with different content, TTL, or method expecting IDEMPOTENCY_KEY_REUSED.
func (r *Request) IsKeyReuseProbe() bool {
	return r != nil && (r.KeyReuseProbe || (!r.Planned && r.FailsWith == reasons.IdempotencyKeyReused.Reason()))
}

// Emit is an event to the Stream Stream, which a batch emits with an EMIT
// statement. OrderingKey is "" for an event without an ordering key.
// VisibleAt and VisibleAfter, a period in microseconds, at most one of which
// is not nil, are its visibility. Name is "" for an event without a name,
// and IgnoreConflict says ON CONFLICT IGNORE.
type Emit struct {
	Stream         string            `json:"stream"`
	Type           string            `json:"type"`
	OrderingKey    string            `json:"ordering_key,omitempty"`
	Headers        map[string]string `json:"headers,omitempty"`
	Payload        []byte            `json:"payload,omitempty"`
	VisibleAt      *time.Time        `json:"visible_at,omitempty"`
	VisibleAfter   *int64            `json:"visible_after_micros,omitempty"`
	Name           string            `json:"name,omitempty"`
	IgnoreConflict bool              `json:"ignore_conflict,omitempty"`
}

// The actions of a settlement of a delivery: of a settlement statement of a
// batch, of a settlement that a worker sends in a batch of its own, and of
// an extension that it sends with Extend.
const (
	SettleAck    = "ack"
	SettleNak    = "nak"
	SettleTerm   = "term"
	SettleDefer  = "defer"
	SettleExtend = "extend"
	// SettleExtendScheduled is an extension of a scheduled event of the
	// Stream or the Queue Target with Extend.
	SettleExtendScheduled = "extend_scheduled"
)

// Settlement is a settlement statement of a batch, or a settlement or an
// extension that a worker sends on its own: the action Action on the
// delivery of the receipt Receipt of the Consumer or the Queue Target.
// DelayMicros is the DELAY of a NAK or a DEFER in microseconds, or nil for
// none, which a DEFER takes as 0. Tenant is the tenant ref of the delivery of
// a settlement that a worker sends on its own, which names the partition of
// its request.
type Settlement struct {
	Receipt     string `json:"receipt"`
	Action      string `json:"action"`
	Target      string `json:"target"`
	DelayMicros *int64 `json:"delay_micros,omitempty"`
	Tenant      string `json:"tenant,omitempty"`
}

// EmitResult is what the server answered for an event that a request
// emitted: its event ID, in the standard form of a UUID, its sequence
// number, and its receipt, or "" for an event without visibility. Ignored
// says that ON CONFLICT IGNORE emitted no event, which then has no other
// field.
type EmitResult struct {
	EventID string `json:"event_id"`
	Seq     uint64 `json:"seq"`
	Ignored bool   `json:"ignored,omitempty"`
	Receipt string `json:"receipt,omitempty"`
}

// Page directions for paginated steps.
const (
	PageForward  = "forward"
	PageBackward = "backward"
)

// Step is one statement of a request, with its parameters, its optional
// pagination, and its optional assert.
type Step struct {
	SQL       string  `json:"sql"`
	Params    []Value `json:"params,omitempty"`
	PageSize  uint32  `json:"page_size,omitzero"`
	PageToken string  `json:"page_token,omitempty"`
	PageDir   string  `json:"page_dir,omitempty"`
	Assert    *Assert `json:"assert,omitempty"`
}

// Assert is the assert of a statement: the count of its result is N, at
// least N, or at most N, as Kind says.
type Assert struct {
	Kind string `json:"kind"`
	N    uint64 `json:"n"`
}

// The kinds of an Assert.
const (
	AssertEq  = "eq"
	AssertMin = "min"
	AssertMax = "max"
)

// Holds reports whether count passes a.
func (a *Assert) Holds(count uint64) bool {
	switch a.Kind {
	case AssertEq:
		return count == a.N
	case AssertMin:
		return count >= a.N
	}
	return count <= a.N
}

// Response is the answer of a server to a request that succeeded, or the
// results that a Transaction got before its end.
type Response struct {
	// Results holds the result of each statement of a batch, in the order of
	// the statements, the one result of a Query, or the result of each
	// statement of a Transaction that the server answered.
	Results []StepResult `json:"results"`
	// Replayed says that the server returned the first response of the
	// idempotency key of the request, and ran nothing. A replayed
	// Transaction has no results.
	Replayed bool `json:"replayed,omitempty"`
	// CatalogVersion holds the x-osmia-catalog-version response header
	// returned by a committed DDL request, or "".
	CatalogVersion string `json:"catalog_version,omitempty"`
	// Emits holds what the server gave the Emits of a batch, in their
	// order.
	Emits []EmitResult `json:"emits,omitempty"`
}

// StepResult is the result of one statement.
type StepResult struct {
	Count         uint64    `json:"count"`
	Columns       []Column  `json:"columns,omitempty"`
	Rows          [][]Value `json:"rows,omitempty"`
	NextPageToken string    `json:"next_page_token,omitempty"`
	PrevPageToken string    `json:"prev_page_token,omitempty"`
	// RowErrors holds the input rows that ON ROW ERROR SKIP skipped, and
	// ReturnedRowIndices the input row of each row of Rows.
	RowErrors          []RowError `json:"row_errors,omitempty"`
	ReturnedRowIndices []uint32   `json:"returned_row_indices,omitempty"`
}

// RowError is the failure of one input row that ON ROW ERROR SKIP skipped.
type RowError struct {
	RowIndex uint32            `json:"row_index"`
	Reason   string            `json:"reason"`
	Message  string            `json:"message,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// Column is a column of a result: its name and the text of its type.
type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}
