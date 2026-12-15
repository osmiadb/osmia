package harness

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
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
	// ref (tenantRef): the tenant ID for the tenant type h_tenant, and
	// <type>/<id> for another tenant type. It is "" for none.
	Tenant string `json:"tenant,omitempty"`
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
	// batch commits while the Transaction runs, or "" for another request:
	// ForcedOptionalOmitted or ForcedOptionalActive (txload.go).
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
	// statements of Emits (consumerload.go).
	Settlements []Settlement `json:"settlements,omitempty"`
	// Straddle is the kind of a Transaction of the load that runs across a
	// change of a definition, which its client sends after its first
	// statements, or "" for another request (alterload.go).
	Straddle string `json:"straddle,omitempty"`
	// Planned says that the request is one of the worker of the changes of
	// the definitions (alterload.go), other than its Transactions across a
	// change. FailsWith is the reason of the error with which such a request
	// fails by its plan, or "" for a request that succeeds after the
	// requests of that worker before it succeeded.
	Planned   bool   `json:"planned,omitempty"`
	FailsWith string `json:"fails_with,omitempty"`
}

// Emit is an event to the Stream Stream, which a batch emits with an EMIT
// statement. Tenant
// is "" for an event that names no tenant, and OrderingKey is "" for an
// event without an ordering key. VisibleAt and VisibleAfter, a period in
// microseconds, at most one of which is not nil, are its visibility. Name is "" for an event without a
// name, and IgnoreConflict says ON_CONFLICT_IGNORE.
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
// none, which a DEFER takes as 0. Tenant
// is the tenant ref (tenantRef) of the delivery of a settlement that a
// worker sends on its own, which names the partition of its request.
type Settlement struct {
	Receipt     string `json:"receipt"`
	Action      string `json:"action"`
	Target      string `json:"target"`
	DelayMicros *int64 `json:"delay_micros,omitempty"`
	Tenant      string `json:"tenant,omitempty"`
}

// settlementSteps returns the statements that settle the deliveries of
// settlements in a batch: ACK, NAK, DEFER, and TERM ON their targets. Only
// these go in a batch.
func settlementSteps(settlements []Settlement) ([]*osmiav1.SqlStep, error) {
	out := make([]*osmiav1.SqlStep, len(settlements))
	for i, s := range settlements {
		receipt := &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: s.Receipt}}
		step := &osmiav1.SqlStep{Params: map[string]*osmiav1.Value{"receipt": receipt}}
		on := " ON " + s.Target + " $receipt"
		switch s.Action {
		case SettleAck:
			step.Sql = "ACK" + on
		case SettleNak:
			step.Sql = "NAK" + on
			if d := protoDelay(s.DelayMicros); d != nil {
				step.Sql += " DELAY $delay"
				step.Params["delay"] = &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: d}}
			}
		case SettleDefer:
			step.Sql = "DEFER" + on + " DELAY $delay"
			d := protoDelay(s.DelayMicros)
			if d == nil {
				d = durationpb.New(0)
			}
			step.Params["delay"] = &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: d}}
		case SettleTerm:
			step.Sql = "TERM" + on
		default:
			return nil, fmt.Errorf("a settlement of a batch has the action %q, which a batch does not take", s.Action)
		}
		out[i] = step
	}
	return out, nil
}

// sendSettlement sends the settlement or the extension s on its own: an
// ACK, a NAK, a DEFER, or a TERM in a batch of the tenant of s, and an extension with
// Extend. It returns the error of the request.
func sendSettlement(ctx context.Context, db osmiav1connect.DatabaseServiceClient, s Settlement) error {
	switch s.Action {
	case SettleExtend:
		_, err := db.Extend(ctx, &osmiav1.ExtendRequest{Tenant: requestTenant(s.Tenant), Receipt: s.Receipt, Target: &osmiav1.ExtendRequest_Delivery{Delivery: s.Target}})
		return err
	case SettleExtendScheduled:
		_, err := db.Extend(ctx, &osmiav1.ExtendRequest{Tenant: requestTenant(s.Tenant), Receipt: s.Receipt, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: s.Target}})
		return err
	}
	steps, err := settlementSteps([]Settlement{s})
	if err != nil {
		return err
	}
	_, err = db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{Tenant: requestTenant(s.Tenant), Steps: steps})
	return err
}

// deliveryTenant returns the tenant ref of the delivery msg (tenantRef), or
// "" for an event with no tenant.
func deliveryTenant(msg *osmiav1.DeliveredMessage) string {
	tn := msg.GetTenant()
	if tn == nil {
		return ""
	}
	name := strings.TrimPrefix(tn.GetType(), "public.")
	if name == tenantTypeName {
		return tn.GetId()
	}
	return name + tenantRefSep + tn.GetId()
}

// protoDelay returns the DELAY of a NAK of micros microseconds, or nil for
// none.
func protoDelay(micros *int64) *durationpb.Duration {
	if micros == nil {
		return nil
	}
	return durationpb.New(time.Duration(*micros) * time.Microsecond)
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

// emitReturning is the RETURNING of the statement of an Emit, which gives
// its EmitResult.
const emitReturning = " RETURNING _event_id, _seq, _receipt"

// emitSteps returns the EMIT statement of each of emits, which returns the
// values of its EmitResult. A headers map with no entry gives no header, and
// an ordering key of NULL none, as an empty field of the Emit does.
func emitSteps(emits []Emit) []*osmiav1.SqlStep {
	str := func(v string) *osmiav1.Value { return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: v}} }
	out := make([]*osmiav1.SqlStep, len(emits))
	for i, e := range emits {
		headers := &osmiav1.MapValue{}
		for _, k := range slices.Sorted(maps.Keys(e.Headers)) {
			headers.Entries = append(headers.Entries, &osmiav1.MapEntry{Key: str(k), Value: str(e.Headers[k])})
		}
		orderingKey := &osmiav1.Value{Kind: &osmiav1.Value_Null{}}
		if e.OrderingKey != "" {
			orderingKey = str(e.OrderingKey)
		}
		params := map[string]*osmiav1.Value{
			"type":         str(e.Type),
			"ordering_key": orderingKey,
			"headers":      {Kind: &osmiav1.Value_MapValue{MapValue: headers}},
			"payload":      {Kind: &osmiav1.Value_BytesValue{BytesValue: e.Payload}},
		}
		sql := "EMIT INTO " + e.Stream + " (type, payload) VALUES ($type, $payload) ORDERING KEY $ordering_key HEADERS $headers"
		switch {
		case e.VisibleAt != nil:
			sql += " VISIBLE AT $visible_at"
			params["visible_at"] = &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: timestamppb.New(*e.VisibleAt)}}
		case e.VisibleAfter != nil:
			sql += " VISIBLE AFTER $visible_after"
			params["visible_after"] = &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: durationpb.New(time.Duration(*e.VisibleAfter) * time.Microsecond)}}
		}
		if e.Name != "" {
			sql += " NAMED $name"
			params["name"] = str(e.Name)
			if e.IgnoreConflict {
				sql += " ON CONFLICT IGNORE"
			}
		}
		out[i] = &osmiav1.SqlStep{Sql: sql + emitReturning, Params: params}
	}
	return out
}

// emitResultOf returns what the server gave the event of an Emit, in r, the
// result of its statement.
func emitResultOf(r *osmiav1.StepResult) EmitResult {
	rows := r.GetRows().GetRows()
	if len(rows) == 0 {
		return EmitResult{Ignored: true}
	}
	v := rows[0].GetValues()
	return EmitResult{EventID: v[0].GetUuidValue(), Seq: v[1].GetUint64Value(), Receipt: v[2].GetStringValue()}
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

// holds reports whether count passes a.
func (a *Assert) holds(count uint64) bool {
	switch a.Kind {
	case AssertEq:
		return count == a.N
	case AssertMin:
		return count >= a.N
	}
	return count <= a.N
}

// protoStep returns the statement st as a SqlStep of osmia.v1.
func protoStep(st Step) (*osmiav1.SqlStep, error) {
	params, err := protoParams(st.Params)
	if err != nil {
		return nil, err
	}
	out := &osmiav1.SqlStep{Sql: st.SQL, Params: params, PageSize: st.PageSize, PageToken: st.PageToken}
	if a := st.Assert; a != nil {
		switch a.Kind {
		case AssertEq:
			out.Assert = &osmiav1.Assertion{Condition: &osmiav1.Assertion_CountEq{CountEq: a.N}}
		case AssertMin:
			out.Assert = &osmiav1.Assertion{Condition: &osmiav1.Assertion_CountMin{CountMin: a.N}}
		case AssertMax:
			out.Assert = &osmiav1.Assertion{Condition: &osmiav1.Assertion_CountMax{CountMax: a.N}}
		default:
			return nil, fmt.Errorf("an assert of a statement has the kind %q", a.Kind)
		}
	}
	return out, nil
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

// defaultTTL is the TTL of the record of an idempotency key whose request
// leaves out idempotency_ttl.
const defaultTTL = time.Hour

// ttl returns the TTL of the record of the idempotency key of r.
func (r *Request) ttl() time.Duration {
	if r.TTLSeconds == 0 {
		return defaultTTL
	}
	return time.Duration(r.TTLSeconds) * time.Second
}

// isKeyReuseProbe reports whether r intentionally reuses an idempotency key
// with different content, TTL, or method expecting IDEMPOTENCY_KEY_REUSED.
func (r *Request) isKeyReuseProbe() bool {
	return r != nil && (r.KeyReuseProbe || (!r.Planned && r.FailsWith == reasons.IdempotencyKeyReused.Reason()))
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

// stepResultOf returns the result r of a statement of osmia.v1.
func stepResultOf(r *osmiav1.StepResult) (StepResult, error) {
	sr, err := resultOf(r.GetCount(), r.GetRows().GetColumns(), r.GetRows().GetRows())
	if err != nil {
		return StepResult{}, err
	}
	sr.NextPageToken = r.GetNextPageToken()
	sr.PrevPageToken = r.GetPrevPageToken()
	for _, re := range r.GetRowErrors() {
		sr.RowErrors = append(sr.RowErrors, RowError{RowIndex: re.GetRowIndex(), Reason: re.GetReason(), Message: re.GetMessage(), Metadata: re.GetMetadata()})
	}
	sr.ReturnedRowIndices = r.GetReturnedRowIndices()
	return sr, nil
}

// Column is a column of a result.
type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// resultOf returns the result of a statement of osmia.v1.
func resultOf(count uint64, cols []*osmiav1.Column, rows []*osmiav1.Row) (StepResult, error) {
	r := StepResult{Count: count}
	for _, c := range cols {
		r.Columns = append(r.Columns, Column{Name: c.GetName(), Type: c.GetType()})
	}
	for _, row := range rows {
		vs := make([]Value, len(row.GetValues()))
		for i, v := range row.GetValues() {
			var err error
			if vs[i], err = valueOfProto(v); err != nil {
				return StepResult{}, err
			}
		}
		r.Rows = append(r.Rows, vs)
	}
	return r, nil
}

// rowSet returns the rows as a sorted list of their texts, so that two
// results with the same rows in any order give equal lists.
func rowSet(rows [][]Value) []string {
	out := make([]string, len(rows))
	for i, row := range rows {
		out[i] = rowText(row)
	}
	slices.Sort(out)
	return out
}

// rowText returns the values of a row as a text: the JSON of the values,
// which the history also has.
func rowText(row []Value) string {
	b, err := json.Marshal(row)
	if err != nil {
		return fmt.Sprintf("<%v>", err)
	}
	return string(b)
}
