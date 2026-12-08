package harness

import (
	"encoding/json/v2"
	"fmt"
	"slices"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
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
	// Tenant is the tenant ID of the transaction or of the Query, or ""
	// for none.
	Tenant string `json:"tenant,omitempty"`
	// Key is the idempotency key of a batch or of a Transaction, or "" for
	// none, and TTLSeconds its idempotency_ttl in seconds, or 0 when the
	// request leaves it out. KeyReuseProbe says that the request intentionally
	// reuses an idempotency key with different content, TTL, or method
	// expecting IDEMPOTENCY_KEY_REUSED.
	Key           string `json:"key,omitempty"`
	TTLSeconds    int64  `json:"ttl_seconds,omitzero"`
	KeyReuseProbe bool   `json:"key_reuse_probe,omitempty"`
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
	// Appends are the structured AppendBatch elements of a batch, which
	// append their rows after the statements of the batch. BadRow, when it
	// is not nil, is the row of one of them that breaks a rule, so that the
	// batch fails.
	Appends []AppendBatch `json:"appends,omitempty"`
	BadRow  *BadRow       `json:"bad_row,omitempty"`
	// PercentileProbe says that the request intentionally keeps values of
	// percentile over the 64 MiB statement_memory limit, expecting
	// SIZE_LIMIT_EXCEEDED with limit=statement_memory.
	PercentileProbe bool `json:"percentile_probe,omitempty"`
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
	// Emits are the structured EmitMutations of a batch, which the batch
	// emits after the events of its statements.
	Emits []Emit `json:"emits,omitempty"`
	// Settlements are the structured Settlements of a batch, which settle
	// deliveries of the Consumers with the writes of the batch
	// (consumerload.go).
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

// Emit is a structured EmitMutation: an event to the Stream Stream. Tenant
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

// The actions of a settlement of a delivery, of a structured Settlement and
// of an action of Settle.
const (
	SettleAck    = "ack"
	SettleNak    = "nak"
	SettleTerm   = "term"
	SettleExtend = "extend"
)

// Settlement is a structured Settlement of a batch, or an action of Settle:
// the action Action on the delivery of the receipt Receipt. DelayMicros is
// the DELAY of a NAK in microseconds, or nil for none.
type Settlement struct {
	Receipt     string `json:"receipt"`
	Action      string `json:"action"`
	DelayMicros *int64 `json:"delay_micros,omitempty"`
}

// protoSettlements returns the structured Settlements of settlements. Only
// an ACK, a NAK, and a TERM go in a batch.
func protoSettlements(settlements []Settlement) ([]*osmiav1.Settlement, error) {
	out := make([]*osmiav1.Settlement, len(settlements))
	for i, s := range settlements {
		m := &osmiav1.Settlement{Receipt: s.Receipt}
		switch s.Action {
		case SettleAck:
			m.Action = &osmiav1.Settlement_Ack{Ack: &osmiav1.Ack{}}
		case SettleNak:
			m.Action = &osmiav1.Settlement_Nak{Nak: &osmiav1.Nak{Delay: protoDelay(s.DelayMicros)}}
		case SettleTerm:
			m.Action = &osmiav1.Settlement_Term{Term: &osmiav1.Term{}}
		default:
			return nil, fmt.Errorf("a structured Settlement has the action %q, which a batch does not take", s.Action)
		}
		out[i] = m
	}
	return out, nil
}

// protoSettleActions returns the actions of Settle of actions.
func protoSettleActions(actions []Settlement) ([]*osmiav1.SettleAction, error) {
	out := make([]*osmiav1.SettleAction, len(actions))
	for i, s := range actions {
		m := &osmiav1.SettleAction{Receipt: s.Receipt}
		switch s.Action {
		case SettleAck:
			m.Action = &osmiav1.SettleAction_Ack{Ack: &osmiav1.Ack{}}
		case SettleNak:
			m.Action = &osmiav1.SettleAction_Nak{Nak: &osmiav1.Nak{Delay: protoDelay(s.DelayMicros)}}
		case SettleTerm:
			m.Action = &osmiav1.SettleAction_Term{Term: &osmiav1.Term{}}
		case SettleExtend:
			m.Action = &osmiav1.SettleAction_Extend{Extend: &osmiav1.Extend{}}
		default:
			return nil, fmt.Errorf("an action of Settle has the action %q, which the harness does not send", s.Action)
		}
		out[i] = m
	}
	return out, nil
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

// protoEmits returns the EmitMutations of emits.
func protoEmits(emits []Emit) []*osmiav1.EmitMutation {
	out := make([]*osmiav1.EmitMutation, len(emits))
	for i, e := range emits {
		m := &osmiav1.EmitMutation{Stream: e.Stream, Type: e.Type, OrderingKey: e.OrderingKey, Headers: e.Headers, Payload: e.Payload, Name: e.Name}
		switch {
		case e.VisibleAt != nil:
			m.Visibility = &osmiav1.EmitMutation_VisibleAt{VisibleAt: timestamppb.New(*e.VisibleAt)}
		case e.VisibleAfter != nil:
			m.Visibility = &osmiav1.EmitMutation_VisibleAfter{VisibleAfter: durationpb.New(time.Duration(*e.VisibleAfter) * time.Microsecond)}
		}
		if e.IgnoreConflict {
			m.OnConflict = osmiav1.EmitMutation_ON_CONFLICT_IGNORE
		}
		out[i] = m
	}
	return out
}

// emitResults returns what the server gave each event of results.
func emitResults(results []*osmiav1.EmitResult) []EmitResult {
	var out []EmitResult
	for _, r := range results {
		out = append(out, EmitResult{EventID: r.GetEventId(), Seq: r.GetSeq(), Ignored: r.GetIgnored(), Receipt: r.GetReceipt()})
	}
	return out
}

// Page directions for paginated steps.
const (
	PageForward  = "forward"
	PageBackward = "backward"
)

// Step is one statement of a request, with its parameters and optional pagination.
type Step struct {
	SQL       string  `json:"sql"`
	Params    []Value `json:"params,omitempty"`
	PageSize  uint32  `json:"page_size,omitzero"`
	PageToken string  `json:"page_token,omitempty"`
	PageDir   string  `json:"page_dir,omitempty"`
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
	// AppendCounts holds the count of the rows of each AppendBatch of a
	// batch, in the order of the appends.
	AppendCounts []uint64 `json:"append_counts,omitempty"`
	// CatalogVersion holds the x-osmia-catalog-version response header
	// returned by a committed DDL request, or "".
	CatalogVersion string `json:"catalog_version,omitempty"`
	// Emits holds what the server gave the structured EmitMutations of a
	// batch, in their order, or each event of a Transaction that committed,
	// in the order of its statements.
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
