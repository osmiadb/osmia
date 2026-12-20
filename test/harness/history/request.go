package history

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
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

// Request is a request that an operation sent to a server. Its Body is one
// of ExecuteTxRequest, QueryRequest, or TransactionRequest.
type Request struct {
	EntryPoint string
	// Life is the life of the server that got the request, from 0.
	Life int
	// Tenant is the tenant of the transaction or of the Query, as a tenant
	// ref: the tenant ID for the tenant type of the load, and <type>/<id>
	// for another tenant type. None means no tenant.
	Tenant opt.Val[string]
	// FenceToken is the fence_token of the request, or None.
	FenceToken opt.Val[string]
	// MinCatalogVersion is the value sent in the x-osmia-min-catalog-version
	// header, or None when the request omits it.
	MinCatalogVersion opt.Val[string]
	// Planned says that the request is one of the worker of the changes of
	// the definitions, other than its Transactions across a change.
	// FailsWith is the reason of the error with which such a request fails
	// by its plan, or None for a request that succeeds after the requests of
	// that worker before it succeeded.
	Planned   bool
	FailsWith opt.Val[string]
	Body      RequestBody
}

// RequestBody is the sealed set of per-method payloads of a Request:
// ExecuteTxRequest, QueryRequest, or TransactionRequest.
type RequestBody interface {
	accept(requestBodyVisitor)
}

// RequestBodyCases holds one function for each RequestBody variant.
// exhaustruct fails on a literal that leaves out a variant, so every caller
// of Match handles every method.
//
//exhaustruct:enforce
type RequestBodyCases[R any] struct {
	ExecuteTx   func(ExecuteTxRequest) R
	Query       func(QueryRequest) R
	Transaction func(TransactionRequest) R
}

type requestBodyVisitor interface {
	executeTx(ExecuteTxRequest)
	query(QueryRequest)
	transaction(TransactionRequest)
}

type requestBodyMatcher[R any] struct {
	cases RequestBodyCases[R]
	out   R
}

func (m *requestBodyMatcher[R]) executeTx(b ExecuteTxRequest)     { m.out = m.cases.ExecuteTx(b) }
func (m *requestBodyMatcher[R]) query(b QueryRequest)             { m.out = m.cases.Query(b) }
func (m *requestBodyMatcher[R]) transaction(b TransactionRequest) { m.out = m.cases.Transaction(b) }

// Match runs the case of c for the variant held in r.Body.
func (r Request) Match[R any](c RequestBodyCases[R]) R {
	m := &requestBodyMatcher[R]{cases: c}
	r.Body.accept(m)
	return m.out
}

// ExecuteTxRequest is the method-specific payload of an ExecuteTx batch.
type ExecuteTxRequest struct {
	// Key is the idempotency key of the batch, or None. TTLSeconds is its
	// idempotency_ttl in seconds, or None when the request leaves it out.
	// KeyReuseProbe says that the request intentionally reuses an
	// idempotency key expecting IDEMPOTENCY_KEY_REUSED.
	Key           opt.Val[string]
	TTLSeconds    opt.Val[int64]
	KeyReuseProbe bool
	// ReadOnly says that the batch is read_only: it reads one snapshot,
	// records no read, and writes nothing.
	ReadOnly bool
	// DryRun says that the batch has dry_run: it runs its statements and
	// commits nothing.
	DryRun bool
	// RedriveProbe says that the batch REDRIVEs the events of a DLQ after
	// writes just under the limit of the writes of a transaction, expecting
	// TX_TOO_LARGE with limit=writes.
	RedriveProbe bool
	// Steps are the statements of the batch.
	Steps []Step
	// Emits are the events of the batch that the harness emits with an EMIT
	// statement of each, after the statements of Steps.
	Emits []Emit
	// Settlements settle deliveries of the Consumers with the writes of the
	// batch, after the EMIT statements of Emits.
	Settlements []Settlement
}

func (b ExecuteTxRequest) accept(v requestBodyVisitor) { v.executeTx(b) }

// QueryRequest is the method-specific payload of a Query request.
type QueryRequest struct {
	// Step is the single statement of the Query.
	Step Step
	// PageChain identifies a multi-request Query pagination walk, or None.
	PageChain opt.Val[int]
	// PageProbe says that the request intentionally sends an invalid or
	// mismatched page_token expecting INVALID_VALUE.
	PageProbe bool
	// BitmapMemProbe says that the request intentionally exercises bitmap
	// combination over the 64 MiB statement_memory limit expecting
	// SIZE_LIMIT_EXCEEDED with limit=statement_memory.
	BitmapMemProbe bool
}

func (b QueryRequest) accept(v requestBodyVisitor) { v.query(b) }

// TransactionRequest is the method-specific payload of an interactive
// Transaction request.
type TransactionRequest struct {
	// Key is the idempotency key of the Transaction, or None. TTLSeconds is
	// its idempotency_ttl in seconds, or None when the request leaves it
	// out. Fingerprint is the idempotency_fingerprint of BeginTx, or None.
	// KeyReuseProbe says that the request intentionally reuses an
	// idempotency key expecting IDEMPOTENCY_KEY_REUSED.
	Key           opt.Val[string]
	TTLSeconds    opt.Val[int64]
	Fingerprint   opt.Val[string]
	KeyReuseProbe bool
	// ReadOnly says that the Transaction is read_only: it reads one
	// snapshot, records no read, and writes nothing.
	ReadOnly bool
	// FenceRace is the kind of a Transaction whose client sends a change
	// of the fence of its tenant after its first statements, or None.
	FenceRace opt.Val[string]
	// Forced is the kind of a Transaction whose client sends a batch of the
	// same worker after its first statements, so that the batch commits
	// while the Transaction runs, or None.
	Forced opt.Val[string]
	// Straddle is the kind of a Transaction that runs across a change of a
	// definition, which its client sends after its first statements, or
	// None.
	Straddle opt.Val[string]
	// CommitSteps is the number of the last statements of the Transaction
	// that its client sent in CommitTx.steps, or 0 for none. Ops takes it
	// from the end event of the operation.
	CommitSteps int
	// Steps are the statements that the Transaction sent. A Transaction
	// decides each statement after the results of the statements before it,
	// so the start event in the history has no statements, and Ops puts
	// them in from their own StepEvent events.
	Steps []Step
}

func (b TransactionRequest) accept(v requestBodyVisitor) { v.transaction(b) }

// DefaultTTL is the TTL of the record of an idempotency key whose request
// leaves out idempotency_ttl.
const DefaultTTL = time.Hour

// Method returns the RPC method name of r.
func (r Request) Method() string {
	return r.Match(RequestBodyCases[string]{
		ExecuteTx:   func(ExecuteTxRequest) string { return MethodExecuteTx },
		Query:       func(QueryRequest) string { return MethodQuery },
		Transaction: func(TransactionRequest) string { return MethodTransaction },
	})
}

// Steps returns the statements carried by r. A Query returns a single-element
// slice holding its Step.
func (r Request) Steps() []Step {
	return r.Match(RequestBodyCases[[]Step]{
		ExecuteTx:   func(b ExecuteTxRequest) []Step { return b.Steps },
		Query:       func(b QueryRequest) []Step { return []Step{b.Step} },
		Transaction: func(b TransactionRequest) []Step { return b.Steps },
	})
}

// WithSteps returns a copy of r with its statements replaced by steps. For a
// Query, steps must have length 1.
func (r Request) WithSteps(steps []Step) (Request, error) {
	var err error
	r.Body = r.Match(RequestBodyCases[RequestBody]{
		ExecuteTx: func(b ExecuteTxRequest) RequestBody {
			b.Steps = slices.Clone(steps)
			return b
		},
		Query: func(b QueryRequest) RequestBody {
			if len(steps) != 1 {
				err = fmt.Errorf("a Query has %d statements, want 1", len(steps))
				return b
			}
			b.Step = steps[0]
			return b
		},
		Transaction: func(b TransactionRequest) RequestBody {
			b.Steps = slices.Clone(steps)
			return b
		},
	})
	if err != nil {
		return Request{}, err
	}
	return r, nil
}

// TTL returns the TTL of the record of the idempotency key of r.
func (r Request) TTL() time.Duration {
	return r.Match(RequestBodyCases[time.Duration]{
		ExecuteTx: func(b ExecuteTxRequest) time.Duration {
			if sec, ok := b.TTLSeconds.Get(); ok && sec != 0 {
				return time.Duration(sec) * time.Second
			}
			return DefaultTTL
		},
		Query: func(QueryRequest) time.Duration { return DefaultTTL },
		Transaction: func(b TransactionRequest) time.Duration {
			if sec, ok := b.TTLSeconds.Get(); ok && sec != 0 {
				return time.Duration(sec) * time.Second
			}
			return DefaultTTL
		},
	})
}

// IsKeyReuseProbe reports whether r intentionally reuses an idempotency key
// with different content, TTL, or method expecting IDEMPOTENCY_KEY_REUSED.
func (r *Request) IsKeyReuseProbe() bool {
	if r == nil {
		return false
	}
	failsWith, hasFail := r.FailsWith.Get()
	plannedReuse := !r.Planned && hasFail && failsWith == reasons.IdempotencyKeyReused.Reason()
	return r.Match(RequestBodyCases[bool]{
		ExecuteTx:   func(b ExecuteTxRequest) bool { return b.KeyReuseProbe || plannedReuse },
		Query:       func(QueryRequest) bool { return false },
		Transaction: func(b TransactionRequest) bool { return b.KeyReuseProbe || plannedReuse },
	})
}

// Key returns the idempotency key of r, or None for a Query or a request
// without a key.
func (r Request) Key() opt.Val[string] {
	return r.Match(RequestBodyCases[opt.Val[string]]{
		ExecuteTx:   func(b ExecuteTxRequest) opt.Val[string] { return b.Key },
		Query:       func(QueryRequest) opt.Val[string] { return opt.None[string]() },
		Transaction: func(b TransactionRequest) opt.Val[string] { return b.Key },
	})
}

// ReadOnly reports whether r is a read_only batch or Transaction.
func (r Request) ReadOnly() bool {
	return r.Match(RequestBodyCases[bool]{
		ExecuteTx:   func(b ExecuteTxRequest) bool { return b.ReadOnly },
		Query:       func(QueryRequest) bool { return false },
		Transaction: func(b TransactionRequest) bool { return b.ReadOnly },
	})
}

// ExecuteTx returns the ExecuteTx payload of r and true when r is an ExecuteTx.
func (r Request) ExecuteTx() (ExecuteTxRequest, bool) {
	type res struct {
		b  ExecuteTxRequest
		ok bool
	}
	got := r.Match(RequestBodyCases[res]{
		ExecuteTx:   func(b ExecuteTxRequest) res { return res{b: b, ok: true} },
		Query:       func(QueryRequest) res { return res{} },
		Transaction: func(TransactionRequest) res { return res{} },
	})
	return got.b, got.ok
}

// Query returns the Query payload of r and true when r is a Query.
func (r Request) Query() (QueryRequest, bool) {
	type res struct {
		b  QueryRequest
		ok bool
	}
	got := r.Match(RequestBodyCases[res]{
		ExecuteTx:   func(ExecuteTxRequest) res { return res{} },
		Query:       func(b QueryRequest) res { return res{b: b, ok: true} },
		Transaction: func(TransactionRequest) res { return res{} },
	})
	return got.b, got.ok
}

// Transaction returns the Transaction payload of r and true when r is a
// Transaction.
func (r Request) Transaction() (TransactionRequest, bool) {
	type res struct {
		b  TransactionRequest
		ok bool
	}
	got := r.Match(RequestBodyCases[res]{
		ExecuteTx:   func(ExecuteTxRequest) res { return res{} },
		Query:       func(QueryRequest) res { return res{} },
		Transaction: func(b TransactionRequest) res { return res{b: b, ok: true} },
	})
	return got.b, got.ok
}

type requestCommonWire struct {
	Method            string          `json:"method"`
	EntryPoint        string          `json:"entry_point"`
	Life              int             `json:"life"`
	Tenant            opt.Val[string] `json:"tenant,omitzero"`
	FenceToken        opt.Val[string] `json:"fence_token,omitzero"`
	MinCatalogVersion opt.Val[string] `json:"min_catalog_version,omitzero"`
	Planned           bool            `json:"planned,omitzero"`
	FailsWith         opt.Val[string] `json:"fails_with,omitzero"`
}

type executeTxRequestWire struct {
	requestCommonWire
	Key           opt.Val[string] `json:"key,omitzero"`
	TTLSeconds    opt.Val[int64]  `json:"ttl_seconds,omitzero"`
	KeyReuseProbe bool            `json:"key_reuse_probe,omitzero"`
	ReadOnly      bool            `json:"read_only,omitzero"`
	DryRun        bool            `json:"dry_run,omitzero"`
	RedriveProbe  bool            `json:"redrive_probe,omitzero"`
	Steps         []Step          `json:"steps,omitempty"`
	Emits         []Emit          `json:"emits,omitempty"`
	Settlements   []Settlement    `json:"settlements,omitempty"`
}

type queryRequestWire struct {
	requestCommonWire
	Step           Step         `json:"step"`
	PageChain      opt.Val[int] `json:"page_chain,omitzero"`
	PageProbe      bool         `json:"page_probe,omitzero"`
	BitmapMemProbe bool         `json:"bitmap_mem_probe,omitzero"`
}

type transactionRequestWire struct {
	requestCommonWire
	Key           opt.Val[string] `json:"key,omitzero"`
	TTLSeconds    opt.Val[int64]  `json:"ttl_seconds,omitzero"`
	Fingerprint   opt.Val[string] `json:"fingerprint,omitzero"`
	KeyReuseProbe bool            `json:"key_reuse_probe,omitzero"`
	ReadOnly      bool            `json:"read_only,omitzero"`
	FenceRace     opt.Val[string] `json:"fence_race,omitzero"`
	Forced        opt.Val[string] `json:"forced,omitzero"`
	Straddle      opt.Val[string] `json:"straddle,omitzero"`
	CommitSteps   int             `json:"commit_steps,omitzero"`
	Steps         []Step          `json:"steps,omitempty"`
}

func (r Request) commonWire(method string) requestCommonWire {
	return requestCommonWire{
		Method:            method,
		EntryPoint:        r.EntryPoint,
		Life:              r.Life,
		Tenant:            r.Tenant,
		FenceToken:        r.FenceToken,
		MinCatalogVersion: r.MinCatalogVersion,
		Planned:           r.Planned,
		FailsWith:         r.FailsWith,
	}
}

func (w requestCommonWire) toRequest(body RequestBody) Request {
	return Request{
		EntryPoint:        w.EntryPoint,
		Life:              w.Life,
		Tenant:            w.Tenant,
		FenceToken:        w.FenceToken,
		MinCatalogVersion: w.MinCatalogVersion,
		Planned:           w.Planned,
		FailsWith:         w.FailsWith,
		Body:              body,
	}
}

// MarshalJSON encodes r as a flat JSON object tagged by "method".
func (r Request) MarshalJSON() ([]byte, error) {
	if r.Body == nil {
		return nil, errors.New("request has no body")
	}
	return r.Match(RequestBodyCases[func() ([]byte, error)]{
		ExecuteTx: func(b ExecuteTxRequest) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(executeTxRequestWire{
					requestCommonWire: r.commonWire(MethodExecuteTx),
					Key:               b.Key,
					TTLSeconds:        b.TTLSeconds,
					KeyReuseProbe:     b.KeyReuseProbe,
					ReadOnly:          b.ReadOnly,
					DryRun:            b.DryRun,
					RedriveProbe:      b.RedriveProbe,
					Steps:             b.Steps,
					Emits:             b.Emits,
					Settlements:       b.Settlements,
				})
			}
		},
		Query: func(b QueryRequest) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(queryRequestWire{
					requestCommonWire: r.commonWire(MethodQuery),
					Step:              b.Step,
					PageChain:         b.PageChain,
					PageProbe:         b.PageProbe,
					BitmapMemProbe:    b.BitmapMemProbe,
				})
			}
		},
		Transaction: func(b TransactionRequest) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(transactionRequestWire{
					requestCommonWire: r.commonWire(MethodTransaction),
					Key:               b.Key,
					TTLSeconds:        b.TTLSeconds,
					Fingerprint:       b.Fingerprint,
					KeyReuseProbe:     b.KeyReuseProbe,
					ReadOnly:          b.ReadOnly,
					FenceRace:         b.FenceRace,
					Forced:            b.Forced,
					Straddle:          b.Straddle,
					CommitSteps:       b.CommitSteps,
					Steps:             b.Steps,
				})
			}
		},
	})()
}

// UnmarshalJSON decodes a JSON object written by MarshalJSON, rejecting
// unknown members and members belonging to another request method.
func (r *Request) UnmarshalJSON(data []byte) error {
	var head struct {
		Method string `json:"method"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return err
	}
	switch head.Method {
	case MethodExecuteTx:
		var w executeTxRequestWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		*r = w.toRequest(ExecuteTxRequest{
			Key:           w.Key,
			TTLSeconds:    w.TTLSeconds,
			KeyReuseProbe: w.KeyReuseProbe,
			ReadOnly:      w.ReadOnly,
			DryRun:        w.DryRun,
			RedriveProbe:  w.RedriveProbe,
			Steps:         w.Steps,
			Emits:         w.Emits,
			Settlements:   w.Settlements,
		})
		return nil
	case MethodQuery:
		var w queryRequestWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		*r = w.toRequest(QueryRequest{
			Step:           w.Step,
			PageChain:      w.PageChain,
			PageProbe:      w.PageProbe,
			BitmapMemProbe: w.BitmapMemProbe,
		})
		return nil
	case MethodTransaction:
		var w transactionRequestWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		*r = w.toRequest(TransactionRequest{
			Key:           w.Key,
			TTLSeconds:    w.TTLSeconds,
			Fingerprint:   w.Fingerprint,
			KeyReuseProbe: w.KeyReuseProbe,
			ReadOnly:      w.ReadOnly,
			FenceRace:     w.FenceRace,
			Forced:        w.Forced,
			Straddle:      w.Straddle,
			CommitSteps:   w.CommitSteps,
			Steps:         w.Steps,
		})
		return nil
	default:
		return fmt.Errorf("request has unknown method %q; the methods are ExecuteTx, Query, and Transaction", head.Method)
	}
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
	SQL       string          `json:"sql"`
	Params    []Value         `json:"params,omitempty"`
	PageSize  uint32          `json:"page_size,omitzero"`
	PageToken string          `json:"page_token,omitempty"`
	PageDir   string          `json:"page_dir,omitempty"`
	Assert    opt.Val[Assert] `json:"assert,omitzero"`
}

// CountBound is a constant condition on one count axis of a statement: actual
// equals N, is at least N, or is at most N, as Op says.
type CountBound struct {
	Op string `json:"op"`
	N  uint64 `json:"n"`
}

// Assert is the assert of a statement on matched_count and/or changed_count.
// At least one of Matched and Changed must be set.
type Assert struct {
	Matched opt.Val[CountBound] `json:"matched,omitzero"`
	Changed opt.Val[CountBound] `json:"changed,omitzero"`
}

// The operators of a CountBound.
const (
	AssertEq  = "eq"
	AssertMin = "min"
	AssertMax = "max"
)

func validBoundOp(op string) bool {
	return op == AssertEq || op == AssertMin || op == AssertMax
}

// Holds reports whether count passes b.
func (b CountBound) Holds(count uint64) bool {
	switch b.Op {
	case AssertEq:
		return count == b.N
	case AssertMin:
		return count >= b.N
	case AssertMax:
		return count <= b.N
	}
	return false
}

// MarshalJSON validates a and encodes its fixed axes.
func (a Assert) MarshalJSON() ([]byte, error) {
	if !a.Matched.IsSome() && !a.Changed.IsSome() {
		return nil, errors.New("assert has neither matched nor changed")
	}
	if m, ok := a.Matched.Get(); ok && !validBoundOp(m.Op) {
		return nil, fmt.Errorf("assert matched has invalid op %q", m.Op)
	}
	if ch, ok := a.Changed.Get(); ok && !validBoundOp(ch.Op) {
		return nil, fmt.Errorf("assert changed has invalid op %q", ch.Op)
	}
	type assertWire struct {
		Matched opt.Val[CountBound] `json:"matched,omitzero"`
		Changed opt.Val[CountBound] `json:"changed,omitzero"`
	}
	return json.Marshal(assertWire(a))
}

// UnmarshalJSON decodes a fixed-axis Assert object, rejecting unknown fields,
// missing axes, missing op/n, null bounds, and invalid op values.
func (a *Assert) UnmarshalJSON(data []byte) error {
	var raw map[string]jsontext.Value
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if len(raw) == 0 {
		return errors.New("assert has neither matched nor changed")
	}
	type countBoundWire struct {
		Op string  `json:"op"`
		N  *uint64 `json:"n"`
	}
	decode := func(axis string, val jsontext.Value) (CountBound, error) {
		if bytes.Equal(bytes.TrimSpace(val), []byte("null")) {
			return CountBound{}, fmt.Errorf("assert %s cannot be null", axis)
		}
		var b countBoundWire
		if err := json.Unmarshal(val, &b, json.RejectUnknownMembers(true)); err != nil {
			return CountBound{}, err
		}
		if !validBoundOp(b.Op) {
			return CountBound{}, fmt.Errorf("assert %s has invalid op %q", axis, b.Op)
		}
		if b.N == nil {
			return CountBound{}, fmt.Errorf("assert %s is missing n", axis)
		}
		return CountBound{Op: b.Op, N: *b.N}, nil
	}
	var out Assert
	for k, v := range raw {
		switch k {
		case "matched":
			b, err := decode("matched", v)
			if err != nil {
				return err
			}
			out.Matched = opt.Some(b)
		case "changed":
			b, err := decode("changed", v)
			if err != nil {
				return err
			}
			out.Changed = opt.Some(b)
		default:
			return fmt.Errorf("assert has unknown field %q", k)
		}
	}
	*a = out
	return nil
}

// MatchedBound returns an Assert constraining only matched_count.
func MatchedBound(op string, n uint64) opt.Val[Assert] {
	return opt.Some(Assert{Matched: opt.Some(CountBound{Op: op, N: n})})
}

// ChangedBound returns an Assert constraining only changed_count.
func ChangedBound(op string, n uint64) opt.Val[Assert] {
	return opt.Some(Assert{Changed: opt.Some(CountBound{Op: op, N: n})})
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
	Replayed bool `json:"replayed,omitzero"`
	// CatalogVersion holds the x-osmia-catalog-version response header
	// returned by a committed DDL request, or "".
	CatalogVersion string `json:"catalog_version,omitempty"`
	// Emits holds what the server gave the Emits of a batch, in their
	// order.
	Emits []EmitResult `json:"emits,omitempty"`
}

// StepResult is the result of one statement.
type StepResult struct {
	MatchedCount  uint64    `json:"matched_count"`
	ChangedCount  uint64    `json:"changed_count"`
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
