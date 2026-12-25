package history

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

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

// TokenGeneration identifies the credential generation presented by a caller.
type TokenGeneration uint64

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
	// TokenName is the authenticated static token name, or None.
	TokenName opt.Val[string]
	// TokenGen is the credential generation presented by the caller, or None.
	TokenGen opt.Val[TokenGeneration]
	// RoleNames are the roles held by the caller when the request ran.
	RoleNames []string
	// JWTCredential carries non-secret pre-send JWT metadata (never raw JWT strings).
	JWTCredential
	// Tag is the optional request tag sent with the RPC, or None.
	Tag opt.Val[string]
	// KillTargetUUID is the target query/transaction UUID sent by a KILL QUERY
	// request, recorded pre-send so crash-truncated histories preserve intent,
	// or None.
	KillTargetUUID opt.Val[string]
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
	Key        opt.Val[string]
	TTLSeconds opt.Val[int64]
	// Probe carries the sealed probe descriptor of the batch, or None for a
	// normal batch.
	Probe opt.Val[ExecuteTxProbe]
	// ReadOnly says that the batch is read_only: it reads one snapshot,
	// records no read, and writes nothing.
	ReadOnly bool
	// DryRun says that the batch has dry_run: it runs its statements and
	// commits nothing.
	DryRun bool
	// Steps are the statements of the batch.
	Steps []Step
	// Emits are the events of the batch that the harness emits with an EMIT
	// statement of each, after the statements of Steps.
	Emits []Emit
	// Settlements settle deliveries of the Consumers with the writes of the
	// batch, after the EMIT statements of Emits.
	Settlements []Settlement
	// CausalSettlements records ordered pre-send settlement event IDs for
	// _caused_by verification across Stream, Queue, Schedule, Outbox, and DLQ
	// even when a crash truncates the history before EndRequestEvent.
	CausalSettlements []CausalSettlement
	// CausalEmits records pre-send emit targets (Stream, Queue, Outbox, or DLQ)
	// in the batch so crash-truncated histories retain causal attribution
	// targets before EndRequestEvent.
	CausalEmits []CausalEmit
}

func (b ExecuteTxRequest) accept(v requestBodyVisitor) { v.executeTx(b) }

// QueryRequest is the method-specific payload of a Query request.
type QueryRequest struct {
	// Step is the single statement of the Query.
	Step Step
	// PageChain identifies a multi-request Query pagination walk, or None.
	PageChain opt.Val[int]
	// Probe carries the sealed probe descriptor of the Query, or None for a
	// normal read.
	Probe opt.Val[QueryProbe]
}

func (b QueryRequest) accept(v requestBodyVisitor) { v.query(b) }

// TransactionRequest is the method-specific payload of an interactive
// Transaction request.
type TransactionRequest struct {
	// Key is the idempotency key of the Transaction, or None. TTLSeconds is
	// its idempotency_ttl in seconds, or None when the request leaves it
	// out. Fingerprint is the idempotency_fingerprint of BeginTx, or None.
	Key         opt.Val[string]
	TTLSeconds  opt.Val[int64]
	Fingerprint opt.Val[string]
	// Probe carries the sealed probe descriptor of the Transaction, or None
	// for a normal transaction.
	Probe opt.Val[TransactionProbe]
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
	return r.Match(RequestBodyCases[bool]{
		ExecuteTx:   func(b ExecuteTxRequest) bool { return b.Probe == opt.Some(KeyReuseExecuteTxProbe()) },
		Query:       func(QueryRequest) bool { return false },
		Transaction: func(b TransactionRequest) bool { return b.Probe == opt.Some(KeyReuseTransactionProbe()) },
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
	Method     string                   `json:"method"`
	EntryPoint string                   `json:"entry_point"`
	Life       int                      `json:"life"`
	Tenant     opt.Val[string]          `json:"tenant,omitzero"`
	FenceToken opt.Val[string]          `json:"fence_token,omitzero"`
	TokenName  opt.Val[string]          `json:"token_name,omitzero"`
	TokenGen   opt.Val[TokenGeneration] `json:"token_gen,omitzero"`
	RoleNames  []string                 `json:"role_names,omitempty"`
	JWTCredential
	Tag               opt.Val[string] `json:"tag,omitzero"`
	KillTargetUUID    opt.Val[string] `json:"kill_target_uuid,omitzero"`
	MinCatalogVersion opt.Val[string] `json:"min_catalog_version,omitzero"`
	Planned           bool            `json:"planned,omitzero"`
	FailsWith         opt.Val[string] `json:"fails_with,omitzero"`
}

type executeTxRequestWire struct {
	requestCommonWire
	Key               opt.Val[string]         `json:"key,omitzero"`
	TTLSeconds        opt.Val[int64]          `json:"ttl_seconds,omitzero"`
	Probe             opt.Val[ExecuteTxProbe] `json:"probe,omitzero"`
	ReadOnly          bool                    `json:"read_only,omitzero"`
	DryRun            bool                    `json:"dry_run,omitzero"`
	Steps             []Step                  `json:"steps,omitempty"`
	Emits             []Emit                  `json:"emits,omitempty"`
	Settlements       []Settlement            `json:"settlements,omitempty"`
	CausalSettlements []CausalSettlement      `json:"causal_settlements,omitempty"`
	CausalEmits       []CausalEmit            `json:"causal_emits,omitempty"`
}

type queryRequestWire struct {
	requestCommonWire
	Step      Step                `json:"step"`
	PageChain opt.Val[int]        `json:"page_chain,omitzero"`
	Probe     opt.Val[QueryProbe] `json:"probe,omitzero"`
}

type transactionRequestWire struct {
	requestCommonWire
	Key         opt.Val[string]           `json:"key,omitzero"`
	TTLSeconds  opt.Val[int64]            `json:"ttl_seconds,omitzero"`
	Fingerprint opt.Val[string]           `json:"fingerprint,omitzero"`
	Probe       opt.Val[TransactionProbe] `json:"probe,omitzero"`
	ReadOnly    bool                      `json:"read_only,omitzero"`
	FenceRace   opt.Val[string]           `json:"fence_race,omitzero"`
	Forced      opt.Val[string]           `json:"forced,omitzero"`
	Straddle    opt.Val[string]           `json:"straddle,omitzero"`
	Steps       []Step                    `json:"steps,omitempty"`
}

func (r Request) commonWire(method string) requestCommonWire {
	return requestCommonWire{
		Method:            method,
		EntryPoint:        r.EntryPoint,
		Life:              r.Life,
		Tenant:            r.Tenant,
		FenceToken:        r.FenceToken,
		TokenName:         r.TokenName,
		TokenGen:          r.TokenGen,
		RoleNames:         r.RoleNames,
		JWTCredential:     r.JWTCredential,
		Tag:               r.Tag,
		KillTargetUUID:    r.KillTargetUUID,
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
		TokenName:         w.TokenName,
		TokenGen:          w.TokenGen,
		RoleNames:         w.RoleNames,
		JWTCredential:     w.JWTCredential,
		Tag:               w.Tag,
		KillTargetUUID:    w.KillTargetUUID,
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
					Probe:             b.Probe,
					ReadOnly:          b.ReadOnly,
					DryRun:            b.DryRun,
					Steps:             b.Steps,
					Emits:             b.Emits,
					Settlements:       b.Settlements,
					CausalSettlements: b.CausalSettlements,
					CausalEmits:       b.CausalEmits,
				}, json.Deterministic(true))
			}
		},
		Query: func(b QueryRequest) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(queryRequestWire{
					requestCommonWire: r.commonWire(MethodQuery),
					Step:              b.Step,
					PageChain:         b.PageChain,
					Probe:             b.Probe,
				}, json.Deterministic(true))
			}
		},
		Transaction: func(b TransactionRequest) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(transactionRequestWire{
					requestCommonWire: r.commonWire(MethodTransaction),
					Key:               b.Key,
					TTLSeconds:        b.TTLSeconds,
					Fingerprint:       b.Fingerprint,
					Probe:             b.Probe,
					ReadOnly:          b.ReadOnly,
					FenceRace:         b.FenceRace,
					Forced:            b.Forced,
					Straddle:          b.Straddle,
					Steps:             b.Steps,
				}, json.Deterministic(true))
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
			Key:               w.Key,
			TTLSeconds:        w.TTLSeconds,
			Probe:             w.Probe,
			ReadOnly:          w.ReadOnly,
			DryRun:            w.DryRun,
			Steps:             w.Steps,
			Emits:             w.Emits,
			Settlements:       w.Settlements,
			CausalSettlements: w.CausalSettlements,
			CausalEmits:       w.CausalEmits,
		})
		return nil
	case MethodQuery:
		var w queryRequestWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		*r = w.toRequest(QueryRequest{
			Step:      w.Step,
			PageChain: w.PageChain,
			Probe:     w.Probe,
		})
		return nil
	case MethodTransaction:
		var w transactionRequestWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		*r = w.toRequest(TransactionRequest{
			Key:         w.Key,
			TTLSeconds:  w.TTLSeconds,
			Fingerprint: w.Fingerprint,
			Probe:       w.Probe,
			ReadOnly:    w.ReadOnly,
			FenceRace:   w.FenceRace,
			Forced:      w.Forced,
			Straddle:    w.Straddle,
			Steps:       w.Steps,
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

// CausalSettlement records one pre-send settlement event ID in execution order
// so crash-truncated histories lacking EndRequestEvent retain expected
// _caused_by ordering and deduplication evidence.
type CausalSettlement struct {
	EventID string `json:"event_id"`
	Action  string `json:"action"`
	Target  string `json:"target"`
	Tenant  string `json:"tenant,omitempty"`
}

// CausalEmit kind discriminators for CausalEmit.Kind.
const (
	CausalEmitStream = "stream"
	CausalEmitQueue  = "queue"
	CausalEmitOutbox = "outbox"
	CausalEmitDLQ    = "dlq"
)

// CausalEmit records one pre-send emit target (Stream, Queue, Outbox, or DLQ)
// in a batch so crash-truncated histories lacking EndRequestEvent preserve
// expected _caused_by attribution targets.
type CausalEmit struct {
	Kind    string `json:"kind"`
	Target  string `json:"target"`
	Tenant  string `json:"tenant,omitempty"`
	Payload string `json:"payload,omitempty"`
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
// step_params bindings, its optional pagination, and its optional assert.
type Step struct {
	SQL        string             `json:"sql"`
	Params     []Value            `json:"params,omitempty"`
	StepParams map[string]StepRef `json:"step_params,omitempty"`
	PageSize   uint32             `json:"page_size,omitzero"`
	PageToken  string             `json:"page_token,omitempty"`
	PageDir    string             `json:"page_dir,omitempty"`
	Assert     opt.Val[Assert]    `json:"assert,omitzero"`
}

// StepRef binds one parameter of a step to a column or column tuple produced
// by an earlier step in the same execution scope.
type StepRef struct {
	Step       uint32
	Projection StepProjection
}

// StepProjection is the sealed set of projections for a StepRef: SingleColumn
// or RowSetColumns.
type StepProjection interface {
	accept(stepProjectionVisitor)
}

// StepProjectionCases holds one function for each StepProjection variant.
//
//exhaustruct:enforce
type StepProjectionCases[R any] struct {
	SingleColumn  func(SingleColumn) R
	RowSetColumns func(RowSetColumns) R
}

type stepProjectionVisitor interface {
	singleColumn(SingleColumn)
	rowSetColumns(RowSetColumns)
}

type stepProjectionMatcher[R any] struct {
	cases StepProjectionCases[R]
	out   R
}

func (m *stepProjectionMatcher[R]) singleColumn(p SingleColumn) { m.out = m.cases.SingleColumn(p) }
func (m *stepProjectionMatcher[R]) rowSetColumns(p RowSetColumns) {
	p.Names = slices.Clone(p.Names)
	m.out = m.cases.RowSetColumns(p)
}

// SingleColumn binds one column from an earlier step that must return 1 row.
type SingleColumn struct {
	Name string
}

func (p SingleColumn) accept(v stepProjectionVisitor) { v.singleColumn(p) }

// RowSetColumns binds one or more distinct columns across all 0..N rows of an
// earlier step as an Array.
type RowSetColumns struct {
	Names []string
}

func (p RowSetColumns) accept(v stepProjectionVisitor) { v.rowSetColumns(p) }

// SingleColumnRef returns a StepRef binding a single column from step.
func SingleColumnRef(step uint32, name string) StepRef {
	return StepRef{Step: step, Projection: SingleColumn{Name: name}}
}

// RowSetColumnsRef returns a StepRef binding one or more columns from step.
func RowSetColumnsRef(step uint32, names ...string) StepRef {
	return StepRef{Step: step, Projection: RowSetColumns{Names: slices.Clone(names)}}
}

// Match runs the handler in c matching r.Projection, passing a copy of
// RowSetColumns.Names so callers cannot mutate r.
func (r StepRef) Match[R any](c StepProjectionCases[R]) R {
	m := &stepProjectionMatcher[R]{cases: c}
	r.Projection.accept(m)
	return m.out
}

func validateColumnNames(names []string) error {
	if len(names) == 0 {
		return errors.New("step_ref columns must not be empty")
	}
	seen := make(map[string]struct{}, len(names))
	for i, name := range names {
		if name == "" {
			return fmt.Errorf("step_ref columns has an empty name at position %d", i+1)
		}
		if _, dup := seen[name]; dup {
			return fmt.Errorf("step_ref columns repeats column name %q", name)
		}
		seen[name] = struct{}{}
	}
	return nil
}

// MarshalJSON validates r and encodes it as {"step":..., "column":...} or
// {"step":..., "columns":[...]}.
func (r StepRef) MarshalJSON() ([]byte, error) {
	if r.Projection == nil {
		return nil, errors.New("step_ref has no projection")
	}
	return r.Match(StepProjectionCases[func() ([]byte, error)]{
		SingleColumn: func(p SingleColumn) func() ([]byte, error) {
			return func() ([]byte, error) {
				if p.Name == "" {
					return nil, errors.New("step_ref column must not be empty")
				}
				return json.Marshal(struct {
					Step   uint32 `json:"step"`
					Column string `json:"column"`
				}{Step: r.Step, Column: p.Name}, json.Deterministic(true))
			}
		},
		RowSetColumns: func(p RowSetColumns) func() ([]byte, error) {
			return func() ([]byte, error) {
				if err := validateColumnNames(p.Names); err != nil {
					return nil, err
				}
				return json.Marshal(struct {
					Step    uint32   `json:"step"`
					Columns []string `json:"columns"`
				}{Step: r.Step, Columns: p.Names}, json.Deterministic(true))
			}
		},
	})()
}

// UnmarshalJSON decodes a StepRef object, rejecting unknown fields, missing or
// null step, null/empty/duplicate projection fields, and objects with both or
// neither of column and columns.
func (r *StepRef) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return errors.New("step_ref cannot be null")
	}
	var raw map[string]jsontext.Value
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	var (
		step    *uint32
		hasCol  bool
		hasCols bool
		col     string
		cols    []string
	)
	for _, k := range slices.Sorted(maps.Keys(raw)) {
		v := raw[k]
		isNull := bytes.Equal(bytes.TrimSpace(v), []byte("null"))
		switch k {
		case "step":
			if isNull {
				return errors.New("step_ref step cannot be null")
			}
			var n uint32
			if err := json.Unmarshal(v, &n); err != nil {
				return err
			}
			step = &n
		case "column":
			if isNull {
				return errors.New("step_ref column cannot be null")
			}
			hasCol = true
			if err := json.Unmarshal(v, &col); err != nil {
				return err
			}
		case "columns":
			if isNull {
				return errors.New("step_ref columns cannot be null")
			}
			hasCols = true
			if err := json.Unmarshal(v, &cols); err != nil {
				return err
			}
		default:
			return fmt.Errorf("step_ref has unknown field %q", k)
		}
	}
	if step == nil {
		return errors.New("step_ref is missing step")
	}
	switch {
	case hasCol && hasCols:
		return errors.New("step_ref cannot have both column and columns")
	case !hasCol && !hasCols:
		return errors.New("step_ref must have either column or columns")
	case hasCol:
		if col == "" {
			return errors.New("step_ref column must not be empty")
		}
		*r = SingleColumnRef(*step, col)
		return nil
	default:
		if err := validateColumnNames(cols); err != nil {
			return err
		}
		*r = RowSetColumnsRef(*step, cols...)
		return nil
	}
}

// BoundTarget is the sealed set of target shapes for a CountBound:
// CountTarget, ParamTarget, or ParamLenTarget.
type BoundTarget interface {
	accept(boundTargetVisitor)
}

// BoundTargetCases holds one function for each BoundTarget variant.
//
//exhaustruct:enforce
type BoundTargetCases[R any] struct {
	Count    func(CountTarget) R
	Param    func(ParamTarget) R
	ParamLen func(ParamLenTarget) R
}

type boundTargetVisitor interface {
	count(CountTarget)
	param(ParamTarget)
	paramLen(ParamLenTarget)
}

type boundTargetMatcher[R any] struct {
	cases BoundTargetCases[R]
	out   R
}

func (m *boundTargetMatcher[R]) count(t CountTarget)       { m.out = m.cases.Count(t) }
func (m *boundTargetMatcher[R]) param(t ParamTarget)       { m.out = m.cases.Param(t) }
func (m *boundTargetMatcher[R]) paramLen(t ParamLenTarget) { m.out = m.cases.ParamLen(t) }

// CountTarget is a fixed non-negative count target.
type CountTarget struct {
	N uint64
}

func (t CountTarget) accept(v boundTargetVisitor) { v.count(t) }

// ParamTarget resolves its target from a non-negative INT64 or UINT64 parameter.
type ParamTarget struct {
	Name string
}

func (t ParamTarget) accept(v boundTargetVisitor) { v.param(t) }

// ParamLenTarget resolves its target from the length of an Array or Map parameter.
type ParamLenTarget struct {
	Name string
}

func (t ParamLenTarget) accept(v boundTargetVisitor) { v.paramLen(t) }

// CountBound is a condition on one count axis of a statement comparing the
// actual count against Target with Op.
type CountBound struct {
	Op     string
	Target BoundTarget
}

// Match runs the handler in c matching b.Target.
func (b CountBound) Match[R any](c BoundTargetCases[R]) R {
	m := &boundTargetMatcher[R]{cases: c}
	b.Target.accept(m)
	return m.out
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

// BoundHolds reports whether actual satisfies target under op.
func BoundHolds(op string, actual, target uint64) bool {
	switch op {
	case AssertEq:
		return actual == target
	case AssertMin:
		return actual >= target
	case AssertMax:
		return actual <= target
	}
	return false
}

// MarshalJSON validates b and encodes it with its single target field (n,
// param, or param_len).
func (b CountBound) MarshalJSON() ([]byte, error) {
	if !validBoundOp(b.Op) {
		return nil, fmt.Errorf("count_bound has invalid op %q", b.Op)
	}
	if b.Target == nil {
		return nil, errors.New("count_bound has no target")
	}
	return b.Match(BoundTargetCases[func() ([]byte, error)]{
		Count: func(t CountTarget) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(struct {
					Op string `json:"op"`
					N  uint64 `json:"n"`
				}{Op: b.Op, N: t.N}, json.Deterministic(true))
			}
		},
		Param: func(t ParamTarget) func() ([]byte, error) {
			return func() ([]byte, error) {
				if t.Name == "" {
					return nil, errors.New("count_bound param must not be empty")
				}
				return json.Marshal(struct {
					Op    string `json:"op"`
					Param string `json:"param"`
				}{Op: b.Op, Param: t.Name}, json.Deterministic(true))
			}
		},
		ParamLen: func(t ParamLenTarget) func() ([]byte, error) {
			return func() ([]byte, error) {
				if t.Name == "" {
					return nil, errors.New("count_bound param_len must not be empty")
				}
				return json.Marshal(struct {
					Op       string `json:"op"`
					ParamLen string `json:"param_len"`
				}{Op: b.Op, ParamLen: t.Name}, json.Deterministic(true))
			}
		},
	})()
}

// UnmarshalJSON decodes a CountBound object, rejecting unknown fields, missing
// or invalid op, null target values, empty parameter names, and missing or
// multiple targets.
func (b *CountBound) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return errors.New("count_bound cannot be null")
	}
	var raw map[string]jsontext.Value
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	var (
		op          string
		hasOp       bool
		targetCount int
		target      BoundTarget
	)
	for _, k := range slices.Sorted(maps.Keys(raw)) {
		v := raw[k]
		isNull := bytes.Equal(bytes.TrimSpace(v), []byte("null"))
		switch k {
		case "op":
			if isNull {
				return errors.New("count_bound op cannot be null")
			}
			hasOp = true
			if err := json.Unmarshal(v, &op); err != nil {
				return err
			}
		case "n":
			if isNull {
				return errors.New("count_bound n cannot be null")
			}
			var n uint64
			if err := json.Unmarshal(v, &n); err != nil {
				return err
			}
			targetCount++
			target = CountTarget{N: n}
		case "param":
			if isNull {
				return errors.New("count_bound param cannot be null")
			}
			var name string
			if err := json.Unmarshal(v, &name); err != nil {
				return err
			}
			if name == "" {
				return errors.New("count_bound param must not be empty")
			}
			targetCount++
			target = ParamTarget{Name: name}
		case "param_len":
			if isNull {
				return errors.New("count_bound param_len cannot be null")
			}
			var name string
			if err := json.Unmarshal(v, &name); err != nil {
				return err
			}
			if name == "" {
				return errors.New("count_bound param_len must not be empty")
			}
			targetCount++
			target = ParamLenTarget{Name: name}
		default:
			return fmt.Errorf("count_bound has unknown field %q", k)
		}
	}
	if !hasOp || !validBoundOp(op) {
		return fmt.Errorf("count_bound has invalid op %q", op)
	}
	if targetCount != 1 {
		return fmt.Errorf("count_bound must have exactly 1 of n, param, and param_len, got %d", targetCount)
	}
	*b = CountBound{Op: op, Target: target}
	return nil
}

// MarshalJSON validates a and encodes its axes.
func (a Assert) MarshalJSON() ([]byte, error) {
	if !a.Matched.IsSome() && !a.Changed.IsSome() {
		return nil, errors.New("assert has neither matched nor changed")
	}
	type assertWire struct {
		Matched opt.Val[CountBound] `json:"matched,omitzero"`
		Changed opt.Val[CountBound] `json:"changed,omitzero"`
	}
	return json.Marshal(assertWire(a), json.Deterministic(true))
}

// UnmarshalJSON decodes an Assert object, rejecting unknown fields, missing
// axes, null bounds, and invalid CountBound values.
func (a *Assert) UnmarshalJSON(data []byte) error {
	var raw map[string]jsontext.Value
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if len(raw) == 0 {
		return errors.New("assert has neither matched nor changed")
	}
	decode := func(axis string, val jsontext.Value) (CountBound, error) {
		if bytes.Equal(bytes.TrimSpace(val), []byte("null")) {
			return CountBound{}, fmt.Errorf("assert %s cannot be null", axis)
		}
		var b CountBound
		if err := json.Unmarshal(val, &b); err != nil {
			return CountBound{}, fmt.Errorf("assert %s: %w", axis, err)
		}
		return b, nil
	}
	var out Assert
	for _, k := range slices.Sorted(maps.Keys(raw)) {
		v := raw[k]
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

// MatchedBound returns an Assert constraining only matched_count to constant n.
func MatchedBound(op string, n uint64) opt.Val[Assert] {
	return opt.Some(Assert{Matched: opt.Some(CountBound{Op: op, Target: CountTarget{N: n}})})
}

// ChangedBound returns an Assert constraining only changed_count to constant n.
func ChangedBound(op string, n uint64) opt.Val[Assert] {
	return opt.Some(Assert{Changed: opt.Some(CountBound{Op: op, Target: CountTarget{N: n}})})
}

// MatchedParamBound returns an Assert constraining matched_count to $<name>.
func MatchedParamBound(op, name string) opt.Val[Assert] {
	return opt.Some(Assert{Matched: opt.Some(CountBound{Op: op, Target: ParamTarget{Name: name}})})
}

// ChangedParamBound returns an Assert constraining changed_count to $<name>.
func ChangedParamBound(op, name string) opt.Val[Assert] {
	return opt.Some(Assert{Changed: opt.Some(CountBound{Op: op, Target: ParamTarget{Name: name}})})
}

// MatchedParamLenBound returns an Assert constraining matched_count to len($<name>).
func MatchedParamLenBound(op, name string) opt.Val[Assert] {
	return opt.Some(Assert{Matched: opt.Some(CountBound{Op: op, Target: ParamLenTarget{Name: name}})})
}

// ChangedParamLenBound returns an Assert constraining changed_count to len($<name>).
func ChangedParamLenBound(op, name string) opt.Val[Assert] {
	return opt.Some(Assert{Changed: opt.Some(CountBound{Op: op, Target: ParamLenTarget{Name: name}})})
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
