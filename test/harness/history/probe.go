package history

import (
	"encoding/json/v2"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/opt"
)

// ExecuteTxProbe is the sealed probe descriptor for an ExecuteTxRequest. Its
// zero value is uninitialized and valid only as opt.None[ExecuteTxProbe]().
type ExecuteTxProbe struct {
	impl executeTxProbeImpl
}

type executeTxProbeImpl interface {
	accept(executeTxProbeVisitor)
}

// ExecuteTxProbeCases holds one function for each ExecuteTxProbe variant.
//
//exhaustruct:enforce
type ExecuteTxProbeCases[R any] struct {
	KeyReuse    func() R
	Redrive     func() R
	FoldPair    func() R
	Boundary    func() R
	Refusal     func() R
	StepRefusal func() R
}

type executeTxProbeVisitor interface {
	keyReuse()
	redrive()
	foldPair()
	boundary()
	refusal()
	stepRefusal()
}

type executeTxProbeMatcher[R any] struct {
	cases ExecuteTxProbeCases[R]
	out   R
}

func (m *executeTxProbeMatcher[R]) keyReuse()    { m.out = m.cases.KeyReuse() }
func (m *executeTxProbeMatcher[R]) redrive()     { m.out = m.cases.Redrive() }
func (m *executeTxProbeMatcher[R]) foldPair()    { m.out = m.cases.FoldPair() }
func (m *executeTxProbeMatcher[R]) boundary()    { m.out = m.cases.Boundary() }
func (m *executeTxProbeMatcher[R]) refusal()     { m.out = m.cases.Refusal() }
func (m *executeTxProbeMatcher[R]) stepRefusal() { m.out = m.cases.StepRefusal() }

type (
	execKeyReuseProbe    struct{}
	execRedriveProbe     struct{}
	execFoldPairProbe    struct{}
	execBoundaryProbe    struct{}
	execRefusalProbe     struct{}
	execStepRefusalProbe struct{}
)

func (execKeyReuseProbe) accept(v executeTxProbeVisitor)    { v.keyReuse() }
func (execRedriveProbe) accept(v executeTxProbeVisitor)     { v.redrive() }
func (execFoldPairProbe) accept(v executeTxProbeVisitor)    { v.foldPair() }
func (execBoundaryProbe) accept(v executeTxProbeVisitor)    { v.boundary() }
func (execRefusalProbe) accept(v executeTxProbeVisitor)     { v.refusal() }
func (execStepRefusalProbe) accept(v executeTxProbeVisitor) { v.stepRefusal() }

// KeyReuseExecuteTxProbe returns the ExecuteTx probe marking intentional
// idempotency-key reuse expecting IDEMPOTENCY_KEY_REUSED.
func KeyReuseExecuteTxProbe() ExecuteTxProbe { return ExecuteTxProbe{impl: execKeyReuseProbe{}} }

// RedriveExecuteTxProbe returns the ExecuteTx probe marking a REDRIVE near the
// transaction write limit expecting TX_TOO_LARGE with limit=writes.
func RedriveExecuteTxProbe() ExecuteTxProbe { return ExecuteTxProbe{impl: execRedriveProbe{}} }

// FoldPairExecuteTxProbe returns the ExecuteTx probe marking a two-step
// read-only batch comparing a tenant-folded link condition with its equivalent
// subquery form.
func FoldPairExecuteTxProbe() ExecuteTxProbe { return ExecuteTxProbe{impl: execFoldPairProbe{}} }

// BoundaryExecuteTxProbe returns the ExecuteTx probe marking an intentional
// boundary check expecting INVALID_REQUEST.
func BoundaryExecuteTxProbe() ExecuteTxProbe { return ExecuteTxProbe{impl: execBoundaryProbe{}} }

// RefusalExecuteTxProbe returns the ExecuteTx probe marking a static rule
// refusal expecting INVALID_REQUEST.
func RefusalExecuteTxProbe() ExecuteTxProbe { return ExecuteTxProbe{impl: execRefusalProbe{}} }

// StepRefusalExecuteTxProbe returns the ExecuteTx probe marking step_params or
// dynamic CountBound refusal semantics.
func StepRefusalExecuteTxProbe() ExecuteTxProbe {
	return ExecuteTxProbe{impl: execStepRefusalProbe{}}
}

// Match runs the case of c for p.
func (p ExecuteTxProbe) Match[R any](c ExecuteTxProbeCases[R]) R {
	m := &executeTxProbeMatcher[R]{cases: c}
	p.impl.accept(m)
	return m.out
}

const (
	wireProbeKeyReuse    = "key_reuse"
	wireProbeRedrive     = "redrive"
	wireProbeFoldPair    = "fold_pair"
	wireProbeBoundary    = "boundary"
	wireProbeRefusal     = "refusal"
	wireProbeStepRefusal = "step_refusal"
	wireProbePage        = "page"
	wireProbeBitmapMem   = "bitmap_mem"
	wireProbeLimit       = "limit"
)

// MarshalJSON encodes p as its closed wire tag string.
func (p ExecuteTxProbe) MarshalJSON() ([]byte, error) {
	if p.impl == nil {
		return nil, errors.New("execute_tx probe has no kind")
	}
	tag := p.Match(ExecuteTxProbeCases[string]{
		KeyReuse:    func() string { return wireProbeKeyReuse },
		Redrive:     func() string { return wireProbeRedrive },
		FoldPair:    func() string { return wireProbeFoldPair },
		Boundary:    func() string { return wireProbeBoundary },
		Refusal:     func() string { return wireProbeRefusal },
		StepRefusal: func() string { return wireProbeStepRefusal },
	})
	return json.Marshal(tag, json.Deterministic(true))
}

// UnmarshalJSON decodes a wire tag written by MarshalJSON, rejecting unknown
// probe kinds.
func (p *ExecuteTxProbe) UnmarshalJSON(data []byte) error {
	var tag string
	if err := json.Unmarshal(data, &tag); err != nil {
		return err
	}
	switch tag {
	case wireProbeKeyReuse:
		*p = KeyReuseExecuteTxProbe()
	case wireProbeRedrive:
		*p = RedriveExecuteTxProbe()
	case wireProbeFoldPair:
		*p = FoldPairExecuteTxProbe()
	case wireProbeBoundary:
		*p = BoundaryExecuteTxProbe()
	case wireProbeRefusal:
		*p = RefusalExecuteTxProbe()
	case wireProbeStepRefusal:
		*p = StepRefusalExecuteTxProbe()
	default:
		return fmt.Errorf("unknown execute_tx probe %q", tag)
	}
	return nil
}

// QueryProbe is the sealed probe descriptor for a QueryRequest. Its zero value
// is uninitialized and valid only as opt.None[QueryProbe]().
type QueryProbe struct {
	impl queryProbeImpl
}

type queryProbeImpl interface {
	accept(queryProbeVisitor)
}

// QueryProbeCases holds one function for each QueryProbe variant.
//
//exhaustruct:enforce
type QueryProbeCases[R any] struct {
	Page      func() R
	BitmapMem func() R
	Boundary  func() R
	Refusal   func() R
	Limit     func(limit string) R
}

type queryProbeVisitor interface {
	page()
	bitmapMem()
	boundary()
	refusal()
	limit(string)
}

type queryProbeMatcher[R any] struct {
	cases QueryProbeCases[R]
	out   R
}

func (m *queryProbeMatcher[R]) page()            { m.out = m.cases.Page() }
func (m *queryProbeMatcher[R]) bitmapMem()       { m.out = m.cases.BitmapMem() }
func (m *queryProbeMatcher[R]) boundary()        { m.out = m.cases.Boundary() }
func (m *queryProbeMatcher[R]) refusal()         { m.out = m.cases.Refusal() }
func (m *queryProbeMatcher[R]) limit(lim string) { m.out = m.cases.Limit(lim) }

type (
	queryPageProbe      struct{}
	queryBitmapMemProbe struct{}
	queryBoundaryProbe  struct{}
	queryRefusalProbe   struct{}
	queryLimitProbe     struct{ limit string }
)

func (queryPageProbe) accept(v queryProbeVisitor)      { v.page() }
func (queryBitmapMemProbe) accept(v queryProbeVisitor) { v.bitmapMem() }
func (queryBoundaryProbe) accept(v queryProbeVisitor)  { v.boundary() }
func (queryRefusalProbe) accept(v queryProbeVisitor)   { v.refusal() }
func (p queryLimitProbe) accept(v queryProbeVisitor)   { v.limit(p.limit) }

// PageQueryProbe returns the Query probe marking an invalid or mismatched
// page_token expecting INVALID_VALUE.
func PageQueryProbe() QueryProbe { return QueryProbe{impl: queryPageProbe{}} }

// BitmapMemQueryProbe returns the Query probe exercising bitmap combination
// over the 64 MiB statement_memory limit.
func BitmapMemQueryProbe() QueryProbe { return QueryProbe{impl: queryBitmapMemProbe{}} }

// BoundaryQueryProbe returns the Query probe marking an intentional boundary
// check expecting INVALID_REQUEST.
func BoundaryQueryProbe() QueryProbe { return QueryProbe{impl: queryBoundaryProbe{}} }

// RefusalQueryProbe returns the Query probe marking a static rule refusal
// expecting INVALID_REQUEST.
func RefusalQueryProbe() QueryProbe { return QueryProbe{impl: queryRefusalProbe{}} }

// LimitQueryProbe returns the Query probe expecting SIZE_LIMIT_EXCEEDED with
// metadata limit equal to limit.
func LimitQueryProbe(limit string) QueryProbe { return QueryProbe{impl: queryLimitProbe{limit: limit}} }

// Match runs the case of c for p.
func (p QueryProbe) Match[R any](c QueryProbeCases[R]) R {
	m := &queryProbeMatcher[R]{cases: c}
	p.impl.accept(m)
	return m.out
}

type queryProbeWire struct {
	Kind  string          `json:"kind"`
	Limit opt.Val[string] `json:"limit,omitzero"`
}

// MarshalJSON encodes p as a JSON object tagged by "kind" (with "limit" only
// for LimitQueryProbe).
func (p QueryProbe) MarshalJSON() ([]byte, error) {
	if p.impl == nil {
		return nil, errors.New("query probe has no kind")
	}
	var err error
	wire := p.Match(QueryProbeCases[queryProbeWire]{
		Page:      func() queryProbeWire { return queryProbeWire{Kind: wireProbePage} },
		BitmapMem: func() queryProbeWire { return queryProbeWire{Kind: wireProbeBitmapMem} },
		Boundary:  func() queryProbeWire { return queryProbeWire{Kind: wireProbeBoundary} },
		Refusal:   func() queryProbeWire { return queryProbeWire{Kind: wireProbeRefusal} },
		Limit: func(lim string) queryProbeWire {
			if lim == "" {
				err = errors.New("limit query probe has empty limit")
			}
			return queryProbeWire{Kind: wireProbeLimit, Limit: opt.Some(lim)}
		},
	})
	if err != nil {
		return nil, err
	}
	return json.Marshal(wire, json.Deterministic(true))
}

// UnmarshalJSON decodes a query probe JSON object written by MarshalJSON,
// rejecting unknown fields, unknown kinds, missing limit on limit probes, and
// unexpected limit on other probes.
func (p *QueryProbe) UnmarshalJSON(data []byte) error {
	var w queryProbeWire
	if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
		return err
	}
	switch w.Kind {
	case wireProbePage:
		if w.Limit.IsSome() {
			return errors.New("page query probe must not set limit")
		}
		*p = PageQueryProbe()
	case wireProbeBitmapMem:
		if w.Limit.IsSome() {
			return errors.New("bitmap_mem query probe must not set limit")
		}
		*p = BitmapMemQueryProbe()
	case wireProbeBoundary:
		if w.Limit.IsSome() {
			return errors.New("boundary query probe must not set limit")
		}
		*p = BoundaryQueryProbe()
	case wireProbeRefusal:
		if w.Limit.IsSome() {
			return errors.New("refusal query probe must not set limit")
		}
		*p = RefusalQueryProbe()
	case wireProbeLimit:
		lim, ok := w.Limit.Get()
		if !ok || lim == "" {
			return errors.New("limit query probe requires a non-empty limit")
		}
		*p = LimitQueryProbe(lim)
	default:
		return fmt.Errorf("unknown query probe kind %q", w.Kind)
	}
	return nil
}

// TransactionProbe is the sealed probe descriptor for a TransactionRequest.
// Its zero value is uninitialized and valid only as
// opt.None[TransactionProbe]().
type TransactionProbe struct {
	impl transactionProbeImpl
}

type transactionProbeImpl interface {
	accept(transactionProbeVisitor)
}

// TransactionProbeCases holds one function for each TransactionProbe variant.
//
//exhaustruct:enforce
type TransactionProbeCases[R any] struct {
	KeyReuse    func() R
	StepRefusal func() R
}

type transactionProbeVisitor interface {
	keyReuse()
	stepRefusal()
}

type transactionProbeMatcher[R any] struct {
	cases TransactionProbeCases[R]
	out   R
}

func (m *transactionProbeMatcher[R]) keyReuse()    { m.out = m.cases.KeyReuse() }
func (m *transactionProbeMatcher[R]) stepRefusal() { m.out = m.cases.StepRefusal() }

type (
	txKeyReuseProbe    struct{}
	txStepRefusalProbe struct{}
)

func (txKeyReuseProbe) accept(v transactionProbeVisitor)    { v.keyReuse() }
func (txStepRefusalProbe) accept(v transactionProbeVisitor) { v.stepRefusal() }

// KeyReuseTransactionProbe returns the Transaction probe marking intentional
// idempotency-key reuse expecting IDEMPOTENCY_KEY_REUSED.
func KeyReuseTransactionProbe() TransactionProbe { return TransactionProbe{impl: txKeyReuseProbe{}} }

// StepRefusalTransactionProbe returns the Transaction probe marking
// step_params or dynamic CountBound refusal semantics.
func StepRefusalTransactionProbe() TransactionProbe {
	return TransactionProbe{impl: txStepRefusalProbe{}}
}

// Match runs the case of c for p.
func (p TransactionProbe) Match[R any](c TransactionProbeCases[R]) R {
	m := &transactionProbeMatcher[R]{cases: c}
	p.impl.accept(m)
	return m.out
}

// MarshalJSON encodes p as its closed wire tag string.
func (p TransactionProbe) MarshalJSON() ([]byte, error) {
	if p.impl == nil {
		return nil, errors.New("transaction probe has no kind")
	}
	tag := p.Match(TransactionProbeCases[string]{
		KeyReuse:    func() string { return wireProbeKeyReuse },
		StepRefusal: func() string { return wireProbeStepRefusal },
	})
	return json.Marshal(tag, json.Deterministic(true))
}

// UnmarshalJSON decodes a wire tag written by MarshalJSON, rejecting unknown
// probe kinds.
func (p *TransactionProbe) UnmarshalJSON(data []byte) error {
	var tag string
	if err := json.Unmarshal(data, &tag); err != nil {
		return err
	}
	switch tag {
	case wireProbeKeyReuse:
		*p = KeyReuseTransactionProbe()
	case wireProbeStepRefusal:
		*p = StepRefusalTransactionProbe()
	default:
		return fmt.Errorf("unknown transaction probe %q", tag)
	}
	return nil
}
