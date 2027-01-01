// Package admission owns the pure, I/O-free request admission state machine
// ordering incoming caller authorization, tenant fence verification, and
// recorded idempotency-key replay or conflict checks.
//
// # Invariants
//
//   - Decide, BeforeFenceStep, and Finish are pure O(1) value functions that
//     perform no I/O, allocate no goroutines, and mutate no shared state.
//   - CurrentFence represents only the current tenant fence compared against
//     the request token; its zero value matches neither fenced nor unfenced
//     states and fails closed.
//   - ProbeAlways is the zero value of Probe so every caller probes incoming
//     authorization and fence unless explicitly opting into ProbeRecordedOnly
//     (ExecuteCatalogTx only).
//   - Finish returns KeyReused as a distinct Decision variant from Refuse so
//     the coordinator preserves retry-conflict accounting.
//   - ReplayAuthOutcome dispatches via a sealed visitor with no unreachable
//     fallback path.
package admission

import (
	"crypto/sha256"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
)

// ReplayAuthOutcome is the sealed outcome of verifying a caller against a
// valid recorded idempotency entry. I/O, snapshot, and internal errors are
// returned separately as error.
//
//sumtype:decl
type ReplayAuthOutcome interface {
	replayAuthOutcome()
	accept(replayAuthVisitor)
}

type replayAuthVisitor interface {
	allowed()
	unauth(error)
	denied(error)
}

type replayAuthAllowed struct{}
type replayAuthUnauth struct{ err error }
type replayAuthDenied struct{ err error }

func (replayAuthAllowed) replayAuthOutcome() {}
func (replayAuthUnauth) replayAuthOutcome()  {}
func (replayAuthDenied) replayAuthOutcome()  {}

func (replayAuthAllowed) accept(v replayAuthVisitor)  { v.allowed() }
func (a replayAuthUnauth) accept(v replayAuthVisitor) { v.unauth(a.err) }
func (d replayAuthDenied) accept(v replayAuthVisitor) { v.denied(d.err) }

// ReplayAuthAllowed reports that the caller may replay the recorded entry.
func ReplayAuthAllowed() ReplayAuthOutcome { return replayAuthAllowed{} }

// ReplayAuthUnauth reports that live credential verification failed.
func ReplayAuthUnauth(err error) ReplayAuthOutcome { return replayAuthUnauth{err: err} }

// ReplayAuthDenied reports that the caller lacks permission for the record.
func ReplayAuthDenied(err error) ReplayAuthOutcome { return replayAuthDenied{err: err} }

// ReplayAuthCases handles every ReplayAuthOutcome variant.
//
//exhaustruct:enforce
type ReplayAuthCases[R any] struct {
	Allowed func() R
	Unauth  func(error) R
	Denied  func(error) R
}

type replayAuthMatcher[R any] struct {
	cases ReplayAuthCases[R]
	out   R
}

func (m *replayAuthMatcher[R]) allowed()       { m.out = m.cases.Allowed() }
func (m *replayAuthMatcher[R]) unauth(e error) { m.out = m.cases.Unauth(e) }
func (m *replayAuthMatcher[R]) denied(e error) { m.out = m.cases.Denied(e) }

// MatchReplayAuth dispatches exhaustively over o.
func MatchReplayAuth[R any](o ReplayAuthOutcome, c ReplayAuthCases[R]) R {
	m := &replayAuthMatcher[R]{cases: c}
	o.accept(m)
	return m.out
}

// ErrRecordedReplayDenied returns the generic PERMISSION_DENIED error returned
// when a caller lacks permission for a recorded idempotency key without
// exposing recorded object or key metadata.
func ErrRecordedReplayDenied() error {
	return dberr.NewMsg(reasons.PermissionDenied, dberr.Const("credential lacks permission for the recorded idempotency key"))
}

// KeyLookup is the sealed outcome of peeking an idempotency key without
// recording an OCC read.
//
//sumtype:decl
type KeyLookup interface{ keyLookup() }

// NoRecord indicates no valid or expired record exists (including keyless
// requests and corrupt records treated as absent).
type NoRecord struct{}

// Expired indicates an expired record occupying RawLen bytes exists.
type Expired struct{ RawLen int }

// Recorded indicates a valid unexpired record exists with SameRequest and
// replay authorization outcome Auth.
type Recorded struct {
	Record      idempotency.Record
	SameRequest bool
	Auth        ReplayAuthOutcome
}

func (NoRecord) keyLookup() {}
func (Expired) keyLookup()  {}
func (Recorded) keyLookup() {}

type fenceMode uint8

const (
	fenceInvalid fenceMode = iota
	fenceNoTenant
	fenceUnfenced
	fenceActive
)

// CurrentFence represents only the current tenant fence compared against the
// incoming request's fence_token digest, never a fence transition.
type CurrentFence struct {
	mode  fenceMode
	cur   [sha256.Size]byte
	token fencetoken.Digest
}

// NoTenant returns a CurrentFence for requests without a tenant.
func NoTenant() CurrentFence {
	return CurrentFence{mode: fenceNoTenant}
}

// Unfenced returns a CurrentFence for a tenant that is not currently fenced.
func Unfenced(token fencetoken.Digest) CurrentFence {
	return CurrentFence{mode: fenceUnfenced, token: token}
}

// Fenced returns a CurrentFence for a tenant fenced with digest cur.
func Fenced(cur [sha256.Size]byte, token fencetoken.Digest) CurrentFence {
	return CurrentFence{mode: fenceActive, cur: cur, token: token}
}

func (f CurrentFence) matchesCurrent() bool {
	switch f.mode {
	case fenceNoTenant:
		return true
	case fenceUnfenced:
		return !f.token.Has()
	case fenceActive:
		return f.token.Has() && f.cur == f.token.Sum()
	case fenceInvalid:
		return false
	default:
		return false
	}
}

// Probe controls whether NoRecord and Expired skip upfront probing because
// per-step execution authorizes every step.
type Probe int

const (
	// ProbeAlways probes incoming authorization and fence even without a valid
	// recorded key. It is the zero-value safe default for all non-catalog
	// entries including all StartJob paths.
	ProbeAlways Probe = iota
	// ProbeRecordedOnly skips upfront probing on NoRecord and Expired. It is
	// used solely by ExecuteCatalogTx.
	ProbeRecordedOnly
)

// Decision is the sealed output of Decide, BeforeFenceStep, and Finish.
//
//sumtype:decl
type Decision interface{ decision() }

// NeedProbe instructs the caller to proceed to the next admission stage.
type NeedProbe struct{}

// Refuse terminates admission with Err.
type Refuse struct{ Err error }

// KeyReused terminates admission with an IDEMPOTENCY_KEY_REUSED conflict on
// Record for incoming RPC kind Kind.
type KeyReused struct {
	Record idempotency.Record
	Kind   idempotency.RecordKind
}

// Replay instructs the caller to replay Record's cached response.
type Replay struct{ Record idempotency.Record }

// Run instructs the caller to execute the request, replacing ReplacedBytes of
// an expired idempotency record when positive.
type Run struct{ ReplacedBytes int64 }

func (NeedProbe) decision() {}
func (Refuse) decision()    {}
func (KeyReused) decision() {}
func (Replay) decision()    {}
func (Run) decision()       {}

func isReplayAuthAllowed(o ReplayAuthOutcome) bool {
	return MatchReplayAuth(o, ReplayAuthCases[bool]{
		Allowed: func() bool { return true },
		Unauth:  func(error) bool { return false },
		Denied:  func(error) bool { return false },
	})
}

func replayAuthUnauthErr(o ReplayAuthOutcome) error {
	return MatchReplayAuth(o, ReplayAuthCases[error]{
		Allowed: func() error { return nil },
		Unauth:  func(err error) error { return err },
		Denied:  func(error) error { return nil },
	})
}

func replayAuthAnyErr(o ReplayAuthOutcome) error {
	return MatchReplayAuth(o, ReplayAuthCases[error]{
		Allowed: func() error { return nil },
		Unauth:  func(err error) error { return err },
		Denied:  func(err error) error { return err },
	})
}

func unfenceReplayException(rec Recorded, f CurrentFence) bool {
	return f.mode == fenceUnfenced &&
		f.token.Has() &&
		rec.Record.FencedBy(f.token) &&
		isReplayAuthAllowed(rec.Auth)
}

// Decide evaluates the fast pre-probe admission step before incoming statement
// binding or fence execution.
func Decide(key KeyLookup, f CurrentFence, p Probe) Decision {
	switch k := key.(type) {
	case Recorded:
		if uerr := replayAuthUnauthErr(k.Auth); uerr != nil {
			return Refuse{Err: uerr}
		}
		if k.SameRequest && isReplayAuthAllowed(k.Auth) && (f.matchesCurrent() || unfenceReplayException(k, f)) {
			return Replay{Record: k.Record}
		}
		return NeedProbe{}
	case NoRecord:
		if p == ProbeRecordedOnly {
			return Run{ReplacedBytes: 0}
		}
		return NeedProbe{}
	case Expired:
		if p == ProbeRecordedOnly {
			return Run{ReplacedBytes: int64(k.RawLen)}
		}
		return NeedProbe{}
	default:
		return Refuse{Err: dberr.Internal(fmt.Errorf("unknown admission key lookup %T", key))}
	}
}

// BeforeFenceStep runs after incoming authorization and probing and before
// executing a leading FENCE TENANT step. When an unfenced tenant receives a
// mismatched request carrying the same fence_token digest as an allowed
// recorded entry, it short-circuits before executing the leading fence step.
func BeforeFenceStep(key KeyLookup, f CurrentFence, kind idempotency.RecordKind, bindErr error) Decision {
	rec, ok := key.(Recorded)
	if !ok || rec.SameRequest || !unfenceReplayException(rec, f) {
		return NeedProbe{}
	}
	if bindErr != nil {
		return Refuse{Err: bindErr}
	}
	return KeyReused{Record: rec.Record, Kind: kind}
}

// Finish evaluates the final admission outcome after incoming authorization,
// probing, and fence transition evaluation. fenceErr must already be mapped to
// the public API error.
func Finish(key KeyLookup, fenceErr error, kind idempotency.RecordKind, bindErr error) Decision {
	if fenceErr != nil {
		return Refuse{Err: fenceErr}
	}
	switch k := key.(type) {
	case Recorded:
		if !k.SameRequest && bindErr != nil {
			return Refuse{Err: bindErr}
		}
		if rerr := replayAuthAnyErr(k.Auth); rerr != nil {
			return Refuse{Err: rerr}
		}
		if !k.SameRequest {
			return KeyReused{Record: k.Record, Kind: kind}
		}
		return Replay{Record: k.Record}
	case Expired:
		return Run{ReplacedBytes: int64(k.RawLen)}
	case NoRecord:
		return Run{ReplacedBytes: 0}
	default:
		return Refuse{Err: dberr.Internal(fmt.Errorf("unknown admission key lookup %T", key))}
	}
}
