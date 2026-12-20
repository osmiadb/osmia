package kvstage

// stepKind distinguishes the three outcomes of a Step.
type stepKind uint8

const (
	// stepMissing is the zero value so an uninitialized Step never claims
	// to hold a ready value.
	stepMissing stepKind = iota
	stepReady
	stepFault
)

// Abort represents a non-ready Step outcome: a preload miss or a fatal error.
// Its zero value is a preload miss.
type Abort struct {
	err error
}

// Err returns the fault error, or nil when the Abort is a preload miss.
func (a Abort) Err() error { return a.err }

// IsFault reports whether the Abort carries a fault error rather than a
// preload miss.
func (a Abort) IsFault() bool { return a.err != nil }

// Into converts a into a Step[Out] carrying the same miss or fault.
func (a Abort) Into[Out any]() Step[Out] {
	if a.err != nil {
		return Fault[Out](a.err)
	}
	return Missing[Out]()
}

// Step holds the outcome of one read or decision step: a ready value, a
// preload miss, or a fault error.
type Step[T any] struct {
	val  T
	err  error
	kind stepKind
}

// Ready returns a Step carrying v.
func Ready[T any](v T) Step[T] {
	return Step[T]{val: v, kind: stepReady}
}

// Missing returns a Step signaling that the run needs more preloaded state.
func Missing[T any]() Step[T] {
	return Step[T]{kind: stepMissing}
}

// Fault returns a Step carrying err. It panics when err is nil so a fault
// can never masquerade as a preload miss.
func Fault[T any](err error) Step[T] {
	if err == nil {
		// Precondition: callers pass a non-nil error so a fault never acts as a miss.
		panic("kvstage: Fault called with nil error")
	}
	return Step[T]{err: err, kind: stepFault}
}

// Unwrap returns (value, Abort{}, true) when s is ready, or
// (zero, abort, false) when s is a preload miss or a fault.
func (s Step[T]) Unwrap() (T, Abort, bool) {
	if s.kind == stepReady {
		return s.val, Abort{}, true
	}
	var zero T
	if s.kind == stepFault {
		return zero, Abort{err: s.err}, false
	}
	return zero, Abort{}, false
}

// PreloadGather accumulates preload misses across a batch of independent
// reads so every missing key is queued into Loads in one round, while
// preserving the first fault so a fault can never be masked as a miss. Its
// zero value is ready.
type PreloadGather struct {
	missing bool
	err     error
}

// Gather records the outcome of s into g. When s is ready it returns
// (value, Abort{}, true). When s is a preload miss it marks g missing and
// returns (zero, Abort{}, false) so the caller continues queueing remaining
// keys. When s is a fault it records err on g (if none is recorded yet) and
// returns (zero, abort, false) so the caller fails immediately.
func Gather[T any](g *PreloadGather, s Step[T]) (T, Abort, bool) {
	v, ab, ok := s.Unwrap()
	if ok {
		return v, Abort{}, true
	}
	if ab.IsFault() {
		if g.err == nil {
			g.err = ab.err
		}
		return v, ab, false
	}
	g.missing = true
	return v, ab, false
}

// Done returns Fault(err) if any gathered step faulted, Missing if any
// gathered step missed preload, or Ready(struct{}{}) when every step was
// ready.
func (g *PreloadGather) Done() Step[struct{}] {
	if g.err != nil {
		return Fault[struct{}](g.err)
	}
	if g.missing {
		return Missing[struct{}]()
	}
	return Ready(struct{}{})
}
