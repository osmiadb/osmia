package ext

// Wrap does not import internal/opt; optcheck skips its body and methods while
// still checking instantiated type arguments.
type Wrap[T any] struct{ V T }

type Plain struct{ N int }

func (p Plain) Self() *Plain { return &p }
