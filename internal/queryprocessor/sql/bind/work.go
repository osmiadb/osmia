package bind

// The work of an evaluation.
//
// The account of a statement checks its limits after a fixed amount of
// work: that the request was not canceled, and that the transaction has not
// held its snapshot past its limit. The loops of the executor count a turn
// for each row, with the bytes of the row. The evaluation of one row can take
// much longer than that: a step whose time grows with the size of its
// values, or faster. So the evaluations count their work in the same
// account, through Env.Work, and stop with the error that it returns.
//
// A step whose time grows with the size of its values, such as lower or a
// comparison of two strings, counts that size when it runs: the sum of the
// lengths that types.Value.Len gives. A loop whose time can grow faster than
// the size of its values counts each turn, or each batch of turns: the match
// of LIKE, the comparisons of the objects and the arrays of json_contains,
// and the comparisons in a lookup of has_any and has_all. A step of a fixed
// time counts nothing, and neither does a loop over the operands of an
// expression: the statement bounds their number. A step smaller than
// smallStep accumulates its size plus smallStepBase on Env and flushes to
// Env.Work.Pass once the accumulated total reaches smallStep. Every copied Env
// for a sequential nested query level starts via CopyForChild and returns its
// remaining smallWork to the parent via Absorb on exit, including on error.
//
// So the work of an evaluation between two checks is the fixed amount of
// work of the account, the accumulated small steps before a flush, the
// steps of a fixed time, and the loops over the operands, which the
// statement bounds, and the walks of the nested parts of the values, which
// the sizes of the values bound.

// Work counts the work of the evaluations of a statement.
type Work interface {
	// Pass counts one step that handles size bytes. After a fixed amount
	// of work, it checks that the request of the statement was not
	// canceled, and that its transaction has not held its snapshot past
	// its limit. It returns the error that ends the statement, such as
	// SNAPSHOT_EXPIRED, and keeps returning it.
	Pass(size int) error
	// RecordComputedValue records the size in bytes of an accepted computed
	// value on the statement account.
	RecordComputedValue(size int)
}

// smallStep is the size under which steps accumulate on Env before calling
// env.Work.Pass. Each small step adds smallStepBase bytes of fixed overhead
// on top of its value size so repeated tiny steps flush within a bounded
// number of evaluations.
const (
	smallStep     = 1 << 10
	smallStepBase = 64
)

// Step counts in env.Work a step of an evaluation whose time grows with n,
// the size of its values. Steps under smallStep accumulate n + smallStepBase
// on env and flush to env.Work.Pass once the accumulated total reaches
// smallStep. Non-positive n counts as 0.
func (env *Env) Step(n int) error {
	if n < smallStep {
		env.smallWork += max(n, 0) + smallStepBase
		if env.smallWork < smallStep {
			return nil
		}
		n = env.smallWork
		env.smallWork = 0
	}
	return env.Work.Pass(n)
}

// CopyForChild returns a copy of env with an empty small-step work
// accumulator for a sequential nested query level. Every caller must call
// env.Absorb(child) on exit, including on error, so the child's remaining
// smallWork returns to env without double-counting env's prior balance.
func (env *Env) CopyForChild() Env {
	child := *env
	child.smallWork = 0
	return child
}

// Absorb folds child's remaining small-step work into env, resets child's
// accumulator, and flushes to env.Work.Pass once the combined total reaches
// smallStep. A nil child is a no-op.
func (env *Env) Absorb(child *Env) error {
	if child == nil || child.smallWork == 0 {
		return nil
	}
	env.smallWork += child.smallWork
	child.smallWork = 0
	if env.smallWork < smallStep {
		return nil
	}
	n := env.smallWork
	env.smallWork = 0
	return env.Work.Pass(n)
}
