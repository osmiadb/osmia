package bind

import "github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"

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
// expression: the statement bounds their number. A step of values smaller
// than smallStep counts nothing too.
//
// So the work of an evaluation between two checks is the fixed amount of
// work of the account, and the work that counts nothing: the small steps,
// the steps of a fixed time, and the loops over the operands, which the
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

// recorder returns env.Work as an opkernel.ComputedRecorder, or nil when env
// is nil.
func (env *Env) recorder() opkernel.ComputedRecorder {
	if env == nil {
		return nil
	}
	return env.Work
}

// smallStep is the size of the values under which a step counts nothing. A
// call of the account takes a few times as long as a comparison of two short
// strings, so a count of every step would add to the time of each row. A
// step of smaller values takes microseconds at most, as the equality of two
// JSON values of this size does.
const smallStep = 1 << 10

// Step counts in env.Work a step of an evaluation whose time grows with n,
// the size of its values, unless n is under smallStep.
func (env *Env) Step(n int) error {
	if n < smallStep {
		return nil
	}
	return env.Work.Pass(n)
}
