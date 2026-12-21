package bind

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A Fold is a chain of operators of one level: the arithmetic operators of
// a + b - c, or the postfix operators of x[1]->'k'. Its check walks the
// steps with a loop, and its expression evaluates them with a loop, so that
// a long chain needs no deep stack. Each step takes the value so far and
// its operand, as in a left-deep tree of binary operators.

// foldStep is a step of a Fold after the check: its operand y, and apply,
// which returns the value after the step from the value so far v and the
// value w of y, in the environment env of the evaluation. apply gets NULL
// values too. y is nil for a step without an operand, the field .name of a
// Struct, and apply gets NULL for w.
type foldStep struct {
	y     *Expr
	apply func(v, w types.Value, env *Env) (types.Value, error)
	// queries is true for a step that reads a row through Env.Queries.
	queries bool
	// op is the operator of an arithmetic step, and 0 for another step.
	op syntax.BinaryOp
}

// compileFold checks the Fold e: a chain of postfix operators, or of
// arithmetic operators. All the steps of a Fold have operators of one
// level.
func (b exprBinder) compileFold(e *syntax.Fold, sc *scope) (*Expr, error) {
	if isPostfix(e.Steps[0].Op) {
		return b.compilePostfix(e, sc)
	}
	return b.compileArith(e, sc)
}

// folded returns the expression of the type typ that evaluates first, and
// then each step of steps in order: it evaluates the operand of the step,
// and applies the step to the value so far.
func folded(typ types.Type, first *Expr, steps []foldStep) *Expr {
	operands := make([]*Expr, 0, len(steps)+1)
	operands = append(operands, first)
	for _, s := range steps {
		if s.y != nil {
			operands = append(operands, s.y)
		}
	}
	x := newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		v, err := first.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		for _, s := range steps {
			var w types.Value
			if s.y != nil {
				if w, err = s.y.eval(row, env); err != nil {
					return types.Value{}, err
				}
			}
			if v, err = s.apply(v, w, env); err != nil {
				return types.Value{}, err
			}
		}
		return v, nil
	}, operands...)
	arith := true
	for _, s := range steps {
		x.Queries = x.Queries || s.queries
		arith = arith && s.op != 0 && s.y != nil
	}
	if arith {
		x.arith = opt.Some(arithChain{first: first, steps: steps})
	}
	if len(steps) == 1 && steps[0].y != nil && (steps[0].op == syntax.OpAdd || steps[0].op == syntax.OpSub) {
		x.additive = opt.Some(AdditiveExpr{Op: steps[0].op, X: first, Y: steps[0].y})
	}
	return x
}
