package bind

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// postfixRule checks a step s of a chain of postfix operators, where the
// value so far has the type t: it checks the operand of the step in the
// scope sc, and returns the step, and the type of the value after it.
type postfixRule func(b *binder, t types.Type, s syntax.Step, sc *scope) (foldStep, types.Type, error)

// isPostfix reports whether op is a postfix operator: [i], .name, .(...),
// ->'k', or ->>'k'.
func isPostfix(op syntax.BinaryOp) bool {
	return op == syntax.OpIndex || op == syntax.OpField || op == syntax.OpProject || op == syntax.OpJSON || op == syntax.OpJSONText
}

// postfixRuleOf returns the rule of the postfix operator op. The rules of [i]
// and .name are in composite.go, and the rules of ->'k' and ->>'k' are in
// json.go. It fails with UNIMPLEMENTED for an operator that this server does
// not run.
func postfixRuleOf(op syntax.BinaryOp) (postfixRule, error) {
	if op == syntax.OpIndex {
		return indexRule()
	}
	if op == syntax.OpField {
		return fieldRule, nil
	}
	if op == syntax.OpProject {
		return nil, notBuilt("this server does not run multi-field projections")
	}
	return jsonRule(op)
}

// compilePostfix checks a chain of postfix operators, such as m['k'][1].a or
// doc->'a'->>'b'. Each step applies the rule of its operator to the value
// so far. The step .name after a REF is a step of a path, as dot says.
func (b *binder) compilePostfix(e *syntax.Fold, sc *scope) (*Expr, error) {
	// The last step is the outermost operator of the chain, so its error
	// comes first.
	rules := make([]postfixRule, len(e.Steps))
	for i := len(e.Steps) - 1; i >= 0; i-- {
		rule, err := postfixRuleOf(e.Steps[i].Op)
		if err != nil {
			return nil, err
		}
		rules[i] = rule
	}
	first, err := b.compile(e.First, sc)
	if err != nil {
		return nil, err
	}
	typ, from := first.typ, first.from
	steps := make([]foldStep, len(e.Steps))
	for i, s := range e.Steps {
		if s.Op == syntax.OpField {
			steps[i], typ, from, err = b.dot(typ, from, s, e.Depth, sc)
		} else {
			steps[i], typ, err = rules[i](b, typ, s, sc)
			from = nil
		}
		if err != nil {
			return nil, err
		}
	}
	x := folded(typ, first, steps)
	x.from = from
	return x, nil
}
