package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// postfixRule checks a step s of a chain of postfix operators, where the
// value so far has the type t: it checks the operand of the step in the
// scope sc, and returns the step, and the type of the value after it.
type postfixRule func(b exprBinder, t types.Type, s syntax.Step, sc *scope) (foldStep, types.Type, error)

// isPostfix reports whether op is a postfix operator: [i], .name, .(...),
// ->'k', or ->>'k'.
func isPostfix(op syntax.BinaryOp) bool {
	return op == syntax.OpIndex || op == syntax.OpField || op == syntax.OpProject || op == syntax.OpJSON || op == syntax.OpJSONText
}

// postfixRuleOf returns the rule of the postfix operator op. The rules of [i]
// and .name are in composite.go, and the rules of ->'k' and ->>'k' are in
// json.go.
func postfixRuleOf(op syntax.BinaryOp) (postfixRule, error) {
	if op == syntax.OpIndex {
		return index, nil
	}
	if op == syntax.OpField {
		return fieldRule, nil
	}
	if op == syntax.OpProject {
		return projectRule, nil
	}
	return jsonRule(op)
}

// projectRule is the postfixRule for OpProject used when evaluating a
// non-LINK postfix chain (such as after JSON operators).
func projectRule(_ exprBinder, t types.Type, s syntax.Step, _ *scope) (foldStep, types.Type, error) {
	outType, fn, err := compileStructProject(t, s.Project, s.At)
	if err != nil {
		return foldStep{}, types.Type{}, err
	}
	return foldStep{apply: func(v, _ types.Value, env *Env) (types.Value, error) {
		return fn(v, env)
	}}, outType, nil
}

// compilePostfix checks a chain of postfix operators, such as m['k'][1].a,
// doc->'a'->>'b', or t.project.(id, name).
func (b exprBinder) compilePostfix(e *syntax.Fold, sc *scope) (*Expr, error) {
	var (
		x   *Expr
		h   *linkHandle
		err error
	)
	if ref, ok := e.First.(*syntax.ColumnRef); ok {
		if len(e.Steps) > 0 && e.Steps[0].Op == syntax.OpProject {
			for s := sc; s != nil; s = s.parent {
				if s.matchesQualifier(ref.Parts) {
					return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a multi-field projection .(...) cannot be applied to the table or alias %s at the offset %d; write it after a LINK path or a Struct expression", joinIdents(ref.Parts), e.Steps[0].At))
				}
				if _, _, found, ferr := s.find(ref.Parts); ferr != nil || found {
					break
				}
			}
		}
		x, h, err = b.resolveRef(ref, sc)
		if err != nil {
			return nil, err
		}
	} else {
		x, err = b.compile(e.First, sc)
		if err != nil {
			return nil, err
		}
	}

	var (
		typ   types.Type
		steps []foldStep
	)
	if x != nil {
		typ = x.typ
	}
	for _, s := range e.Steps {
		if h != nil {
			switch s.Op {
			case syntax.OpField:
				x, h, err = pathBinder(b).followLinkStep(h, s.Name, e.Depth, sc)
				if err != nil {
					return nil, err
				}
				if x != nil {
					typ = x.typ
				}
			case syntax.OpProject:
				x, err = pathBinder(b).projectLink(h, s.Project, s.At, e.Depth, sc)
				if err != nil {
					return nil, err
				}
				h = nil
				typ = x.typ
			case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
				syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
				syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex:
				return nil, bareLinkError(h)
			}
			continue
		}
		rule, err := postfixRuleOf(s.Op)
		if err != nil {
			return nil, err
		}
		var step foldStep
		step, typ, err = rule(b, typ, s, sc)
		if err != nil {
			return nil, err
		}
		steps = append(steps, step)
	}
	if h != nil {
		return nil, bareLinkError(h)
	}
	if len(steps) > 0 {
		x = folded(typ, x, steps)
	}
	if id := postfixDefaultIdent(e); id != nil {
		x.name, x.nameID = id.Name, dberr.IdentOf(id)
	} else {
		x.name, x.nameID = "", dberr.Ident{}
	}
	return x, nil
}

// postfixDefaultIdent returns the default output column identifier for a
// simple '.' chain or a multi-field projection a.b.(...), or nil for any
// other postfix expression.
func postfixDefaultIdent(e *syntax.Fold) *syntax.Ident {
	ref, ok := e.First.(*syntax.ColumnRef)
	if !ok || len(e.Steps) == 0 {
		return nil
	}
	last := len(e.Steps) - 1
	for i := range last {
		if e.Steps[i].Op != syntax.OpField {
			return nil
		}
	}
	switch e.Steps[last].Op {
	case syntax.OpField:
		return e.Steps[last].Name
	case syntax.OpProject:
		if last == 0 {
			if len(ref.Parts) == 0 {
				return nil
			}
			return ref.Parts[len(ref.Parts)-1]
		}
		return e.Steps[last-1].Name
	case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
		syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
		syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex:
		return nil
	}
	return nil
}
