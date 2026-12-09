package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ParamSpec describes the statically inferred type of one '?' parameter of a
// bound statement.
type ParamSpec struct {
	// Type is the complete static type inferred for the parameter. In
	// expression contexts of base type T, Type is Nullable(T) when Nullable
	// can wrap T, or T itself for Array and Map. In CAST(? AS <type>), Type
	// is <type> directly and Exact is true.
	Type types.Type
	// Exact is true when the parameter's type was fixed directly by
	// CAST(? AS <type>), so NULL is rejected with TYPE_MISMATCH unless Type
	// is Nullable(...) and the wire Value must match Type directly.
	Exact bool
	// Pos is the UTF-8 byte offset of the '?' placeholder in the SQL text.
	Pos int
	// anyDecimal is true when '?' was inferred from a comparison context
	// (such as d > ? or d IN (?)) where DECIMAL precision and scale are not
	// constrained at runtime.
	anyDecimal bool
}

// AnyDecimal reports whether DECIMAL precision and scale are unconstrained at
// runtime for this parameter (e.g. comparison operands such as col > ?).
func (p ParamSpec) AnyDecimal() bool { return p.anyDecimal }

// Bound is the result of binding one statement: the bound statement and the
// statically inferred parameter specifications in placeholder order.
type Bound struct {
	Statement Statement
	Params    []ParamSpec
}

// deferredParam records a bare '?' in a SELECT item whose type may be inferred
// from another SELECT part of a UNION.
type deferredParam struct {
	col   int
	param *syntax.Param
}

// compileParam checks the parameter placeholder e where its place expects
// want. It rejects any '?' whose complete type is not uniquely fixed from
// static context with TYPE_MISMATCH at e.Pos().
func (b *binder) compileParam(e *syntax.Param, want expect) (*Expr, error) {
	if e.Name != "" {
		return nil, notBuilt("this server does not build named parameters")
	}
	if err := b.rule.param(e.Pos()); err != nil {
		return nil, err
	}
	t := want.t.NonNull()
	if !t.Complete() {
		return nil, mismatch(e.Pos(), "the parameter ? has no type from its static context; write CAST(? AS <type>)")
	}
	if t.Kind() == types.Timestamp {
		t = types.Of(types.Timestamp)
	}
	typ := orNone(t)
	return b.bindParam(e, ParamSpec{Type: typ, anyDecimal: want.compare})
}

// compileExactParam binds '?' directly inside CAST(? AS <type>) to to with
// Exact: true, preserving nullability, DECIMAL digits, and TIMESTAMP zone.
func (b *binder) compileExactParam(p *syntax.Param, to types.Type) (*Expr, error) {
	if p.Name != "" {
		return nil, notBuilt("this server does not build named parameters")
	}
	if err := b.rule.param(p.Pos()); err != nil {
		return nil, err
	}
	return b.bindParam(p, ParamSpec{Type: to, Exact: true})
}

// bindParam records spec for placeholder p and returns its bound expression.
func (b *binder) bindParam(p *syntax.Param, spec ParamSpec) (*Expr, error) {
	if p.Index < 0 || p.Index >= len(b.params) {
		return nil, fmt.Errorf("bind: parameter index %d out of range (%d)", p.Index, len(b.params))
	}
	spec.Pos = p.Pos()
	b.params[p.Index] = spec
	i := p.Index
	return newExpr(spec.Type, func(_ []types.Value, env *Env) (types.Value, error) {
		return env.Params[i], nil
	}), nil
}

// compileForParam checks e in sc, providing expect{t: typ} only when e is a
// parameter placeholder so literal typing rules for the clause are unchanged.
func (b *binder) compileForParam(e syntax.Expr, sc *scope, typ types.Type) (*Expr, error) {
	if rank(e) == paramOnly {
		return b.compileAs(e, sc, expect{t: typ})
	}
	return b.compile(e, sc)
}
