package syntax

import (
	"slices"
	"testing"
)

func parseExprForWalkTest(t *testing.T, sql string) Expr {
	t.Helper()
	p, err := Parse("SELECT " + sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	return p.Statement.(*Query).Selects[0].Items[0].Expr
}

func TestSameExpr(t *testing.T) {
	// Differing byte offsets, nesting depths, and parameter indices compare equal.
	a := parseExprForWalkTest(t, "a + $p1 + (1, 2) + Foo(b)")
	b := parseExprForWalkTest(t, "        ((a + $p1 + (1, 2) + fOO(b)))")
	if !SameExpr(a, b) {
		t.Fatalf("SameExpr returned false for equivalent expressions at different offsets")
	}

	// Verify differing At and Depth on Tuple and ColumnRef explicitly.
	t1 := &Tuple{At: 1, Elems: []Expr{&ColumnRef{Parts: []*Ident{{At: 2, Name: "x"}}, Depth: 0}, &Param{At: 5, Index: 0, Name: "p"}}}
	t2 := &Tuple{At: 99, Elems: []Expr{&ColumnRef{Parts: []*Ident{{At: 100, Name: "x"}}, Depth: 3}, &Param{At: 105, Index: 7, Name: "p"}}}
	if !SameExpr(t1, t2) {
		t.Fatalf("SameExpr(t1, t2) = false, want true when only At, Depth, and Param.Index differ")
	}

	// Differing Tuple values and arities compare unequal.
	for _, tc := range []struct {
		name string
		a, b Expr
	}{
		{
			name: "tuple element value",
			a:    &Tuple{Elems: []Expr{&Literal{Kind: LiteralInt, Text: "1"}, &Literal{Kind: LiteralInt, Text: "2"}}},
			b:    &Tuple{Elems: []Expr{&Literal{Kind: LiteralInt, Text: "1"}, &Literal{Kind: LiteralInt, Text: "3"}}},
		},
		{
			name: "tuple length",
			a:    &Tuple{Elems: []Expr{&Literal{Kind: LiteralInt, Text: "1"}, &Literal{Kind: LiteralInt, Text: "2"}}},
			b:    &Tuple{Elems: []Expr{&Literal{Kind: LiteralInt, Text: "1"}, &Literal{Kind: LiteralInt, Text: "2"}, &Literal{Kind: LiteralInt, Text: "3"}}},
		},
		{
			name: "tuple vs literal",
			a:    &Tuple{Elems: []Expr{&Literal{Kind: LiteralInt, Text: "1"}, &Literal{Kind: LiteralInt, Text: "2"}}},
			b:    &Literal{Kind: LiteralInt, Text: "1"},
		},
		{
			name: "quoted vs unquoted uppercase ident",
			a:    &ColumnRef{Parts: []*Ident{{Name: "A", Quoted: true}}},
			b:    &ColumnRef{Parts: []*Ident{{Name: "A", Quoted: false}}},
		},
		{
			name: "call distinct",
			a:    &Call{Name: &Ident{Name: "count"}, Star: true},
			b:    &Call{Name: &Ident{Name: "count"}, Distinct: true, Star: true},
		},
	} {
		if SameExpr(tc.a, tc.b) {
			t.Errorf("%s: SameExpr returned true, want false", tc.name)
		}
	}

	if !SameExpr(
		&ColumnRef{Parts: []*Ident{{At: 1, Name: "col", Quoted: true}}},
		&ColumnRef{Parts: []*Ident{{At: 20, Name: "col", Quoted: false}}},
	) {
		t.Error("quoted and unquoted lowercase identifiers should compare equal")
	}
	if !SameExpr(nil, nil) {
		t.Error("SameExpr(nil, nil) = false, want true")
	}
	if SameExpr(nil, &Literal{Kind: LiteralNull}) {
		t.Error("SameExpr(nil, non-nil) = true, want false")
	}
}

func TestWalk(t *testing.T) {
	// Tuple elements are visited in order.
	expr := parseExprForWalkTest(t, "(a, b, (c, d)) IN ((1, 2, (3, 4)))")
	var cols []string
	Walk(expr, func(n Node) WalkAction {
		if c, ok := n.(*ColumnRef); ok {
			cols = append(cols, c.Parts[0].Name)
		}
		return WalkContinue
	})
	if want := []string{"a", "b", "c", "d"}; !slices.Equal(cols, want) {
		t.Fatalf("Walk columns = %v, want %v", cols, want)
	}

	// WalkSkip skips descendants of Query while continuing siblings.
	withSub := parseExprForWalkTest(t, "a + (SELECT z FROM t) + b")
	cols = nil
	Walk(withSub, func(n Node) WalkAction {
		if _, ok := n.(*Query); ok {
			return WalkSkip
		}
		if c, ok := n.(*ColumnRef); ok {
			cols = append(cols, c.Parts[0].Name)
		}
		return WalkContinue
	})
	if want := []string{"a", "b"}; !slices.Equal(cols, want) {
		t.Fatalf("Walk with WalkSkip on Query = %v, want %v", cols, want)
	}

	// WalkStop terminates immediately.
	cols = nil
	Walk(expr, func(n Node) WalkAction {
		if c, ok := n.(*ColumnRef); ok {
			cols = append(cols, c.Parts[0].Name)
			return WalkStop
		}
		return WalkContinue
	})
	if want := []string{"a"}; !slices.Equal(cols, want) {
		t.Fatalf("Walk with WalkStop = %v, want %v", cols, want)
	}

	// Walk reaches Type nodes inside EXPLAIN, Cast, and TableFunc columns.
	parsed, err := Parse("EXPLAIN SELECT CAST(x AS DECIMAL(10, 2)) FROM unnest(a) AS u(v INT64)")
	if err != nil {
		t.Fatalf("parse EXPLAIN: %v", err)
	}
	var kinds []TypeKind
	Walk(parsed.Statement, func(n Node) WalkAction {
		if typ, ok := n.(*Type); ok {
			kinds = append(kinds, typ.Kind)
			return WalkSkip
		}
		return WalkContinue
	})
	if want := []TypeKind{TypeDecimal, TypeInt64}; !slices.Equal(kinds, want) {
		t.Fatalf("Walk types = %v, want %v", kinds, want)
	}
}
