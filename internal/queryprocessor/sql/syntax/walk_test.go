package syntax

import (
	"go/ast"
	goparser "go/parser"
	gotoken "go/token"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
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
			a:    &Tuple{Elems: []Expr{&Literal{Kind: LiteralInt, Text: NewLiteralText("1")}, &Literal{Kind: LiteralInt, Text: NewLiteralText("2")}}},
			b:    &Tuple{Elems: []Expr{&Literal{Kind: LiteralInt, Text: NewLiteralText("1")}, &Literal{Kind: LiteralInt, Text: NewLiteralText("3")}}},
		},
		{
			name: "tuple length",
			a:    &Tuple{Elems: []Expr{&Literal{Kind: LiteralInt, Text: NewLiteralText("1")}, &Literal{Kind: LiteralInt, Text: NewLiteralText("2")}}},
			b:    &Tuple{Elems: []Expr{&Literal{Kind: LiteralInt, Text: NewLiteralText("1")}, &Literal{Kind: LiteralInt, Text: NewLiteralText("2")}, &Literal{Kind: LiteralInt, Text: NewLiteralText("3")}}},
		},
		{
			name: "tuple vs literal",
			a:    &Tuple{Elems: []Expr{&Literal{Kind: LiteralInt, Text: NewLiteralText("1")}, &Literal{Kind: LiteralInt, Text: NewLiteralText("2")}}},
			b:    &Literal{Kind: LiteralInt, Text: NewLiteralText("1")},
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

func TestWalkQueryRelations(t *testing.T) {
	type seenRef struct {
		name  string
		isCTE bool
	}
	for _, tc := range []struct {
		name      string
		sql       string
		want      []seenRef
		wantFuncs []string
	}{
		{
			name: "cte chaining, self-shadow, and qualified name",
			sql:  "WITH a AS (SELECT * FROM a), b AS (SELECT * FROM a) SELECT * FROM b UNION ALL SELECT * FROM public.b",
			want: []seenRef{
				{name: "a", isCTE: false},
				{name: "a", isCTE: true},
				{name: "b", isCTE: true},
				{name: "public.b", isCTE: false},
			},
		},
		{
			name: "nested cte scope does not leak to outer query",
			sql:  "WITH a AS (WITH inner_cte AS (SELECT * FROM t1) SELECT * FROM inner_cte) SELECT * FROM inner_cte",
			want: []seenRef{
				{name: "t1", isCTE: false},
				{name: "inner_cte", isCTE: true},
				{name: "inner_cte", isCTE: false},
			},
		},
		{
			name: "group by, fill, order by switch, and array subqueries",
			sql:  "SELECT ARRAY(SELECT id FROM t_arr) FROM t_main GROUP BY (SELECT max(id) FROM t_grp) FILL FROM (SELECT min(id) FROM t_from) TO (SELECT max(id) FROM t_to) STEP (SELECT 1 FROM t_step) TIME ZONE (SELECT tz FROM t_tz) ORDER BY SWITCH $p WHEN 'x' THEN (SELECT count(*) FROM t_sw) END",
			want: []seenRef{
				{name: "t_arr", isCTE: false},
				{name: "t_main", isCTE: false},
				{name: "t_grp", isCTE: false},
				{name: "t_from", isCTE: false},
				{name: "t_to", isCTE: false},
				{name: "t_step", isCTE: false},
				{name: "t_tz", isCTE: false},
				{name: "t_sw", isCTE: false},
			},
		},
		{
			name: "cte of one subquery does not leak to a sibling subquery",
			sql:  "SELECT * FROM system.queries WHERE EXISTS (WITH u AS (SELECT * FROM system.queries) SELECT * FROM u) AND EXISTS (SELECT * FROM u)",
			want: []seenRef{
				{name: "system.queries", isCTE: false},
				{name: "system.queries", isCTE: false},
				{name: "u", isCTE: true},
				{name: "u", isCTE: false},
			},
		},
		{
			name: "cte of a subquery does not leak to a later union branch",
			sql:  "SELECT * FROM system.queries WHERE EXISTS (WITH u AS (SELECT * FROM system.queries) SELECT * FROM u) UNION ALL SELECT * FROM u",
			want: []seenRef{
				{name: "system.queries", isCTE: false},
				{name: "system.queries", isCTE: false},
				{name: "u", isCTE: true},
				{name: "u", isCTE: false},
			},
		},
		{
			name:      "table function reported",
			sql:       "SELECT * FROM system.queries, unnest(ARRAY[1]) AS u",
			want:      []seenRef{{name: "system.queries", isCTE: false}},
			wantFuncs: []string{"unnest"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			var got []seenRef
			var funcs []string
			WalkQueryRelations(parsed.Statement.(*Query), QueryRelationVisitor{
				Query: nil,
				Table: func(tbl *TableName, isCTE bool) bool {
					got = append(got, seenRef{name: tbl.Name.IdentName(), isCTE: isCTE})
					return true
				},
				TableFunc: func(f *TableFunc) bool {
					funcs = append(funcs, f.Name.Name)
					return true
				},
			})
			if !slices.Equal(got, tc.want) {
				t.Fatalf("tables = %+v, want %+v", got, tc.want)
			}
			if !slices.Equal(funcs, tc.wantFuncs) {
				t.Fatalf("funcs = %+v, want %+v", funcs, tc.wantFuncs)
			}
		})
	}

	// Returning false stops traversal immediately.
	parsed, err := Parse("SELECT * FROM t1 UNION ALL SELECT * FROM t2")
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	WalkQueryRelations(parsed.Statement.(*Query), QueryRelationVisitor{
		Query: nil,
		Table: func(*TableName, bool) bool {
			seen++
			return false
		},
		TableFunc: nil,
	})
	if seen != 1 {
		t.Fatalf("WalkQueryRelations stop visited %d tables, want 1", seen)
	}
}

var (
	exprIfaceType      = reflect.TypeFor[Expr]()
	stmtIfaceType      = reflect.TypeFor[Statement]()
	tableRefIfaceType  = reflect.TypeFor[TableRef]()
	nodeTypePtrType    = reflect.TypeFor[*Type]()
	nodeQueryPtrType   = reflect.TypeFor[*Query]()
	nodeLiteralPtrType = reflect.TypeFor[*Literal]()
	nodeParamPtrType   = reflect.TypeFor[*Param]()
	nodeTableFuncType  = reflect.TypeFor[*TableFunc]()
	identPtrType       = reflect.TypeFor[*Ident]()
	objectNamePtrType  = reflect.TypeFor[*ObjectName]()
)

func allStmtTypes() []reflect.Type {
	return []reflect.Type{
		reflect.TypeFor[*Query](),
		reflect.TypeFor[*Insert](),
		reflect.TypeFor[*Update](),
		reflect.TypeFor[*Delete](),
		reflect.TypeFor[*CreateTable](),
		reflect.TypeFor[*DropTable](),
		reflect.TypeFor[*AlterTable](),
		reflect.TypeFor[*CreateType](),
		reflect.TypeFor[*DropType](),
		reflect.TypeFor[*TruncateTable](),
		reflect.TypeFor[*PurgeTenant](),
		reflect.TypeFor[*FenceTenant](),
		reflect.TypeFor[*UnfenceTenant](),
		reflect.TypeFor[*SetAutoIncrement](),
		reflect.TypeFor[*Explain](),
		reflect.TypeFor[*StartJob](),
		reflect.TypeFor[*Unparsed](),
		reflect.TypeFor[*CreateConsumer](),
		reflect.TypeFor[*AlterConsumer](),
		reflect.TypeFor[*DropConsumer](),
		reflect.TypeFor[*Settle](),
		reflect.TypeFor[*Redrive](),
		reflect.TypeFor[*SeekConsumer](),
		reflect.TypeFor[*PauseTarget](),
		reflect.TypeFor[*ResumeTarget](),
		reflect.TypeFor[*PauseOutbox](),
		reflect.TypeFor[*PauseBackground](),
		reflect.TypeFor[*DropOutbox](),
		reflect.TypeFor[*KillQuery](),
		reflect.TypeFor[*KillWatch](),
		reflect.TypeFor[*JobControl](),
		reflect.TypeFor[*CreateSchedule](),
		reflect.TypeFor[*AlterSchedule](),
		reflect.TypeFor[*DropSchedule](),
		reflect.TypeFor[*TriggerSchedule](),
		reflect.TypeFor[*CreateSchema](),
		reflect.TypeFor[*DropSchema](),
		reflect.TypeFor[*CreateStream](),
		reflect.TypeFor[*CreateQueue](),
		reflect.TypeFor[*AlterStream](),
		reflect.TypeFor[*AlterQueue](),
		reflect.TypeFor[*DropStream](),
		reflect.TypeFor[*DropQueue](),
		reflect.TypeFor[*TruncateStream](),
		reflect.TypeFor[*TruncateQueue](),
		reflect.TypeFor[*Emit](),
		reflect.TypeFor[*Cancel](),
		reflect.TypeFor[*CreateRole](),
		reflect.TypeFor[*DropRole](),
		reflect.TypeFor[*Grant](),
		reflect.TypeFor[*Revoke](),
		reflect.TypeFor[*CreateToken](),
		reflect.TypeFor[*AlterToken](),
		reflect.TypeFor[*DropToken](),
		reflect.TypeFor[*CreateTokenIssuer](),
		reflect.TypeFor[*AlterTokenIssuer](),
		reflect.TypeFor[*DropTokenIssuer](),
	}
}

func allExprTypes() []reflect.Type {
	return []reflect.Type{
		reflect.TypeFor[*Literal](),
		reflect.TypeFor[*TypedLiteral](),
		reflect.TypeFor[*Param](),
		reflect.TypeFor[*ColumnRef](),
		reflect.TypeFor[*Unary](),
		reflect.TypeFor[*Binary](),
		reflect.TypeFor[*Chain](),
		reflect.TypeFor[*Fold](),
		reflect.TypeFor[*IsNull](),
		reflect.TypeFor[*Between](),
		reflect.TypeFor[*In](),
		reflect.TypeFor[*Like](),
		reflect.TypeFor[*Tuple](),
		reflect.TypeFor[*Case](),
		reflect.TypeFor[*Cast](),
		reflect.TypeFor[*Call](),
		reflect.TypeFor[*Optional](),
		reflect.TypeFor[*Exists](),
		reflect.TypeFor[*Subquery](),
		reflect.TypeFor[*ArrayLit](),
		reflect.TypeFor[*ArrayQuery](),
		reflect.TypeFor[*StructLit](),
		reflect.TypeFor[*MapLit](),
	}
}

func allTableRefTypes() []reflect.Type {
	return []reflect.Type{
		reflect.TypeFor[*TableName](),
		reflect.TypeFor[*TableFunc](),
	}
}

func verifyASTTypeLists(t *testing.T) {
	t.Helper()
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("glob syntax files: %v", err)
	}
	fset := gotoken.NewFileSet()
	found := map[string][]string{"Kind": nil, "expr": nil, "tableRef": nil}
	for _, name := range paths {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := goparser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, decl := range f.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Recv == nil || len(fd.Recv.List) == 0 {
				continue
			}
			star, ok := fd.Recv.List[0].Type.(*ast.StarExpr)
			if !ok {
				continue
			}
			ident, ok := star.X.(*ast.Ident)
			if !ok || ident.Name == "parser" || fd.Type.Params.NumFields() != 0 {
				continue
			}
			if _, ok := found[fd.Name.Name]; ok {
				found[fd.Name.Name] = append(found[fd.Name.Name], ident.Name)
			}
		}
	}
	namesOf := func(ts []reflect.Type) []string {
		out := make([]string, len(ts))
		for i, typ := range ts {
			out[i] = typ.Elem().Name()
		}
		slices.Sort(out)
		return out
	}
	for method, want := range map[string][]string{
		"Kind":     namesOf(allStmtTypes()),
		"expr":     namesOf(allExprTypes()),
		"tableRef": namesOf(allTableRefTypes()),
	} {
		got := found[method]
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("%s receivers mismatch:\n got: %v\nwant: %v", method, got, want)
		}
	}
}

type walkPopulator struct {
	next     int
	expected map[Node]string
	inStack  map[reflect.Type]bool
}

func (p *walkPopulator) nextAt() int {
	p.next++
	return p.next
}

func (p *walkPopulator) leafFor(typ reflect.Type, path string) (reflect.Value, bool) {
	var n Node
	switch typ {
	case exprIfaceType, nodeLiteralPtrType:
		n = &Literal{At: p.nextAt(), Kind: LiteralInt, Text: NewLiteralText(path)}
	case nodeParamPtrType:
		n = &Param{At: p.nextAt(), Name: path}
	case stmtIfaceType:
		n = &DropTable{At: p.nextAt()}
	case tableRefIfaceType:
		n = &TableName{Name: &ObjectName{Name: &Ident{At: p.nextAt(), Name: path}}}
	case nodeTableFuncType:
		n = &TableFunc{Name: &Ident{At: p.nextAt(), Name: path}}
	case nodeTypePtrType:
		n = &Type{At: p.nextAt(), Kind: TypeInt64}
	case nodeQueryPtrType:
		n = &Query{At: p.nextAt()}
	default:
		return reflect.Value{}, false
	}
	p.expected[n] = path
	return reflect.ValueOf(n), true
}

func (p *walkPopulator) fillValue(typ reflect.Type, path string, isRoot bool) reflect.Value {
	if !isRoot {
		if leaf, ok := p.leafFor(typ, path); ok {
			return leaf
		}
	}
	switch typ.Kind() {
	case reflect.Pointer:
		if typ == identPtrType || typ == objectNamePtrType {
			return reflect.Zero(typ)
		}
		elem := typ.Elem()
		if !isRoot && p.inStack[elem] {
			return reflect.Zero(typ)
		}
		ptr := reflect.New(elem)
		ptr.Elem().Set(p.fillValue(elem, path, isRoot))
		return ptr
	case reflect.Struct:
		if typ == reflect.TypeFor[opt.Val[ExprText]]() {
			et := p.fillValue(reflect.TypeFor[ExprText](), path, false).Interface().(ExprText)
			return reflect.ValueOf(opt.Some(et))
		}
		if typ == reflect.TypeFor[opt.Val[TTLClause]]() {
			tc := p.fillValue(reflect.TypeFor[TTLClause](), path, false).Interface().(TTLClause)
			return reflect.ValueOf(opt.Some(tc))
		}
		p.inStack[typ] = true
		defer delete(p.inStack, typ)
		v := reflect.New(typ).Elem()
		for i := range typ.NumField() {
			f := typ.Field(i)
			if !f.IsExported() {
				continue
			}
			// CreateTable and AlterTable lower a ttl setting into RowTTL
			// or SchemaAlteration; Walk skips Settings to avoid double visits.
			if (typ == reflect.TypeFor[CreateTable]() || typ == reflect.TypeFor[AlterTable]()) && f.Name == "Settings" {
				continue
			}
			child := p.fillValue(f.Type, path+"."+f.Name, false)
			if child.IsValid() {
				v.Field(i).Set(child)
			}
		}
		return v
	case reflect.Slice:
		s := reflect.MakeSlice(typ, 1, 1)
		child := p.fillValue(typ.Elem(), path+"[0]", false)
		if child.IsValid() {
			s.Index(0).Set(child)
		}
		return s
	case reflect.Invalid, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16,
		reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16,
		reflect.Uint32, reflect.Uint64, reflect.Uintptr, reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128, reflect.Array, reflect.Chan, reflect.Func,
		reflect.Interface, reflect.Map, reflect.String, reflect.UnsafePointer:
		return reflect.Zero(typ)
	}
	return reflect.Zero(typ)
}

type unexpectedStmt struct{ Statement }
type unexpectedExpr struct{ Expr }
type unexpectedTableRef struct{ TableRef }

func assertPanics(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Errorf("%s did not panic", name)
		}
	}()
	fn()
}

func TestWalkCompleteness(t *testing.T) {
	verifyASTTypeLists(t)

	var all []reflect.Type
	all = append(all, allStmtTypes()...)
	all = append(all, allExprTypes()...)
	all = append(all, allTableRefTypes()...)
	all = append(all, nodeTypePtrType)

	for _, typ := range all {
		name := typ.Elem().Name()
		t.Run(name, func(t *testing.T) {
			// Typed-nil pointers must be skipped without panicking.
			typedNil := reflect.Zero(typ).Interface().(Node)
			var nilVisits int
			Walk(typedNil, func(Node) WalkAction {
				nilVisits++
				return WalkContinue
			})
			if nilVisits != 0 {
				t.Fatalf("Walk typed-nil %s visited %d nodes, want 0", name, nilVisits)
			}

			pop := &walkPopulator{
				expected: map[Node]string{},
				inStack:  map[reflect.Type]bool{},
			}
			root := pop.fillValue(typ, name, true).Interface().(Node)
			pop.expected[root] = name

			visited := map[Node]bool{}
			Walk(root, func(n Node) WalkAction {
				visited[n] = true
				return WalkContinue
			})
			for node, path := range pop.expected {
				if !visited[node] {
					t.Errorf("Walk(%s) missed %s (%T)", name, path, node)
				}
			}
		})
	}

	assertPanics(t, "Walk(unexpectedStmt)", func() {
		Walk(unexpectedStmt{}, func(Node) WalkAction { return WalkContinue })
	})
	assertPanics(t, "Walk(unexpectedExpr)", func() {
		Walk(unexpectedExpr{}, func(Node) WalkAction { return WalkContinue })
	})
	assertPanics(t, "Walk(unexpectedTableRef)", func() {
		Walk(unexpectedTableRef{}, func(Node) WalkAction { return WalkContinue })
	})

	// Lowered table TTL expressions are visited once, not twice through Settings.
	for _, sql := range []string{
		"CREATE TABLE t (id INT64, expires_at TIMESTAMP, PRIMARY KEY (id)) SET ttl = expires_at + 1d",
		"ALTER TABLE t SET ttl = expires_at + 1d",
	} {
		parsed, err := Parse(sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", sql, err)
		}
		var refs int
		Walk(parsed.Statement, func(n Node) WalkAction {
			if cr, ok := n.(*ColumnRef); ok && len(cr.Parts) == 1 && cr.Parts[0].Name == "expires_at" {
				refs++
			}
			return WalkContinue
		})
		if refs != 1 {
			t.Errorf("Walk(%q) visited expires_at %d times, want 1", sql, refs)
		}
	}
}

type samePopulator struct {
	inStack map[reflect.Type]bool
}

func (p *samePopulator) fill(typ reflect.Type) reflect.Value {
	switch typ.Kind() {
	case reflect.Bool:
		v := reflect.New(typ).Elem()
		v.SetBool(false)
		return v
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v := reflect.New(typ).Elem()
		v.SetInt(1)
		return v
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v := reflect.New(typ).Elem()
		v.SetUint(1)
		return v
	case reflect.String:
		v := reflect.New(typ).Elem()
		v.SetString("A")
		return v
	case reflect.Interface:
		switch typ {
		case exprIfaceType:
			return reflect.ValueOf(&Literal{Kind: LiteralInt, Text: NewLiteralText("1")})
		case tableRefIfaceType:
			return reflect.ValueOf(&TableName{Name: &ObjectName{Name: &Ident{Name: "A"}}})
		default:
			panic("unexpected interface type " + typ.String())
		}
	case reflect.Pointer:
		elem := typ.Elem()
		if p.inStack[elem] {
			switch typ {
			case nodeTypePtrType:
				return reflect.ValueOf(&Type{Kind: TypeInt64})
			case nodeQueryPtrType:
				return reflect.ValueOf(&Query{At: 1})
			default:
				return reflect.Zero(typ)
			}
		}
		ptr := reflect.New(elem)
		ptr.Elem().Set(p.fill(elem))
		return ptr
	case reflect.Struct:
		p.inStack[typ] = true
		defer delete(p.inStack, typ)
		v := reflect.New(typ).Elem()
		for i := range typ.NumField() {
			f := typ.Field(i)
			if !f.IsExported() {
				continue
			}
			v.Field(i).Set(p.fill(f.Type))
		}
		return v
	case reflect.Slice:
		if typ.Elem().Kind() == reflect.Pointer && p.inStack[typ.Elem().Elem()] {
			return reflect.MakeSlice(typ, 0, 0)
		}
		s := reflect.MakeSlice(typ, 1, 1)
		s.Index(0).Set(p.fill(typ.Elem()))
		return s
	case reflect.Invalid, reflect.Uintptr, reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128, reflect.Array, reflect.Chan,
		reflect.Func, reflect.Map, reflect.UnsafePointer:
		panic("unexpected kind " + typ.String())
	}
	panic("unexpected kind " + typ.String())
}

func cloneReflect(v reflect.Value) reflect.Value {
	if !v.IsValid() {
		return v
	}
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		c := reflect.New(v.Type().Elem())
		c.Elem().Set(cloneReflect(v.Elem()))
		return c
	case reflect.Interface:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		c := reflect.New(v.Type()).Elem()
		c.Set(cloneReflect(v.Elem()))
		return c
	case reflect.Struct:
		if v.Type() == reflect.TypeFor[LiteralText]() {
			c := reflect.New(v.Type()).Elem()
			c.Set(v)
			return c
		}
		c := reflect.New(v.Type()).Elem()
		for i := range v.NumField() {
			if c.Field(i).CanSet() {
				c.Field(i).Set(cloneReflect(v.Field(i)))
			}
		}
		return c
	case reflect.Slice:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		c := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			c.Index(i).Set(cloneReflect(v.Index(i)))
		}
		return c
	case reflect.Invalid, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16,
		reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16,
		reflect.Uint32, reflect.Uint64, reflect.Uintptr, reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128, reflect.Array, reflect.Chan, reflect.Func,
		reflect.Map, reflect.String, reflect.UnsafePointer:
		c := reflect.New(v.Type()).Elem()
		c.Set(v)
		return c
	}
	c := reflect.New(v.Type()).Elem()
	c.Set(v)
	return c
}

func isIgnoredSameField(parent reflect.Type, field string, path string) bool {
	if field == "At" {
		return true
	}
	if parent == reflect.TypeFor[ColumnRef]() && field == "Depth" {
		return true
	}
	if parent == reflect.TypeFor[Fold]() && field == "Depth" {
		return true
	}
	if parent == reflect.TypeFor[Param]() && field == "Index" {
		return true
	}
	if path == "Call.Name.Quoted" {
		return true
	}
	return false
}

func mutateLeafValue(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Bool:
		v.SetBool(!v.Bool())
		return true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(v.Int() + 1)
		return true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(v.Uint() + 1)
		return true
	case reflect.String:
		v.SetString(v.String() + "X")
		return true
	case reflect.Interface:
		switch v.Type() {
		case exprIfaceType:
			v.Set(reflect.ValueOf(&Literal{Kind: LiteralString, Text: NewLiteralText("OTHER")}))
			return true
		case tableRefIfaceType:
			v.Set(reflect.ValueOf(&TableFunc{Name: &Ident{Name: "OTHER"}}))
			return true
		}
	case reflect.Slice:
		var elem reflect.Value
		if v.Len() > 0 {
			elem = cloneReflect(v.Index(0))
		} else {
			elem = reflect.Zero(v.Type().Elem())
		}
		v.Set(reflect.Append(v, elem))
		return true
	case reflect.Invalid, reflect.Uintptr, reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128, reflect.Array, reflect.Chan,
		reflect.Func, reflect.Map, reflect.Pointer, reflect.Struct, reflect.UnsafePointer:
		return false
	}
	return false
}

func checkSameExprFields(t *testing.T, root Expr, orig, cur reflect.Value, path string, step func(reflect.Value) reflect.Value) {
	t.Helper()
	switch cur.Kind() {
	case reflect.Pointer, reflect.Interface:
		if cur.IsNil() {
			return
		}
		if cur.Kind() == reflect.Interface {
			cloned := cloneReflect(orig)
			target := step(cloned)
			if !mutateLeafValue(target) {
				t.Fatalf("cannot mutate interface at %s", path)
			}
			if SameExpr(root, cloned.Interface().(Expr)) {
				t.Errorf("%s: SameExpr returned true after replacing interface value", path)
			}
		}
		checkSameExprFields(t, root, orig, cur.Elem(), path, func(r reflect.Value) reflect.Value {
			return step(r).Elem()
		})
	case reflect.Struct:
		typ := cur.Type()
		for i := range typ.NumField() {
			f := typ.Field(i)
			if !f.IsExported() {
				continue
			}
			fieldPath := path + "." + f.Name
			fv := cur.Field(i)
			fieldStep := func(r reflect.Value) reflect.Value {
				return step(r).Field(i)
			}
			if isIgnoredSameField(typ, f.Name, fieldPath) {
				cloned := cloneReflect(orig)
				target := fieldStep(cloned)
				if mutateLeafValue(target) && !SameExpr(root, cloned.Interface().(Expr)) {
					t.Errorf("%s: SameExpr returned false when ignored field changed", fieldPath)
				}
				continue
			}
			switch fv.Kind() {
			case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
				reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.String:
				cloned := cloneReflect(orig)
				mutateLeafValue(fieldStep(cloned))
				if SameExpr(root, cloned.Interface().(Expr)) {
					t.Errorf("%s: SameExpr returned true after mutating field", fieldPath)
				}
			case reflect.Slice:
				cloned := cloneReflect(orig)
				mutateLeafValue(fieldStep(cloned))
				if SameExpr(root, cloned.Interface().(Expr)) {
					t.Errorf("%s: SameExpr returned true after changing slice length", fieldPath)
				}
				for j := range fv.Len() {
					checkSameExprFields(t, root, orig, fv.Index(j), fieldPath+"[0]", func(r reflect.Value) reflect.Value {
						return fieldStep(r).Index(j)
					})
				}
			case reflect.Pointer, reflect.Interface:
				if fv.IsNil() {
					continue
				}
				checkSameExprFields(t, root, orig, fv, fieldPath, fieldStep)
			case reflect.Struct:
				if fv.Type() == reflect.TypeFor[LiteralText]() {
					cloned := cloneReflect(orig)
					target := fieldStep(cloned)
					target.Set(reflect.ValueOf(NewLiteralText(fv.Interface().(LiteralText).Raw() + "X")))
					if SameExpr(root, cloned.Interface().(Expr)) {
						t.Errorf("%s: SameExpr returned true after mutating LiteralText", fieldPath)
					}
					continue
				}
				checkSameExprFields(t, root, orig, fv, fieldPath, fieldStep)
			case reflect.Invalid, reflect.Uintptr, reflect.Float32, reflect.Float64,
				reflect.Complex64, reflect.Complex128, reflect.Array, reflect.Chan,
				reflect.Func, reflect.Map, reflect.UnsafePointer:
				t.Fatalf("unhandled field kind %s at %s", fv.Kind(), fieldPath)
			}
		}
	case reflect.Invalid, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16,
		reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16,
		reflect.Uint32, reflect.Uint64, reflect.Uintptr, reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128, reflect.Array, reflect.Chan, reflect.Func,
		reflect.Map, reflect.Slice, reflect.String, reflect.UnsafePointer:
	}
}

func TestSameExprCompleteness(t *testing.T) {
	for _, typ := range allExprTypes() {
		name := typ.Elem().Name()
		t.Run(name, func(t *testing.T) {
			pop := &samePopulator{inStack: map[reflect.Type]bool{}}
			orig := pop.fill(typ)
			root := orig.Interface().(Expr)
			if !SameExpr(root, cloneReflect(orig).Interface().(Expr)) {
				t.Fatalf("SameExpr(%s, clone) = false, want true", name)
			}
			checkSameExprFields(t, root, orig, orig, name, func(r reflect.Value) reflect.Value { return r })
		})
	}
}
