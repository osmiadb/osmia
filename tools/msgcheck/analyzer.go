package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// Analyzer reports the calls that build an error or a log line from a value
// that can hold data.
var Analyzer = &analysis.Analyzer{
	Name:     "msgcheck",
	Doc:      "report errors and log lines whose message is not a constant, or whose arguments can hold data",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      run,
}

// The packages whose functions build errors and log lines, and the packages
// whose types or fields carry data or secrets.
const (
	dberrPkg   = "github.com/osmiadb/osmia/internal/dberr"
	loggingPkg = "github.com/osmiadb/osmia/internal/logging"
	eventsPkg  = "github.com/osmiadb/osmia/internal/gen/defs/events"

	typesPkg         = "github.com/osmiadb/osmia/internal/queryprocessor/types"
	decimalPkg       = "github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	numericPkg       = "github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	timevalPkg       = "github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	syntaxPkg        = "github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	keyspacePkg      = "github.com/osmiadb/osmia/internal/format/keyspace"
	logentryPkg      = "github.com/osmiadb/osmia/internal/format/logentry"
	commitrequestPkg = "github.com/osmiadb/osmia/internal/commitrequest"
	apiV1Pkg         = "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// pkgType identifies a named type or package-level symbol by package path and name.
type pkgType struct {
	pkg  string
	name string
}

// dataTypes are the named types whose values hold a value of a row, a literal,
// or a parameter. Any value derived from one of these types carries data,
// except the metadata methods in safeMethods and fields in safeFields.
var dataTypes = map[pkgType]bool{
	{typesPkg, "Value"}:                true,
	{decimalPkg, "Decimal"}:            true,
	{decimalPkg, "Sum"}:                true,
	{numericPkg, "Number"}:             true,
	{timevalPkg, "Timestamp"}:          true,
	{timevalPkg, "Date"}:               true,
	{timevalPkg, "Interval"}:           true,
	{apiV1Pkg, "Value"}:                true,
	{apiV1Pkg, "Value_BoolValue"}:      true,
	{apiV1Pkg, "Value_Int64Value"}:     true,
	{apiV1Pkg, "Value_Uint64Value"}:    true,
	{apiV1Pkg, "Value_Float64Value"}:   true,
	{apiV1Pkg, "Value_DecimalValue"}:   true,
	{apiV1Pkg, "Value_StringValue"}:    true,
	{apiV1Pkg, "Value_BytesValue"}:     true,
	{apiV1Pkg, "Value_UuidValue"}:      true,
	{apiV1Pkg, "Value_TimestampValue"}: true,
	{apiV1Pkg, "Value_DateValue"}:      true,
	{apiV1Pkg, "Value_IntervalValue"}:  true,
	{apiV1Pkg, "Value_JsonValue"}:      true,
	{apiV1Pkg, "Value_ArrayValue"}:     true,
	{apiV1Pkg, "Value_StructValue"}:    true,
	{apiV1Pkg, "Value_MapValue"}:       true,
	{apiV1Pkg, "isValue_Kind"}:         true,
	{apiV1Pkg, "Row"}:                  true,
	{apiV1Pkg, "ArrayValue"}:           true,
	{apiV1Pkg, "StructValue"}:          true,
	{apiV1Pkg, "MapValue"}:             true,
	{apiV1Pkg, "MapEntry"}:             true,
}

// taintedFields maps container types that hold both metadata and data/secrets
// to the field names and getter method names that carry data or secrets.
var taintedFields = map[pkgType][]string{
	{syntaxPkg, "Literal"}:         {"Text"},
	{syntaxPkg, "TypedLiteral"}:    {"Text"},
	{keyspacePkg, "Receipt"}:       {"Token"},
	{commitrequestPkg, "Schedule"}: {"Token"},
	{logentryPkg, "StreamEvent"}:   {"OrderingKey", "Name", "Headers", "Payload"},
	{logentryPkg, "StreamHeader"}:  {"Value"},
	{logentryPkg, "TablePut"}:      {"Value"},
	{apiV1Pkg, "QueryRequest"}:     {"Sql", "GetSql", "Params", "GetParams", "PageToken", "GetPageToken"},
	{apiV1Pkg, "SqlStep"}:          {"Sql", "GetSql", "Params", "GetParams", "PageToken", "GetPageToken"},
	{apiV1Pkg, "ControlRequest"}:   {"Sql", "GetSql", "Params", "GetParams"},
	{apiV1Pkg, "AppendBatch"}:      {"Rows", "GetRows"},
	{apiV1Pkg, "BeginTx"}:          {"IdempotencyKey", "GetIdempotencyKey"},
	{apiV1Pkg, "ExecuteTxRequest"}: {"IdempotencyKey", "GetIdempotencyKey"},
	{apiV1Pkg, "EmitMutation"}:     {"Payload", "GetPayload", "Headers", "GetHeaders", "Name", "GetName", "OrderingKey", "GetOrderingKey", "VisibleAt", "GetVisibleAt", "VisibleAfter", "GetVisibleAfter"},
	{apiV1Pkg, "Settlement"}:       {"Receipt", "GetReceipt"},
	{apiV1Pkg, "SettleAction"}:     {"Receipt", "GetReceipt"},
	{apiV1Pkg, "EmitResult"}:       {"Receipt", "GetReceipt"},
	{apiV1Pkg, "SettleResult"}:     {"Receipt", "GetReceipt"},
	{apiV1Pkg, "DeliveredMessage"}: {"Receipt", "GetReceipt", "Payload", "GetPayload", "Headers", "GetHeaders", "OrderingKey", "GetOrderingKey"},
	{apiV1Pkg, "Nak"}:              {"Reason", "GetReason"},
	{apiV1Pkg, "Term"}:             {"Reason", "GetReason"},
	{apiV1Pkg, "QueryResponse"}:    {"NextPageToken", "GetNextPageToken", "PrevPageToken", "GetPrevPageToken"},
	{apiV1Pkg, "StepResult"}:       {"NextPageToken", "GetNextPageToken", "PrevPageToken", "GetPrevPageToken"},
}

// safeMethods are methods on types of dataTypes that return only metadata
// (nullness, type kind, scale, or size/count).
var safeMethods = map[pkgType][]string{
	{typesPkg, "Value"}:     {"IsNull", "Kind", "Len", "Entries"},
	{decimalPkg, "Decimal"}: {"Scale", "IntegerDigits"},
	{numericPkg, "Number"}:  {"Digits"},
}

// safeFields are fields on types of dataTypes that hold only metadata.
var safeFields = map[pkgType][]string{
	{typesPkg, "Value"}: {"kind", "scale"},
}

// safeFuncs are package-level functions that return only sizes, counts, or
// type metadata from a value.
var safeFuncs = map[pkgType]bool{
	{"unicode/utf8", "RuneCount"}:         true,
	{"unicode/utf8", "RuneCountInString"}: true,
	{"unicode/utf8", "Valid"}:             true,
	{"unicode/utf8", "ValidString"}:       true,
	{typesPkg, "TypeOf"}:                  true,
}

// directive begins the comment that allows one place.
const directive = "//msgcheck:allow"

// attrFuncs are the functions of log/slog that build an attribute from a key
// and a value.
var attrFuncs = []string{"Any", "Bool", "Duration", "Float64", "Int", "Int64", "String", "Time", "Uint64"}

// The messages of the findings.
const (
	notConstant = "the message of an error or a log line is a constant, or a call of fmt.Sprintf with a constant format, because a message built from a value can hold data"
	notAllowed  = "an argument of an error or a log line is a constant, or has an integer, a float, or a boolean type, because another value can hold data"
	notData     = "an argument of an error or a log line is not the data of a value of a row, a literal, or a parameter, even when it is an integer, a float, or a boolean"
	notAttr     = "an attribute of a log line is a call of a function of log/slog with a constant key, so that msgcheck can check its value"
)

// place is a line of a file.
type place struct {
	file string
	line int
}

// allowance is one comment that begins with the directive.
type allowance struct {
	pos token.Pos
	// alone says that the comment is the only text of its line. Such a
	// comment allows the line after it. A comment at the end of a line of
	// code allows that line.
	alone bool
	// used says that the comment allowed a place.
	used bool
}

// varField identifies one struct field written on a specific variable.
type varField struct {
	v     *types.Var
	field *types.Var
}

// taintState holds the monotone fixed-point taint information for the non-test
// files of one package.
type taintState struct {
	vars     map[*types.Var]bool
	fields   map[varField]bool
	varFlds  map[*types.Var][]*types.Var
	funcLits map[*types.Var][]*ast.FuncLit
	retTaint map[*ast.FuncLit]bool
}

func (ts *taintState) markField(v, fld *types.Var) bool {
	k := varField{v, fld}
	if ts.fields[k] {
		return false
	}
	ts.fields[k] = true
	ts.varFlds[v] = append(ts.varFlds[v], fld)
	return true
}

func run(pass *analysis.Pass) (any, error) {
	insp := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	allowed, err := allowances(pass)
	if err != nil {
		return nil, err
	}
	ts := computeTaint(pass)

	// report reports the expression e with the message msg, unless a comment
	// allows it.
	report := func(e ast.Expr, msg string) {
		p := position(pass, e.Pos())
		if a := allowed[place{p.Filename, p.Line}]; a != nil && !a.alone {
			a.used = true
			return
		}
		if a := allowed[place{p.Filename, p.Line - 1}]; a != nil && a.alone {
			a.used = true
			return
		}
		pass.Reportf(e.Pos(), "%s; when the value is one that errors and logs may hold, such as the name of an object, write %s and the reason on the line above", msg, directive)
	}

	insp.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		if strings.HasSuffix(position(pass, call.Pos()).Filename, "_test.go") {
			return
		}
		fn := callee(pass, call)
		if fn == nil || fn.Pkg() == nil {
			return
		}
		switch {
		case isFunc(fn, dberrPkg, "New") && len(call.Args) >= 2:
			if r, ok := ast.Unparen(call.Args[0]).(*ast.CallExpr); ok {
				if m := callee(pass, r); m != nil && isMethod(m, dberrPkg, "Error", "Reason") {
					pass.Reportf(call.Pos(), "dberr.New with the reason of another *dberr.Error drops the metadata and the cause of that error; call Within on it to put text in front of its message")
				}
			}
			checkMessage(pass, ts, call.Args[1], report)
		case isFunc(fn, dberrPkg, "Internal") && len(call.Args) == 1:
			checkInternalCause(pass, ts, call.Args[0], report)
		case isMethod(fn, dberrPkg, "Error", "Within") && len(call.Args) == 1:
			checkMessage(pass, ts, call.Args[0], report)
		case isFunc(fn, dberrPkg, "Field") && len(call.Args) == 2:
			checkArg(pass, ts, call.Args[1], report)
		case isMethod(fn, loggingPkg, "Logger", "Debug") && len(call.Args) >= 2:
			checkMessage(pass, ts, call.Args[1], report)
			if call.Ellipsis.IsValid() {
				report(call.Args[len(call.Args)-1], notAttr)
				return
			}
			for _, a := range call.Args[2:] {
				checkAttr(pass, ts, a, report)
			}
		case fn.Pkg().Path() == eventsPkg && fn.Signature().Recv() == nil && returnsRecord(fn):
			for _, a := range call.Args {
				checkArg(pass, ts, a, report)
			}
		}
	})

	for _, a := range allowed {
		if !a.used {
			pass.Reportf(a.pos, "%s allows nothing here: no argument of an error or a log line on this line or on the next line needs it", directive)
		}
	}
	return nil, nil
}

// computeTaint computes the intra-procedural taint fixed point for all
// non-test files of pass.
func computeTaint(pass *analysis.Pass) *taintState {
	ts := &taintState{
		vars:     map[*types.Var]bool{},
		fields:   map[varField]bool{},
		varFlds:  map[*types.Var][]*types.Var{},
		funcLits: map[*types.Var][]*ast.FuncLit{},
		retTaint: map[*ast.FuncLit]bool{},
	}

	for _, obj := range pass.TypesInfo.Defs {
		if v, ok := obj.(*types.Var); ok && !v.IsField() && isDataType(v.Type()) {
			ts.vars[v] = true
		}
	}
	for _, obj := range pass.TypesInfo.Implicits {
		if v, ok := obj.(*types.Var); ok && !v.IsField() && isDataType(v.Type()) {
			ts.vars[v] = true
		}
	}

	var allFuncLits []*ast.FuncLit
	for _, f := range pass.Files {
		if strings.HasSuffix(position(pass, f.Pos()).Filename, "_test.go") {
			continue
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncLit:
				allFuncLits = append(allFuncLits, x)
			case *ast.AssignStmt:
				if len(x.Lhs) == len(x.Rhs) {
					for i, rhs := range x.Rhs {
						if fl, ok := ast.Unparen(rhs).(*ast.FuncLit); ok {
							if v := directVar(pass, x.Lhs[i]); v != nil {
								ts.funcLits[v] = append(ts.funcLits[v], fl)
							}
						}
					}
				}
			case *ast.ValueSpec:
				if len(x.Names) == len(x.Values) {
					for i, rhs := range x.Values {
						if fl, ok := ast.Unparen(rhs).(*ast.FuncLit); ok {
							if v := directVar(pass, x.Names[i]); v != nil {
								ts.funcLits[v] = append(ts.funcLits[v], fl)
							}
						}
					}
				}
			}
			return true
		})
	}

	markTarget := func(lhs ast.Expr) bool {
		if sel, ok := ast.Unparen(lhs).(*ast.SelectorExpr); ok {
			if fld, ok := pass.TypesInfo.Uses[sel.Sel].(*types.Var); ok && fld.IsField() {
				if rv := rootVar(pass, sel.X); rv != nil {
					return ts.markField(rv, fld)
				}
			}
		}
		v := rootVar(pass, lhs)
		if v == nil || ts.vars[v] {
			return false
		}
		ts.vars[v] = true
		return true
	}

	assignOne := func(lhs, rhs ast.Expr) bool {
		changed := false
		// For keyed struct literals assigned to a direct variable, record
		// field-level taint so sibling safe fields stay untainted.
		if lv := directVar(pass, lhs); lv != nil {
			if cl, ok := unwrapCompositeLit(rhs); ok && isKeyedStructLit(pass, cl) {
				if isDataType(pass.TypesInfo.TypeOf(cl)) {
					return markTarget(lhs)
				}
				for _, elt := range cl.Elts {
					kv := elt.(*ast.KeyValueExpr)
					if isTainted(pass, ts, kv.Value) {
						if id, ok := kv.Key.(*ast.Ident); ok {
							if fld, ok := pass.TypesInfo.Uses[id].(*types.Var); ok && fld.IsField() {
								if ts.markField(lv, fld) {
									changed = true
								}
								continue
							}
						}
						if markTarget(lhs) {
							changed = true
						}
					}
				}
				return changed
			}
			// Propagate field-level taint across struct copies and pointer aliases.
			if rv := rootVar(pass, rhs); rv != nil && len(ts.varFlds[rv]) > 0 {
				if _, isSel := ast.Unparen(rhs).(*ast.SelectorExpr); !isSel {
					for _, fld := range ts.varFlds[rv] {
						if ts.markField(lv, fld) {
							changed = true
						}
					}
				}
			}
		}
		if isTainted(pass, ts, rhs) {
			if markTarget(lhs) {
				changed = true
			}
		}
		return changed
	}

	taintFuncLitParams := func(fl *ast.FuncLit, args []ast.Expr) bool {
		if fl.Type.Params == nil {
			return false
		}
		var params []*types.Var
		for _, field := range fl.Type.Params.List {
			for _, name := range field.Names {
				if v, ok := pass.TypesInfo.Defs[name].(*types.Var); ok {
					params = append(params, v)
				}
			}
		}
		changed := false
		for i, a := range args {
			if !isTainted(pass, ts, a) && !argHasTaintedField(pass, ts, a) {
				continue
			}
			idx := min(i, len(params)-1)
			if idx >= 0 && !ts.vars[params[idx]] {
				ts.vars[params[idx]] = true
				changed = true
			}
		}
		return changed
	}

	for {
		changed := false
		for _, fl := range allFuncLits {
			if ts.retTaint[fl] {
				continue
			}
			ast.Inspect(fl.Body, func(n ast.Node) bool {
				if _, nested := n.(*ast.FuncLit); nested {
					return false
				}
				if ret, ok := n.(*ast.ReturnStmt); ok {
					for _, r := range ret.Results {
						if isTainted(pass, ts, r) {
							ts.retTaint[fl] = true
							changed = true
							return false
						}
					}
				}
				return true
			})
		}

		for _, f := range pass.Files {
			if strings.HasSuffix(position(pass, f.Pos()).Filename, "_test.go") {
				continue
			}
			ast.Inspect(f, func(n ast.Node) bool {
				switch s := n.(type) {
				case *ast.AssignStmt:
					if len(s.Lhs) == len(s.Rhs) {
						for i, rhs := range s.Rhs {
							if assignOne(s.Lhs[i], rhs) {
								changed = true
							}
						}
					} else if len(s.Rhs) == 1 && len(s.Lhs) > 1 {
						rhs := ast.Unparen(s.Rhs[0])
						if isTainted(pass, ts, rhs) {
							if _, isTA := rhs.(*ast.TypeAssertExpr); isTA {
								if markTarget(s.Lhs[0]) {
									changed = true
								}
							} else {
								for _, lhs := range s.Lhs {
									if markTarget(lhs) {
										changed = true
									}
								}
							}
						}
					}
				case *ast.ValueSpec:
					if len(s.Names) == len(s.Values) {
						for i, rhs := range s.Values {
							if assignOne(s.Names[i], rhs) {
								changed = true
							}
						}
					} else if len(s.Values) == 1 && len(s.Names) > 1 {
						if isTainted(pass, ts, s.Values[0]) {
							for _, name := range s.Names {
								if markTarget(name) {
									changed = true
								}
							}
						}
					}
				case *ast.RangeStmt:
					if isTainted(pass, ts, s.X) {
						taintKey, taintVal := rangeTaintKinds(pass.TypesInfo.TypeOf(s.X))
						if taintKey && s.Key != nil && markTarget(s.Key) {
							changed = true
						}
						if taintVal && s.Value != nil && markTarget(s.Value) {
							changed = true
						}
					}
				case *ast.TypeSwitchStmt:
					if as, ok := s.Assign.(*ast.AssignStmt); ok && len(as.Rhs) == 1 {
						if ta, ok := ast.Unparen(as.Rhs[0]).(*ast.TypeAssertExpr); ok && isTainted(pass, ts, ta.X) {
							if len(as.Lhs) == 1 && markTarget(as.Lhs[0]) {
								changed = true
							}
							for _, stmt := range s.Body.List {
								if cc, ok := stmt.(*ast.CaseClause); ok {
									if v, ok := pass.TypesInfo.Implicits[cc].(*types.Var); ok && !ts.vars[v] {
										ts.vars[v] = true
										changed = true
									}
								}
							}
						}
					}
				case *ast.SendStmt:
					if isTainted(pass, ts, s.Value) && markTarget(s.Chan) {
						changed = true
					}
				case *ast.CallExpr:
					switch fun := ast.Unparen(s.Fun).(type) {
					case *ast.FuncLit:
						if taintFuncLitParams(fun, s.Args) {
							changed = true
						}
					case *ast.Ident:
						if v, ok := pass.TypesInfo.Uses[fun].(*types.Var); ok {
							for _, fl := range ts.funcLits[v] {
								if taintFuncLitParams(fl, s.Args) {
									changed = true
								}
							}
						}
					}
				}
				return true
			})
		}
		if !changed {
			break
		}
	}
	return ts
}

func unwrapCompositeLit(e ast.Expr) (*ast.CompositeLit, bool) {
	e = ast.Unparen(e)
	if u, ok := e.(*ast.UnaryExpr); ok && u.Op == token.AND {
		e = ast.Unparen(u.X)
	}
	cl, ok := e.(*ast.CompositeLit)
	return cl, ok
}

func isKeyedStructLit(pass *analysis.Pass, cl *ast.CompositeLit) bool {
	if len(cl.Elts) == 0 {
		return false
	}
	t := pass.TypesInfo.TypeOf(cl)
	if t == nil {
		return false
	}
	if _, ok := t.Underlying().(*types.Struct); !ok {
		return false
	}
	for _, elt := range cl.Elts {
		if _, ok := elt.(*ast.KeyValueExpr); !ok {
			return false
		}
	}
	return true
}

func argHasTaintedField(pass *analysis.Pass, ts *taintState, e ast.Expr) bool {
	if rv := rootVar(pass, e); rv != nil && len(ts.varFlds[rv]) > 0 {
		if _, isSel := ast.Unparen(e).(*ast.SelectorExpr); !isSel {
			return true
		}
	}
	return false
}

// rangeTaintKinds reports whether the key and value variables of a range over
// a tainted value of type t carry data. For slices, arrays, and strings the
// key is an index or byte offset, which errors and logs may hold.
func rangeTaintKinds(t types.Type) (taintKey, taintVal bool) {
	if t == nil {
		return false, false
	}
	u := t.Underlying()
	if p, ok := u.(*types.Pointer); ok {
		u = p.Elem().Underlying()
	}
	switch u.(type) {
	case *types.Map, *types.Signature:
		return true, true
	case *types.Chan:
		return true, false
	case *types.Slice, *types.Array, *types.Basic:
		return false, true
	default:
		return true, true
	}
}

func directVar(pass *analysis.Pass, e ast.Expr) *types.Var {
	id, ok := ast.Unparen(e).(*ast.Ident)
	if !ok || id.Name == "_" {
		return nil
	}
	if obj := pass.TypesInfo.Defs[id]; obj != nil {
		if v, ok := obj.(*types.Var); ok && !v.IsField() {
			return v
		}
	}
	if obj := pass.TypesInfo.Uses[id]; obj != nil {
		if v, ok := obj.(*types.Var); ok && !v.IsField() {
			return v
		}
	}
	return nil
}

func rootVar(pass *analysis.Pass, e ast.Expr) *types.Var {
	for {
		switch x := ast.Unparen(e).(type) {
		case *ast.Ident:
			return directVar(pass, x)
		case *ast.UnaryExpr:
			if x.Op == token.AND {
				e = x.X
				continue
			}
			return nil
		case *ast.StarExpr:
			e = x.X
		case *ast.IndexExpr:
			e = x.X
		case *ast.SelectorExpr:
			e = x.X
		default:
			return nil
		}
	}
}

// isTainted reports whether e holds or is derived from user data or a secret.
func isTainted(pass *analysis.Pass, ts *taintState, e ast.Expr) bool {
	if e == nil || isConstant(pass, e) {
		return false
	}
	switch x := ast.Unparen(e).(type) {
	case *ast.Ident:
		if v := directVar(pass, x); v != nil {
			return ts.vars[v] || isDataType(v.Type())
		}
		return false
	case *ast.FuncLit:
		return ts.retTaint[x]
	case *ast.SelectorExpr:
		if isSafeFieldSelector(pass, x) {
			return false
		}
		if isTaintedFieldSelector(pass, x) {
			return true
		}
		if fld, ok := pass.TypesInfo.Uses[x.Sel].(*types.Var); ok && fld.IsField() {
			if rv := rootVar(pass, x.X); rv != nil && ts.fields[varField{rv, fld}] {
				return true
			}
		}
		if t := pass.TypesInfo.TypeOf(x); t != nil && isDataType(t) {
			return true
		}
		return isTainted(pass, ts, x.X)
	case *ast.CallExpr:
		if tv, ok := pass.TypesInfo.Types[x.Fun]; ok && tv.IsType() {
			return len(x.Args) == 1 && isTainted(pass, ts, x.Args[0])
		}
		if id, ok := ast.Unparen(x.Fun).(*ast.Ident); ok {
			if b, ok := pass.TypesInfo.Uses[id].(*types.Builtin); ok {
				switch b.Name() {
				case "len", "cap", "make", "new", "delete", "clear", "close":
					return false
				default:
					for _, a := range x.Args {
						if isTainted(pass, ts, a) {
							return true
						}
					}
					return false
				}
			}
		}
		if fl, ok := ast.Unparen(x.Fun).(*ast.FuncLit); ok && ts.retTaint[fl] {
			return true
		}
		if v := directVar(pass, x.Fun); v != nil {
			for _, fl := range ts.funcLits[v] {
				if ts.retTaint[fl] {
					return true
				}
			}
		}
		fn := callee(pass, x)
		if fn != nil {
			if isSafeCall(fn) {
				return false
			}
			if isTaintedMethodCall(fn) {
				return true
			}
		}
		if t := pass.TypesInfo.TypeOf(x); t != nil && isDataType(t) {
			return true
		}
		if sel, ok := ast.Unparen(x.Fun).(*ast.SelectorExpr); ok {
			if id, ok := ast.Unparen(sel.X).(*ast.Ident); ok {
				if _, isPkg := pass.TypesInfo.Uses[id].(*types.PkgName); !isPkg {
					if isTainted(pass, ts, sel.X) || argHasTaintedField(pass, ts, sel.X) {
						return true
					}
				}
			} else if isTainted(pass, ts, sel.X) || argHasTaintedField(pass, ts, sel.X) {
				return true
			}
		} else if isTainted(pass, ts, x.Fun) {
			return true
		}
		for _, a := range x.Args {
			if isTainted(pass, ts, a) || argHasTaintedField(pass, ts, a) {
				return true
			}
		}
		return false
	case *ast.UnaryExpr:
		return isTainted(pass, ts, x.X)
	case *ast.StarExpr:
		return isTainted(pass, ts, x.X)
	case *ast.BinaryExpr:
		return isTainted(pass, ts, x.X) || isTainted(pass, ts, x.Y)
	case *ast.IndexExpr:
		return isTainted(pass, ts, x.X) || isTainted(pass, ts, x.Index)
	case *ast.SliceExpr:
		return isTainted(pass, ts, x.X) ||
			isTainted(pass, ts, x.Low) ||
			isTainted(pass, ts, x.High) ||
			isTainted(pass, ts, x.Max)
	case *ast.TypeAssertExpr:
		return isTainted(pass, ts, x.X) || isDataType(pass.TypesInfo.TypeOf(x))
	case *ast.CompositeLit:
		if isDataType(pass.TypesInfo.TypeOf(x)) {
			return true
		}
		for _, elt := range x.Elts {
			if isTainted(pass, ts, elt) {
				return true
			}
		}
		return false
	case *ast.KeyValueExpr:
		return isTainted(pass, ts, x.Key) || isTainted(pass, ts, x.Value)
	default:
		return false
	}
}

func isDataType(t types.Type) bool {
	if t == nil {
		return false
	}
	t = types.Unalias(t)
	switch u := t.(type) {
	case *types.Named:
		if obj := u.Obj(); obj != nil && obj.Pkg() != nil {
			return dataTypes[pkgType{obj.Pkg().Path(), obj.Name()}]
		}
		return false
	case *types.Pointer:
		return isDataType(u.Elem())
	case *types.Slice:
		return isDataType(u.Elem())
	case *types.Array:
		return isDataType(u.Elem())
	case *types.Map:
		return isDataType(u.Key()) || isDataType(u.Elem())
	case *types.Chan:
		return isDataType(u.Elem())
	default:
		return false
	}
}

func namedKey(t types.Type) (pkgType, bool) {
	if t == nil {
		return pkgType{}, false
	}
	t = types.Unalias(t)
	if p, ok := t.(*types.Pointer); ok {
		t = types.Unalias(p.Elem())
	}
	if n, ok := t.(*types.Named); ok && n.Obj() != nil && n.Obj().Pkg() != nil {
		return pkgType{n.Obj().Pkg().Path(), n.Obj().Name()}, true
	}
	return pkgType{}, false
}

func isSafeFieldSelector(pass *analysis.Pass, sel *ast.SelectorExpr) bool {
	k, ok := namedKey(pass.TypesInfo.TypeOf(sel.X))
	if !ok {
		return false
	}
	fields, ok := safeFields[k]
	return ok && slices.Contains(fields, sel.Sel.Name)
}

func isTaintedFieldSelector(pass *analysis.Pass, sel *ast.SelectorExpr) bool {
	k, ok := namedKey(pass.TypesInfo.TypeOf(sel.X))
	if !ok {
		return false
	}
	fields, ok := taintedFields[k]
	return ok && slices.Contains(fields, sel.Sel.Name)
}

func isTaintedMethodCall(fn *types.Func) bool {
	r := fn.Signature().Recv()
	if r == nil {
		return false
	}
	k, ok := namedKey(r.Type())
	if !ok {
		return false
	}
	fields, ok := taintedFields[k]
	return ok && slices.Contains(fields, fn.Name())
}

func isSafeCall(fn *types.Func) bool {
	if fn.Pkg() == nil {
		return false
	}
	if r := fn.Signature().Recv(); r != nil {
		if k, ok := namedKey(r.Type()); ok {
			if ms, ok := safeMethods[k]; ok && slices.Contains(ms, fn.Name()) {
				return true
			}
		}
		return false
	}
	return safeFuncs[pkgType{fn.Pkg().Path(), fn.Name()}]
}

// checkMessage reports the message e of an error or a log line when it is
// not a constant, or a call of fmt.Sprintf with a constant format and allowed
// arguments.
func checkMessage(pass *analysis.Pass, ts *taintState, e ast.Expr, report func(ast.Expr, string)) {
	if isConstant(pass, e) {
		return
	}
	if call, ok := ast.Unparen(e).(*ast.CallExpr); ok {
		if fn := callee(pass, call); fn != nil && fn.Pkg() != nil && isFunc(fn, "fmt", "Sprintf") && len(call.Args) >= 1 && isConstant(pass, call.Args[0]) {
			if call.Ellipsis.IsValid() {
				report(call.Args[len(call.Args)-1], notAllowed)
				return
			}
			for _, a := range call.Args[1:] {
				checkArg(pass, ts, a, report)
			}
			return
		}
	}
	report(e, notConstant)
}

// checkInternalCause reports any tainted argument of fmt.Errorf passed to
// dberr.Internal, because the server logs the cause in internal_error.
func checkInternalCause(pass *analysis.Pass, ts *taintState, e ast.Expr, report func(ast.Expr, string)) {
	call, ok := ast.Unparen(e).(*ast.CallExpr)
	if !ok {
		return
	}
	fn := callee(pass, call)
	if fn == nil || fn.Pkg() == nil || !isFunc(fn, "fmt", "Errorf") || len(call.Args) < 2 {
		return
	}
	for _, a := range call.Args[1:] {
		if isTainted(pass, ts, a) {
			report(a, notData)
		}
	}
}

// checkArg reports the argument e when it is not a constant, and its type is
// not an integer, a float, or a boolean type. It also reports e when it reads
// or derives from user data or a secret.
func checkArg(pass *analysis.Pass, ts *taintState, e ast.Expr, report func(ast.Expr, string)) {
	if isConstant(pass, e) {
		return
	}
	if isTainted(pass, ts, e) {
		report(e, notData)
		return
	}
	if b, ok := pass.TypesInfo.TypeOf(e).Underlying().(*types.Basic); ok && b.Info()&(types.IsInteger|types.IsFloat|types.IsBoolean) != 0 {
		return
	}
	report(e, notAllowed)
}

// checkAttr reports the attribute e of a log line when it is not a call of a
// function of log/slog with a constant key, and checks the value.
func checkAttr(pass *analysis.Pass, ts *taintState, e ast.Expr, report func(ast.Expr, string)) {
	call, ok := ast.Unparen(e).(*ast.CallExpr)
	if !ok {
		report(e, notAttr)
		return
	}
	fn := callee(pass, call)
	if fn == nil || fn.Pkg() == nil || !slices.ContainsFunc(attrFuncs, func(name string) bool { return isFunc(fn, "log/slog", name) }) || len(call.Args) != 2 || !isConstant(pass, call.Args[0]) {
		report(e, notAttr)
		return
	}
	checkArg(pass, ts, call.Args[1], report)
}

// isConstant reports whether e is a constant expression.
func isConstant(pass *analysis.Pass, e ast.Expr) bool {
	tv, ok := pass.TypesInfo.Types[e]
	return ok && (tv.Value != nil || tv.IsNil())
}

// callee returns the function or the method that call calls, or nil when it
// calls something else, such as a function value.
func callee(pass *analysis.Pass, call *ast.CallExpr) *types.Func {
	return calleeExpr(pass, call.Fun)
}

func calleeExpr(pass *analysis.Pass, expr ast.Expr) *types.Func {
	var id *ast.Ident
	switch f := ast.Unparen(expr).(type) {
	case *ast.Ident:
		id = f
	case *ast.SelectorExpr:
		id = f.Sel
	case *ast.IndexExpr:
		return calleeExpr(pass, f.X)
	case *ast.IndexListExpr:
		return calleeExpr(pass, f.X)
	default:
		return nil
	}
	fn, _ := pass.TypesInfo.Uses[id].(*types.Func)
	return fn
}

// isFunc reports whether fn is the function name of the package with the
// path pkg.
func isFunc(fn *types.Func, pkg, name string) bool {
	return fn.Pkg().Path() == pkg && fn.Name() == name && fn.Signature().Recv() == nil
}

// isMethod reports whether fn is the method name of the type recv of the
// package with the path pkg, or of a pointer to that type.
func isMethod(fn *types.Func, pkg, recv, name string) bool {
	r := fn.Signature().Recv()
	if r == nil || fn.Name() != name || fn.Pkg().Path() != pkg {
		return false
	}
	t := r.Type()
	if p, ok := t.(*types.Pointer); ok {
		t = p.Elem()
	}
	named, ok := t.(*types.Named)
	return ok && named.Obj().Name() == recv
}

// returnsRecord reports whether fn returns one Record of the package of the
// events.
func returnsRecord(fn *types.Func) bool {
	res := fn.Signature().Results()
	if res.Len() != 1 {
		return false
	}
	named, ok := res.At(0).Type().(*types.Named)
	return ok && named.Obj().Name() == "Record" && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == eventsPkg
}

// allowances returns the comments of the package that begin with the
// directive, by their place. It reports a comment that gives no reason.
func allowances(pass *analysis.Pass) (map[place]*allowance, error) {
	allowed := map[place]*allowance{}
	for _, f := range pass.Files {
		var src []byte
		for _, group := range f.Comments {
			for _, c := range group.List {
				reason, ok := strings.CutPrefix(c.Text, directive)
				if !ok || reason != "" && !strings.HasPrefix(reason, " ") {
					continue
				}
				if strings.TrimSpace(reason) == "" {
					pass.Reportf(c.Pos(), "%s needs the reason after it", directive)
				}
				tf := pass.Fset.File(c.Pos())
				p := position(pass, c.Pos())
				if src == nil {
					b, err := pass.ReadFile(p.Filename)
					if err != nil {
						return nil, err
					}
					src = b
				}
				before := src[tf.Offset(tf.LineStart(p.Line)):tf.Offset(c.Pos())]
				allowed[place{p.Filename, p.Line}] = &allowance{pos: c.Pos(), alone: strings.TrimSpace(string(before)) == ""}
			}
		}
	}
	return allowed, nil
}

// position returns the file and the line of pos as they are in the file. A
// line directive does not change them.
func position(pass *analysis.Pass, pos token.Pos) token.Position {
	return pass.Fset.PositionFor(pos, false)
}
