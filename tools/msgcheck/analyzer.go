package main

import (
	"fmt"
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
// that can hold data, and the places that could put any string into the name
// of a dberr.Named.
var Analyzer = newAnalyzer(namedTypes)

// newAnalyzer returns the analyzer that allows dberr.Named only on the types
// of named.
func newAnalyzer(named map[pkgType]string) *analysis.Analyzer {
	return &analysis.Analyzer{
		Name:      "msgcheck",
		Doc:       "report errors and log lines whose message is not a constant, or whose arguments can hold data",
		Requires:  []*analysis.Analyzer{inspect.Analyzer},
		FactTypes: []analysis.Fact{(*funcSummaryFact)(nil)},
		Run: func(pass *analysis.Pass) (any, error) {
			checkOrigins(pass, named)
			return run(pass)
		},
	}
}

// The packages whose functions build errors and log lines, and the packages
// whose types or fields carry data or secrets.
const (
	moduleInternal = "github.com/osmiadb/osmia/internal/"

	dberrPkg   = "github.com/osmiadb/osmia/internal/dberr"
	diskerrPkg = "github.com/osmiadb/osmia/internal/environment/diskerr"
	haltPkg    = "github.com/osmiadb/osmia/internal/process/halt"
	loggingPkg = "github.com/osmiadb/osmia/internal/logging"
	eventsPkg  = "github.com/osmiadb/osmia/internal/gen/defs/events"
	configPkg  = "github.com/osmiadb/osmia/internal/process/config"

	fencetokenPkg    = "github.com/osmiadb/osmia/internal/fencetoken"
	outboxkeyPkg     = "github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	typesPkg         = "github.com/osmiadb/osmia/internal/queryprocessor/types"
	catalogPkg       = "github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	decimalPkg       = "github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	numericPkg       = "github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	timevalPkg       = "github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	syntaxPkg        = "github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	streamkeyPkg     = "github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	logentryPkg      = "github.com/osmiadb/osmia/internal/format/logentry"
	commitrequestPkg = "github.com/osmiadb/osmia/internal/commitrequest"
	apiV1Pkg         = "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// paramReq encodes the sink requirements placed on a formal parameter or
// receiver of a named function or method.
type paramReq uint8

const (
	reqNone      paramReq = 0
	reqSafeCause paramReq = 1 << 0
	reqSafeArg   paramReq = 1 << 1
	reqConstMsg  paramReq = 1 << 2
)

func (r paramReq) String() string {
	var parts []string
	if r&reqConstMsg != 0 {
		parts = append(parts, "constMsg")
	}
	if r&reqSafeArg != 0 {
		parts = append(parts, "safeArg")
	}
	if r&reqSafeCause != 0 {
		parts = append(parts, "safeCause")
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, "|")
}

// deps is the set of the sources that flow into a value: data or a secret,
// the receiver, and the formal parameters by their index. It has no limit on
// the number of the parameters. A deps is a value: its methods never change
// the words of a deps, so two values can share them.
type deps struct {
	// Bits holds bit 0 for data or a secret, bit 1 for the receiver, and bit
	// 2+i for the parameter i. Its last word is never 0.
	Bits []uint64
}

var (
	depAlways = deps{Bits: []uint64{1}}
	depRecv   = deps{Bits: []uint64{2}}
)

func depBit(n int) deps {
	b := make([]uint64, n/64+1)
	b[n/64] = 1 << uint(n%64)
	return deps{Bits: b}
}

func depParam(i int) deps { return depBit(i + 2) }

func (d deps) bit(n int) bool {
	return n/64 < len(d.Bits) && d.Bits[n/64]&(1<<uint(n%64)) != 0
}

func (d deps) empty() bool { return len(d.Bits) == 0 }

func (d deps) always() bool { return d.bit(0) }

func (d deps) recv() bool { return d.bit(1) }

func (d deps) param(i int) bool { return d.bit(i + 2) }

// or returns the union of d and o.
func (d deps) or(o deps) deps {
	if o.covered(d) {
		return d
	}
	if d.covered(o) {
		return o
	}
	long, short := d.Bits, o.Bits
	if len(long) < len(short) {
		long, short = short, long
	}
	b := slices.Clone(long)
	for i, w := range short {
		b[i] |= w
	}
	return deps{Bits: b}
}

// covered reports whether every source of d is in o.
func (d deps) covered(o deps) bool {
	for i, w := range d.Bits {
		if i >= len(o.Bits) || w&^o.Bits[i] != 0 {
			return false
		}
	}
	return true
}

// keep returns the sources of d that are also in o, or that are not in o
// when not is true.
func (d deps) keep(o deps, not bool) deps {
	b := make([]uint64, len(d.Bits))
	for i, w := range d.Bits {
		var ow uint64
		if i < len(o.Bits) {
			ow = o.Bits[i]
		}
		if not {
			b[i] = w &^ ow
		} else {
			b[i] = w & ow
		}
	}
	for len(b) > 0 && b[len(b)-1] == 0 {
		b = b[:len(b)-1]
	}
	if len(b) == 0 {
		return deps{}
	}
	return deps{Bits: b}
}

// and returns the sources of d that are in o.
func (d deps) and(o deps) deps { return d.keep(o, false) }

// without returns the sources of d that are not in o.
func (d deps) without(o deps) deps { return d.keep(o, true) }

// meets reports whether d and o have a source in common.
func (d deps) meets(o deps) bool { return !d.and(o).empty() }

func (d deps) String() string {
	var parts []string
	for n := range len(d.Bits) * 64 {
		if !d.bit(n) {
			continue
		}
		switch n {
		case 0:
			parts = append(parts, "always")
		case 1:
			parts = append(parts, "recv")
		default:
			parts = append(parts, fmt.Sprintf("p%d", n-2))
		}
	}
	return strings.Join(parts, ",")
}

// funcSummaryFact summarizes a named function or method's parameter sink
// requirements and return taint dependencies across packages.
type funcSummaryFact struct {
	ParamReqs       []paramReq
	RecvReq         paramReq
	ReturnTaint     []deps
	ReturnSafeCause bool
	CleanReturn     bool
}

func (*funcSummaryFact) AFact() {}

func (f *funcSummaryFact) String() string {
	var parts []string
	if f.RecvReq != reqNone {
		parts = append(parts, "recv:"+f.RecvReq.String())
	}
	for i, r := range f.ParamReqs {
		if r != reqNone {
			parts = append(parts, fmt.Sprintf("p%d:%s", i, r))
		}
	}
	for i, m := range f.ReturnTaint {
		if !m.empty() {
			parts = append(parts, fmt.Sprintf("r%d:%s", i, m))
		}
	}
	if f.ReturnSafeCause {
		parts = append(parts, "safeCause")
	}
	if f.CleanReturn {
		parts = append(parts, "cleanReturn")
	}
	return strings.Join(parts, " ")
}

func (f *funcSummaryFact) hasStrictParamReq() bool {
	if f.RecvReq&(reqConstMsg|reqSafeArg) != 0 {
		return true
	}
	for _, r := range f.ParamReqs {
		if r&(reqConstMsg|reqSafeArg) != 0 {
			return true
		}
	}
	return false
}

func (f *funcSummaryFact) hasParamReq() bool {
	if f.RecvReq != reqNone {
		return true
	}
	for _, r := range f.ParamReqs {
		if r != reqNone {
			return true
		}
	}
	return false
}

func (f *funcSummaryFact) nonTrivial() bool {
	if f.hasParamReq() || f.ReturnSafeCause || f.CleanReturn {
		return true
	}
	for _, m := range f.ReturnTaint {
		if !m.empty() {
			return true
		}
	}
	return false
}

var errorInterface = types.Universe.Lookup("error").Type().Underlying().(*types.Interface)

func isErrorType(t types.Type) bool {
	return t != nil && types.Implements(t, errorInterface)
}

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
	{syntaxPkg, "Literal"}:                {"Text"},
	{syntaxPkg, "TypedLiteral"}:           {"Text"},
	{streamkeyPkg, "Receipt"}:             {"Token"},
	{commitrequestPkg, "Schedule"}:        {"Token"},
	{logentryPkg, "StreamEvent"}:          {"OrderingKey", "Name", "Headers", "Payload"},
	{logentryPkg, "StreamHeader"}:         {"Value"},
	{logentryPkg, "TablePut"}:             {"Value"},
	{apiV1Pkg, "QueryRequest"}:            {"Sql", "GetSql", "Params", "GetParams", "PageToken", "GetPageToken", "FenceToken", "GetFenceToken"},
	{apiV1Pkg, "SqlStep"}:                 {"Sql", "GetSql", "Params", "GetParams", "PageToken", "GetPageToken"},
	{apiV1Pkg, "ControlRequest"}:          {"Sql", "GetSql", "Params", "GetParams"},
	{apiV1Pkg, "StartJobRequest"}:         {"Sql", "GetSql", "Params", "GetParams", "IdempotencyKey", "GetIdempotencyKey", "FenceToken", "GetFenceToken"},
	{apiV1Pkg, "ControlJobRequest"}:       {"Sql", "GetSql", "Params", "GetParams", "FenceToken", "GetFenceToken"},
	{apiV1Pkg, "BeginTx"}:                 {"IdempotencyKey", "GetIdempotencyKey", "IdempotencyFingerprint", "GetIdempotencyFingerprint", "FenceToken", "GetFenceToken"},
	{apiV1Pkg, "ExecuteTxRequest"}:        {"IdempotencyKey", "GetIdempotencyKey", "FenceToken", "GetFenceToken"},
	{apiV1Pkg, "ExecuteCatalogTxRequest"}: {"IdempotencyKey", "GetIdempotencyKey"},
	{apiV1Pkg, "ExtendRequest"}:           {"Receipt", "GetReceipt"},
	{apiV1Pkg, "DeliveredMessage"}:        {"Receipt", "GetReceipt", "Payload", "GetPayload", "Headers", "GetHeaders", "OrderingKey", "GetOrderingKey"},
	{apiV1Pkg, "QueryResponse"}:           {"NextPageToken", "GetNextPageToken", "PrevPageToken", "GetPrevPageToken"},
	{apiV1Pkg, "StepResult"}:              {"NextPageToken", "GetNextPageToken", "PrevPageToken", "GetPrevPageToken"},
}

// safeMethods are methods on types of dataTypes that return only metadata
// (nullness, type kind, scale, or size/count).
var safeMethods = map[pkgType][]string{
	{typesPkg, "Value"}:     {"IsNull", "Kind", "Len", "Entries"},
	{decimalPkg, "Decimal"}: {"Scale", "IntegerDigits"},
	{numericPkg, "Number"}:  {"Digits", "integerDigits", "scale"},
}

// safeFields are fields on types of dataTypes or schema descriptors that hold
// only metadata (not row data or secrets).
var safeFields = map[pkgType][]string{
	{typesPkg, "Value"}:   {"kind", "scale"},
	{catalogPkg, "Table"}: {"TTLInterval"},
}

// safeFuncs are package-level functions that return only sizes, counts, or
// type metadata from a value.
var safeFuncs = map[pkgType]bool{
	{"unicode/utf8", "RuneCount"}:         true,
	{"unicode/utf8", "RuneCountInString"}: true,
	{"unicode/utf8", "Valid"}:             true,
	{"unicode/utf8", "ValidString"}:       true,
	{"errors", "Is"}:                      true,
	{typesPkg, "TypeOf"}:                  true,
	{catalogPkg, "DecodeDescriptor"}:      true,
}

// directive begins the comment that allows one place.
const directive = "//msgcheck:allow"

// attrFuncs are the functions of log/slog that build an attribute from a key
// and a value.
var attrFuncs = []string{"Any", "Bool", "Duration", "Float64", "Int", "Int64", "String", "Time", "Uint64"}

// The messages of the findings.
const (
	notConstant  = "the message of an error or a log line is a constant, or a call of fmt.Sprintf with a constant format, because a message built from a value can hold data"
	notAllowed   = "an argument of an error or a log line is a constant, or has an integer, a float, or a boolean type, because another value can hold data"
	notData      = "an argument of an error or a log line is not the data of a value of a row, a literal, or a parameter, even when it is an integer, a float, or a boolean"
	notAttr      = "an attribute of a log line is a call of a function of log/slog with a constant key, so that msgcheck can check its value"
	notFuncValue = "a function whose parameter flows into an error or log sink cannot be used as a function value, because msgcheck cannot check its callers"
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

// funcInfo holds metadata for one named function or method declared in the
// current package.
type funcInfo struct {
	fn       *types.Func
	decl     *ast.FuncDecl
	recv     *types.Var
	params   []*types.Var
	paramIdx map[*types.Var]int
}

// taintState holds the monotone fixed-point taint and parameter-dependency
// information for the non-test files of one package.
type taintState struct {
	pass         *analysis.Pass
	vars         map[*types.Var]deps
	errVars      map[*types.Var]deps
	fields       map[varField]deps
	varFlds      map[*types.Var][]*types.Var
	funcLits     map[*types.Var][]*ast.FuncLit
	retTaint     map[*ast.FuncLit][]deps
	funcs        map[*types.Func]*funcInfo
	summaries    map[*types.Func]*funcSummaryFact
	reassigned   map[*types.Var]bool
	directCall   map[*types.Func]int
	escaped      map[*types.Func]bool
	localIface   map[string]bool
	calleeIdents map[*ast.Ident]bool
}

func (ts *taintState) addErrVar(v *types.Var, mask deps) bool {
	if v == nil || mask.empty() {
		return false
	}
	prev := ts.errVars[v]
	if mask.covered(prev) {
		return false
	}
	ts.errVars[v] = prev.or(mask)
	return true
}

func (ts *taintState) addVar(v *types.Var, mask deps) bool {
	if v == nil || mask.empty() {
		return false
	}
	prev := ts.vars[v]
	if mask.covered(prev) {
		return false
	}
	ts.vars[v] = prev.or(mask)
	return true
}

func (ts *taintState) addField(v, fld *types.Var, mask deps) bool {
	if v == nil || fld == nil || mask.empty() {
		return false
	}
	k := varField{v, fld}
	prev := ts.fields[k]
	if mask.covered(prev) {
		return false
	}
	if prev.empty() {
		ts.varFlds[v] = append(ts.varFlds[v], fld)
	}
	ts.fields[k] = prev.or(mask)
	return true
}

func (ts *taintState) varFieldsMask(v *types.Var) deps {
	var m deps
	for _, fld := range ts.varFlds[v] {
		m = m.or(ts.fields[varField{v, fld}])
	}
	return m
}

func (ts *taintState) lookupSummary(fn *types.Func) *funcSummaryFact {
	if fn == nil {
		return nil
	}
	orig := fn.Origin()
	if orig.Pkg() == ts.pass.Pkg {
		return ts.summaries[orig]
	}
	if orig.Pkg() == nil {
		return nil
	}
	var fact funcSummaryFact
	if ts.pass.ImportObjectFact(orig, &fact) {
		return &fact
	}
	return nil
}

// canDeferToCallers reports whether a formal parameter of fn flowing into a
// sink may defer its requirement to call sites instead of reporting inside fn.
func (ts *taintState) canDeferToCallers(fn *types.Func) bool {
	if fn == nil || ts.escaped[fn] {
		return false
	}
	if !fn.Exported() {
		if ts.directCall[fn] == 0 {
			return false
		}
		if fn.Signature().Recv() != nil && ts.localIface[fn.Name()] {
			return false
		}
		return true
	}
	// Exported package-level helpers inside internal/ are only callable within
	// this repository, so every caller is checked via funcSummaryFact.
	return fn.Signature().Recv() == nil && strings.HasPrefix(ts.pass.Pkg.Path(), moduleInternal)
}

func (ts *taintState) directParamIndex(fn *types.Func, e ast.Expr) (int, bool) {
	fi := ts.funcs[fn]
	if fi == nil {
		return -1, false
	}
	v := directVar(ts.pass, e)
	if v == nil || ts.reassigned[v] {
		return -1, false
	}
	idx, ok := fi.paramIdx[v]
	return idx, ok
}

func hasAllowance(pass *analysis.Pass, allowed map[place]*allowance, e ast.Expr) *allowance {
	p := position(pass, e.Pos())
	if a := allowed[place{p.Filename, p.Line}]; a != nil && !a.alone {
		return a
	}
	if a := allowed[place{p.Filename, p.Line - 1}]; a != nil && a.alone {
		return a
	}
	return nil
}

func run(pass *analysis.Pass) (any, error) {
	insp := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	allowed, err := allowances(pass)
	if err != nil {
		return nil, err
	}
	ts := computeTaintAndSummaries(pass, allowed)

	// Export non-trivial summaries for all named functions and methods.
	for fn, sum := range ts.summaries {
		if sum.nonTrivial() {
			pass.ExportObjectFact(fn, sum)
		}
	}

	// report reports the expression e with the message msg, unless a comment
	// allows it.
	report := func(e ast.Expr, msg string) {
		if a := hasAllowance(pass, allowed, e); a != nil {
			a.used = true
			return
		}
		pass.Reportf(e.Pos(), "%s; when the value is one that errors and logs may hold, such as the name of an object, write %s and the reason on the line above", msg, directive)
	}

	var funcStack []*types.Func
	insp.Nodes([]ast.Node{(*ast.FuncDecl)(nil), (*ast.CallExpr)(nil), (*ast.Ident)(nil)}, func(n ast.Node, push bool) bool {
		switch node := n.(type) {
		case *ast.FuncDecl:
			if push {
				if isTestFile(pass, node.Pos()) {
					return false
				}
				fn, _ := pass.TypesInfo.Defs[node.Name].(*types.Func)
				funcStack = append(funcStack, fn)
			} else {
				funcStack = funcStack[:len(funcStack)-1]
			}
			return true
		case *ast.CallExpr:
			if !push || isTestFile(pass, node.Pos()) {
				return false
			}
			var curFn *types.Func
			if len(funcStack) > 0 {
				curFn = funcStack[len(funcStack)-1]
			}
			checkCall(pass, ts, allowed, curFn, node, report)
			return true
		case *ast.Ident:
			if !push || isTestFile(pass, node.Pos()) {
				return false
			}
			// Reject using an imported function with strict sink requirements
			// as a function value, because its callers cannot be checked.
			fn, ok := pass.TypesInfo.Uses[node].(*types.Func)
			if !ok || fn.Pkg() == nil || fn.Pkg() == pass.Pkg {
				return true
			}
			if ts.calleeIdents[node] {
				return true
			}
			if sum := ts.lookupSummary(fn); sum != nil && sum.hasStrictParamReq() {
				report(node, notFuncValue)
			}
			return true
		}
		return true
	})

	for _, a := range allowed {
		if !a.used {
			pass.Reportf(a.pos, "%s allows nothing here: no argument of an error or a log line on this line or on the next line needs it", directive)
		}
	}
	return nil, nil
}

// checkCall validates built-in error/log/halt/diskerr sinks and calls to any
// function carrying a funcSummaryFact.
func checkCall(
	pass *analysis.Pass,
	ts *taintState,
	allowed map[place]*allowance,
	curFn *types.Func,
	call *ast.CallExpr,
	report func(ast.Expr, string),
) {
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
		checkExprReq(pass, ts, allowed, curFn, call.Args[1], reqConstMsg, report)
		return
	case isFunc(fn, dberrPkg, "Internal") && len(call.Args) == 1:
		checkSafeCause(pass, ts, curFn, call.Args[0], report)
		return
	case isFunc(fn, diskerrPkg, "Corrupted") && len(call.Args) == 1:
		checkSafeCause(pass, ts, curFn, call.Args[0], report)
		return
	case isFunc(fn, diskerrPkg, "WriteFailed") && len(call.Args) == 1:
		checkSafeCause(pass, ts, curFn, call.Args[0], report)
		return
	case isFunc(fn, diskerrPkg, "Defect") && len(call.Args) == 1:
		checkSafeCause(pass, ts, curFn, call.Args[0], report)
		return
	case isMethod(fn, haltPkg, "Halter", "Stop") && len(call.Args) == 2:
		checkSafeCause(pass, ts, curFn, call.Args[1], report)
		return
	case isFunc(fn, haltPkg, "Record") && len(call.Args) == 1:
		checkSafeCause(pass, ts, curFn, call.Args[0], report)
		return
	case isMethod(fn, dberrPkg, "Error", "Within") && len(call.Args) == 1:
		checkExprReq(pass, ts, allowed, curFn, call.Args[0], reqConstMsg, report)
		return
	case isFieldFunc(fn) && len(call.Args) == 2:
		checkExprReq(pass, ts, allowed, curFn, call.Args[1], reqSafeArg, report)
		return
	case isFunc(fn, dberrPkg, "Const") && len(call.Args) == 1:
		checkExprReq(pass, ts, allowed, curFn, call.Args[0], reqConstMsg, report)
		return
	case isFunc(fn, dberrPkg, "Sprintf") && len(call.Args) >= 1:
		checkExprReq(pass, ts, allowed, curFn, call.Args[0], reqConstMsg, report)
		if call.Ellipsis.IsValid() {
			report(call.Args[len(call.Args)-1], notAllowed)
			return
		}
		for _, a := range call.Args[1:] {
			checkExprReq(pass, ts, allowed, curFn, a, reqSafeArg, report)
		}
		return
	case isMethod(fn, loggingPkg, "Logger", "Debug") && len(call.Args) >= 2:
		checkExprReq(pass, ts, allowed, curFn, call.Args[1], reqConstMsg, report)
		if call.Ellipsis.IsValid() {
			report(call.Args[len(call.Args)-1], notAttr)
			return
		}
		for _, a := range call.Args[2:] {
			checkAttr(pass, ts, allowed, curFn, a, report)
		}
		return
	case fn.Pkg().Path() == eventsPkg && fn.Signature().Recv() == nil && returnsRecord(fn):
		for i, a := range call.Args {
			if fn.Name() == "ServerStarted" && i == 2 && isConfigSettingsCall(pass, ts, curFn, a) {
				continue
			}
			checkExprReq(pass, ts, allowed, curFn, a, reqSafeArg, report)
		}
		return
	}

	// Check propagated requirements from funcSummaryFact on the callee.
	sum := ts.lookupSummary(fn)
	if sum == nil || !sum.hasParamReq() {
		return
	}
	if sum.RecvReq != reqNone {
		if sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr); ok {
			checkExprReq(pass, ts, allowed, curFn, sel.X, sum.RecvReq, report)
		}
	}
	sig := fn.Signature()
	for i, arg := range call.Args {
		pIdx := paramIndexForArg(sig, i)
		if pIdx < 0 || pIdx >= len(sum.ParamReqs) {
			continue
		}
		req := sum.ParamReqs[pIdx]
		if req == reqNone {
			continue
		}
		checkExprReq(pass, ts, allowed, curFn, arg, req, report)
	}
}

func paramIndexForArg(sig *types.Signature, argIdx int) int {
	n := sig.Params().Len()
	if n == 0 {
		return -1
	}
	if sig.Variadic() && argIdx >= n-1 {
		return n - 1
	}
	if argIdx >= n {
		return -1
	}
	return argIdx
}

func checkExprReq(
	pass *analysis.Pass,
	ts *taintState,
	allowed map[place]*allowance,
	curFn *types.Func,
	e ast.Expr,
	req paramReq,
	report func(ast.Expr, string),
) {
	if req == reqNone {
		return
	}
	// If e is directly an unmodified formal parameter of a deferrable helper
	// and has no explicit //msgcheck:allow here, defer non-taint checks to the
	// helper's call sites (still report if the parameter type itself is data).
	if hasAllowance(pass, allowed, e) == nil && ts.canDeferToCallers(curFn) {
		if _, isParam := ts.directParamIndex(curFn, e); isParam && !isTaintedIn(pass, ts, curFn, e) {
			return
		}
	}
	switch {
	case req&reqSafeArg != 0:
		checkArg(pass, ts, curFn, e, report)
	case req&reqConstMsg != 0:
		checkMessage(pass, ts, allowed, curFn, e, report)
	case req&reqSafeCause != 0:
		checkSafeCause(pass, ts, curFn, e, report)
	}
}

// computeTaintAndSummaries computes the intra-package taint, parameter
// dependency sets, return taint summaries, and parameter sink requirements
// to a fixed point for all non-test files of pass.
func computeTaintAndSummaries(pass *analysis.Pass, allowed map[place]*allowance) *taintState {
	ts := &taintState{
		pass:         pass,
		vars:         map[*types.Var]deps{},
		errVars:      map[*types.Var]deps{},
		fields:       map[varField]deps{},
		varFlds:      map[*types.Var][]*types.Var{},
		funcLits:     map[*types.Var][]*ast.FuncLit{},
		retTaint:     map[*ast.FuncLit][]deps{},
		funcs:        map[*types.Func]*funcInfo{},
		summaries:    map[*types.Func]*funcSummaryFact{},
		reassigned:   map[*types.Var]bool{},
		directCall:   map[*types.Func]int{},
		escaped:      map[*types.Func]bool{},
		localIface:   map[string]bool{},
		calleeIdents: map[*ast.Ident]bool{},
	}

	// Seed data-typed local variables (excluding formal parameters and
	// receivers of named functions, whose dependency flows via depParam/depRecv
	// so safeFields passed to methods like Interval.Micros stay untainted).
	formalVars := map[*types.Var]bool{}
	for _, f := range pass.Files {
		if isTestFile(pass, f.Pos()) {
			continue
		}
		for _, decl := range f.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			if fd.Recv != nil {
				for _, fld := range fd.Recv.List {
					for _, name := range fld.Names {
						if v, ok := pass.TypesInfo.Defs[name].(*types.Var); ok {
							formalVars[v] = true
						}
					}
				}
			}
			if fd.Type.Params != nil {
				for _, fld := range fd.Type.Params.List {
					for _, name := range fld.Names {
						if v, ok := pass.TypesInfo.Defs[name].(*types.Var); ok {
							formalVars[v] = true
						}
					}
				}
			}
		}
	}
	for _, obj := range pass.TypesInfo.Defs {
		if v, ok := obj.(*types.Var); ok && !v.IsField() && !formalVars[v] && isDataType(v.Type()) {
			ts.vars[v] = ts.vars[v].or(depAlways)
		}
	}
	for _, obj := range pass.TypesInfo.Implicits {
		if v, ok := obj.(*types.Var); ok && !v.IsField() && !formalVars[v] && isDataType(v.Type()) {
			ts.vars[v] = ts.vars[v].or(depAlways)
		}
	}

	// Collect local interface method names, function declarations, direct call
	// callee identifiers, function literals, and reassigned variables.
	calleeIdents := ts.calleeIdents
	var allFuncLits []*ast.FuncLit
	var funcList []*funcInfo

	for _, f := range pass.Files {
		if isTestFile(pass, f.Pos()) {
			continue
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.InterfaceType:
				if x.Methods != nil {
					for _, fld := range x.Methods.List {
						for _, name := range fld.Names {
							ts.localIface[name.Name] = true
						}
					}
				}
			case *ast.FuncDecl:
				if x.Body == nil {
					return true
				}
				fn, ok := pass.TypesInfo.Defs[x.Name].(*types.Func)
				if !ok {
					return true
				}
				fi := &funcInfo{
					fn:       fn,
					decl:     x,
					paramIdx: map[*types.Var]int{},
				}
				if x.Recv != nil {
					for _, fld := range x.Recv.List {
						for _, name := range fld.Names {
							if v, ok := pass.TypesInfo.Defs[name].(*types.Var); ok {
								fi.recv = v
								ts.vars[v] = ts.vars[v].or(depRecv)
								if isErrorType(v.Type()) {
									ts.errVars[v] = ts.errVars[v].or(depRecv)
								}
							}
						}
					}
				}
				if x.Type.Params != nil {
					idx := 0
					for _, fld := range x.Type.Params.List {
						if len(fld.Names) == 0 {
							fi.params = append(fi.params, nil)
							idx++
							continue
						}
						for _, name := range fld.Names {
							v, _ := pass.TypesInfo.Defs[name].(*types.Var)
							fi.params = append(fi.params, v)
							if v != nil {
								fi.paramIdx[v] = idx
								ts.vars[v] = ts.vars[v].or(depParam(idx))
								if isErrorType(v.Type()) {
									ts.errVars[v] = ts.errVars[v].or(depParam(idx))
								}
							}
							idx++
						}
					}
				}
				ts.funcs[fn] = fi
				funcList = append(funcList, fi)
				ts.summaries[fn] = &funcSummaryFact{
					ParamReqs:   make([]paramReq, len(fi.params)),
					ReturnTaint: make([]deps, fn.Signature().Results().Len()),
				}
			case *ast.FuncLit:
				allFuncLits = append(allFuncLits, x)
			case *ast.CallExpr:
				if id := calleeIdent(x.Fun); id != nil {
					calleeIdents[id] = true
					if fn, ok := pass.TypesInfo.Uses[id].(*types.Func); ok && fn.Pkg() == pass.Pkg {
						ts.directCall[fn.Origin()]++
					}
				}
			case *ast.AssignStmt:
				if x.Tok != token.DEFINE {
					for _, lhs := range x.Lhs {
						if v := directVar(pass, lhs); v != nil {
							ts.reassigned[v] = true
						}
					}
				}
				if len(x.Lhs) == len(x.Rhs) {
					for i, rhs := range x.Rhs {
						if fl, ok := ast.Unparen(rhs).(*ast.FuncLit); ok {
							if v := directVar(pass, x.Lhs[i]); v != nil {
								ts.funcLits[v] = append(ts.funcLits[v], fl)
							}
						}
					}
				}
			case *ast.IncDecStmt:
				if v := directVar(pass, x.X); v != nil {
					ts.reassigned[v] = true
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

	// Mark any local function/method used outside a direct CallExpr.Fun as escaped.
	for _, f := range pass.Files {
		if isTestFile(pass, f.Pos()) {
			continue
		}
		ast.Inspect(f, func(n ast.Node) bool {
			id, ok := n.(*ast.Ident)
			if !ok || calleeIdents[id] {
				return true
			}
			if fn, ok := pass.TypesInfo.Uses[id].(*types.Func); ok && fn.Pkg() == pass.Pkg {
				ts.escaped[fn.Origin()] = true
			}
			return true
		})
	}

	markTarget := func(lhs ast.Expr, mask deps) bool {
		if mask.empty() {
			return false
		}
		target := ast.Unparen(lhs)
		for {
			idx, ok := target.(*ast.IndexExpr)
			if !ok {
				break
			}
			target = ast.Unparen(idx.X)
		}
		if sel, ok := target.(*ast.SelectorExpr); ok {
			if fld, ok := pass.TypesInfo.Uses[sel.Sel].(*types.Var); ok && fld.IsField() {
				if rv := rootVar(pass, sel.X); rv != nil {
					return ts.addField(rv, fld, mask)
				}
			}
		}
		v := rootVar(pass, lhs)
		if v != nil && isErrorType(v.Type()) {
			return ts.addErrVar(v, mask)
		}
		return ts.addVar(v, mask)
	}

	assignOne := func(lhs, rhs ast.Expr) bool {
		if isErrorType(pass.TypesInfo.TypeOf(lhs)) {
			if m := errDeps(pass, ts, rhs); !m.empty() {
				return markTarget(lhs, m)
			}
			return false
		}
		changed := false
		// For keyed struct literals assigned to a direct variable, record
		// field-level taint so sibling safe fields stay untainted.
		if lv := directVar(pass, lhs); lv != nil {
			if cl, ok := unwrapCompositeLit(rhs); ok && isKeyedStructLit(pass, cl) {
				if isDataType(pass.TypesInfo.TypeOf(cl)) {
					return markTarget(lhs, depAlways)
				}
				for _, elt := range cl.Elts {
					kv := elt.(*ast.KeyValueExpr)
					if m := exprDeps(pass, ts, kv.Value); !m.empty() {
						if id, ok := kv.Key.(*ast.Ident); ok {
							if fld, ok := pass.TypesInfo.Uses[id].(*types.Var); ok && fld.IsField() {
								if ts.addField(lv, fld, m) {
									changed = true
								}
								continue
							}
						}
						if markTarget(lhs, m) {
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
						if ts.addField(lv, fld, ts.fields[varField{rv, fld}]) {
							changed = true
						}
					}
				}
			}
		}
		if m := exprDeps(pass, ts, rhs); !m.empty() {
			if markTarget(lhs, m) {
				changed = true
			}
		}
		return changed
	}

	assignMulti := func(lhsList []ast.Expr, rhs ast.Expr) bool {
		changed := false
		rhs = ast.Unparen(rhs)
		if _, isTA := rhs.(*ast.TypeAssertExpr); isTA {
			if m := exprDeps(pass, ts, rhs); !m.empty() && len(lhsList) > 0 {
				return markTarget(lhsList[0], m)
			}
			return false
		}
		if call, ok := rhs.(*ast.CallExpr); ok {
			if perRes, ok := callResultDeps(pass, ts, call); ok {
				for i, lhs := range lhsList {
					if i < len(perRes) && markTarget(lhs, perRes[i]) {
						changed = true
					}
				}
				return changed
			}
			if perRes, ok := funcLitCallResultDeps(pass, ts, call); ok {
				for i, lhs := range lhsList {
					if i < len(perRes) && markTarget(lhs, perRes[i]) {
						changed = true
					}
				}
				return changed
			}
		}
		if m := exprDeps(pass, ts, rhs); !m.empty() {
			for _, lhs := range lhsList {
				if isErrorType(pass.TypesInfo.TypeOf(lhs)) {
					if em := errDeps(pass, ts, rhs); !em.empty() && markTarget(lhs, em) {
						changed = true
					}
					continue
				}
				if markTarget(lhs, m) {
					changed = true
				}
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
			idx := min(i, len(params)-1)
			if idx < 0 {
				continue
			}
			if m := exprDeps(pass, ts, a); !m.empty() && ts.addVar(params[idx], m) {
				changed = true
			}
			if rv := rootVar(pass, a); rv != nil && len(ts.varFlds[rv]) > 0 {
				if _, isSel := ast.Unparen(a).(*ast.SelectorExpr); !isSel {
					for _, fld := range ts.varFlds[rv] {
						if ts.addField(params[idx], fld, ts.fields[varField{rv, fld}]) {
							changed = true
						}
					}
				}
			}
		}
		return changed
	}

	recordParamReq := func(curFn *types.Func, e ast.Expr, req paramReq) bool {
		if curFn == nil || req == reqNone {
			return false
		}
		sum := ts.summaries[curFn]
		if sum == nil {
			return false
		}
		changed := false
		addParam := func(idx int, r paramReq) {
			if idx >= 0 && idx < len(sum.ParamReqs) {
				if prev := sum.ParamReqs[idx]; prev|r != prev {
					sum.ParamReqs[idx] = prev | r
					changed = true
				}
			}
		}
		addRecv := func(r paramReq) {
			if prev := sum.RecvReq; prev|r != prev {
				sum.RecvReq = prev | r
				changed = true
			}
		}

		if hasAllowance(pass, allowed, e) != nil {
			return false
		}

		if req == reqConstMsg {
			if idx, ok := ts.directParamIndex(curFn, e); ok {
				addParam(idx, reqConstMsg)
				return changed
			}
			if call, ok := ast.Unparen(e).(*ast.CallExpr); ok {
				if fn := callee(pass, call); fn != nil && fn.Pkg() != nil && isFunc(fn, "fmt", "Sprintf") && len(call.Args) >= 1 && isConstant(pass, call.Args[0]) && !call.Ellipsis.IsValid() {
					for _, a := range call.Args[1:] {
						if recordParamReqArg(pass, ts, allowed, curFn, sum, a, reqSafeArg) {
							changed = true
						}
					}
					return changed
				}
			}
			// Fallback: any param flowing into e must at least not carry data.
			m := exprDepsWithFields(pass, ts, e)
			for i := range len(sum.ParamReqs) {
				if m.param(i) {
					addParam(i, reqSafeCause)
				}
			}
			if m.recv() {
				addRecv(reqSafeCause)
			}
			return changed
		}

		if recordParamReqArg(pass, ts, allowed, curFn, sum, e, req) {
			changed = true
		}
		return changed
	}

	// Fixed-point loop for taint, parameter dependencies, return taint, and
	// intra-package sink requirement propagation (handles SCCs / mutual recursion).
	for {
		changed := false

		// 1. FuncLit return dependencies (tracked per result position).
		for _, fl := range allFuncLits {
			flSig, _ := pass.TypesInfo.TypeOf(fl).(*types.Signature)
			numRes := 0
			if flSig != nil {
				numRes = flSig.Results().Len()
			}
			if numRes == 0 {
				continue
			}
			if len(ts.retTaint[fl]) < numRes {
				ts.retTaint[fl] = make([]deps, numRes)
			}
			ast.Inspect(fl.Body, func(n ast.Node) bool {
				if n != fl.Body {
					if _, nested := n.(*ast.FuncLit); nested {
						return false
					}
				}
				if ret, ok := n.(*ast.ReturnStmt); ok {
					if len(ret.Results) == numRes {
						for i, r := range ret.Results {
							var m deps
							if isErrorType(flSig.Results().At(i).Type()) {
								m = errDeps(pass, ts, r)
							} else {
								m = exprDeps(pass, ts, r)
							}
							if !m.empty() && !m.covered(ts.retTaint[fl][i]) {
								ts.retTaint[fl][i] = ts.retTaint[fl][i].or(m)
								changed = true
							}
						}
					} else if len(ret.Results) == 1 && numRes > 1 {
						if call, ok := ast.Unparen(ret.Results[0]).(*ast.CallExpr); ok {
							if perRes, ok := callResultDeps(pass, ts, call); ok {
								for i := 0; i < numRes && i < len(perRes); i++ {
									if !perRes[i].covered(ts.retTaint[fl][i]) {
										ts.retTaint[fl][i] = ts.retTaint[fl][i].or(perRes[i])
										changed = true
									}
								}
								return true
							}
							if perRes, ok := funcLitCallResultDeps(pass, ts, call); ok {
								for i := 0; i < numRes && i < len(perRes); i++ {
									if !perRes[i].covered(ts.retTaint[fl][i]) {
										ts.retTaint[fl][i] = ts.retTaint[fl][i].or(perRes[i])
										changed = true
									}
								}
								return true
							}
						}
						for i := range numRes {
							var m deps
							if isErrorType(flSig.Results().At(i).Type()) {
								m = errDeps(pass, ts, ret.Results[0])
							} else {
								m = exprDeps(pass, ts, ret.Results[0])
							}
							if !m.empty() && !m.covered(ts.retTaint[fl][i]) {
								ts.retTaint[fl][i] = ts.retTaint[fl][i].or(m)
								changed = true
							}
						}
					}
				}
				return true
			})
		}

		// 2. Named function/method return dependencies and sink requirements.
		for _, fi := range funcList {
			sum := ts.summaries[fi.fn]
			ast.Inspect(fi.decl.Body, func(n ast.Node) bool {
				if _, nested := n.(*ast.FuncLit); nested {
					// Still inspect sinks inside nested closures, since they
					// capture enclosing parameters; handle returns only for fi.
					return false
				}
				if ret, ok := n.(*ast.ReturnStmt); ok {
					resTypes := fi.fn.Signature().Results()
					if len(ret.Results) == len(sum.ReturnTaint) {
						for i, r := range ret.Results {
							var m deps
							if isErrorType(resTypes.At(i).Type()) {
								m = errDeps(pass, ts, r)
							} else {
								m = exprDeps(pass, ts, r)
							}
							if !m.empty() && !m.covered(sum.ReturnTaint[i]) {
								sum.ReturnTaint[i] = sum.ReturnTaint[i].or(m)
								changed = true
							}
						}
					} else if len(ret.Results) == 1 && len(sum.ReturnTaint) > 1 {
						if call, ok := ast.Unparen(ret.Results[0]).(*ast.CallExpr); ok {
							if perRes, ok := callResultDeps(pass, ts, call); ok {
								for i := 0; i < len(sum.ReturnTaint) && i < len(perRes); i++ {
									if !perRes[i].covered(sum.ReturnTaint[i]) {
										sum.ReturnTaint[i] = sum.ReturnTaint[i].or(perRes[i])
										changed = true
									}
								}
								return true
							}
						}
						for i := range sum.ReturnTaint {
							var m deps
							if isErrorType(resTypes.At(i).Type()) {
								m = errDeps(pass, ts, ret.Results[0])
							} else {
								m = exprDeps(pass, ts, ret.Results[0])
							}
							if !m.empty() && !m.covered(sum.ReturnTaint[i]) {
								sum.ReturnTaint[i] = sum.ReturnTaint[i].or(m)
								changed = true
							}
						}
					}
				}
				return true
			})

			// Inspect all calls inside fi.decl.Body (including closures) to
			// propagate sink parameter requirements onto fi.fn.
			ast.Inspect(fi.decl.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				fn := callee(pass, call)
				if fn == nil || fn.Pkg() == nil {
					return true
				}
				switch {
				case isFunc(fn, dberrPkg, "New") && len(call.Args) >= 2:
					if recordParamReq(fi.fn, call.Args[1], reqConstMsg) {
						changed = true
					}
				case isFunc(fn, dberrPkg, "Internal") && len(call.Args) == 1:
					if recordParamReq(fi.fn, call.Args[0], reqSafeCause) {
						changed = true
					}
				case isFunc(fn, diskerrPkg, "Corrupted") && len(call.Args) == 1:
					if recordParamReq(fi.fn, call.Args[0], reqSafeCause) {
						changed = true
					}
				case isFunc(fn, diskerrPkg, "WriteFailed") && len(call.Args) == 1:
					if recordParamReq(fi.fn, call.Args[0], reqSafeCause) {
						changed = true
					}
				case isFunc(fn, diskerrPkg, "Defect") && len(call.Args) == 1:
					if recordParamReq(fi.fn, call.Args[0], reqSafeCause) {
						changed = true
					}
				case isMethod(fn, haltPkg, "Halter", "Stop") && len(call.Args) == 2:
					if recordParamReq(fi.fn, call.Args[1], reqSafeCause) {
						changed = true
					}
				case isFunc(fn, haltPkg, "Record") && len(call.Args) == 1:
					if recordParamReq(fi.fn, call.Args[0], reqSafeCause) {
						changed = true
					}
				case isMethod(fn, dberrPkg, "Error", "Within") && len(call.Args) == 1:
					if recordParamReq(fi.fn, call.Args[0], reqConstMsg) {
						changed = true
					}
				case isFieldFunc(fn) && len(call.Args) == 2:
					if recordParamReq(fi.fn, call.Args[1], reqSafeArg) {
						changed = true
					}
				case isFunc(fn, dberrPkg, "Const") && len(call.Args) == 1:
					if recordParamReq(fi.fn, call.Args[0], reqConstMsg) {
						changed = true
					}
				case isFunc(fn, dberrPkg, "Sprintf") && len(call.Args) >= 1:
					if recordParamReq(fi.fn, call.Args[0], reqConstMsg) {
						changed = true
					}
					if !call.Ellipsis.IsValid() {
						for _, a := range call.Args[1:] {
							if recordParamReq(fi.fn, a, reqSafeArg) {
								changed = true
							}
						}
					}
				case isMethod(fn, loggingPkg, "Logger", "Debug") && len(call.Args) >= 2:
					if recordParamReq(fi.fn, call.Args[1], reqConstMsg) {
						changed = true
					}
					if !call.Ellipsis.IsValid() {
						for _, a := range call.Args[2:] {
							if ac, ok := ast.Unparen(a).(*ast.CallExpr); ok && len(ac.Args) == 2 {
								if afn := callee(pass, ac); afn != nil && afn.Pkg() != nil && slices.ContainsFunc(attrFuncs, func(name string) bool { return isFunc(afn, "log/slog", name) }) {
									if recordParamReq(fi.fn, ac.Args[1], reqSafeArg) {
										changed = true
									}
								}
							}
						}
					}
				case fn.Pkg().Path() == eventsPkg && fn.Signature().Recv() == nil && returnsRecord(fn):
					for _, a := range call.Args {
						if recordParamReq(fi.fn, a, reqSafeArg) {
							changed = true
						}
					}
				default:
					csum := ts.lookupSummary(fn)
					if csum == nil || !csum.hasParamReq() {
						return true
					}
					if csum.RecvReq != reqNone {
						if sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr); ok {
							if recordParamReq(fi.fn, sel.X, csum.RecvReq) {
								changed = true
							}
						}
					}
					sig := fn.Signature()
					for i, arg := range call.Args {
						pIdx := paramIndexForArg(sig, i)
						if pIdx < 0 || pIdx >= len(csum.ParamReqs) {
							continue
						}
						if csum.ParamReqs[pIdx] != reqNone {
							if recordParamReq(fi.fn, arg, csum.ParamReqs[pIdx]) {
								changed = true
							}
						}
					}
				}
				return true
			})
		}

		// 3. Local statement-level taint and parameter dependency propagation.
		for _, f := range pass.Files {
			if isTestFile(pass, f.Pos()) {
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
						if assignMulti(s.Lhs, s.Rhs[0]) {
							changed = true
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
						lhs := make([]ast.Expr, len(s.Names))
						for i, name := range s.Names {
							lhs[i] = name
						}
						if assignMulti(lhs, s.Values[0]) {
							changed = true
						}
					}
				case *ast.RangeStmt:
					taintKey, taintVal := rangeTaintKinds(pass.TypesInfo.TypeOf(s.X))
					var m deps
					if s.Value != nil && isErrorType(pass.TypesInfo.TypeOf(s.Value)) {
						m = errDeps(pass, ts, s.X)
					} else {
						m = exprDeps(pass, ts, s.X)
					}
					if !m.empty() {
						if taintKey && s.Key != nil && markTarget(s.Key, m) {
							changed = true
						}
						if taintVal && s.Value != nil && markTarget(s.Value, m) {
							changed = true
						}
					}
				case *ast.TypeSwitchStmt:
					if as, ok := s.Assign.(*ast.AssignStmt); ok && len(as.Rhs) == 1 {
						if ta, ok := ast.Unparen(as.Rhs[0]).(*ast.TypeAssertExpr); ok {
							if m := exprDeps(pass, ts, ta.X); !m.empty() {
								if len(as.Lhs) == 1 && markTarget(as.Lhs[0], m) {
									changed = true
								}
								for _, stmt := range s.Body.List {
									if cc, ok := stmt.(*ast.CaseClause); ok {
										if v, ok := pass.TypesInfo.Implicits[cc].(*types.Var); ok && ts.addVar(v, m) {
											changed = true
										}
									}
								}
							}
						}
					}
				case *ast.SendStmt:
					var m deps
					if isErrorType(pass.TypesInfo.TypeOf(s.Value)) {
						m = errDeps(pass, ts, s.Value)
					} else {
						m = exprDeps(pass, ts, s.Value)
					}
					if !m.empty() && markTarget(s.Chan, m) {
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

	// Finalize ReturnSafeCause and CleanReturn on each function summary.
	for _, fi := range funcList {
		sum := ts.summaries[fi.fn]
		if len(fi.params) == 0 && fi.recv == nil {
			continue
		}
		res := fi.fn.Signature().Results()
		if res.Len() == 0 {
			continue
		}
		last := res.Len() - 1
		if isErrorType(res.At(last).Type()) && sum.ReturnTaint[last].empty() {
			sum.ReturnSafeCause = true
		}
		allClean := true
		for _, m := range sum.ReturnTaint {
			if !m.empty() {
				allClean = false
				break
			}
		}
		if allClean && fi.recv == nil {
			hasDataParam := false
			for _, p := range fi.params {
				if p != nil && isDataType(p.Type()) {
					hasDataParam = true
					break
				}
			}
			if hasDataParam {
				sum.CleanReturn = true
			}
		}
	}

	return ts
}

func recordParamReqArg(
	pass *analysis.Pass,
	ts *taintState,
	allowed map[place]*allowance,
	curFn *types.Func,
	sum *funcSummaryFact,
	e ast.Expr,
	req paramReq,
) bool {
	changed := false
	if hasAllowance(pass, allowed, e) != nil {
		return false
	}
	if req&reqSafeArg != 0 {
		if idx, ok := ts.directParamIndex(curFn, e); ok {
			if sum.ParamReqs[idx]|reqSafeArg != sum.ParamReqs[idx] {
				sum.ParamReqs[idx] |= reqSafeArg
				changed = true
			}
			return changed
		}
	}
	// For reqSafeCause or derived expressions passed to reqSafeArg, propagate
	// reqSafeCause to every value-typed formal parameter / receiver flowing into e.
	fi := ts.funcs[curFn]
	var m deps
	if req == reqSafeCause && isErrorType(pass.TypesInfo.TypeOf(e)) {
		m = errDeps(pass, ts, e)
	} else {
		m = exprDepsWithFields(pass, ts, e)
	}
	for i := range len(sum.ParamReqs) {
		if m.param(i) && fi != nil && i < len(fi.params) && fi.params[i] != nil && isValueParamType(fi.params[i].Type()) {
			if sum.ParamReqs[i]|reqSafeCause != sum.ParamReqs[i] {
				sum.ParamReqs[i] |= reqSafeCause
				changed = true
			}
		}
	}
	if m.recv() && fi != nil && fi.recv != nil && isValueParamType(fi.recv.Type()) {
		if sum.RecvReq|reqSafeCause != sum.RecvReq {
			sum.RecvReq |= reqSafeCause
			changed = true
		}
	}
	return changed
}

// isValueParamType reports whether a parameter of type t carries a scalar,
// string, byte slice, error, any, or data value whose taint flows directly
// into derived values and sinks (as opposed to a structural container such as
// a binder, checker, AST node, or configuration struct).
func isValueParamType(t types.Type) bool {
	if t == nil {
		return false
	}
	if isDataType(t) || isErrorType(t) {
		return true
	}
	switch u := t.Underlying().(type) {
	case *types.Basic:
		return true
	case *types.Slice:
		return isValueParamType(u.Elem())
	case *types.Array:
		return isValueParamType(u.Elem())
	case *types.Map:
		return isValueParamType(u.Key()) || isValueParamType(u.Elem())
	case *types.Chan:
		return isValueParamType(u.Elem())
	case *types.Interface:
		return u.NumMethods() == 0
	default:
		return false
	}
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

func exprDepsWithFields(pass *analysis.Pass, ts *taintState, e ast.Expr) deps {
	m := exprDeps(pass, ts, e)
	if rv := rootVar(pass, e); rv != nil && len(ts.varFlds[rv]) > 0 {
		if _, isSel := ast.Unparen(e).(*ast.SelectorExpr); !isSel {
			m = m.or(ts.varFieldsMask(rv))
		}
	}
	return m
}

// callResultDeps computes per-result dependency sets for a call to a
// function/method with a known funcSummaryFact or safe call.
func callResultDeps(pass *analysis.Pass, ts *taintState, call *ast.CallExpr) ([]deps, bool) {
	fn := callee(pass, call)
	if fn == nil {
		return nil, false
	}
	if isSafeCall(fn) {
		return make([]deps, fn.Signature().Results().Len()), true
	}
	sum := ts.lookupSummary(fn)
	if sum == nil || len(sum.ReturnTaint) == 0 {
		return nil, false
	}
	var recvMask deps
	if sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr); ok {
		if id, ok := ast.Unparen(sel.X).(*ast.Ident); ok {
			if _, isPkg := pass.TypesInfo.Uses[id].(*types.PkgName); !isPkg {
				if isErrorType(pass.TypesInfo.TypeOf(sel.X)) {
					recvMask = errDeps(pass, ts, sel.X)
				} else {
					recvMask = exprDepsWithFields(pass, ts, sel.X)
				}
			}
		} else {
			if isErrorType(pass.TypesInfo.TypeOf(sel.X)) {
				recvMask = errDeps(pass, ts, sel.X)
			} else {
				recvMask = exprDepsWithFields(pass, ts, sel.X)
			}
		}
	}
	sig := fn.Signature()
	paramMasks := make([]deps, sig.Params().Len())
	for i, a := range call.Args {
		pIdx := paramIndexForArg(sig, i)
		if pIdx >= 0 && pIdx < len(paramMasks) {
			if isErrorType(pass.TypesInfo.TypeOf(a)) {
				paramMasks[pIdx] = paramMasks[pIdx].or(errDeps(pass, ts, a))
			} else {
				paramMasks[pIdx] = paramMasks[pIdx].or(exprDepsWithFields(pass, ts, a))
			}
		}
	}
	out := make([]deps, len(sum.ReturnTaint))
	dataRecv := sig.Recv() != nil && isDataType(sig.Recv().Type())
	res := sig.Results()
	for r, rm := range sum.ReturnTaint {
		var dep deps
		if rm.always() {
			dep = dep.or(depAlways)
		}
		if rm.recv() || (dataRecv && r < res.Len() && !isErrorType(res.At(r).Type())) {
			dep = dep.or(recvMask)
		}
		for i := range len(paramMasks) {
			if rm.param(i) {
				dep = dep.or(paramMasks[i])
			}
		}
		out[r] = dep
	}
	return out, true
}

func funcLitCallResultDeps(pass *analysis.Pass, ts *taintState, call *ast.CallExpr) ([]deps, bool) {
	var lits []*ast.FuncLit
	if fl, ok := ast.Unparen(call.Fun).(*ast.FuncLit); ok {
		lits = []*ast.FuncLit{fl}
	} else if v := directVar(pass, call.Fun); v != nil && len(ts.funcLits[v]) > 0 {
		lits = ts.funcLits[v]
	}
	if len(lits) == 0 {
		return nil, false
	}
	var out []deps
	for _, fl := range lits {
		rt := ts.retTaint[fl]
		if len(rt) > len(out) {
			grown := make([]deps, len(rt))
			copy(grown, out)
			out = grown
		}
		for i, m := range rt {
			out[i] = out[i].or(m)
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

func unionMask(xs []deps) deps {
	var m deps
	for _, x := range xs {
		m = m.or(x)
	}
	return m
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

// dataParamMask returns the set of the parameters and receiver of fn whose
// type is in dataTypes.
func (ts *taintState) dataParamMask(fn *types.Func) deps {
	fi := ts.funcs[fn]
	if fi == nil {
		return deps{}
	}
	var m deps
	if fi.recv != nil && isDataType(fi.recv.Type()) {
		m = m.or(depRecv)
	}
	for i, p := range fi.params {
		if p != nil && isDataType(p.Type()) {
			m = m.or(depParam(i))
		}
	}
	return m
}

// isTaintedIn reports whether e holds or is derived from user data or a secret
// within curFn.
func isTaintedIn(pass *analysis.Pass, ts *taintState, curFn *types.Func, e ast.Expr) bool {
	return exprDeps(pass, ts, e).meets(depAlways.or(ts.dataParamMask(curFn)))
}

// isUnsafeCause reports whether error expression e can embed tainted user data
// or secrets in its message.
func isUnsafeCause(pass *analysis.Pass, ts *taintState, curFn *types.Func, e ast.Expr) bool {
	return errDeps(pass, ts, e).meets(depAlways.or(ts.dataParamMask(curFn)))
}

// errDeps returns the set of unsafe error taint (depAlways) and enclosing
// parameters/receiver that flow into the message of an error expression e.
// Unlike exprDeps, calls to I/O or storage interfaces with tainted payloads
// (such as vfs.File.Write or kv.Store.Put) do not automatically taint their
// returned error; only error constructors, parsers that quote input, and
// functions whose funcSummaryFact propagates error taint do.
func errDeps(pass *analysis.Pass, ts *taintState, e ast.Expr) deps {
	if e == nil || isConstant(pass, e) {
		return deps{}
	}
	switch x := ast.Unparen(e).(type) {
	case *ast.Ident:
		if v := directVar(pass, x); v != nil {
			if isErrorType(v.Type()) {
				return ts.errVars[v]
			}
			return exprDeps(pass, ts, x)
		}
		return deps{}
	case *ast.SelectorExpr:
		if fld, ok := pass.TypesInfo.Uses[x.Sel].(*types.Var); ok && fld.IsField() {
			if rv := rootVar(pass, x.X); rv != nil {
				return ts.fields[varField{rv, fld}]
			}
		}
		return deps{}
	case *ast.CallExpr:
		if tv, ok := pass.TypesInfo.Types[x.Fun]; ok && tv.IsType() {
			if len(x.Args) == 1 {
				return errDeps(pass, ts, x.Args[0])
			}
			return deps{}
		}
		fn := callee(pass, x)
		if fn != nil && fn.Pkg() != nil {
			switch {
			case isFunc(fn, "fmt", "Errorf"):
				var m deps
				for i, a := range x.Args {
					if i > 0 && isErrorType(pass.TypesInfo.TypeOf(a)) {
						m = m.or(errDeps(pass, ts, a))
					} else {
						m = m.or(exprDepsWithFields(pass, ts, a))
					}
				}
				return m
			case isFunc(fn, "errors", "New"):
				if len(x.Args) == 1 {
					return exprDepsWithFields(pass, ts, x.Args[0])
				}
				return deps{}
			case isFunc(fn, "errors", "Join"):
				var m deps
				for _, a := range x.Args {
					m = m.or(errDeps(pass, ts, a))
				}
				return m
			case isFunc(fn, dberrPkg, "New"), isMethod(fn, dberrPkg, "Error", "Within"):
				// Checked at the dberr.New / Within call site.
				return deps{}
			case isFunc(fn, dberrPkg, "Internal"),
				isFunc(fn, diskerrPkg, "Corrupted"),
				isFunc(fn, diskerrPkg, "WriteFailed"),
				isFunc(fn, diskerrPkg, "Defect"):
				if len(x.Args) == 1 {
					return errDeps(pass, ts, x.Args[0])
				}
				return deps{}
			case isQuotingStdlibParser(fn):
				var m deps
				for _, a := range x.Args {
					m = m.or(exprDepsWithFields(pass, ts, a))
				}
				return m
			}
			if perRes, ok := callResultDeps(pass, ts, x); ok {
				res := fn.Signature().Results()
				var m deps
				for i := 0; i < res.Len() && i < len(perRes); i++ {
					if isErrorType(res.At(i).Type()) {
						m = m.or(perRes[i])
					}
				}
				return m
			}
		}
		// Unknown/interface call: propagate only if an error argument passed
		// into it is already unsafe (e.g. a wrapper callback).
		var m deps
		for _, a := range x.Args {
			if isErrorType(pass.TypesInfo.TypeOf(a)) {
				m = m.or(errDeps(pass, ts, a))
			}
		}
		return m
	case *ast.UnaryExpr:
		return errDeps(pass, ts, x.X)
	case *ast.StarExpr:
		return errDeps(pass, ts, x.X)
	case *ast.TypeAssertExpr:
		return errDeps(pass, ts, x.X)
	case *ast.CompositeLit:
		var m deps
		for _, elt := range x.Elts {
			if kv, ok := elt.(*ast.KeyValueExpr); ok {
				if isErrorType(pass.TypesInfo.TypeOf(kv.Value)) {
					m = m.or(errDeps(pass, ts, kv.Value))
				} else {
					m = m.or(exprDeps(pass, ts, kv.Value))
				}
			} else {
				if isErrorType(pass.TypesInfo.TypeOf(elt)) {
					m = m.or(errDeps(pass, ts, elt))
				} else {
					m = m.or(exprDeps(pass, ts, elt))
				}
			}
		}
		return m
	default:
		return deps{}
	}
}

// isQuotingStdlibParser reports whether fn is a standard library parser whose
// returned error embeds the input text (such as *strconv.NumError).
func isQuotingStdlibParser(fn *types.Func) bool {
	if fn.Pkg() == nil || fn.Signature().Recv() != nil {
		return false
	}
	switch fn.Pkg().Path() {
	case "strconv":
		return fn.Name() == "Atoi" || strings.HasPrefix(fn.Name(), "Parse") || strings.HasPrefix(fn.Name(), "Unquote")
	case "time":
		return strings.HasPrefix(fn.Name(), "Parse")
	case "net/url":
		return strings.HasPrefix(fn.Name(), "Parse")
	}
	return false
}

// exprDeps returns the set of data taint (depAlways) and enclosing
// function parameters/receiver that flow into e.
func exprDeps(pass *analysis.Pass, ts *taintState, e ast.Expr) deps {
	if e == nil || isConstant(pass, e) {
		return deps{}
	}
	switch x := ast.Unparen(e).(type) {
	case *ast.Ident:
		if v := directVar(pass, x); v != nil {
			if isErrorType(v.Type()) {
				return ts.errVars[v]
			}
			m := ts.vars[v]
			if m.empty() && isDataType(v.Type()) {
				m = m.or(depAlways)
			}
			return m
		}
		return deps{}
	case *ast.FuncLit:
		return unionMask(ts.retTaint[x])
	case *ast.SelectorExpr:
		if isSafeFieldSelector(pass, x) {
			return deps{}
		}
		if cl, ok := unwrapCompositeLit(x.X); ok && !isDataType(pass.TypesInfo.TypeOf(cl)) && isKeyedStructLit(pass, cl) {
			for _, elt := range cl.Elts {
				if kv, ok := elt.(*ast.KeyValueExpr); ok {
					if id, ok := kv.Key.(*ast.Ident); ok && id.Name == x.Sel.Name {
						return exprDeps(pass, ts, kv.Value)
					}
				}
			}
			return deps{}
		}
		var m deps
		if isTaintedFieldSelector(pass, x) {
			m = m.or(depAlways)
		}
		if fld, ok := pass.TypesInfo.Uses[x.Sel].(*types.Var); ok && fld.IsField() {
			if rv := rootVar(pass, x.X); rv != nil {
				m = m.or(ts.fields[varField{rv, fld}])
			}
		}
		if t := pass.TypesInfo.TypeOf(x); t != nil && isDataType(t) {
			m = m.or(depAlways)
		}
		xDeps := exprDeps(pass, ts, x.X)
		m = m.or(xDeps.and(depAlways))
		if isValueParamType(pass.TypesInfo.TypeOf(x.X)) {
			m = m.or(xDeps.without(depAlways))
		}
		return m
	case *ast.CallExpr:
		if tv, ok := pass.TypesInfo.Types[x.Fun]; ok && tv.IsType() {
			if len(x.Args) == 1 {
				return exprDeps(pass, ts, x.Args[0])
			}
			return deps{}
		}
		if id, ok := ast.Unparen(x.Fun).(*ast.Ident); ok {
			if b, ok := pass.TypesInfo.Uses[id].(*types.Builtin); ok {
				switch b.Name() {
				case "len", "cap", "make", "new", "delete", "clear", "close":
					return deps{}
				default:
					var m deps
					for _, a := range x.Args {
						m = m.or(exprDeps(pass, ts, a))
					}
					return m
				}
			}
		}
		var m deps
		if fl, ok := ast.Unparen(x.Fun).(*ast.FuncLit); ok {
			m = m.or(unionMask(ts.retTaint[fl]))
		}
		if v := directVar(pass, x.Fun); v != nil {
			for _, fl := range ts.funcLits[v] {
				m = m.or(unionMask(ts.retTaint[fl]))
			}
		}
		fn := callee(pass, x)
		isIfaceCall := false
		if fn != nil {
			if isSafeCall(fn) {
				return deps{}
			}
			if isTaintedMethodCall(fn) {
				m = m.or(depAlways)
			}
			if fn.Signature().Recv() != nil {
				if _, ok := fn.Signature().Recv().Type().Underlying().(*types.Interface); ok && !isDataType(fn.Signature().Recv().Type()) && !isErrorType(fn.Signature().Recv().Type()) {
					isIfaceCall = true
				}
			}
			if perRes, ok := callResultDeps(pass, ts, x); ok {
				for _, r := range perRes {
					m = m.or(r)
				}
				if t := pass.TypesInfo.TypeOf(x); t != nil && isDataType(t) {
					m = m.or(depAlways)
				}
				return m
			}
		}
		if t := pass.TypesInfo.TypeOf(x); t != nil && isDataType(t) {
			m = m.or(depAlways)
		}
		if sel, ok := ast.Unparen(x.Fun).(*ast.SelectorExpr); ok {
			if id, ok := ast.Unparen(sel.X).(*ast.Ident); ok {
				if _, isPkg := pass.TypesInfo.Uses[id].(*types.PkgName); !isPkg {
					rDeps := exprDepsWithFields(pass, ts, sel.X)
					m = m.or(rDeps.and(depAlways))
					if isValueParamType(pass.TypesInfo.TypeOf(sel.X)) {
						m = m.or(rDeps.without(depAlways))
					}
				}
			} else {
				rDeps := exprDepsWithFields(pass, ts, sel.X)
				m = m.or(rDeps.and(depAlways))
				if isValueParamType(pass.TypesInfo.TypeOf(sel.X)) {
					m = m.or(rDeps.without(depAlways))
				}
			}
		} else {
			m = m.or(exprDeps(pass, ts, x.Fun))
		}
		for _, a := range x.Args {
			aDeps := exprDepsWithFields(pass, ts, a)
			m = m.or(aDeps.and(depAlways))
			if !isIfaceCall && isValueParamType(pass.TypesInfo.TypeOf(a)) {
				m = m.or(aDeps.without(depAlways))
			}
		}
		return m
	case *ast.UnaryExpr:
		return exprDeps(pass, ts, x.X)
	case *ast.StarExpr:
		return exprDeps(pass, ts, x.X)
	case *ast.BinaryExpr:
		return exprDeps(pass, ts, x.X).or(exprDeps(pass, ts, x.Y))
	case *ast.IndexExpr:
		return exprDeps(pass, ts, x.X).or(exprDeps(pass, ts, x.Index))
	case *ast.SliceExpr:
		return exprDeps(pass, ts, x.X).
			or(exprDeps(pass, ts, x.Low)).
			or(exprDeps(pass, ts, x.High)).
			or(exprDeps(pass, ts, x.Max))
	case *ast.TypeAssertExpr:
		m := exprDeps(pass, ts, x.X)
		if isDataType(pass.TypesInfo.TypeOf(x)) {
			m = m.or(depAlways)
		}
		return m
	case *ast.CompositeLit:
		if isDataType(pass.TypesInfo.TypeOf(x)) {
			return depAlways
		}
		if isKeyedStructLit(pass, x) {
			return deps{}
		}
		var m deps
		for _, elt := range x.Elts {
			m = m.or(exprDeps(pass, ts, elt))
		}
		return m
	case *ast.KeyValueExpr:
		return exprDeps(pass, ts, x.Key).or(exprDeps(pass, ts, x.Value))
	default:
		return deps{}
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
func checkMessage(
	pass *analysis.Pass,
	ts *taintState,
	allowed map[place]*allowance,
	curFn *types.Func,
	e ast.Expr,
	report func(ast.Expr, string),
) {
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
				checkExprReq(pass, ts, allowed, curFn, a, reqSafeArg, report)
			}
			return
		}
	}
	report(e, notConstant)
}

// checkSafeCause reports any tainted data flowing into an error cause passed
// to dberr.Internal, diskerr.Corrupted, diskerr.WriteFailed, diskerr.Defect,
// (*halt.Halter).Stop, or halt.Record.
func checkSafeCause(pass *analysis.Pass, ts *taintState, curFn *types.Func, e ast.Expr, report func(ast.Expr, string)) {
	if call, ok := ast.Unparen(e).(*ast.CallExpr); ok {
		if fn := callee(pass, call); fn != nil && fn.Pkg() != nil {
			switch {
			case isFunc(fn, "fmt", "Errorf") && len(call.Args) >= 1:
				if isTaintedIn(pass, ts, curFn, call.Args[0]) {
					report(call.Args[0], notData)
				}
				for _, a := range call.Args[1:] {
					if isErrorType(pass.TypesInfo.TypeOf(a)) {
						if isUnsafeCause(pass, ts, curFn, a) {
							report(a, notData)
						}
					} else if isTaintedIn(pass, ts, curFn, a) {
						report(a, notData)
					}
				}
				return
			case isFunc(fn, "errors", "Join"):
				for _, a := range call.Args {
					checkSafeCause(pass, ts, curFn, a, report)
				}
				return
			case isFunc(fn, diskerrPkg, "Corrupted") || isFunc(fn, diskerrPkg, "WriteFailed") || isFunc(fn, diskerrPkg, "Defect"):
				// Checked at the inner diskerr call site.
				return
			}
		}
	}
	if isUnsafeCause(pass, ts, curFn, e) {
		report(e, notData)
	}
}

// checkArg reports the argument e when it is not a constant, and its type is
// not an integer, a float, a boolean, or a typed text of dberr. It also
// reports e when it reads or derives from user data or a secret.
func checkArg(pass *analysis.Pass, ts *taintState, curFn *types.Func, e ast.Expr, report func(ast.Expr, string)) {
	if isConstant(pass, e) {
		return
	}
	if isTaintedIn(pass, ts, curFn, e) {
		report(e, notData)
		return
	}
	t := pass.TypesInfo.TypeOf(e)
	if b, ok := t.Underlying().(*types.Basic); ok && b.Info()&(types.IsInteger|types.IsFloat|types.IsBoolean) != 0 {
		return
	}
	if isTypedText(t) {
		return
	}
	report(e, notAllowed)
}

// isTypedText reports whether t is dberr.Ident or dberr.Msg, or a pointer to
// or a slice of one. Only the functions of dberr make a value of these types,
// from a Named, from another such value, or with Sprintf, whose arguments
// msgcheck checks.
func isTypedText(t types.Type) bool {
	switch u := types.Unalias(t).(type) {
	case *types.Pointer:
		return isTypedText(u.Elem())
	case *types.Slice:
		return isTypedText(u.Elem())
	}
	k, ok := namedKey(t)
	return ok && (k == pkgType{dberrPkg, "Ident"} || k == pkgType{dberrPkg, "Msg"})
}

// isConfigSettingsCall reports whether e is a zero-argument call to
// (config.Config).Settings on a non-tainted receiver.
func isConfigSettingsCall(pass *analysis.Pass, ts *taintState, curFn *types.Func, e ast.Expr) bool {
	call, ok := ast.Unparen(e).(*ast.CallExpr)
	if !ok || len(call.Args) != 0 || call.Ellipsis.IsValid() {
		return false
	}
	fn := callee(pass, call)
	if fn == nil || !isMethod(fn, configPkg, "Config", "Settings") {
		return false
	}
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	return ok && !exprDepsWithFields(pass, ts, sel.X).meets(depAlways.or(ts.dataParamMask(curFn)))
}

// isFieldFunc reports whether fn builds a field of the metadata of a
// *dberr.Error from its second argument.
func isFieldFunc(fn *types.Func) bool {
	return slices.ContainsFunc([]string{"Field", "FieldIdent", "FieldInt", "FieldUint", "FieldMsg"}, func(name string) bool { return isFunc(fn, dberrPkg, name) })
}

// checkAttr reports the attribute e of a log line when it is not a call of a
// function of log/slog with a constant key, and checks the value.
func checkAttr(
	pass *analysis.Pass,
	ts *taintState,
	allowed map[place]*allowance,
	curFn *types.Func,
	e ast.Expr,
	report func(ast.Expr, string),
) {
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
	checkExprReq(pass, ts, allowed, curFn, call.Args[1], reqSafeArg, report)
}

// isConstant reports whether e is a constant expression.
func isConstant(pass *analysis.Pass, e ast.Expr) bool {
	tv, ok := pass.TypesInfo.Types[e]
	return ok && (tv.Value != nil || tv.IsNil())
}

// callee returns the function or the method that call calls, or nil when it
// calls something else, such as a function value.
func callee(pass *analysis.Pass, call *ast.CallExpr) *types.Func {
	id := calleeIdent(call.Fun)
	if id == nil {
		return nil
	}
	fn, _ := pass.TypesInfo.Uses[id].(*types.Func)
	return fn
}

func calleeIdent(expr ast.Expr) *ast.Ident {
	switch f := ast.Unparen(expr).(type) {
	case *ast.Ident:
		return f
	case *ast.SelectorExpr:
		return f.Sel
	case *ast.IndexExpr:
		return calleeIdent(f.X)
	case *ast.IndexListExpr:
		return calleeIdent(f.X)
	default:
		return nil
	}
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

func isTestFile(pass *analysis.Pass, pos token.Pos) bool {
	return strings.HasSuffix(position(pass, pos).Filename, "_test.go")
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
