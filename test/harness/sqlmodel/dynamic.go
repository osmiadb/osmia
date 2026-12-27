package sqlmodel

import (
	"cmp"
	"fmt"
	"maps"
	"reflect"
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// resolveDynamic changes the statement s into the statement that the server
// runs for the values params of its parameters:
//
//   - a term OPTIONAL (<cond>) of WHERE or HAVING whose control parameters
//     the request gives becomes <cond>, and one whose control parameters it
//     leaves out goes. A WHERE or HAVING whose terms all go goes,
//   - an item SET OPTIONAL <col> = <expr> in UPDATE or INSERT ... ON
//     CONFLICT DO UPDATE stays as a plain item when the request gives its
//     control parameters, and goes when it leaves them out. An UPDATE whose
//     items all go keeps an empty SET, which writes nothing; an INSERT ...
//     ON CONFLICT DO UPDATE whose items all go keeps DO UPDATE with an empty
//     SET, which matches the row and writes nothing,
//   - ORDER BY SWITCH becomes the items of the branch of the label of its
//     parameter, or of its DEFAULT when the request leaves the parameter
//     out.
//
// The control parameters of an OPTIONAL part are the parameters in it that
// no part of the statement outside the OPTIONAL parts has. The parameter of
// ORDER BY SWITCH without DEFAULT is such a part outside. resolveDynamic
// returns a Refusal when the server refuses the request: an OPTIONAL part
// without control parameters, or with only some of them in the request,
// and a label of ORDER BY SWITCH that no branch has. It changes the parts of
// SELECT, UPDATE, DELETE, and INSERT ... ON CONFLICT DO UPDATE at the top of
// the statement, and of the SELECT parts of a query at its top. An OPTIONAL
// part elsewhere stays, and the model does not run it.
type optionalPart struct {
	names    []string
	controls []string
	keep     bool
}

type dynamicLayout struct {
	wheres     []*syntax.Expr
	sets       *[]*syntax.Assignment
	switchQ    *syntax.Query
	whereParts [][]*optionalPart
	setParts   []*optionalPart
	parts      []*optionalPart
}

func collectDynamicLayout(s syntax.Statement) dynamicLayout {
	var dl dynamicLayout
	switch s := s.(type) {
	case *syntax.Query:
		for _, sel := range s.Selects {
			dl.wheres = append(dl.wheres, &sel.Where, &sel.Having)
		}
		dl.switchQ = s
	case *syntax.Insert:
		if s.OnConflict != nil && !s.OnConflict.DoNothing {
			dl.wheres, dl.sets = []*syntax.Expr{&s.OnConflict.Where}, &s.OnConflict.Set
		}
	case *syntax.Update:
		dl.wheres, dl.sets = []*syntax.Expr{&s.Where}, &s.Set
	case *syntax.Delete:
		dl.wheres = []*syntax.Expr{&s.Where}
	default:
		return dl
	}
	optional := map[string]int{}
	addPart := func(e syntax.Expr) *optionalPart {
		pt := &optionalPart{}
		visitParams(e, func(prm *syntax.Param) {
			optional[prm.Name]++
			if !slices.Contains(pt.names, prm.Name) {
				pt.names = append(pt.names, prm.Name)
			}
		})
		dl.parts = append(dl.parts, pt)
		return pt
	}
	dl.whereParts = make([][]*optionalPart, len(dl.wheres))
	for k, w := range dl.wheres {
		for _, term := range andTerms(*w) {
			o, ok := term.(*syntax.Optional)
			if !ok {
				dl.whereParts[k] = append(dl.whereParts[k], nil)
				continue
			}
			dl.whereParts[k] = append(dl.whereParts[k], addPart(o.Cond))
		}
	}
	if dl.sets != nil {
		for _, a := range *dl.sets {
			if !a.Optional {
				dl.setParts = append(dl.setParts, nil)
				continue
			}
			dl.setParts = append(dl.setParts, addPart(a.Value))
		}
	}
	defaulted := dl.switchQ != nil && dl.switchQ.OrderSwitch != nil && dl.switchQ.OrderSwitch.Default != nil
	if len(dl.parts) == 0 {
		return dl
	}
	occurrences := map[string]int{}
	visitParams(s, func(prm *syntax.Param) { occurrences[prm.Name]++ })
	required := func(name string) bool {
		n := occurrences[name]
		if defaulted && dl.switchQ.OrderSwitch.Param.Name == name {
			n--
		}
		return n > optional[name]
	}
	for _, pt := range dl.parts {
		for _, name := range pt.names {
			if !required(name) {
				pt.controls = append(pt.controls, name)
			}
		}
	}
	return dl
}

// OptionalControlGroups returns the controlling parameter names of each
// non-switch OPTIONAL part at the top level of s.
func OptionalControlGroups(s syntax.Statement) [][]string {
	dl := collectDynamicLayout(s)
	if len(dl.parts) == 0 {
		return nil
	}
	out := make([][]string, len(dl.parts))
	for i, pt := range dl.parts {
		out[i] = slices.Clone(pt.controls)
	}
	return out
}

func resolveDynamic(s syntax.Statement, params []Value) error {
	dl := collectDynamicLayout(s)
	if len(dl.parts) == 0 && (dl.switchQ == nil || dl.switchQ.OrderSwitch == nil) {
		return nil
	}
	for k, pt := range dl.parts {
		given, left := 0, 0
		for _, name := range pt.controls {
			if i, ok := ParamIndex(name, len(params)); ok && !params[i].IsOmitted() {
				given++
			} else {
				left++
			}
		}
		switch {
		case given+left == 0:
			return refused(reasons.InvalidRequest, "OPTIONAL part %d has no control parameter", k)
		case given > 0 && left > 0:
			return refused(reasons.InvalidRequest, "the request gives %d of the %d control parameters of OPTIONAL part %d", given, given+left, k)
		}
		pt.keep = given > 0
	}
	for k, w := range dl.wheres {
		terms := andTerms(*w)
		var kept []syntax.Expr
		for t, term := range terms {
			switch pt := dl.whereParts[k][t]; {
			case pt == nil:
				kept = append(kept, term)
			case pt.keep:
				kept = append(kept, term.(*syntax.Optional).Cond)
			}
		}
		switch len(kept) {
		case 0:
			*w = nil
		case 1:
			*w = kept[0]
		default:
			*w = &syntax.Chain{Op: syntax.OpAnd, Terms: kept}
		}
	}
	if dl.sets != nil {
		var kept []*syntax.Assignment
		for k, a := range *dl.sets {
			if pt := dl.setParts[k]; pt == nil || pt.keep {
				if pt != nil {
					a.Optional = false
				}
				kept = append(kept, a)
			}
		}
		*dl.sets = kept
	}
	if dl.switchQ != nil && dl.switchQ.OrderSwitch != nil {
		return resolveSwitch(dl.switchQ, params)
	}
	return nil
}

// resolveSwitch puts in the ORDER BY of q the items of the branch of ORDER
// BY SWITCH that the parameter of the switch, from params, names.
func resolveSwitch(q *syntax.Query, params []Value) error {
	sw := q.OrderSwitch
	label := ""
	v, ok := ParamOf(params, sw.Param)
	switch {
	case !ok && sw.Default != nil:
		label = sw.Default.Text.Raw()
	case !ok:
		return refused(reasons.InvalidRequest, "the request leaves out the parameter $%s of ORDER BY SWITCH, which has no DEFAULT", sw.Param.Name)
	case v.String == nil:
		return refused(reasons.InvalidValue, "the parameter $%s of ORDER BY SWITCH is no label", sw.Param.Name)
	default:
		label = *v.String
	}
	for _, br := range sw.Branches {
		if br.Label.Text.Raw() == label {
			q.OrderBy, q.OrderSwitch = br.OrderBy, nil
			return nil
		}
	}
	return refused(reasons.InvalidValue, "ORDER BY SWITCH has no branch of the label of $%s", sw.Param.Name)
}

// paramType is the type of a parameter of a statement.
var paramType = reflect.TypeFor[*syntax.Param]()

// visitParams calls visit with each parameter of the syntax node n, which is
// any node of a statement, in each of its parts and subqueries.
func visitParams(n any, visit func(*syntax.Param)) {
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Pointer:
			if v.IsNil() {
				return
			}
			if v.Type() == paramType {
				visit(v.Interface().(*syntax.Param))
				return
			}
			walk(v.Elem())
		case reflect.Struct:
			for i := range v.NumField() {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice, reflect.Array:
			for i := range v.Len() {
				walk(v.Index(i))
			}
		case reflect.Invalid, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
			reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128, reflect.String,
			reflect.Chan, reflect.Func, reflect.Map, reflect.UnsafePointer:
			// A node of syntax has no parameter in a value of these kinds.
		}
	}
	walk(reflect.ValueOf(n))
}

// BindNamed binds the parsed statement p against cat using params aligned with
// p.ParamNames, rewriting each named parameter occurrence to positional form.
func BindNamed(cat *Catalog, p *syntax.Parsed, params []Value) (*Bound, error) {
	if len(p.ParamNames) != len(params) {
		return nil, fmt.Errorf("bind named: %d parameter names for %d values", len(p.ParamNames), len(params))
	}
	if len(p.ParamNames) == 0 {
		return Bind(cat, p.Statement, params)
	}
	index := make(map[string]string, len(p.ParamNames))
	for i, name := range p.ParamNames {
		index[name] = fmt.Sprintf("p%d", i+1)
	}
	type paramSite struct {
		at   int
		name string
	}
	sites := make(map[int]paramSite, len(p.ParamNames))
	visitParams(p.Statement, func(prm *syntax.Param) {
		sites[prm.At] = paramSite{at: prm.At, name: prm.Name}
	})
	ordered := slices.SortedFunc(maps.Keys(sites), func(a, b int) int {
		return cmp.Compare(b, a)
	})
	sqlText := p.Text
	for _, at := range ordered {
		st := sites[at]
		renamed, ok := index[st.name]
		if !ok {
			continue
		}
		tok := "$" + st.name
		end := st.at + len(tok)
		if st.at < 0 || end > len(sqlText) || sqlText[st.at:end] != tok {
			return nil, fmt.Errorf("bind named: parameter $%s offset %d does not match source text", st.name, st.at)
		}
		sqlText = sqlText[:st.at] + "$" + renamed + sqlText[end:]
	}
	reparsed, perr := syntax.Parse(sqlText)
	if perr != nil {
		return nil, fmt.Errorf("bind named: reparse rewritten SQL: %w", perr)
	}
	return Bind(cat, reparsed.Statement, params)
}

// Resolve returns the statement that the server runs for the statement s
// with the parameters params, as Bind resolves it first: a copy of s without
// its OPTIONAL parts and ORDER BY SWITCH. It returns a *Refusal for
// parameters that the server refuses.
func Resolve(s syntax.Statement, params []Value) (syntax.Statement, error) {
	s = cloneStatement(s)
	if err := resolveDynamic(s, params); err != nil {
		return nil, err
	}
	return s, nil
}

// cloneStatement returns a deep copy of the statement s, whose nodes are
// new: a change of the copy does not change s, and the bindings of the copy
// are not those of s.
func cloneStatement(s syntax.Statement) syntax.Statement {
	return cloneValue(reflect.ValueOf(s)).Interface().(syntax.Statement)
}

// cloneValue returns a deep copy of v, a value of a node of syntax or of a
// part of one.
func cloneValue(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Interface:
		out := reflect.New(v.Type()).Elem()
		if !v.IsNil() {
			out.Set(cloneValue(v.Elem()))
		}
		return out
	case reflect.Pointer:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		out := reflect.New(v.Type().Elem())
		out.Elem().Set(cloneValue(v.Elem()))
		return out
	case reflect.Struct:
		out := reflect.New(v.Type()).Elem()
		out.Set(v)
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				out.Field(i).Set(cloneValue(v.Field(i)))
			}
		}
		return out
	case reflect.Slice:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			out.Index(i).Set(cloneValue(v.Index(i)))
		}
		return out
	case reflect.Array:
		out := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			out.Index(i).Set(cloneValue(v.Index(i)))
		}
		return out
	case reflect.Invalid, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128, reflect.String,
		reflect.Chan, reflect.Func, reflect.Map, reflect.UnsafePointer:
		// A value of these kinds holds no node of syntax: the copy shares it.
	}
	return v
}
