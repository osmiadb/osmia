package harness

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// paramsOf returns the named parameters of a statement of a processor that
// sends the values vs as $p1, $p2, and so on: NULL for a NULL value.
func paramsOf(vs ...types.Value) queryprocessor.ParamMap {
	if len(vs) == 0 {
		return nil
	}
	m := make(queryprocessor.ParamMap, len(vs))
	for i, v := range vs {
		slot := bind.ParamSlot{State: bind.ParamValue, Value: v}
		if v.IsNull() {
			slot.State = bind.ParamNull
		}
		m["p"+strconv.Itoa(i+1)] = slot
	}
	return m
}

// executeTx runs steps in p as ExecuteTx does, and as ExecuteCatalogTx does
// when tn is the zero ID and the first step is a statement that
// ExecuteCatalogTx sends, such as DDL.
func executeTx(p *queryprocessor.Processor, ctx context.Context, tn tenant.Key, steps []queryprocessor.Step, fit func([]exec.Result) error, key *queryprocessor.Idempotency) ([]exec.Result, error) {
	if _, ok := tn.Get(); !ok && len(steps) > 0 {
		if parsed, err := syntax.Parse(steps[0].SQL); err == nil && parsed.Statement.Kind().Class().Sends(statements.RpcExecuteCatalogTx) {
			res, _, err := p.ExecuteCatalogTx(ctx, steps, fit, key)
			return res, err
		}
	}
	return p.ExecuteTx(ctx, tn, steps, fit, key)
}

// mark returns the parameter that takes the value at index i of the Params
// of a Step: $p<i+1>.
func mark(i int) string { return "$p" + strconv.Itoa(i+1) }

// paramMarks returns the parameters that take the n values from index from
// of the Params of a Step, separated by commas.
func paramMarks(from, n int) string {
	out := make([]string, n)
	for i := range out {
		out[i] = mark(from + i)
	}
	return strings.Join(out, ", ")
}

// paramOf returns the value of the parameter p of a statement whose Step has
// the values params: the value at index n-1 for $p<n>. It returns false for
// a parameter of another name, of no value, or that the request leaves out.
func paramOf(params []Value, p *syntax.Param) (Value, bool) {
	n, ok := paramIndex(p.Name, len(params))
	if !ok || params[n].isOmitted() {
		return Value{}, false
	}
	return params[n], true
}

// paramIndex returns the index in the Params of a Step with n values of the
// parameter of the name: n-1 for p<n>.
func paramIndex(name string, n int) (int, bool) {
	i, err := strconv.Atoi(strings.TrimPrefix(name, "p"))
	if err != nil || !strings.HasPrefix(name, "p") || i < 1 || i > n {
		return 0, false
	}
	return i - 1, true
}

// stepParamsMatch reports whether the parameters of the parsed statement p
// are $p1 up to $p<n> of a Step with n values, each once or more.
func stepParamsMatch(p *syntax.Parsed, n int) bool {
	if len(p.ParamNames) != n {
		return false
	}
	for _, name := range p.ParamNames {
		if _, ok := paramIndex(name, n); !ok {
			return false
		}
	}
	return true
}

// paramTuples returns the rows rows of VALUES, each with width parameters,
// from $p1 on.
func paramTuples(rows, width int) string {
	out := make([]string, rows)
	for i := range out {
		out[i] = "(" + paramMarks(i*width, width) + ")"
	}
	return strings.Join(out, ", ")
}

// errRefused wraps the error of a statement that the server refuses for the
// parameters that its request gives, before it runs.
var errRefused = errors.New("the server refuses the statement for its parameters")

// refusedError is the error of a statement that the server refuses with
// the reason of reason. It wraps errRefused.
type refusedError struct {
	reason reasons.Error
	msg    string
}

func (e *refusedError) Error() string {
	return fmt.Sprintf("%v with %s: %s", errRefused, e.reason.Reason(), e.msg)
}

func (e *refusedError) Unwrap() error { return errRefused }

// refused returns an error that wraps errRefused, with the reason r.
func refused(r reasons.Error, format string, args ...any) error {
	return &refusedError{reason: r, msg: fmt.Sprintf(format, args...)}
}

// refusedReason returns the reason of err, an error that refused returned.
func refusedReason(err error) (string, bool) {
	re, ok := errors.AsType[*refusedError](err)
	if !ok {
		return "", false
	}
	return re.reason.Reason(), true
}

// resolveDynamic changes the statement of p, whose Step has the values
// params, into the statement that the server runs for them:
//
//   - a term OPTIONAL (<cond>) of WHERE or HAVING whose control parameters
//     the request gives becomes <cond>, and one whose control parameters it
//     leaves out goes. A WHERE or HAVING whose terms all go goes,
//   - an item SET OPTIONAL <col> = <expr> stays as a plain item when the
//     request gives its control parameters, and goes when it leaves them
//     out. An UPDATE whose items all go keeps an empty SET, which writes
//     nothing,
//   - ORDER BY SWITCH becomes the items of the branch of the label of its
//     parameter, or of its DEFAULT when the request leaves the parameter
//     out.
//
// The control parameters of an OPTIONAL part are the parameters in it that
// no part of the statement outside the OPTIONAL parts has. The parameter of
// ORDER BY SWITCH without DEFAULT is such a part outside. resolveDynamic
// returns an error that wraps errRefused when the server refuses the
// request: an OPTIONAL part without control parameters, or with only some of
// them in the request, and a label of ORDER BY SWITCH that no branch has. It
// changes the parts of SELECT, UPDATE, and DELETE at the top of the
// statement, and of the SELECT parts of a query at its top. An OPTIONAL
// part elsewhere stays, and the model does not run it.
func resolveDynamic(sql string, p *syntax.Parsed, params []Value) error {
	if p.Params == 0 && !strings.Contains(sql, "OPTIONAL") && !strings.Contains(sql, "SWITCH") {
		return nil
	}
	var (
		wheres  []*syntax.Expr
		sets    *[]*syntax.Assignment
		switchQ *syntax.Query
	)
	switch s := p.Statement.(type) {
	case *syntax.Query:
		for _, sel := range s.Selects {
			wheres = append(wheres, &sel.Where, &sel.Having)
		}
		switchQ = s
	case *syntax.Update:
		wheres, sets = []*syntax.Expr{&s.Where}, &s.Set
	case *syntax.Delete:
		wheres = []*syntax.Expr{&s.Where}
	default:
		return nil
	}
	// optional counts the occurrences of each parameter inside the OPTIONAL
	// parts, and parts holds the parameters of each part.
	optional := map[string]int{}
	type part struct {
		names []string
		keep  bool
	}
	var parts []*part
	addPart := func(e syntax.Expr) (*part, error) {
		pt := &part{}
		err := walkExpr(e, func(x syntax.Expr) error {
			if prm, ok := x.(*syntax.Param); ok {
				optional[prm.Name]++
				if !slices.Contains(pt.names, prm.Name) {
					pt.names = append(pt.names, prm.Name)
				}
			}
			return nil
		})
		parts = append(parts, pt)
		return pt, err
	}
	whereParts := make([][]*part, len(wheres))
	for k, w := range wheres {
		for _, term := range andTerms(*w) {
			o, ok := term.(*syntax.Optional)
			if !ok {
				whereParts[k] = append(whereParts[k], nil)
				continue
			}
			pt, err := addPart(o.Cond)
			if err != nil {
				return err
			}
			whereParts[k] = append(whereParts[k], pt)
		}
	}
	var setParts []*part
	if sets != nil {
		for _, a := range *sets {
			if !a.Optional {
				setParts = append(setParts, nil)
				continue
			}
			pt, err := addPart(a.Value)
			if err != nil {
				return err
			}
			setParts = append(setParts, pt)
		}
	}
	defaulted := switchQ != nil && switchQ.OrderSwitch != nil && switchQ.OrderSwitch.Default != nil
	if len(parts) == 0 && !defaulted && (switchQ == nil || switchQ.OrderSwitch == nil) {
		return nil
	}
	occurrences := map[string]int{}
	for _, m := range paramPattern.FindAllString(sql, -1) {
		occurrences[m[1:]]++
	}
	required := func(name string) bool {
		n := occurrences[name]
		if defaulted && switchQ.OrderSwitch.Param.Name == name {
			n--
		}
		return n > optional[name]
	}
	for k, pt := range parts {
		given, left := 0, 0
		for _, name := range pt.names {
			if required(name) {
				continue
			}
			if i, ok := paramIndex(name, len(params)); ok && !params[i].isOmitted() {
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
	for k, w := range wheres {
		terms := andTerms(*w)
		var kept []syntax.Expr
		for t, term := range terms {
			switch pt := whereParts[k][t]; {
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
	if sets != nil {
		var kept []*syntax.Assignment
		for k, a := range *sets {
			if pt := setParts[k]; pt == nil || pt.keep {
				kept = append(kept, a)
			}
		}
		*sets = kept
	}
	if switchQ != nil && switchQ.OrderSwitch != nil {
		return resolveSwitch(switchQ, params)
	}
	return nil
}

// paramPattern matches a parameter in the text of a statement. The load
// writes no '$' in a string literal.
var paramPattern = regexp.MustCompile(`\$[a-z_][a-z0-9_]*`)

// resolveSwitch puts in the ORDER BY of q the items of the branch of ORDER
// BY SWITCH that the parameter of the switch, from params, names.
func resolveSwitch(q *syntax.Query, params []Value) error {
	sw := q.OrderSwitch
	label := ""
	v, ok := paramOf(params, sw.Param)
	switch {
	case !ok && sw.Default != nil:
		label = sw.Default.Text
	case !ok:
		return refused(reasons.InvalidRequest, "the request leaves out the parameter $%s of ORDER BY SWITCH, which has no DEFAULT", sw.Param.Name)
	case v.String == nil:
		return refused(reasons.InvalidValue, "the parameter $%s of ORDER BY SWITCH is no label", sw.Param.Name)
	default:
		label = *v.String
	}
	for _, br := range sw.Branches {
		if br.Label.Text == label {
			q.OrderBy, q.OrderSwitch = br.OrderBy, nil
			return nil
		}
	}
	return refused(reasons.InvalidValue, "ORDER BY SWITCH has no branch of the label of $%s", sw.Param.Name)
}
