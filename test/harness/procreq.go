package harness

import (
	"context"
	"strconv"
	"strings"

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
func executeTx(p *queryprocessor.Processor, ctx context.Context, tn tenant.ID, steps []queryprocessor.Step, fit func([]exec.Result) error, key *queryprocessor.Idempotency) ([]exec.Result, error) {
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
// a parameter of another name, or of no value.
func paramOf(params []Value, p *syntax.Param) (Value, bool) {
	n, err := strconv.Atoi(strings.TrimPrefix(p.Name, "p"))
	if err != nil || !strings.HasPrefix(p.Name, "p") || n < 1 || n > len(params) {
		return Value{}, false
	}
	return params[n-1], true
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
