package harness

import (
	"context"
	"strconv"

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
