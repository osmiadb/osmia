package exec

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// rowInputSource is a sealed sum describing where a DML rowPipeline reads its
// input rows: literal VALUES tuples or a planned query node.
type rowInputSource interface {
	rowInputSource()
}

type valuesRowSource struct {
	rows [][]bind.EvalExpr
}

type queryRowSource struct {
	node   plan.Node
	buffer bool
}

func (valuesRowSource) rowInputSource() {}
func (queryRowSource) rowInputSource()  {}

// rowErrorMode selects how a rowPipeline handles row-level evaluation and
// apply failures.
type rowErrorMode uint8

const (
	// rowErrorStrict stops at the first error and wraps it in access.RowError.
	rowErrorStrict rowErrorMode = iota
	// rowErrorSkipStream evaluates and applies each row in one pass, skipping
	// catchable row errors via rowErrorCollector.
	rowErrorSkipStream
	// rowErrorSkipStaged evaluates every input row on the starting snapshot
	// before applying passing candidates in order, merging row errors from both
	// passes.
	rowErrorSkipStaged
)

// rowPipeline unifies input row evaluation (operating on []bind.EvalExpr) and
// ON ROW ERROR SKIP handling across INSERT, UPSERT, EMIT, EMIT ASYNC, and
// INSERT INTO dead_letters().
type rowPipeline struct {
	input  rowInputSource
	errors rowErrorMode
}

// run evaluates each input row in order and passes it to apply. Errors from a
// row or its input query are returned as *access.RowError carrying the input
// row index (except structural plan mismatches, which return directly). When
// after is non-nil and apply returns nil, after runs outside ON ROW ERROR SKIP
// so post-apply errors (such as RETURNING evaluation) fail the statement.
func (p rowPipeline) run(r *run, env *bind.Env, apply func(index int, values []types.Value) error, after func(index int) error) ([]dberr.RowError, error) {
	switch p.errors {
	case rowErrorStrict:
		return nil, p.runStrict(r, env, apply, after)
	case rowErrorSkipStream:
		return p.runSkipStream(r, env, apply, after)
	case rowErrorSkipStaged:
		return p.runSkipStaged(r, env, apply, after)
	default:
		return nil, fmt.Errorf("unexpected row error mode %d", p.errors)
	}
}

func (p rowPipeline) runStrict(r *run, env *bind.Env, apply func(int, []types.Value) error, after func(int) error) error {
	n := 0
	next := func(values []types.Value) error {
		if err := apply(n, values); err != nil {
			return &access.RowError{Row: n, Err: err}
		}
		if after != nil {
			if err := after(n); err != nil {
				return &access.RowError{Row: n, Err: err}
			}
		}
		if err := r.acct.Pass(0); err != nil {
			return &access.RowError{Row: n, Err: err}
		}
		n++
		return nil
	}
	switch src := p.input.(type) {
	case valuesRowSource:
		for _, exprs := range src.rows {
			values, err := evalRowValues(exprs, nil, env)
			if err != nil {
				return &access.RowError{Row: n, Err: err}
			}
			if err := next(values); err != nil {
				return err
			}
		}
		return nil
	case queryRowSource:
		if !src.buffer {
			err := r.rows(src.node, env, nil, func(values []types.Value, _ int) (bool, error) {
				if err := next(values); err != nil {
					return false, err
				}
				return true, nil
			})
			if _, ok := errors.AsType[*access.RowError](err); err != nil && !ok {
				return &access.RowError{Row: n, Err: err}
			}
			return err
		}
		held := r.acct.Scope()
		defer held.Release()
		var rows [][]types.Value
		err := r.rows(src.node, env, nil, func(values []types.Value, _ int) (bool, error) {
			if err := held.Hold(account.RowMemorySize(0, values)); err != nil {
				return false, err
			}
			rows = append(rows, slices.Clone(values))
			return true, nil
		})
		if err != nil {
			return &access.RowError{Row: len(rows), Err: err}
		}
		for _, values := range rows {
			if err := next(values); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unexpected row input source %T", p.input)
	}
}

func (p rowPipeline) runSkipStream(r *run, env *bind.Env, apply func(int, []types.Value) error, after func(int) error) ([]dberr.RowError, error) {
	evaluated := rowErrorCollector{acct: r.acct}
	err := p.eachEvaluated(r, env, func(i int, values []types.Value, err error) error {
		if err == nil {
			err = apply(i, values)
		}
		if err != nil {
			if addErr := evaluated.Add(uint32(i), err); addErr != nil {
				return addErr
			}
		} else if after != nil {
			if err := after(i); err != nil {
				return err
			}
		}
		return r.acct.Pass(0)
	})
	return evaluated.recorded, err
}

func (p rowPipeline) runSkipStaged(r *run, env *bind.Env, apply func(int, []types.Value) error, after func(int) error) ([]dberr.RowError, error) {
	evaluated := rowErrorCollector{acct: r.acct}
	held := r.acct.Scope()
	defer held.Release()
	type candidate struct {
		row    int
		values []types.Value
	}
	var candidates []candidate
	err := p.eachEvaluated(r, env, func(i int, values []types.Value, err error) error {
		if err != nil {
			return evaluated.Add(uint32(i), err)
		}
		if err := held.Hold(account.RowMemorySize(0, values)); err != nil {
			return err
		}
		candidates = append(candidates, candidate{row: i, values: values})
		return r.acct.Pass(0)
	})
	if err != nil {
		return nil, err
	}
	applied := rowErrorCollector{acct: r.acct}
	for _, c := range candidates {
		if err := apply(c.row, c.values); err != nil {
			if err := applied.Add(uint32(c.row), err); err != nil {
				return nil, &access.RowError{Row: c.row, Err: err}
			}
			continue
		}
		if after != nil {
			if err := after(c.row); err != nil {
				return nil, &access.RowError{Row: c.row, Err: err}
			}
		}
	}
	return mergeRowErrors(evaluated.recorded, applied.recorded)
}

func (p rowPipeline) eachEvaluated(r *run, env *bind.Env, fn func(int, []types.Value, error) error) error {
	switch src := p.input.(type) {
	case valuesRowSource:
		for i, exprs := range src.rows {
			values, err := evalRowValues(exprs, nil, env)
			if err := fn(i, values, err); err != nil {
				return &access.RowError{Row: i, Err: err}
			}
		}
		return nil
	case queryRowSource:
		proj, ok := src.node.(*plan.Project)
		if !ok {
			return fmt.Errorf("the query of a statement with ON ROW ERROR SKIP is the node %T, and not a Project of the elements of an unnest", src.node)
		}
		i := 0
		err := r.rows(proj.Input, env, nil, func(elem []types.Value, _ int) (bool, error) {
			values, err := evalRowValues(proj.Items, elem, env)
			if err := fn(i, values, err); err != nil {
				return false, err
			}
			i++
			return true, nil
		})
		if err != nil {
			return &access.RowError{Row: i, Err: err}
		}
		return nil
	default:
		return fmt.Errorf("unexpected row input source %T", p.input)
	}
}

// evalRowValues evaluates each expression of exprs against row in env.
func evalRowValues(exprs []bind.EvalExpr, row []types.Value, env *bind.Env) ([]types.Value, error) {
	values := make([]types.Value, len(exprs))
	for j, x := range exprs {
		v, err := x.Eval(row, env)
		if err != nil {
			return nil, err
		}
		values[j] = v
	}
	return values, nil
}
