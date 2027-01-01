package exec

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// rowInputSource is a sealed sum describing where a DML rowPipeline reads its
// input rows: literal VALUES tuples or a planned query node.
//
//sumtype:decl
type rowInputSource interface {
	rowInputSource()
}

type valuesRowSource struct {
	rows [][]bind.EvalExpr
}

type queryRowSource struct {
	node plan.Node
}

func (valuesRowSource) rowInputSource() {}
func (queryRowSource) rowInputSource()  {}

// rowErrorMode is a sealed sum selecting how a rowPipeline handles row-level
// evaluation and apply failures.
//
//sumtype:decl
type rowErrorMode interface {
	rowErrorMode()
}

// rowErrorStrict stops at the first error and wraps it in rowwrite.RowError.
type rowErrorStrict struct {
	// bufferQuery reads a query source to completion into working memory
	// before applying any row, so the query reads the starting snapshot.
	bufferQuery bool
}

// rowRunner supplies the working-memory account and query-node execution
// callback needed by rowPipeline and writeEvents without exposing run.
//
//exhaustruct:enforce
type rowRunner struct {
	acct    *account.Statement
	runNode func(n plan.Node, env *bind.Env, left []types.Value, out emit) error
}

// rowErrorSkipStream evaluates and applies each row in one pass, skipping
// catchable row errors via rowErrorCollector. It is used when a statement with
// ON ROW ERROR SKIP cannot observe earlier writes from the same statement:
//   - writeEvents (EMIT, EMIT ASYNC, and INSERT INTO dead_letters()) always
//     selects rowErrorSkipStream{} because uncommitted stream, outbox, and
//     DLQ events are invisible to SQL subqueries and path expressions before
//     commit.
//   - insertRowPipeline (INSERT and UPSERT) selects rowErrorSkipStream{} only
//     when the statement has no subqueries and no path expressions.
type rowErrorSkipStream struct{}

// rowErrorSkipStaged evaluates every input row on the starting snapshot before
// applying passing candidates in order, merging row errors from both passes.
// It is used when insertRowPipeline (INSERT or UPSERT) with ON ROW ERROR SKIP
// contains a subquery or a path expression, because SQL subqueries and paths
// can observe uncommitted table rows written earlier by the same statement;
// buffered candidates count toward working memory.
type rowErrorSkipStaged struct{}

func (rowErrorStrict) rowErrorMode()     {}
func (rowErrorSkipStream) rowErrorMode() {}
func (rowErrorSkipStaged) rowErrorMode() {}

// rowPipeline unifies input row evaluation (operating on []bind.EvalExpr) and
// ON ROW ERROR SKIP handling across INSERT, UPSERT, EMIT, EMIT ASYNC, and
// INSERT INTO dead_letters().
//
// # Invariants
//
//   - Callers targeting uncommitted table rows (insertRowPipeline) must select
//     rowErrorSkipStaged{} whenever subqueries or path expressions can observe
//     earlier rows written by the same statement.
//   - Callers targeting commit-staged event logs (writeEvents) always select
//     rowErrorSkipStream{} because uncommitted stream, outbox, and DLQ events
//     are invisible to SQL queries before commit.
//
//exhaustruct:enforce
type rowPipeline struct {
	input  rowInputSource
	errors rowErrorMode
}

func noCommit(int, struct{}) error { return nil }

// run evaluates each input row in order and passes it to apply. Errors from a
// row or its input query are returned as *rowwrite.RowError carrying the input
// row index (except structural plan mismatches, which return directly).
func (p rowPipeline) run(rr rowRunner, env *bind.Env, apply func(index int, values []types.Value) error) ([]dberr.RowError, error) {
	return p.runCommit(rr, env, func(index int, values []types.Value) (opt.Val[struct{}], error) {
		return opt.None[struct{}](), apply(index, values)
	}, noCommit)
}

// runCommit evaluates each input row in order and passes it to apply. When
// apply returns a present value and nil error, commit runs outside ON ROW
// ERROR SKIP so post-apply errors (such as RETURNING evaluation) fail the
// statement. Errors from a row or its input query are returned as
// *rowwrite.RowError carrying the input row index (except structural plan
// mismatches, which return directly).
func (p rowPipeline) runCommit[T any](rr rowRunner, env *bind.Env, apply func(index int, values []types.Value) (opt.Val[T], error), commit func(index int, val T) error) ([]dberr.RowError, error) {
	switch m := p.errors.(type) {
	case rowErrorStrict:
		return nil, p.runStrict(rr, env, m.bufferQuery, apply, commit)
	case rowErrorSkipStream:
		return p.runSkipStream(rr, env, apply, commit)
	case rowErrorSkipStaged:
		return p.runSkipStaged(rr, env, apply, commit)
	default:
		return nil, fmt.Errorf("unexpected row error mode %T", p.errors)
	}
}

func (p rowPipeline) runStrict[T any](rr rowRunner, env *bind.Env, bufferQuery bool, apply func(int, []types.Value) (opt.Val[T], error), commit func(int, T) error) error {
	n := 0
	next := func(values []types.Value) error {
		out, err := apply(n, values)
		if err != nil {
			return &rowwrite.RowError{Row: n, Err: err}
		}
		if v, ok := out.Get(); ok {
			if err := commit(n, v); err != nil {
				return &rowwrite.RowError{Row: n, Err: err}
			}
		}
		if err := rr.acct.Pass(0); err != nil {
			return &rowwrite.RowError{Row: n, Err: err}
		}
		n++
		return nil
	}
	switch src := p.input.(type) {
	case valuesRowSource:
		for _, exprs := range src.rows {
			values, err := evalRowValues(exprs, nil, env)
			if err != nil {
				return &rowwrite.RowError{Row: n, Err: err}
			}
			if err := next(values); err != nil {
				return err
			}
		}
		return nil
	case queryRowSource:
		if !bufferQuery {
			err := rr.runNode(src.node, env, nil, func(values []types.Value, _ int) (bool, error) {
				if err := next(values); err != nil {
					return false, err
				}
				return true, nil
			})
			if _, ok := errors.AsType[*rowwrite.RowError](err); err != nil && !ok {
				return &rowwrite.RowError{Row: n, Err: err}
			}
			return err
		}
		held := rr.acct.Scope()
		defer held.Release()
		var rows [][]types.Value
		err := rr.runNode(src.node, env, nil, func(values []types.Value, _ int) (bool, error) {
			if err := held.Hold(account.RowMemorySize(0, values)); err != nil {
				return false, err
			}
			rows = append(rows, slices.Clone(values))
			return true, nil
		})
		if err != nil {
			return &rowwrite.RowError{Row: len(rows), Err: err}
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

func (p rowPipeline) runSkipStream[T any](rr rowRunner, env *bind.Env, apply func(int, []types.Value) (opt.Val[T], error), commit func(int, T) error) ([]dberr.RowError, error) {
	evaluated := rowErrorCollector{acct: rr.acct}
	err := p.eachEvaluated(rr, env, func(i int, values []types.Value, err error) error {
		var out opt.Val[T]
		if err == nil {
			out, err = apply(i, values)
		}
		if err != nil {
			if addErr := evaluated.Add(uint32(i), err); addErr != nil {
				return addErr
			}
		} else if v, ok := out.Get(); ok {
			if err := commit(i, v); err != nil {
				return err
			}
		}
		return rr.acct.Pass(0)
	})
	return evaluated.recorded, err
}

func (p rowPipeline) runSkipStaged[T any](rr rowRunner, env *bind.Env, apply func(int, []types.Value) (opt.Val[T], error), commit func(int, T) error) ([]dberr.RowError, error) {
	evaluated := rowErrorCollector{acct: rr.acct}
	held := rr.acct.Scope()
	defer held.Release()
	type candidate struct {
		row    int
		values []types.Value
	}
	var candidates []candidate
	err := p.eachEvaluated(rr, env, func(i int, values []types.Value, err error) error {
		if err != nil {
			return evaluated.Add(uint32(i), err)
		}
		if err := held.Hold(account.RowMemorySize(0, values)); err != nil {
			return err
		}
		candidates = append(candidates, candidate{row: i, values: values})
		return rr.acct.Pass(0)
	})
	if err != nil {
		return nil, err
	}
	applied := rowErrorCollector{acct: rr.acct}
	for _, c := range candidates {
		out, err := apply(c.row, c.values)
		if err != nil {
			if err := applied.Add(uint32(c.row), err); err != nil {
				return nil, &rowwrite.RowError{Row: c.row, Err: err}
			}
		} else if v, ok := out.Get(); ok {
			if err := commit(c.row, v); err != nil {
				return nil, &rowwrite.RowError{Row: c.row, Err: err}
			}
		}
		if err := rr.acct.Pass(0); err != nil {
			return nil, &rowwrite.RowError{Row: c.row, Err: err}
		}
	}
	return mergeRowErrors(evaluated.recorded, applied.recorded)
}

func (p rowPipeline) eachEvaluated(rr rowRunner, env *bind.Env, fn func(int, []types.Value, error) error) error {
	switch src := p.input.(type) {
	case valuesRowSource:
		for i, exprs := range src.rows {
			values, err := evalRowValues(exprs, nil, env)
			if err := fn(i, values, err); err != nil {
				return &rowwrite.RowError{Row: i, Err: err}
			}
		}
		return nil
	case queryRowSource:
		proj, ok := src.node.(*plan.Project)
		if !ok {
			return fmt.Errorf("the query of a statement with ON ROW ERROR SKIP is the node %T, and not a Project of the elements of an unnest", src.node)
		}
		i := 0
		err := rr.runNode(proj.Input, env, nil, func(elem []types.Value, _ int) (bool, error) {
			values, err := evalRowValues(proj.Items, elem, env)
			if err := fn(i, values, err); err != nil {
				return false, err
			}
			i++
			return true, nil
		})
		if err != nil {
			return &rowwrite.RowError{Row: i, Err: err}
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
