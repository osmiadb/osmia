package exec

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// appendRows runs the plan p of an INSERT into an Append-Only table. The
// count is the number of the rows.
//
// An INSERT ... VALUES appends each row before it evaluates the next. An
// INSERT ... SELECT runs its query to the end before it appends a row, as
// into a standard table: the query reads the rows as of the start of the
// statement, and never a row of the statement itself. It holds each row
// until it appends them, and counts it in its working memory. The rows of
// the statement are in at most the UTC days of one append, as
// access.Appender counts them.
//
// last_insert_value() gives each row of VALUES as the statement appends
// it, and the last row of a SELECT after the statement appended them all.
func (r *run) appendRows(p *plan.Insert, env *bind.Env) (Result, error) {
	t := p.Table.Table
	app := access.NewAppender(t)
	var written []access.Row
	keep := func(row access.AppendRow) error {
		if p.Items == nil {
			return nil
		}
		if err := r.acct.Hold(access.RowMemorySize(row.Size(), row.Values)); err != nil {
			return err
		}
		written = append(written, access.Row{Values: row.Values})
		return nil
	}
	n := 0
	if p.Source == nil {
		for _, exprs := range p.Rows {
			values := make([]types.Value, len(exprs))
			for j, x := range exprs {
				v, err := x.Eval(nil, env)
				if err != nil {
					return Result{}, err
				}
				values[j] = v
			}
			row, err := r.appendRow(p, values, env)
			if err != nil {
				return Result{}, err
			}
			if err := app.Append(r.tx, row); err != nil {
				return Result{}, err
			}
			r.tx.Inserted(t.Def, row.Values)
			if err := keep(row); err != nil {
				return Result{}, err
			}
			n++
		}
	} else {
		var rows []access.AppendRow
		err := r.rows(p.Source, env, nil, func(values []types.Value, _ int) (bool, error) {
			row, err := r.appendRow(p, values, env)
			if err != nil {
				return false, err
			}
			if err := r.acct.Hold(access.RowMemorySize(row.Size(), row.Values)); err != nil {
				return false, err
			}
			rows = append(rows, row)
			return true, nil
		})
		if err != nil {
			return Result{}, err
		}
		for _, row := range rows {
			if err := app.Append(r.tx, row); err != nil {
				return Result{}, err
			}
			written = append(written, access.Row{Values: row.Values})
		}
		if len(rows) > 0 {
			r.tx.Inserted(t.Def, rows[len(rows)-1].Values)
		}
		n = len(rows)
	}
	return r.returned(p.Returning, uint64(n), written, env)
}

// appendRow returns the row that an INSERT appends to an Append-Only table
// for the values of its targets, values: the row of filledRow, with the
// value of each generated column. It fails as access.EncodeAppend does, and
// with CHECK_VIOLATION when the row breaks a CHECK constraint of the table.
func (r *run) appendRow(p *plan.Insert, values []types.Value, env *bind.Env) (access.AppendRow, error) {
	row, err := r.filledRow(p, values, env)
	if err != nil {
		return access.AppendRow{}, err
	}
	for i, v := range row {
		row[i] = v.WithoutTenant()
	}
	for _, g := range p.Generated {
		v, err := g.Value.Eval(row, env)
		if err != nil {
			return access.AppendRow{}, err
		}
		row[g.Pos] = v
	}
	next, err := access.EncodeAppend(p.Table.Table, row)
	if err != nil {
		return access.AppendRow{}, err
	}
	return next, checkRow(p.Table, next.Values, env)
}

// AppendRows runs the plan p of a structured AppendBatch in tx: it appends
// a row to the Append-Only table of p for each row of rows, whose values are
// the values of the targets of p, in their order, as INSERT ... VALUES does
// with one statement. It returns the number of the rows.
//
// A value whose type the column does not accept fails with TYPE_MISMATCH,
// as a parameter in its place does. An error of a row has the metadata
// rowIndex, the position of the row in rows. When it fails, tx can hold a
// part of the rows, and must not commit.
func AppendRows(tx Txn, acct *account.Statement, p *plan.Insert, rows [][]types.Value, lead Leader) (uint64, error) {
	r, env := newRun(tx, acct, p, nil, lead)
	t := p.Table.Table
	tx.UseTable(t.Def.ID, p.Table.Schema, p.Table.Object)
	app := access.NewAppender(t)
	columns := len(p.Targets)
	if p.Tenant != nil {
		columns--
	}
	for i, values := range rows {
		err := func() error {
			if len(values) != columns {
				return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the row has %d values, and the batch appends %d columns", len(values), columns))
			}
			for j, v := range values {
				col := t.Def.Columns[p.Targets[j]]
				typ, err := types.TypeOf(v)
				if err != nil {
					return err
				}
				if !col.Type.Accepts(typ) {
					//msgcheck:allow the message holds the names of a column and of types, which the rule allows
					return dberr.New(reasons.TypeMismatch, "the value has the type "+typ.String()+", and the column "+col.Name+" has the type "+col.Type.String())
				}
			}
			row, err := r.appendRow(p, values, env)
			if err != nil {
				return err
			}
			if err := app.Append(tx, row); err != nil {
				return err
			}
			tx.Inserted(t.Def, row.Values)
			return acct.Pass(row.Size())
		}()
		if err != nil {
			return 0, atRow(i, err)
		}
	}
	return uint64(len(rows)), nil
}

// atRow returns err, the failure of the row at the index i of a structured
// AppendBatch, with the index in its metadata rowIndex.
func atRow(i int, err error) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() == reasons.Internal {
		return err
	}
	//msgcheck:allow the value is the decimal digits of the position of the row in its batch
	return errors.Join(e.With(dberr.Field(reasons.MetadataRowIndex, strconv.Itoa(i))), err)
}
