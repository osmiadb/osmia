package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// collected is the Rows that keeps the columns and every row. It counts
// each row that it keeps in the working memory of the statement acct, with
// account.CollectedRowSize.
type collected struct {
	acct    *account.Statement
	columns []Column
	rows    [][]types.Value
}

func (c *collected) Columns(cols []Column) error {
	c.columns = cols
	return nil
}

func (c *collected) Row(values []types.Value) error {
	if err := c.acct.Hold(account.CollectedRowSize(values)); err != nil {
		return err
	}
	c.rows = append(c.rows, values)
	return nil
}

// selectRows runs the plan p of a SELECT in the environment env. It passes
// the columns to out, and then each row of the result as its nodes make
// the row, and returns the number of the rows.
func (r *run) selectRows(p *plan.Select, env *bind.Env, out Rows) (uint64, error) {
	p, err := selectBranch(p, env)
	if err != nil {
		return 0, err
	}
	if err := out.Columns(p.Columns); err != nil {
		return 0, err
	}
	var n uint64
	err = r.rows(p.Root, env, nil, func(row []types.Value, _ int) (bool, error) {
		n++
		return true, out.Row(row)
	})
	return n, err
}
