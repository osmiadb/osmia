package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// alterTable runs the plan p of an ALTER TABLE in the Env env: it writes the
// definition of the table after the statement, and the definitions of the
// other tables that the statement changes, through access.AlterTable. The
// DEFAULT of a column that the statement adds gives the value of the rows
// that are there, at the transaction time of env. A new name of the table
// moves its name.
func (r *run) alterTable(p *plan.AlterTable, env *bind.Env) (Result, error) {
	def := p.Def
	if o := p.Origin; o != nil {
		v, err := o.Value.Eval(nil, env)
		if err != nil {
			return Result{}, err
		}
		def = def.Clone()
		c := &def.Columns[o.Pos]
		if c.OriginDefault, err = access.OriginDefault(access.Table{Def: def, Name: p.Full}, *c, v); err != nil {
			return Result{}, err
		}
	}
	if n := p.Rename; n != nil {
		if err := access.RenameTable(r.tx, n.Namespace, n.From, n.To, def.ID); err != nil {
			return Result{}, err
		}
	}
	return Result{}, access.AlterTable(r.tx, p.Old, def, p.Full, p.Peers)
}
