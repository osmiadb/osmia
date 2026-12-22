package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// alterTable runs the plan p of an ALTER TABLE in the Env env: it writes the
// definition of the table after the statement, and the definitions of the
// other tables that the statement changes, through ddl.AlterTable. The
// DEFAULT of a column that the statement adds gives the value of the rows
// that are there, at the transaction time of env. A new name of the table
// moves its name.
func (d ddlExecutor) alterTable(p *plan.AlterTable, env *bind.Env) (Result, error) {
	def := p.Def
	if o := p.Origin; o != nil {
		v, err := o.Value.Eval(nil, env)
		if err != nil {
			return Result{}, err
		}
		def = def.Clone()
		c := &def.Columns[o.Pos]
		if c.OriginDefault, err = codec.OriginDefaultIdent(catalog.KindTable, p.Full, p.FullIdent, *c, v); err != nil {
			return Result{}, err
		}
	}
	full := p.Full
	if n := p.Rename; n != nil {
		schema, _ := catalog.SplitName(p.Full)
		if err := ddl.RenameTable(d.tx, n.Namespace, schema, n.From, n.To, def.ID); err != nil {
			return Result{}, err
		}
		full = schema + "." + n.To
		if err := ddl.RenameTableTypeUsers(d.tx, def, full); err != nil {
			return Result{}, err
		}
	}
	if err := ddl.AlterTable(d.tx, p.Old, def, full, p.Peers, p.Events); err != nil {
		return Result{}, err
	}
	if p.CheckLinks {
		id := def.ID
		d.tx.DeferDDLCheck(func(c catalog.Reader) error {
			return ddl.CheckTableLinkTypes(c, id, full)
		})
	}
	return Result{}, nil
}
