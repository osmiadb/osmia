package bind

import (
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// BindKillUUID binds the UUID expression of a KILL QUERY or KILL WATCH
// statement. It enforces UUID type (TYPE_MISMATCH), rejects subqueries
// (INVALID_REQUEST), and rejects untyped NULL (INVALID_VALUE).
func BindKillUUID(p *syntax.Parsed, expr syntax.Expr, what dberr.ConstMsg) (*Expr, ParamTable, error) {
	if expr == nil {
		return nil, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s requires a UUID expression", dberr.Const(what)))
	}
	b := newBinder(configOf(Catalog{}, Request{}), p.ParamNames, p.Params)
	x, err := exprBinder(b).compileAs(expr, &scope{}, typerule.Expect{T: types.Of(types.UUID)})
	if err != nil {
		return nil, nil, err
	}
	if x.Queries {
		return nil, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the ID of %s at the offset %d has a subquery; write a constant expression or a parameter", dberr.Const(what), expr.Pos()))
	}
	if typerule.IsNull(x.typ) {
		return nil, nil, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the ID of %s is NULL; give a UUID", dberr.Const(what)))
	}
	if t := x.typ.ValueType(); t.Kind() != types.UUID {
		return nil, nil, typerule.Mismatch(expr.Pos(), dberr.Sprintf("%s takes a UUID, and the expression has the type %s", dberr.Const(what), dberr.IdentOf(x.typ)))
	}
	params, err := b.s.out.paramTable()
	if err != nil {
		return nil, nil, err
	}
	return x, params, nil
}

// KillUUIDValue evaluates a bound expression returned by BindKillUUID and
// rejects NULL with INVALID_VALUE.
func KillUUIDValue(expr *Expr, env *Env, what dberr.ConstMsg) (uuid.UUID, error) {
	v, err := expr.Eval(nil, env)
	if err != nil {
		return uuid.UUID{}, err
	}
	if v.IsNull() {
		return uuid.UUID{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the ID of %s is NULL; give a UUID", dberr.Const(what)))
	}
	return v.AsUUID(), nil
}
