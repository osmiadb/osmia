package exec

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// alterEvents runs the plan p of an ALTER STREAM or an ALTER QUEUE in the
// Env env, as alterTable runs an ALTER TABLE: it writes the definition of
// the object after the statement through ddl.AlterEvents. The DEFAULT of a
// column that the statement adds gives the value of the events that are
// there, at the transaction time of env. A CHECK constraint that the
// statement adds to an object with events holds for the values of those
// events, or the statement fails with CHECK_VIOLATION. A new name of the
// object moves its name.
func (d ddlExecutor) alterEvents(p *plan.AlterStream, env *bind.Env) (Result, error) {
	def := p.Def
	if o := p.Origin; o != nil {
		v, err := o.Value.Eval(nil, env)
		if err != nil {
			return Result{}, err
		}
		def = cloneEvents(def)
		e, ok := catalog.EventsOf(def)
		if !ok {
			return Result{}, fmt.Errorf("the ALTER of the events of %s holds the definition of a %s", p.Full, def.Object().Kind)
		}
		c := &e.Columns[o.Pos]
		if c.OriginDefault, err = codec.OriginDefaultIdent(p.Kind, p.Full, p.FullIdent, *c, v); err != nil {
			return Result{}, err
		}
	}
	if p.OriginCheck != nil {
		e, ok := catalog.EventsOf(def)
		if !ok {
			return Result{}, fmt.Errorf("the ALTER of the events of %s holds the definition of a %s", p.Full, def.Object().Kind)
		}
		if err := checkOrigin(p.Kind, p.Full, p.FullIdent, p.OriginCheck, e.Columns, env); err != nil {
			return Result{}, err
		}
	}
	full := p.Full
	if n := p.Rename; n != nil {
		schema, _ := catalog.SplitName(p.Full)
		full = schema + "." + n.To
		if err := ddl.RenameEvents(d.tx, n.Namespace, n.From, n.To, full, def); err != nil {
			return Result{}, err
		}
	}
	if err := ddl.AlterEvents(d.tx, p.Old, def, full, p.Peers); err != nil {
		return Result{}, err
	}
	if p.CheckLinks {
		id := def.Object().ID
		d.tx.DeferDDLCheck(func(c catalog.Reader) error {
			return ddl.CheckTableLinkTypes(c, id, full)
		})
	}
	return Result{}, nil
}

// alterEvent runs the plan p of an ALTER EVENT in env.
func (d ddlExecutor) alterEvent(p *plan.AlterEvent, env *bind.Env) (Result, error) {
	def := p.Def
	if o := p.Origin; o != nil {
		v, err := o.Value.Eval(nil, env)
		if err != nil {
			return Result{}, err
		}
		def = def.Clone()
		c := &def.Columns[o.Pos]
		if c.OriginDefault, err = codec.OriginDefaultIdent(catalog.KindEvent, p.Full, p.FullIdent, *c, v); err != nil {
			return Result{}, err
		}
	}
	if err := checkOrigin(catalog.KindEvent, p.Full, p.FullIdent, p.OriginCheck, def.Columns, env); err != nil {
		return Result{}, err
	}
	full := p.Full
	if n := p.Rename; n != nil {
		schema, _ := catalog.SplitName(p.Full)
		full = schema + "." + n.To
		if err := ddl.RenameEvent(d.tx, n.Namespace, n.From, n.To, full, def); err != nil {
			return Result{}, err
		}
	}
	if err := ddl.AlterEvent(d.tx, p.Old, def, full); err != nil {
		return Result{}, err
	}
	return Result{}, nil
}

// checkOrigin checks ck against the OriginDefault values of cols. A condition
// that evaluates to FALSE fails with CHECK_VIOLATION.
func checkOrigin(kind catalog.ObjectKind, _ string, fullIdent dberr.Ident, ck *bind.OriginCheck, cols []catalog.Column, env *bind.Env) error {
	if ck == nil {
		return nil
	}
	row := make([]types.Value, len(cols))
	for i := range row {
		row[i] = types.Null()
	}
	if len(ck.Columns) > 0 {
		vals := make([]types.Value, len(ck.Columns))
		if err := codec.DecodeEventColumnsInto(cols, ck.Columns, nil, vals); err != nil {
			return err
		}
		for i, pos := range ck.Columns {
			row[pos] = vals[i]
		}
	}
	holds, err := ck.Holds(row, env)
	if err != nil || holds {
		return err
	}
	fields := []dberr.FieldValue{
		dberr.FieldIdent(reasons.MetadataObjectName, fullIdent),
		dberr.FieldIdent(reasons.MetadataConstraint, ck.NameIdent),
	}
	if fv, ok := catalog.ObjectTypeField(kind.ObjectType()); ok {
		fields = append(fields, fv)
	}
	return dberr.NewMsg(reasons.CheckViolation, dberr.Sprintf("the events of the %s %s break the CHECK constraint %s with the values that ADD COLUMN gave them", dberr.IdentOf(kind), fullIdent, ck.NameIdent), fields...)
}

// cloneEvents returns a copy of d, a Stream or a Queue, that the statement
// can change.
func cloneEvents(d catalog.Descriptor) catalog.Descriptor {
	switch d := d.(type) {
	case *catalog.Stream:
		return d.Clone()
	case *catalog.Queue:
		return d.Clone()
	case *catalog.Namespace, *catalog.NominalType, *catalog.Table, *catalog.Consumer, *catalog.Schedule, *catalog.Event:
	}
	return d
}
