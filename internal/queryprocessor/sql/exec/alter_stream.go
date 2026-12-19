package exec

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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
func (r *writeRun) alterEvents(p *plan.AlterStream, env *bind.Env) (Result, error) {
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
		if c.OriginDefault, err = access.OriginDefaultIdent(objectTypeConst(p.Kind), p.Full, p.FullIdent, *c, v); err != nil {
			return Result{}, err
		}
	}
	if err := r.checkOrigin(p, def, env); err != nil {
		return Result{}, err
	}
	full := p.Full
	if n := p.Rename; n != nil {
		schema, _ := catalog.SplitName(p.Full)
		full = schema + "." + n.To
		if err := ddl.RenameEvents(r.tx, n.Namespace, n.From, n.To, full, def); err != nil {
			return Result{}, err
		}
	}
	if err := ddl.AlterEvents(r.tx, p.Old, def, full, p.Peers); err != nil {
		return Result{}, err
	}
	if p.CheckLinks {
		id := def.Object().ID
		r.tx.DeferDDLCheck(func(c catalog.Reader) error {
			return ddl.CheckTableLinkTypes(c, id, full)
		})
	}
	return Result{}, nil
}

// checkOrigin checks the CHECK constraint that the plan p adds to an object
// with events, when it has one, on the values that the events read: the
// OriginDefault of each column of def that the condition reads. A condition
// that is FALSE fails with CHECK_VIOLATION.
func (r *run) checkOrigin(p *plan.AlterStream, def catalog.Descriptor, env *bind.Env) error {
	ck := p.OriginCheck
	if ck == nil {
		return nil
	}
	e, ok := catalog.EventsOf(def)
	if !ok {
		return fmt.Errorf("the ALTER of the events of %s holds the definition of a %s", p.Full, def.Object().Kind)
	}
	cols := e.Columns
	row := make([]types.Value, len(cols))
	for i := range row {
		row[i] = types.Null()
	}
	if len(ck.Columns) > 0 {
		vals := make([]types.Value, len(ck.Columns))
		if err := access.DecodeEventColumnsInto(cols, ck.Columns, nil, vals); err != nil {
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
	return dberr.NewMsg(reasons.CheckViolation, dberr.Sprintf("the events of the %s %s break the CHECK constraint %s with the values that ADD COLUMN gave them", dberr.IdentOf(p.Kind), p.FullIdent, ck.NameIdent),
		objectTypeField(p.Kind), dberr.FieldIdent(reasons.MetadataObjectName, p.FullIdent),
		dberr.FieldIdent(reasons.MetadataConstraint, ck.NameIdent))
}

// cloneEvents returns a copy of d, a Stream or a Queue, that the statement
// can change.
func cloneEvents(d catalog.Descriptor) catalog.Descriptor {
	switch d := d.(type) {
	case *catalog.Stream:
		return d.Clone()
	case *catalog.Queue:
		return d.Clone()
	}
	return d
}

func objectTypeConst(k catalog.ObjectKind) dberr.ConstMsg {
	switch k {
	case catalog.KindStream:
		return catalog.ObjectStream
	case catalog.KindQueue:
		return catalog.ObjectQueue
	case catalog.KindSchedule:
		return catalog.ObjectSchedule
	case catalog.KindConsumer:
		return catalog.ObjectConsumer
	case catalog.KindTable:
		return catalog.ObjectTable
	case catalog.KindType:
		return catalog.ObjectNominalType
	case catalog.KindNamespace:
		return catalog.ObjectSchema
	}
	panic(fmt.Sprintf("exec: unknown catalog.ObjectKind %d", k))
}

func objectTypeField(k catalog.ObjectKind) dberr.FieldValue {
	switch k {
	case catalog.KindStream:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectStream)
	case catalog.KindQueue:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectQueue)
	case catalog.KindSchedule:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchedule)
	case catalog.KindConsumer:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectConsumer)
	case catalog.KindTable:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable)
	case catalog.KindType:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectNominalType)
	case catalog.KindNamespace:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchema)
	}
	panic(fmt.Sprintf("exec: unknown catalog.ObjectKind %d", k))
}
