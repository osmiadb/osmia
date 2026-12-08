package bind

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// simpleKinds holds the kind of each type that has no argument.
var simpleKinds = map[syntax.TypeKind]types.Kind{
	syntax.TypeBool:     types.Bool,
	syntax.TypeInt64:    types.Int64,
	syntax.TypeUint64:   types.Uint64,
	syntax.TypeFloat64:  types.Float64,
	syntax.TypeString:   types.String,
	syntax.TypeBytes:    types.Bytes,
	syntax.TypeUUID:     types.UUID,
	syntax.TypeDate:     types.Date,
	syntax.TypeInterval: types.Interval,
	syntax.TypeJSON:     types.JSON,
}

// ParseType returns the type that text writes as a statement writes a type,
// such as the type of a column of a result. It fails as a statement with that
// type fails: with SQL_SYNTAX for a text that is not a type of the DB. A
// REF(<table>) has the name of the table as the text writes it, and no type of
// its key. A nominal type has its schema and name as written, and no base type:
// the text does not give it without a catalog.
func ParseType(text string) (types.Type, error) {
	st, err := syntax.ParseType(text)
	if err != nil {
		return types.Type{}, err.DBError()
	}
	return bindTypeWith(st,
		func(st *syntax.Type) (types.Type, error) {
			return types.RefOf(types.RefTarget{Name: objectName(st.Target)}, types.Type{}), nil
		},
		func(st *syntax.Type) (types.Type, error) {
			if st.Name.Schema == nil {
				return types.Type{}, at(dberr.New(reasons.SqlSyntax, "expected a type, found a name that is not a type"), st.Pos())
			}
			return types.NominalOf(types.NominalTarget{Schema: st.Name.Schema.Name, Name: st.Name.Name.Name}, types.Type{}), nil
		},
	)
}

// objectName returns the name n as the statement writes it: with its
// namespace when the statement writes one.
func objectName(n *syntax.ObjectName) string {
	if n.Schema == nil {
		return n.Name.Name
	}
	return n.Schema.Name + "." + n.Name.Name
}

// refType returns the type of REF(<table>) that st writes. Each place that
// writes a type has its own: a column of a table resolves the table, and a
// CAST has no REF.
type refType func(st *syntax.Type) (types.Type, error)

// namedType returns the nominal type that st writes. When nil, nominal types
// fail with UNIMPLEMENTED.
type namedType func(st *syntax.Type) (types.Type, error)

// bindType returns the type that a statement writes as st, with the REF
// types that ref gives. The functions of package types check the rules of
// the types. A type that the DB does not have fails with SQL_SYNTAX, whose
// sqlOffset is the offset of the type inside that breaks the rule, such as
// Nullable(INT64) in Array(Nullable(INT64)).
func bindType(st *syntax.Type, ref refType) (types.Type, error) {
	return bindTypeWith(st, ref, nil)
}

func bindTypeWith(st *syntax.Type, ref refType, named namedType) (types.Type, error) {
	// The other kinds have no argument and no part: simpleKinds has them.
	//exhaustive:ignore
	switch st.Kind {
	case syntax.TypeNullable:
		inner, err := bindTypeWith(st.Elem, ref, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckNullable(inner); err != nil {
			return types.Type{}, at(err, st.Elem.At)
		}
		return types.NullableOf(inner)
	case syntax.TypeArray:
		elem, err := bindTypeWith(st.Elem, ref, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckElement(elem); err != nil {
			return types.Type{}, at(err, st.Elem.At)
		}
		return types.ArrayOf(elem)
	case syntax.TypeMap:
		key, err := bindTypeWith(st.Key, ref, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckMapKey(key); err != nil {
			return types.Type{}, at(err, st.Key.At)
		}
		value, err := bindTypeWith(st.Elem, ref, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckMapValue(value); err != nil {
			return types.Type{}, at(err, st.Elem.At)
		}
		return types.MapOf(key, value)
	case syntax.TypeStruct:
		fields := make([]types.Field, len(st.Fields))
		for i, f := range st.Fields {
			t, err := bindTypeWith(f.Type, ref, named)
			if err != nil {
				return types.Type{}, err
			}
			fields[i] = types.Field{Name: f.Name.Name, Type: t}
		}
		return types.StructOf(fields)
	case syntax.TypeDecimal:
		//msgcheck:allow precision and scale are SQL DECIMAL type parameters, not row data
		return types.DecimalOf(typeArgument(st.Precision), typeArgument(st.Scale))
	case syntax.TypeRef:
		return ref(st)
	case syntax.TypeNamed:
		if named == nil {
			return types.Type{}, notBuilt("this server does not build nominal types")
		}
		return named(st)
	case syntax.TypeTimestamp:
		if st.TimeZone == nil {
			return types.Of(types.Timestamp), nil
		}
		z, err := timeval.LoadZone(st.TimeZone.Text)
		if err != nil {
			return types.Type{}, err
		}
		return types.TimestampIn(z), nil
	}
	kind, ok := simpleKinds[st.Kind]
	if !ok {
		return types.Type{}, fmt.Errorf("the type at the offset %d has the kind %d, which bind does not know", st.At, st.Kind)
	}
	return types.Of(kind), nil
}

// typeArgument returns the integer that the literal l of an argument of
// DECIMAL writes. A number that does not fit an int is any number above the
// largest precision, which DecimalOf refuses in the same way.
func typeArgument(l *syntax.Literal) int {
	n, err := strconv.Atoi(l.Text)
	if err != nil {
		return decimal.MaxDigits + 1
	}
	return n
}

// at returns err with the offset pos of the statement in sqlOffset, when err
// is SQL_SYNTAX or TYPE_MISMATCH: the errors whose position a client can
// show.
func at(err error, pos int) error {
	var e *dberr.Error
	if errors.As(err, &e) && (e.Reason() == reasons.SqlSyntax || e.Reason() == reasons.TypeMismatch) {
		//msgcheck:allow the offset is a number
		return e.With(dberr.Field(reasons.MetadataSqlOffset, strconv.Itoa(pos)))
	}
	return err
}
