package bind

import (
	"errors"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// bindCreateType binds CREATE [TENANT] TYPE [IF NOT EXISTS] <name> AS
// <base>. It reads the namespace and the name through Reads so the
// transaction conflicts with a concurrent creation of an object with the
// same name. Built-in type names (case-insensitively, including Nullable)
// fail with INVALID_REQUEST, and the base type must be one of the 11
// built-in ordered scalar types, or of STRING, UUID, INT64, and UINT64 for
// a tenant type. The executor checks the limit of the number of the tenant
// types, after IF NOT EXISTS finds no type.
func (b binder) bindCreateType(s *syntax.CreateType) (Statement, error) {
	ns, nsName, err := namespace(s.Name.Schema, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	name := s.Name.Name.Name
	full := nsName + "." + name
	fullID := dberr.Qualified(schemaIdent(s.Name.Schema), dberr.IdentOf(s.Name.Name))
	stmtMsg := dberr.Sprintf("CREATE TYPE")
	if s.Tenant {
		stmtMsg = dberr.Sprintf("CREATE TENANT TYPE")
	}
	if isBuiltInTypeName(name) {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the type name %s is a built-in type name and cannot be used for %s", dberr.IdentOf(s.Name.Name), stmtMsg))
	}
	_, found, err := b.catalog.Reads.Name(ns, name)
	if err != nil {
		return nil, err
	}
	if found {
		if s.IfNotExists {
			return &Nothing{}, nil
		}
		return nil, dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the namespace %s already has an object with the name of the type %s", schemaIdent(s.Name.Schema), fullID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectNominalType),
			dberr.FieldIdent(reasons.MetadataObjectName, fullID))
	}
	if err := types.CheckName("type", name); err != nil {
		return nil, err
	}
	base, err := bindType(s.Base, b.nominalType(b.catalog.Reads))
	if err != nil {
		return nil, err
	}
	if base.Nullable() || base.Kind() == types.Nominal || !base.Kind().Ordered() {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s %s cannot use %s as its base type; the base type must be one of the 11 built-in ordered scalar types", stmtMsg, fullID, syntaxTypeMsg(s.Base)))
	}
	if s.Tenant && !tenant.ColumnKind(base.Kind()) {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("CREATE TENANT TYPE %s cannot use %s as its base type; the base type of a tenant type is STRING, UUID, INT64, or UINT64", fullID, syntaxTypeMsg(s.Base)))
	}
	return &CreateType{
		Namespace: ns,
		Name:      name,
		Full:      full,
		Def:       &catalog.NominalType{Base: base, IsTenant: s.Tenant},
	}, nil
}

// bindDropType binds DROP TYPE [IF EXISTS] <name> [CASCADE]. It reads the
// namespace, the name, and the descriptor through Reads so the transaction
// conflicts with a concurrent table creation or alteration using the type.
// With IF EXISTS, a missing namespace or type binds to Nothing.
func (b binder) bindDropType(s *syntax.DropType) (Statement, error) {
	nt, ns, nsName, err := nominalTypeDesc(s.Name, b.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{}, nil
		}
		return nil, err
	}
	return &DropType{
		Namespace: ns,
		Name:      s.Name.Name.Name,
		Full:      nsName + "." + s.Name.Name.Name,
		ID:        nt.ID,
	}, nil
}

// isBuiltInTypeName reports whether name matches a built-in SQL type name or
// Nullable case-insensitively.
func isBuiltInTypeName(name string) bool {
	_, ok := builtInTypeUpperMsg(name)
	return ok
}

func builtInTypeUpperMsg(name string) (dberr.Msg, bool) {
	if strings.EqualFold(name, "Nullable") {
		return dberr.Sprintf("NULLABLE"), true
	}
	for _, t := range sqltypes.All() {
		if strings.EqualFold(name, t.Name()) {
			return sqlTypeUpperMsg(t), true
		}
	}
	return dberr.Msg{}, false
}

// syntaxTypeMsg formats st as a SQL type name for an error message without
// reading literal precision or scale text from DECIMAL(p, s).
func syntaxTypeMsg(st *syntax.Type) dberr.Msg {
	switch st.Kind {
	case syntax.TypeBool:
		return dberr.Sprintf("BOOL")
	case syntax.TypeInt64:
		return dberr.Sprintf("INT64")
	case syntax.TypeUint64:
		return dberr.Sprintf("UINT64")
	case syntax.TypeDecimal:
		return dberr.Sprintf("DECIMAL")
	case syntax.TypeFloat64:
		return dberr.Sprintf("FLOAT64")
	case syntax.TypeString:
		return dberr.Sprintf("STRING")
	case syntax.TypeBytes:
		return dberr.Sprintf("BYTES")
	case syntax.TypeUUID:
		return dberr.Sprintf("UUID")
	case syntax.TypeTimestamp:
		return dberr.Sprintf("TIMESTAMP")
	case syntax.TypeDate:
		return dberr.Sprintf("DATE")
	case syntax.TypeInterval:
		return dberr.Sprintf("INTERVAL")
	case syntax.TypeJSON:
		return dberr.Sprintf("JSON")
	case syntax.TypeNullable:
		return dberr.Sprintf("Nullable(%s)", syntaxTypeMsg(st.Elem))
	case syntax.TypeArray:
		return dberr.Sprintf("Array(%s)", syntaxTypeMsg(st.Elem))
	case syntax.TypeMap:
		return dberr.Sprintf("Map(%s, %s)", syntaxTypeMsg(st.Key), syntaxTypeMsg(st.Elem))
	case syntax.TypeStruct:
		fields := dberr.Sprintf("%s %s", dberr.IdentOf(st.Fields[0].Name), syntaxTypeMsg(st.Fields[0].Type))
		for _, f := range st.Fields[1:] {
			fields = dberr.Sprintf("%s, %s %s", fields, dberr.IdentOf(f.Name), syntaxTypeMsg(f.Type))
		}
		return dberr.Sprintf("Struct(%s)", fields)
	case syntax.TypeNamed:
		return dberr.Sprintf("%s", dberr.Qualified(schemaIdent(st.Name.Schema), dberr.IdentOf(st.Name.Name)))
	default:
		panic(fmt.Sprintf("bind: unknown syntax.TypeKind %d", st.Kind))
	}
}

func sqlTypeUpperMsg(t sqltypes.Type) dberr.Msg {
	switch t {
	case sqltypes.Bool:
		return dberr.Sprintf("BOOL")
	case sqltypes.Int64:
		return dberr.Sprintf("INT64")
	case sqltypes.Uint64:
		return dberr.Sprintf("UINT64")
	case sqltypes.Decimal:
		return dberr.Sprintf("DECIMAL")
	case sqltypes.Float64:
		return dberr.Sprintf("FLOAT64")
	case sqltypes.String:
		return dberr.Sprintf("STRING")
	case sqltypes.Bytes:
		return dberr.Sprintf("BYTES")
	case sqltypes.Uuid:
		return dberr.Sprintf("UUID")
	case sqltypes.Timestamp:
		return dberr.Sprintf("TIMESTAMP")
	case sqltypes.Date:
		return dberr.Sprintf("DATE")
	case sqltypes.Interval:
		return dberr.Sprintf("INTERVAL")
	case sqltypes.Json:
		return dberr.Sprintf("JSON")
	case sqltypes.Array:
		return dberr.Sprintf("ARRAY")
	case sqltypes.Struct:
		return dberr.Sprintf("STRUCT")
	case sqltypes.Map:
		return dberr.Sprintf("MAP")
	default:
		panic(fmt.Sprintf("bind: unknown sqltypes.Type %s", t.Name()))
	}
}

// nominalTypeDesc looks up the nominal type name in c and returns its
// descriptor, namespace ID, and namespace name. It returns OBJECT_NOT_FOUND
// when the namespace or type does not exist or when the name refers to another
// kind of object.
func nominalTypeDesc(name *syntax.ObjectName, c catalog.Reader) (*catalog.NominalType, catalog.ObjectID, string, error) {
	ns, nsName, err := namespace(name.Schema, c)
	if err != nil {
		return nil, 0, "", err
	}
	full := nsName + "." + name.Name.Name
	target, found, err := c.Name(ns, name.Name.Name)
	if err != nil {
		return nil, 0, "", err
	}
	if !found || target.Kind != catalog.KindType {
		return nil, 0, "", notFound(catalog.ObjectNominalType, full)
	}
	d, found, err := c.Descriptor(target.ID)
	if err != nil {
		return nil, 0, "", err
	}
	if !found {
		return nil, 0, "", fmt.Errorf("the type %d has a name and no descriptor", target.ID)
	}
	nt, ok := d.(*catalog.NominalType)
	if !ok {
		return nil, 0, "", fmt.Errorf("the name of the type %d names a descriptor of a %s", target.ID, d.Object().Kind)
	}
	return nt, ns, nsName, nil
}

// nominalType returns a namedType resolver that looks up nominal types in c
// and records each resolved nominal type in b.usedTypes so the executor calls
// UseType on the transaction.
func (b binder) nominalType(c catalog.Reader) namedType {
	return func(st *syntax.Type) (types.Type, error) {
		nt, _, nsName, err := nominalTypeDesc(st.Name, c)
		if err != nil {
			return types.Type{}, err
		}
		target := types.NominalTarget{
			ID:       uint64(nt.ID),
			Schema:   nsName,
			Name:     st.Name.Name.Name,
			IsTenant: nt.IsTenant,
		}
		b.recordUsedType(nt.ID, nsName, st.Name.Name.Name)
		return types.NominalOf(target, nt.Base), nil
	}
}

// bindColumnType binds st as the type of a table column or Struct field,
// resolving nominal types through Reads so DDL conflicts with concurrent DROP
// TYPE.
func (b binder) bindColumnType(st *syntax.Type) (types.Type, error) {
	return bindType(st, b.nominalType(b.catalog.Reads))
}
