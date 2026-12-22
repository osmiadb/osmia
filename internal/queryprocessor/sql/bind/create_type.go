package bind

import (
	"errors"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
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
func (b ddlBinder) bindCreateType(s *syntax.CreateType) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivCreate, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	ns, nsName, err := namespace(s.Name.Schema, b.s.cfg.catalog.Reads)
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
	_, found, err := b.s.cfg.catalog.Reads.Name(ns, name)
	if err != nil {
		return nil, err
	}
	if found {
		if s.IfNotExists {
			return &Nothing{Kind: statements.CreateType, Class: DiskFullRejectClient}, nil
		}
		return nil, dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the namespace %s already has an object with the name of the type %s", schemaIdent(s.Name.Schema), fullID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectNominalType),
			dberr.FieldIdent(reasons.MetadataObjectName, fullID))
	}
	if err := types.CheckName("type", name); err != nil {
		return nil, err
	}
	base, err := typerule.BindType(s.Base, b.s.out.nominalType(b.s.cfg.catalog.Reads))
	if err != nil {
		return nil, err
	}
	if base.Nullable() || base.Kind() == types.Nominal || !base.Kind().Ordered() {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s %s cannot use %s as its base type; the base type must be one of the 11 built-in ordered scalar types", stmtMsg, fullID, dberr.IdentOf(base)))
	}
	if s.Tenant && !tenant.ColumnKind(base.Kind()) {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("CREATE TENANT TYPE %s cannot use %s as its base type; the base type of a tenant type is STRING, UUID, INT64, or UINT64", fullID, dberr.IdentOf(base)))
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
func (b ddlBinder) bindDropType(s *syntax.DropType) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivDrop, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	nt, ns, nsName, err := nominalTypeDesc(s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{Kind: statements.DropType, Class: DiskFullAdmitCatalogDrop}, nil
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

var sqlTypeUpper = sqltypes.NewTable(sqltypes.Cases[dberr.Msg]{
	Bool:      dberr.Sprintf("BOOL"),
	Int64:     dberr.Sprintf("INT64"),
	Uint64:    dberr.Sprintf("UINT64"),
	Decimal:   dberr.Sprintf("DECIMAL"),
	Float64:   dberr.Sprintf("FLOAT64"),
	String:    dberr.Sprintf("STRING"),
	Bytes:     dberr.Sprintf("BYTES"),
	Uuid:      dberr.Sprintf("UUID"),
	Timestamp: dberr.Sprintf("TIMESTAMP"),
	Date:      dberr.Sprintf("DATE"),
	Interval:  dberr.Sprintf("INTERVAL"),
	Json:      dberr.Sprintf("JSON"),
	Array:     dberr.Sprintf("ARRAY"),
	Struct:    dberr.Sprintf("STRUCT"),
	Map:       dberr.Sprintf("MAP"),
})

func builtInTypeUpperMsg(name string) (dberr.Msg, bool) {
	if strings.EqualFold(name, "Nullable") {
		return dberr.Sprintf("NULLABLE"), true
	}
	for _, t := range sqltypes.All() {
		if strings.EqualFold(name, t.Name()) {
			return sqlTypeUpper.Get(t), true
		}
	}
	return dberr.Msg{}, false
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
	target, found, err := c.Name(ns, name.Name.Name)
	if err != nil {
		return nil, 0, "", err
	}
	if !found || target.Kind != catalog.KindType {
		return nil, 0, "", catalog.NotFound(catalog.ObjectNominalType, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name)))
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

// nominalType returns a typerule.NamedType resolver that looks up nominal
// types in c and records each resolved nominal type in o.usedTypes so the
// executor calls UseType on the transaction.
func (o *stmtOutput) nominalType(c catalog.Reader) typerule.NamedType {
	return func(st *syntax.Type) (types.Type, error) {
		nt, _, nsName, err := nominalTypeDesc(st.Name, c)
		if err != nil {
			return types.Type{}, err
		}
		target := types.NominalTarget{
			ID:       nt.ID,
			Schema:   nsName,
			Name:     st.Name.Name.Name,
			IsTenant: nt.IsTenant,
		}
		o.recordUsedType(nt.ID, nsName, st.Name.Name.Name)
		return types.NominalOf(target, nt.Base), nil
	}
}

// bindColumnType binds st as the type of a table column or Struct field,
// resolving nominal types through Reads so DDL conflicts with concurrent DROP
// TYPE.
func (b ddlBinder) bindColumnType(st *syntax.Type) (types.Type, error) {
	return typerule.BindType(st, b.s.out.nominalType(b.s.cfg.catalog.Reads))
}
