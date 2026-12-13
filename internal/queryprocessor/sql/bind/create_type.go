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
func (b *binder) bindCreateType(s *syntax.CreateType) (Statement, error) {
	statement := "CREATE TYPE"
	if s.Tenant {
		statement = "CREATE TENANT TYPE"
	}
	ns, nsName, err := namespace(s.Name.Schema, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	name := s.Name.Name.Name
	full := nsName + "." + name
	if isBuiltInTypeName(name) {
		//msgcheck:allow the name of a type is allowed in an error
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the type name %s is a built-in type name and cannot be used for %s", name, statement))
	}
	_, found, err := b.catalog.Reads.Name(ns, name)
	if err != nil {
		return nil, err
	}
	if found {
		if s.IfNotExists {
			return &Nothing{}, nil
		}
		//msgcheck:allow the message and the metadata hold the type and the name of an object, which the rule allows
		return nil, dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the namespace %s already has an object with the name of the type %s", nsName, full),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectNominalType),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full))
	}
	if err := types.CheckName("type", name); err != nil {
		return nil, err
	}
	base, err := bindType(s.Base, b.nominalType(b.catalog.Reads))
	if err != nil {
		return nil, err
	}
	if base.Nullable() || base.Kind() == types.Nominal || !base.Kind().Ordered() {
		//msgcheck:allow the message holds the name of a type and a type name, which the rule allows
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s %s cannot use %s as its base type; the base type must be one of the 11 built-in ordered scalar types", statement, full, base))
	}
	if s.Tenant && !tenant.ColumnKind(base.Kind()) {
		//msgcheck:allow the message holds the name of a type and a type name, which the rule allows
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("CREATE TENANT TYPE %s cannot use %s as its base type; the base type of a tenant type is STRING, UUID, INT64, or UINT64", full, base))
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
func (b *binder) bindDropType(s *syntax.DropType) (Statement, error) {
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
	if strings.EqualFold(name, "Nullable") {
		return true
	}
	for _, t := range sqltypes.All() {
		if strings.EqualFold(name, t.Name()) {
			return true
		}
	}
	return false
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
func (b *binder) nominalType(c catalog.Reader) namedType {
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
func (b *binder) bindColumnType(st *syntax.Type) (types.Type, error) {
	return bindType(st, b.nominalType(b.catalog.Reads))
}
