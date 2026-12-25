package bind

import (
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// CreateSchema is a CREATE SCHEMA of a namespace whose name no namespace
// has.
type CreateSchema struct {
	// Name is the name of the namespace.
	Name string
}

// DropSchema is a DROP SCHEMA of a namespace that exists and that is not
// built in.
type DropSchema struct {
	// ID is the object ID of the namespace, and Name its name.
	ID   catalog.ObjectID
	Name string
	// Cascade is true when the statement drops the objects in the
	// namespace with it.
	Cascade bool
}

func (*CreateSchema) bound() {}
func (*DropSchema) bound()   {}

func (s *CreateSchema) accept(v statementVisitors) { v.schema.createSchema(s) }
func (s *DropSchema) accept(v statementVisitors)   { v.schema.dropSchema(s) }

func (*CreateSchema) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}
func (*DropSchema) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))   {}

// bindCreateSchema binds CREATE SCHEMA [IF NOT EXISTS] <namespace>. It reads
// the name through Reads, so the transaction reads that the name is not
// used. The namespace system has no name key and still exists, so its name
// is taken as a name that a namespace has. With IF NOT EXISTS, a name that a
// namespace has binds to Nothing.
func (b ddlBinder) bindCreateSchema(s *syntax.CreateSchema) (Statement, error) {
	if err := b.s.out.recordInstancePriv(authz.PrivCreateSchema); err != nil {
		return nil, err
	}
	name := s.Name.Name
	found := name == catalog.SystemName
	if !found {
		var err error
		if _, found, err = b.s.cfg.catalog.Reads.Name(catalog.NoNamespace, name); err != nil {
			return nil, err
		}
	}
	if found {
		if s.IfNotExists {
			return &Nothing{Kind: statements.CreateSchema}, nil
		}
		nameID := dberr.IdentOf(s.Name)
		return nil, dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the namespace %s already exists", nameID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchema),
			dberr.FieldIdent(reasons.MetadataObjectName, nameID))
	}
	if err := types.CheckName("schema", name); err != nil {
		return nil, err
	}
	return &CreateSchema{Name: name}, nil
}

// bindDropSchema binds DROP SCHEMA [IF EXISTS] <namespace> [CASCADE]. The
// namespaces public and system are built in, and fail with
// INVALID_REQUEST, also with IF EXISTS. It reads the name through Reads, so
// the transaction reads the namespace that it drops. With IF EXISTS, a
// namespace that does not exist binds to Nothing.
func (b ddlBinder) bindDropSchema(s *syntax.DropSchema) (Statement, error) {
	name := s.Name.Name
	if err := b.s.out.recordSchemaPriv(authz.PrivDrop, name); err != nil {
		return nil, err
	}
	if catalog.BuiltIn(name) {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the namespace %s is built in, and cannot be dropped", dberr.IdentOf(s.Name)))
	}
	ns, _, err := namespace(s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{Kind: statements.DropSchema}, nil
		}
		return nil, err
	}
	if s.Cascade {
		if err := b.recordSchemaCascadeConsumerDrops(ns); err != nil {
			return nil, err
		}
	}
	return &DropSchema{ID: ns, Name: name, Cascade: s.Cascade}, nil
}
