package bind

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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

// bindCreateSchema binds CREATE SCHEMA [IF NOT EXISTS] <namespace>. It reads
// the name through Reads, so the transaction reads that the name is not
// used. The namespace system has no name key and still exists, so its name
// is taken as a name that a namespace has. With IF NOT EXISTS, a name that a
// namespace has binds to Nothing.
func (b *binder) bindCreateSchema(s *syntax.CreateSchema) (Statement, error) {
	name := s.Name.Name
	found := name == catalog.SystemName
	if !found {
		var err error
		if _, found, err = b.catalog.Reads.Name(catalog.NoNamespace, name); err != nil {
			return nil, err
		}
	}
	if found {
		if s.IfNotExists {
			return &Nothing{}, nil
		}
		//msgcheck:allow the message and the metadata hold the type and the name of an object, which the rule allows
		return nil, dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the namespace %s already exists", name),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchema),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, name))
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
func (b *binder) bindDropSchema(s *syntax.DropSchema) (Statement, error) {
	name := s.Name.Name
	if catalog.BuiltIn(name) {
		//msgcheck:allow the name of a namespace is allowed in an error
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the namespace %s is built in, and cannot be dropped", name))
	}
	ns, _, err := namespace(s.Name, b.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{}, nil
		}
		return nil, err
	}
	return &DropSchema{ID: ns, Name: name, Cascade: s.Cascade}, nil
}
