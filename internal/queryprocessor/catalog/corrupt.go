package catalog

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// CorruptFailure is the sealed set of structural catalog corruption details
// carried by CorruptObjectError.
//
//sumtype:decl
type CorruptFailure interface {
	corruptFailure()
	msg() dberr.Msg
}

// CorruptNameKey reports a name key decode failure in NamespaceID.
//
//exhaustruct:enforce
type CorruptNameKey struct {
	NamespaceID ObjectID
}

func (f CorruptNameKey) corruptFailure() {}

func (f CorruptNameKey) msg() dberr.Msg {
	return dberr.Sprintf("decode name key in namespace %d", uint64(f.NamespaceID))
}

// CorruptNameTarget reports a name target decode failure in NamespaceID.
//
//exhaustruct:enforce
type CorruptNameTarget struct {
	NamespaceID ObjectID
	Name        opt.Val[types.ValidName]
}

func (f CorruptNameTarget) corruptFailure() {}

func (f CorruptNameTarget) msg() dberr.Msg {
	if name, ok := f.Name.Get(); ok {
		return dberr.Sprintf("decode name target for object %s in namespace %d", dberr.IdentOf(name), uint64(f.NamespaceID))
	}
	return dberr.Sprintf("decode name target in namespace %d", uint64(f.NamespaceID))
}

// CorruptObjectContext identifies the catalog entry referencing a corrupt
// descriptor discovered via ListObjects.
//
//exhaustruct:enforce
type CorruptObjectContext struct {
	Kind   ObjectKind
	Schema types.ValidName
	Name   opt.Val[types.ValidName]
}

// CorruptDescriptor reports a descriptor decode failure for ObjectID.
//
//exhaustruct:enforce
type CorruptDescriptor struct {
	ObjectID ObjectID
	Context  opt.Val[CorruptObjectContext]
}

func (f CorruptDescriptor) corruptFailure() {}

func (f CorruptDescriptor) msg() dberr.Msg {
	if ctx, ok := f.Context.Get(); ok {
		if name, hasName := ctx.Name.Get(); hasName {
			return dberr.Sprintf("decode descriptor for %s %s (object %d)", dberr.IdentOf(ctx.Kind), dberr.Qualified(dberr.IdentOf(ctx.Schema), dberr.IdentOf(name)), uint64(f.ObjectID))
		}
		return dberr.Sprintf("decode descriptor for %s %d in schema %s", dberr.IdentOf(ctx.Kind), uint64(f.ObjectID), dberr.IdentOf(ctx.Schema))
	}
	return dberr.Sprintf("decode descriptor for object %d", uint64(f.ObjectID))
}

// CorruptMissingDefinition reports a name entry whose target descriptor is
// missing or has the wrong kind.
//
//exhaustruct:enforce
type CorruptMissingDefinition struct {
	ObjectID ObjectID
	Kind     ObjectKind
	Schema   types.ValidName
	Name     opt.Val[types.ValidName]
}

func (f CorruptMissingDefinition) corruptFailure() {}

func (f CorruptMissingDefinition) msg() dberr.Msg {
	kind := dberr.IdentOf(f.Kind)
	if name, ok := f.Name.Get(); ok {
		return dberr.Sprintf("the name %s (object %d) names no definition of a %s", dberr.Qualified(dberr.IdentOf(f.Schema), dberr.IdentOf(name)), uint64(f.ObjectID), kind)
	}
	return dberr.Sprintf("the name of the %s %d in schema %s names no definition of a %s", kind, uint64(f.ObjectID), dberr.IdentOf(f.Schema), kind)
}

// CorruptInvalidSchemaName reports a schema name key whose name failed
// validation.
//
//exhaustruct:enforce
type CorruptInvalidSchemaName struct {
	NamespaceID ObjectID
}

func (f CorruptInvalidSchemaName) corruptFailure() {}

func (f CorruptInvalidSchemaName) msg() dberr.Msg {
	return dberr.Sprintf("invalid schema name in namespace %d", uint64(f.NamespaceID))
}

// CorruptInvalidObjectName reports an object name key whose name failed
// validation.
//
//exhaustruct:enforce
type CorruptInvalidObjectName struct {
	NamespaceID ObjectID
	ObjectID    ObjectID
	Kind        ObjectKind
	Schema      types.ValidName
}

func (f CorruptInvalidObjectName) corruptFailure() {}

func (f CorruptInvalidObjectName) msg() dberr.Msg {
	return dberr.Sprintf("invalid %s name for %s %d in schema %s", dberr.IdentOf(f.Kind), dberr.IdentOf(f.Kind), uint64(f.ObjectID), dberr.IdentOf(f.Schema))
}

// CorruptObjectError reports a catalog key, name target, or descriptor decode
// failure, or a name entry whose target descriptor is missing or has the wrong
// kind. Raw scan and get callback errors (such as ctx.Err() or storage I/O
// failures) are never wrapped in CorruptObjectError.
//
//exhaustruct:enforce
type CorruptObjectError struct {
	Failure CorruptFailure
	Cause   error
}

// Msg returns a safe operator message containing only typed catalog
// identifiers and the failure category, without echoing raw error text.
func (e *CorruptObjectError) Msg() dberr.Msg {
	return e.Failure.msg()
}

func (e *CorruptObjectError) Error() string { return e.Msg().String() }

func (e *CorruptObjectError) Unwrap() error { return e.Cause }

// DecodedNameKey holds a decoded 0x09 catalog name key together with its
// validated schema or object name when it passes name validation.
type DecodedNameKey struct {
	NamespaceID ObjectID
	RawName     string
	Valid       opt.Val[types.ValidName]
}

// DecodeValidatedNameKey decodes a 0x09 catalog name key and validates its
// name as a schema name (for NoNamespace) or object name without exposing raw
// name bytes in an error.
func DecodeValidatedNameKey(key []byte) (DecodedNameKey, error) {
	ns, name, err := DecodeNameKey(key)
	if err != nil {
		return DecodedNameKey{}, err
	}
	return DecodedNameKey{
		NamespaceID: ns,
		RawName:     name,
		Valid:       parseValidCatalogName(ns, name),
	}, nil
}

func parseValidCatalogName(ns ObjectID, name string) opt.Val[types.ValidName] {
	kind := dberr.ConstMsg("object")
	if ns == NoNamespace {
		kind = "schema"
	}
	vn, err := types.ParseName(kind, name)
	if err != nil {
		return opt.None[types.ValidName]()
	}
	return opt.Some(vn)
}
