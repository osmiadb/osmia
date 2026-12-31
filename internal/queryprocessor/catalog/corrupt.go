package catalog

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// CorruptObjectError reports a catalog key, name target, or descriptor decode
// failure, or a name entry whose target descriptor is missing or has the wrong
// kind. Raw scan and get callback errors (such as ctx.Err() or storage I/O
// failures) are never wrapped in CorruptObjectError.
//
//exhaustruct:enforce
type CorruptObjectError struct {
	NamespaceID opt.Val[ObjectID]
	ObjectID    opt.Val[ObjectID]
	Kind        opt.Val[ObjectKind]
	Schema      opt.Val[types.ValidName]
	Name        opt.Val[types.ValidName]
	What        dberr.ConstMsg
	Cause       error
}

const corruptMissingDescriptor dberr.ConstMsg = "names no definition"

// Msg returns a safe operator message containing only typed catalog
// identifiers and the failure category, without echoing raw error text.
func (e *CorruptObjectError) Msg() dberr.Msg {
	kindWord := dberr.Sprintf("object")
	if k, ok := e.Kind.Get(); ok {
		kindWord = dberr.Sprintf("%s", dberr.IdentOf(k))
	}
	schema, hasSchema := e.Schema.Get()
	name, hasName := e.Name.Get()
	objID, hasObj := e.ObjectID.Get()
	nsID, hasNS := e.NamespaceID.Get()
	if e.What == corruptMissingDescriptor {
		switch {
		case hasSchema && hasName && hasObj:
			return dberr.Sprintf("the name %s (object %d) names no definition of a %s", dberr.Qualified(dberr.IdentOf(schema), dberr.IdentOf(name)), uint64(objID), kindWord)
		case hasObj:
			return dberr.Sprintf("the name of the %s %d names no definition of a %s", kindWord, uint64(objID), kindWord)
		}
	}
	what := dberr.Const(e.What)
	switch {
	case hasSchema && hasName && hasObj:
		return dberr.Sprintf("%s for %s %s (object %d)", what, kindWord, dberr.Qualified(dberr.IdentOf(schema), dberr.IdentOf(name)), uint64(objID))
	case hasSchema && hasName:
		return dberr.Sprintf("%s for %s %s", what, kindWord, dberr.Qualified(dberr.IdentOf(schema), dberr.IdentOf(name)))
	case hasObj && hasSchema:
		return dberr.Sprintf("%s for %s %d in schema %s", what, kindWord, uint64(objID), dberr.IdentOf(schema))
	case hasObj:
		return dberr.Sprintf("%s for %s %d", what, kindWord, uint64(objID))
	case hasNS && hasName:
		return dberr.Sprintf("%s for %s %s in namespace %d", what, kindWord, dberr.IdentOf(name), uint64(nsID))
	case hasNS:
		return dberr.Sprintf("%s in namespace %d", what, uint64(nsID))
	default:
		return what
	}
}

func (e *CorruptObjectError) Error() string { return e.Msg().String() }

func (e *CorruptObjectError) Unwrap() error { return e.Cause }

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
