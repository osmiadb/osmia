package catalog

import (
	"github.com/osmiadb/osmia/internal/opt"
)

// Reader gives the names and the definitions of the objects of the catalog.
// A definition that it returns can be shared, so the caller does not change
// it.
type Reader interface {
	// Name returns the kind and the ID of the object that has the name name
	// in the namespace ns. found is false when no object has the name.
	Name(ns ObjectID, name string) (target NameTarget, found bool, err error)
	// Descriptor returns the definition of the object id. found is false
	// when the object has no definition.
	Descriptor(id ObjectID) (d Descriptor, found bool, err error)
}

// Get reads the value at a key of the state. found is false when the state
// has no value at the key.
//
// Its methods read an object of the catalog with it, and decode the object
// at each call.
type Get func(key []byte) (value []byte, found bool, err error)

// Name returns the kind and the ID of the object that has the name name in
// the namespace ns: it reads the name key with g, and decodes its value.
// found is false when no object has the name.
func (g Get) Name(ns ObjectID, name string) (target NameTarget, found bool, err error) {
	value, found, err := g(NameKey(ns, name))
	if err != nil || !found {
		return NameTarget{}, false, err
	}
	target, err = DecodeNameTarget(value)
	if err != nil {
		return NameTarget{}, false, &CorruptObjectError{
			Failure: CorruptNameTarget{
				NamespaceID: ns,
				Name:        parseValidCatalogName(ns, name),
			},
			Cause: err,
		}
	}
	return target, true, nil
}

// Descriptor returns the definition of the object id: it reads the
// descriptor key with g, and decodes its value. found is false when the
// object has no definition.
func (g Get) Descriptor(id ObjectID) (d Descriptor, found bool, err error) {
	value, found, err := g(DescriptorKey(id))
	if err != nil || !found {
		return nil, false, err
	}
	d, err = DecodeDescriptor(id, value)
	if err != nil {
		return nil, false, &CorruptObjectError{
			Failure: CorruptDescriptor{
				ObjectID: id,
				Context:  opt.None[CorruptObjectContext](),
			},
			Cause: err,
		}
	}
	return d, true, nil
}
