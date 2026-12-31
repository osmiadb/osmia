package catalog

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
			NamespaceID: opt.Some(ns),
			ObjectID:    opt.None[ObjectID](),
			Kind:        opt.None[ObjectKind](),
			Schema:      opt.None[types.ValidName](),
			Name:        parseValidCatalogName(ns, name),
			What:        "decode name target",
			Cause:       err,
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
			NamespaceID: opt.None[ObjectID](),
			ObjectID:    opt.Some(id),
			Kind:        opt.None[ObjectKind](),
			Schema:      opt.None[types.ValidName](),
			Name:        opt.None[types.ValidName](),
			What:        "decode descriptor",
			Cause:       err,
		}
	}
	return d, true, nil
}

// ScanSchedules reads every Schedule descriptor reachable through scan and
// passes its object ID and decoded definition to fn. It returns the first
// decode error or non-nil error returned by fn.
func ScanSchedules(scan Scan, fn func(ids.ObjectID, *Schedule) error) error {
	return scan(keys.Descriptor.Tag(), keys.Descriptor.End(), func(key, value []byte) error {
		id, err := DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		kind, err := PeekDescriptorKind(value)
		if err != nil {
			return fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		if kind != KindSchedule {
			return nil
		}
		d, err := DecodeDescriptor(id, value)
		if err != nil {
			return err
		}
		s, ok := d.(*Schedule)
		if !ok {
			return fmt.Errorf("the descriptor of the object %d is not of a schedule", id)
		}
		return fn(id, s)
	})
}
