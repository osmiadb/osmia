package catalog

import (
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// errStopScan terminates a catalog Scan early once the sought fact is found.
var errStopScan = errors.New("stop catalog scan")

// Scan reads the keys of the state from lower up to upper, in the order of
// the keys, and calls fn with each key and its value. lower is in the range,
// and upper is not. fn does not keep key or value after it returns. Scan
// stops at the first error of fn, and returns it.
//
// Its methods list the objects of the catalog with it.
type Scan func(lower, upper []byte, fn func(key, value []byte) error) error

// Names calls fn with the name and the object of each name in the namespace
// ns, in the order of the name keys, which is the byte order of the names.
// The names of the namespaces are in NoNamespace. Names stops at the first
// error of fn, and returns it.
func (s Scan) Names(ns ObjectID, fn func(name string, target NameTarget) error) error {
	span := keyspace.NameGroupSpan(ns)
	return s(span.Start, span.End, func(key, value []byte) error {
		_, name, err := DecodeNameKey(key)
		if err != nil {
			return err
		}
		target, err := DecodeNameTarget(value)
		if err != nil {
			return err
		}
		return fn(name, target)
	})
}

// Bytes returns the size of the catalog of the state: the sum of the sizes of
// the encoded definitions of its objects, which are the values of the
// descriptor keys.
func (s Scan) Bytes() (int64, error) {
	span := keyspace.DescriptorSpan()
	var n int64
	err := s(span.Start, span.End, func(_, value []byte) error {
		n += int64(len(value))
		return nil
	})
	return n, err
}

// HasSharedTables reports whether the state contains any SHARED table
// descriptor, stopping on the first match.
func (s Scan) HasSharedTables() (bool, error) {
	span := keyspace.DescriptorSpan()
	var found bool
	err := s(span.Start, span.End, func(_, value []byte) error {
		var msg internalv1.Descriptor
		if err := unmarshal(value, &msg); err != nil {
			return err
		}
		if tbl := msg.GetTable(); tbl != nil && tbl.GetIsShared() {
			found = true
			return errStopScan
		}
		return nil
	})
	if errors.Is(err, errStopScan) {
		return true, nil
	}
	return found, err
}

// SharedTables calls fn with the ID of each SHARED table of the state, in
// the order of the IDs. It stops at the first error of fn, and returns it.
func (s Scan) SharedTables(fn func(id ObjectID) error) error {
	span := keyspace.DescriptorSpan()
	return s(span.Start, span.End, func(key, value []byte) error {
		var msg internalv1.Descriptor
		if err := unmarshal(value, &msg); err != nil {
			return err
		}
		if tbl := msg.GetTable(); tbl == nil || !tbl.GetIsShared() {
			return nil
		}
		id, err := keyspace.DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		return fn(ObjectID(id))
	})
}

// TenantTypes returns the number of the tenant types of the state: the
// definitions of nominal types with IsTenant.
func (s Scan) TenantTypes() (int, error) {
	ids, err := s.TenantTypeIDs()
	return len(ids), err
}

// TenantTypeIDs returns the object IDs of the tenant types of the state, in
// the order of the IDs.
func (s Scan) TenantTypeIDs() ([]ObjectID, error) {
	span := keyspace.DescriptorSpan()
	var ids []ObjectID
	err := s(span.Start, span.End, func(key, value []byte) error {
		tenant, err := IsTenantTypeDescriptor(value)
		if err != nil || !tenant {
			return err
		}
		id, err := DecodeDescriptorKey(key)
		ids = append(ids, id)
		return err
	})
	return ids, err
}

// TenantTypeNames returns the name of each tenant type of the state with its
// namespace, such as "public.org_id", by the tenant type ID of the tenant type.
// It reads every definition, and the names of every namespace.
func (s Scan) TenantTypeNames() (map[ids.TenantTypeID]dberr.Ident, error) {
	typeIDs, err := s.TenantTypeIDs()
	if err != nil {
		return nil, err
	}
	typesMap := make(map[ObjectID]bool, len(typeIDs))
	for _, id := range typeIDs {
		typesMap[id] = true
	}
	names := make(map[ids.TenantTypeID]dberr.Ident, len(typesMap))
	if len(typesMap) == 0 {
		return names, nil
	}
	err = s.Names(NoNamespace, func(ns string, target NameTarget) error {
		if target.Kind != KindNamespace {
			return nil
		}
		nsName, err := types.ParseName("schema", ns)
		if err != nil {
			return err
		}
		return s.Names(target.ID, func(name string, t NameTarget) error {
			if t.Kind == KindType && typesMap[t.ID] {
				typeName, err := types.ParseName("type", name)
				if err != nil {
					return err
				}
				names[ids.TenantTypeID(t.ID)] = dberr.Qualified(dberr.IdentOf(nsName), dberr.IdentOf(typeName))
			}
			return nil
		})
	})
	return names, err
}

// IsTenantTypeDescriptor reports whether value, the value of a descriptor
// key, is the definition of a tenant type.
func IsTenantTypeDescriptor(value []byte) (bool, error) {
	var msg internalv1.Descriptor
	if err := unmarshal(value, &msg); err != nil {
		return false, err
	}
	return msg.GetNominalType().GetIsTenant(), nil
}
