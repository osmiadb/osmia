package catalog

import (
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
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
			return &CorruptObjectError{
				NamespaceID: opt.Some(ns),
				ObjectID:    opt.None[ObjectID](),
				Kind:        opt.None[ObjectKind](),
				Schema:      opt.None[types.ValidName](),
				Name:        opt.None[types.ValidName](),
				What:        "decode name key",
				Cause:       err,
			}
		}
		target, err := DecodeNameTarget(value)
		if err != nil {
			return &CorruptObjectError{
				NamespaceID: opt.Some(ns),
				ObjectID:    opt.None[ObjectID](),
				Kind:        opt.None[ObjectKind](),
				Schema:      opt.None[types.ValidName](),
				Name:        parseValidCatalogName(ns, name),
				What:        "decode name target",
				Cause:       err,
			}
		}
		return fn(name, target)
	})
}

// Bytes returns the size of the catalog of the state: the sum of the sizes of
// the encoded object descriptors (0x08) and auth catalog records (0x0d..0x11).
func (s Scan) Bytes() (int64, error) {
	var n int64
	for _, span := range SizeSpans() {
		err := s(span.Start, span.End, func(_, value []byte) error {
			n += int64(len(value))
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	return n, nil
}

// HasSharedTables reports whether the state contains any SHARED table
// descriptor, stopping on the first match.
func (s Scan) HasSharedTables() (bool, error) {
	span := keyspace.DescriptorSpan()
	var found bool
	err := s(span.Start, span.End, func(_, value []byte) error {
		shared, err := IsSharedTableDescriptor(value)
		if err != nil {
			return err
		}
		if shared {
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
		shared, err := IsSharedTableDescriptor(value)
		if err != nil || !shared {
			return err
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

// QualifiedName parses schema as a schema name and name as a name of kind
// (such as "object" or "type") and returns their qualified identifier.
func QualifiedName(schema string, kind dberr.ConstMsg, name string) (dberr.Ident, error) {
	nsID, err := types.ParseName("schema", schema)
	if err != nil {
		return dberr.Ident{}, err
	}
	objID, err := types.ParseName(kind, name)
	if err != nil {
		return dberr.Ident{}, err
	}
	return dberr.Qualified(dberr.IdentOf(nsID), dberr.IdentOf(objID)), nil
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

// SchemaNameByID returns the current name of namespace id, or false when it
// does not exist.
func (s Scan) SchemaNameByID(id ObjectID) (types.ValidName, bool, error) {
	if id == 0 {
		return types.ValidName{}, false, nil
	}
	var out types.ValidName
	var found bool
	err := s.Names(NoNamespace, func(ns string, target NameTarget) error {
		if target.Kind == KindNamespace && target.ID == id {
			vn, err := types.ParseName("schema", ns)
			if err != nil {
				return err
			}
			out, found = vn, true
			return errStopScan
		}
		return nil
	})
	if errors.Is(err, errStopScan) {
		return out, true, nil
	}
	return out, found, err
}

// objectNameInSchema resolves the current name of objID (requiring wantKind)
// within schemaID without re-scanning schema names.
func (s Scan) objectNameInSchema(schemaID, objID ObjectID, wantKind ObjectKind) (objName types.ValidName, objFound bool, err error) {
	if objID == 0 {
		return types.ValidName{}, false, nil
	}
	err = s.Names(schemaID, func(name string, target NameTarget) error {
		if target.Kind == wantKind && target.ID == objID {
			on, perr := types.ParseName("object", name)
			if perr != nil {
				return perr
			}
			objName, objFound = on, true
			return errStopScan
		}
		return nil
	})
	if errors.Is(err, errStopScan) {
		return objName, true, nil
	}
	return objName, objFound, err
}

// ObjectNamesByID resolves the current names of schemaID and objID (requiring
// wantKind) by scanning NoNamespace and schemaID.
func (s Scan) ObjectNamesByID(schemaID, objID ObjectID, wantKind ObjectKind) (schemaName, objName types.ValidName, schemaFound, objFound bool, err error) {
	schemaName, schemaFound, err = s.SchemaNameByID(schemaID)
	if err != nil || !schemaFound || objID == 0 {
		return schemaName, types.ValidName{}, schemaFound, false, err
	}
	objName, objFound, err = s.objectNameInSchema(schemaID, objID, wantKind)
	return schemaName, objName, true, objFound, err
}

// locateObjectByID scans namespaces and their entries for (wantKind, wantID),
// stopping at the first match.
func (s Scan) locateObjectByID(wantKind ObjectKind, wantID ObjectID) (nsID ObjectID, schemaRaw, objRaw string, found bool, err error) {
	if wantID == 0 {
		return 0, "", "", false, nil
	}
	type nsEntry struct {
		id   ObjectID
		name string
	}
	var namespaces []nsEntry
	if err := s.Names(NoNamespace, func(name string, target NameTarget) error {
		if target.Kind == KindNamespace {
			namespaces = append(namespaces, nsEntry{id: target.ID, name: name})
		}
		return nil
	}); err != nil {
		return 0, "", "", false, err
	}
	for _, ns := range namespaces {
		var matched string
		err := s.Names(ns.id, func(name string, target NameTarget) error {
			if target.Kind == wantKind && target.ID == wantID {
				matched = name
				return errStopScan
			}
			return nil
		})
		if errors.Is(err, errStopScan) {
			return ns.id, ns.name, matched, true, nil
		}
		if err != nil {
			return 0, "", "", false, err
		}
	}
	return 0, "", "", false, nil
}

// ObjectLocationByID resolves the current namespace ID and validated schema and
// object names for (wantKind, wantID) by scanning namespaces and their names.
func (s Scan) ObjectLocationByID(wantKind ObjectKind, wantID ObjectID) (nsID ObjectID, schemaName, objName types.ValidName, found bool, err error) {
	nsID, schemaRaw, objRaw, found, err := s.locateObjectByID(wantKind, wantID)
	if err != nil || !found {
		return 0, types.ValidName{}, types.ValidName{}, false, err
	}
	schemaName, err = types.ParseName("schema", schemaRaw)
	if err != nil {
		return 0, types.ValidName{}, types.ValidName{}, false, err
	}
	objName, err = types.ParseName("object", objRaw)
	if err != nil {
		return 0, types.ValidName{}, types.ValidName{}, false, err
	}
	return nsID, schemaName, objName, true, nil
}

// ObjectValidNamesByID returns the validated schema and object names of the
// object with wantKind and wantID by scanning namespaces and their names. It
// stops at the first match.
func (s Scan) ObjectValidNamesByID(wantKind ObjectKind, wantID ObjectID) (schemaName, objName types.ValidName, found bool, err error) {
	_, schemaName, objName, found, err = s.ObjectLocationByID(wantKind, wantID)
	return schemaName, objName, found, err
}

// ObjectFullNameByID returns the "<schema>.<object>" name of the object with
// wantKind and wantID by scanning namespaces and their names. It stops at the
// first match.
func (s Scan) ObjectFullNameByID(wantKind ObjectKind, wantID ObjectID) (string, bool, error) {
	sn, on, found, err := s.ObjectValidNamesByID(wantKind, wantID)
	if err != nil || !found {
		return "", false, err
	}
	return sn.String() + "." + on.String(), true, nil
}

type nameCacheKey struct {
	schemaID ObjectID
	objID    ObjectID
	kind     ObjectKind
}

// NameCache memoizes ID-to-name lookups against a single catalog Scan.
type NameCache struct {
	scan    Scan
	schemas map[ObjectID]opt.Val[types.ValidName]
	objs    map[nameCacheKey]opt.Val[types.ValidName]
}

// NewNameCache constructs a NameCache backed by scan.
func NewNameCache(scan Scan) *NameCache {
	return &NameCache{
		scan:    scan,
		schemas: map[ObjectID]opt.Val[types.ValidName]{},
		objs:    map[nameCacheKey]opt.Val[types.ValidName]{},
	}
}

// Schema returns the cached or freshly scanned name of schema id.
func (c *NameCache) Schema(id ObjectID) (types.ValidName, bool, error) {
	if cached, ok := c.schemas[id]; ok {
		v, has := cached.Get()
		return v, has, nil
	}
	vn, found, err := c.scan.SchemaNameByID(id)
	if err != nil {
		return types.ValidName{}, false, err
	}
	if found {
		c.schemas[id] = opt.Some(vn)
	} else {
		c.schemas[id] = opt.None[types.ValidName]()
	}
	return vn, found, nil
}

// Object returns the cached or freshly scanned schema and object names for
// (schemaID, objID) matching wantKind.
func (c *NameCache) Object(schemaID, objID ObjectID, wantKind ObjectKind) (schemaName, objName types.ValidName, schemaFound, objFound bool, err error) {
	schemaName, schemaFound, err = c.Schema(schemaID)
	if err != nil || !schemaFound {
		return schemaName, types.ValidName{}, schemaFound, false, err
	}
	key := nameCacheKey{schemaID: schemaID, objID: objID, kind: wantKind}
	if cached, ok := c.objs[key]; ok {
		v, has := cached.Get()
		return schemaName, v, true, has, nil
	}
	on, found, err := c.scan.objectNameInSchema(schemaID, objID, wantKind)
	if err != nil {
		return schemaName, types.ValidName{}, true, false, err
	}
	if found {
		c.objs[key] = opt.Some(on)
	} else {
		c.objs[key] = opt.None[types.ValidName]()
	}
	return schemaName, on, true, found, nil
}
