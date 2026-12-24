// Package catalog holds the catalog of the Query Processor: the encoding of
// the names and the definitions of the objects as keys and values of the
// KV Store, the encoding of the rows of the tables, and the decoded catalog
// of each catalog version.
//
// The catalog is the definitions of the objects, their names, and the
// counter of the object IDs. The definition of an object is the value of a
// descriptor key, at the ID of the object. A name is a name key, at the ID of
// its namespace and the name, and its value is the kind and the ID of the
// object. The counter is the value of the one id_counter key. No key of the
// catalog has a tenant ID.
//
// A row of a table is a table_row key, at the ID of the table and the values
// of the primary key. Its value holds the other columns, each under the ID of
// its column. The keys of the rows, of the index entries, of the unique
// entries, and of the counters of a table begin with the ID of the table, so
// each of these kinds holds the keys of one table in one range.
//
// The package internal/format/keyspace builds and reads the keys. Its code is
// generated from the definition file of the kinds of keys.
//
// # The parts that definitions share
//
// A Descriptor is one of a closed set of types, and MatchDescriptor takes a
// case for each. A table and the events of a Stream or a Queue embed one
// ColumnSchema: their columns, CHECK constraints, LINKs, and TENANT KEY. A
// Consumer, a Queue, and a Schedule embed one DeliveryPolicy, and only a
// Consumer and a Queue embed TenantDeliveryLimits, so a Schedule has no
// limit for one tenant. A setting that a definition does not have holds no
// value; its message holds the zero value, and a message that holds a value
// of a setting that it marks as missing does not decode. A CommitStamp at
// the commit is only in a definition that a transaction writes: the commit
// writes the definition with its commit time, and no committed definition
// has one.
//
// # What a statement resolves
//
// The package also holds what the compiler of a statement resolves from the
// catalog, which reads no key: a table, a Stream, or a DLQ as one statement
// reads it (TableRef, StreamRef, DeadLetters), the links that the checks of a
// write read (Links), the keys of a table that a read uses (Key), the names
// of the reads that EXPLAIN shows and that a conflict gives (ReadName,
// ReadSource), the spans of the keys of a table (TableSpans, DroppedSpans),
// the columns of the events of a Stream and of a DLQ, and how a statement
// reads each system view (SystemViewSpecOf).
//
// # What a change of the catalog takes away
//
// A Data Shard holds a copy of the catalog of Meta, and the keys of the
// objects that the catalog defines. A change of the catalog that takes an
// object or a part of it away also deletes those keys on each Data Shard.
// DropMutations, DroppedSpans, and Diff give the mutations that do so from
// the definitions alone, so that the entries of the changes and a Data
// Shard that catches up by the difference of two catalogs delete the same
// keys. DroppedSpans keeps the row ID counter of a SHARED table until DROP
// TABLE so row IDs are never reused if an index is added again.
// ScheduleLiquidations gives the counts of the scheduled times of the
// rules of Schedules that a change ends, in the same way for both. The
// package gives these as values, and the caller builds the commit request.
//
// # Online DDL staging
//
// Table members (columns, indexes, unique constraints, CHECK constraints,
// links, and incoming table links) carry a SchemaStage whose zero value is
// StagePublic. Active staged operations live on Table.PendingDDL as the
// closed PendingDDL union (8 variants matching internal.v1.PendingDdl) with
// PendingDDLHeader carrying JobID, Stage, StopSeq, and Paused. Free pure
// functions BeginOnlineDDL, PromoteToWriteOnly, SetPendingDDLPaused,
// FinalizeOnlineDDL, AbortOnlineDDL, and WriteColumnType clone the input
// descriptors and validate every invariant without lowering MaxColumnID,
// MaxIndexID, MaxConstraintID, or MaxLinkID. Lookup helpers IndexOf,
// UniqueOn, UniqueByID, and KeyName expose only StagePublic elements, while
// HasConstraint and definition limits inspect all elements.
//
// # Catalog versions
//
// A snapshot gives its catalog version with its data and its LSN: the LSN of
// the last entry that wrote or deleted a key of a kind of the catalog.
// Decoding is a pure function of the state, so the catalog of one catalog
// version decodes the same from every snapshot of that version. The package
// keeps the decoded objects under the catalog version, and invalidates
// nothing: a change of the catalog makes a new version.
//
// A Version decodes an object when a statement first uses it, from the
// snapshot of that statement, and gives the decoded object to each later
// statement of a snapshot of that version. It keeps only the objects that
// exist: a name that no object has is read again at each use.
//
// Versions keeps the newest catalog version that a snapshot took, and each
// version that a live snapshot holds. A transaction or a query holds the
// version of its snapshot from its start to its end, so Versions keeps at
// most one version more than the live snapshots. A version that is older
// than the newest one and that no snapshot holds is dropped: a later
// snapshot reads the state at a later LSN, so it has the newest version or
// a later one.
//
// A transaction that wrote a key of the catalog does not read this form. It
// reads the catalog from its own writes over its snapshot.
//
// # Names for errors and logs
//
// ObjectKind implements dberr.Named; IdentName returns only constant lowercase
// object kind words, and ObjectTypeField maps only the Object constants to
// MetadataObjectType fields without fallback strings or panics. Check, Column,
// Link, PrimaryKey, and Unique implement dberr.Named. Their Name fields hold
// only catalog object member names checked at definition time or decoded from
// committed catalog descriptors. Tools in tools/msgcheck forbid constructing
// these types or writing their Name fields outside package catalog.
package catalog

import (
	"sync"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// Versions keeps the decoded catalog of each catalog version that a live
// snapshot holds, and of the newest version that a snapshot took. Its
// methods are safe for concurrent use.
type Versions struct {
	mu sync.Mutex
	// kept holds the kept versions by their catalog versions.
	kept map[logentry.LSN]*Version
	// newest is the version with the highest catalog version that a
	// snapshot took, or nil before the first one. It stays kept when no
	// snapshot holds it, for the next snapshots.
	newest *Version
}

// NewVersions returns a Versions that keeps no version.
func NewVersions() *Versions {
	return &Versions{kept: map[logentry.LSN]*Version{}}
}

// Take returns the decoded catalog of the catalog version version, for a
// snapshot whose state has that catalog version. The snapshot holds it
// until it passes it to Release.
func (vs *Versions) Take(version logentry.LSN) *Version {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	v, ok := vs.kept[version]
	if !ok {
		v = &Version{version: version, names: map[name]NameTarget{}, descriptors: map[ObjectID]Descriptor{}}
		vs.kept[version] = v
	}
	v.holds++
	if old := vs.newest; old == nil || version > old.version {
		vs.newest = v
		if old != nil && old.holds == 0 {
			delete(vs.kept, old.version)
		}
	}
	return v
}

// Release ends the hold of v that Take gave. A version older than the
// newest one that no snapshot holds any more is dropped.
func (vs *Versions) Release(v *Version) {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	v.holds--
	if v.holds == 0 && v != vs.newest {
		delete(vs.kept, v.version)
	}
}

// Len returns the number of the versions that vs keeps.
func (vs *Versions) Len() int {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	return len(vs.kept)
}

// lazyCache computes and caches a value of type T once per Version. A failed
// load is never cached so a subsequent call retries. Values must not be copied
// after first use.
type lazyCache[T any] struct {
	mu  sync.Mutex
	ok  bool
	val T
}

func (c *lazyCache[T]) get(load func() (T, error)) (T, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ok {
		return c.val, nil
	}
	v, err := load()
	if err != nil {
		var zero T
		return zero, err
	}
	c.val = v
	c.ok = true
	return v, nil
}

// Version is the decoded catalog of one catalog version. Its methods are
// safe for concurrent use.
type Version struct {
	version logentry.LSN
	// holds is the number of the snapshots that hold the version. The mutex
	// of Versions guards it.
	holds int

	size            lazyCache[int64]
	hasShared       lazyCache[bool]
	tenantTypes     lazyCache[[]ObjectID]
	tenantTypeNames lazyCache[map[ids.TenantTypeID]dberr.Ident]
	auth            lazyCache[AuthSnapshot]

	mu sync.RWMutex
	// names holds the objects of the names that exist, and descriptors the
	// definitions of the objects that exist, each decoded at its first use.
	names       map[name]NameTarget
	descriptors map[ObjectID]Descriptor
}

// name is a name of an object in its namespace.
type name struct {
	ns   ObjectID
	name string
}

// Version returns the catalog version of v.
func (v *Version) Version() logentry.LSN { return v.version }

// Bytes returns the size of the catalog of v: the sum of the sizes of the
// encoded definitions of its objects. scan reads a state whose catalog
// version is the version of v. The first call reads every definition with
// scan, and the later calls give the same size without a scan.
func (v *Version) Bytes(scan Scan) (int64, error) {
	return v.size.get(scan.Bytes)
}

// HasSharedTables reports whether the catalog of v contains any SHARED table.
// scan reads a state whose catalog version is the version of v. The first call
// scans descriptor keys with scan (stopping on the first SHARED table), and
// later calls return the cached result in O(1) without scanning.
func (v *Version) HasSharedTables(scan Scan) (bool, error) {
	return v.hasShared.get(scan.HasSharedTables)
}

// TenantTypes returns the number of the tenant types of the catalog of v,
// as TenantTypeIDs reads them.
func (v *Version) TenantTypes(scan Scan) (int, error) {
	ids, err := v.TenantTypeIDs(scan)
	return len(ids), err
}

// TenantTypeIDs returns the object IDs of the tenant types of the catalog of
// v, in the order of the IDs. scan reads a state whose catalog version is the
// version of v. The first call reads every definition with scan, and the
// later calls give the same IDs without a scan. The caller does not change
// the slice.
func (v *Version) TenantTypeIDs(scan Scan) ([]ObjectID, error) {
	return v.tenantTypes.get(scan.TenantTypeIDs)
}

// TenantTypeNames returns the name of each tenant type of the catalog of v
// with its namespace, such as "public.org_id", by the tenant type ID of the
// tenant type. scan reads a state whose catalog version is the version of v.
// The first call reads every definition and the names of every namespace with
// scan, and later calls return the same map without a scan. The caller does
// not change the map.
func (v *Version) TenantTypeNames(scan Scan) (map[ids.TenantTypeID]dberr.Ident, error) {
	return v.tenantTypeNames.get(scan.TenantTypeNames)
}

// Auth returns the immutable auth catalog snapshot loaded from keys 0x0d..0x11
// and the name index (0x09) for v. The first call loads it with scan and
// caches it for v.
func (v *Version) Auth(scan Scan) (AuthSnapshot, error) {
	return v.auth.get(func() (AuthSnapshot, error) {
		return LoadAuthSnapshot(scan)
	})
}

// Reader returns the catalog of v as a statement reads it: get reads the
// snapshot of the statement, whose state has the catalog version of v. The
// reader reads an object from get at its first use in v, and gives the
// decoded object at each later use, also to the statements of other
// snapshots.
func (v *Version) Reader(get Get) Reader { return versionReader{v: v, get: get} }

// versionReader is the catalog of a Version, as the statements of one
// snapshot read it.
type versionReader struct {
	v   *Version
	get Get
}

// Name returns the kind and the ID of the object that has the name n in the
// namespace ns. found is false when no object has the name.
func (r versionReader) Name(ns ObjectID, n string) (target NameTarget, found bool, err error) {
	k := name{ns: ns, name: n}
	r.v.mu.RLock()
	target, found = r.v.names[k]
	r.v.mu.RUnlock()
	if found {
		return target, true, nil
	}
	target, found, err = r.get.Name(ns, n)
	if err != nil || !found {
		return NameTarget{}, false, err
	}
	r.v.mu.Lock()
	defer r.v.mu.Unlock()
	if kept, ok := r.v.names[k]; ok {
		return kept, true, nil
	}
	r.v.names[k] = target
	return target, true, nil
}

// Descriptor returns the definition of the object id. found is false when
// the object has no definition.
func (r versionReader) Descriptor(id ObjectID) (d Descriptor, found bool, err error) {
	r.v.mu.RLock()
	d, found = r.v.descriptors[id]
	r.v.mu.RUnlock()
	if found {
		return d, true, nil
	}
	d, found, err = r.get.Descriptor(id)
	if err != nil || !found {
		return nil, false, err
	}
	r.v.mu.Lock()
	defer r.v.mu.Unlock()
	if kept, ok := r.v.descriptors[id]; ok {
		return kept, true, nil
	}
	r.v.descriptors[id] = d
	return d, true, nil
}
