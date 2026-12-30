// Package ddl writes the changes of the catalog that the DDL statements
// make: the definitions and the names of the namespaces, the nominal types,
// the tables, the Streams, the Queues, the Consumers, and the Schedules, in
// the keys of the catalog.
//
// Each function reads and writes through a Txn: the transaction of the
// statement, which records the reads that decide its conflicts. A statement
// reads the definitions that it changes with no source, so the reads have no
// name in EXPLAIN. Every definition that a statement writes goes through
// putDefinition (or putNamed / putWithLazyName), which checks the limits of
// the catalog.
//
// The definitions of the tables keep the links that point to them, also
// from the events of the Streams and the Queues, and the definitions of the
// nominal types keep the columns of tables, Streams, and Queues that use
// them, so a statement that changes one object also writes the definitions
// of the objects on the other side (links.go, stream.go). A Stream lists its
// Consumers in the same way (consumer.go). Each Stream or Queue lists in
// IncomingDeleteHooks the ON DELETE EMIT INTO delete hooks of tables that
// emit into it (on_delete.go).
//
// An online DDL job changes a table in steps, each in its own transaction.
// This package alone writes what a step changes: the table, its peers, and
// the users of a nominal type (online.go). A caller decides whether the job
// may take a step, and writes no descriptor. Staging, promoting, and pausing
// a job check the limits of the catalog. Finalizing and aborting do not,
// because a job must be able to end.
//
// The functions write no row of a table. When a statement takes a table, an
// index, a unique constraint, or a column with AUTO_INCREMENT away, they
// remove the ranges of its keys, as catalog.TableSpans and
// catalog.DroppedSpans give them.
package ddl

import (
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Txn is the transaction through which a statement reads and writes the
// keys of the catalog.
type Txn interface {
	// Get returns the value at key, and adds key to the reads of the
	// transaction, as a read through the source src, or with no source for
	// nil.
	Get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	// Scan calls fn with each key from lower up to upper and its value, in
	// the order of the keys, and adds the range to the reads of the
	// transaction, as a read through the source src, or with no source for
	// nil. lower is in the range, and upper is not. A nil upper is after
	// every key. fn must not keep key or value after it returns. Scan stops
	// at the first error of fn, and returns it.
	Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
	// Lookup returns the value at key, as Get does, and adds nothing to the
	// reads of the transaction.
	Lookup(key []byte) (value []byte, found bool, err error)
	// Put writes value at key. The transaction keeps key and value, so the
	// caller does not change them after the call. It fails with TX_TOO_LARGE
	// when the writes of the transaction would grow over their limit.
	Put(key, value []byte) error
	// PutOnCommit writes placeholder at key, as Put does, and makes the
	// commit write the value that encode gives from the commit time in its
	// place. encode gives a value of the length of placeholder. The
	// statements of the transaction read placeholder. It fails with
	// TX_TOO_LARGE when the writes of the transaction would grow over their
	// limit.
	PutOnCommit(key, placeholder []byte, encode func(commitTime time.Time) ([]byte, error)) error
	// Delete removes key. It fails with TX_TOO_LARGE when the writes of the
	// transaction would grow over their limit.
	Delete(key []byte) error
	// DeleteRange removes every key from lower up to upper: the keys at the
	// snapshot, and the keys that the transaction wrote before the call. An
	// upper holding none deletes every key from lower on. The transaction
	// keeps lower and upper, so the caller does not change them after the
	// call. Deletes of ranges do not count toward the limit of the writes. It
	// fails when the transaction failed before or when upper holds nil.
	DeleteRange(lower []byte, upper opt.Val[[]byte]) error
	// CatalogBytes returns the size of the catalog as the transaction reads
	// it: the sum of the sizes of the encoded definitions of its objects. It
	// adds nothing to the reads of the transaction.
	CatalogBytes() (int64, error)
	// TenantTypes returns the number of the tenant types of the catalog as
	// the transaction reads it. It adds nothing to the reads of the
	// transaction.
	TenantTypes() (int, error)
	// NewObjectID returns an object ID that the instance never gave, for a
	// new object or role. It is not a read of the transaction, so
	// transactions that create objects at the same time do not conflict on it.
	NewObjectID() (catalog.ObjectID, error)
}

// unnamed returns the reads of tx with no source, as the statements that
// change the definitions read the catalog.
func unnamed(tx Txn) catalog.Get {
	return func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) }
}

// deleteSpans removes the keys of each span of spans.
func deleteSpans(tx Txn, spans []keyspace.Span) error {
	for _, span := range spans {
		if err := tx.DeleteRange(span.Start, opt.Some(span.End)); err != nil {
			return err
		}
	}
	return nil
}

// CreateType writes the definition of the new nominal type nt and its name
// name in the namespace ns. full is the name of nt with its namespace. A new
// tenant type that makes the instance have more tenant types than
// catalog.TenantTypesMax fails with INVALID_VALUE.
func CreateType(tx Txn, ns catalog.ObjectID, name, full string, nt *catalog.NominalType) error {
	target, err := catalog.EncodeNameTarget(nt.Object())
	if err != nil {
		return err
	}
	if nt.IsTenant {
		n, err := tx.TenantTypes()
		if err != nil {
			return err
		}
		if err := catalog.CheckTenantTypes(n, n+1); err != nil {
			return err
		}
	}
	if err := putDefinition(tx, nt, full); err != nil {
		return err
	}
	return tx.Put(catalog.NameKey(ns, name), target)
}

// DropType removes the name name of the nominal type id in the namespace ns
// and its definition. It fails with DEPENDENTS_EXIST when any table column
// still uses the type.
func DropType(tx Txn, ns catalog.ObjectID, name, full string, id catalog.ObjectID) error {
	return dropType(tx, droppedType{ns: ns, name: name, full: full, id: id}, "DROP TYPE")
}

// CreateTable writes the definition of the new table t, its name name in
// the namespace ns, the definition of each table that a link of t points
// to, with the links of t, and each nominal type that a column of t uses.
// full is the name of t with its namespace.
func CreateTable(tx Txn, ns catalog.ObjectID, name, full string, t *catalog.Table) error {
	target, err := catalog.EncodeNameTarget(t.Object())
	if err != nil {
		return err
	}
	if err := checkColumnTypes(t); err != nil {
		return err
	}
	if err := putDefinition(tx, t, full); err != nil {
		return err
	}
	if err := tx.Put(catalog.NameKey(ns, name), target); err != nil {
		return err
	}
	if err := linkTargets(tx, catalog.KindTable, t.ID, t.Links, full); err != nil {
		return err
	}
	if err := linkDeleteHookTargets(tx, t.ID, t.OnDeleteEmits); err != nil {
		return err
	}
	return addTypeUsers(tx, columnsUser{kind: catalog.KindTable, id: t.ID, full: full, cols: t.Columns})
}

// checkColumnTypes fails with INVALID_REQUEST when a column of t has a type
// that no column can have, as types.CheckStoredColumnType says. The
// encoding of a descriptor refuses such a type too, but without the reason,
// because a stored descriptor with it is broken data.
func checkColumnTypes(t *catalog.Table) error {
	for _, c := range t.Columns {
		if err := types.CheckStoredColumnType(c.Type); err != nil {
			return err
		}
	}
	return nil
}

// putDefinition writes d, the definition of the object name, which a
// statement creates or changes. Every statement writes a definition through
// putDefinition, putNamed, or putWithLazyName, so each one checks the limits
// of the catalog on the definition and on the catalog after it applies: the
// columns of a table and the size of the definition, which
// catalog.CheckDefinition checks, and the size of the catalog, which grows by
// the change of the size of the definition, as catalog.CheckGrowth checks.
// Nothing is written when a limit fails.
//
// A Schedule with an anchor at the commit goes through PutOnCommit: the
// commit writes the definition with its commit time in that anchor. The time is a fixed-size field, so the definition has the
// size that the limits checked.
func putDefinition(tx Txn, d catalog.Descriptor, name string) error {
	return putNamed(tx, d, qualifiedIdent(name))
}

// putNamed is putDefinition with the name as an identifier.
func putNamed(tx Txn, d catalog.Descriptor, name dberr.Ident) error {
	return putWithLazyName(tx, d, func() (dberr.Ident, error) { return name, nil })
}

// putWithLazyName writes d as putNamed does, calling resolveName only when
// catalog.CheckDefinition fails so callers that do not already hold the name
// avoid scanning catalog names on the common path.
func putWithLazyName(tx Txn, d catalog.Descriptor, resolveName func() (dberr.Ident, error)) error {
	descriptor, err := catalog.EncodeDescriptor(d)
	if err != nil {
		return err
	}
	if err := catalog.CheckDefinition(d, dberr.Ident{}, descriptor); err != nil {
		name, rerr := resolveName()
		if rerr != nil {
			return rerr
		}
		if name != (dberr.Ident{}) {
			return catalog.CheckDefinition(d, name, descriptor)
		}
		return err
	}
	before, err := tx.CatalogBytes()
	if err != nil {
		return err
	}
	key := catalog.DescriptorKey(d.Object().ID)
	old, found, err := tx.Lookup(key)
	if err != nil {
		return err
	}
	if c, ok := d.(*catalog.Consumer); ok && c.StampsAtCommit() {
		c = c.Clone()
		placeholder, err := catalog.EncodeDescriptor(c.Placeholder())
		if err != nil {
			return err
		}
		after := before + int64(len(placeholder))
		if found {
			after -= int64(len(old))
		}
		if err := catalog.CheckGrowth(before, after); err != nil {
			return err
		}
		return tx.PutOnCommit(key, placeholder, func(commitTime time.Time) ([]byte, error) {
			return catalog.EncodeDescriptor(c.AtCommit(commitTime))
		})
	}
	after := before + int64(len(descriptor))
	if found {
		after -= int64(len(old))
	}
	if err := catalog.CheckGrowth(before, after); err != nil {
		return err
	}
	if s, ok := d.(*catalog.Schedule); ok && s.StampsAtCommit() {
		s = s.Clone()
		return tx.PutOnCommit(key, descriptor, func(commitTime time.Time) ([]byte, error) {
			return catalog.EncodeDescriptor(s.AtCommit(commitTime))
		})
	}
	return tx.Put(key, descriptor)
}

// DropTable removes the name name of the table id in the namespace ns, its
// definition, and every key of the table: its rows, and the entries and the
// counters that begin with the ID of the table. full is the name of the
// table with its namespace. It fails with DEPENDENTS_EXIST when a link of
// another table points to it, and with JOB_IN_PROGRESS when the table has
// an active PendingDDL job and cascade is false. When cascade is true, it
// returns the IDs of the pending DDL jobs to mark KILLED atomically with the
// drop.
func DropTable(tx Txn, ns catalog.ObjectID, name, full string, id catalog.ObjectID, cascade bool) ([]ids.JobID, error) {
	def, err := tableDef(tx, id)
	if err != nil {
		return nil, err
	}
	return dropTables(tx, []droppedTable{{ns: ns, name: name, full: full, def: def}}, nil, cascade, "DROP TABLE")
}

// nameIdent returns a validated dberr.Ident for one catalog object name, or
// the zero Ident when name does not pass types.ParseName.
func nameIdent(kind dberr.ConstMsg, name string) dberr.Ident {
	vn, err := types.ParseName(kind, name)
	if err != nil {
		return dberr.Ident{}
	}
	return dberr.IdentOf(vn)
}

// qualifiedIdent returns a dotted dberr.Ident for a qualified catalog object
// name such as "public.t" or "public.t.col".
func qualifiedIdent(name string) dberr.Ident {
	var out dberr.Ident
	first := true
	for seg := range strings.SplitSeq(name, ".") {
		if first {
			out = nameIdent("schema", seg)
			first = false
			continue
		}
		out = dberr.Qualified(out, nameIdent("object", seg))
	}
	return out
}
