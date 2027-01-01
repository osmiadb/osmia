package catalog

import "github.com/osmiadb/osmia/internal/dberr"

// ReadSource is a read of a statement that makes reads of a transaction, such as
// the scan of a table. The record of the reads keeps, for each read, the
// name of its source, so that a conflict names the read that a later commit
// wrote into. A ReadSource is comparable: the record compares two sources with
// ==, so the dynamic type of a ReadSource is a pointer, or a struct of
// comparable fields.
type ReadSource interface {
	// ReadName returns the name of the read. The record calls it at the
	// first read of each statement through the source.
	ReadName() ReadName
}

// The kinds of the objects that an error and EXPLAIN name, in the text of
// the metadata field objectType and of the column object_type of EXPLAIN.
const (
	ObjectSchema      = "SCHEMA"
	ObjectNominalType = "TYPE"
	ObjectTable       = "TABLE"
	ObjectStream      = "STREAM"
	ObjectEvent       = "EVENT"
	ObjectQueue       = "QUEUE"
	ObjectConsumer    = "CONSUMER"
	ObjectSchedule    = "SCHEDULE"
	ObjectColumn      = "COLUMN"
	ObjectLink        = "LINK"
	ObjectIndex       = "INDEX"
	ObjectConstraint  = "CONSTRAINT"
)

// ReadName names a read of a statement by the items of the row of EXPLAIN
// that shows the read: the object, the key that the read uses, the columns
// of the key that narrow its range, and the path. The read of the
// definition of an object has the name of the object alone.
type ReadName struct {
	// ObjectType is the kind of the object, one of the Object constants:
	// ObjectTable, ObjectStream, or ObjectConsumer for a read of data, and
	// also ObjectNominalType or ObjectLink for the read of a definition.
	ObjectType string
	// Definition is true for the read of the definition of the object,
	// which reads no key of its data.
	Definition bool
	// Schema is the name of the namespace of the object, and Object its
	// name: "<table>.<link>" for a link. The *Ident fields carry validated
	// identifiers for errors and logs.
	Schema, Object           string
	SchemaIdent, ObjectIdent dberr.Ident
	// FullIdent carries the validated qualified name ("<schema>.<object>")
	// when the caller built it from a NameIdent rather than separate parts.
	FullIdent dberr.Ident
	// KeyType is the kind of the key that the read uses, as EXPLAIN shows
	// it. It is empty for the read of a definition, which reads no key.
	KeyType string
	// KeyName is the name of the unique constraint or of the indexed column
	// whose key the read uses. It is empty for the other keys.
	KeyName      string
	KeyNameIdent dberr.Ident
	// RangeColumns are the columns of the key, from the first up to the last
	// column that narrows the range of the read. It is empty when nothing
	// narrows the range. For a read of events, they are the columns of the
	// events that narrow its range.
	RangeColumns      []string
	RangeColumnIdents []dberr.Ident
	// Path is the alias or the name by which the statement reads the
	// object, or the path of a read of a path. It is empty for a read that
	// the statement makes for a check, or for the key of a row that it
	// writes.
	Path      string
	PathIdent dberr.Ident
}
