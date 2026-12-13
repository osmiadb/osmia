package catalog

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

// ReadName names a read of a statement by the items of the row of EXPLAIN
// that shows the read: the table, the key that the read uses, the columns of
// the key that narrow its range, and the path. The read of the definition of
// a table has the name of the table alone.
type ReadName struct {
	// Stream is true for a read of a Stream, and false for a read of a
	// table.
	Stream bool
	// Definition is true for the read of the definition of the object,
	// which reads no key of its data.
	Definition bool
	// ObjectType names the kind of object for a definition read when it is
	// neither a table nor a Stream, such as "type" or "link". When empty,
	// Stream decides between "stream" and "table".
	ObjectType string
	// Schema is the name of the namespace of the object, and Object its
	// name (or "<table>.<link>" when ObjectType is "link" and Schema is
	// empty).
	Schema, Object string
	// KeyType is the kind of the key that the read uses, as EXPLAIN shows
	// it: PRIMARY KEY, UNIQUE, INDEX, or REF. It is empty for the read of
	// the definition of a table, which reads no key.
	KeyType string
	// KeyName is the name of the unique constraint, of the index, or of the
	// REF column whose key the read uses. It is empty for the primary key.
	KeyName string
	// RangeColumns are the columns of the key, from the first up to the last
	// column that narrows the range of the read. It is empty when nothing
	// narrows the range. A read of a Stream has no key, and its columns are
	// the columns of the events that narrow its range.
	RangeColumns []string
	// Path is the alias or the name by which the statement reads the table,
	// or the path of a read of a path. It is empty for a read that the
	// statement makes for a check, or for the key of a row that it writes.
	Path string
}
