// Package tablekey builds and reads the keys of the tables: the rows, the
// counters of the AUTO_INCREMENT columns and of the row IDs, the entries of
// the indexes and of the unique constraints, the entries of the bitmap
// indexes, and the parts, the watermarks, and the marks of the columnar
// layer.
//
// The functions of the kinds are generated from the list of the kinds of
// keys, as the package keyspace says. The functions of this package that are
// not generated append the parts that the list does not describe: the
// values of a primary key and of an index entry, from a list of Values in
// the encoding that keeps the order of each kind, and the bytes of a bitmap
// index. A key of a table takes the Tenant of keyspace, and its tenant part
// is empty when the table has no tenant column.
//
// Every table key kind has exactly one Content, which this package owns. Code
// that treats kinds by what their keys store takes the classification from
// here.
package tablekey
