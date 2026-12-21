// Package codec encodes and decodes table rows, table and unique-constraint
// keys, event typed-column TLVs, origin defaults, bitmap entry specs, and
// row/auto-increment counter values.
//
// It holds no transaction state, performs no I/O, and has no dependency on
// txn, account, scanplan, colpart, roaring bitmaps, or commitrequest.
//
// # Row key and value format
//
// The key of a row is the tag of table_row, the table ID, the tenant ID of
// the row when the table has a tenant column, and the values of the primary
// key in the encoding of the key version of the table. Package keyspace
// builds and reads it. The tenant ID of a row is the tenant ID of the value
// of its tenant column, which package tenant converts.
//
// In the key version 1, each value of the primary key has the encoding that
// keeps the order of its type, the order of types.Compare:
//
//   - BOOL: the byte 00 or 01.
//   - INT64, and the microseconds of TIMESTAMP and INTERVAL and the days of
//     DATE: 8 bytes in big-endian order, with the sign bit inverted.
//   - UINT64: the encoding of an unsigned integer of keyspace, 1 to 9 bytes.
//   - FLOAT64: the 8 bytes of the bits, inverted for a negative value, and
//     with the sign bit inverted otherwise.
//   - DECIMAL(p, s): the value times 10^s, a signed 128-bit integer, in 16
//     bytes in big-endian order with the sign bit inverted. The encoding
//     depends on s and not on p.
//   - STRING and BYTES: the bytes, with 00 written as 00 ff, and then 00 01.
//   - UUID: its 16 bytes.
//
// The value of a row holds the value of each column whose value the key does
// not hold: each column that is not in the primary key, and is not the
// tenant column. The key holds the value of the tenant column as the tenant
// ID, and the decoding converts it back. The value holds each such column as
// a field: the column ID, a header, and the payload of the value. The fields
// are in the order of the column IDs. The column ID and the header are
// unsigned varints. The header is 0 for NULL, and otherwise 1 more than the
// number of the bytes of the payload. The payload of a value is:
//
//   - BOOL: 00 for false, and 01 for true.
//   - INT64, TIMESTAMP, DATE, and INTERVAL: the signed varint of the
//     integer, the microseconds, or the days.
//   - UINT64: the unsigned varint of the integer.
//   - FLOAT64: the 8 bytes of the bits in big-endian order.
//   - DECIMAL(p, s): the value times 10^s, a signed integer in two's
//     complement, in the fewest big-endian bytes that hold it, 1 to 16. As
//     in the key, the payload depends on s and not on p, so a wider p reads
//     the same bytes.
//   - STRING and BYTES: the bytes. JSON: the bytes of its text form.
//   - UUID: its 16 bytes.
//   - Array: the unsigned varint of the number of the elements, and then
//     each element: the unsigned varint of the number of the bytes of its
//     payload, and the payload.
//   - Map: the unsigned varint of the number of the entries, and then each
//     entry in the order of the keys: the key and then the value, each as an
//     element of an Array.
//   - Struct: each field whose value is not NULL, in the order of the field
//     IDs, which is the order of the fields: the unsigned varint of the
//     field ID, the unsigned varint of the number of the bytes of the
//     payload, and the payload. A field that the payload does not have is
//     NULL.
//
// Each varint is in its shortest form, and the decoding refuses every other
// form of a value, so that each value has one encoding.
//
// A reader skips the field of a column ID that the table does not have, by
// the header, without its type: the column was dropped, and the table never
// gives its ID again. In the same way, a reader skips the field of a Struct
// whose field ID the type does not have: the field was dropped, and the
// column never gives its ID again. A field that the type has and the payload
// does not is NULL: the field was added after the value was written, and an
// added field allows NULL. So adding or dropping a field rewrites no row. No
// column has the ID 0, so a value that begins with the byte 00 is free for
// another encoding of the value of a row.
//
// # Event typed-column format
//
// The typed columns of an event of a Stream or a Queue have the encoding of
// the value of a row of a table: a field for each column, the column ID, the
// header, and the payload, in the order of the column IDs. An event has no
// key, so the fields hold every column, also the column of TENANT KEY.
//
// The columns of a Stream or a Queue change without a rewrite of the events
// that it keeps, as the columns of a table do. A reader skips the field of a
// column ID that the definition no longer has, and the field of a Struct
// whose field ID the type no longer has, each by its size alone. A column
// that ALTER added after the event was written has no field, and reads the
// value that ADD COLUMN gave to the events before it. The payload of a value
// depends neither on Nullable nor on a nominal type, and the payload of a
// DECIMAL depends on its scale alone, so a column that changes from T to
// Nullable(T), between a nominal type and its base type, or to a DECIMAL
// with more integer digits reads the bytes as they are.
//
// # Names for errors and logs
//
// headerName is an unexported type implementing dberr.Named. Its string field
// is unexported and parseHeaderName accepts only 1..HeaderNameMaxBytes bytes of
// [a-z0-9_-], so no external package can build one holding arbitrary text.
package codec
