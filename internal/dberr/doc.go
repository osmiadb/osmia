// Package dberr holds the errors that the server returns to clients, and the
// typed values from which the code builds an error or a log line.
//
// An error and a log line leave the DB, so they hold no secret and no data
// value. The package keeps this promise with the types of the values that
// flow into them:
//
//   - Ident is the name or the ID of an object. Code outside the package
//     cannot make one from a string. IdentOf makes one from a value of a type
//     that implements Named. Qualified makes one from two others. ProtoIdent
//     makes one from a name of the schema of the API. The zero value is the
//     empty name.
//   - Msg is a text built by Sprintf from a format of the type ConstMsg, which
//     only a constant or an explicit conversion makes. Error.Msg returns the
//     message of an error as a Msg.
//     NewMsg builds an error whose message is a Msg. WithinMsg puts a Msg in
//     front of the message of an error.
//   - Field, FieldIdent, FieldInt, FieldUint, and FieldMsg build a field of
//     the metadata from a ConstMsg, an Ident, an integer, or a Msg.
//
// The types alone do not stop a type outside the package from implementing
// Named with a method that returns any string, nor the arguments of Sprintf
// from holding data. tools/msgcheck closes both: it allows Named only on the
// types of an audited list, outside the package of such a type it rejects a
// composite literal of the type, a conversion that can make one or a pointer
// that changes one, and a write of the field that its IdentName reads, and
// it checks the format and the arguments of each call of Sprintf.
package dberr
