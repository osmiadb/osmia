// Command msgcheck checks the calls that build an error that the server
// returns, or a log line. An error and a log line leave the DB, so they hold
// no secret and no data value. msgcheck allows only what cannot hold one:
//
//   - The message is a constant, or a call of fmt.Sprintf whose format is a
//     constant and whose arguments are allowed.
//   - An argument of the error or the line, other than the message, is a
//     constant, or has an integer, a float, or a boolean type.
//   - No argument reads or derives from a data value or a secret through
//     local variables, assignments, struct fields, range loops, type switches,
//     unary or binary operations, indexing, conversions, closures, or calls.
//     Sizes, counts, and type metadata (such as len, cap, Value.IsNull,
//     Value.Kind, Value.Len, Value.Entries, Decimal.Scale, and Literal.At)
//     are allowed.
//
// It checks these calls directly and transitively across functions and
// packages via funcSummaryFact:
//
//   - dberr.New: the message,
//   - dberr.Internal: tainted data in inline or variable-indirected error causes,
//   - diskerr.Corrupted, diskerr.WriteFailed, and diskerr.Defect: tainted data
//     in error causes,
//   - (*halt.Halter).Stop and halt.Record: tainted data in error causes,
//   - Error.Within of dberr: the text in front of the message,
//   - dberr.Field: the value of the field of the metadata,
//   - Logger.Debug of internal/logging: the message, and the key and the
//     value of each attribute, which a call of a function of log/slog
//     builds,
//   - each function of internal/gen/defs/events that returns a Record:
//     each argument.
//
// It follows the parameters of a function at any number of parameters.
//
// It also reports a call of dberr.New whose reason is the reason of another
// *dberr.Error: the new error drops the metadata and the cause of that
// error. Error.Within keeps them. No //msgcheck:allow silences this report.
//
// It does not check test files.
//
// A place where an argument holds a value that the rule allows, such as the
// name of an object, has a comment that begins with //msgcheck:allow and
// gives the reason. The comment is on the line above the place, or at the end
// of its line. msgcheck reports such a comment that gives no reason, or that
// allows nothing.
//
// It checks every package that it gets:
//
//	go run ./tools/msgcheck ./...
//
// The exit code is 0 when it finds nothing, 3 when it reports a finding, and
// 1 when it cannot check the packages.
package main

import "golang.org/x/tools/go/analysis/singlechecker"

func main() { singlechecker.Main(Analyzer) }
