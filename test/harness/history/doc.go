// Package history holds what a run of the harness records and what its
// checkers report: the events of the operations and their requests and
// responses, the values of the statements and of their results, the records
// of the Consumers, the committed entries, the content of the two layers of a
// State Machine (Model), and the violations.
//
// The package is data. It runs no server, no State Machine, and no SQL: it
// imports only the API of the server, the byte formats under internal/format,
// and the generated definitions, so that a checker that reads a history
// needs nothing else of the DB. tools/archcheck keeps it so.
//
// A history is a list of events in the order in which they happened. Ops
// joins the start, the statements, and the end of each operation. A kept
// history holds one event of JSON on each line (WriteHistory, ReadHistory).
//
// ModelOf applies committed entries to an empty Model without a State
// Machine, and CheckModel compares the layers of a State Machine with it.
//
// # Invariants
//
//   - Request.Body is a sealed union of ExecuteTxRequest, QueryRequest, and
//     TransactionRequest; JSON decoding rejects unknown members and members
//     belonging to another method.
//   - Probe descriptors (ExecuteTxProbe, QueryProbe, TransactionProbe) are
//     sealed value types stored inside InvokeRequestEvent.Request.Body so
//     crash-truncated histories retain every probe descriptor alongside
//     StepEvent.CommitStep.
//   - JSON decoding rejects unknown probe tags, empty limits on
//     LimitQueryProbe, and limit fields on non-limit QueryProbe variants.
package history
