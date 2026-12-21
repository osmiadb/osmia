// Package txmodel holds the committed table and catalog state model, log-entry
// decoder, batch execution engine, and row/definition write checks of the
// verification harness.
//
// Invariants:
//   - Entry decoding classifies mutations into catalog, table, stream,
//     consumer, schedule, fence, and outbox changes without mutating Model.
//   - Model.Apply applies range deletes before point deletes and writes,
//     projects existing rows across ALTER TABLE descriptor updates by column
//     and struct-field IDs, and records a new TableVersion for every changed
//     public table name in LSN order.
//   - BatchRun evaluates one batch against the pre-commit snapshot without
//     mutating Model; failed or speculative probe runs leave Model unchanged.
//   - Row-level checks match keys by logical sqlmodel.RowKey text and verify
//     every write, delete, range delete, and preserved row_id against the
//     committed entry (TX-2, TX-3, TX-5).
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package txmodel
