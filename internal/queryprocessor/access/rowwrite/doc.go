// Package rowwrite applies transactional table row mutations, maintains unique
// constraint entries, row IDs, and single-column bitmap index edits, checks
// ENFORCED links, handles TRUNCATE TABLE and PURGE TENANT, builds
// AUTO_INCREMENT counter marks, and rebuilds buffered writes when the catalog
// changes before commit.
//
// All writes flow through TableWriter (implemented directly by *txn.Tx). This
// package does not depend on columnar, bitmap, or page scan engines.
//
// CheckedRow owns the validation token required by write entry points. Its
// fields are unexported so external callers can obtain a valid CheckedRow only
// through NewCheckedRow, NewCheckedRowFrom, or NewBackfillCheckedRowFrom. The
// zero value is invalid and rejected with INTERNAL by Apply, Checks.Apply,
// ApplyRow, and WriteBackfillColumnRow before any KV reads, writes, cell
// deletions, or row-ID allocations. CheckedRow retains the caller's values
// slice, so callers must not mutate it after construction.
//
// NewCheckedRow and NewCheckedRowFrom encode first via codec.EncodeOmit or
// codec.EncodeFrom and invoke CheckFunc once on the resulting stored-form
// values only after encoding succeeds, so encoding errors (such as NOT NULL,
// type, tenant, and size errors) take precedence over CHECK evaluation and
// leave no writes. Both constructors reject a nil CheckFunc with INTERNAL;
// callers writing to tables without CHECK constraints pass an explicit no-op
// callback. NewBackfillCheckedRowFrom is the sole constructor exception: it
// encodes online column-backfill rewrites of already-committed rows via
// codec.EncodeFrom without running SQL CHECK constraints.
//
// Inside this package, rebuildOneRow constructs a valid CheckedRow after
// building the row and evaluating newly staged CHECK constraints through
// checkRowNewChecks, and cloneWithoutCells constructs a compact valid
// CheckedRow holding only key, row ID, and probe-column values for unique and
// link verification after external cell payloads are released.
package rowwrite
