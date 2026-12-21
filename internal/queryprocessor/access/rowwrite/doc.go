// Package rowwrite applies transactional table row mutations, maintains unique
// constraint entries, row IDs, and single-column bitmap index edits, checks
// ENFORCED links, handles TRUNCATE TABLE and PURGE TENANT, builds
// AUTO_INCREMENT counter marks, and rebuilds buffered writes when the catalog
// changes before commit.
//
// All writes flow through TableWriter (implemented directly by *txn.Tx). This
// package does not depend on columnar, bitmap, or page scan engines.
package rowwrite
