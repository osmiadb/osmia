// Package tablecheck holds the table-rule, AUTO_INCREMENT, row ID, expression
// error, pagination, tenant isolation, volatile ID/time ordering, online
// table-alter, and rule/alter scene-counting sub-oracles of the verification
// harness.
//
// Invariants:
//   - Row IDs and AUTO_INCREMENT counters are monotonic until a range delete
//     removes the counter key (TRUNCATE TABLE preserves row_id_counter).
//   - Tenanted writes, deletes, and range deletes touch no rows of other
//     tenants (TN-1), and reads following a committed PURGE TENANT return no
//     pre-purge rows of that tenant (TN-2).
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package tablecheck
