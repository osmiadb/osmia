// Package colscan reads table rows by merging sealed .cpart columnar files
// with hot-tail, marked, and uncommitted KV Store rows.
//
// It preserves exact KV OCC read semantics (recording table_row ranges or
// row_id_map + table_row point reads) while keeping replica-local watermarks
// and marks outside the transaction read set.
//
// It also owns TenantEnumerator for discovering tenants with rows in
// TableRow key-prefix order from row_id_counter batches and uncommitted writes.
package colscan
