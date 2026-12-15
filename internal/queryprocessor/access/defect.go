package access

import "github.com/osmiadb/osmia/internal/testkit/testport"

// The defect switches of the test-only build that a test turns on through
// the port of the defects, also in a server process. Each one breaks one
// rule of the rows, entries, or events that access writes and reads, so
// that a test shows that the check of that rule reports the break. The
// release build has none of them.
const (
	// defectNullInNotNull makes a statement write a row with NULL in a
	// column that does not allow NULL, instead of failing with
	// NOT_NULL_VIOLATION.
	defectNullInNotNull = "null_in_not_null_column"
	// defectPurgeKeepsLaterTables makes PURGE TENANT remove the rows of the
	// tenant only from the first table with a tenant column.
	defectPurgeKeepsLaterTables = "purge_keeps_later_tables"
	// defectEntryKeptOnUpdate makes a change of a row keep the entries of
	// the old row that the new row does not have.
	defectEntryKeptOnUpdate = "entry_kept_on_update"
	// defectStreamIgnoresTenant gives an event no tenant, whatever the
	// tenant ID of the transaction, and makes a read of one tenant read the
	// events of every tenant of its shard.
	defectStreamIgnoresTenant = "stream_ignores_tenant"
)

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
