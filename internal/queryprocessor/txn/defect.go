package txn

import "github.com/osmiadb/osmia/internal/testkit/testport"

// The defect switches of the test-only build that a test turns on through
// the port of the defects, also in a server process. Each one breaks one
// rule of the reads, the conflicts, or the commit of a transaction, so that
// a test shows that the check of that rule reports the break. The release
// build has none of them.
const (
	// defectFirstTableOnly makes a statement record the reads of the rows of
	// only the first table whose rows it reads.
	defectFirstTableOnly = "statement_records_first_table_only"
	// defectUsedPartKept makes a change of a part of the definition of a
	// column that a statement used no conflict: the commit builds the writes
	// again with the new definition, as for a change of a part that no
	// statement used. A column that a statement read or wrote by its name,
	// and that a change dropped, still conflicts.
	defectUsedPartKept = "used_column_part_kept"
	// defectNoConflictCheck makes the leader check no conflict on the rows
	// that a transaction read, and on the entries of unique constraints and
	// indexes that it read, so that a transaction commits on rows that a
	// later commit changed. The reads of the catalog still conflict.
	defectNoConflictCheck = "commit_without_conflict_check"
	// defectCausedByDropsFirstSettlement drops the first causal settlement
	// event ID from transaction-scoped caused_by slices.
	defectCausedByDropsFirstSettlement = testport.CausedByDropsFirstSettlement
)

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
