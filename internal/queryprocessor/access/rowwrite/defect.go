package rowwrite

import "github.com/osmiadb/osmia/internal/testkit/testport"

const (
	// defectEntryKeptOnUpdate makes a change of a row keep the entries of the
	// old row that the new row does not have.
	defectEntryKeptOnUpdate = "entry_kept_on_update"
	// defectPurgeKeepsLaterTables makes PURGE TENANT remove the rows of the
	// tenant only from the first table with a tenant column.
	defectPurgeKeepsLaterTables = "purge_keeps_later_tables"
)

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
