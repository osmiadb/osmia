package exec

import "github.com/osmiadb/osmia/internal/testkit/testport"

// The defect switches of the test-only build that a test turns on through
// the port of the defects, also in a server process. Each one breaks one
// rule of the run of a statement, so that a test shows that the check of
// that rule reports the break. The release build has none of them.
const (
	// defectNowGoesBack makes NOW() take the time of the clock of the
	// operating system, as the server reads it, when its statement starts,
	// in place of the transaction time. NOW() then goes back with that
	// clock, while the leader time does not.
	defectNowGoesBack = "now_goes_back"
	// defectIgnoresTenant gives the tables of a statement no tenant ID, so
	// that a statement of a transaction with a tenant ID reads, changes, and
	// removes the rows of every tenant.
	defectIgnoresTenant = "statement_ignores_tenant"
)

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
