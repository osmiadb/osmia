package outbox

import "github.com/osmiadb/osmia/internal/testkit/testport"

const (
	// defectReordersGroupEvents makes a send of the outbox send the events
	// that it read of a group in the reverse order of the group.
	defectReordersGroupEvents = testport.OutboxReordersGroupEvents
)

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
