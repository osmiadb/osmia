package outbox

import "github.com/osmiadb/osmia/internal/testkit/testport"

const (
	// defectReordersGroupEvents makes a send of the outbox send the events
	// that it read of a group in the reverse order of the group.
	defectReordersGroupEvents = testport.OutboxReordersGroupEvents
	// defectSkipsHLCAdvance makes a send of the outbox not ask the receiver
	// for a commit time after the commit times of its events. The
	// Adjudicator then stores such events with the same switch.
	defectSkipsHLCAdvance = testport.OutboxSkipsHlcAdvance
)

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
