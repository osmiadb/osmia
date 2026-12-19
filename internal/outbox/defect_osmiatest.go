//go:build osmiatest

package outbox

import "slices"

// reverseBatch puts the entries and the events of b in the reverse order of
// their group, as a send with defectReordersGroupEvents does.
func reverseBatch(b *batch) {
	slices.Reverse(b.entries)
	slices.Reverse(b.events)
}
