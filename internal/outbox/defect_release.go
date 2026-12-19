//go:build !osmiatest

package outbox

// The release build has no defect switch.
func reverseBatch(*batch) {}
