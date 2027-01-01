package chunkrunner

import "github.com/osmiadb/osmia/internal/opt"

// AdaptiveBudget owns per-job row-budget sizing and consecutive single-row
// conflict counting. The zero value starts at defaultMax with zero conflicts.
type AdaptiveBudget struct {
	maxRows         int
	singleConflicts int
}

// NewAdaptiveBudget returns an AdaptiveBudget initialized to maxRows with zero
// single-row conflicts.
func NewAdaptiveBudget(maxRows int) AdaptiveBudget {
	return AdaptiveBudget{maxRows: maxRows}
}

// MaxRows returns the active row budget, or defaultMax when unset or
// non-positive.
func (b AdaptiveBudget) MaxRows(defaultMax int) int {
	if b.maxRows <= 0 {
		return defaultMax
	}
	return b.maxRows
}

// SingleConflicts returns the consecutive conflict count at a one-row budget.
func (b AdaptiveBudget) SingleConflicts() int {
	return b.singleConflicts
}

// Grow increases the row budget by max(cur+1, cur+min(cur/2, maxStep)) up to
// maxCap and clears singleConflicts.
func (b *AdaptiveBudget) Grow(defaultMax, maxCap, maxStep int) {
	cur := b.MaxRows(defaultMax)
	b.maxRows = min(maxCap, max(cur+1, cur+min(cur/2, maxStep)))
	b.singleConflicts = 0
}

// OnTooLarge halves the row budget down to at least 1 and clears
// singleConflicts.
func (b *AdaptiveBudget) OnTooLarge(defaultMax int) {
	cur := b.MaxRows(defaultMax)
	b.maxRows = max(1, cur/2)
	b.singleConflicts = 0
}

// OnConflict halves the row budget when cur > 1, clearing singleConflicts, or
// increments singleConflicts when cur == 1 and reports whether singleConflicts
// exceeds escalateThreshold.
func (b *AdaptiveBudget) OnConflict(defaultMax, escalateThreshold int) (escalate bool) {
	cur := b.MaxRows(defaultMax)
	if cur > 1 {
		b.maxRows = max(1, cur/2)
		b.singleConflicts = 0
		return false
	}
	b.maxRows = cur
	b.singleConflicts++
	return b.singleConflicts > escalateThreshold
}

// ScanCap owns an optional upper bound on rows scanned per chunk. The zero
// value is uncapped.
type ScanCap struct {
	cap opt.Val[int]
}

// Current returns the active scan-row cap, or opt.None when uncapped.
func (c *ScanCap) Current() opt.Val[int] {
	return c.cap
}

// Reset clears any active scan-row cap so subsequent chunks scan uncapped.
func (c *ScanCap) Reset() {
	c.cap = opt.None[int]()
}

// ShrinkOnTooLarge lowers the scan-row cap after a chunk exceeds its size or
// memory limit and reports whether the caller may retry. When already capped
// at 1 or below, it returns false regardless of scannedRows.
func (c *ScanCap) ShrinkOnTooLarge(scannedRows int) (canRetry bool) {
	curCap, hasCap := c.cap.Get()
	if hasCap && curCap <= 1 {
		return false
	}
	if scannedRows >= 2 {
		nextCap := max(1, scannedRows/2)
		if hasCap && curCap <= nextCap {
			nextCap = max(1, curCap/2)
		}
		c.cap = opt.Some(nextCap)
		return true
	}
	if hasCap {
		c.cap = opt.Some(max(1, curCap/2))
		return true
	}
	c.cap = opt.Some(1)
	return true
}
