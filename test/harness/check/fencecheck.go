package check

import (
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

const (
	FenceCrossSQL     = fencecheck.FenceCrossSQL
	FenceExcludingSQL = fencecheck.FenceExcludingSQL
	FenceViewSQL      = fencecheck.FenceViewSQL
)

// CheckFenceTokenLeaks checks EL-1 on the fence tokens of the requests of
// ops: no committed entry of commits and no key or value of the state
// layers holds a fence_token or the random part of one. The DB keeps only
// the SHA-256 digest of a fence_token.
func CheckFenceTokenLeaks(ops []history.Op, commits []history.Commit, layers history.Model) []history.Violation {
	return fencecheck.CheckFenceTokenLeaks(ops, commits, layers)
}
