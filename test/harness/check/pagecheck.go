package check

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type pageBoundary = checkcore.PageBoundary
type boundPlace = checkcore.BoundPlace

const (
	placeAt         = checkcore.PlaceAt
	placeAtOrPast   = checkcore.PlaceAtOrPast
	placeAtOrBefore = checkcore.PlaceAtOrBefore
	placeUnknown    = checkcore.PlaceUnknown
)

func matchPageResult(ps *sqlmodel.Paged, step history.Step, got history.StepResult, method string, b *pageBoundary, nextBounds map[string]pageBoundary) (string, error) {
	return tablecheck.MatchPageResult(ps, step, got, method, b, nextBounds)
}

func (c *TxChecker) buildTokenBounds() {
	c.tokenBounds = tablecheck.BuildTokenBounds(c.historyIndex(), c.modelView(), &c.findings)
}

func (c *TxChecker) checkPageChains() {
	tablecheck.CheckPageChains(c.historyIndex(), c.modelView(), &c.findings)
}

func (c *TxChecker) checkSingleSnapshotPagination() error {
	return tablecheck.CheckSingleSnapshotPagination(tablecheck.SingleSnapshotInput{
		History:           c.historyIndex(),
		Idempotency:       &c.idem,
		Model:             c.modelView(),
		MatchedLSN:        c.matchedLSN,
		MatchedSharedSnap: c.matchedSharedSnap,
		SharedLinearizeAt: c.shared.SharedLinearizeAt,
		BeforeMetaAt:      c.shared.BeforeMetaAt,
		MatchWalk:         c.matchWalk,
	}, &c.findings)
}

func (c *TxChecker) matchWalk(i int, hasSnap bool, done []int, accept acceptState) (sharedSnap, bool, error) {
	obs, err := c.observations(i)
	if err != nil {
		return sharedSnap{}, false, err
	}
	if hasSnap {
		lower, upper, _ := c.window(i, done)
		lsn, found, err := c.matchIn(obs, lower, upper, accept)
		if err != nil || found {
			return sharedSnap{Tenant: lsn}, found, err
		}
		if !c.multiShard || !c.ops[i].Request.Tenant.IsSome() || !c.obsReadsShared(obs) {
			return sharedSnap{}, false, nil
		}
	}
	return c.matchTenantSharedIn(i, obs, done, accept)
}

func (c *TxChecker) madeCommit(i int) (logentry.LSN, bool) {
	return c.historyIndex().MadeCommit(&c.idem, i)
}
