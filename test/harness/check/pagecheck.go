package check

import (
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type entryReadCheck = checkcore.EntryReadCheck
type entryPageCheck = checkcore.EntryPageCheck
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
