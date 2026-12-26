package adjudicator

import (
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// recordPending records the conflict and non-conflicting backfill write ranges
// of an appended entry under ticket.
func (a *Adjudicator) recordPending(ticket logentry.Ticket, req commitrequest.Request, updates []bitmapUpdate, runWrites []commitrequest.Range, fenceWrites bool, fenceKey []byte) {
	writes := req.Writes
	if len(updates) > 0 || len(runWrites) > 0 || fenceWrites {
		allWrites := make([]commitrequest.Range, 0, len(req.Writes)+len(updates)+len(runWrites)+1)
		allWrites = append(allWrites, req.Writes...)
		for _, u := range updates {
			allWrites = append(allWrites, commitrequest.Point(u.key))
		}
		if fenceWrites {
			allWrites = append(allWrites, commitrequest.Point(fenceKey))
		}
		writes = append(allWrites, runWrites...)
	}
	a.hist.RecordPendingWithBackfill(ticket, writes, req.BackfillWrites)
}
