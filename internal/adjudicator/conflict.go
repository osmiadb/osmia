package adjudicator

import (
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// decideConflict evaluates OCC read conflicts (Reads after Snapshot, then
// RebuildReads after RebuildReads.Snapshot) and non-conflicting backfill
// overlaps (RowOriginWrites against backfill and pendingBackfill after
// max(Snapshot, RebuildReads.Snapshot)).
//
// Reads and RebuildReads never inspect backfill or pendingBackfill. Eviction
// of a backfill entry above max(Snapshot, RebuildReads.Snapshot) fails closed
// with BuildAgain so writers rebuild and observe the committed backfill state.
func (c *CommitHistory) decideConflict(occFloor, appendedLSN, catalogLSN logentry.LSN, req commitrequest.Request) (commitrequest.Answer, bool) {
	if len(req.Reads) == 0 && len(req.RebuildReads.Ranges) == 0 && len(req.RowOriginWrites) == 0 {
		return commitrequest.Answer{}, false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if r, idx, ok := c.checkConflictLocked(occFloor, req.Snapshot, req.Reads); ok {
		if r != commitrequest.Conflict {
			idx = 0
		}
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: r, LSN: appendedLSN, Read: idx}, true
	}
	if r, j, ok := c.checkConflictLocked(occFloor, req.RebuildReads.Snapshot, req.RebuildReads.Ranges); ok {
		if r != commitrequest.Conflict {
			return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: r, LSN: appendedLSN}, true
		}
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: r, LSN: appendedLSN, Read: len(req.Reads) + j}, true
	}
	if len(req.RowOriginWrites) > 0 {
		anchor := max(req.Snapshot, req.RebuildReads.Snapshot)
		if anchor < occFloor || anchor < c.backfill.floor || anchor < c.backfill.limited {
			return commitrequest.Answer{
				Kind:    commitrequest.BuildAgain,
				Catalog: max(catalogLSN, appendedLSN, occFloor, c.backfill.floor),
			}, true
		}
		for _, r := range req.RowOriginWrites {
			if c.backfill.overlapsAfter(r, anchor) || c.pendingBackfill.overlapsAfter(r, anchor) {
				return commitrequest.Answer{
					Kind:    commitrequest.BuildAgain,
					Catalog: max(catalogLSN, appendedLSN),
				}, true
			}
		}
	}
	return commitrequest.Answer{}, false
}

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
