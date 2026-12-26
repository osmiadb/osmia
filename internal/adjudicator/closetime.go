package adjudicator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// CloseTime reserves a closed timestamp on the Adjudicator's LeaderClock and
// blocks until every entry already appended to this shard (and therefore every
// entry with Entry.LeaderTime <= closed) is durably committed in the Journal.
// After CloseTime returns closed with a nil error, no entry on this shard can
// carry a LeaderTime at or before closed.
func (a *Adjudicator) CloseTime(ctx context.Context) (time.Time, error) {
	closed := a.clock.ReserveClosedTime()
	if err := a.WaitClosed(ctx); err != nil {
		return time.Time{}, err
	}
	return closed, nil
}

// WaitClosed acquires and releases serial to observe the last appended ticket
// and waits until that ticket is durably committed in the Journal. Callers
// that reserve a shared closed timestamp on LeaderClock across multiple shards
// call WaitClosed on every shard after reserving the timestamp.
func (a *Adjudicator) WaitClosed(ctx context.Context) error {
	if err := a.lockRead(ctx); err != nil {
		return err
	}
	ticket := a.lastTicket
	a.unlock()
	if a.waits.passed() {
		return dberr.New(reasons.LeaderUnavailable, "the term of the leader ended while waiting for the closed timestamp to commit")
	}
	if ticket.IsZero() {
		return nil
	}
	wctx, stop := a.waits.until(ctx)
	defer stop()
	err := a.journal.WaitCommitted(wctx, ticket)
	if err == nil {
		return nil
	}
	switch {
	case a.entryLost != nil && errors.Is(err, a.entryLost):
		return dberr.New(reasons.LeaderUnavailable, "the log layer lost the entry while waiting for the closed timestamp to commit")
	case ctx.Err() != nil:
		return ctx.Err()
	case a.waits.passed():
		return dberr.New(reasons.LeaderUnavailable, "the term of the leader ended while waiting for the closed timestamp to commit")
	default:
		return fmt.Errorf("wait for closed timestamp ticket at LSN %d: %w", ticket.LSN(), err)
	}
}

// checkMark returns an error when the Adjudicator cannot fill the mark m.
func checkMark(m commitrequest.Mark) error {
	switch m.Value {
	case commitrequest.HighestObjectID, commitrequest.LeaderTime, commitrequest.Counter, commitrequest.MarkCommitPos:
		return nil
	}
	return fmt.Errorf("a mark has the value %d, which has no meaning", m.Value)
}

// checkMarks fails when any mark of marks cannot be filled.
func checkMarks(marks []commitrequest.Mark) error {
	for _, m := range marks {
		if err := checkMark(m); err != nil {
			return err
		}
	}
	return nil
}

func (a *Adjudicator) currentEpoch() ids.ShardMapEpoch {
	if a.shardMapEpoch == nil {
		return 0
	}
	return a.shardMapEpoch()
}

// entryMeta computes the Entry.CatalogVersion value to encode and the causal
// CommitPos for the next entry appended while serial is held.
func (a *Adjudicator) entryMeta(changesCatalog, hasTarget bool, target logentry.LSN, refLSN opt.Val[logentry.LSN]) (entryCatalog logentry.LSN, pos commitrequest.CommitPos) {
	switch {
	case hasTarget:
		entryCatalog = target
	case a.externalCatalog && !changesCatalog:
		entryCatalog = a.catalog
	}
	posCat := entryCatalog
	if changesCatalog && !hasTarget {
		posCat = a.appended + 1
	} else if !hasTarget {
		posCat = a.catalog
	}
	pos = commitrequest.CommitPos{
		LSN:            a.appended + 1,
		RefLSN:         refLSN,
		CatalogVersion: ids.CatalogVersion(posCat),
		ShardMapEpoch:  a.currentEpoch(),
	}
	return entryCatalog, pos
}

// append appends the entry of mutations with the leader time now and causal
// metadata, and returns its Ticket. The caller holds the token of serial, so
// the leader times of the entries do not go back in the order of their LSNs.
//
// When append fails, the Journal did not take the entry, and never commits
// it. It fails with LEADER_UNAVAILABLE when the Journal is closed, or when
// the node is not the leader.
func (a *Adjudicator) append(ctx context.Context, now time.Time, catalogVersion logentry.LSN, epoch ids.ShardMapEpoch, refLSN opt.Val[logentry.LSN], mutations []logentry.Mutation) (logentry.Ticket, error) {
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime:     now,
		CatalogVersion: catalogVersion,
		ShardMapEpoch:  epoch,
		RefLSN:         refLSN,
		Mutations:      mutations,
	})
	if err != nil {
		return logentry.Ticket{}, fmt.Errorf("encode the entry of %d mutations: %w", len(mutations), err)
	}
	a.waits.handOver(ctx)
	res, err := a.journal.Append(ctx, data)
	var ticket logentry.Ticket
	if err == nil {
		switch v := res.(type) {
		case logentry.Accepted:
			ticket = v.Ticket
		case logentry.Full:
			a.waits.handedOver(logentry.Ticket{}, false)
			return logentry.Ticket{}, fmt.Errorf("append the entry of %d mutations: the journal gate is full", len(mutations))
		default:
			a.waits.handedOver(logentry.Ticket{}, false)
			return logentry.Ticket{}, fmt.Errorf("append the entry of %d mutations: unexpected journal append result %T", len(mutations), res)
		}
	}
	a.waits.handedOver(ticket, err == nil)
	switch {
	case err == nil:
		a.appended = ticket.LSN()
		a.lastTicket = ticket
		a.appendedAtomic.Store(uint64(ticket.LSN()))
		return ticket, nil
	case ctx.Err() != nil:
		return logentry.Ticket{}, ctx.Err()
	case a.closed != nil && errors.Is(err, a.closed):
		return logentry.Ticket{}, dberr.New(reasons.LeaderUnavailable, "the log layer is closed, so the transaction did not commit")
	case a.notLeader != nil && errors.Is(err, a.notLeader):
		return logentry.Ticket{}, dberr.New(reasons.LeaderUnavailable, "the node is not the leader of the log layer, so the transaction did not commit")
	}
	return logentry.Ticket{}, fmt.Errorf("append the entry of %d mutations: %w", len(mutations), err)
}
