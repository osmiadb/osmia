package adjudicator

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/journalroom"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// CloseTime reserves a closed stamp on the Adjudicator's LeaderClock and
// blocks until every entry already appended to this shard (and therefore every
// entry with Entry.LeaderTime <= closed) is durably committed in the Journal.
// After CloseTime returns closed with a nil error, no entry on this shard can
// carry a LeaderTime at or before closed.
func (a *Adjudicator) CloseTime(ctx context.Context) (ids.Stamp, error) {
	closed := a.clock.ReserveClosedTime()
	if err := a.WaitClosed(ctx); err != nil {
		return 0, err
	}
	return closed, nil
}

// CloseTimeAtStop is CloseTime on a node that stops and leads the shard until
// its Journal closes. At the limit of the stop, StopWaiting ends the waits of
// the commits, and the term goes on. So CloseTimeAtStop waits for the Journal
// until ctx ends, also after StopWaiting.
func (a *Adjudicator) CloseTimeAtStop(ctx context.Context) (ids.Stamp, error) {
	closed := a.clock.ReserveClosedTime()
	if err := a.lockRead(ctx); err != nil {
		return 0, err
	}
	ticket := a.appender.lastTicket
	a.unlock()
	if !ticket.IsZero() {
		if err := a.appender.journal.WaitCommitted(ctx, ticket); err != nil {
			return 0, fmt.Errorf("wait for closed timestamp ticket at LSN %d at the stop: %w", ticket.LSN(), err)
		}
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
	ticket := a.appender.lastTicket
	a.unlock()
	if a.appender.waits.passed() {
		return dberr.New(reasons.LeaderUnavailable, "the term of the leader ended while waiting for the closed timestamp to commit")
	}
	if ticket.IsZero() {
		return nil
	}
	wctx, stop := a.appender.waits.until(ctx)
	defer stop()
	err := a.appender.journal.WaitCommitted(wctx, ticket)
	if err == nil {
		return nil
	}
	switch {
	case a.entryLost != nil && errors.Is(err, a.entryLost):
		return dberr.New(reasons.LeaderUnavailable, "the log layer lost the entry while waiting for the closed timestamp to commit")
	case ctx.Err() != nil:
		return ctx.Err()
	case a.appender.waits.passed():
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
		posCat = a.appender.appended + 1
	} else if !hasTarget {
		posCat = a.catalog
	}
	pos = commitrequest.CommitPos{
		LSN:            a.appender.appended + 1,
		RefLSN:         refLSN,
		CatalogVersion: ids.CatalogVersion(posCat),
		ShardMapEpoch:  a.currentEpoch(),
	}
	return entryCatalog, pos
}

// entryAppender encodes entries, hands them over to the Journal, waits for
// gate room via journalroom, tracks appended tickets and LSNs, and maps
// Journal errors.
//
// lastStamp is the stamp of the last entry of the shard: the one of the last
// entry that the Journal took, or before the first, the one of the last entry
// before the term.
//
// Only the holder of serial reads or writes appended, lastTicket, and
// lastStamp and calls try, append, or waitRoom. appendedAtomic mirrors appended for concurrent
// readers.
type entryAppender struct {
	journal        Journal
	waits          *waits
	disk           diskGate
	clock          clock.Clock
	metrics        Metrics
	closed         error
	notLeader      error
	appended       logentry.LSN
	lastTicket     logentry.Ticket
	lastStamp      opt.Val[ids.Stamp]
	appendedAtomic atomic.Uint64
}

func (e *entryAppender) signals(policy commitrequest.DiskFullPolicy) journalroom.Signals {
	var now func() time.Time
	if e.clock != nil {
		now = e.clock.Now
	}
	return journalroom.Signals{
		TermDone:    e.waits.stopped(),
		DiskChanged: e.disk.changed,
		CheckDiskFull: func() error {
			return e.disk.checkPolicy(policy)
		},
		Now: now,
	}
}

func (e *entryAppender) recordStall(d time.Duration) {
	if d > 0 && e.metrics != nil {
		e.metrics.WriteStalled(d)
	}
}

func (e *entryAppender) record(ticket logentry.Ticket) {
	e.appended = ticket.LSN()
	e.lastTicket = ticket
	e.appendedAtomic.Store(uint64(ticket.LSN()))
}

func (e *entryAppender) mapErr(ctx context.Context, n int, err error) error {
	if de, ok := errors.AsType[*dberr.Error](err); ok && (de.Reason() == reasons.DiskFull || de.Reason() == reasons.LeaderUnavailable) {
		return err
	}
	switch {
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return ctx.Err()
	case e.closed != nil && errors.Is(err, e.closed):
		return dberr.New(reasons.LeaderUnavailable, "the log layer is closed, so the transaction did not commit")
	case e.notLeader != nil && errors.Is(err, e.notLeader):
		return dberr.New(reasons.LeaderUnavailable, "the node is not the leader of the log layer, so the transaction did not commit")
	}
	return fmt.Errorf("append the entry of %d mutations: %w", n, err)
}

func encodeEntry(stamp ids.Stamp, date ids.EpochMicros, catalogVersion logentry.LSN, epoch ids.ShardMapEpoch, refLSN opt.Val[logentry.LSN], ttlOrigin bool, mutations []logentry.Mutation) ([]byte, error) {
	var optDate opt.Val[ids.EpochMicros]
	if date != stamp.EpochMicros() {
		optDate = opt.Some(date)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime:     stamp,
		Date:           optDate,
		CatalogVersion: catalogVersion,
		ShardMapEpoch:  epoch,
		RefLSN:         refLSN,
		TTLOrigin:      ttlOrigin,
		Mutations:      mutations,
	})
	if err != nil {
		return nil, fmt.Errorf("encode the entry of %d mutations: %w", len(mutations), err)
	}
	return data, nil
}

func (e *entryAppender) run(ctx context.Context, n int, fn func(context.Context) (logentry.Appended, error)) (logentry.Appended, error) {
	e.waits.handOver(ctx)
	res, err := fn(ctx)
	if err != nil {
		e.waits.handedOver(logentry.Ticket{}, false)
		return nil, e.mapErr(ctx, n, err)
	}
	switch v := res.(type) {
	case logentry.Accepted:
		e.waits.handedOver(v.Ticket, true)
		e.record(v.Ticket)
		return v, nil
	case logentry.Full:
		e.waits.handedOver(logentry.Ticket{}, false)
		return v, nil
	default:
		e.waits.handedOver(logentry.Ticket{}, false)
		return nil, fmt.Errorf("append the entry of %d mutations: unexpected journal append result %T", n, res)
	}
}

// try encodes mutations with the leader time now and causal metadata and
// makes one non-waiting append attempt to the Journal. The caller holds the
// token of serial.
//
// When try returns logentry.Accepted, waits has recorded the ticket as handed
// over and appended, lastTicket, and appendedAtomic are updated. When try
// returns logentry.Full or an error, the Journal did not take the entry and
// waits has cleared the hand-over.
func (e *entryAppender) try(ctx context.Context, stamp ids.Stamp, date ids.EpochMicros, catalogVersion logentry.LSN, epoch ids.ShardMapEpoch, refLSN opt.Val[logentry.LSN], mutations []logentry.Mutation) (logentry.Appended, error) {
	data, err := encodeEntry(stamp, date, catalogVersion, epoch, refLSN, false, mutations)
	if err != nil {
		return nil, err
	}
	res, err := e.run(ctx, len(mutations), func(ctx context.Context) (logentry.Appended, error) {
		return e.journal.Append(ctx, data)
	})
	if _, ok := res.(logentry.Accepted); ok {
		e.lastStamp = opt.Some(stamp)
	}
	return res, err
}

// append appends the entry of mutations with the stamp, date, and causal
// metadata, waiting in journalroom when the gate is full, and returns its
// Ticket. The caller holds the token of serial, so the stamps of the entries
// strictly increase in the order of their LSNs.
//
// When append fails, the Journal did not take the entry, and never commits
// it. It fails with LEADER_UNAVAILABLE when the Journal is closed, when the
// node is not the leader, or when the leader term ends while waiting.
func (e *entryAppender) append(ctx context.Context, stamp ids.Stamp, date ids.EpochMicros, catalogVersion logentry.LSN, epoch ids.ShardMapEpoch, refLSN opt.Val[logentry.LSN], policy commitrequest.DiskFullPolicy, mutations []logentry.Mutation) (logentry.Ticket, error) {
	return e.appendEntry(ctx, stamp, date, catalogVersion, epoch, refLSN, false, policy, mutations)
}

func (e *entryAppender) appendEntry(ctx context.Context, stamp ids.Stamp, date ids.EpochMicros, catalogVersion logentry.LSN, epoch ids.ShardMapEpoch, refLSN opt.Val[logentry.LSN], ttlOrigin bool, policy commitrequest.DiskFullPolicy, mutations []logentry.Mutation) (logentry.Ticket, error) {
	data, err := encodeEntry(stamp, date, catalogVersion, epoch, refLSN, ttlOrigin, mutations)
	if err != nil {
		return logentry.Ticket{}, err
	}
	var accepted logentry.Accepted
	var waited time.Duration
	_, err = e.run(ctx, len(mutations), func(ctx context.Context) (logentry.Appended, error) {
		var aerr error
		accepted, waited, aerr = journalroom.Append(ctx, e.signals(policy), func(ctx context.Context) (logentry.Appended, error) {
			return e.journal.Append(ctx, data)
		})
		if aerr != nil {
			return nil, aerr
		}
		return accepted, nil
	})
	e.recordStall(waited)
	if err != nil {
		return logentry.Ticket{}, err
	}
	e.lastStamp = opt.Some(stamp)
	return accepted.Ticket, nil
}

// waitRoom waits in journalroom until opened closes, ctx ends, the term ends,
// or policy rejects the write under DISK_FULL. It records ctx in waits so
// StopWaiting returns it while waiting, and uses n as the mutation count when
// formatting unexpected errors.
func (e *entryAppender) waitRoom(ctx context.Context, policy commitrequest.DiskFullPolicy, opened <-chan struct{}, n int) error {
	e.waits.handOver(ctx)
	waited, err := journalroom.Wait(ctx, e.signals(policy), opened)
	e.waits.handedOver(logentry.Ticket{}, false)
	e.recordStall(waited)
	if err != nil {
		return e.mapErr(ctx, n, err)
	}
	return nil
}
