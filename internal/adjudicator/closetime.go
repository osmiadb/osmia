package adjudicator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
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
// until ctx ends, also after StopWaiting. It returns the closed stamp and the
// wall-clock date read at the same instant.
func (a *Adjudicator) CloseTimeAtStop(ctx context.Context) (ids.Stamp, ids.EpochMicros, error) {
	closed, date := a.clock.ReserveClosedCut()
	if err := a.lockRead(ctx); err != nil {
		return 0, 0, err
	}
	ticket := a.appender.lastTicket
	a.unlock()
	if !ticket.IsZero() {
		if err := a.appender.journal.WaitCommitted(ctx, ticket); err != nil {
			return 0, 0, fmt.Errorf("wait for closed timestamp ticket at LSN %d at the stop: %w", ticket.LSN(), err)
		}
	}
	return closed, date, nil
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

type keyCollector struct {
	keys map[string]struct{}
}

func (k *keyCollector) VisitTablePut(m logentry.TablePut)             { k.keys[string(m.Key)] = struct{}{} }
func (k *keyCollector) VisitTableDelete(m logentry.TableDelete)       { k.keys[string(m.Key)] = struct{}{} }
func (*keyCollector) VisitTableDeleteRange(logentry.TableDeleteRange) {}
func (*keyCollector) VisitStreamAppend(logentry.StreamAppend)         {}
func (*keyCollector) VisitStreamDelete(logentry.StreamDelete)         {}

type keyMatcher struct {
	target []byte
	found  bool
}

func (m *keyMatcher) VisitTablePut(p logentry.TablePut) {
	if bytes.Equal(p.Key, m.target) {
		m.found = true
	}
}

func (m *keyMatcher) VisitTableDelete(d logentry.TableDelete) {
	if bytes.Equal(d.Key, m.target) {
		m.found = true
	}
}

func (*keyMatcher) VisitTableDeleteRange(logentry.TableDeleteRange) {}
func (*keyMatcher) VisitStreamAppend(logentry.StreamAppend)         {}
func (*keyMatcher) VisitStreamDelete(logentry.StreamDelete)         {}

// checkCommitFills fails when any CommitFill has an empty key, an invalid
// template, duplicates another CommitFill key, or collides with a Mark key, a
// BitmapEdit key, or a TablePut/TableDelete key in req.Mutations.
func checkCommitFills(req commitrequest.Request) error {
	if len(req.CommitFills) == 0 {
		return nil
	}
	taken := keyCollector{keys: make(map[string]struct{}, len(req.Marks)+len(req.BitmapEdits)+len(req.Mutations))}
	for _, m := range req.Marks {
		taken.keys[string(m.Key)] = struct{}{}
	}
	for _, e := range req.BitmapEdits {
		taken.keys[string(e.Key)] = struct{}{}
	}
	for _, m := range req.Mutations {
		m.AcceptMutation(&taken)
	}
	seen := make(map[string]struct{}, len(req.CommitFills))
	for i, cf := range req.CommitFills {
		if len(cf.Key) == 0 {
			return fmt.Errorf("commit fill %d has an empty key", i)
		}
		if !cf.Template.Valid() {
			return fmt.Errorf("commit fill %d has an invalid template", i)
		}
		k := string(cf.Key)
		if _, dup := seen[k]; dup {
			return fmt.Errorf("commit fill %d duplicates an earlier commit fill key", i)
		}
		if _, hit := taken.keys[k]; hit {
			return fmt.Errorf("commit fill %d collides with a mark, bitmap edit, or mutation key", i)
		}
		seen[k] = struct{}{}
	}
	return nil
}

// checkEmitCompletion validates req.EmitCompletion and enforces the
// single-put-per-key rule for CompleteEmitRecord against Stream state keys,
// Marks, CommitFills, BitmapEdits, and TablePut/TableDelete keys in
// req.Mutations. Callers must run checkStreamOps first so req.StreamOps
// contains no nil element.
func checkEmitCompletion(req commitrequest.Request) error {
	ec, ok := req.EmitCompletion.Get()
	if !ok {
		return nil
	}
	if !ec.Valid() {
		return errors.New("commit request has an invalid emit completion")
	}
	if !slices.ContainsFunc(req.StreamOps, commitrequest.StreamOp.AssignsEmit) && !hasDomainEmitOp(req.DomainOps) {
		return errors.New("commit request has an emit completion without any stream or domain operation that assigns an emit")
	}
	err, matched := ec.Match(commitrequest.EmitCompletionCases[error]{
		Results: func(func(context.Context, commitrequest.AssignedEmits) error) error {
			return nil
		},
		Record: func(record commitrequest.Mark, _ func(context.Context, commitrequest.AssignedEmits) ([]byte, error)) error {
			if touchesStreams(logentry.TablePut{Key: record.Key}) {
				return errors.New("emit completion record key writes the state of the streams")
			}
			for _, m := range req.Marks {
				if bytes.Equal(record.Key, m.Key) {
					return errors.New("emit completion record key collides with a mark key")
				}
			}
			for _, cf := range req.CommitFills {
				if bytes.Equal(record.Key, cf.Key) {
					return errors.New("emit completion record key collides with a commit fill key")
				}
			}
			for _, e := range req.BitmapEdits {
				if bytes.Equal(record.Key, e.Key) {
					return errors.New("emit completion record key collides with a bitmap edit key")
				}
			}
			matcher := keyMatcher{target: record.Key}
			for _, m := range req.Mutations {
				m.AcceptMutation(&matcher)
				if matcher.found {
					return errors.New("emit completion record key collides with a mutation key")
				}
			}
			return nil
		},
	})
	if !matched {
		return errors.New("commit request has an uninitialized emit completion")
	}
	return err
}

func (a *Adjudicator) currentEpoch() ids.ShardMapEpoch {
	if a.shardMapEpoch == nil {
		return 0
	}
	return a.shardMapEpoch()
}

// entryMeta computes the Entry.CatalogVersion value to encode and the causal
// CommitPos for the next entry appended while serial is held.
func (a *Adjudicator) entryMeta(changesCatalog, hasTarget bool, target logentry.LSN, refLSN opt.Val[logentry.LSN], stamp ids.Stamp) (entryCatalog logentry.LSN, pos commitrequest.CommitPos) {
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
		Stamp:          stamp,
	}
	return entryCatalog, pos
}

// entryAppender encodes entries, hands them over to the Journal, waits for
// gate room via journalroom, tracks appended tickets and LSNs, and maps
// Journal errors.
//
// Only the holder of serial reads or writes appended, lastTicket, and receiver
// and calls try, append, or waitRoom. appendedAtomic mirrors appended for
// concurrent readers.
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
	receiver       receiverStamps
	appendedAtomic atomic.Uint64
}

func (e *entryAppender) signals(policy commitrequest.DiskFullPolicy) journalroom.Signals {
	var monoNow func() clock.Mono
	if e.clock != nil {
		monoNow = e.clock.MonoNow
	}
	return journalroom.Signals{
		TermDone:    e.waits.stopped(),
		DiskChanged: e.disk.changed,
		CheckDiskFull: func() error {
			return e.disk.checkPolicy(policy)
		},
		MonoNow: monoNow,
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
		e.receiver.took(stamp)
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
	e.receiver.took(stamp)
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
