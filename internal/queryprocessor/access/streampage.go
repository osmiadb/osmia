package access

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A paginated read of the events of one tenant in the order of seq reads
// the index by sequence number from the boundary of its page token. Within
// one tenant, the commit gives a later event a later sequence number and an
// emitted_at that is not earlier: the leader time does not go back. So the
// events whose emitted_at is in a range are the events whose seq is in a
// range, and the read finds the ends of that range of seq with one key of
// the index by emitted_at for each bound.
//
// A paginated read of the scheduled events of one tenant in the order of
// visible_at reads the index of the scheduled events by visible_at, whose
// keys hold visible_at and then seq, between the bounds of visible_at of the
// read and from the boundary of its page token.
//
// The bytes of a page that the scan bound counts are the bytes of the
// payload and of the headers of each event, as the index by sequence number
// and the scheduled event by event ID hold them: the size of the event that
// the limits of a Stream count.
//
// A read of the scheduled events finds each event by a key of one of the
// indexes of the scheduled events, whose value is the event ID, and then
// reads the key of the event by event ID, which holds the position of the
// event, its times, and the token of its receipt. Every change of a
// scheduled event, its EMIT, its CANCEL, and its move to the visible
// events, writes the keys of the indexes, so the read records the range of
// the index that it read, and not the keys by event ID. The times of the
// key by event ID are the times of the event: the bytes of the event keep
// the times of its commit. The receipt of each event is built again from
// the key by event ID, so a read gives the receipt that the EMIT returned.
// A read of the scheduled events of every tenant, which only a CROSS TENANT
// query makes, finds the tenants with scheduled events by the
// key of the next scheduled event of each tenant on each shard, and reads
// the index by visible_at of each of them.

// StreamBoundary is the page-token boundary of a read of events: the sequence
// number Seq, and for a read of scheduled events the visible_at At, in
// microseconds. The page starts after the boundary in the order of the read,
// or at it when Inclusive is true.
type StreamBoundary struct {
	Seq       ids.StreamSeq
	At        ids.EpochMicros
	Inclusive bool
}

// StreamPageOptions configures ScanStreamPage and ScanScheduledPage.
type StreamPageOptions struct {
	// Reverse reads the events from the last key of the index to the first.
	Reverse bool
	// Boundary is the page-token boundary when present.
	Boundary opt.Val[StreamBoundary]
	// ScanLimit selects the per-page scanned-byte cutoff policy. Its zero
	// value applies PageScanMaxBytes (or the test-only small cutoff).
	ScanLimit PageScanLimit
}

// ScanStreamPage reads a page of the events of the Stream s in the order of
// seq, through the source src. seq is a read of one tenant by sequence
// number, and time bounds the emitted_at of the events of the same tenant:
// a bound of time whose Has field is false bounds nothing. It calls fn with
// the values of each event, in the order of StreamColumns, and the size that
// the scan bound counts, and acts as ScanPage does on the PageAction of fn:
// it stops before an event whose size would take the scanned bytes past the
// limit, except for the first event, and a lookahead reads one key and no
// event. It records the read of the keys that it touched, and of the keys of
// the index by emitted_at that bound the range.
func ScanStreamPage(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, s catalog.StreamRef, seq, time StreamRange, opts StreamPageOptions, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, error) {
	id := s.ID
	r := StreamRange{Tenant: seq.Tenant, SeqLower: seq.SeqLower, SeqUpper: seq.SeqUpper}
	lowerAt := func(v ids.StreamSeq) {
		if prev, has := r.SeqLower.Get(); !has || v > prev {
			r.SeqLower = opt.Some(v)
		}
	}
	upperAt := func(v ids.StreamSeq) {
		if prev, has := r.SeqUpper.Get(); !has || v < prev {
			r.SeqUpper = opt.Some(v)
		}
	}
	if lo, has := time.TimeLower.Get(); has {
		seqOpt, err := firstSeqFrom(tx, src, acct, id, seq.Tenant, lo)
		if err != nil {
			return PageScanResult{}, err
		}
		v, found := seqOpt.Get()
		if !found {
			return PageScanResult{}, nil
		}
		lowerAt(v)
	}
	if hi, has := time.TimeUpper.Get(); has {
		seqOpt, err := firstSeqFrom(tx, src, acct, id, seq.Tenant, hi)
		if err != nil {
			return PageScanResult{}, err
		}
		if v, found := seqOpt.Get(); found {
			upperAt(v)
		}
	}
	if bnd, has := opts.Boundary.Get(); has {
		b := bnd.Seq
		switch {
		case !opts.Reverse && bnd.Inclusive:
			lowerAt(b)
		case !opts.Reverse && b == math.MaxUint64:
			return PageScanResult{}, nil
		case !opts.Reverse:
			lowerAt(b + 1)
		case !bnd.Inclusive:
			upperAt(b)
		case b != math.MaxUint64:
			upperAt(b + 1)
		}
	}
	lower, upper, ok, err := r.span(id)
	if err != nil || !ok {
		return PageScanResult{}, err
	}
	return scanEventPage(tx, acct, src, lower, upper, opts, &visibleReader{tx: tx, acct: acct, cols: s.Events.Columns}, fn)
}

// ScanScheduledPage reads a page of the scheduled events of the Stream s in
// the order of visible_at and then of seq, through the source src, as
// ScanStreamPage reads the visible events in the order of seq. rng is a read
// of one tenant, whose bounds of time bound visible_at: the page reads the
// keys of the index by visible_at in both those bounds and the boundary of
// opts. It calls fn with the values of each event, in the order of
// StreamColumns and then receipt. It records the read of the keys of the
// index by visible_at that it touched.
func ScanScheduledPage(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, s catalog.StreamRef, rng StreamRange, opts StreamPageOptions, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, error) {
	id := s.ID
	rng.Index = catalog.IndexVisibleAt
	lower, upper, ok, err := rng.scheduledSpan(id)
	if err != nil || !ok {
		return PageScanResult{}, err
	}
	if bnd, has := opts.Boundary.Get(); has {
		b, err := streamkey.StreamSchedByTimeKey(id, rng.Tenant, bnd.At, bnd.Seq)
		if err != nil {
			return PageScanResult{}, err
		}
		// The keys of the index have one length, so the key right after b
		// is before the key of the next event.
		switch {
		case !opts.Reverse && bnd.Inclusive:
			lower = maxKey(lower, b)
		case !opts.Reverse:
			lower = maxKey(lower, codec.KeyAfter(b))
		case bnd.Inclusive:
			upper = minKey(upper, codec.KeyAfter(b))
		default:
			upper = minKey(upper, b)
		}
	}
	if bytes.Compare(lower, upper) >= 0 {
		return PageScanResult{}, nil
	}
	return scanEventPage(tx, acct, src, lower, upper, opts, &scheduledReader{tx: tx, acct: acct, id: id, kt: rng.Tenant, cols: s.Events.Columns}, fn)
}

// maxKey returns the later of the keys a and b, and minKey the earlier.
func maxKey(a, b []byte) []byte {
	if bytes.Compare(a, b) >= 0 {
		return a
	}
	return b
}

func minKey(a, b []byte) []byte {
	if bytes.Compare(a, b) <= 0 {
		return a
	}
	return b
}

// eventReader reads the event of each key of an index of the events of a
// Stream in two steps: the size of the event, which the scan bound of a page
// counts, and then the values of the event.
type eventReader interface {
	// size returns the size of the event of the key key with the value
	// value.
	size(key, value []byte) (int64, error)
	// values returns the values of the event of the last call of size.
	values() ([]types.Value, error)
}

// scanEventPage reads a page of the events whose keys are from lower up to
// upper, in the order of the keys, or in the reverse order when
// opts.Reverse is true. er reads the event of each key, and fn takes it, as
// ScanStreamPage says. It records the read of the keys that it touched
// through the source src.
func scanEventPage(tx source.EventScanSource, acct *account.Statement, src catalog.ReadSource, lower, upper []byte, opts StreamPageOptions, er eventReader, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, error) {
	limitBytes, hasLimit := opts.ScanLimit.resolve().Get()
	var (
		res     PageScanResult
		mode    = PageContinue
		scanned int
	)
	defer func() {
		acct.AddScanBytes(uint64(res.ScannedBytes))
	}()
	cs := NewClippedScan(tx, src, keyspace.Span{Start: lower, End: upper}, opts.Reverse)
	_, err := cs.Run(func(key, value []byte) error {
		if mode == PageLookahead {
			res.HasMore = true
			cs.Touch(key)
			return errPageStop
		}
		size, err := er.size(key, value)
		if err != nil {
			return err
		}
		if hasLimit && scanned > 0 && res.ScannedBytes+size > limitBytes {
			res.HasMore, res.CutOff = true, true
			return errPageStop
		}
		values, err := er.values()
		if err != nil {
			return err
		}
		scanned++
		res.ScannedBytes += size
		cs.Touch(key)
		res.LastScannedRow = values
		if mode, err = fn(values, int(size)); err != nil {
			return err
		}
		if mode == PageStop {
			return errPageStop
		}
		return nil
	})
	if err != nil {
		return PageScanResult{}, err
	}
	return res, nil
}

// visibleReader reads the visible events of the keys of the index by
// sequence number.
type visibleReader struct {
	tx   source.EventScanSource
	acct *account.Statement
	// cols are the columns of the EventSchema of the events.
	cols       []catalog.Column
	key, value []byte
	ref        streamkey.StreamBySeqValue
}

func (r *visibleReader) size(key, value []byte) (int64, error) {
	ref, err := streamkey.DecodeStreamBySeqValue(value)
	if err != nil {
		return 0, err
	}
	r.key, r.value, r.ref = key, value, ref
	return int64(ref.Size), nil
}

func (r *visibleReader) values() ([]types.Value, error) {
	data, err := r.tx.StreamEvent(r.key, uint64(r.ref.Pos))
	if err != nil {
		return nil, err
	}
	if err := r.acct.Pass(len(r.key) + len(r.value) + len(data)); err != nil {
		return nil, err
	}
	e, err := logentry.DecodeStreamEvent(data)
	if err != nil {
		return nil, err
	}
	return EventValues(e, r.cols)
}

// scheduledReader reads the scheduled events of the tenant kt of the Stream
// id, of the keys of an index of the scheduled events, whose values are the
// event IDs.
type scheduledReader struct {
	tx   source.EventScanSource
	acct *account.Statement
	id   ids.ObjectID
	kt   keyspace.Tenant
	// cols are the columns of the EventSchema of the events.
	cols []catalog.Column
	// byID, sched, and event are the key by event ID, its value, and the
	// event ID of the event of the last call of size.
	byID  []byte
	sched streamkey.StreamScheduled
	event [16]byte
}

func (r *scheduledReader) size(key, value []byte) (int64, error) {
	event, err := streamkey.DecodeStreamEventIDValue(value)
	if err != nil {
		return 0, err
	}
	byID, err := streamkey.StreamSchedByIDKey(r.id, r.kt, event)
	if err != nil {
		return 0, err
	}
	v, found, err := r.tx.Lookup(byID)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, fmt.Errorf("the key %x of an index of the scheduled events of the stream %d names the event %x, which has no key by event ID", key, r.id, event)
	}
	if err := r.acct.Pass(len(key) + len(value) + len(byID) + len(v)); err != nil {
		return 0, err
	}
	if r.sched, err = streamkey.DecodeStreamScheduled(v); err != nil {
		return 0, err
	}
	r.byID, r.event = byID, event
	return int64(r.sched.Size), nil
}

func (r *scheduledReader) values() ([]types.Value, error) {
	data, err := r.tx.StreamEvent(r.byID, uint64(r.sched.Pos))
	if err != nil {
		return nil, err
	}
	if err := r.acct.Pass(len(data)); err != nil {
		return nil, err
	}
	e, err := logentry.DecodeStreamEvent(data)
	if err != nil {
		return nil, err
	}
	e.Seq, e.EmittedAt, e.VisibleAt = r.sched.Seq, r.sched.EmittedAt, r.sched.VisibleAt
	receipt, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: r.id, EventID: r.event, Token: streamkey.NewReceiptToken(r.sched.Token), Tenant: r.kt})
	if err != nil {
		return nil, err
	}
	return EventValues(e, r.cols, types.StringValue(receipt))
}

// ScanScheduled calls fn with the values of each scheduled event of the
// Stream or the Queue s in the range r, through the source src, in the order
// of the keys of the index that r reads. The values are in the order of
// ScheduledSystemColumns, and then the columns of the events. It records
// the read of the range, and passes each event through acct. The events
// are those at the snapshot of the transaction: no EMIT and no CANCEL of
// the transaction is in them. A read of every tenant reads the index by
// visible_at of each tenant with scheduled events, and reads no event with
// no tenant.
func ScanScheduled(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, s catalog.StreamRef, r StreamRange, fn func(values []types.Value) error) error {
	id := s.ID
	if !r.Every {
		return scanScheduled(tx, src, acct, id, s.Events.Columns, r, fn)
	}
	owners := streamkey.StreamShardSchedSpan(id)
	return tx.Scan(src, owners.Start, owners.End, func(key, value []byte) error {
		if err := acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		kt, err := streamkey.DecodeStreamTenantPart(value)
		if err != nil || !kt.HasTenant() || r.Fenced.Fenced(kt) {
			return err
		}
		return scanScheduled(tx, src, acct, id, s.Events.Columns, StreamRange{Tenant: kt, Index: catalog.IndexVisibleAt}, fn)
	})
}

// scanScheduled calls fn with the values of each scheduled event of the
// Stream or the Queue id, whose events have the columns cols, in the range r
// of one tenant, as ScanScheduled does.
func scanScheduled(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, id ids.ObjectID, cols []catalog.Column, r StreamRange, fn func(values []types.Value) error) error {
	er := &scheduledReader{tx: tx, acct: acct, id: id, kt: r.Tenant, cols: cols}
	visit := func(key, value []byte) error {
		size, err := er.size(key, value)
		if err != nil {
			return err
		}
		values, err := er.values()
		if err != nil {
			return err
		}
		acct.AddScanBytes(uint64(size))
		return fn(values)
	}
	switch r.Index {
	case catalog.IndexEventName:
		key, err := streamkey.StreamSchedByNameKey(id, r.Tenant, r.Name)
		if err != nil {
			// A name or a tenant ID that a key cannot hold has no event.
			return nil
		}
		return tx.Scan(src, key, codec.KeyAfter(key), visit)
	case catalog.IndexEventID:
		key, err := streamkey.StreamSchedByIDKey(id, r.Tenant, r.EventID)
		if err != nil {
			return nil
		}
		return tx.Scan(src, key, codec.KeyAfter(key), func(key, _ []byte) error {
			return visit(key, streamkey.EncodeStreamEventIDValue(r.EventID))
		})
	case catalog.IndexEventSeq, catalog.IndexEmittedAt, catalog.IndexVisibleAt:
	}
	lower, upper, ok, err := r.scheduledSpan(id)
	if err != nil || !ok {
		return err
	}
	return tx.Scan(src, lower, upper, visit)
}

// scheduledSpan returns the keys of the index of the scheduled events of
// the Stream or the Queue id that the range r of one tenant reads: the
// index by sequence number between the bounds of seq, the index by
// emitted_at or by visible_at between the bounds of the time. ok is false
// when r holds no key: its tenant is no tenant ID that a key holds, or its
// bounds leave nothing.
func (r StreamRange) scheduledSpan(id ids.ObjectID) (lower, upper []byte, ok bool, err error) {
	switch r.Index {
	case catalog.IndexEmittedAt:
		whole, err := streamkey.StreamSchedByEmittedAtSpan(id, r.Tenant)
		if err != nil {
			return nil, nil, false, nil
		}
		return boundedSpan(whole, r.TimeLower, r.TimeUpper, func(at ids.EpochMicros) ([]byte, error) {
			return streamkey.StreamSchedByEmittedAtKey(id, r.Tenant, at, 0)
		})
	case catalog.IndexEventSeq:
		whole, err := streamkey.StreamSchedBySeqSpan(id, r.Tenant)
		if err != nil {
			return nil, nil, false, nil
		}
		return boundedSpan(whole, r.SeqLower, r.SeqUpper, func(seq ids.StreamSeq) ([]byte, error) {
			return streamkey.StreamSchedBySeqKey(id, r.Tenant, seq)
		})
	case catalog.IndexVisibleAt, catalog.IndexEventName, catalog.IndexEventID:
		whole, err := streamkey.StreamSchedByTimeSpan(id, r.Tenant)
		if err != nil {
			return nil, nil, false, nil
		}
		return boundedSpan(whole, r.TimeLower, r.TimeUpper, func(at ids.EpochMicros) ([]byte, error) {
			return streamkey.StreamSchedByTimeKey(id, r.Tenant, at, 0)
		})
	}
	return nil, nil, false, nil
}

// firstSeqFrom returns the sequence number of the first event of the tenant
// kt of the Stream id whose emitted_at is at or after t, in microseconds, or
// opt.None when no event is. It records the read of the keys of the index by
// emitted_at from t up to that event, or up to the end of the index.
func firstSeqFrom(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, id ids.ObjectID, kt keyspace.Tenant, t ids.EpochMicros) (opt.Val[ids.StreamSeq], error) {
	whole, err := streamkey.StreamByEmittedAtSpan(id, kt)
	if err != nil {
		// A tenant ID with the byte that ends a tenant ID in a key has no
		// event.
		return opt.None[ids.StreamSeq](), nil
	}
	start, err := streamkey.StreamByEmittedAtKey(id, kt, t, 0)
	if err != nil {
		return opt.None[ids.StreamSeq](), err
	}
	var seq opt.Val[ids.StreamSeq]
	end := whole.End
	err = tx.LookupRange(start, whole.End, func(key, value []byte) error {
		if err := acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		_, _, _, s, err := streamkey.DecodeStreamByEmittedAtKey(key)
		if err != nil {
			return err
		}
		seq, end = opt.Some(s), codec.KeyAfter(key)
		return errPageStop
	})
	if err != nil && !errors.Is(err, errPageStop) {
		return opt.None[ids.StreamSeq](), err
	}
	if err := tx.RecordReadRange(src, start, end); err != nil {
		return opt.None[ids.StreamSeq](), err
	}
	return seq, nil
}
