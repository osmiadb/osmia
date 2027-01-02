package access

import (
	"bytes"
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
// one tenant, the commit gives a later event a later sequence number and a
// stamp that is not earlier: the stamp does not go back, while the date
// _emitted_at may go back when the machine clock steps back. So the read
// narrows the range of seq with the monotonic stamps and the tenant's
// maximum async emit delay, skips events whose _emitted_at falls outside
// the time bounds, and records the corresponding read ranges on the index by
// emitted_at.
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
// number, and time bounds the emitted_at of the events of the same tenant.
// It maps the time bounds onto a sequence-number range using the monotonic
// stamps stored in StreamBySeqValue and the tenant's maximum async emit
// delay from StreamTenantStats, skips entries whose emitted_at falls outside
// time while counting skipped keys toward the scan bound, and records a read
// range on the index by emitted_at for the part that the lower time bound
// skips, and for the whole time range when reaching its upper end (or on the
// first page for DESC). On a reverse page with a boundary where the upper
// time bound lowers the scan end below the unclipped upper bound, the
// recorded sequence-number read range extends up to the unclipped upper bound.
func ScanStreamPage(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, s catalog.StreamRef, seq, time StreamRange, opts StreamPageOptions, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, error) {
	id := s.ID
	r := StreamRange{Tenant: seq.Tenant, SeqLower: seq.SeqLower, SeqUpper: seq.SeqUpper}
	lowerAt := func(v ids.StreamSeq) {
		if prev, has := r.SeqLower.Get(); !has || v > prev {
			r.SeqLower = opt.Some(v)
		}
	}
	minSeq := func(cur opt.Val[ids.StreamSeq], v ids.StreamSeq) opt.Val[ids.StreamSeq] {
		if prev, has := cur.Get(); has {
			return opt.Some(min(prev, v))
		}
		return opt.Some(v)
	}
	upperAt := func(v ids.StreamSeq) {
		r.SeqUpper = minSeq(r.SeqUpper, v)
	}
	hasTime := time.TimeLower.IsSome() || time.TimeUpper.IsSome()
	if lo, hasLo := time.TimeLower.Get(); hasLo {
		if hi, hasHi := time.TimeUpper.Get(); hasHi && lo >= hi {
			return PageScanResult{}, nil
		}
	}
	var emittedLower, emittedUpper []byte
	if hasTime {
		emittedWhole, err := streamkey.StreamByEmittedAtSpan(id, seq.Tenant)
		if err != nil {
			return PageScanResult{}, nil
		}
		emittedLower, emittedUpper = emittedWhole.Start, emittedWhole.End
		if lo, has := time.TimeLower.Get(); has {
			emittedLower, err = streamkey.StreamByEmittedAtKey(id, seq.Tenant, lo, 0)
			if err != nil {
				return PageScanResult{}, err
			}
		}
		if hi, has := time.TimeUpper.Get(); has {
			emittedUpper, err = streamkey.StreamByEmittedAtKey(id, seq.Tenant, hi, 0)
			if err != nil {
				return PageScanResult{}, err
			}
		}
	}
	recordEmittedRead := func(reachedUpper bool) error {
		if !hasTime || !reachedUpper || bytes.Compare(emittedLower, emittedUpper) >= 0 {
			return nil
		}
		return tx.RecordReadRange(src, emittedLower, emittedUpper)
	}
	callerLower, callerUpper := r.SeqLower, r.SeqUpper
	if lo, has := time.TimeLower.Get(); has {
		firstOpt, err := firstSeqFrom(tx, acct, id, seq.Tenant, ids.Stamp(lo))
		if err != nil {
			return PageScanResult{}, err
		}
		first, found := firstOpt.Get()
		if !found {
			return PageScanResult{}, recordEmittedRead(true)
		}
		v := first.seq
		if prevLower, hadCaller := callerLower.Get(); !hadCaller || v > prevLower {
			// Record the skipped part on the index by emitted_at, so a
			// scheduled event with _emitted_at >= lo promoting before v
			// conflicts even when this page does not reach the upper bound.
			// Such an event has emitted_at <= its stamp <= the stamp of v. An
			// event with _emitted_at < lo is outside the recorded keys.
			if bnd, hasBnd := opts.Boundary.Get(); opts.Reverse || !hasBnd || bnd.Seq < v {
				k, err := streamkey.StreamByEmittedAtKey(id, seq.Tenant, first.stamp.EpochMicros(), v)
				if err != nil {
					return PageScanResult{}, err
				}
				if end := minKey(codec.KeyAfter(k), emittedUpper); bytes.Compare(emittedLower, end) < 0 {
					if err := tx.RecordReadRange(src, emittedLower, end); err != nil {
						return PageScanResult{}, err
					}
				}
			}
		}
		lowerAt(v)
	}
	if hi, has := time.TimeUpper.Get(); has {
		statsKey, err := streamkey.StreamTenantStatsKey(id, seq.Tenant)
		if err != nil {
			return PageScanResult{}, nil
		}
		rawStats, found, err := tx.Lookup(statsKey)
		if err != nil {
			return PageScanResult{}, err
		}
		var maxDelay ids.DurationMicros
		if found {
			if err := acct.Pass(len(statsKey) + len(rawStats)); err != nil {
				return PageScanResult{}, err
			}
			st, err := streamkey.DecodeStreamTenantStats(rawStats)
			if err != nil {
				return PageScanResult{}, err
			}
			maxDelay = st.MaxEmitDelay
		}
		if hiStamp, ok := hi.StampAfter(maxDelay); ok {
			firstOpt, err := firstSeqFrom(tx, acct, id, seq.Tenant, hiStamp)
			if err != nil {
				return PageScanResult{}, err
			}
			if first, found := firstOpt.Get(); found {
				upperAt(first.seq)
			}
		}
	}
	var unclippedUpper opt.Val[ids.StreamSeq]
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
			unclippedUpper = minSeq(callerUpper, b)
			upperAt(b)
		case b != math.MaxUint64:
			unclippedUpper = minSeq(callerUpper, b+1)
			upperAt(b + 1)
		default:
			unclippedUpper = callerUpper
		}
	}
	lower, upper, ok, err := r.span(id)
	if err != nil {
		return PageScanResult{}, err
	}
	if !ok {
		return PageScanResult{}, recordEmittedRead(true)
	}
	var recordUpper opt.Val[[]byte]
	if opts.Reverse && opts.Boundary.IsSome() && r.SeqUpper.IsSome() {
		// TimeUpper can lower the scan end below the unclipped upper bound
		// (the token boundary clamped to seq.SeqUpper). Keep the recorded
		// StreamBySeq range anchored at the unclipped upper bound so a
		// concurrent event in the clipped tail conflicts with this page
		// without widening to events at or past the boundary.
		gap := StreamRange{Tenant: seq.Tenant, SeqLower: r.SeqUpper, SeqUpper: unclippedUpper}
		if _, gapUpper, hasGap, err := gap.span(id); err != nil {
			return PageScanResult{}, err
		} else if hasGap {
			recordUpper = opt.Some(gapUpper)
		}
	}
	tenantPos, tenantValue, err := eventTenantColumn(s.Events, "stream", s.ID, seq.Tenant)
	if err != nil {
		return PageScanResult{}, err
	}
	vr := &visibleReader{
		tx:          tx,
		acct:        acct,
		cols:        s.Events.Columns,
		tenantPos:   tenantPos,
		tenantValue: tenantValue,
		timeLower:   time.TimeLower,
		timeUpper:   time.TimeUpper,
	}
	res, mode, err := scanEventPageRecorded(tx, acct, src, lower, upper, opts, recordUpper, vr, fn)
	if err != nil {
		return res, err
	}
	reachedUpper := (opts.Reverse && !opts.Boundary.IsSome()) || (!opts.Reverse && !res.HasMore && !res.CutOff && mode != PageStop)
	if err := recordEmittedRead(reachedUpper); err != nil {
		return res, err
	}
	return res, nil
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
	res, _, err := scanEventPage(tx, acct, src, lower, upper, opts, &scheduledReader{tx: tx, acct: acct, id: id, kt: rng.Tenant, cols: s.Events.Columns}, fn)
	return res, err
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
	// checkSkip inspects key and value without fetching the event body. When
	// skip is true, it returns the index entry size and a builder for the
	// cursor row after accounting its bytes.
	checkSkip(key, value []byte) (size int64, buildRow func() ([]types.Value, error), skip bool, err error)
	// size returns the size that the page scan bound counts for the key and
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
func scanEventPage(tx source.EventScanSource, acct *account.Statement, src catalog.ReadSource, lower, upper []byte, opts StreamPageOptions, er eventReader, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, PageAction, error) {
	return scanEventPageRecorded(tx, acct, src, lower, upper, opts, opt.None[[]byte](), er, fn)
}

// scanEventPageRecorded reads a page like scanEventPage. For reverse scans,
// it extends the recorded upper end to recordUpper when set and past upper;
// recordUpper is ignored for forward scans.
func scanEventPageRecorded(tx source.EventScanSource, acct *account.Statement, src catalog.ReadSource, lower, upper []byte, opts StreamPageOptions, recordUpper opt.Val[[]byte], er eventReader, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, PageAction, error) {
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
	stopped, err := cs.Walk(func(key, value []byte) error {
		skipSize, buildRow, skip, err := er.checkSkip(key, value)
		if err != nil {
			return err
		}
		if mode == PageLookahead && !skip {
			res.HasMore = true
			cs.Touch(key)
			return errPageStop
		}
		if skip {
			if hasLimit && scanned > 0 && res.ScannedBytes+skipSize > limitBytes {
				res.HasMore, res.CutOff = true, true
				return errPageStop
			}
			values, err := buildRow()
			if err != nil {
				return err
			}
			scanned++
			res.ScannedBytes += skipSize
			cs.Touch(key)
			res.LastScannedRow = values
			return nil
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
		return res, mode, err
	}
	if end, has := recordUpper.Get(); opts.Reverse && has && bytes.Compare(end, upper) > 0 {
		recLower := lower
		if stopped {
			if l, _, ok := cs.StoppedBounds(); ok {
				recLower = l
			} else {
				recLower = upper
			}
		}
		err = tx.RecordReadRange(src, recLower, end)
	} else {
		err = cs.Record(stopped)
	}
	if err != nil {
		return res, mode, err
	}
	return res, mode, nil
}

// visibleReader reads the visible events of the keys of the index by
// sequence number.
type visibleReader struct {
	tx   source.EventScanSource
	acct *account.Statement
	// cols are the columns of the EventSchema of the events.
	cols        []catalog.Column
	tenantPos   int
	tenantValue types.Value
	timeLower   opt.Val[ids.EpochMicros]
	timeUpper   opt.Val[ids.EpochMicros]
	key, value  []byte
	ref         streamkey.StreamBySeqValue
}

func (r *visibleReader) checkSkip(key, value []byte) (int64, func() ([]types.Value, error), bool, error) {
	ref, err := streamkey.DecodeStreamBySeqValue(value)
	if err != nil {
		return 0, nil, false, err
	}
	r.key, r.value, r.ref = key, value, ref
	if lo, has := r.timeLower.Get(); has && ref.EmittedAt < lo {
		return int64(len(key) + len(value)), r.skippedRow, true, nil
	}
	if hi, has := r.timeUpper.Get(); has && ref.EmittedAt >= hi {
		return int64(len(key) + len(value)), r.skippedRow, true, nil
	}
	return 0, nil, false, nil
}

func (r *visibleReader) size(_, _ []byte) (int64, error) {
	return int64(r.ref.Size), nil
}

func (r *visibleReader) skippedRow() ([]types.Value, error) {
	if err := r.acct.Pass(len(r.key) + len(r.value)); err != nil {
		return nil, err
	}
	_, _, seq, err := streamkey.DecodeStreamBySeqKey(r.key)
	if err != nil {
		return nil, err
	}
	values := make([]types.Value, catalog.EventSystemColumnCount+len(r.cols))
	values[catalog.SeqColumn] = types.Uint64Value(uint64(seq))
	if r.tenantPos >= 0 {
		values[catalog.EventSystemColumnCount+r.tenantPos] = r.tenantValue
	}
	return values, nil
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

func (*scheduledReader) checkSkip(_, _ []byte) (int64, func() ([]types.Value, error), bool, error) {
	return 0, nil, false, nil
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

// seqStamp is the sequence number of an event and the stamp in its
// StreamBySeqValue.
type seqStamp struct {
	seq   ids.StreamSeq
	stamp ids.Stamp
}

// firstSeqFrom returns the first visible event of the tenant kt of the Stream
// id whose StreamBySeqValue stamp is at or after target, or opt.None when no
// event is. Stamps in StreamBySeqValue are non-decreasing along _seq, so it
// binary searches over StreamBySeqSpan.
func firstSeqFrom(tx source.EventScanSource, acct *account.Statement, id ids.ObjectID, kt keyspace.Tenant, target ids.Stamp) (opt.Val[seqStamp], error) {
	whole, err := streamkey.StreamBySeqSpan(id, kt)
	if err != nil {
		// A tenant ID with the byte that ends a tenant ID in a key has no
		// event.
		return opt.None[seqStamp](), nil
	}
	return firstBySeqFrom(
		tx, acct, whole,
		func(seq ids.StreamSeq) ([]byte, error) { return streamkey.StreamBySeqKey(id, kt, seq) },
		func(key, value []byte) (ids.StreamSeq, ids.Stamp, error) {
			_, _, s, err := streamkey.DecodeStreamBySeqKey(key)
			if err != nil {
				return 0, 0, err
			}
			v, err := streamkey.DecodeStreamBySeqValue(value)
			if err != nil {
				return 0, 0, err
			}
			return s, v.Stamp, nil
		},
		target,
	)
}

// firstBySeqFrom binary searches over whole for the first entry whose monotonic
// stamp is at or after target.
func firstBySeqFrom(
	tx source.EventScanSource,
	acct *account.Statement,
	whole keyspace.Span,
	keyAt func(ids.StreamSeq) ([]byte, error),
	decode func(key, value []byte) (ids.StreamSeq, ids.Stamp, error),
	target ids.Stamp,
) (opt.Val[seqStamp], error) {
	lookupEdge := func(reverse bool, loKey, hiKey []byte) (ids.StreamSeq, ids.Stamp, bool, error) {
		var (
			key, value []byte
			found      bool
			err        error
		)
		if reverse {
			key, value, found, err = tx.LookupLast(loKey, hiKey)
		} else {
			key, value, found, err = tx.LookupFirst(loKey, hiKey)
		}
		if err != nil || !found {
			return 0, 0, false, err
		}
		if err := acct.Pass(len(key) + len(value)); err != nil {
			return 0, 0, false, err
		}
		s, st, err := decode(key, value)
		if err != nil {
			return 0, 0, false, err
		}
		return s, st, true, nil
	}
	lookupFirst := func(loKey, hiKey []byte) (ids.StreamSeq, ids.Stamp, bool, error) {
		return lookupEdge(false, loKey, hiKey)
	}
	lookupLast := func(loKey, hiKey []byte) (ids.StreamSeq, ids.Stamp, bool, error) {
		return lookupEdge(true, loKey, hiKey)
	}

	loSeq, loStamp, ok, err := lookupFirst(whole.Start, whole.End)
	if err != nil || !ok {
		return opt.None[seqStamp](), err
	}
	if loStamp >= target {
		return opt.Some(seqStamp{seq: loSeq, stamp: loStamp}), nil
	}
	hiSeq, hiStamp, ok, err := lookupLast(whole.Start, whole.End)
	if err != nil || !ok {
		return opt.None[seqStamp](), err
	}
	if hiStamp < target {
		return opt.None[seqStamp](), nil
	}
	ans, searchHi := seqStamp{seq: hiSeq, stamp: hiStamp}, hiSeq
	for searchHi-loSeq > 1 {
		mid := loSeq + (searchHi-loSeq)/2
		midKey, err := keyAt(mid)
		if err != nil {
			return opt.None[seqStamp](), err
		}
		hiKey, err := keyAt(searchHi)
		if err != nil {
			return opt.None[seqStamp](), err
		}
		kSeq, kStamp, found, err := lookupFirst(midKey, hiKey)
		if err != nil {
			return opt.None[seqStamp](), err
		}
		switch {
		case !found:
			searchHi = mid
		case kStamp >= target:
			ans = seqStamp{seq: kSeq, stamp: kStamp}
			searchHi = mid
		default:
			loSeq = kSeq
		}
	}
	return opt.Some(ans), nil
}
