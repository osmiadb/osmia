package access

import (
	"bytes"
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ScanEventLogPage reads a page of committed EVENT records in _seq order over
// EventBySeq (0x2e/0x01). It maps _emitted_at [timeLower, timeUpper) bounds onto
// _seq via binary search over monotonic EventBySeqValue.Stamp widened by
// EventTenantStats.MaxStampLead, skips out-of-range EmittedAt entries without
// reading segment payloads while charging skipped index bytes to the page scan
// limit, records corresponding EventByEmittedAt read ranges, and anchors the
// recorded EventBySeq upper bound at unclippedUpper on reverse boundary pages
// when TimeUpper clips r.SeqUpper below the caller/token upper bound.
func ScanEventLogPage(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, ev catalog.EventRef, seq, time EventLogRange, opts StreamPageOptions, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, error) {
	id := ev.ID
	r := EventLogRange{Tenant: seq.Tenant, SeqLower: seq.SeqLower, SeqUpper: seq.SeqUpper}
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
		emittedWhole, err := eventkey.EventByEmittedAtSpan(id, seq.Tenant)
		if err != nil {
			return PageScanResult{}, nil
		}
		emittedLower, emittedUpper = emittedWhole.Start, emittedWhole.End
		if lo, has := time.TimeLower.Get(); has {
			emittedLower, err = eventkey.EventByEmittedAtKey(id, seq.Tenant, lo, 0)
			if err != nil {
				return PageScanResult{}, err
			}
		}
		if hi, has := time.TimeUpper.Get(); has {
			emittedUpper, err = eventkey.EventByEmittedAtKey(id, seq.Tenant, hi, 0)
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
		firstOpt, err := firstEventSeqFrom(tx, acct, id, seq.Tenant, ids.Stamp(lo))
		if err != nil {
			return PageScanResult{}, err
		}
		first, found := firstOpt.Get()
		if !found {
			return PageScanResult{}, recordEmittedRead(true)
		}
		v := first.seq
		if prevLower, hadCaller := callerLower.Get(); !hadCaller || v > prevLower {
			if bnd, hasBnd := opts.Boundary.Get(); opts.Reverse || !hasBnd || bnd.Seq < v {
				k, err := eventkey.EventByEmittedAtKey(id, seq.Tenant, first.stamp.EpochMicros(), v)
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
		statsKey, err := eventkey.EventTenantStatsKey(id, seq.Tenant)
		if err != nil {
			return PageScanResult{}, nil
		}
		rawStats, found, err := tx.Lookup(statsKey)
		if err != nil {
			return PageScanResult{}, err
		}
		var maxLead ids.DurationMicros
		if found {
			if err := acct.Pass(len(statsKey) + len(rawStats)); err != nil {
				return PageScanResult{}, err
			}
			st, err := eventkey.DecodeEventTenantStats(rawStats)
			if err != nil {
				return PageScanResult{}, err
			}
			maxLead = st.MaxStampLead
		}
		if hiStamp, ok := hi.StampAfter(maxLead); ok {
			firstOpt, err := firstEventSeqFrom(tx, acct, id, seq.Tenant, hiStamp)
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
		gap := EventLogRange{Tenant: seq.Tenant, SeqLower: r.SeqUpper, SeqUpper: unclippedUpper}
		if _, gapUpper, hasGap, err := gap.span(id); err != nil {
			return PageScanResult{}, err
		} else if hasGap {
			recordUpper = opt.Some(gapUpper)
		}
	}
	tenantCol := catalog.ColumnID(0)
	if spec, has := ev.Def.TenantKey.Get(); has {
		tenantCol = spec.Column
	}
	tenantPos, tenantValue, err := tenantColumnValue(ev.Def.Columns, tenantCol, ev.Def.HasTenant(), "event", id, seq.Tenant)
	if err != nil {
		return PageScanResult{}, err
	}
	vr := &eventLogVisibleReader{
		tx:          tx,
		acct:        acct,
		id:          id,
		cols:        ev.Def.Columns,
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

type eventLogVisibleReader struct {
	tx          source.EventScanSource
	acct        *account.Statement
	id          ids.ObjectID
	cols        []catalog.Column
	tenantPos   int
	tenantValue types.Value
	timeLower   opt.Val[ids.EpochMicros]
	timeUpper   opt.Val[ids.EpochMicros]
	key, value  []byte
	ref         eventkey.EventBySeqValue
}

func (r *eventLogVisibleReader) checkSkip(key, value []byte) (int64, func() ([]types.Value, error), bool, error) {
	ref, err := eventkey.DecodeEventBySeqValue(value)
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

func (r *eventLogVisibleReader) size(_, _ []byte) (int64, error) {
	return int64(r.ref.Size), nil
}

func (r *eventLogVisibleReader) skippedRow() ([]types.Value, error) {
	if err := r.acct.Pass(len(r.key) + len(r.value)); err != nil {
		return nil, err
	}
	_, _, seq, err := eventkey.DecodeEventBySeqKey(r.key)
	if err != nil {
		return nil, err
	}
	values := make([]types.Value, catalog.EventLogSystemColumnCount+len(r.cols))
	values[catalog.EventLogSeqColumn] = types.Uint64Value(uint64(seq))
	if r.tenantPos >= 0 {
		values[catalog.EventLogSystemColumnCount+r.tenantPos] = r.tenantValue
	}
	return values, nil
}

func (r *eventLogVisibleReader) values() ([]types.Value, error) {
	data, err := r.tx.StreamEventAt(logentry.StreamID(r.id), r.key, uint64(r.ref.Pos))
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
	return EventLogValues(e, r.cols)
}

func firstEventSeqFrom(tx source.EventScanSource, acct *account.Statement, id ids.ObjectID, kt keyspace.Tenant, target ids.Stamp) (opt.Val[seqStamp], error) {
	whole, err := eventkey.EventBySeqSpan(id, kt)
	if err != nil {
		return opt.None[seqStamp](), nil
	}
	return firstBySeqFrom(
		tx, acct, whole,
		func(seq ids.StreamSeq) ([]byte, error) { return eventkey.EventBySeqKey(id, kt, seq) },
		func(key, value []byte) (ids.StreamSeq, ids.Stamp, error) {
			_, _, s, err := eventkey.DecodeEventBySeqKey(key)
			if err != nil {
				return 0, 0, err
			}
			v, err := eventkey.DecodeEventBySeqValue(value)
			if err != nil {
				return 0, 0, err
			}
			return s, v.Stamp, nil
		},
		target,
	)
}
