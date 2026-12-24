package access

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// Completed events (key kind 0x26) store payload-free terminal metadata for a
// Consumer, Queue, or Schedule on each shard:
//
//   - 0x02: primary record keyed by event_id (16B) -> CompletedRecord;
//   - 0x03: secondary index keyed by (completed_at (8B), event_id (16B)) -> empty.
//
// Shard-local metadata keys (0x00, 0x10, 0x11) sit under NoTenantMarker
// (0xff 0xfe), which sorts after every tenant prefix.
//
// ScanCompleted reads either the single 0x02 record for CompletedPointRange or
// the 0x03 time index (in forward or reverse order) for CompletedTimeRange,
// looking up each 0x02 record to build the eight fixed system columns plus the
// trailing TENANT KEY column on TENANT KEY targets.
//
// ScanCompleted records zero OCC reads: completed_events() is a bounded ring
// buffer readable only from Query and read_only = true transactions. It charges
// exact primary-record bytes (consumerkey.CompletedRecordBytes) through
// acct.AddScanBytes on every exit path, including mid-scan errors.

// CompletedOwner identifies the Consumer, Queue, or Schedule whose completed
// event records ScanCompleted reads.
type CompletedOwner struct {
	ID     catalog.ObjectID
	Events *catalog.EventSchema
}

// CompletedRange narrows ScanCompleted within each tenant.
// The set is closed: CompletedTimeRange and CompletedPointRange.
type CompletedRange interface {
	completedRange()
	fenced() FencedSet
}

// CompletedTimeRange traverses the 0x03 secondary index in
// (_completed_at, _event_id) order. TimeLower is inclusive and TimeUpper is
// exclusive.
type CompletedTimeRange struct {
	TimeLower, TimeUpper opt.Val[ids.EpochMicros]
	// Fenced holds the tenants excluded from a CROSS TENANT scan.
	Fenced FencedSet
}

func (CompletedTimeRange) completedRange()     {}
func (r CompletedTimeRange) fenced() FencedSet { return r.Fenced }

// CompletedPointRange performs a single 0x02 primary-record lookup by EventID.
// TimeLower (inclusive) and TimeUpper (exclusive) filter the matched record.
type CompletedPointRange struct {
	EventID              [16]byte
	TimeLower, TimeUpper opt.Val[ids.EpochMicros]
	// Fenced holds the tenants excluded from a CROSS TENANT scan.
	Fenced FencedSet
}

func (CompletedPointRange) completedRange()     {}
func (r CompletedPointRange) fenced() FencedSet { return r.Fenced }

func (r CompletedPointRange) timeIn(at ids.EpochMicros) bool {
	lo, hasLo := r.TimeLower.Get()
	hi, hasHi := r.TimeUpper.Get()
	return (!hasLo || at >= lo) && (!hasHi || at < hi)
}

// CompletedBoundary is the page-token boundary of a key-ordered
// completed_events() scan in (_completed_at, _event_id) order.
type CompletedBoundary struct {
	At        ids.EpochMicros
	ID        [16]byte
	Inclusive bool
}

// CompletedPageOptions configures ScanCompleted pagination and direction.
type CompletedPageOptions struct {
	Reverse   bool
	Boundary  opt.Val[CompletedBoundary]
	Paged     bool
	ScanLimit PageScanLimit
}

// ScanCompleted reads completed event records for o across the tenant kt (or
// every non-fenced tenant when every is true, excluding NoTenant). It records
// zero OCC reads, passes read bytes through acct.Pass, and adds exact 0x02
// record bytes (consumerkey.CompletedRecordBytes) via acct.AddScanBytes even
// when fn or an underlying lookup returns an error.
func ScanCompleted(tx source.EventScanSource, acct *account.Statement, o CompletedOwner, every bool, kt keyspace.Tenant, rng CompletedRange, opts CompletedPageOptions, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, error) {
	if rng == nil {
		return PageScanResult{}, errors.New("completed_events scan requires a CompletedTimeRange or CompletedPointRange")
	}
	var limit opt.Val[int64]
	if opts.Paged {
		limit = opts.ScanLimit.resolve()
	}
	p := &completedPage{limit: limit, mode: PageContinue}
	defer func() {
		acct.AddScanBytes(uint64(p.res.ScannedBytes))
	}()
	if !every {
		err := p.tenant(tx, acct, o, kt, rng, opts, fn)
		if errors.Is(err, errPageStop) {
			err = nil
		}
		return p.res, err
	}
	whole := consumerkey.CompletedEventGroupSpan(o.ID)
	end, err := consumerkey.CompletedEventPrefix(o.ID, keyspace.NoTenant())
	if err != nil {
		return p.res, err
	}
	for from := whole.Start; bytes.Compare(from, end) < 0; {
		var next []byte
		err := tx.LookupRange(from, end, func(key, _ []byte) error {
			next = bytes.Clone(key)
			return errPageStop
		})
		if err != nil && !errors.Is(err, errPageStop) {
			return p.res, err
		}
		if next == nil {
			break
		}
		_, t, _, err := consumerkey.DecodeCompletedEventPrefix(next)
		if err != nil {
			return p.res, err
		}
		span, err := consumerkey.CompletedEventSpan(o.ID, t.Scope())
		if err != nil {
			return p.res, err
		}
		if rng.fenced().Fenced(t) {
			from = span.End
			continue
		}
		if err := p.tenant(tx, acct, o, t, rng, opts, fn); err != nil {
			if errors.Is(err, errPageStop) {
				break
			}
			return p.res, err
		}
		from = span.End
	}
	return p.res, nil
}

type completedPage struct {
	limit   opt.Val[int64]
	mode    PageAction
	scanned int
	res     PageScanResult
}

func (p *completedPage) tenant(tx source.EventScanSource, acct *account.Statement, o CompletedOwner, kt keyspace.Tenant, rng CompletedRange, opts CompletedPageOptions, fn func(values []types.Value, size int) (PageAction, error)) error {
	tenantVal, hasTenantCol, err := completedTenantValue(o, kt)
	if err != nil {
		return err
	}
	switch r := rng.(type) {
	case CompletedPointRange:
		return p.byEventID(tx, acct, o, kt, r, tenantVal, hasTenantCol, fn)
	case CompletedTimeRange:
		return p.byTime(tx, acct, o, kt, r, opts, tenantVal, hasTenantCol, fn)
	default:
		return fmt.Errorf("completed_events scan received unexpected range type %T", rng)
	}
}

func (p *completedPage) byTime(tx source.EventScanSource, acct *account.Statement, o CompletedOwner, kt keyspace.Tenant, rng CompletedTimeRange, opts CompletedPageOptions, tenantVal types.Value, hasTenantCol bool, fn func(values []types.Value, size int) (PageAction, error)) error {
	lower, upper, err := completedTimeBounds(o.ID, kt, rng, opts)
	if err != nil || bytes.Compare(lower, upper) >= 0 {
		return err
	}
	visit := func(timeKey, timeVal []byte) error {
		if p.mode == PageLookahead {
			p.res.HasMore = true
			return errPageStop
		}
		if err := acct.Pass(len(timeKey) + len(timeVal)); err != nil {
			return err
		}
		_, _, _, eventID, err := consumerkey.DecodeCompletedByTimeKey(timeKey)
		if err != nil {
			return err
		}
		return p.visitTimeRecord(tx, acct, o, kt, eventID, tenantVal, hasTenantCol, fn)
	}
	if opts.Reverse {
		return tx.LookupRangeReverse(lower, upper, visit)
	}
	return tx.LookupRange(lower, upper, visit)
}

func (p *completedPage) byEventID(tx source.EventScanSource, acct *account.Statement, o CompletedOwner, kt keyspace.Tenant, rng CompletedPointRange, tenantVal types.Value, hasTenantCol bool, fn func(values []types.Value, size int) (PageAction, error)) error {
	recKey, err := consumerkey.CompletedRecordKey(o.ID, kt, rng.EventID)
	if err != nil {
		// A tenant ID with the terminator byte has no completed record.
		return nil
	}
	raw, found, err := tx.Lookup(recKey)
	if err != nil || !found {
		return err
	}
	recVal, size, err := p.passRecordBytes(acct, recKey, raw)
	if err != nil {
		return err
	}
	rec, err := consumerkey.DecodeCompletedRecord(recVal)
	if err != nil {
		return err
	}
	p.scanned++
	p.res.ScannedBytes += size
	if !rng.timeIn(rec.CompletedAt) {
		return nil
	}
	return p.emitRecord(rng.EventID, rec, size, tenantVal, hasTenantCol, fn)
}

func (p *completedPage) visitTimeRecord(tx source.EventScanSource, acct *account.Statement, o CompletedOwner, kt keyspace.Tenant, eventID [16]byte, tenantVal types.Value, hasTenantCol bool, fn func(values []types.Value, size int) (PageAction, error)) error {
	recKey, err := consumerkey.CompletedRecordKey(o.ID, kt, eventID)
	if err != nil {
		// A tenant ID with the terminator byte has no completed record.
		return nil
	}
	raw, found, err := tx.Lookup(recKey)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("the completed_event time index of object %d names event %x, which has no primary 0x02 record", o.ID, eventID)
	}
	recVal, size, err := p.passRecordBytes(acct, recKey, raw)
	if err != nil {
		return err
	}
	if limitBytes, hasLimit := p.limit.Get(); hasLimit && p.scanned > 0 && p.res.ScannedBytes+size > limitBytes {
		p.res.HasMore, p.res.CutOff = true, true
		return errPageStop
	}
	rec, err := consumerkey.DecodeCompletedRecord(recVal)
	if err != nil {
		return err
	}
	p.scanned++
	p.res.ScannedBytes += size
	return p.emitRecord(eventID, rec, size, tenantVal, hasTenantCol, fn)
}

func (p *completedPage) passRecordBytes(acct *account.Statement, recKey, raw []byte) ([]byte, int64, error) {
	recVal := bytes.Clone(raw)
	if err := acct.Pass(len(recKey) + len(recVal)); err != nil {
		return nil, 0, err
	}
	recBytes, err := consumerkey.CompletedRecordBytes(recKey, recVal)
	if err != nil {
		return nil, 0, err
	}
	return recVal, int64(recBytes), nil
}

func (p *completedPage) emitRecord(eventID [16]byte, rec consumerkey.CompletedRecord, size int64, tenantVal types.Value, hasTenantCol bool, fn func(values []types.Value, size int) (PageAction, error)) error {
	values, err := completedValues(eventID, rec, tenantVal, hasTenantCol)
	if err != nil {
		return err
	}
	p.res.LastScannedRow = values
	var errFn error
	if p.mode, errFn = fn(values, int(size)); errFn != nil {
		return errFn
	}
	if p.mode == PageStop {
		return errPageStop
	}
	return nil
}

func completedTimeBounds(id ids.ObjectID, kt keyspace.Tenant, rng CompletedTimeRange, opts CompletedPageOptions) (lower, upper []byte, err error) {
	whole, err := consumerkey.CompletedByTimeSpan(id, kt)
	if err != nil {
		// A tenant ID with the terminator byte has no completed record.
		return nil, nil, nil
	}
	lower, upper = whole.Start, whole.End
	if lo, has := rng.TimeLower.Get(); has {
		if lower, err = consumerkey.CompletedByTimeKey(id, kt, lo, [16]byte{}); err != nil {
			return nil, nil, err
		}
	}
	if hi, has := rng.TimeUpper.Get(); has {
		if upper, err = consumerkey.CompletedByTimeKey(id, kt, hi, [16]byte{}); err != nil {
			return nil, nil, err
		}
	}
	if bnd, has := opts.Boundary.Get(); has {
		at, err := consumerkey.CompletedByTimeKey(id, kt, bnd.At, bnd.ID)
		if err != nil {
			return nil, nil, err
		}
		// All 0x03 keys for one (objectID, tenant) share one byte length, so
		// KeyAfter(at) sits immediately before the next entry.
		switch {
		case !opts.Reverse && bnd.Inclusive:
			lower = maxKey(lower, at)
		case !opts.Reverse:
			lower = maxKey(lower, codec.KeyAfter(at))
		case bnd.Inclusive:
			upper = minKey(upper, codec.KeyAfter(at))
		default:
			upper = minKey(upper, at)
		}
	}
	return lower, upper, nil
}

func completedTenantValue(o CompletedOwner, kt keyspace.Tenant) (types.Value, bool, error) {
	id, ok := kt.ID()
	if !ok || o.Events == nil || !o.Events.HasTenant() {
		return types.Value{}, false, nil
	}
	pos, found := o.Events.ColumnIndex(o.Events.TenantColumn)
	if !found {
		return types.Value{}, false, fmt.Errorf("completed_events object %d references missing tenant column ID %d", o.ID, o.Events.TenantColumn)
	}
	c := o.Events.Columns[pos]
	k, err := tenant.Parse(kt.TypeID(), id, "the tenant of a completed_event key")
	v, ok := k.Value(c.Type.ValueType().Kind())
	if err != nil || !ok {
		return types.Value{}, false, fmt.Errorf("completed_events object %d tenant key does not match column %q of type %s", o.ID, c.Name, c.Type)
	}
	return v, true, nil
}

func completedValues(eventID [16]byte, rec consumerkey.CompletedRecord, tenantVal types.Value, hasTenantCol bool) ([]types.Value, error) {
	at, ok := timeval.TimestampFromMicros(int64(rec.CompletedAt))
	if !ok {
		return nil, fmt.Errorf("completed_event %x completed at %d microseconds, outside TIMESTAMP range", eventID, rec.CompletedAt)
	}
	if !rec.Outcome.Valid() {
		return nil, fmt.Errorf("completed_event %x has invalid outcome %d", eventID, rec.Outcome)
	}
	width := catalog.CompletedSystemColumnCount
	if hasTenantCol {
		width++
	}
	values := make([]types.Value, width)
	values[catalog.EventIDColumn] = types.UUIDValue(eventID)
	values[catalog.SeqColumn] = types.Uint64Value(uint64(rec.Seq))
	values[catalog.CompletedAtColumn] = types.TimestampValue(at)
	values[catalog.CompletedOutcomeColumn] = types.StringValue(rec.Outcome.String())
	values[catalog.CompletedDeliverCountColumn] = types.Uint64Value(rec.DeliverCount)
	values[catalog.CompletedDeferCountColumn] = types.Uint64Value(rec.DeferCount)
	values[catalog.CompletedRedriveCountColumn] = types.Uint64Value(rec.RedriveCount)
	values[catalog.CompletedLastErrorColumn] = optionalValue(rec.LastError)
	if hasTenantCol {
		values[catalog.CompletedSystemColumnCount] = tenantVal
	}
	return values, nil
}
