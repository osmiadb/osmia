package access

import (
	"bytes"
	"errors"
	"math"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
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
// The bytes of a page that the scan bound counts are the bytes of the
// payload and of the headers of each event, as the index by sequence number
// holds them: the size of the event that the limits of a Stream count.

// StreamPageOptions configures ScanStreamPage.
type StreamPageOptions struct {
	// Reverse reads the events from the last sequence number to the first.
	Reverse bool
	// HasBoundary is true when a page token gives the boundary of the page:
	// the sequence number Boundary. The page starts after the boundary in
	// the order of the read, or at it when Inclusive is true.
	HasBoundary bool
	Boundary    uint64
	Inclusive   bool
	// ScanLimit overrides PageScanMaxBytes when positive.
	ScanLimit int64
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
func ScanStreamPage(tx StreamReader, src txn.Source, acct *account.Statement, s Stream, seq, time StreamRange, opts StreamPageOptions, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, error) {
	var res PageScanResult
	scanLimit := opts.ScanLimit
	if scanLimit <= 0 {
		scanLimit = PageScanMaxBytes
	}
	id := uint64(s.Def.ID)
	r := StreamRange{Tenant: seq.Tenant, HasLower: seq.HasLower, HasUpper: seq.HasUpper, SeqLower: seq.SeqLower, SeqUpper: seq.SeqUpper}
	lowerAt := func(v uint64) {
		if !r.HasLower || v > r.SeqLower {
			r.HasLower, r.SeqLower = true, v
		}
	}
	upperAt := func(v uint64) {
		if !r.HasUpper || v < r.SeqUpper {
			r.HasUpper, r.SeqUpper = true, v
		}
	}
	if time.HasLower {
		v, found, err := firstSeqFrom(tx, src, acct, id, seq.Tenant, time.TimeLower)
		if err != nil || !found {
			return res, err
		}
		lowerAt(v)
	}
	if time.HasUpper {
		v, found, err := firstSeqFrom(tx, src, acct, id, seq.Tenant, time.TimeUpper)
		if err != nil {
			return res, err
		}
		if found {
			upperAt(v)
		}
	}
	if opts.HasBoundary {
		b := opts.Boundary
		switch {
		case !opts.Reverse && opts.Inclusive:
			lowerAt(b)
		case !opts.Reverse && b == math.MaxUint64:
			return res, nil
		case !opts.Reverse:
			lowerAt(b + 1)
		case !opts.Inclusive:
			upperAt(b)
		case b != math.MaxUint64:
			upperAt(b + 1)
		}
	}
	lower, upper, ok, err := r.span(id)
	if err != nil || !ok {
		return res, err
	}

	var (
		mode    = PageContinue
		scanned int
		stopped bool
		touched []byte
	)
	visit := func(key, value []byte) error {
		if mode == PageLookahead {
			res.HasMore = true
			touched = bytes.Clone(key)
			stopped = true
			return errPageStop
		}
		ref, err := keyspace.DecodeStreamBySeqValue(value)
		if err != nil {
			return err
		}
		size := int64(ref.Size)
		if scanned > 0 && res.ScannedBytes+size > scanLimit {
			res.HasMore, res.CutOff = true, true
			stopped = true
			return errPageStop
		}
		data, err := tx.StreamEvent(key, ref.Pos)
		if err != nil {
			return err
		}
		if err := acct.Pass(len(key) + len(value) + len(data)); err != nil {
			return err
		}
		scanned++
		res.ScannedBytes += size
		touched = bytes.Clone(key)
		e, err := logentry.DecodeStreamEvent(data)
		if err != nil {
			return err
		}
		values, err := EventValues(e)
		if err != nil {
			return err
		}
		res.LastScannedRow = values
		if mode, err = fn(values, int(size)); err != nil {
			return err
		}
		if mode == PageStop {
			stopped = true
			return errPageStop
		}
		return nil
	}
	if opts.Reverse {
		err = tx.LookupRangeReverse(lower, upper, visit)
	} else {
		err = tx.LookupRange(lower, upper, visit)
	}
	if err != nil && !errors.Is(err, errPageStop) {
		return PageScanResult{}, err
	}
	switch {
	case !stopped:
		err = tx.RecordReadRange(src, lower, upper)
	case touched == nil:
	case opts.Reverse:
		err = tx.RecordReadRange(src, touched, upper)
	default:
		err = tx.RecordReadRange(src, lower, keyAfter(touched))
	}
	if err != nil {
		return PageScanResult{}, err
	}
	return res, nil
}

// firstSeqFrom returns the sequence number of the first event of the tenant
// kt of the Stream id whose emitted_at is at or after t, in microseconds.
// found is false when no event is. It records the read of the keys of the
// index by emitted_at from t up to that event, or up to the end of the index.
func firstSeqFrom(tx StreamReader, src txn.Source, acct *account.Statement, id uint64, kt keyspace.Tenant, t int64) (seq uint64, found bool, err error) {
	whole, err := keyspace.StreamByEmittedAtSpan(id, kt)
	if err != nil {
		// A tenant ID with the byte that ends a tenant ID in a key has no
		// event.
		return 0, false, nil
	}
	start, err := keyspace.StreamByEmittedAtKey(id, kt, t, 0)
	if err != nil {
		return 0, false, err
	}
	end := whole.End
	err = tx.LookupRange(start, whole.End, func(key, value []byte) error {
		if err := acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		_, _, _, s, err := keyspace.DecodeStreamByEmittedAtKey(key)
		if err != nil {
			return err
		}
		seq, found, end = s, true, keyAfter(key)
		return errPageStop
	})
	if err != nil && !errors.Is(err, errPageStop) {
		return 0, false, err
	}
	if err := tx.RecordReadRange(src, start, end); err != nil {
		return 0, false, err
	}
	return seq, found, nil
}
