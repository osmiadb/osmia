package access

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The DLQ of a Consumer or a Queue is in the keys of its state: for each
// tenant, one key for each event in the DLQ, in the order of the time at
// which the event moved there and then of its event ID. The value of the
// key holds what the DLQ keeps of the event, and the position of its bytes
// in the Stream layer, which the DLQ holds while the event is there: the
// limits of the Stream, and the settlement of an event of a Queue, leave its
// bytes in place. So dead_letters(<consumer|queue>) reads the keys of the
// DLQ of a tenant, and then the bytes of each event.
//
// Two more indexes of the DLQ of a tenant narrow a read: the key of each
// event by its event ID, whose value is the time at which the event moved
// to the DLQ, and the key of each event with an ordering key by its
// ordering key, then that time, then its event ID. A read by event ID reads
// the one key of the event, and a read by ordering key the keys of the
// ordering key, in the order of the time and then of the event ID, as the
// keys of the DLQ order the events. Each finds the record of the event in
// the key of the DLQ that its key names, which the read does not record: an
// event enters and leaves the DLQ with all its keys, so the key of the index
// that the read records conflicts with each change of the event.
//
// A read of the DLQ of every tenant, which only a CROSS TENANT query makes,
// finds the tenants with events in the DLQ by the key of the oldest event
// in the DLQ of each tenant on each shard, and reads the DLQ of each of
// them. It reads no event with no tenant. A read records the range of the
// keys that it read, so an event that moves to the DLQ in that range, or
// leaves it, conflicts with the read, and a change outside the range does
// not.

// deadLetterReasons holds the value of the column dead_letter_reason of each
// reason of a move to the DLQ.
var deadLetterReasons = map[consumerkey.DeadLetterReason]string{
	consumerkey.DeadLetterMaxDeliver: "MAX_DELIVER",
	consumerkey.DeadLetterTerm:       "TERM",
	consumerkey.DeadLetterMaxDefer:   "MAX_DEFER",
}

// ScanDeadLetters calls fn with the values of each event in the range rng
// of the DLQ of the Consumer or the Queue d, through the source src: of the
// tenant kt, or of every tenant, without the events with no tenant, when
// every is true. The events of one tenant are in the order of
// dead_lettered_at and then of event_id. The values are in the order of
// DeadLetterColumns. It records the read of the range of each tenant, and
// passes each key and each event through acct.
func ScanDeadLetters(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, d catalog.DeadLetters, every bool, kt keyspace.Tenant, rng DeadLetterRange, fn func(values []types.Value) error) error {
	id := d.ID
	if !every {
		return scanTenantDeadLetters(tx, src, acct, d, kt, rng, fn)
	}
	owners := consumerkey.ConsumerDLQAgeSpan(id)
	return tx.Scan(src, owners.Start, owners.End, func(key, value []byte) error {
		if err := acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		_, _, t, err := consumerkey.DecodeConsumerDLQAgeKey(key)
		if err != nil || !t.HasTenant() || rng.Fenced.Fenced(t) {
			return err
		}
		return scanTenantDeadLetters(tx, src, acct, d, t, rng, fn)
	})
}

// scanTenantDeadLetters calls fn with the values of each event in the range
// rng of the DLQ of d for the tenant kt, as ScanDeadLetters does.
func scanTenantDeadLetters(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, d catalog.DeadLetters, kt keyspace.Tenant, rng DeadLetterRange, fn func(values []types.Value) error) error {
	lower, upper, err := rng.keys(d.ID, kt)
	if err != nil || lower == nil {
		return err
	}
	dr := newDeadLetterReader(tx, acct, d, kt, rng.Index)
	return tx.Scan(src, lower, upper, func(key, value []byte) error {
		size, _, err := dr.size(key, value)
		if err != nil {
			return err
		}
		values, err := dr.values()
		if err != nil {
			return err
		}
		acct.AddScanBytes(uint64(size))
		return fn(values)
	})
}

// DeadLetterIndex is an index of the DLQ of a tenant that a read takes.
type DeadLetterIndex uint8

// The indexes of the DLQ of a tenant.
const (
	// DeadLettersByTime is the DLQ itself, in the order of dead_lettered_at
	// and then of event_id.
	DeadLettersByTime DeadLetterIndex = iota
	// DeadLettersByEventID is the index by event ID: a read of it reads
	// the event of one event ID.
	DeadLettersByEventID
	// DeadLettersByOrderingKey is the index by ordering key: a read of it
	// reads the events of one ordering key, in the order of
	// dead_lettered_at and then of event_id.
	DeadLettersByOrderingKey
)

// DeadLetterRange is what a read of the DLQ of a tenant reads: the index
// Index, and in it, the events whose dead_lettered_at is from Lower, Lower
// included, up to Upper, Upper not included, in microseconds since the Unix
// epoch. A missing bound does not bound the range. A read by event ID reads
// the event EventID, whatever the bounds, and a read by ordering key the
// events of the ordering key OrderingKey.
type DeadLetterRange struct {
	Index        DeadLetterIndex
	Lower, Upper opt.Val[ids.EpochMicros]
	EventID      [16]byte
	OrderingKey  string
	// Fenced holds the tenants that a read of every tenant leaves out.
	Fenced FencedSet
}

// keys returns the keys of the index of rng that the read of the DLQ of the
// Consumer or the Queue id for the tenant kt reads: from lower up to upper.
// lower is nil when the read reads no key: the tenant ID has the byte that
// ends a tenant ID in a key, so no event has it, or the bounds leave no
// time.
func (rng DeadLetterRange) keys(id ids.ObjectID, kt keyspace.Tenant) (lower, upper []byte, err error) {
	var whole keyspace.Span
	var bound func(at ids.EpochMicros) ([]byte, error)
	switch rng.Index {
	case DeadLettersByEventID:
		key, err := consumerkey.ConsumerDLQByIDKey(id, kt, rng.EventID)
		if err != nil {
			// A tenant ID with the byte that ends a tenant ID in a key has
			// no event.
			return nil, nil, nil
		}
		return key, codec.KeyAfter(key), nil
	case DeadLettersByOrderingKey:
		if whole, err = consumerkey.ConsumerDLQByOrdSpan(id, kt, rng.OrderingKey); err != nil {
			return nil, nil, nil
		}
		// The zero event ID comes first among the events of one time, so
		// the key of a time with it is before every key of that time.
		bound = func(at ids.EpochMicros) ([]byte, error) {
			return consumerkey.ConsumerDLQByOrdKey(id, kt, rng.OrderingKey, at, [16]byte{})
		}
	case DeadLettersByTime:
		if whole, err = consumerkey.ConsumerDLQSpan(id, kt); err != nil {
			return nil, nil, nil
		}
		bound = func(at ids.EpochMicros) ([]byte, error) {
			return consumerkey.ConsumerDLQKey(id, kt, at, [16]byte{})
		}
	}
	lower, upper = whole.Start, whole.End
	if lo, has := rng.Lower.Get(); has {
		if lower, err = bound(lo); err != nil {
			return nil, nil, err
		}
	}
	if hi, has := rng.Upper.Get(); has {
		if upper, err = bound(hi); err != nil {
			return nil, nil, err
		}
	}
	if bytes.Compare(lower, upper) >= 0 {
		return nil, nil, nil
	}
	return lower, upper, nil
}

// MatchDeadLetters calls fn with each event in the range rng of the DLQ of
// the Consumer or the Queue d for the tenant kt, in the order of
// dead_lettered_at and then of event_id: with the item that names the
// event, and with values, which reads the bytes of the event and returns its
// values in the order of DeadLetterSystemColumns and then the columns of the
// events. fn returns false to stop the read. It passes each key, each value,
// and the bytes of each event that values reads through acct. A REDRIVE and
// a DELETE FROM dead_letters() read the DLQ with it.
//
// It records the read of the keys of the index of rng that it touched,
// through the source src: from the start of rng up to the key at which fn
// stopped, that key included, or the whole range when fn did not stop. So a
// commit after the snapshot that changes an event in the keys before that
// key, or adds one there, is a conflict, and an event that moves to the DLQ
// after them, or out of the range, is not.
func MatchDeadLetters(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, d catalog.DeadLetters, kt keyspace.Tenant, rng DeadLetterRange, fn func(it commitrequest.DeadLetter, values func() ([]types.Value, error)) (bool, error)) error {
	lower, upper, err := rng.keys(d.ID, kt)
	if err != nil || lower == nil {
		return err
	}
	dr := newDeadLetterReader(tx, acct, d, kt, rng.Index)
	cs := NewClippedScan(tx, src, keyspace.Span{Start: lower, End: upper}, false)
	_, err = cs.Run(func(key, value []byte) error {
		size, _, err := dr.size(key, value)
		if err != nil {
			return err
		}
		acct.AddScanBytes(uint64(size))
		cs.Touch(key)
		more, err := fn(commitrequest.DeadLetter{DeadLetteredAt: dr.at, EventID: dr.id}, dr.values)
		if err != nil {
			return err
		}
		if !more {
			return errPageStop
		}
		return nil
	})
	return err
}

// DeadLetterBoundary is the page-token boundary of a read of a DLQ: the
// dead_lettered_at At, in microseconds, and the event ID ID. The page starts
// after the boundary in the order of the read, or at it when Inclusive is
// true.
type DeadLetterBoundary struct {
	At        ids.EpochMicros
	ID        [16]byte
	Inclusive bool
}

// DeadLetterPageOptions configures ScanDeadLetterPage.
type DeadLetterPageOptions struct {
	// Range is the range of the DLQ that the page reads. Its index is the
	// DLQ itself, or the index by ordering key, whose keys of one ordering
	// key are in the same order, or the index by event ID.
	Range DeadLetterRange
	// Reverse reads the events from the last key of the range to the
	// first.
	Reverse bool
	// Boundary is the page-token boundary when present.
	Boundary opt.Val[DeadLetterBoundary]
	// ScanLimit selects the per-page scanned-byte cutoff policy. Its zero
	// value applies PageScanMaxBytes (or the test-only small cutoff).
	ScanLimit PageScanLimit
}

// ScanDeadLetterPage reads a page of the events in the range opts.Range of
// the DLQ of the Consumer or the Queue d for the tenant kt in the order of
// dead_lettered_at and then of event_id, through the source src, as
// ScanStreamPage reads the visible events of a Stream in the order of seq.
// The bytes that the scan bound counts are the size of each event that the
// limits of its Stream count: its payload and its headers. It calls fn with
// the values of each event, in the order of DeadLetterColumns. It records
// the read of the keys of the index that it touched.
func ScanDeadLetterPage(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, d catalog.DeadLetters, kt keyspace.Tenant, opts DeadLetterPageOptions, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, error) {
	rng := opts.Range
	lower, upper, err := rng.keys(d.ID, kt)
	if err != nil || lower == nil {
		return PageScanResult{}, err
	}
	if bnd, has := opts.Boundary.Get(); has {
		in, err := pageBoundary(tx, d, kt, rng, bnd, opts.Reverse, &lower, &upper)
		if err != nil {
			return PageScanResult{}, err
		}
		if !in {
			if bytes.Compare(lower, upper) >= 0 {
				return PageScanResult{}, nil
			}
			return PageScanResult{}, tx.RecordReadRange(src, lower, upper)
		}
	}
	po := StreamPageOptions{Reverse: opts.Reverse, ScanLimit: opts.ScanLimit}
	res, _, err := scanEventPage(tx, acct, src, lower, upper, po, newDeadLetterReader(tx, acct, d, kt, rng.Index), fn)
	return res, err
}

// pageBoundary narrows the keys from lower up to upper of the index of rng,
// which a page of the DLQ of d for the tenant kt reads, to the keys after
// bnd in the order of the read, or from it when bnd.Inclusive is true. It
// reports false when no key of the range is in the page. lower and upper are
// then the key by event ID whose read decided it, or, for the other indexes,
// keys from lower up to upper that hold no key: the boundary is at or after
// the end of the range in the order of the page, and no read decided it.
//
// The keys of the DLQ, and the keys of one ordering key in the index by
// ordering key, are in the order of the page, and have one length, so the
// key right after the key of the boundary is before the key of the next
// event. The index by event ID has one key in the range: the event of the
// key is in the page when its key in the DLQ is.
func pageBoundary(tx source.EventScanSource, d catalog.DeadLetters, kt keyspace.Tenant, rng DeadLetterRange, bnd DeadLetterBoundary, reverse bool, lower, upper *[]byte) (bool, error) {
	id := d.ID
	b, err := consumerkey.ConsumerDLQKey(id, kt, bnd.At, bnd.ID)
	if err != nil {
		return false, err
	}
	if rng.Index == DeadLettersByOrderingKey {
		if b, err = consumerkey.ConsumerDLQByOrdKey(id, kt, rng.OrderingKey, bnd.At, bnd.ID); err != nil {
			return false, err
		}
	}
	if rng.Index == DeadLettersByEventID {
		atOpt, err := lookupDLQTime(tx, *lower)
		if err != nil {
			return false, err
		}
		at, found := atOpt.Get()
		if !found {
			return false, nil
		}
		key, err := consumerkey.ConsumerDLQKey(id, kt, at, rng.EventID)
		if err != nil {
			return false, err
		}
		c := bytes.Compare(key, b)
		return c == 0 && bnd.Inclusive || c > 0 && !reverse || c < 0 && reverse, nil
	}
	switch {
	case !reverse && bnd.Inclusive:
		*lower = maxKey(*lower, b)
	case !reverse:
		*lower = maxKey(*lower, codec.KeyAfter(b))
	case bnd.Inclusive:
		*upper = minKey(*upper, codec.KeyAfter(b))
	default:
		*upper = minKey(*upper, b)
	}
	return bytes.Compare(*lower, *upper) < 0, nil
}

// lookupDLQTime returns the time at which the event of the key key by event
// ID of a DLQ moved there, when the DLQ has the event, without a read of the
// transaction.
func lookupDLQTime(tx source.EventScanSource, key []byte) (opt.Val[ids.EpochMicros], error) {
	value, ok, err := tx.Lookup(key)
	if err != nil || !ok {
		return opt.None[ids.EpochMicros](), err
	}
	at, err := consumerkey.DecodeConsumerTimeValue(value)
	if err != nil {
		return opt.None[ids.EpochMicros](), err
	}
	return opt.Some(at), nil
}

// deadLetterReader reads the events of the keys of an index of the DLQ of a
// Consumer or a Queue for one tenant.
type deadLetterReader struct {
	tx     source.EventScanSource
	acct   *account.Statement
	stream logentry.StreamID
	// consumer is the Consumer or the Queue, tenant the tenant of the keys,
	// and index the index of the keys.
	consumer ids.ObjectID
	tenant   keyspace.Tenant
	index    DeadLetterIndex
	// cols are the columns of the EventSchema of the events, and ticks is
	// true for the DLQ of a Schedule, whose events are ticks.
	cols  []catalog.Column
	ticks bool
	// key, at, id, and d are the key in the DLQ, the dead_lettered_at, the
	// event ID, and the value of the event of the last call of size.
	key []byte
	at  ids.EpochMicros
	id  [16]byte
	d   consumerkey.ConsumerDeadLetter
}

// newDeadLetterReader returns the reader of the keys of the index index of
// the DLQ of d for the tenant kt.
func newDeadLetterReader(tx source.EventScanSource, acct *account.Statement, d catalog.DeadLetters, kt keyspace.Tenant, index DeadLetterIndex) *deadLetterReader {
	return &deadLetterReader{tx: tx, acct: acct, stream: logentry.StreamID(d.EventsObjectID), consumer: d.ID, tenant: kt, index: index, cols: d.Events.Columns, ticks: d.Kind == catalog.KindSchedule}
}

// size reads the event of the key key of the index of r, whose value is
// value, and returns its size. A key of the index by event ID or by
// ordering key names the key of the event in the DLQ, whose value the
// reader looks up, which is no read of the transaction.
func (r *deadLetterReader) size(key, value []byte) (int64, bool, error) {
	n := len(key) + len(value)
	switch r.index {
	case DeadLettersByEventID:
		_, _, id, err := consumerkey.DecodeConsumerDLQByIDKey(key)
		if err != nil {
			return 0, false, err
		}
		at, err := consumerkey.DecodeConsumerTimeValue(value)
		if err != nil {
			return 0, false, err
		}
		if key, value, err = r.lookup(at, id); err != nil {
			return 0, false, err
		}
	case DeadLettersByOrderingKey:
		_, _, _, at, id, err := consumerkey.DecodeConsumerDLQByOrdKey(key)
		if err != nil {
			return 0, false, err
		}
		if key, value, err = r.lookup(at, id); err != nil {
			return 0, false, err
		}
	case DeadLettersByTime:
	}
	_, _, at, id, err := consumerkey.DecodeConsumerDLQKey(key)
	if err != nil {
		return 0, false, err
	}
	d, err := consumerkey.DecodeConsumerDeadLetter(value)
	if err != nil {
		return 0, false, err
	}
	if err := r.acct.Pass(n); err != nil {
		return 0, false, err
	}
	r.key, r.at, r.id, r.d = key, at, id, d
	return int64(d.Event.Size), false, nil
}

func (r *deadLetterReader) skippedRow() ([]types.Value, error) {
	return nil, errors.New("dead-letter reader skipped no key")
}

// lookup returns the key in the DLQ of the event id, which moved there at
// at, and its value. An index that names an event that the DLQ does not
// have is a defect of the state.
func (r *deadLetterReader) lookup(at ids.EpochMicros, id [16]byte) (key, value []byte, err error) {
	key, err = consumerkey.ConsumerDLQKey(r.consumer, r.tenant, at, id)
	if err != nil {
		return nil, nil, err
	}
	v, found, err := r.tx.Lookup(key)
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return nil, nil, fmt.Errorf("an index of the DLQ of the consumer %d names the event %x, which the DLQ does not have", r.consumer, id)
	}
	return key, bytes.Clone(v), nil
}

func (r *deadLetterReader) values() ([]types.Value, error) {
	data, err := r.tx.StreamEventAt(r.stream, r.key, uint64(r.d.Event.Pos))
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
	e.Seq, e.EmittedAt, e.VisibleAt = r.d.Event.Seq, r.d.Event.EmittedAt, r.d.Event.VisibleAt
	at, ok := timeval.TimestampFromMicros(int64(r.at))
	if !ok {
		return nil, fmt.Errorf("the event %d moved to the DLQ at %d microseconds, outside the range of TIMESTAMP", e.Seq, r.at)
	}
	reason, ok := deadLetterReasons[r.d.Reason]
	if !ok {
		return nil, fmt.Errorf("the event %d moved to the DLQ with the reason %d, which has no name", e.Seq, r.d.Reason)
	}
	return ownerEventValues(e, r.ticks, r.cols,
		types.TimestampValue(at),
		types.StringValue(reason),
		types.Uint64Value(r.d.DeliverCount),
		types.Uint64Value(r.d.DeferCount),
		types.Uint64Value(r.d.RedriveCount),
		optionalValue(r.d.LastError),
	)
}
