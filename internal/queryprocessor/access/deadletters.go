package access

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The DLQ of a Consumer is in the keys of the state of the Consumer: for
// each tenant, one key for each event in the DLQ, in the order of the time
// at which the event moved there and then of its event ID. The value of the
// key holds what the DLQ keeps of the event, and the position of its bytes
// in the Stream layer, which the DLQ holds while the event is there: the
// limits of the Stream, and the settlement of an event of a 'WORKQUEUE'
// Stream, leave its bytes in place. So dead_letters(<consumer>) reads the
// keys of the DLQ of a tenant, and then the bytes of each event.
//
// A read of the DLQ of every tenant, which only a Query without a tenant ID
// makes, finds the tenants with events in the DLQ by the key of the oldest
// event in the DLQ of each tenant on each shard, and reads the DLQ of each
// of them. A read records the range of the keys of the DLQ that it read, so
// an event that moves to the DLQ in that range, or leaves it, conflicts with
// the read, and a change outside the range does not.

// The positions of the columns of an event of a DLQ after the columns of
// StreamColumns.
const (
	DeadLetteredAtColumn = PayloadColumn + 1 + iota
	DeadLetterReasonColumn
	LastErrorColumn
	DeliverCountColumn
	RedriveCountColumn
)

// The values of the column dead_letter_reason.
const (
	deadLetterMaxDeliver = "MAX_DELIVER"
	deadLetterTerm       = "TERM"
)

// deadLetterColumns holds the columns of the events of a DLQ, in their
// order.
var deadLetterColumns = func() []StreamColumn {
	nullableString, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		panic("access: a STRING cannot be Nullable: " + err.Error())
	}
	return append(slices.Clip(streamColumns),
		StreamColumn{Name: "dead_lettered_at", Type: types.Of(types.Timestamp)},
		StreamColumn{Name: "dead_letter_reason", Type: types.Of(types.String)},
		StreamColumn{Name: "last_error", Type: nullableString},
		StreamColumn{Name: "deliver_count", Type: types.Of(types.Uint64)},
		StreamColumn{Name: "redrive_count", Type: types.Of(types.Uint64)},
	)
}()

// DeadLetterColumns returns the columns of the events of a DLQ, in their
// order: the columns of StreamColumns, and then the columns of the DLQ. The
// caller does not change them.
func DeadLetterColumns() []StreamColumn { return deadLetterColumns }

// DeadLetters is the DLQ of one Consumer, as one statement reads it.
type DeadLetters struct {
	// Consumer is the definition of the Consumer. It can be shared, so the
	// package does not change it.
	Consumer *catalog.Consumer
}

// ScanDeadLetters calls fn with the values of each event in the DLQ of the
// Consumer d, through the source src: of the tenant kt, or of every tenant
// when every is true. The events of one tenant are in the order of
// dead_lettered_at and then of event_id. The values are in the order of
// DeadLetterColumns. It records the read of the range of each tenant, and
// passes each key and each event through acct.
func ScanDeadLetters(tx StreamReader, src txn.Source, acct *account.Statement, d DeadLetters, every bool, kt keyspace.Tenant, fn func(values []types.Value) error) error {
	id := uint64(d.Consumer.ID)
	if !every {
		return scanTenantDeadLetters(tx, src, acct, d, kt, fn)
	}
	owners := keyspace.ConsumerDLQAgeSpan(id)
	return tx.Scan(src, owners.Start, owners.End, func(key, value []byte) error {
		if err := acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		_, _, t, err := keyspace.DecodeConsumerDLQAgeKey(key)
		if err != nil {
			return err
		}
		return scanTenantDeadLetters(tx, src, acct, d, t, fn)
	})
}

// scanTenantDeadLetters calls fn with the values of each event in the DLQ
// of the Consumer d for the tenant kt, as ScanDeadLetters does.
func scanTenantDeadLetters(tx StreamReader, src txn.Source, acct *account.Statement, d DeadLetters, kt keyspace.Tenant, fn func(values []types.Value) error) error {
	span, err := keyspace.ConsumerDLQSpan(uint64(d.Consumer.ID), kt)
	if err != nil {
		// A tenant ID with the byte that ends a tenant ID in a key has no
		// event.
		return nil
	}
	dr := &deadLetterReader{tx: tx, acct: acct, stream: logentry.StreamID(d.Consumer.Stream)}
	return tx.Scan(src, span.Start, span.End, func(key, value []byte) error {
		if _, err := dr.size(key, value); err != nil {
			return err
		}
		values, err := dr.values()
		if err != nil {
			return err
		}
		return fn(values)
	})
}

// DeadLetterRange bounds the dead_lettered_at of the events that a read of a
// DLQ reads, in microseconds since the Unix epoch: from Lower, Lower
// included, up to Upper, Upper not included. A bound whose Has field is false
// does not bound the range.
type DeadLetterRange struct {
	HasLower, HasUpper bool
	Lower, Upper       int64
}

// errMatchStop stops the read of MatchDeadLetters.
var errMatchStop = errors.New("the read of the DLQ stops")

// MatchDeadLetters calls fn with each event in the DLQ of the Consumer d for
// the tenant kt whose dead_lettered_at is in rng, in the order of
// dead_lettered_at and then of event_id: with the item that names the
// event, and with values, which reads the bytes of the event and returns its
// values in the order of DeadLetterColumns. fn returns false to stop the
// read. It passes each key, each value, and the bytes of each event that
// values reads through acct. A REDRIVE and a DELETE FROM dead_letters() read
// the DLQ with it.
//
// It records the read of the keys that it touched, with no source: from the
// start of rng up to the key at which fn stopped, that key included, or the
// whole range when fn did not stop. So a commit after the snapshot that
// changes an event in the keys before that key, or adds one there, is a
// conflict, and an event that moves to the DLQ after them is not.
func MatchDeadLetters(tx StreamReader, acct *account.Statement, d DeadLetters, kt keyspace.Tenant, rng DeadLetterRange, fn func(it commitrequest.DeadLetter, values func() ([]types.Value, error)) (bool, error)) error {
	id := uint64(d.Consumer.ID)
	whole, err := keyspace.ConsumerDLQSpan(id, kt)
	if err != nil {
		// A tenant ID with the byte that ends a tenant ID in a key has no
		// event.
		return nil
	}
	lower, upper := whole.Start, whole.End
	// The zero event ID comes first among the events of one time, so the
	// key of a time with it is before every key of that time.
	if rng.HasLower {
		if lower, err = keyspace.ConsumerDLQKey(id, kt, rng.Lower, [16]byte{}); err != nil {
			return err
		}
	}
	if rng.HasUpper {
		if upper, err = keyspace.ConsumerDLQKey(id, kt, rng.Upper, [16]byte{}); err != nil {
			return err
		}
	}
	if bytes.Compare(lower, upper) >= 0 {
		return nil
	}
	dr := &deadLetterReader{tx: tx, acct: acct, stream: logentry.StreamID(d.Consumer.Stream)}
	var touched []byte
	stopped := false
	err = tx.LookupRange(lower, upper, func(key, value []byte) error {
		if _, err := dr.size(key, value); err != nil {
			return err
		}
		touched = bytes.Clone(key)
		more, err := fn(commitrequest.DeadLetter{DeadLetteredAt: dr.at, EventID: dr.id}, dr.values)
		if err != nil {
			return err
		}
		if !more {
			stopped = true
			return errMatchStop
		}
		return nil
	})
	if err != nil && !errors.Is(err, errMatchStop) {
		return err
	}
	if stopped {
		return tx.RecordReadRange(nil, lower, keyAfter(touched))
	}
	return tx.RecordReadRange(nil, lower, upper)
}

// DeadLetterPageOptions configures ScanDeadLetterPage.
type DeadLetterPageOptions struct {
	// Reverse reads the events from the last key of the DLQ to the first.
	Reverse bool
	// HasBoundary is true when a page token gives the boundary of the page:
	// the dead_lettered_at BoundaryAt, in microseconds, and the event ID
	// BoundaryID. The page starts after the boundary in the order of the
	// read, or at it when Inclusive is true.
	HasBoundary bool
	BoundaryAt  int64
	BoundaryID  [16]byte
	Inclusive   bool
	// ScanLimit overrides PageScanMaxBytes when positive.
	ScanLimit int64
}

// ScanDeadLetterPage reads a page of the events in the DLQ of the Consumer d
// for the tenant kt in the order of dead_lettered_at and then of event_id,
// through the source src, as ScanStreamPage reads the visible events of a
// Stream in the order of seq. The bytes that the scan bound counts are the
// size of each event that the limits of its Stream count: its payload and
// its headers. It calls fn with the values of each event, in the order of
// DeadLetterColumns. It records the read of the keys of the DLQ that it
// touched.
func ScanDeadLetterPage(tx StreamReader, src txn.Source, acct *account.Statement, d DeadLetters, kt keyspace.Tenant, opts DeadLetterPageOptions, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, error) {
	id := uint64(d.Consumer.ID)
	whole, err := keyspace.ConsumerDLQSpan(id, kt)
	if err != nil {
		// A tenant ID with the byte that ends a tenant ID in a key has no
		// event.
		return PageScanResult{}, nil
	}
	lower, upper := whole.Start, whole.End
	if opts.HasBoundary {
		b, err := keyspace.ConsumerDLQKey(id, kt, opts.BoundaryAt, opts.BoundaryID)
		if err != nil {
			return PageScanResult{}, err
		}
		// The keys of the DLQ have one length, so the key right after b is
		// before the key of the next event.
		switch {
		case !opts.Reverse && opts.Inclusive:
			lower = b
		case !opts.Reverse:
			lower = keyAfter(b)
		case opts.Inclusive:
			upper = keyAfter(b)
		default:
			upper = b
		}
	}
	if bytes.Compare(lower, upper) >= 0 {
		return PageScanResult{}, nil
	}
	po := StreamPageOptions{Reverse: opts.Reverse, ScanLimit: opts.ScanLimit}
	return scanEventPage(tx, src, lower, upper, po, &deadLetterReader{tx: tx, acct: acct, stream: logentry.StreamID(d.Consumer.Stream)}, fn)
}

// deadLetterReader reads the events of the keys of a DLQ of a Consumer of
// the Stream stream.
type deadLetterReader struct {
	tx     StreamReader
	acct   *account.Statement
	stream logentry.StreamID
	// key, at, id, and d are the key, the dead_lettered_at, the event ID,
	// and the value of the event of the last call of size.
	key []byte
	at  int64
	id  [16]byte
	d   keyspace.ConsumerDeadLetter
}

func (r *deadLetterReader) size(key, value []byte) (int64, error) {
	_, _, at, id, err := keyspace.DecodeConsumerDLQKey(key)
	if err != nil {
		return 0, err
	}
	d, err := keyspace.DecodeConsumerDeadLetter(value)
	if err != nil {
		return 0, err
	}
	if err := r.acct.Pass(len(key) + len(value)); err != nil {
		return 0, err
	}
	r.key, r.at, r.id, r.d = key, at, id, d
	return int64(d.Event.Size), nil
}

func (r *deadLetterReader) values() ([]types.Value, error) {
	data, err := r.tx.StreamEventAt(r.stream, r.key, r.d.Event.Pos)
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
	values, err := EventValues(e)
	if err != nil {
		return nil, err
	}
	at, ok := timeval.TimestampFromMicros(r.at)
	if !ok {
		return nil, fmt.Errorf("the event %d moved to the DLQ at %d microseconds, outside the range of TIMESTAMP", e.Seq, r.at)
	}
	reason := deadLetterTerm
	if r.d.Reason == keyspace.DeadLetterMaxDeliver {
		reason = deadLetterMaxDeliver
	}
	return append(values,
		types.TimestampValue(at),
		types.StringValue(reason),
		optionalString(r.d.HasLastError, r.d.LastError),
		types.Uint64Value(r.d.DeliverCount),
		types.Uint64Value(r.d.RedriveCount),
	), nil
}
