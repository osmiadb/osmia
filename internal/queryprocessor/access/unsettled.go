package access

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The events of a Consumer or a Queue that are not settled are in the keys
// of its state, in two bands for each tenant: the band in the Stream, and
// the band out of the Stream, which holds the events that came back from the
// DLQ after the Stream no longer had them. A Queue has only the band in the
// Stream. Each band has the same indexes of its events:
//
//   - the events that are not settled by sequence number, whose value names
//     the event ID, the position of the event, and its place in the order
//     of the delivery;
//   - the events that are not settled and have an ordering key, by
//     ordering key and then by sequence number, whose value is the event
//     ID;
//   - the events in process, by state, then by the time of their next
//     change, and then by sequence number, with the value of the first
//     index.
//
// unsettled_events(<consumer|queue>) reads one of the three indexes of both
// bands, and merges the keys of the bands in the order of the index: a
// sequence number is in one band at most. A read by state merges the keys
// of each state that it reads too, in the order of the time and then of the
// sequence number. Each key names an event, whose state is in the key of the
// event in process by event ID, or else in the key of the event that waits
// for a delivery, at its place. The read then reads the bytes of the event,
// which the Stream layer keeps while the event is not settled.
//
// The read records no read of the transaction: only a request that commits
// nothing reads the unsettled events, so no write conflicts with it, and it
// never blocks a delivery, an EXTEND, or a settlement. It reads the keys in
// chunks of unsettledChunk keys from each index, so the memory of a read
// does not grow with the number of its events.
//
// A read of every tenant, which only a CROSS TENANT query makes, finds each
// tenant with a key of the state of the Consumer or the Queue by one read
// of one key, and reads the events of the tenant, and then finds the next
// tenant after the keys of the tenant.

// unsettledChunk is the number of the keys of an index that a read of the
// unsettled events reads at once.
const unsettledChunk = 64

// The values of the column _state of the unsettled events.
const (
	StatePending      = "PENDING"
	StateInflight     = "INFLIGHT"
	StateRetryWaiting = "RETRY_WAITING"
	StateDeferred     = "DEFERRED"
)

// UnsettledStates holds the state of the delivery of each value of _state
// of an event in process.
var UnsettledStates = map[string]consumerkey.ConsumerDeliveryState{
	StateInflight:     consumerkey.StateDelivering,
	StateRetryWaiting: consumerkey.StateRetryWaiting,
	StateDeferred:     consumerkey.StateDeferred,
}

// stateNames holds the value of _state of each state of an event in
// process.
var stateNames = map[consumerkey.ConsumerDeliveryState]string{
	consumerkey.StateDelivering:   StateInflight,
	consumerkey.StateRetryWaiting: StateRetryWaiting,
	consumerkey.StateDeferred:     StateDeferred,
}

// UnsettledOwner is the Consumer or the Queue whose unsettled events a read
// reads.
type UnsettledOwner struct {
	// ID is the object ID of the Consumer or the Queue, and Stream the
	// object ID of the Stream of its events: the Stream of a Consumer, and
	// the Queue itself.
	ID     catalog.ObjectID
	Stream catalog.ObjectID
	// Queue is true for a Queue or a Schedule, which has only the band in
	// the Stream. Ticks is true for a Schedule, whose events are ticks: a
	// row of an event has the columns of catalog.DeadLetters.UnsettledColumns
	// of a Schedule.
	Queue bool
	Ticks bool
	// Events is the EventSchema of the events.
	Events *catalog.EventSchema
}

// bands returns the bands of the events of o.
func (o UnsettledOwner) bands() []consumerkey.ConsumerBand {
	if o.Queue {
		return []consumerkey.ConsumerBand{consumerkey.BandInStream}
	}
	return []consumerkey.ConsumerBand{consumerkey.BandInStream, consumerkey.BandOutOfStream}
}

// UnsettledIndex is the index of the unsettled events that a read takes.
type UnsettledIndex uint8

// The indexes of the unsettled events.
const (
	// UnsettledBySeq reads the events in the order of seq.
	UnsettledBySeq UnsettledIndex = iota
	// UnsettledByOrderingKey reads the events of each ordering key of
	// OrderingKeys, in the order of the keys, and the events of one key in
	// the order of seq.
	UnsettledByOrderingKey
	// UnsettledByState reads the events in process in the states of
	// States in the order of due_at and then of seq. It reads no event
	// that waits for a delivery.
	UnsettledByState
)

// UnsettledRange is what a read of the unsettled events of a tenant reads.
// The lower bounds are in the range, and the upper ones are not. A missing
// bound bounds nothing.
type UnsettledRange struct {
	Index UnsettledIndex
	// OrderingKeys are the ordering keys of a read by ordering key, in
	// their order and each once.
	OrderingKeys []string
	// AllStates is true when the read takes the events of every state.
	// Otherwise Pending says whether it takes the events that wait for a
	// delivery, and States holds the states of the events in process that
	// it takes, in their order and each once. A read by state takes no
	// event that waits for a delivery.
	AllStates bool
	Pending   bool
	States    []consumerkey.ConsumerDeliveryState
	// SeqLower and SeqUpper bound _seq, and DueLower and DueUpper bound
	// _due_at, in microseconds. A bound of _due_at takes no event that
	// waits for a delivery, whose _due_at is NULL.
	SeqLower, SeqUpper opt.Val[ids.StreamSeq]
	DueLower, DueUpper opt.Val[ids.EpochMicros]
	// Fenced holds the tenants that a read of every tenant leaves out.
	Fenced FencedSet
}

// takes reports whether rng takes an event in the state state: an event in
// process when inProcess is true, and an event that waits for a delivery
// otherwise.
func (rng UnsettledRange) takes(inProcess bool, state consumerkey.ConsumerDeliveryState) bool {
	if !inProcess {
		return (rng.AllStates || rng.Pending) && !rng.DueLower.IsSome() && !rng.DueUpper.IsSome()
	}
	return rng.AllStates || slices.Contains(rng.States, state)
}

// dueIn reports whether the time due is in the bounds of _due_at of rng.
func (rng UnsettledRange) dueIn(due ids.EpochMicros) bool {
	lo, hasLo := rng.DueLower.Get()
	hi, hasHi := rng.DueUpper.Get()
	return (!hasLo || due >= lo) && (!hasHi || due < hi)
}

// seqIn reports whether the sequence number seq is in the bounds of _seq of
// rng.
func (rng UnsettledRange) seqIn(seq ids.StreamSeq) bool {
	lo, hasLo := rng.SeqLower.Get()
	hi, hasHi := rng.SeqUpper.Get()
	return (!hasLo || seq >= lo) && (!hasHi || seq < hi)
}

// UnsettledBoundary is the page-token boundary of a read of unsettled events:
// the sequence number Seq, and for a read by state the _due_at Due. The page
// starts after the boundary in the order of the read, or at it when Inclusive
// is true.
type UnsettledBoundary struct {
	Seq       ids.StreamSeq
	Due       ids.EpochMicros
	Inclusive bool
}

// UnsettledPageOptions configures ScanUnsettled.
type UnsettledPageOptions struct {
	// Reverse reads the events from the last key of the order of the
	// read to the first.
	Reverse bool
	// Boundary is the page-token boundary when present.
	Boundary opt.Val[UnsettledBoundary]
	// Paged is true for the read of a page, which stops at ScanLimit (whose
	// zero value applies PageScanMaxBytes). A read that is not paged reads
	// every event of its range.
	Paged     bool
	ScanLimit PageScanLimit
}

// ScanUnsettled reads the unsettled events in the range rng of the Consumer
// or the Queue o, of the tenant kt, or of every tenant, without the events
// with no tenant, when every is true. It reads them in the order of the
// index of rng, and of one tenant after another, and calls fn with the
// values of each event, in the order of UnsettledSystemColumns and then the
// columns of the events, and with the size of the event that the limits of
// its Stream count. It acts on the PageAction of fn, and on the scan bound
// of a page, as ScanStreamPage does. It passes each key, each value, and
// the bytes of each event through acct. It records no read of the
// transaction.
func ScanUnsettled(tx source.EventScanSource, acct *account.Statement, o UnsettledOwner, every bool, kt keyspace.Tenant, rng UnsettledRange, opts UnsettledPageOptions, fn func(values []types.Value, size int) (PageAction, error)) (PageScanResult, error) {
	var limit opt.Val[int64]
	if opts.Paged {
		limit = opts.ScanLimit.resolve()
	}
	p := &unsettledPage{limit: limit, mode: PageContinue}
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
	id := o.ID
	whole := consumerkey.ConsumerStateGroupSpan(id)
	end, err := consumerkey.ConsumerStatePrefix(id, keyspace.NoTenant())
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
		_, t, _, err := consumerkey.DecodeConsumerStatePrefix(next)
		if err != nil {
			return p.res, err
		}
		span, err := consumerkey.ConsumerStateSpan(id, t.Scope())
		if err != nil {
			return p.res, err
		}
		if rng.Fenced.Fenced(t) {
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

// unsettledPage is the state of a read of the unsettled events across its
// tenants: the bytes that it scanned, the mode that fn asked for last, and
// its result.
type unsettledPage struct {
	limit   opt.Val[int64]
	mode    PageAction
	scanned int
	res     PageScanResult
}

// tenant reads the unsettled events of the tenant kt, as ScanUnsettled
// says. It returns errPageStop when the read stops.
func (p *unsettledPage) tenant(tx source.EventScanSource, acct *account.Statement, o UnsettledOwner, kt keyspace.Tenant, rng UnsettledRange, opts UnsettledPageOptions, fn func(values []types.Value, size int) (PageAction, error)) error {
	keys, err := consumerkey.NewConsumerTenantKeys(o.ID, kt)
	if err != nil {
		// A tenant ID with the byte that ends a tenant ID in a key has no
		// event.
		return nil
	}
	r := &unsettledReader{tx: tx, acct: acct, o: o, kt: kt, keys: keys, rng: rng}
	if r.tenantPos, r.tenantValue, err = o.tenantColumn(kt); err != nil {
		return err
	}
	groups, err := r.groups(opts)
	if err != nil {
		return err
	}
	for _, g := range groups {
		m := &unsettledMerge{cursors: g, reverse: opts.Reverse}
		for {
			e, err := m.next()
			if err != nil {
				return err
			}
			if e == nil {
				break
			}
			if err := p.visit(r, e, fn); err != nil {
				return err
			}
		}
	}
	return nil
}

// visit gives the event of the entry e to fn, unless the range of r does
// not take it or the read stops before it. It returns errPageStop when the
// read stops.
//
// A lookahead stops at the entry, before it reads the state of its event.
// The scan bound counts each entry: the size of the event that it gives to
// fn, or else the bytes of the keys and the values that it read for the
// entry. The bound stops the read before an entry that the range does not
// take, too, so the last row that the read scanned may be the values of the
// order of such an entry.
func (p *unsettledPage) visit(r *unsettledReader, e *unsettledEntry, fn func(values []types.Value, size int) (PageAction, error)) error {
	if p.mode == PageLookahead {
		p.res.HasMore = true
		return errPageStop
	}
	ev, ok, read, err := r.event(e)
	if err != nil {
		return err
	}
	size := int64(e.size + read)
	if ok {
		size = int64(ev.event.Size)
	}
	if limitBytes, hasLimit := p.limit.Get(); hasLimit && p.scanned > 0 && p.res.ScannedBytes+size > limitBytes {
		p.res.HasMore, p.res.CutOff = true, true
		return errPageStop
	}
	p.scanned++
	p.res.ScannedBytes += size
	if !ok {
		p.res.LastScannedRow, err = r.orderValues(e)
		return err
	}
	values, err := r.values(e, ev)
	if err != nil {
		return err
	}
	p.res.LastScannedRow = values
	if p.mode, err = fn(values, int(size)); err != nil {
		return err
	}
	if p.mode == PageStop {
		return errPageStop
	}
	return nil
}

// unsettledReader reads the unsettled events of one tenant.
type unsettledReader struct {
	tx   source.EventScanSource
	acct *account.Statement
	o    UnsettledOwner
	kt   keyspace.Tenant
	keys consumerkey.ConsumerTenantKeys
	rng  UnsettledRange
	// tenantPos is the position of the column of TENANT KEY in the columns
	// of the events, and tenantValue its value in the events of kt. It is
	// -1 when the events have no TENANT KEY or kt is no tenant.
	tenantPos   int
	tenantValue types.Value
}

// groups returns the cursors of the read of r, in groups: the read takes
// the groups one after another, and merges the cursors of one group. A read
// by ordering key has one group for each ordering key.
func (r *unsettledReader) groups(opts UnsettledPageOptions) ([][]*unsettledCursor, error) {
	id, kt, rng := r.o.ID, r.kt, r.rng
	var groups [][]*unsettledCursor
	add := func(g *[]*unsettledCursor, lower, upper []byte, decode func(b consumerkey.ConsumerBand, key, value []byte) (unsettledEntry, error), b consumerkey.ConsumerBand) {
		if bytes.Compare(lower, upper) < 0 {
			*g = append(*g, &unsettledCursor{tx: r.tx, acct: r.acct, lower: lower, upper: upper, reverse: opts.Reverse, band: b, decode: decode})
		}
	}
	// seqKeys returns the keys of the bounds of _seq of a read, and of the
	// boundary of its page in the order of seq, in an index whose keys of
	// one group end with the sequence number: from lower up to upper.
	seqKeys := func(whole keyspace.Span, key func(seq ids.StreamSeq) ([]byte, error)) (lower, upper []byte, err error) {
		lower, upper = whole.Start, whole.End
		lo, hi := rng.SeqLower, rng.SeqUpper
		lowerAt := func(b ids.StreamSeq) {
			if prev, has := lo.Get(); !has || b > prev {
				lo = opt.Some(b)
			}
		}
		if bnd, hasBnd := opts.Boundary.Get(); hasBnd {
			b := bnd.Seq
			after := b + 1
			switch {
			case !opts.Reverse && bnd.Inclusive:
				lowerAt(b)
			case !opts.Reverse && after == 0:
				return nil, nil, nil
			case !opts.Reverse:
				lowerAt(after)
			case !bnd.Inclusive:
				hi = opt.Some(minBound(hi, b))
			case after != 0:
				hi = opt.Some(minBound(hi, after))
			}
		}
		if v, has := lo.Get(); has {
			if lower, err = key(v); err != nil {
				return nil, nil, err
			}
		}
		if v, has := hi.Get(); has {
			if upper, err = key(v); err != nil {
				return nil, nil, err
			}
		}
		return lower, upper, nil
	}
	switch rng.Index {
	case UnsettledBySeq:
		var g []*unsettledCursor
		for _, b := range r.o.bands() {
			lower, upper, err := seqKeys(r.keys.BySeqSpan(b), func(seq ids.StreamSeq) ([]byte, error) {
				return consumerkey.ConsumerUnsettledKey(id, kt, b, seq)
			})
			if err != nil {
				return nil, err
			}
			add(&g, lower, upper, decodeBySeq, b)
		}
		groups = append(groups, g)
	case UnsettledByOrderingKey:
		keys := slices.Clone(rng.OrderingKeys)
		if opts.Reverse {
			slices.Reverse(keys)
		}
		for _, ok := range keys {
			var g []*unsettledCursor
			for _, b := range r.o.bands() {
				whole, err := consumerkey.ConsumerUnsettledByOrdSpan(id, kt, b, ok)
				if err != nil {
					return nil, err
				}
				lower, upper, err := seqKeys(whole, func(seq ids.StreamSeq) ([]byte, error) {
					return consumerkey.ConsumerUnsettledByOrdKey(id, kt, b, ok, seq)
				})
				if err != nil {
					return nil, err
				}
				add(&g, lower, upper, r.decodeByOrd, b)
			}
			groups = append(groups, g)
		}
	case UnsettledByState:
		var g []*unsettledCursor
		for _, b := range r.o.bands() {
			for _, state := range rng.States {
				lower, upper, err := r.stateKeys(b, state, opts)
				if err != nil {
					return nil, err
				}
				add(&g, lower, upper, decodeByState, b)
			}
		}
		groups = append(groups, g)
	}
	return groups, nil
}

// minBound returns the lower of the exclusive upper bounds a, when present,
// and b.
func minBound(a opt.Val[ids.StreamSeq], b ids.StreamSeq) ids.StreamSeq {
	if prev, has := a.Get(); has && prev < b {
		return prev
	}
	return b
}

// stateKeys returns the keys of the events in process in the band b in the
// state state that a read by state of r reads: those whose _due_at is in
// the bounds of the range, after the boundary of the page in the order of
// due_at and then of seq, or from it when it is inclusive.
func (r *unsettledReader) stateKeys(b consumerkey.ConsumerBand, state consumerkey.ConsumerDeliveryState, opts UnsettledPageOptions) (lower, upper []byte, err error) {
	id, kt, rng := r.o.ID, r.kt, r.rng
	whole, err := consumerkey.ConsumerStateDueStateSpan(id, kt, b, state)
	if err != nil {
		return nil, nil, err
	}
	lower, upper = whole.Start, whole.End
	// The key of a time with the sequence number 0 is before every key of
	// that time.
	if lo, has := rng.DueLower.Get(); has {
		if lower, err = consumerkey.ConsumerStateDueKey(id, kt, b, state, lo, 0); err != nil {
			return nil, nil, err
		}
	}
	if hi, has := rng.DueUpper.Get(); has {
		if upper, err = consumerkey.ConsumerStateDueKey(id, kt, b, state, hi, 0); err != nil {
			return nil, nil, err
		}
	}
	if bnd, has := opts.Boundary.Get(); has {
		at, err := consumerkey.ConsumerStateDueKey(id, kt, b, state, bnd.Due, bnd.Seq)
		if err != nil {
			return nil, nil, err
		}
		// The keys of one state have one length, so the key right after at
		// is before the key of the next event.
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

// unsettledEntry is a key of an index of the unsettled events: the band of
// the key, the sequence number of its event, and the time of its next
// change for a key of an event in process by state. u is what finds the
// state of the event: its event ID, its position, and its place. size is
// the bytes of the keys and the values that the read of the entry read.
type unsettledEntry struct {
	band consumerkey.ConsumerBand
	seq  ids.StreamSeq
	due  ids.EpochMicros
	key  []byte
	u    consumerkey.ConsumerUnsettled
	size int
}

// decodeBySeq reads the key of an event that is not settled by sequence
// number in the band b.
func decodeBySeq(b consumerkey.ConsumerBand, key, value []byte) (unsettledEntry, error) {
	_, _, _, seq, err := consumerkey.DecodeConsumerUnsettledKey(key)
	if err != nil {
		return unsettledEntry{}, err
	}
	u, err := consumerkey.DecodeConsumerUnsettled(value)
	if err != nil {
		return unsettledEntry{}, err
	}
	return unsettledEntry{band: b, seq: seq, u: u}, nil
}

// decodeByState reads the key of an event in process by state in the band
// b.
func decodeByState(b consumerkey.ConsumerBand, key, value []byte) (unsettledEntry, error) {
	_, _, _, _, due, seq, err := consumerkey.DecodeConsumerStateDueKey(key)
	if err != nil {
		return unsettledEntry{}, err
	}
	u, err := consumerkey.DecodeConsumerUnsettled(value)
	if err != nil {
		return unsettledEntry{}, err
	}
	return unsettledEntry{band: b, seq: seq, due: due, u: u}, nil
}

// decodeByOrd reads the key of an event that is not settled by ordering
// key in the band b. Its value is the event ID alone, so it finds the rest
// in the key of the event by sequence number, which is no read of the
// transaction.
func (r *unsettledReader) decodeByOrd(b consumerkey.ConsumerBand, key, value []byte) (unsettledEntry, error) {
	_, _, _, _, seq, err := consumerkey.DecodeConsumerUnsettledByOrdKey(key)
	if err != nil {
		return unsettledEntry{}, err
	}
	bySeq, err := consumerkey.ConsumerUnsettledKey(r.o.ID, r.kt, b, seq)
	if err != nil {
		return unsettledEntry{}, err
	}
	v, read, err := r.lookup(bySeq)
	if err != nil {
		return unsettledEntry{}, err
	}
	if v == nil {
		return unsettledEntry{}, fmt.Errorf("the index of the unsettled events of the consumer %d by ordering key names the event %d, which is not settled by sequence number", r.o.ID, seq)
	}
	u, err := consumerkey.DecodeConsumerUnsettled(v)
	if err != nil {
		return unsettledEntry{}, err
	}
	if !bytes.Equal(u.EventID[:], value) {
		return unsettledEntry{}, fmt.Errorf("the index of the unsettled events of the consumer %d by ordering key names the event %d with another event ID", r.o.ID, seq)
	}
	return unsettledEntry{band: b, seq: seq, u: u, size: read}, nil
}

// lookup returns the value of the key key, or nil when there is no such key,
// without a read of the transaction, and the bytes of the key and the value
// that it read.
func (r *unsettledReader) lookup(key []byte) (value []byte, read int, err error) {
	v, found, err := r.tx.Lookup(key)
	if err != nil || !found {
		return nil, 0, err
	}
	value = bytes.Clone(v)
	read = len(key) + len(value)
	return value, read, r.acct.Pass(read)
}

// unsettledEvent is the state of an unsettled event: the event, and its
// state of the delivery. inProcess is false for an event that waits for a
// delivery, whose state is in pending, and true for an event in process,
// whose state is in flight.
type unsettledEvent struct {
	event     consumerkey.ConsumerEvent
	inProcess bool
	pending   consumerkey.ConsumerPending
	flight    consumerkey.ConsumerInflight
}

// event returns the state of the event of the entry e, whether the range of
// r takes it, and the bytes of the keys and the values that it read. An
// index that names an event that the other keys of the state do not have is
// a defect of the state.
func (r *unsettledReader) event(e *unsettledEntry) (ev unsettledEvent, ok bool, read int, err error) {
	id, kt := r.o.ID, r.kt
	if !r.rng.seqIn(e.seq) {
		return unsettledEvent{}, false, 0, nil
	}
	active, err := consumerkey.ConsumerActiveKey(id, kt, e.band, e.u.EventID)
	if err != nil {
		return unsettledEvent{}, false, 0, err
	}
	v, read, err := r.lookup(active)
	if err != nil {
		return unsettledEvent{}, false, 0, err
	}
	if v != nil {
		f, err := consumerkey.DecodeConsumerInflight(v)
		if err != nil {
			return unsettledEvent{}, false, 0, err
		}
		ok := r.rng.takes(true, f.State) && r.rng.dueIn(f.DueAt)
		return unsettledEvent{event: f.Event, inProcess: true, flight: f}, ok, read, nil
	}
	if !r.rng.takes(false, 0) {
		return unsettledEvent{}, false, read, nil
	}
	key, err := consumerkey.ConsumerPendingKey(id, kt, e.band, e.u.Place, e.u.EventID)
	if err != nil {
		return unsettledEvent{}, false, 0, err
	}
	v, read, err = r.lookup(key)
	if err != nil {
		return unsettledEvent{}, false, 0, err
	}
	if v == nil {
		return unsettledEvent{}, false, 0, fmt.Errorf("an index of the unsettled events of the consumer %d names the event %d, which is neither in process nor waiting for a delivery", r.o.ID, e.seq)
	}
	p, err := consumerkey.DecodeConsumerPending(v)
	if err != nil {
		return unsettledEvent{}, false, 0, err
	}
	return unsettledEvent{event: p.Event, pending: p}, true, read, nil
}

// orderValues returns the values of a row of the entry e that hold the
// order of the read of r alone: _seq, _due_at for a read by state, and the
// column of TENANT KEY, which has one value in the events of the read. The
// other values are NULL. A page token after a row of an event that the
// range does not take is built from them.
func (r *unsettledReader) orderValues(e *unsettledEntry) ([]types.Value, error) {
	shift := 0
	if r.o.Ticks {
		shift = catalog.TickColumnCount
	}
	base := len(catalog.UnsettledSystemColumns()) + shift
	values := make([]types.Value, base+len(r.o.Events.Columns))
	values[catalog.SeqColumn] = types.Uint64Value(uint64(e.seq))
	if r.tenantPos >= 0 {
		values[base+r.tenantPos] = r.tenantValue
	}
	if r.rng.Index == UnsettledByState {
		due, ok := timeval.TimestampFromMicros(int64(e.due))
		if !ok {
			return nil, fmt.Errorf("the event %d is due at %d microseconds, outside the range of TIMESTAMP", e.seq, e.due)
		}
		values[catalog.UnsettledDueAtColumn+shift] = types.TimestampValue(due)
	}
	return values, nil
}

// tenantColumn returns the position in the columns of the events of o of
// the column of TENANT KEY, and its value in the events of the tenant kt.
// The position is -1 when the events have no TENANT KEY, or kt is no
// tenant.
func (o UnsettledOwner) tenantColumn(kt keyspace.Tenant) (int, types.Value, error) {
	return eventTenantColumn(o.Events, "consumer", o.ID, kt)
}

// eventTenantColumn returns the position in events.Columns of the TENANT KEY
// column and its value for kt. The position is -1 when events have no TENANT
// KEY or kt has no tenant ID.
func eventTenantColumn(events *catalog.EventSchema, kind string, id ids.ObjectID, kt keyspace.Tenant) (int, types.Value, error) {
	var tenantCol opt.Val[catalog.ColumnID]
	if events.HasTenant() {
		tenantCol = opt.Some(events.TenantColumn)
	}
	return tenantColumnValue(events.Columns, tenantCol, kind, id, kt)
}

// tenantColumnValue returns the position in cols of tenantCol and its typed
// value for kt, or -1 when tenantCol is absent or kt has no tenant ID.
func tenantColumnValue(cols []catalog.Column, tenantCol opt.Val[catalog.ColumnID], kind string, id ids.ObjectID, kt keyspace.Tenant) (int, types.Value, error) {
	tid, ok := kt.ID()
	colID, hasTenant := tenantCol.Get()
	if !ok || !hasTenant {
		return -1, types.Value{}, nil
	}
	pos := slices.IndexFunc(cols, func(c catalog.Column) bool { return c.ID == colID })
	if pos < 0 {
		return 0, types.Value{}, fmt.Errorf("the events of the %s %d have the tenant column ID %d, which is no column of the events", kind, id, colID)
	}
	c := cols[pos]
	k, err := tenant.Parse(kt.TypeID(), tid, "the tenant of a key of the events")
	v, ok := k.Value(c.Type.ValueType().Kind())
	if err != nil || !ok {
		return 0, types.Value{}, fmt.Errorf("the tenant of a key of the events of the %s %d is no value of the tenant column %q of the type %s", kind, id, c.Name, c.Type)
	}
	return pos, v, nil
}

// values reads the bytes of the event ev of the entry e, and returns its
// values in the order of UnsettledSystemColumns and then the columns of the
// events.
func (r *unsettledReader) values(e *unsettledEntry, ev unsettledEvent) ([]types.Value, error) {
	data, err := r.tx.StreamEventAt(logentry.StreamID(r.o.Stream), e.key, uint64(ev.event.Pos))
	if err != nil {
		return nil, err
	}
	if err := r.acct.Pass(len(data)); err != nil {
		return nil, err
	}
	se, err := logentry.DecodeStreamEvent(data)
	if err != nil {
		return nil, err
	}
	se.Seq, se.EmittedAt, se.VisibleAt = ev.event.Seq, ev.event.EmittedAt, ev.event.VisibleAt
	if !ev.inProcess {
		p := ev.pending
		return ownerEventValues(se, r.o.Ticks, r.o.Events.Columns,
			types.StringValue(StatePending),
			types.Null(),
			types.Null(),
			types.Uint64Value(p.DeliverCount),
			types.Uint64Value(p.DeferCount),
			types.Uint64Value(p.RedriveCount),
			optionalValue(p.LastError),
		)
	}
	f := ev.flight
	name, ok := stateNames[f.State]
	if !ok {
		return nil, fmt.Errorf("the event %d is in process in the state %d, which has no name", e.seq, f.State)
	}
	delivered, ok := timeval.TimestampFromMicros(int64(f.DeliveredAt))
	if !ok {
		return nil, fmt.Errorf("the event %d was delivered at %d microseconds, outside the range of TIMESTAMP", e.seq, f.DeliveredAt)
	}
	due, ok := timeval.TimestampFromMicros(int64(f.DueAt))
	if !ok {
		return nil, fmt.Errorf("the event %d is due at %d microseconds, outside the range of TIMESTAMP", e.seq, f.DueAt)
	}
	return ownerEventValues(se, r.o.Ticks, r.o.Events.Columns,
		types.StringValue(name),
		types.TimestampValue(delivered),
		types.TimestampValue(due),
		types.Uint64Value(f.DeliverCount),
		types.Uint64Value(f.DeferCount),
		types.Uint64Value(f.RedriveCount),
		optionalValue(f.LastError),
	)
}

// unsettledCursor reads the keys of one index of the unsettled events, of
// one band, from lower up to upper, in chunks of unsettledChunk keys: in the
// order of the keys, or in the reverse order when reverse is true. Each
// chunk is one read of the keys, which starts after the last key of the
// chunk before.
type unsettledCursor struct {
	tx           source.EventScanSource
	acct         *account.Statement
	lower, upper []byte
	reverse      bool
	band         consumerkey.ConsumerBand
	decode       func(b consumerkey.ConsumerBand, key, value []byte) (unsettledEntry, error)
	buf          []unsettledEntry
	done         bool
}

// errChunkFull stops the read of a chunk of keys.
var errChunkFull = errors.New("the chunk of keys is full")

// head returns the next entry of c, or nil when c has no more.
func (c *unsettledCursor) head() (*unsettledEntry, error) {
	for len(c.buf) == 0 && !c.done {
		if err := c.fill(); err != nil {
			return nil, err
		}
	}
	if len(c.buf) == 0 {
		return nil, nil
	}
	return &c.buf[0], nil
}

// fill reads the next chunk of keys of c.
func (c *unsettledCursor) fill() error {
	c.buf = c.buf[:0]
	var last []byte
	visit := func(key, value []byte) error {
		if err := c.acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		e, err := c.decode(c.band, key, value)
		if err != nil {
			return err
		}
		e.size += len(key) + len(value)
		e.key = bytes.Clone(key)
		last = e.key
		c.buf = append(c.buf, e)
		if len(c.buf) == unsettledChunk {
			return errChunkFull
		}
		return nil
	}
	var err error
	if c.reverse {
		err = c.tx.LookupRangeReverse(c.lower, c.upper, visit)
	} else {
		err = c.tx.LookupRange(c.lower, c.upper, visit)
	}
	switch {
	case err != nil && !errors.Is(err, errChunkFull):
		return err
	case len(c.buf) < unsettledChunk:
		c.done = true
	case c.reverse:
		c.upper = last
	default:
		c.lower = codec.KeyAfter(last)
	}
	return nil
}

// unsettledMerge merges the entries of its cursors in the order of due and
// then of seq, or in the reverse order: the cursors of one read are of one
// index, whose keys of one state are in that order, and the keys of a read
// by sequence number have one due.
type unsettledMerge struct {
	cursors []*unsettledCursor
	reverse bool
}

// next returns the next entry of m, and takes it from its cursor, or nil
// when m has no more.
func (m *unsettledMerge) next() (*unsettledEntry, error) {
	var best *unsettledCursor
	var bestEntry *unsettledEntry
	for _, c := range m.cursors {
		e, err := c.head()
		if err != nil {
			return nil, err
		}
		if e == nil {
			continue
		}
		if bestEntry == nil || before(*e, *bestEntry) != m.reverse {
			best, bestEntry = c, e
		}
	}
	if best == nil {
		return nil, nil
	}
	out := *bestEntry
	best.buf = best.buf[1:]
	return &out, nil
}

// before reports whether the entry a comes before b in the order of due and
// then of seq.
func before(a, b unsettledEntry) bool {
	if a.due != b.due {
		return a.due < b.due
	}
	return a.seq < b.seq
}
