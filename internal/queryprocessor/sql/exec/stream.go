package exec

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func init() { register((*run).streamScan) }

// streamScan runs the StreamScan n: it reads the events of its Stream in
// the range that the values of its bounds give for the row left of the
// items of FROM before it, and passes each event as a row. A bound whose
// value is NULL leaves no event, and a bound whose evaluation fails, or
// whose value has another type than its column, narrows nothing: the
// statement then evaluates its term on each event.
func (r *run) streamScan(n *plan.StreamScan, env *bind.Env, left []types.Value, out emit) error {
	rng, ok, err := streamRange(n, left, env)
	if err != nil || !ok {
		return err
	}
	err = access.ScanStream(r.tx, n, r.acct, n.Stream.Stream, rng, func(values []types.Value) error {
		more, err := out(values, access.ValuesSize(values))
		switch {
		case err != nil:
			return err
		case !more:
			return errEnough
		}
		return nil
	})
	if errors.Is(err, errEnough) {
		return nil
	}
	return err
}

// streamRange returns the range that the scan n reads for the row left, in
// the environment env. ok is false when no event can be in the range.
func streamRange(n *plan.StreamScan, left []types.Value, env *bind.Env) (rng access.StreamRange, ok bool, err error) {
	s := n.Stream
	switch {
	case n.Pinned && n.TenantNull:
		rng.Tenant = keyspace.NoTenant()
	case n.Pinned:
		v, err := n.Tenant.Eval(left, env)
		switch {
		case err != nil:
			rng.Every = true
		case v.IsNull() || v.Kind() != types.String:
			return rng, false, nil
		default:
			rng.Tenant = keyspace.ForTenant(v.AsString())
		}
	case s.Every:
		rng.Every = true
	default:
		if id, ok := s.Tenant.Get(); ok {
			rng.Tenant = keyspace.ForTenant(id)
		}
	}
	if rng.Every {
		return rng, true, nil
	}
	rng.ByTime = n.ByTime
	for _, b := range n.Lower {
		v, ok, empty := streamBound(b, n.ByTime, true, left, env)
		switch {
		case empty:
			return rng, false, nil
		case !ok:
		case n.ByTime && (!rng.HasLower || v.time > rng.TimeLower):
			rng.HasLower, rng.TimeLower = true, v.time
		case !n.ByTime && (!rng.HasLower || v.seq > rng.SeqLower):
			rng.HasLower, rng.SeqLower = true, v.seq
		}
	}
	for _, b := range n.Upper {
		v, ok, empty := streamBound(b, n.ByTime, false, left, env)
		switch {
		case empty:
			return rng, false, nil
		case !ok:
		case n.ByTime && (!rng.HasUpper || v.time < rng.TimeUpper):
			rng.HasUpper, rng.TimeUpper = true, v.time
		case !n.ByTime && (!rng.HasUpper || v.seq < rng.SeqUpper):
			rng.HasUpper, rng.SeqUpper = true, v.seq
		}
	}
	return rng, true, nil
}

// indexValue is a value of an index of a Stream: a sequence number, or
// emitted_at in microseconds.
type indexValue struct {
	seq  uint64
	time int64
}

// streamBound returns the bound b of a scan of the index by time when
// byTime is true, and else by sequence number, as the first value of the
// range for a lower bound, and the first value after it for an upper one.
// ok is false when b narrows nothing. empty is true when no value is in the
// range: the value is NULL, or no value is after it, or before it.
func streamBound(b plan.Bound, byTime, lower bool, left []types.Value, env *bind.Env) (v indexValue, ok, empty bool) {
	x, err := b.Value.Eval(left, env)
	switch {
	case err != nil:
		return indexValue{}, false, false
	case x.IsNull():
		return indexValue{}, false, true
	}
	// past says that the value itself is out of the range: an exclusive
	// lower bound, or an inclusive upper one, takes the next value.
	past := lower != b.Inclusive
	if byTime {
		if x.Kind() != types.Timestamp {
			return indexValue{}, false, false
		}
		t := x.AsTimestamp().Micros()
		if past {
			if t == math.MaxInt64 {
				return indexValue{}, false, lower
			}
			t++
		}
		return indexValue{time: t}, true, false
	}
	var seq uint64
	if k := x.Kind(); k == types.Uint64 {
		seq = x.AsUint64()
	} else if k != types.Int64 {
		return indexValue{}, false, false
	} else if i := x.AsInt64(); i < 0 {
		// Every sequence number is above a negative value.
		return indexValue{}, false, !lower
	} else {
		seq = uint64(i)
	}
	if past {
		if seq == math.MaxUint64 {
			return indexValue{}, false, lower
		}
		seq++
	}
	return indexValue{seq: seq}, true, false
}

// createStream runs the plan p of a CREATE STREAM. The Stream gets an object
// ID that the instance never gave, which is not a read of the transaction.
func (r *run) createStream(p *plan.CreateStream) (Result, error) {
	id, err := r.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	def := p.Def.Clone()
	def.ID = id
	return Result{}, access.CreateStream(r.tx, p.Namespace, p.Name, p.Full, def)
}

// truncateStream runs the plan p of a TRUNCATE STREAM. It deletes the events
// of the tenant of the transaction, or the events with no tenant, at the
// commit, so it reads no event, and the reads of the transaction see the
// events. The statement has no count.
func (r *run) truncateStream(p *plan.TruncateStream, env *bind.Env) (Result, error) {
	s := p.Stream
	r.tx.UseStream(s.Def.ID, s.Schema, s.Object)
	tid, has := s.Tenant.Get()
	if p.Tenant != nil {
		id, err := r.namedTenant(p.Tenant, "FOR TENANT", env)
		if err != nil {
			return Result{}, err
		}
		tid, has = id.Get()
	}
	r.tx.TruncateStream(s.Def.ID, s.Name, has, tid)
	access.WroteStream(r.tx, s.Stream)
	return Result{}, nil
}

// emit runs the plan p of an EMIT. It runs the query of the parts of the
// events, and gives the transaction one event for each row, in the order
// of the rows. The events show in no read of the transaction: the commit
// adds them, and gives them their sequence numbers and times. The count is
// the number of the events.
//
// RETURNING gives one row for each event. An item that reads seq,
// emitted_at, or visible_at gets its value from the commit: the result has
// Complete, which the commit calls. The rows of RETURNING count in the
// working memory of the statement, and so does the row of each event whose
// item the commit evaluates.
func (r *run) emit(p *plan.Emit, env *bind.Env) (Result, error) {
	s := p.Stream
	r.tx.UseStream(s.Def.ID, s.Schema, s.Object)
	first := r.tx.Emits()
	var ret emitReturning
	if p.Items != nil {
		ret = newEmitReturning(p, r.acct)
	}
	n := 0
	err := r.rows(p.Source, env, nil, func(row []types.Value, _ int) (bool, error) {
		e, err := r.event(p, row)
		if err != nil {
			return false, err
		}
		if _, err := r.tx.Emit(s.Def.ID, s.Name, e, access.EventWriteSize(e)); err != nil {
			return false, err
		}
		n++
		if p.Items != nil {
			if err := ret.add(e, env); err != nil {
				return false, err
			}
		}
		return true, r.acct.Pass(0)
	})
	if err != nil {
		return Result{}, err
	}
	if n > 0 {
		access.WroteStream(r.tx, s.Stream)
	}
	if p.Items == nil {
		return Result{Count: uint64(n)}, nil
	}
	res := Result{Count: uint64(n), Columns: p.Columns, Rows: ret.rows}
	if ret.deferred {
		res.Complete = ret.complete(first, env)
	}
	return res, nil
}

// event returns the event of the EMIT p that the parts row give, with an
// ID of version 7 from the leader.
func (r *run) event(p *plan.Emit, row []types.Value) (logentry.StreamEvent, error) {
	var e access.Event
	at := 0
	next := func() types.Value {
		v := row[at]
		at++
		return v
	}
	typ := next()
	if typ.IsNull() {
		return logentry.StreamEvent{}, dberr.New(reasons.InvalidValue, "the TYPE of the event is NULL; an event has a TYPE")
	}
	e.Type = typ.AsString()
	var named tenant.ID
	hasTenant := false
	if p.HasTenant {
		if v := next(); !v.IsNull() {
			id, err := tenant.Of(v, "the TENANT of the event")
			if err != nil {
				return logentry.StreamEvent{}, err
			}
			named, hasTenant = id, true
		}
	}
	var err error
	if e.HasTenant, e.Tenant, err = access.EventTenant(p.Stream.Stream, hasTenant, named); err != nil {
		return logentry.StreamEvent{}, err
	}
	if p.HasOrderingKey {
		if v := next(); !v.IsNull() {
			e.HasOrderingKey, e.OrderingKey = true, v.AsString()
		}
	}
	for _, name := range p.Headers {
		v := next()
		if v.IsNull() {
			//msgcheck:allow the name of a header is a name that the statement writes, as the name of a column is
			return logentry.StreamEvent{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the value of the header %s is NULL; a header has a STRING value", name))
		}
		e.Headers = append(e.Headers, logentry.StreamHeader{Name: name, Value: v.AsString()})
	}
	payload := next()
	if payload.IsNull() {
		return logentry.StreamEvent{}, dberr.New(reasons.InvalidValue, "the PAYLOAD of the event is NULL; an event has a PAYLOAD of BYTES")
	}
	e.Payload = []byte(payload.AsBytes())
	return access.NewEvent(p.Stream.Stream, e, r.lead.NewV7())
}

// emitReturning collects the rows of RETURNING of an EMIT.
type emitReturning struct {
	p    *plan.Emit
	acct *account.Statement
	rows [][]types.Value
	// deferred is true when an item reads a value that the commit gives.
	// events holds the row of each event, when an item that is not one of
	// those columns alone reads one of them, and is nil otherwise.
	deferred bool
	events   [][]types.Value
}

// newEmitReturning returns the collector of the rows of RETURNING of the
// EMIT p, which holds them in acct.
func newEmitReturning(p *plan.Emit, acct *account.Statement) emitReturning {
	ret := emitReturning{p: p, acct: acct, rows: [][]types.Value{}}
	for i, d := range p.Deferred {
		if !d {
			continue
		}
		ret.deferred = true
		if !committedColumn(p.Items[i]) {
			ret.events = [][]types.Value{}
		}
	}
	return ret
}

// committedColumn reports whether x is one of the columns seq, emitted_at,
// and visible_at alone.
func committedColumn(x *bind.Expr) bool {
	return x.Slot == access.SeqColumn || x.Slot == access.EmittedAtColumn || x.Slot == access.VisibleAtColumn
}

// add adds the row of RETURNING of the event e. The items that read a value
// that the commit gives are NULL until the commit completes them.
func (ret *emitReturning) add(e logentry.StreamEvent, env *bind.Env) error {
	values, err := access.EventValues(e)
	if err != nil {
		return err
	}
	values = append(values, types.Null())
	row := make([]types.Value, len(ret.p.Items))
	for j, x := range ret.p.Items {
		if ret.p.Deferred[j] {
			continue
		}
		v, err := x.Eval(values, env)
		if err != nil {
			return err
		}
		row[j] = v
	}
	if err := ret.acct.Hold(access.ValuesSize(row) + committedSize*len(row)); err != nil {
		return err
	}
	ret.rows = append(ret.rows, row)
	if ret.events != nil {
		if err := ret.acct.Hold(access.ValuesSize(values)); err != nil {
			return err
		}
		ret.events = append(ret.events, values)
	}
	return nil
}

// committedSize is the most bytes of a value that the commit gives a row of
// RETURNING, which the row holds before the commit: a UINT64 or a TIMESTAMP.
const committedSize = 10

// complete returns the function that completes the rows of RETURNING with
// the values that the commit gives the events. The events of the statement
// are the events of the transaction from the index first, in the order of
// the rows.
func (ret *emitReturning) complete(first int, env *bind.Env) func([]commitrequest.AssignedEmit) error {
	return func(emits []commitrequest.AssignedEmit) error {
		if first+len(ret.rows) > len(emits) {
			return fmt.Errorf("the commit gave %d events, and the EMIT returned the events %d to %d", len(emits), first, first+len(ret.rows))
		}
		for i, row := range ret.rows {
			a := emits[first+i]
			committed, err := committedValues(a)
			if err != nil {
				return err
			}
			var event []types.Value
			if ret.events != nil {
				event = ret.events[i]
				for pos, v := range committed {
					event[pos] = v
				}
			}
			for j, x := range ret.p.Items {
				if !ret.p.Deferred[j] {
					continue
				}
				if v, ok := committed[x.Slot]; ok {
					row[j] = v
					continue
				}
				v, err := x.Eval(event, env)
				if err != nil {
					return err
				}
				row[j] = v
			}
		}
		return nil
	}
}

// committedValues returns the values of the columns seq, emitted_at, and
// visible_at that the commit gave an event, by their positions.
func committedValues(a commitrequest.AssignedEmit) (map[int]types.Value, error) {
	emitted, err := timestamp(a.EmittedAt)
	if err != nil {
		return nil, err
	}
	visible, err := timestamp(a.VisibleAt)
	if err != nil {
		return nil, err
	}
	return map[int]types.Value{
		access.SeqColumn:       types.Uint64Value(a.Seq),
		access.EmittedAtColumn: types.TimestampValue(emitted),
		access.VisibleAtColumn: types.TimestampValue(visible),
	}, nil
}

// timestamp returns the TIMESTAMP of the time t, which the commit gave.
func timestamp(t time.Time) (timeval.Timestamp, error) {
	ts, ok := timeval.TimestampFromMicros(t.UnixMicro())
	if !ok {
		return timeval.Timestamp{}, fmt.Errorf("the commit gave the time %d, outside the range of TIMESTAMP", t.UnixMicro())
	}
	return ts, nil
}
