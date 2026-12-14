package exec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
	err = r.scanEvents(n, rng, func(values []types.Value) error {
		more, err := out(values, account.ValuesMemorySize(values))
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

// scanEvents calls fn with the values of each event of the scan n in the
// range rng: of each visible event, or of each scheduled event, with n as
// the source of the reads.
func (r *run) scanEvents(n *plan.StreamScan, rng access.StreamRange, fn func(values []types.Value) error) error {
	if n.Scheduled {
		return access.ScanScheduled(r.tx, n, r.acct, n.Stream.StreamRef, rng, fn)
	}
	return access.ScanStream(r.tx, n, r.acct, n.Stream.StreamRef, rng, fn)
}

// streamRange returns the range that the scan n reads for the row left, in
// the environment env. ok is false when no event can be in the range.
func streamRange(n *plan.StreamScan, left []types.Value, env *bind.Env) (rng access.StreamRange, ok bool, err error) {
	s := n.Stream
	switch {
	case s.Every:
		rng.Every = true
	default:
		if id, ok := s.Tenant.Get(); ok {
			rng.Tenant = keyspace.ForTenant(s.Tenant.TypeID(), id)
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
	return Result{}, ddl.CreateStream(r.tx, p.Namespace, p.Name, p.Full, def)
}

// createQueue runs the plan p of a CREATE QUEUE, as createStream runs a
// CREATE STREAM.
func (r *run) createQueue(p *plan.CreateQueue) (Result, error) {
	id, err := r.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	def := p.Def.Clone()
	def.ID = id
	return Result{}, ddl.CreateQueue(r.tx, p.Namespace, p.Name, p.Full, def)
}

// truncateQueue runs the plan p of a TRUNCATE QUEUE, as truncateStream runs
// a TRUNCATE STREAM. The commit fails with OBJECT_NOT_FOUND when the Queue
// is gone.
func (r *run) truncateQueue(p *plan.TruncateQueue) (Result, error) {
	r.tx.UseQueue(p.ID, p.Schema, p.Object)
	r.tx.TruncateQueue(p.ID, p.Name, p.Tenant)
	access.WroteQueue(r.tx, p.ID, p.Name)
	return Result{}, nil
}

// truncateStream runs the plan p of a TRUNCATE STREAM. It deletes the events
// of the tenant of the transaction, or the events with no tenant, at the
// commit, so it reads no event, and the reads of the transaction see the
// events. The statement has no count.
func (r *run) truncateStream(p *plan.TruncateStream) (Result, error) {
	s := p.Stream
	r.tx.UseStream(s.Def.ID, s.Schema, s.Object)
	r.tx.TruncateStream(s.Def.ID, s.Name, s.Tenant)
	access.WroteStream(r.tx, s.StreamRef)
	return Result{}, nil
}

// emit runs the plan p of an EMIT. It runs the query of the parts of the
// events, and gives the transaction one event for each row, in the order
// of the rows, through EmitEvent. The events show in no read of the
// transaction: the commit adds them, and gives them their sequence numbers
// and times. The count is the number of the events that the transaction
// emits: an event whose name conflicts, with ON CONFLICT IGNORE, does not
// count.
//
// An error of the event of an element of the array of a query that gives
// one event for each element (plan.Emit.RowIndexed) names the element by
// rowIndex.
//
// RETURNING gives one row for each event that the transaction emits. An
// item that reads seq, emitted_at, or visible_at gets its value from the
// commit: the result has Complete, which the commit calls. The rows of
// RETURNING count in the working memory of the statement, and so does the
// row of each event whose item the commit evaluates.
func (r *run) emit(p *plan.Emit, env *bind.Env) (Result, error) {
	s := p.Stream
	r.tx.UseStream(s.Def.ID, s.Schema, s.Object)
	first := r.tx.Emits()
	var ret emitReturning
	if p.Items != nil {
		ret = newEmitReturning(p, r.acct)
	}
	n, at := 0, 0
	err := r.rows(p.Source, env, nil, func(row []types.Value, _ int) (bool, error) {
		e, v, err := r.event(p, row)
		if err != nil {
			return false, err
		}
		done, err := EmitEvent(r.tx, r.lead, s.StreamRef, e, v)
		if err != nil {
			return false, err
		}
		if !done.Ignored {
			n++
			if p.Items != nil {
				if err := ret.add(e, done.Receipt, env); err != nil {
					return false, err
				}
			}
		}
		if err := r.acct.Pass(0); err != nil {
			return false, err
		}
		at++
		return true, nil
	})
	if err != nil {
		if p.RowIndexed {
			return Result{}, atRow(&access.RowError{Row: at, Err: err})
		}
		return Result{}, err
	}
	if n > 0 {
		access.WroteStream(r.tx, s.StreamRef)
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
// ID of version 7 from the leader, and when it becomes visible. A NULL
// HEADERS, VISIBLE AT, VISIBLE AFTER, or NAMED fails with INVALID_VALUE.
func (r *run) event(p *plan.Emit, row []types.Value) (logentry.StreamEvent, Visibility, error) {
	var e access.Event
	at := 0
	next := func() types.Value {
		v := row[at]
		at++
		return v
	}
	typ := next()
	if typ.IsNull() {
		return logentry.StreamEvent{}, Visibility{}, dberr.New(reasons.InvalidValue, "the TYPE of the event is NULL; an event has a TYPE")
	}
	e.Type = typ.AsString()
	e.HasTenant, e.TenantTypeID, e.Tenant = access.EventTenant(p.Stream.StreamRef)
	if p.HasOrderingKey {
		if v := next(); !v.IsNull() {
			e.HasOrderingKey, e.OrderingKey = true, v.AsString()
		}
	}
	if p.HasHeaders {
		v := next()
		if v.IsNull() {
			return logentry.StreamEvent{}, Visibility{}, dberr.New(reasons.InvalidValue, "the HEADERS of the event are NULL; write a Map(STRING, STRING), or no HEADERS for an event with no headers")
		}
		for i := range v.Entries() {
			name, value := v.Entry(i)
			e.Headers = append(e.Headers, logentry.StreamHeader{Name: name.AsString(), Value: value.AsString()})
		}
	}
	if p.HasPayload {
		payload := next()
		if payload.IsNull() {
			return logentry.StreamEvent{}, Visibility{}, dberr.New(reasons.InvalidValue, "the PAYLOAD of the event is NULL; write BYTES, or no PAYLOAD for an event with an empty payload")
		}
		e.Payload = []byte(payload.AsBytes())
	}
	vis := Visibility{Kind: p.Visible, IgnoreConflict: p.IgnoreConflict}
	switch p.Visible {
	case bind.VisibleAtCommit:
	case bind.VisibleAt:
		v := next()
		if v.IsNull() {
			return logentry.StreamEvent{}, Visibility{}, dberr.New(reasons.InvalidValue, "the time of VISIBLE AT is NULL; write a TIMESTAMP, or no VISIBLE AT for an event that is visible at the commit")
		}
		vis.At = v.AsTimestamp()
	case bind.VisibleAfter:
		v := next()
		if v.IsNull() {
			return logentry.StreamEvent{}, Visibility{}, dberr.New(reasons.InvalidValue, "the period of VISIBLE AFTER is NULL; write an INTERVAL, or no VISIBLE AFTER for an event that is visible at the commit")
		}
		vis.After = v.AsInterval()
	}
	var name types.Value
	if p.Named {
		if name = next(); name.IsNull() {
			return logentry.StreamEvent{}, Visibility{}, dberr.New(reasons.InvalidValue, "the NAMED of the event is NULL; write a name, or no NAMED for an event with no name")
		}
	}
	ev, err := access.NewEvent(p.Stream.StreamRef, e, r.lead.NewV7())
	if err != nil {
		return logentry.StreamEvent{}, Visibility{}, err
	}
	if p.Named {
		ev.HasName, ev.Name = true, name.AsString()
	}
	return ev, vis, nil
}

// Visibility is when an event of an EMIT or of a structured Emit becomes
// visible: at the commit, at the time At, or the period After after the
// commit time. IgnoreConflict says what an event with a name does when its
// tenant has a scheduled event with the same name in the Stream: it is not
// emitted when IgnoreConflict is true, and fails otherwise.
type Visibility struct {
	Kind           bind.Visible
	At             timeval.Timestamp
	After          timeval.Interval
	IgnoreConflict bool
}

// eventNameMaxBytes is the longest name of an event.
const eventNameMaxBytes = commitrequest.MaxEventNameBytes

// EmitEvent gives tx the event e of the Stream s, which becomes visible as v
// says, and returns what tx did with it: an EMIT and a structured Emit give
// each event through it. The name of e, when it has one, is 1 to
// eventNameMaxBytes bytes of UTF-8 with no control character, or the event
// fails with INVALID_VALUE. An event that becomes visible at the time of v,
// or after its period, gets a schedule with a random token for its receipt,
// from lead. The commit fails with VALUE_OUT_OF_RANGE when the commit time
// plus the period is after the last instant of TIMESTAMP.
func EmitEvent(tx Txn, lead Leader, s catalog.StreamRef, e logentry.StreamEvent, v Visibility) (txn.Emitted, error) {
	sch := commitrequest.Schedule{LatestMicros: timeval.MaxTimestampMicros, IgnoreConflict: v.IgnoreConflict}
	switch v.Kind {
	case bind.VisibleAtCommit:
		if e.HasName {
			return txn.Emitted{}, errors.New("the event has a name, and becomes visible at the commit")
		}
	case bind.VisibleAt:
		sch.Kind, sch.AtMicros = commitrequest.ScheduleAt, v.At.Micros()
	case bind.VisibleAfter:
		sch.Kind, sch.AfterMicros = commitrequest.ScheduleAfter, v.After.Micros()
	}
	if sch.Kind != commitrequest.ScheduleNone {
		u := lead.NewV4()
		sch.Token = binary.BigEndian.Uint64(u[:8]) ^ binary.BigEndian.Uint64(u[8:])
	}
	if e.HasName {
		if err := checkEventName(e.Name); err != nil {
			return txn.Emitted{}, err
		}
	}
	return tx.Emit(s.Def.ID, s.Name, e, sch, access.EventWriteSize(e))
}

// checkEventName checks the name of an event: 1 to eventNameMaxBytes bytes
// of UTF-8 with no control character.
func checkEventName(name string) error {
	switch {
	case name == "":
		return dberr.New(reasons.InvalidValue, "the name of the event is empty; a name has at least one byte")
	case len(name) > eventNameMaxBytes:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the name of the event has %d bytes, more than the limit of %d bytes", len(name), eventNameMaxBytes))
	case !utf8.ValidString(name):
		return dberr.New(reasons.InvalidValue, "the name of the event is not valid UTF-8")
	case strings.IndexFunc(name, unicode.IsControl) >= 0:
		return dberr.New(reasons.InvalidValue, "the name of the event has a control character, which a name does not take")
	}
	return nil
}

// cancel runs the plan p of a CANCEL. A NULL receipt fails with
// INVALID_VALUE. The statement cancels the event of the receipt as
// cancelReceipt does, and its count is 1.
func (r *run) cancel(p *plan.Cancel, env *bind.Env) (Result, error) {
	if p.Receipt == nil {
		return r.cancelNamed(p, env)
	}
	v, err := p.Receipt.Eval(nil, env)
	if err != nil {
		return Result{}, err
	}
	if v.IsNull() {
		return Result{}, dberr.New(reasons.InvalidValue, "the receipt of CANCEL is NULL; CANCEL takes the receipt of a scheduled event")
	}
	if err := cancelReceipt(r.tx, v.AsString()); err != nil {
		return Result{}, err
	}
	return Result{Count: 1}, nil
}

// cancelReceipt gives tx the deletion of the scheduled event that the
// receipt s names, at the commit, where the Adjudicator checks that the
// event is still scheduled. So it reads no key of the event. A string that
// is not the receipt of a scheduled event of a Stream that exists fails with
// RECEIPT_INVALID, and the receipt of an event of another tenant than the
// transaction with TENANT_MISMATCH, as receiptTenant says. The commit
// requires that the Stream still exists: a dropped Stream makes the receipts
// of its events invalid.
func cancelReceipt(tx Txn, s string) error {
	rc, err := keyspace.DecodeReceipt(s)
	if err != nil || rc.Kind != keyspace.ReceiptScheduled {
		return dberr.New(reasons.ReceiptInvalid, "the receipt of CANCEL is not the receipt of a scheduled event")
	}
	if err := receiptTenant(tx, rc.Tenant); err != nil {
		return err
	}
	stream := catalog.ObjectID(rc.ObjectID)
	d, found, err := tx.Catalog().Descriptor(stream)
	if err != nil {
		return err
	}
	if _, ok := d.(*catalog.Stream); !found || !ok {
		return receiptOfNoStream()
	}
	if err := tx.Cancel(rc); err != nil {
		return err
	}
	tx.Require(receiptStream{id: stream})
	return nil
}

// receiptTenant fails with TENANT_MISMATCH when the receipt of an event of
// the tenant tn names an event of another tenant than tx: a transaction
// with a tenant ID settles and cancels the events of its tenant, the same
// tenant type and the same tenant ID, and one without a tenant ID the
// events with no tenant.
func receiptTenant(tx Txn, tn keyspace.Tenant) error {
	txID, tenanted := tx.Tenant().Get()
	id, has := tn.ID()
	switch {
	case tenanted && !has:
		return dberr.New(reasons.TenantMismatch, "the receipt names an event with no tenant; a transaction with a tenant ID settles and cancels only the events of its tenant")
	case tenanted && (id != txID || tn.TypeID() != tx.Tenant().TypeID()):
		return dberr.New(reasons.TenantMismatch, "the receipt names an event of another tenant than the transaction; a transaction with a tenant ID settles and cancels only the events of its tenant")
	case !tenanted && has:
		return dberr.New(reasons.TenantMismatch, "the receipt names an event of a tenant; a transaction without a tenant ID settles and cancels only the events with no tenant, so specify the tenant ID on the request")
	}
	return nil
}

// cancelNamed runs the plan p of a CANCEL FROM <stream> NAMED <name>. It
// cancels the scheduled event with the name of the tenant of the
// transaction in the Stream, or of no tenant in a transaction without a
// tenant ID, as the transaction sees it. The count is 1 when there is such
// an event, and 0 otherwise. A NULL name, and a name that no event can
// have, fail with INVALID_VALUE, as in an EMIT.
func (r *run) cancelNamed(p *plan.Cancel, env *bind.Env) (Result, error) {
	s := p.Stream
	r.tx.UseStream(s.Def.ID, s.Schema, s.Object)
	v, err := p.Name.Eval(nil, env)
	if err != nil {
		return Result{}, err
	}
	if v.IsNull() {
		return Result{}, dberr.New(reasons.InvalidValue, "the NAMED of CANCEL is NULL; CANCEL FROM <stream> NAMED takes the name of a scheduled event")
	}
	name := v.AsString()
	if err := checkEventName(name); err != nil {
		return Result{}, err
	}
	has, typeID, tenant := access.EventTenant(s.StreamRef)
	tn := keyspace.NoTenant()
	if has {
		tn = keyspace.ForTenant(typeID, tenant)
	}
	canceled, err := r.tx.CancelNamed(s.Def.ID, s.Name, tn, name)
	if err != nil || !canceled {
		return Result{}, err
	}
	return Result{Count: 1}, nil
}

// receiptOfNoStream returns the RECEIPT_INVALID error of a receipt whose
// Stream does not exist.
func receiptOfNoStream() error {
	return dberr.New(reasons.ReceiptInvalid, "the receipt of CANCEL names an event of a stream that does not exist; the drop of a stream makes the receipts of its events invalid")
}

// receiptStream is the condition that the Stream with the object ID id, of
// the receipt of a CANCEL, still exists at the commit.
type receiptStream struct {
	id catalog.ObjectID
}

// Check returns RECEIPT_INVALID when state has no definition of the Stream.
func (c receiptStream) Check(state txn.State) error {
	_, found, err := state.Get(catalog.DescriptorKey(c.id))
	if err != nil {
		return err
	}
	if !found {
		return receiptOfNoStream()
	}
	return nil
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
	return x.Slot == catalog.SeqColumn || x.Slot == catalog.EmittedAtColumn || x.Slot == catalog.VisibleAtColumn
}

// add adds the row of RETURNING of the event e, whose receipt is receipt,
// or empty for an event that becomes visible at the commit. The items that
// read a value that the commit gives are NULL until the commit completes
// them.
func (ret *emitReturning) add(e logentry.StreamEvent, receipt string, env *bind.Env) error {
	values, err := access.EventValues(e)
	if err != nil {
		return err
	}
	if receipt == "" {
		values = append(values, types.Null())
	} else {
		values = append(values, types.StringValue(receipt))
	}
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
	if err := ret.acct.Hold(account.CollectedRowSize(row)); err != nil {
		return err
	}
	ret.rows = append(ret.rows, row)
	if ret.events != nil {
		if err := ret.acct.Hold(account.CollectedRowSize(values)); err != nil {
			return err
		}
		ret.events = append(ret.events, values)
	}
	return nil
}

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
		catalog.SeqColumn:       types.Uint64Value(a.Seq),
		catalog.EmittedAtColumn: types.TimestampValue(emitted),
		catalog.VisibleAtColumn: types.TimestampValue(visible),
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
