package streamcheck

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The checks of the Streams run on the history and the committed entries of
// a run on a server, as a part of CheckTransactions. They follow the events
// through the entries, in the commit order: the events that each entry
// appends to the Stream layer, and the keys of the index by sequence number,
// which make an event a part of its Stream. An event is in its Stream from
// the entry that puts its key of that index up to the entry that deletes the
// key, or a range that holds it: a delete of the oldest events, of the
// events that are too old, a TRUNCATE STREAM, a PURGE TENANT, or the drop
// of the Stream. A read of a Stream reads that index, so the events that the
// index holds are the events that a read can return. A scheduled event is
// in the scheduled index before it is in that index (schedcheck.go). The
// checks take the limits of each Stream from the load (loadStreams), and
// check that the entry that creates the Stream gives it these limits.
//
//   - TX-2: the committed entry of a batch appends exactly the events of the
//     EMIT statements, of the INSERT INTO dead_letters() statements, and of
//     the structured EmitMutations of the batch, with their Streams, types,
//     ordering keys, headers, and payloads, and with the value of each typed
//     column of the definition of the Stream or the Queue: the value of the
//     row of VALUES or of FROM, its DEFAULT, or the value of its expression
//     (emitRows). A failed batch whose EMIT breaks the rules of the columns,
//     or passes the limit of 365 days of VISIBLE AT or VISIBLE AFTER, can
//     give its error (emitFails). An entry
//     without a batch appends no event. After the entry of a TRUNCATE STREAM
//     or a PURGE TENANT, the Stream holds no event of its tenant, or of no
//     tenant, that an entry before it appended, or that an EMIT before it in
//     the batch emitted. An entry deletes no event of the Stream layer that
//     the index still holds. A read returns only the events of committed
//     entries, and no event that the entry of a batch deleted at or before
//     the commit of a batch that succeeded before the read started. A read
//     with no request that writes before it in its life returns each event
//     that the Streams hold from the last commit of a batch before it to
//     the first commit of a batch after it, and only events that they hold
//     at some point between them.
//   - EV-1: no two committed events have the same event ID, and a read and
//     the answer of a commit give an event the ID, the sequence number, the
//     times, the content, and the values of the columns that its entry gives
//     it. The sequence numbers
//     of the events of a Stream and a tenant, and of a Stream and no tenant,
//     grow in the commit order.
//   - EV-9: after each committed entry, the visible and the scheduled
//     events of a Stream on a shard have at most its max_size bytes, and
//     those of each tenant at most its max_size_per_tenant. The size of an
//     event is the bytes of its payload, and of the name and the value of
//     each header. The events of a Queue that wait or are in process are in
//     the state of the Queue, whose limits the checks of the Consumers
//     check (consumercheck.go).
//   - EV-5: no event becomes visible more than 365 days after its commit
//     time, as VISIBLE AT and VISIBLE AFTER take no later time.
//   - TN-1: the events that the entry of a batch with a tenant ID appends
//     have that tenant, and those of a batch without one have no tenant. A
//     read with a tenant ID returns only events of that tenant.
//   - TN-2: a read follows a PURGE TENANT when the purge committed at or
//     before the commit of a batch that succeeded before the read started,
//     which the purge itself can be, or in an earlier life of the server.
//     Such a read returns no event of the tenant that an entry before the
//     purge appended.
//
// The checks name the tenant of an event by its tenant ref (tenantRef), as
// the requests do. The messages name the events by their tags (EventTag),
// and hold no payload.

// isStreamKey reports whether key is a key of the state of the Streams: of
// the kinds stream_event, stream_meta, and stream_end.
func IsStreamKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && (k == keys.StreamEvent || k == keys.StreamMeta || k == keys.StreamEnd)
}

// isStreamRange reports whether the range r deletes keys of the state of the
// Streams.
func IsStreamRange(r logentry.TableDeleteRange) bool {
	for _, k := range []keys.Kind{keys.StreamEvent, keys.StreamMeta, keys.StreamEnd} {
		if bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0 {
			return true
		}
	}
	return false
}

// sameStream returns an error when d is not the definition that the
// statement s of the load gives its Stream.
func SameStream(s *syntax.CreateStream, d *catalog.Stream) error {
	name := s.Name.Name.Name
	spec, ok := workload.StreamSpecOf(name)
	if !ok {
		return fmt.Errorf("the load has no Stream %s", name)
	}
	if d == nil {
		return errors.New("the entry has no definition of the Stream")
	}
	want := catalog.Stream{ID: d.ID, OnFull: catalog.OnFullReject}
	if err := sameEventColumns(spec, d.Schema); err != nil {
		return err
	}
	// sameEventColumns checks the columns of the events, which have the
	// object IDs of the catalog.
	want.Schema = d.Schema
	if spec.DropOldest {
		want.OnFull = catalog.OnFullDropOldest
	}
	if spec.MaxAge > 0 {
		want.HasMaxAge, want.MaxAgeMicros = true, spec.MaxAge.Microseconds()
	}
	if spec.MaxSize > 0 {
		want.HasMaxSize, want.MaxSizeBytes = true, spec.MaxSize
	}
	if spec.MaxSizePerTenant > 0 {
		want.HasMaxSizePerTenant, want.MaxSizePerTenantBytes = true, spec.MaxSizePerTenant
	}
	// CREATE CONSUMER writes the Consumers of a Stream, which the checks of
	// the Consumers compare (checkConsumerDefs).
	want.Consumers = d.Consumers
	if !reflect.DeepEqual(*d, want) {
		return fmt.Errorf("the definition has the settings %+v, and the statement gives %+v", *d, want)
	}
	return nil
}

// sameEventColumns returns an error when e is not the definition of the
// events of the columns of the Stream or the Queue spec: the columns of its
// shape, with TENANT KEY when its shape has one.
func sameEventColumns(spec workload.StreamSpec, e catalog.EventSchema) error {
	var names []string
	for _, c := range e.Columns {
		names = append(names, c.Name)
	}
	if !slices.Equal(names, spec.Shape.Names) || e.HasTenant() == spec.Global() {
		return fmt.Errorf("the events have the columns %v and the TENANT KEY %v, and the statement gives %v, with TENANT KEY %v", names, e.HasTenant(), spec.Shape.Names, !spec.Global())
	}
	return nil
}

// sameQueue returns an error when d is not the definition that the
// statement s of the load gives its Queue.
func SameQueue(s *syntax.CreateQueue, d *catalog.Queue) error {
	name := s.Name.Name.Name
	spec, ok := workload.StreamSpecOf(name)
	if !ok || !spec.Queue {
		return fmt.Errorf("the load has no Queue %s", name)
	}
	if d == nil {
		return errors.New("the entry has no definition of the Queue")
	}
	if err := sameEventColumns(spec, d.Schema); err != nil {
		return err
	}
	want := spec.QDef
	want.ID, want.Schema = d.ID, d.Schema
	if !reflect.DeepEqual(*d, want) {
		return fmt.Errorf("the definition has the settings %+v, and the statement gives %+v", *d, want)
	}
	return nil
}

// committedEvent is an event that a committed entry appended to a Stream of
// the Stream layer of a shard.
type committedEvent struct {
	event  logentry.StreamEvent
	stream logentry.StreamID
	shard  ids.ShardID
	pos    uint64
	lsn    logentry.LSN
	// heldAt is the LSN of the entry that put the key of the event in the
	// index by sequence number, and removedAt that of the entry that deleted
	// it, or 0. removedBy is the operation of the batch of that entry, or -1.
	heldAt, removedAt logentry.LSN
	removedBy         int
	// schedAt is the LSN of the entry that put the key of the event in the
	// scheduled index by event ID, and unschedAt that of the entry that
	// deleted it, or 0. unschedBy is the operation of the batch of that
	// entry, or -1. sched is the value of that key.
	schedAt, unschedAt logentry.LSN
	unschedBy          int
	sched              streamkey.StreamScheduled
	// canceledAt is the LSN of the committed entry of a CANCEL of the event,
	// or 0, and canceledBy the operation of its batch.
	canceledAt logentry.LSN
	canceledBy int
	// counted says that the bytes of the event count in the limits of its
	// Stream: the event is visible or scheduled.
	counted bool
	// dlqOf is the name of the Consumer or the Queue whose DLQ INSERT INTO
	// dead_letters() put the event in, or "".
	dlqOf string
	// extensions are the visible_at that the extensions of the event gave
	// it while it was scheduled, in the commit order.
	extensions []int64
	// delivered says that the delivery of EMIT ASYNC INTO stored the event:
	// its entry writes the record of the store, and has no batch.
	delivered bool
}

// tag returns the tag of the event, which begins its payload, for the
// messages.
func (e *committedEvent) tag() string {
	if e.event.HasTick {
		return checkcore.TickTag(checkcore.EventIDText(e.event.EventID))
	}
	return checkcore.PayloadTag([]byte(e.payload()))
}

// visibleAt returns the visible_at of the event: of its entry, or of the
// last extension of the event while it was scheduled.
func (e *committedEvent) visibleAt() int64 {
	if n := len(e.extensions); n > 0 {
		return e.extensions[n-1]
	}
	return int64(e.event.VisibleAt)
}

// payload returns the payload of the event, which its columns hold, or the
// value of its header tagHeader for an event without columns.
func (e *committedEvent) payload() string {
	if _, payload := checkcore.EventText(e.event); payload != "" {
		return payload
	}
	for _, h := range e.event.Headers {
		if h.Name == workload.TagHeader {
			return h.Value.Raw()
		}
	}
	return ""
}

// heldThrough reports whether the index held the event at each LSN from lo
// to hi, and heldIn whether it held it at some LSN from lo to hi.
func (e *committedEvent) heldThrough(lo, hi logentry.LSN) bool {
	return e.heldAt != 0 && e.heldAt <= lo && (e.removedAt == 0 || hi < e.removedAt)
}

func (e *committedEvent) heldIn(lo, hi logentry.LSN) bool {
	return e.heldAt != 0 && e.heldAt <= hi && (e.removedAt == 0 || lo < e.removedAt)
}

// scheduledAtLSN reports whether the scheduled index held the event at lsn.
func (e *committedEvent) scheduledAtLSN(lsn logentry.LSN) bool {
	return e.schedAt != 0 && e.schedAt <= lsn && (e.unschedAt == 0 || lsn < e.unschedAt)
}

// scheduledThrough reports whether the scheduled index held the event at
// each LSN from lo to hi, and scheduledIn whether it held it at some LSN
// from lo to hi.
func (e *committedEvent) scheduledThrough(lo, hi logentry.LSN) bool {
	return e.schedAt != 0 && e.schedAt <= lo && (e.unschedAt == 0 || hi < e.unschedAt)
}

func (e *committedEvent) scheduledIn(lo, hi logentry.LSN) bool {
	return e.schedAt != 0 && e.schedAt <= hi && (e.unschedAt == 0 || lo < e.unschedAt)
}

// eventPlace is a position of a Stream of the Stream layer of a shard.
type eventPlace struct {
	shard  ids.ShardID
	stream logentry.StreamID
	pos    uint64
}

// heldScope is the events that a Stream holds on a shard: all of them, or
// those of one tenant, or of no tenant, when tenant is true.
type heldScope struct {
	shard     ids.ShardID
	stream    logentry.StreamID
	tenant    bool
	hasTenant bool
	id        string
}

// seqScope is the events of a Stream and a tenant, or of a Stream and no
// tenant, whose sequence numbers grow in the commit order.
type seqScope struct {
	stream    logentry.StreamID
	hasTenant bool
	tenant    string
}

// seqAt is the sequence number of an event and the LSN of its entry.
type seqAt struct {
	seq uint64
	lsn logentry.LSN
}

// streamChecker holds what the checks of the Streams have read of the
// committed entries so far.
type Checker struct {
	// names holds the name of each Stream that a committed entry created,
	// and ids the Stream of each name that no committed entry dropped.
	names map[logentry.StreamID]string
	ids   map[string]logentry.StreamID
	// byID holds each committed event by its event ID, and at by its place.
	byID map[[16]byte]*committedEvent
	at   map[eventPlace]*committedEvent
	// held holds the event of each key of the index by sequence number that
	// each shard holds, sched the event of each key of the scheduled index
	// by event ID, and bytes the bytes of the visible and the scheduled
	// events of each scope.
	held  map[ids.ShardID]map[string]*committedEvent
	sched map[ids.ShardID]map[string]*committedEvent
	bytes map[heldScope]uint64
	// named holds the scheduled events of each name.
	named map[nameScope]map[*committedEvent]bool
	// lastSeq holds the last event of each scope of the sequence numbers.
	lastSeq map[seqScope]seqAt
	// appended holds the events that each committed entry appended, in the
	// order of the entry.
	appended map[logentry.LSN][]*committedEvent
	// lastLSN is the LSN of the last commit.
	lastLSN logentry.LSN
	// tables holds the shape of the events of each Stream and each Queue of
	// the load by its name, as the last entry that created it gives it
	// (eventTable), and queues the Queues of the load by their IDs.
	tables map[string]*catalog.Table
	queues map[logentry.StreamID]bool
	// namedCancels counts the committed CANCEL statements with NAMED that
	// canceled an event.
	namedCancels uint64
	// extends holds the number of the lone extensions with Extend of each
	// scheduled event that succeeded, and the number of those whose outcome
	// is unknown, which readExtends reads, and extended the number of the
	// committed entries that extended it.
	extends, unknownExtends, extended map[[16]byte]int
}

func NewChecker() Checker {
	return Checker{
		names: map[logentry.StreamID]string{}, ids: map[string]logentry.StreamID{},
		byID: map[[16]byte]*committedEvent{}, at: map[eventPlace]*committedEvent{},
		held: map[ids.ShardID]map[string]*committedEvent{}, sched: map[ids.ShardID]map[string]*committedEvent{}, bytes: map[heldScope]uint64{},
		named: map[nameScope]map[*committedEvent]bool{}, lastSeq: map[seqScope]seqAt{}, appended: map[logentry.LSN][]*committedEvent{},
		tables: map[string]*catalog.Table{}, queues: map[logentry.StreamID]bool{},
		extends: map[[16]byte]int{}, unknownExtends: map[[16]byte]int{}, extended: map[[16]byte]int{},
	}
}

type wantEvent = checkcore.WantEvent
type wantVis = checkcore.WantVis

// content returns w without its step, its visibility, and its DLQ, as
// eventContent gives an event.
// visibleAt returns the visible_at that an event with the visibility v that
// commits at the time emitted has: the time of VISIBLE AT, or the commit
// time plus the period of VISIBLE AFTER, when it is after the commit time,
// and the commit time otherwise.
// eventContent returns the content of the event e of the Stream name in the
// form of a wantEvent, without its step: with the values of its columns as
// the definition of the Stream decodes them.
func (sc *Checker) eventContent(name string, e logentry.StreamEvent) wantEvent {
	if e.HasTick {
		// A tick has no column, no header, and no payload.
		return wantEvent{Stream: name, Tick: checkcore.TickTrigger(e.Trigger)}
	}
	typ, payload := checkcore.EventText(e)
	w := wantEvent{Stream: name, Typ: typ, HasKey: e.HasOrderingKey, OrderingKey: e.OrderingKey.Raw(), HasName: e.HasName, Name: e.Name.Raw(), Payload: payload}
	if t := sc.tables[name]; t != nil {
		values, err := checkcore.DecodeEventValues(t.Columns, e.Payload.Bytes())
		if err != nil {
			w.Cols = fmt.Sprintf("<columns that do not decode: %v>", err)
		} else {
			w.Cols = checkcore.EventValuesText(t.Columns, values)
		}
	}
	m := map[string]string{}
	for _, h := range e.Headers {
		m[h.Name] = h.Value.Raw()
	}
	w.Headers = checkcore.HeadersText(m)
	return w
}

// truncation is a TRUNCATE STREAM or a PURGE TENANT of a batch: the
// statement, and the events that it deletes: of the Stream stream, or of
// every Stream when stream is "", of the tenant, or of no tenant when
// hasTenant is false.
type truncation struct {
	step      int
	stream    string
	hasTenant bool
	tenant    string
}

// covers reports whether the truncation deletes the events of the Stream
// name with the tenant of e.
func (t truncation) covers(name string, e logentry.StreamEvent) bool {
	return (t.stream == "" || t.stream == name) && e.HasTenant == t.hasTenant && (!t.hasTenant || e.Tenant == t.tenant)
}

// batchEvents returns the events that the statements and the EmitMutations
// of operation i emit, in their order, and the truncations of its
// statements. The statements are those of its last commit
// (commitStatements). It returns an error that sqlmodel.NotRun reports for
// an EMIT of a form that the load does not send.
func (sc *Checker) batchEvents(env Env, i int) ([]wantEvent, []truncation, error) {
	op := env.History.Ops[i]
	var out []wantEvent
	var cuts []truncation
	steps, stmts, err := env.Hooks.CommitStatements(i)
	if err != nil {
		return nil, nil, err
	}
	for j, s := range stmts {
		params := steps[j].Params
		switch s := s.(type) {
		case *syntax.Emit:
			if s.Async {
				// The entry of the sender holds the event in the outbox, and
				// the entry of the receiver appends it (outboxcheck.go).
				continue
			}
			w, err := EmitOf(s, params)
			if err != nil {
				return nil, nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
			}
			w.Step = j
			var ws []wantEvent
			if checkcore.IsAlterEventsName(w.Stream) {
				ws, err = env.Hooks.AlterEmits(i, j, w, s, params)
			} else {
				ws, err = sc.LoadEmits(env, i, j, w, s, params)
			}
			if err != nil {
				return nil, nil, err
			}
			out = append(out, ws...)
		case *syntax.TriggerSchedule:
			out = append(out, wantEvent{Stream: s.Name.Name.Name, Tick: checkcore.TickTrigger(logentry.TickManual), Step: j})
		case *syntax.TruncateStream:
			t := truncation{step: j, stream: s.Stream.Name.Name}
			if tn, ok := op.Request.Tenant.Get(); ok {
				t.hasTenant, t.tenant = true, tn
			}
			cuts = append(cuts, t)
		case *syntax.PurgeTenant:
			opTn, _ := op.Request.Tenant.Get()
			tn, err := checkcore.BatchPurgedTenant(opTn)
			if err != nil {
				continue
			}
			cuts = append(cuts, truncation{step: j, hasTenant: true, tenant: tn})
		}
	}
	inserts, err := env.Hooks.DLQInserts(i)
	if err != nil {
		return nil, nil, err
	}
	out = append(out, inserts...)
	if ex, ok := op.Request.ExecuteTx(); ok {
		opTn, _ := op.Request.Tenant.Get()
		for _, e := range ex.Emits {
			w := wantEvent{Stream: e.Stream, Typ: e.Type, HasKey: e.OrderingKey != "", OrderingKey: e.OrderingKey, HasName: e.Name != "", Name: e.Name, Headers: checkcore.HeadersText(e.Headers), Payload: string(e.Payload), Step: -1}
			w.Cols = sc.StructuredCols(env.Model, e, opTn)
			switch {
			case e.VisibleAt != nil:
				w.Vis = wantVis{At: true, Micros: e.VisibleAt.UnixMicro()}
			case e.VisibleAfter != nil:
				w.Vis = wantVis{After: true, Micros: *e.VisibleAfter}
			}
			w.Vis.Ignore = e.IgnoreConflict
			out = append(out, w)
		}
	}
	return out, cuts, nil
}

// loadEmits returns the events of the EMIT s of a Stream or a Queue of the
// load with the parameters params, statement j of operation i, as w gives
// the clauses of the EMIT: for each row of its VALUES or of its FROM, or for
// the one event of an EMIT without columns, the values of the columns of the
// definition of the object (emitRows), with the type and the payload of the
// row. A statement that fails on that definition gives one event that says
// so, which no committed event has. A statement with ON ROW ERROR SKIP
// gives no event of a row that fails, or of any row when its VISIBLE AFTER
// is longer than visibleLimit; with NAMED, an event of it can be missing
// when a scheduled event holds its name, as with ON CONFLICT IGNORE.
func (sc *Checker) LoadEmits(env Env, i, j int, w wantEvent, s *syntax.Emit, params []history.Value) ([]wantEvent, error) {
	op := env.History.Ops[i]
	t := sc.tables[w.Stream]
	if t == nil {
		w.Payload = fmt.Sprintf("<an EMIT to %s, which has no definition>", w.Stream)
		return []wantEvent{w}, nil
	}
	if s.OnRowErrorSkip {
		opTn, _ := op.Request.Tenant.Get()
		rows, err := checkcore.EmitRowOutcomes(env.Model, t, s, params, opTn)
		if err != nil {
			return nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
		}
		var out []wantEvent
		for k, r := range rows {
			if r.Failed || w.Vis.After && w.Vis.Micros > workload.VisibleLimit.Microseconds() {
				continue
			}
			e := checkcore.RowEvent(t, w, r.Values)
			e.Vis.Row, e.Vis.Skips = k, true
			e.Vis.Ignore = e.Vis.Ignore || e.HasName
			out = append(out, e)
		}
		return out, nil
	}
	opTn, _ := op.Request.Tenant.Get()
	rows, err := checkcore.EmitRows(env.Model, t, s, params, opTn)
	if sqlmodel.NotRun(err) {
		return nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
	}
	if err != nil {
		w.Payload = fmt.Sprintf("<an EMIT that fails on the definition of %s: %v>", w.Stream, err)
		return []wantEvent{w}, nil
	}
	out := make([]wantEvent, len(rows))
	for k, row := range rows {
		out[k] = checkcore.RowEvent(t, w, row)
	}
	return out, nil
}

// emitFails returns the failError of the EMIT s of a Stream or a Queue of
// the load with the parameters params in a batch of the tenant ref tn, at a
// state whose leader time is at: a row that breaks a rule of the columns
// (emitRows), or a VISIBLE AFTER longer than visibleLimit, or a VISIBLE AT
// later than visibleLimit after at, which the NOW() of the statement can
// be. With ON ROW ERROR SKIP, such a row is skipped and fails no
// statement. It also returns what the EMIT gives for its input rows when
// they have positions (rowOutcomes): with NAMED, a row can be skipped with
// NAMED_EVENT_EXISTS, and with ON CONFLICT IGNORE left out, by the state of
// the scheduled names, which the checks of the Streams judge. It returns
// nil and no error for an EMIT of an object of the changes, whose events
// the checks of the changes compare (alterEmits), and of another object.
func (sc *Checker) EmitFails(m checkcore.ModelView, s *syntax.Emit, params []history.Value, tn string, at time.Time) (*sqlmodel.RowOutcomes, error) {
	if checkcore.IsAlterEventsName(s.Stream.Name.Name) {
		return nil, nil
	}
	t := sc.tables[s.Stream.Name.Name]
	if t == nil {
		return nil, nil
	}
	if pos, ok := t.ColumnIndex(t.TenantColumn); s.Async && ok && t.HasTenant() && !slices.ContainsFunc(s.Columns, func(id *syntax.Ident) bool { return id.Name == t.Columns[pos].Name }) {
		return nil, &sqlmodel.FailError{Fails: sqlmodel.FailInvalid, What: "an EMIT ASYNC INTO that leaves out the column of TENANT KEY"}
	}
	rows, err := checkcore.EmitRowOutcomes(m, t, s, params, tn)
	if err != nil {
		if _, ok := errors.AsType[*sqlmodel.FailError](err); ok {
			return nil, err
		}
		return nil, nil
	}
	if s.Async {
		// EMIT ASYNC INTO has no VISIBLE, and its rows of a FROM of a
		// table are no rows of the model.
		return asyncRowOutcomes(s, params, rows)
	}
	w, err := EmitOf(s, params)
	if err != nil {
		return nil, nil
	}
	late := w.Vis.After && w.Vis.Micros > workload.VisibleLimit.Microseconds() || w.Vis.At && w.Vis.Micros > at.Add(workload.VisibleLimit).UnixMicro()
	var out *sqlmodel.RowOutcomes
	if n, indexed := sqlmodel.RowInputs(s, params); indexed {
		out = sqlmodel.NewRowOutcomes(n, s.Returning != nil)
	}
	for k, r := range rows {
		f, failed := r.Fails, r.Failed
		if late {
			// The rules do not say which error of a row comes first.
			f, failed = f|sqlmodel.FailInvalid, true
		}
		switch {
		case failed && !s.OnRowErrorSkip:
			return nil, &sqlmodel.FailError{Fails: f, What: "a row or the time of VISIBLE AT or VISIBLE AFTER of the EMIT"}
		case out == nil:
		case failed:
			out.Skipped(k, f, "", r.Column)
		case w.HasName && w.Vis.Ignore:
			out.Maybe[k] = 0
		case w.HasName && s.OnRowErrorSkip:
			out.Maybe[k] = sqlmodel.FailNamed
		default:
			out.Wrote(k)
		}
	}
	return out, nil
}

// asyncRowOutcomes returns the failError of the EMIT ASYNC INTO s with the
// parameters params, whose rows are rows: a row that breaks a rule of the
// columns, unless ON ROW ERROR SKIP skips it, and what the statement gives
// for its input rows when they have positions.
func asyncRowOutcomes(s *syntax.Emit, params []history.Value, rows []sqlmodel.EmitRow) (*sqlmodel.RowOutcomes, error) {
	var out *sqlmodel.RowOutcomes
	if n, indexed := sqlmodel.RowInputs(s, params); indexed {
		out = sqlmodel.NewRowOutcomes(n, s.Returning != nil)
	}
	for k, r := range rows {
		switch {
		case r.Failed && !s.OnRowErrorSkip:
			return nil, &sqlmodel.FailError{Fails: r.Fails, What: "a row of the EMIT ASYNC INTO"}
		case out == nil:
		case r.Failed:
			out.Skipped(k, r.Fails, "", r.Column)
		default:
			out.Wrote(k)
		}
	}
	return out, nil
}

// structuredCols returns the text of the values of the columns of the event
// of the structured EmitMutation e of a batch of the tenant ref tn, which
// gives the type and the payload alone: the other columns take their
// DEFAULT, their expression, or NULL.
func (sc *Checker) StructuredCols(m checkcore.ModelView, e history.Emit, tn string) string {
	t := sc.tables[e.Stream]
	if t == nil {
		return ""
	}
	p, perr := syntax.Parse("EMIT INTO " + e.Stream + " (type, payload) VALUES ($p1, $p2)")
	if perr != nil {
		return fmt.Sprintf("<%v>", perr)
	}
	rows, err := checkcore.EmitRows(m, t, p.Statement.(*syntax.Emit), []history.Value{history.StringValue(e.Type), history.BytesValue(e.Payload)}, tn)
	if err != nil || len(rows) != 1 {
		return fmt.Sprintf("<an EmitMutation that fails on the definition of %s: %v>", e.Stream, err)
	}
	return checkcore.EventValuesText(t.Columns, rows[0])
}

// emitOf returns the clauses of the EMIT s with the parameters params, in
// the form of a wantEvent without the columns of an event, which loadEmits
// and alterEmits give. The load writes each clause of an EMIT with a
// parameter, and returns the column _receipt, or the columns of
// committedReturning.
// EmitOf extracts the clauses of EMIT s with params into a checkcore.WantEvent.
func EmitOf(s *syntax.Emit, params []history.Value) (wantEvent, error) {
	text := func(e syntax.Expr, what string) (string, bool, error) {
		p, ok := e.(*syntax.Param)
		var v history.Value
		if ok {
			v, ok = sqlmodel.ParamOf(params, p)
		}
		if !ok {
			return "", false, sqlmodel.NotRunForm("the %s of an EMIT that is not a parameter", what)
		}
		switch {
		case v.IsNull():
			return "", false, nil
		case v.String != nil:
			return *v.String, true, nil
		case v.Bytes != nil:
			b, err := hex.DecodeString(*v.Bytes)
			if err != nil {
				return "", false, fmt.Errorf("the %s of an EMIT: %w", what, err)
			}
			return string(b), true, nil
		}
		return "", false, sqlmodel.NotRunForm("the %s of an EMIT of the kind %s", what, sqlmodel.KindOf(v))
	}
	w := wantEvent{Stream: s.Stream.Name.Name, Step: -1}
	var err error
	if s.OrderingKey != nil {
		if w.OrderingKey, w.HasKey, err = text(s.OrderingKey, "ORDERING KEY"); err != nil {
			return wantEvent{}, err
		}
	}
	if s.Headers != nil {
		p, ok := s.Headers.(*syntax.Param)
		var h history.Value
		if ok {
			h, ok = sqlmodel.ParamOf(params, p)
		}
		if !ok || h.Map == nil {
			return wantEvent{}, sqlmodel.NotRunForm("the HEADERS of an EMIT that is not a parameter of a Map")
		}
		if w.Headers, err = checkcore.MapHeaders(*h.Map); err != nil {
			return wantEvent{}, err
		}
	}
	if len(s.Returning) > 0 {
		var names []string
		for _, item := range s.Returning {
			c, ok := item.Expr.(*syntax.ColumnRef)
			if !ok || len(c.Parts) != 1 || item.Alias != nil {
				return wantEvent{}, sqlmodel.NotRunForm("an EMIT that returns another item than a column")
			}
			names = append(names, c.Parts[0].Name)
		}
		switch strings.Join(names, ", ") {
		case "_receipt":
		case workload.CommittedReturning:
			w.Vis.Committed = true
		default:
			return wantEvent{}, sqlmodel.NotRunForm("an EMIT that returns the columns %v", names)
		}
		w.Vis.Receipt = true
	}
	v := s.Visibility
	if v == nil {
		return w, nil
	}
	p, ok := v.Time.(*syntax.Param)
	var t history.Value
	if ok {
		t, ok = sqlmodel.ParamOf(params, p)
	}
	if !ok {
		return wantEvent{}, sqlmodel.NotRunForm("the time of VISIBLE that is not a parameter")
	}
	switch {
	case v.After && t.Interval != nil:
		iv, err := timeval.ParseInterval(*t.Interval)
		if err != nil {
			return wantEvent{}, fmt.Errorf("the period of VISIBLE AFTER: %w", err)
		}
		w.Vis.After, w.Vis.Micros = true, iv.Micros()
	case !v.After && t.Timestamp != nil:
		at, err := history.ParseTimestamp(*t.Timestamp)
		if err != nil {
			return wantEvent{}, fmt.Errorf("the time of VISIBLE AT: %w", err)
		}
		w.Vis.At, w.Vis.Micros = true, at.Truncate(time.Microsecond).UnixMicro()
	default:
		return wantEvent{}, sqlmodel.NotRunForm("the time of VISIBLE of the kind %s", sqlmodel.KindOf(t))
	}
	if v.Named != nil {
		if w.Name, w.HasName, err = text(v.Named, "NAMED"); err != nil {
			return wantEvent{}, err
		}
	}
	w.Vis.Ignore = v.OnConflict == syntax.ConflictIgnore
	return w, nil
}

// applyEvents applies the mutations ch.Events of the committed entry at lsn
// to the Streams of the checks, and checks the events of the entry. i is the
// operation of the batch of the entry, or -1 for an entry without a batch.
// It returns an error for an entry that the checks cannot read.
func (sc *Checker) Apply(env Env, lsn logentry.LSN, i int, ch ApplyChanges) error {
	sc.lastLSN = lsn
	for name, id := range ch.StreamNames {
		sc.names[logentry.StreamID(id)] = name
		sc.ids[name] = logentry.StreamID(id)
		if checkcore.IsAlterEventsName(name) {
			continue
		}
		switch {
		case ch.Streams[id] != nil:
			sc.tables[name] = sqlmodel.EventTable(id, ch.Streams[id].Schema)
		case ch.Queues[id] != nil:
			sc.tables[name] = sqlmodel.EventTable(id, ch.Queues[id].Schema)
			sc.queues[logentry.StreamID(id)] = true
		}
	}
	for name, id := range ch.ScheduleNames {
		// A Schedule keeps its ticks as a Queue without columns keeps its
		// events.
		sc.names[logentry.StreamID(id)] = name
		sc.ids[name] = logentry.StreamID(id)
		sc.tables[name] = sqlmodel.EventTable(id, catalog.EventSchema{})
		sc.queues[logentry.StreamID(id)] = true
	}
	for _, id := range ch.DroppedObjects {
		if name, ok := sc.names[logentry.StreamID(id)]; ok && sc.ids[name] == logentry.StreamID(id) {
			delete(sc.ids, name)
		}
	}
	if len(ch.Events) == 0 && len(ch.DroppedObjects) == 0 && i < 0 {
		return nil
	}
	shard := env.History.ShardOf[lsn]
	delivered, err := deliveredIDs(ch)
	if err != nil {
		return fmt.Errorf("the committed entry at LSN %d: %w", lsn, err)
	}
	var appended []*committedEvent
	for _, m := range ch.Events {
		a, ok := m.(logentry.StreamAppend)
		if !ok {
			continue
		}
		for k, data := range a.Events {
			ev, err := logentry.DecodeStreamEvent(data)
			if err != nil {
				return fmt.Errorf("the committed entry at LSN %d appends an event that does not decode: %w", lsn, err)
			}
			if ev.HasTenant {
				// The checks name a tenant by its tenant ref, as the
				// requests do.
				ev.Tenant = sqlmodel.TenantRef(uint64(ev.TenantTypeID), ev.Tenant)
			}
			ce := &committedEvent{event: ev, stream: a.Stream, shard: shard, pos: uint64(a.Position) + uint64(k), lsn: lsn, removedBy: -1, unschedBy: -1, canceledBy: -1, delivered: delivered[ev.EventID]}
			appended = append(appended, ce)
			sc.at[eventPlace{shard: shard, stream: a.Stream, pos: ce.pos}] = ce
		}
	}
	sc.appended[lsn] = appended
	for _, ce := range appended {
		sc.checkNewEvent(env, ce)
	}
	touched := map[heldScope]bool{}
	names := map[nameScope]bool{}
	for _, m := range ch.Events {
		switch m := m.(type) {
		case logentry.TablePut:
			if err := sc.putEventKey(env, lsn, i, shard, m, touched, names); err != nil {
				return err
			}
		case logentry.TableDelete:
			if ce := sc.held[shard][string(m.Key)]; ce != nil {
				sc.release(ce, string(m.Key), lsn, i, touched)
			}
			if ce := sc.sched[shard][string(m.Key)]; ce != nil {
				sc.unschedule(ce, string(m.Key), lsn, i, touched, names)
			}
		case logentry.TableDeleteRange:
			span := keyspace.Span{Start: m.Lower, End: m.Upper}
			for _, key := range slices.Sorted(maps.Keys(sc.held[shard])) {
				if span.Contains([]byte(key)) {
					sc.release(sc.held[shard][key], key, lsn, i, touched)
				}
			}
			for _, key := range slices.Sorted(maps.Keys(sc.sched[shard])) {
				if span.Contains([]byte(key)) {
					sc.unschedule(sc.sched[shard][key], key, lsn, i, touched, names)
				}
			}
		case logentry.StreamDelete:
			for _, held := range []map[string]*committedEvent{sc.held[shard], sc.sched[shard]} {
				for key, ce := range held {
					if ce.stream != m.Stream {
						continue
					}
					if m.Drop || slices.ContainsFunc(m.Ranges, func(r logentry.StreamPosRange) bool { return uint64(r.Start) <= ce.pos && ce.pos < uint64(r.End) }) {
						env.Findings.AddViolation("TX-2", "the committed entry at LSN %d deletes the event %s at position %d of stream %d of the Stream layer of the shard %q, and the index holds its key %x", lsn, ce.tag(), ce.pos, ce.stream, shard, key)
					}
				}
			}
		}
	}
	sc.dropStreams(env, lsn, i, ch, touched, names)
	sc.checkLimits(env, lsn, touched)
	sc.checkNames(env, lsn, names)
	if i < 0 {
		// The automatic firing of a Schedule appends its cron ticks in an
		// entry of its own; the checks of the Schedules check them
		// (schedulecheck.go). The delivery of EMIT ASYNC INTO stores the
		// events of the outboxes in entries of their own; the checks of the
		// outbox check them (outboxcheck.go), and the model of the objects
		// of the changes keeps the values of those that it stores in such
		// an object, for the reads.
		var altStored []*committedEvent
		for _, ce := range appended {
			if name := sc.names[ce.stream]; ce.delivered && checkcore.IsAlterEventsName(name) {
				env.Hooks.AlterEventContent(lsn, streamEventView(ce), ce.event.Payload.Bytes(), sc.eventContent(name, ce.event))
				altStored = append(altStored, ce)
			}
		}
		if len(altStored) > 0 && env.Hooks != nil {
			env.Hooks.CheckEventLimits(lsn, func(yield func(checkcore.StreamEventView) bool) {
				for _, ce := range altStored {
					if !yield(streamEventView(ce)) {
						return
					}
				}
			})
		}
		appended = slices.DeleteFunc(slices.Clone(appended), func(ce *committedEvent) bool { return checkcore.IsCronTick(streamEventView(ce).Tick) || ce.delivered })
		if len(appended) > 0 {
			env.Findings.AddViolation("TX-2", "the committed entry at LSN %d has no batch, and appends %d events, such as %s, which only a batch emits", lsn, len(appended), appended[0].tag())
		}
		return nil
	}
	err = sc.checkBatchEvents(env, lsn, i, appended)
	if env.Hooks != nil {
		env.Hooks.CheckEventLimits(lsn, sc.AppendedAt(lsn))
	}
	return err
}

// putEventKey applies the write m of a key of the Streams of the entry at
// lsn of operation i on the shard: a key of the index by sequence number
// makes the event at its position a part of its Stream, and a key of the
// scheduled index by event ID schedules the event.
func (sc *Checker) putEventKey(env Env, lsn logentry.LSN, i int, shard ids.ShardID, m logentry.TablePut, touched map[heldScope]bool, names map[nameScope]bool) error {
	k, ok := keys.KindOf(m.Key)
	if !ok || k != keys.StreamEvent {
		return nil
	}
	stream, _, seq, err := streamkey.DecodeStreamBySeqKey(m.Key)
	if err != nil {
		// Another key of the kind: of another index, or of the counts.
		sc.putSchedKey(env, lsn, i, shard, m, touched, names)
		return nil
	}
	v, err := streamkey.DecodeStreamBySeqValue(m.Value)
	if err != nil {
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes the key %x of the index by sequence number with a value that does not decode: %v", lsn, m.Key, err)
		return nil
	}
	if old := sc.held[shard][string(m.Key)]; old != nil {
		sc.release(old, string(m.Key), lsn, i, touched)
	}
	ce := sc.at[eventPlace{shard: shard, stream: logentry.StreamID(stream), pos: uint64(v.Pos)}]
	switch {
	case ce == nil:
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes the key %x of the index by sequence number, which names the position %d of stream %d of the shard %q, where no entry appended an event", lsn, m.Key, v.Pos, stream, shard)
		return nil
	case ce.event.Seq != seq:
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes the key of the index by sequence number of the sequence number %d, which names the event %s with the sequence number %d", lsn, seq, ce.tag(), ce.event.Seq)
	}
	if ce.heldAt != 0 {
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes a key of the index by sequence number of the event %s, which the entry at LSN %d already wrote", lsn, ce.tag(), ce.heldAt)
		return nil
	}
	if sc.held[shard] == nil {
		sc.held[shard] = map[string]*committedEvent{}
	}
	sc.held[shard][string(m.Key)] = ce
	ce.heldAt = lsn
	sc.recount(ce, touched)
	sc.checkVisibleAt(env, lsn, ce)
	return nil
}

// release removes the event ce of the key key from the index at the entry at
// lsn of operation i.
func (sc *Checker) release(ce *committedEvent, key string, lsn logentry.LSN, i int, touched map[heldScope]bool) {
	delete(sc.held[ce.shard], key)
	ce.removedAt, ce.removedBy = lsn, i
	sc.recount(ce, touched)
}

// recount counts the bytes of the event ce in the limits of its Stream while
// it is visible or scheduled, and not after.
func (sc *Checker) recount(ce *committedEvent, touched map[heldScope]bool) {
	live := ce.heldAt != 0 && ce.removedAt == 0 || ce.schedAt != 0 && ce.unschedAt == 0
	if live == ce.counted {
		return
	}
	ce.counted = live
	for _, s := range scopesOf(ce) {
		if live {
			sc.bytes[s] += checkcore.EventSize(ce.event)
		} else {
			sc.bytes[s] -= checkcore.EventSize(ce.event)
		}
		touched[s] = true
	}
}

// scopesOf returns the scopes of the limits that the event ce counts in:
// its Stream on its shard, and its tenant there.
func scopesOf(ce *committedEvent) []heldScope {
	return []heldScope{
		{shard: ce.shard, stream: ce.stream},
		{shard: ce.shard, stream: ce.stream, tenant: true, hasTenant: ce.event.HasTenant, id: ce.event.Tenant},
	}
}

// deliveredIDs returns the IDs of the events whose records of a store of
// EMIT ASYNC INTO the changes ch write.
func deliveredIDs(ch ApplyChanges) (map[[16]byte]bool, error) {
	var out map[[16]byte]bool
	for _, m := range ch.Outbox {
		put, ok := m.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.InboxDedup.Tag()) {
			continue
		}
		k, err := outboxkey.DecodeInboxDedupKey(put.Key)
		if err != nil {
			return nil, err
		}
		if k.Cutoff {
			continue
		}
		if out == nil {
			out = map[[16]byte]bool{}
		}
		out[k.EventID] = true
	}
	return out, nil
}

// forgetDelivered drops from the event IDs of EV-1 the events of the
// tenant of the PURGE TENANT t that the delivery of EMIT ASYNC INTO stored
// before the committed entry at lsn: the purge deletes the records of the
// stores of the tenant, so a sender that did not acknowledge such an event
// can store it again.
func (sc *Checker) forgetDelivered(t truncation, lsn logentry.LSN) {
	for id, ce := range sc.byID {
		if ce.delivered && ce.lsn < lsn && t.covers(sc.names[ce.stream], ce.event) {
			delete(sc.byID, id)
		}
	}
}

// checkNewEvent checks EV-1 on the event ce that an entry appended: its
// event ID is new, and its sequence number is after that of each event of
// its Stream and its tenant before it.
func (sc *Checker) checkNewEvent(env Env, ce *committedEvent) {
	if prev, dup := sc.byID[ce.event.EventID]; dup {
		env.Findings.AddViolation("EV-1", "the event %s of the committed entry at LSN %d has the event ID of the event %s of the committed entry at LSN %d", ce.tag(), ce.lsn, prev.tag(), prev.lsn)
	} else {
		sc.byID[ce.event.EventID] = ce
	}
	s := seqScope{stream: ce.stream, hasTenant: ce.event.HasTenant, tenant: ce.event.Tenant}
	if last, ok := sc.lastSeq[s]; ok && uint64(ce.event.Seq) <= last.seq {
		env.Findings.AddViolation("EV-1", "the event %s of stream %d, %s, of the committed entry at LSN %d has the sequence number %d, and an event of the same Stream and tenant of the committed entry at LSN %d has %d", ce.tag(), ce.stream, checkcore.DescribeTenant(ce.event.HasTenant, ce.event.Tenant), ce.lsn, ce.event.Seq, last.lsn, last.seq)
	}
	if last, ok := sc.lastSeq[s]; !ok || uint64(ce.event.Seq) > last.seq {
		sc.lastSeq[s] = seqAt{seq: uint64(ce.event.Seq), lsn: ce.lsn}
	}
	// NOW() of the statement of an EMIT is at or before its commit time.
	if ahead := int64(ce.event.VisibleAt - ce.event.EmittedAt); ahead > workload.VisibleLimit.Microseconds() {
		env.Findings.AddViolation("EV-5", "the event %s of the committed entry at LSN %d becomes visible %d microseconds after its commit time, more than the %d that VISIBLE AT and VISIBLE AFTER take", ce.tag(), ce.lsn, ahead, workload.VisibleLimit.Microseconds())
	}
}

// rawTenant returns the tenant ID of the tenant ref ref, without the name of
// its tenant type.
func rawTenant(ref string) string {
	if _, id, found := strings.Cut(ref, sqlmodel.TenantRefSep); found {
		return id
	}
	return ref
}

// checkLimits checks EV-9 on the scopes touched after the entry at lsn.
func (sc *Checker) checkLimits(env Env, lsn logentry.LSN, touched map[heldScope]bool) {
	for _, s := range slices.SortedFunc(maps.Keys(touched), func(a, b heldScope) int {
		return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
	}) {
		spec, ok := workload.StreamSpecOf(sc.names[s.stream])
		if !ok {
			continue
		}
		n := sc.bytes[s]
		switch {
		case !s.tenant && spec.MaxSize > 0 && n > spec.MaxSize:
			env.Findings.AddViolation("EV-9", "after the committed entry at LSN %d, the Stream %s holds %d bytes of events on the shard %q, more than its max_size of %d bytes", lsn, spec.Name, n, s.shard, spec.MaxSize)
		case s.tenant && s.hasTenant && spec.MaxSizePerTenant > 0 && n > spec.MaxSizePerTenant:
			env.Findings.AddViolation("EV-9", "after the committed entry at LSN %d, the Stream %s holds %d bytes of events of the tenant %s, more than its max_size_per_tenant of %d bytes", lsn, spec.Name, n, s.id, spec.MaxSizePerTenant)
		}
	}
}

// checkBatchEvents checks the events appended, which the committed entry at
// lsn of operation i appended, against the statements and the EmitMutations
// of the batch: TX-2 for the events and the truncations, and TN-1 for the
// tenants of the events.
func (sc *Checker) checkBatchEvents(env Env, lsn logentry.LSN, i int, appended []*committedEvent) error {
	op := env.History.Ops[i]
	add := func(invariant, format string, args ...any) {
		env.Findings.AddViolation(invariant, "the committed entry at LSN %d of the transaction of operation %d %s", lsn, op.ID, fmt.Sprintf(format, args...))
	}
	want, cuts, err := sc.batchEvents(env, i)
	if err != nil {
		return err
	}
	got := map[wantEvent][]*committedEvent{}
	for _, ce := range appended {
		w := sc.eventContent(sc.names[ce.stream], ce.event)
		if checkcore.IsAlterEventsName(w.Stream) {
			w = env.Hooks.AlterEventContent(lsn, streamEventView(ce), ce.event.Payload.Bytes(), w)
		}
		got[w] = append(got[w], ce)
		opTn, hasTn := op.Request.Tenant.Get()
		if ce.event.HasTenant != hasTn || ce.event.Tenant != opTn {
			add("TN-1", "appends the event %s %s, and the transaction has %s", ce.tag(), checkcore.DescribeTenant(ce.event.HasTenant, ce.event.Tenant), describeTxTenant(opTn))
		}
	}
	// byStep holds the events of each EMIT of the batch, and vis the
	// visibility of each event that the batch appended.
	byStep := map[int][]*committedEvent{}
	vis := map[*committedEvent]wantVis{}
	for _, w := range want {
		key := w.Content()
		if len(got[key]) == 0 {
			if w.Vis.Ignore && sc.nameHeldFor(env, lsn, i, w) {
				continue
			}
			add("TX-2", "does not append the event %s that its batch emits to the Stream %s", checkcore.PayloadTag([]byte(w.Payload)), w.Stream)
			continue
		}
		ce := got[key][0]
		got[key] = got[key][1:]
		if res := env.Idem.EntryResults(env.History.Ops, env.History.Statements, i); w.Vis.Skips && w.Step < len(res) && slices.ContainsFunc(res[w.Step].RowErrors, func(re history.RowError) bool { return int(re.RowIndex) == w.Vis.Row }) {
			add("TX-2", "appends the event %s of the input row %d of its statement %d, which the answer of the statement skips", ce.tag(), w.Vis.Row, w.Step)
		}
		if w.Step >= 0 {
			byStep[w.Step] = append(byStep[w.Step], ce)
		}
		vis[ce] = w.Vis
		ce.dlqOf = w.DLQTarget
	}
	for _, w := range slices.SortedFunc(maps.Keys(got), func(a, b wantEvent) int { return strings.Compare(a.Payload, b.Payload) }) {
		for _, ce := range got[w] {
			add("TX-2", "appends the event %s to the Stream %s, which no statement and no EmitMutation of its batch emits", ce.tag(), w.Stream)
		}
	}
	sc.checkCancels(env, lsn, i)
	for _, ce := range appended {
		if v, ok := vis[ce]; ok {
			sc.checkEmitted(env, lsn, i, ce, v, cuts)
		}
	}
	for _, t := range cuts {
		if t.stream == "" {
			sc.forgetDelivered(t, lsn)
		}
		for _, held := range slices.Concat(slices.Collect(maps.Values(sc.held)), slices.Collect(maps.Values(sc.sched))) {
			for _, ce := range held {
				if ce.lsn < lsn && t.covers(sc.names[ce.stream], ce.event) {
					add("TX-2", "has the statement %d, which deletes the events of the Stream %s %s, and the Stream still holds the event %s of the committed entry at LSN %d", t.step, sc.names[ce.stream], checkcore.DescribeTenant(t.hasTenant, t.tenant), ce.tag(), ce.lsn)
				}
			}
		}
		for step, ces := range byStep {
			for _, ce := range ces {
				live := ce.heldAt != 0 && ce.removedAt == 0 || ce.schedAt != 0 && ce.unschedAt == 0
				if step < t.step && live && t.covers(sc.names[ce.stream], ce.event) {
					add("TX-2", "has the EMIT %d of the event %s before the statement %d, which deletes the events of the Stream %s %s, and the Stream holds the event after the entry", step, ce.tag(), t.step, sc.names[ce.stream], checkcore.DescribeTenant(t.hasTenant, t.tenant))
				}
			}
		}
	}
	return nil
}

// checkEmitResults checks EV-1 on the answers of the requests that emitted
// events and succeeded: each event ID and sequence number that the answer
// gives is that of the event of the commit of the request (resolving multi-
// epoch commits via emitCommitCandidates). The answer of a batch gives its
// EmitMutations, and the answer of a Transaction each of its events, in the
// order of its statements.
func (sc *Checker) CheckEmitResults(env Env) error {
	done := env.History.Done()
	for i, op := range env.History.Ops {
		if op.Outcome != history.OK || op.Response == nil || len(op.Response.Emits) == 0 {
			continue
		}
		cands := env.Hooks.EmitCommitCandidates(i, done)
		if len(cands) == 0 {
			continue
		}
		if len(cands) == 1 {
			if err := sc.checkEmitResultsAt(env, i, cands[0], env.Findings.AddViolation); err != nil {
				return err
			}
			continue
		}
		matched := false
		var firstMismatch string
		for _, lsn := range cands {
			var errs []string
			err := sc.checkEmitResultsAt(env, i, lsn, func(_ string, format string, args ...any) {
				errs = append(errs, fmt.Sprintf(format, args...))
			})
			if err != nil {
				return err
			}
			if len(errs) == 0 {
				matched = true
				break
			}
			if firstMismatch == "" {
				firstMismatch = errs[0]
			}
		}
		if !matched {
			env.Findings.AddViolation("EV-1", "the emit results of operation %d match none of its candidate commits %s: %s", op.ID, checkcore.FormatCandidateLSNs(cands), firstMismatch)
		}
	}
	sc.checkReturnedReceipts(env, done)
	return nil
}

// checkEmitResultsAt checks operation i's Response.Emits against the single
// candidate commit at lsn, reporting any violation through add.
func (sc *Checker) checkEmitResultsAt(env Env, i int, lsn logentry.LSN, add func(invariant, format string, args ...any)) error {
	op := env.History.Ops[i]
	// A replayed Transaction sent no statements: the send of its key that
	// committed sent them.
	want, _, err := sc.batchEvents(env, env.History.CommitOp[lsn])
	if err != nil {
		return err
	}
	if op.Request.Method() == history.MethodExecuteTx {
		want = slices.DeleteFunc(want, func(w wantEvent) bool { return w.Step >= 0 })
	}
	if len(want) != len(op.Response.Emits) {
		add("EV-1", "operation %d emitted %d events, and its answer gives %d", op.ID, len(want), len(op.Response.Emits))
		return nil
	}
	for k, w := range want {
		got := op.Response.Emits[k]
		idx := slices.IndexFunc(sc.appended[lsn], func(ce *committedEvent) bool { return ce.payload() == w.Payload })
		switch {
		case idx < 0:
			// The check of the entry reports a missing event that is not
			// ignored.
			continue
		case got.Ignored:
			add("TX-2", "the answer of operation %d says that ON CONFLICT IGNORE emitted no event %s, and the committed entry at LSN %d appends it", op.ID, checkcore.PayloadTag([]byte(w.Payload)), lsn)
			continue
		}
		ce := sc.appended[lsn][idx]
		if id := checkcore.EventIDText(ce.event.EventID); got.EventID != id || got.Seq != uint64(ce.event.Seq) {
			add("EV-1", "the answer of operation %d gives its event %s the event ID %s and the sequence number %d, and the committed entry at LSN %d gives it %s and %d", op.ID, ce.tag(), got.EventID, got.Seq, lsn, id, ce.event.Seq)
		}
		sc.checkGivenReceiptTo(env, i, ce, w, got.Receipt, add)
	}
	return nil
}

// checkGivenReceiptTo checks EV-5 on the receipt that the answer of operation
// i gave its event ce, which its batch emitted as w: an event with VISIBLE
// AT or VISIBLE AFTER gets a receipt that names it, and another event none.
func (sc *Checker) checkGivenReceiptTo(env Env, i int, ce *committedEvent, w wantEvent, receipt string, add func(invariant, format string, args ...any)) {
	op := env.History.Ops[i]
	switch {
	case !w.Vis.Given() && receipt != "":
		add("EV-5", "the answer of operation %d gives its event %s a receipt, and the event has no VISIBLE AT or VISIBLE AFTER", op.ID, ce.tag())
	case w.Vis.Given() && receipt == "":
		add("EV-5", "the answer of operation %d gives its event %s with VISIBLE AT or VISIBLE AFTER no receipt", op.ID, ce.tag())
	case w.Vis.Given():
		if d := receiptNames(receipt, ce); d != "" {
			add("EV-5", "the answer of operation %d gives its event %s a receipt that %s", op.ID, ce.tag(), d)
		}
	}
}

// checkReturnedReceipts checks EV-5 on the receipts that the EMIT statements
// with RETURNING receipt of the batches that succeeded returned: a row with
// the receipt of the event of the statement, or no row for an event that ON
// CONFLICT IGNORE did not emit.
func (sc *Checker) checkReturnedReceipts(env Env, done []int) {
	for i, op := range env.History.Ops {
		res := checkcore.Results(op)
		if op.Outcome != history.OK || len(res) != len(env.History.Statements[i]) {
			continue
		}
		cands := env.Hooks.EmitCommitCandidates(i, done)
		if len(cands) == 0 {
			continue
		}
		if len(cands) == 1 {
			sc.checkReturnedReceiptsAt(env, i, cands[0], res, env.Findings.AddViolation)
			continue
		}
		matched := false
		var firstMismatch string
		for _, lsn := range cands {
			var errs []string
			sc.checkReturnedReceiptsAt(env, i, lsn, res, func(_ string, format string, args ...any) {
				errs = append(errs, fmt.Sprintf(format, args...))
			})
			if len(errs) == 0 {
				matched = true
				break
			}
			if firstMismatch == "" {
				firstMismatch = errs[0]
			}
		}
		if !matched {
			env.Findings.AddViolation("EV-5", "the returned receipts of operation %d match none of its candidate commits %s: %s", op.ID, checkcore.FormatCandidateLSNs(cands), firstMismatch)
		}
	}
}

// checkReturnedReceiptsAt checks operation i's RETURNING receipts against the
// single candidate commit at lsn, reporting any violation through add.
func (sc *Checker) checkReturnedReceiptsAt(env Env, i int, lsn logentry.LSN, res []history.StepResult, add func(invariant, format string, args ...any)) {
	op := env.History.Ops[i]
	want, _, err := sc.batchEvents(env, i)
	if err != nil {
		return
	}
	for j, s := range env.History.Statements[i] {
		e, ok := s.(*syntax.Emit)
		if !ok || len(e.Returning) == 0 {
			continue
		}
		// The load returns the columns of an EMIT of one event.
		k := slices.IndexFunc(want, func(w wantEvent) bool { return w.Step == j })
		if k < 0 || slices.IndexFunc(want[k+1:], func(w wantEvent) bool { return w.Step == j }) >= 0 {
			continue
		}
		w := want[k]
		idx := slices.IndexFunc(sc.appended[lsn], func(ce *committedEvent) bool { return ce.payload() == w.Payload })
		rows := res[j].Rows
		width := 1
		if w.Vis.Committed {
			width = 4
		}
		switch {
		case idx < 0 && len(rows) == 0:
		case idx < 0:
			add("TX-2", "statement %d of operation %d returns %d rows, and the committed entry at LSN %d appends no event %s", j, op.ID, len(rows), lsn, checkcore.PayloadTag([]byte(w.Payload)))
		case len(rows) != 1 || len(rows[0]) != width || !rows[0][width-1].IsNull() && rows[0][width-1].String == nil:
			add("EV-5", "statement %d of operation %d returns no receipt of its event %s", j, op.ID, sc.appended[lsn][idx].tag())
		default:
			ce := sc.appended[lsn][idx]
			if w.Vis.Committed {
				if d := committedColumns(rows[0], ce.event); d != "" {
					add("EV-1", "statement %d of operation %d returns %s, and the committed entry at LSN %d gives its event %s %s", j, op.ID, d, lsn, ce.tag(), describeCommitted(ce.event))
				}
			}
			var receipt string
			if v := rows[0][width-1].String; v != nil {
				receipt = *v
			}
			sc.checkGivenReceiptTo(env, i, ce, w, receipt, add)
		}
	}
}

// committedColumns returns how row, the seq, emitted_at, and visible_at that
// an EMIT returned, differs from those of the committed event ev, or "".
func committedColumns(row []history.Value, ev logentry.StreamEvent) string {
	seq, emitted, visible := row[0], row[1], row[2]
	if seq.Uint64 == nil || emitted.Timestamp == nil || visible.Timestamp == nil {
		return fmt.Sprintf("the seq %s, the emitted_at %s, and the visible_at %s, which are not a UINT64 and two TIMESTAMPs", history.RowText([]history.Value{seq}), history.RowText([]history.Value{emitted}), history.RowText([]history.Value{visible}))
	}
	e, err := history.ParseTimestamp(*emitted.Timestamp)
	if err != nil {
		return "the emitted_at " + *emitted.Timestamp
	}
	v, err := history.ParseTimestamp(*visible.Timestamp)
	if err != nil {
		return "the visible_at " + *visible.Timestamp
	}
	if *seq.Uint64 != uint64(ev.Seq) || ids.EpochMicrosOf(e) != ev.EmittedAt || ids.EpochMicrosOf(v) != ev.VisibleAt {
		return fmt.Sprintf("the seq %d, the emitted_at %d, and the visible_at %d", *seq.Uint64, e.UnixMicro(), v.UnixMicro())
	}
	return ""
}

// describeCommitted returns the seq, the emitted_at, and the visible_at of
// the event ev, in microseconds, for a message.
func describeCommitted(ev logentry.StreamEvent) string {
	return fmt.Sprintf("the seq %d, the emitted_at %d, and the visible_at %d", ev.Seq, ev.EmittedAt, ev.VisibleAt)
}

// ReadEvent is an event that a read returned.
type ReadEvent struct {
	ID        string
	Seq       uint64
	emitted   int64
	Visible   int64
	typ       string
	hasTenant bool
	tenant    string
	hasKey    bool
	key       string
	hasName   bool
	name      string
	headers   string
	payload   string
	receipt   string
	// cols is the text of the values of the columns of the definition of
	// the Stream that the read returned, by their names (namedValuesText).
	cols string
}

// readEvents returns the events of the result res of a read of a Stream
// whose events have the columns of t, with their receipts for a read of its
// scheduled events. A Stream without the columns type, g, and payload gives
// its events none.
func ReadEvents(res history.StepResult, t *catalog.Table, scheduled bool) ([]ReadEvent, error) {
	col := func(name string) int {
		return slices.IndexFunc(res.Columns, func(c history.Column) bool { return c.Name == name })
	}
	idx := map[string]int{}
	names := []string{"_event_id", "_seq", "_emitted_at", "_visible_at", "_ordering_key", "_name", "_headers"}
	if scheduled {
		names = append(names, "_receipt")
	}
	for _, name := range names {
		if idx[name] = col(name); idx[name] < 0 {
			return nil, fmt.Errorf("the result has no column %s", name)
		}
	}
	for _, name := range []string{"type", "g", "payload"} {
		idx[name] = col(name)
	}
	var defined []string
	if t != nil {
		for _, c := range t.Columns {
			defined = append(defined, c.Name)
			idx[c.Name] = col(c.Name)
		}
	}
	optional := func(v history.Value) (bool, string, error) {
		switch {
		case v.IsNull():
			return false, "", nil
		case v.String != nil:
			return true, *v.String, nil
		}
		return false, "", fmt.Errorf("a value of the kind %s in place of a Nullable(STRING)", sqlmodel.KindOf(v))
	}
	micros := func(v history.Value) (int64, error) {
		if v.Timestamp == nil {
			return 0, fmt.Errorf("a value of the kind %s in place of a TIMESTAMP", sqlmodel.KindOf(v))
		}
		t, err := history.ParseTimestamp(*v.Timestamp)
		if err != nil {
			return 0, err
		}
		return t.UnixMicro(), nil
	}
	var out []ReadEvent
	for _, row := range res.Rows {
		var e ReadEvent
		get := func(name string) history.Value {
			if idx[name] < 0 {
				return history.NullValue()
			}
			return row[idx[name]]
		}
		if v := get("_event_id"); v.UUID != nil {
			id, perr := uuidvalue.Parse(*v.UUID)
			if perr != nil {
				return nil, perr
			}
			e.ID = checkcore.EventIDText(id)
		} else {
			return nil, errors.New("the event_id is not a UUID")
		}
		if v := get("_seq"); v.Uint64 != nil {
			e.Seq = *v.Uint64
		} else {
			return nil, errors.New("the seq is not a UINT64")
		}
		var err error
		if e.emitted, err = micros(get("_emitted_at")); err != nil {
			return nil, err
		}
		if e.Visible, err = micros(get("_visible_at")); err != nil {
			return nil, err
		}
		if v := get("type"); v.String != nil {
			e.typ = *v.String
		} else if idx["type"] >= 0 {
			return nil, errors.New("the type is not a STRING")
		}
		if e.hasTenant, e.tenant, err = optional(get("g")); err != nil {
			return nil, err
		}
		if e.hasKey, e.key, err = optional(get("_ordering_key")); err != nil {
			return nil, err
		}
		if e.hasName, e.name, err = optional(get("_name")); err != nil {
			return nil, err
		}
		if scheduled {
			if v := get("_receipt"); v.String != nil {
				e.receipt = *v.String
			} else {
				return nil, errors.New("the receipt is not a STRING")
			}
		}
		v := get("_headers")
		if v.Map == nil {
			return nil, errors.New("the headers are not a Map")
		}
		if e.headers, err = checkcore.MapHeaders(*v.Map); err != nil {
			return nil, err
		}
		if v := get("payload"); v.Bytes != nil {
			b, err := hex.DecodeString(*v.Bytes)
			if err != nil {
				return nil, err
			}
			e.payload = string(b)
		} else if idx["payload"] >= 0 {
			return nil, errors.New("the payload is not BYTES")
		}
		var values []history.Value
		for _, name := range defined {
			values = append(values, get(name))
		}
		e.cols = namedValuesText(defined, values)
		out = append(out, e)
	}
	return out, nil
}

// namedValuesText returns the text of the values of the columns names, by
// their names, which a read and a committed event compare.
func namedValuesText(names []string, values []history.Value) string {
	var b strings.Builder
	for k, name := range names {
		fmt.Fprintf(&b, "%s=%s;", name, history.RowText([]history.Value{values[k]}))
	}
	return b.String()
}

// sameEvent reports how the event e that a read returned differs from the
// committed event ce, whose Stream has the columns of t, or "".
func sameEvent(e ReadEvent, ce *committedEvent, t *catalog.Table) string {
	ev := ce.event
	evType, evPayload := checkcore.EventText(ev)
	headers := map[string]string{}
	for _, h := range ev.Headers {
		headers[h.Name] = h.Value.Raw()
	}
	switch {
	case e.Seq != uint64(ev.Seq):
		return fmt.Sprintf("the sequence number %d, and its entry gives it %d", e.Seq, ev.Seq)
	case e.emitted != int64(ev.EmittedAt) || e.Visible != int64(ev.VisibleAt) && !slices.Contains(ce.extensions, e.Visible):
		return fmt.Sprintf("the emitted_at %d and the visible_at %d, and its entry gives it %d and %d", e.emitted, e.Visible, ev.EmittedAt, ev.VisibleAt)
	case e.typ != evType, e.hasKey != ev.HasOrderingKey, e.key != ev.OrderingKey.Raw(), e.hasName != ev.HasName, e.name != ev.Name.Raw(),
		e.headers != checkcore.HeadersText(headers), e.payload != evPayload:
		return "another type, ordering key, name, headers, or payload than its entry gives it"
	case e.hasTenant != ev.HasTenant || e.tenant != rawTenant(ev.Tenant):
		return fmt.Sprintf("%s, and its entry gives it %s", checkcore.DescribeTenant(e.hasTenant, e.tenant), checkcore.DescribeTenant(ev.HasTenant, ev.Tenant))
	}
	if t == nil {
		return ""
	}
	values, err := checkcore.DecodeEventValues(t.Columns, ev.Payload.Bytes())
	if err != nil {
		return fmt.Sprintf("columns that do not decode on the definition of its Stream: %v", err)
	}
	var names []string
	for k, c := range t.Columns {
		names = append(names, c.Name)
		if c.Name == "g" && ev.HasTenant {
			// A read gives the tenant ID of the column g, which the checks
			// compare above.
			values[k] = history.StringValue(rawTenant(ev.Tenant))
		}
	}
	if want := namedValuesText(names, values); e.cols != want {
		return fmt.Sprintf("the columns %s, and its entry gives it %s", e.cols, want)
	}
	return ""
}

// checkStreamReads checks the reads of the Streams that the server answered.
func (sc *Checker) CheckReads(env Env) error {
	purges := env.Purges.All()
	quiet := sc.QuietWindows(env)
	done := env.History.Done()
	for i, op := range env.History.Ops {
		res := checkcore.Results(op)
		// lower is the LSN of the latest commit of a batch that succeeded
		// before the read started: the read sees the state at lower or
		// after it. upper is the last LSN whose state it can see.
		lower, upper, _ := env.History.Window(env.Idem, i, done)
		for j, s := range env.History.Statements[i] {
			name, scheduled, ok := checkcore.StreamRead(s)
			if !ok || checkcore.IsAlterEventsName(name) || j >= len(res) || op.Outcome != history.OK {
				continue
			}
			q := s.(*syntax.Query)
			if !checkcore.SelectsAll(q) {
				if scheduled {
					sc.checkReadReceipts(env, i, j, name, res[j], lower)
				}
				continue
			}
			read, err := ReadEvents(res[j], sc.tables[name], scheduled)
			if err != nil {
				env.Findings.AddViolation("", "statement %d of operation %d reads the Stream %s, and its result is not events: %v", j, op.ID, name, err)
				continue
			}
			sc.CheckReadOrder(env, i, j, name, read)
			seen := map[*committedEvent]bool{}
			for _, e := range read {
				id, perr := uuidvalue.Parse(e.ID)
				if perr != nil {
					return perr
				}
				ce := sc.byID[id]
				if ce == nil {
					env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the event %s of the Stream %s, which no committed entry appends", j, op.ID, checkcore.PayloadTag([]byte(e.payload)), name)
					continue
				}
				seen[ce] = true
				if diff := sameEvent(e, ce, sc.tables[name]); diff != "" {
					env.Findings.AddViolation("EV-1", "statement %d of operation %d reads the event %s of the committed entry at LSN %d with %s", j, op.ID, ce.tag(), ce.lsn, diff)
				}
				if sc.names[ce.stream] != name {
					env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the Stream %s, and returns the event %s of the Stream %s", j, op.ID, name, ce.tag(), sc.names[ce.stream])
				}
				if tn, hasTn := op.Request.Tenant.Get(); hasTn && (!ce.event.HasTenant || ce.event.Tenant != tn) {
					env.Findings.AddViolation("TN-1", "statement %d of operation %d with the tenant %s reads the event %s %s", j, op.ID, tn, ce.tag(), checkcore.DescribeTenant(ce.event.HasTenant, ce.event.Tenant))
				}
				for _, p := range purges {
					follows := env.History.Ops[p.Op].Request.Life < op.Request.Life || p.LSN <= lower
					if follows && ce.event.HasTenant && ce.event.Tenant == p.Tenant && ce.lsn < p.LSN {
						env.Findings.AddViolation("TN-2", "statement %d of operation %d reads the event %s of the tenant %s, which the committed entry at LSN %d appended before the PURGE TENANT of operation %d, committed at LSN %d", j, op.ID, ce.tag(), p.Tenant, ce.lsn, env.History.Ops[p.Op].ID, p.LSN)
						break
					}
				}
				if scheduled {
					sc.checkScheduledRead(env, i, j, e, ce, lower)
					continue
				}
				switch {
				case ce.heldAt == 0:
					env.Findings.AddViolation("EV-5", "statement %d of operation %d reads the event %s, which no committed entry made visible", j, op.ID, ce.tag())
				case ce.heldAt > upper:
					env.Findings.AddViolation("EV-5", "statement %d of operation %d reads the event %s, which the committed entry at LSN %d made visible after the last state that the read can see, at LSN %d", j, op.ID, ce.tag(), ce.heldAt, upper)
				}
				if ce.removedBy >= 0 && ce.removedAt > 0 && ce.removedAt <= lower {
					env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the event %s, which the committed entry at LSN %d of operation %d deleted, and a batch that succeeded before the read started committed at LSN %d", j, op.ID, ce.tag(), ce.removedAt, env.History.Ops[ce.removedBy].ID, lower)
				}
			}
			if lo, hi, ok := quiet(i); ok && len(res[j].Rows) == len(read) && checkcore.WholeRead(q, op.Request.Steps()[j]) {
				sc.checkQuietRead(env, i, j, name, scheduled, seen, lo, hi)
			}
		}
	}
	return nil
}

// checkReadOrder checks the read statement j of operation i of the Stream
// name: with ORDER BY _seq or ORDER BY _visible_at, the events come in the
// order of that column, and with WHERE _seq >= ?, each has a sequence number
// from the parameter. Another read is a violation of TX-3.
func (sc *Checker) CheckReadOrder(env Env, i, j int, name string, read []ReadEvent) {
	op := env.History.Ops[i]
	q := env.History.Statements[i][j].(*syntax.Query)
	if len(q.OrderBy) > 0 {
		key := func(e ReadEvent) int64 { return int64(e.Seq) }
		column := "_seq"
		if r, ok := q.OrderBy[0].Expr.(*syntax.ColumnRef); ok && len(r.Parts) == 1 && r.Parts[0].Name == "_visible_at" {
			key, column = func(e ReadEvent) int64 { return e.Visible }, "_visible_at"
		}
		for k := 1; k < len(read); k++ {
			if key(read[k]) < key(read[k-1]) {
				env.Findings.AddViolation("TX-3", "statement %d of operation %d reads the Stream %s with ORDER BY %s, and returns the event of the %s %d after %d", j, op.ID, name, column, column, key(read[k]), key(read[k-1]))
				break
			}
		}
	}
	if params := op.Request.Steps()[j].Params; len(params) == 1 && params[0].Uint64 != nil {
		for _, e := range read {
			if e.Seq < *params[0].Uint64 {
				env.Findings.AddViolation("TX-3", "statement %d of operation %d reads the events of the Stream %s from the sequence number %d, and returns the sequence number %d", j, op.ID, name, *params[0].Uint64, e.Seq)
				break
			}
		}
	}
}

// quietWindows returns the function that gives the LSNs of the commits
// around the read of operation i when no request that can write starts in
// its life before the read ends: lo is the LSN of the last commit of a batch
// of an earlier life, and hi the LSN before the first commit of a batch that
// started after the read ended, or the last LSN. Only entries without a
// batch, which delete events, append none, and make scheduled events
// visible, commit between lo and hi. ok is false for a read in a life with
// load.
func (sc *Checker) QuietWindows(env Env) func(i int) (lo, hi logentry.LSN, ok bool) {
	writes := func(j int) bool {
		return env.History.Ops[j].Request.Method() != history.MethodQuery && (env.Idem.Marker[j] != 0 || !checkcore.OnlyStreamReads(env.History.Statements[j]))
	}
	return func(i int) (lo, hi logentry.LSN, ok bool) {
		op := env.History.Ops[i]
		if op.Ended < 0 {
			return 0, 0, false
		}
		for j, o := range env.History.Ops {
			if writes(j) && o.Request.Life == op.Request.Life && o.Invoked < op.Ended {
				return 0, 0, false
			}
		}
		hi = sc.lastLSN
		for _, lsn := range env.History.LSNs {
			j, ok := env.History.CommitOp[lsn]
			if !ok {
				continue
			}
			switch o := env.History.Ops[j]; {
			case o.Request.Life < op.Request.Life:
				lo = max(lo, lsn)
			default:
				hi = min(hi, lsn-1)
			}
		}
		return lo, hi, true
	}
}

// checkQuietRead checks the read statement j of operation i of the whole
// Stream name, of its visible events or of its scheduled events, in a life
// without load whose commits are from lo to hi, which returned the events
// seen: TX-2 holds when the read returns each event of its tenant that the
// index holds from lo to hi, and only events that it holds at some LSN from
// lo to hi. Between them, the entries only delete events, and move the
// scheduled events whose time came to the visible ones. A read without a
// tenant reads the events with no tenant, and a CROSS TENANT read the events
// of every tenant.
func (sc *Checker) checkQuietRead(env Env, i, j int, name string, scheduled bool, seen map[*committedEvent]bool, lo, hi logentry.LSN) {
	op := env.History.Ops[i]
	cross := checkcore.CrossTenantRead(env.History.Statements[i][j])
	inScope := func(ce *committedEvent) bool {
		if sc.names[ce.stream] != name {
			return false
		}
		if opTn, hasTn := op.Request.Tenant.Get(); !hasTn {
			return ce.event.HasTenant == cross
		} else {
			return ce.event.HasTenant && ce.event.Tenant == opTn
		}
	}
	through, in, what := (*committedEvent).heldThrough, (*committedEvent).heldIn, "the Stream holds"
	if scheduled {
		through, in, what = (*committedEvent).scheduledThrough, (*committedEvent).scheduledIn, "are scheduled"
	}
	var missing []*committedEvent
	for _, ce := range sc.byID {
		if inScope(ce) && through(ce, lo, hi) && !seen[ce] {
			missing = append(missing, ce)
		}
	}
	if len(missing) > 0 {
		slices.SortFunc(missing, func(a, b *committedEvent) int { return strings.Compare(a.tag(), b.tag()) })
		opTn, _ := op.Request.Tenant.Get()
		env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the Stream %s %s after the load, and does not return %d events that %s from LSN %d to LSN %d, such as the event %s of the committed entry at LSN %d", j, op.ID, name, describeReadTenant(opTn), len(missing), what, lo, hi, missing[0].tag(), missing[0].lsn)
	}
	for _, ce := range slices.SortedFunc(maps.Keys(seen), func(a, b *committedEvent) int { return strings.Compare(a.tag(), b.tag()) }) {
		if inScope(ce) && !in(ce, lo, hi) {
			env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the Stream %s after the load, and returns the event %s of the committed entry at LSN %d, which no index of the read holds from LSN %d to LSN %d", j, op.ID, name, ce.tag(), ce.lsn, lo, hi)
		}
	}
}

// describeTxTenant returns the tenant ID tn of a transaction, or "" for
// none, for a message.
func describeTxTenant(tn string) string {
	if tn == "" {
		return "no tenant ID"
	}
	return "the tenant ID " + tn
}

// describeReadTenant returns the tenant of a read for a message.
func describeReadTenant(tn string) string {
	if tn == "" {
		return "of every tenant"
	}
	return "of the tenant " + tn
}
