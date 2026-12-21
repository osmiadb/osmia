package workload

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The load of the Streams of a run on a server. The setup creates the
// Streams of loadStreams in its batch of DDL, with the tables, and each batch
// of the setup that writes rows emits two events to a Stream that keeps
// them: one with EMIT, and one with a structured EmitMutation. Each tenant
// then has events, and each shard of the load has two events of one Stream.
// The limits of the Streams are small, so that the load reaches them: a
// burst of large events passes the max_size or the max_size_per_tenant of
// its Stream, which then rejects the EMIT, or drops the oldest events of the
// shard or of the tenant. One Stream keeps its events for max_age only.
//
// Each load has one burst that passes a limit of its Stream, and a purge of a
// tenant in the second half of a worker (addStreamOps). A burst writes more
// than a MiB, so a load has only that one. Between their other requests, the
// workers send more requests on the Streams, from streams of random numbers
// of their own (StreamEvents):
//
//   - a batch that writes rows, as writes does, and emits events in the same
//     transaction: with EMIT, and with structured EmitMutations. It goes as a
//     batch or as a Transaction, as the other batches do, unless it has a
//     structured EmitMutation, which only a batch has. An EMIT gives some of
//     the typed columns of its event, and leaves out the others, and holds
//     one row of VALUES, or more rows of events of the same clauses, with
//     ORDERING KEY of a key, of NULL, or none,
//   - a batch that only emits events,
//   - a batch that emits events to a Stream of otherStreams: to the Stream
//     of h_org with a tenant of that type, or to a Stream without TENANT KEY
//     without one, and to the Stream without columns with an EMIT without
//     columns, whose events have their tags in their headers,
//   - a batch that emits events with one EMIT with FROM unnest of a
//     parameter (fromEmitOp),
//   - a batch that emits events with one EMIT with ON ROW ERROR SKIP, some
//     of whose rows fail (skipEmitOp),
//   - a batch that truncates the events of a Stream of its tenant, sometimes
//     with an EMIT before or after the truncate, in the same transaction,
//   - a Query that reads the events of a Stream of its tenant.
//
// The last life reads every event of each Stream, the events of each tenant
// of the Stream that keeps them, and the scheduled events of the Stream of
// the scheduled events (schedload.go). After a kill, it then sends the
// batches of promoteOps.
//
// The PURGE TENANT of the load (removal) deletes the events of the tenant in
// each Stream too. In about one load in agedOneIn, a run without a fault
// emits an event to the Stream with max_age, waits for longer than the
// max_age, and emits another, so that the Stream deletes the first event, at
// the latest when it takes the second. The runs of the faults do not wait:
// their clock jumps make the events old.
//
// Each Stream of the load has the columns of an event shape (eventShape):
// the typed columns g of TENANT KEY, type, and payload, which the checks
// read (eventColumns), and typed columns of a nominal type, a DECIMAL, a
// Struct, an Array, columns with a DEFAULT, a generated column, a CHECK
// constraint, and a link that the DB does not enforce. The Streams of
// h_tenant and of h_org have TENANT KEY, so each request on them has a tenant
// ID of that tenant type, and an event has the tenant of its batch: its EMIT
// leaves out the column g. The Streams without TENANT KEY take the requests
// without a tenant ID, and one of them has no column. The payload of each
// event begins with a tag of the marker of its batch and of its place in
// the batch (EventTag), so that no two events of the load are the same, and
// the checks find the batch of an event from its payload. An event of the
// Stream without columns has its tag in its header tag.

// createStreamSteps returns the statements that create the Streams of the
// load.
func createStreamSteps() []history.Step {
	var out []history.Step
	for _, s := range slices.Concat(LoadStreams, OtherStreams) {
		out = append(out, history.Step{SQL: s.Create()})
	}
	return out
}

// streamOpOneIn says how often a worker sends a request on the Streams:
// before each of its requests, in about one in streamOpOneIn.
const streamOpOneIn = 20

// The sizes of the payloads of the events. A small event has up to
// smallPayload bytes after its tag. A burst has burstEvents events of
// burstPayload to burstPayload+burstSpread bytes each, more than 1 MiB in
// all, so that it passes each limit of 1 MiB of its Stream.
const (
	smallPayload = 200
	BurstEvents  = 3
	burstPayload = 360 << 10
	burstSpread  = 40 << 10
)

// eventTypes are the TYPEs of the events of the load.
var EventTypes = []string{"order.created", "order.paid", "invoice.sent", "a.b-c_d.e9"}

// headerNames are the names of the headers of the events of the load.
var headerNames = []string{"trace", "source", "kind"}

// loadEvent is an event that a batch of the load emits.
type LoadEvent struct {
	Stream      string
	Typ         string
	OrderingKey string
	Headers     map[string]string
	Payload     []byte
	// cols are the values of the typed columns of the event after type and
	// payload that its EMIT gives: it leaves out the others, which take
	// their DEFAULT, their expression, or NULL.
	Cols []ColValue
	// nullKey says ORDERING KEY NULL, which gives the event no ordering
	// key.
	NullKey bool
	// structured says that the event goes as a structured EmitMutation, and
	// not as an EMIT.
	Structured bool
	// join says that the event goes in the EMIT of the event before it, as
	// one more row of its VALUES, when the two have the same Stream, the
	// same clauses, and the same columns. from says that the EMIT of the
	// event takes its rows from a FROM unnest of a parameter.
	Join, From bool
	// vis is when the event becomes visible, and its name (schedload.go).
	Vis Visibility
	// skip says that the EMIT of the event has ON ROW ERROR SKIP.
	Skip bool
}

// colValue is the value of a typed column of an event.
type ColValue struct {
	Name string
	V    history.Value
}

// streamOp returns a request on the Streams, with the random numbers of rng.
func (p *Planner) StreamOp(rng *rand.Rand) TxOp {
	tn := p.Tenants[rng.IntN(len(p.Tenants))]
	batch := func(steps []history.Step, emits []history.Emit) TxOp {
		if len(emits) == 0 && rng.IntN(100) < SameStatementsPercent {
			return TxOp{
				Tenant: tn,
				Body: TransactionBody{
					Steps:       steps,
					Decide:      nil,
					Rollback:    rng.IntN(rollbackOneIn) == 0,
					ReadOnly:    false,
					StepRefusal: false,
					Idempotency: opt.None[TxIdempotency](),
					Commit:      opt.None[TxCommitSteps](),
					Cut:         opt.None[TxStreamCut](),
					Sched:       opt.None[SchedFill](),
					Settlements: nil,
					Between:     opt.None[TxBetween](),
				},
			}
		}
		return TxOp{
			Tenant: tn,
			Body: ExecuteTxBody{
				Mode:        BatchReadWrite(),
				Steps:       steps,
				Emits:       emits,
				Settlements: nil,
				Idempotency: opt.None[BatchIdempotency](),
				Limit:       0,
				Cut:         opt.None[BatchCut](),
				Sched:       opt.None[SchedFill](),
			},
		}
	}
	switch k := rng.IntN(100); {
	case k < 40:
		events := p.Events(rng, tn, 1+rng.IntN(2), false)
		steps, emits := p.EmitSteps(tn, events)
		return batch(p.MarkedIn(tn, append(p.Writes(rng, tn), steps...)), emits)
	case k < 55:
		events := p.Events(rng, tn, 1+rng.IntN(3), false)
		steps, emits := p.EmitSteps(tn, events)
		return batch(p.MarkedIn(tn, steps), emits)
	case k < 62:
		return p.otherEmitOp(rng)
	case k < 66:
		return p.fromEmitOp(rng, tn)
	case k < 69:
		return p.skipEmitOp(rng, tn)
	case k < 76:
		return batch(p.MarkedIn(tn, p.truncateStream(rng, tn)), nil)
	}
	return p.streamRead(rng, tn)
}

// events returns n events of the next batch, with the tenant ID tn, to any
// Stream of loadStreams. With burst, they are large events, more than 1 MiB
// in all. An event joins the EMIT of the event before it now and then.
func (p *Planner) Events(rng *rand.Rand, tn string, n int, burst bool) []LoadEvent {
	m := p.Markers + 1
	out := make([]LoadEvent, n)
	for k := range out {
		e := LoadEvent{Stream: LoadStreams[rng.IntN(len(LoadStreams))].Name, Typ: EventTypes[rng.IntN(len(EventTypes))]}
		if k > 0 && !burst && rng.IntN(3) == 0 {
			prev := out[k-1]
			e.Stream, e.OrderingKey, e.NullKey, e.Headers, e.Join = prev.Stream, prev.OrderingKey, prev.NullKey, prev.Headers, true
			e.Cols = typedColsFor(rng, colNames(prev.Cols))
		} else {
			switch rng.IntN(6) {
			case 0, 1:
				e.OrderingKey = fmt.Sprintf("order:%d", rng.IntN(5))
			case 2:
				e.NullKey = true
			}
			for _, h := range headerNames {
				if rng.IntN(3) == 0 {
					if e.Headers == nil {
						e.Headers = map[string]string{}
					}
					e.Headers[h] = fmt.Sprintf("%s-%d", h, rng.IntN(100))
				}
			}
			e.Cols = typedCols(rng, TypedShape)
			e.Structured = rng.IntN(3) == 0
		}
		size := rng.IntN(smallPayload + 1)
		if burst {
			size = burstPayload + rng.IntN(burstSpread)
		}
		tag := EventTag(m, k)
		e.Payload = append([]byte(tag), slices.Repeat([]byte{byte('a' + k%26)}, size)...)
		out[k] = e
	}
	return out
}

// typedCols returns the values of some of the typed columns of the shape
// after type and payload, with the random numbers of rng.
func typedCols(rng *rand.Rand, shape EventShape) []ColValue {
	var names []string
	for _, name := range shape.Names[3:] {
		if name != "n2" && rng.IntN(2) == 0 {
			names = append(names, name)
		}
	}
	return typedColsFor(rng, names)
}

// typedColsFor returns values of the typed columns names, with the random
// numbers of rng: a value of the type of the column, or NULL for a column
// that allows it.
func typedColsFor(rng *rand.Rand, names []string) []ColValue {
	out := make([]ColValue, len(names))
	for k, name := range names {
		var v history.Value
		switch name {
		case "n":
			v = history.Int64Value(int64(rng.IntN(10)))
		case "amt":
			v = history.DecimalValue(fmt.Sprintf("%d.%02d", rng.IntN(1000), rng.IntN(100)))
		case "meta":
			v = history.NullValue()
			if rng.IntN(3) > 0 {
				b := history.NullValue()
				if rng.IntN(2) == 0 {
					b = history.StringValue(fmt.Sprintf("b%d", rng.IntN(10)))
				}
				v = history.StructValue(history.Int64Value(int64(rng.IntN(100))), b)
			}
		case "tags":
			tags := make([]history.Value, rng.IntN(3))
			for i := range tags {
				tags[i] = history.StringValue(fmt.Sprintf("t%d", rng.IntN(5)))
			}
			v = history.ArrayValue(tags...)
		case "code":
			v = history.StringValue(fmt.Sprintf("c%d", rng.IntN(5)))
		case "lk":
			v = history.NullValue()
			if rng.IntN(2) == 0 {
				v = history.Int64Value(int64(rng.IntN(50)))
			}
		}
		out[k] = ColValue{Name: name, V: v}
	}
	return out
}

// colNames returns the names of the columns of cols.
func colNames(cols []ColValue) []string {
	out := make([]string, len(cols))
	for k, c := range cols {
		out[k] = c.Name
	}
	return out
}

// emitSteps returns the EMIT statements of the events of a batch with the
// tenant ID tn that do not go structured, in their order,
// and the structured EmitMutations of the others.
func (p *Planner) EmitSteps(tn string, events []LoadEvent) ([]history.Step, []history.Emit) {
	steps, emits, _ := p.EmitStepsSoon(tn, events)
	return steps, emits
}

// joins reports whether the event e can go in the EMIT of the events of
// group, as one more row of its VALUES.
func joins(group []LoadEvent, e LoadEvent) bool {
	if len(group) == 0 || !e.Join || e.Structured {
		return false
	}
	h := group[0]
	return h.Stream == e.Stream && h.OrderingKey == e.OrderingKey && h.NullKey == e.NullKey && maps.Equal(h.Headers, e.Headers) &&
		h.Vis == e.Vis && h.From == e.From && h.Skip == e.Skip && slices.Equal(colNames(h.Cols), colNames(e.Cols)) && h.Typ != "" && e.Typ != ""
}

// emitStepsSoon returns what emitSteps returns, and the parameters of VISIBLE
// AT of its statements that the client sets at the send.
func (p *Planner) EmitStepsSoon(tn string, events []LoadEvent) ([]history.Step, []history.Emit, []SoonParam) {
	var steps []history.Step
	var emits []history.Emit
	var soon []SoonParam
	var groups [][]LoadEvent
	for _, e := range events {
		if e.Structured {
			em := history.Emit{Stream: e.Stream, Type: e.Typ, OrderingKey: e.OrderingKey, Headers: e.Headers, Payload: e.Payload}
			e.Vis.Structured(&em)
			emits = append(emits, em)
			continue
		}
		if n := len(groups); n > 0 && joins(groups[n-1], e) {
			groups[n-1] = append(groups[n-1], e)
			continue
		}
		groups = append(groups, []LoadEvent{e})
	}
	for _, group := range groups {
		step, at, ok := emitStatement(group)
		if ok {
			soon = append(soon, SoonParam{Place: ParamPlace{Step: len(steps), Param: at}, After: group[0].Vis.Soon})
		}
		steps = append(steps, step)
	}
	return steps, emits, soon
}

// emitStatement returns the EMIT of the events of group, which have the
// same Stream, the same clauses, and the same columns: one row of VALUES
// for each, or one row of a FROM unnest of a parameter for each, or no
// column for an event without a type. at is the index of the parameter of
// VISIBLE AT that the client sets at the send, and ok says that there is
// one.
func emitStatement(group []LoadEvent) (st history.Step, at int, ok bool) {
	h := group[0]
	var sql strings.Builder
	var params []history.Value
	sql.WriteString("EMIT INTO " + h.Stream)
	names := append([]string{"type", "payload"}, colNames(h.Cols)...)
	switch {
	case h.Typ == "":
	case h.From:
		var refs []string
		for _, name := range names {
			refs = append(refs, "u."+name)
		}
		sql.WriteString(" (" + strings.Join(names, ", ") + ") VALUES (" + strings.Join(refs, ", ") + ")")
	default:
		var tuples []string
		for _, e := range group {
			tuples = append(tuples, "("+ParamMarks(len(params), len(names))+")")
			params = append(params, history.StringValue(e.Typ), history.BytesValue(e.Payload))
			for _, c := range e.Cols {
				params = append(params, c.V)
			}
		}
		sql.WriteString(" (" + strings.Join(names, ", ") + ") VALUES " + strings.Join(tuples, ", "))
	}
	switch {
	case h.OrderingKey != "":
		sql.WriteString(" ORDERING KEY " + Mark(len(params)))
		params = append(params, history.StringValue(h.OrderingKey))
	case h.NullKey:
		sql.WriteString(" ORDERING KEY " + Mark(len(params)))
		params = append(params, history.NullValue())
	}
	var headers []history.MapEntry
	for _, name := range slices.Sorted(maps.Keys(h.Headers)) {
		headers = append(headers, history.MapEntry{Key: history.StringValue(name), Value: history.StringValue(h.Headers[name])})
	}
	if len(headers) > 0 {
		sql.WriteString(" HEADERS " + Mark(len(params)))
		params = append(params, history.Value{Map: &headers})
	}
	var vis strings.Builder
	at, ok = h.Vis.Clause(&vis, &params, h.From)
	clauses := vis.String()
	if h.Skip {
		if head, ret, found := strings.Cut(clauses, " RETURNING "); found {
			clauses = head + " ON ROW ERROR SKIP RETURNING " + ret
		} else {
			clauses += " ON ROW ERROR SKIP"
		}
	}
	sql.WriteString(clauses)
	if h.From {
		rows := make([]history.Value, len(group))
		for k, e := range group {
			fields := []history.Value{history.StringValue(e.Typ), history.BytesValue(e.Payload)}
			for _, c := range e.Cols {
				fields = append(fields, c.V)
			}
			rows[k] = history.StructValue(fields...)
		}
		var alias []string
		for _, name := range names {
			alias = append(alias, name+" "+fromColumnTypes[name])
		}
		sql.WriteString(" FROM unnest(" + Mark(len(params)) + ") AS u(" + strings.Join(alias, ", ") + ") ORDER BY u.payload")
		params = append(params, history.ArrayValue(rows...))
	}
	return history.Step{SQL: sql.String(), Params: params}, at, ok
}

// fromColumnTypes are the types of the columns of the rows of an EMIT with
// FROM unnest, which the load sends with the columns n and amt alone.
var fromColumnTypes = map[string]string{"type": "STRING", "payload": "BYTES", "n": "INT64", "amt": "DECIMAL(10, 2)"}

// fromEmitOp returns a batch with the tenant ID tn that emits two to four
// events to a Stream of loadStreams with one EMIT with FROM unnest of a
// parameter, with the random numbers of rng.
func (p *Planner) fromEmitOp(rng *rand.Rand, tn string) TxOp {
	events := p.Events(rng, tn, 2+rng.IntN(3), false)
	var names []string
	for _, name := range []string{"n", "amt"} {
		if rng.IntN(2) == 0 {
			names = append(names, name)
		}
	}
	for k := range events {
		e := &events[k]
		e.Stream, e.OrderingKey, e.NullKey, e.Headers = events[0].Stream, events[0].OrderingKey, events[0].NullKey, events[0].Headers
		e.Cols, e.From, e.Join, e.Structured = typedColsFor(rng, names), true, k > 0, false
	}
	steps, _ := p.EmitSteps(tn, events)
	return ExecuteTxOp(tn, p.MarkedIn(tn, steps)...)
}

// otherEmitOp returns a batch that emits events to a Stream of
// otherStreams, with the random numbers of rng: to the Stream of h_org with
// a tenant ID of that type, or to a Stream without TENANT KEY with none. An
// event of the Stream without columns has an EMIT without columns, which
// gives the tag of the event in its header tagHeader.
func (p *Planner) otherEmitOp(rng *rand.Rand) TxOp {
	spec := OtherStreams[rng.IntN(len(OtherStreams))]
	tn := ""
	if spec.Shape.TenantType != "" {
		tn = spec.Shape.TenantType + sqlmodel.TenantRefSep + p.Tenants[rng.IntN(len(p.Tenants))]
	}
	events := p.Events(rng, tn, 1+rng.IntN(3), false)
	for k := range events {
		e := &events[k]
		e.Stream, e.Structured = spec.Name, false
		switch {
		case spec.Shape.Cols == "":
			e.Typ, e.Payload, e.Cols, e.Join = "", nil, nil, false
			e.Headers = maps.Clone(e.Headers)
			if e.Headers == nil {
				e.Headers = map[string]string{}
			}
			e.Headers[TagHeader] = EventTag(p.Markers+1, k)
		case !e.Join:
			e.Cols = typedCols(rng, spec.Shape)
		default:
			e.Cols = typedColsFor(rng, colNames(events[k-1].Cols))
		}
	}
	steps, _ := p.EmitSteps(tn, events)
	return ExecuteTxOp(tn, p.MarkedIn(tn, steps)...)
}

// truncateStream returns the statements of a batch with the tenant ID tn
// that truncate a Stream: the events of the tenant, sometimes with an EMIT
// to the Stream before or after the truncate.
func (p *Planner) truncateStream(rng *rand.Rand, tn string) []history.Step {
	s := LoadStreams[rng.IntN(len(LoadStreams))].Name
	steps := []history.Step{{SQL: "TRUNCATE STREAM " + s}}
	switch rng.IntN(3) {
	case 0:
		events := p.Events(rng, tn, 1, false)
		events[0].Stream, events[0].Structured = s, false
		emit, _ := p.EmitSteps(tn, events)
		steps = append(emit, steps...)
	case 1:
		events := p.Events(rng, tn, 1, false)
		events[0].Stream, events[0].Structured = s, false
		emit, _ := p.EmitSteps(tn, events)
		steps = append(steps, emit...)
	}
	return steps
}

// agedOneIn says how often a load waits for the max_age of a Stream.
const agedOneIn = 4

// setupEvents returns steps, the statements of a batch of the setup with
// the tenant ID tn, with an EMIT of an event to the Stream that
// keeps its events, the structured EmitMutation of another, and an EMIT of
// an event to the Stream of the scheduled events that becomes visible after
// an hour, with the first name of the load.
func (p *Planner) setupEvents(tn string, steps []history.Step) ([]history.Step, []history.Emit) {
	events := make([]LoadEvent, 3)
	for k := range events {
		events[k] = LoadEvent{Stream: KeepStream, Typ: EventTypes[k], Payload: []byte(EventTag(p.Markers+1, k)), Structured: k == 1}
	}
	events[2].Stream, events[2].Vis = SchedStream, Visibility{Kind: VisAfter, After: time.Hour, Name: EventNames[0]}
	emit, emits := p.EmitSteps(tn, events)
	return append(steps, emit...), emits
}

// addStreamOps adds to l the requests on the Streams that each load has, with
// the random numbers of rng: a burst that passes a limit of its Stream, as a
// batch, and a purge of a tenant in the second half of the requests of a
// worker. It also makes the requests that wait for the max_age of a Stream
// in about one load in agedOneIn.
func (p *Planner) AddStreamOps(rng *rand.Rand, l *TxLoad) {
	// The burst goes to a Stream that rejects it, or drops its oldest
	// events, with a tenant whose limit it passes.
	tn := p.Tenants[rng.IntN(len(p.Tenants))]
	var stream string
	switch rng.IntN(3) {
	case 0:
		stream = "ev_reject"
	case 1:
		stream = "ev_quota"
	default:
		stream = "ev_drop"
	}
	events := p.Events(rng, tn, BurstEvents, true)
	for k := range events {
		events[k].Stream = stream
	}
	steps, emits := p.EmitSteps(tn, events)
	burst := TxOp{
		Tenant: tn,
		Body: ExecuteTxBody{
			Mode:        BatchReadWrite(),
			Steps:       p.MarkedIn(tn, steps),
			Emits:       emits,
			Settlements: nil,
			Idempotency: opt.None[BatchIdempotency](),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
	w := &l.Workers[rng.IntN(len(l.Workers))]
	w.Ops = slices.Insert(w.Ops, rng.IntN(len(w.Ops)+1), burst)

	tn = p.Tenants[rng.IntN(len(p.Tenants))]
	purge := ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{SQL: "PURGE TENANT FORCE"}})...)
	w = &l.Workers[rng.IntN(len(l.Workers))]
	w.Ops = slices.Insert(w.Ops, len(w.Ops)/2+rng.IntN(len(w.Ops)/2+1), purge)

	if rng.IntN(agedOneIn) == 0 {
		l.Aged = p.agedEvents()
	}
}

// withAged returns l with its requests that wait for the max_age of a
// Stream in the middle of the requests of its first worker.
func (l TxLoad) WithAged() TxLoad {
	if len(l.Aged) == 0 {
		return l
	}
	l.Workers = slices.Clone(l.Workers)
	w := &l.Workers[0]
	w.Ops = slices.Insert(slices.Clone(w.Ops), len(w.Ops)/2, l.Aged...)
	return l
}

// agedEvents returns two batches with the first tenant of the load that
// emit an event to the Stream of the load with max_age, the second after a
// wait for longer than the max_age.
func (p *Planner) agedEvents() []TxOp {
	i := slices.IndexFunc(LoadStreams, func(s StreamSpec) bool { return s.MaxAge > 0 })
	spec := LoadStreams[i]
	tn := p.Tenants[0]
	ops := make([]TxOp, 2)
	for k := range ops {
		events := []LoadEvent{{Stream: spec.Name, Typ: EventTypes[0], Payload: []byte(EventTag(p.Markers+1, 0))}}
		steps, _ := p.EmitSteps(tn, events)
		ops[k] = ExecuteTxOp(tn, p.MarkedIn(tn, steps)...)
	}
	ops[1].Wait = spec.MaxAge + 200*time.Millisecond
	return ops
}

// streamRead returns a Query with the tenant ID tn that reads the events of
// a Stream: all of them, in the order of _seq or in no order, or those from
// a _seq.
func (p *Planner) streamRead(rng *rand.Rand, tn string) TxOp {
	s := LoadStreams[rng.IntN(len(LoadStreams))].Name
	step := history.Step{SQL: "SELECT * FROM " + s}
	switch rng.IntN(3) {
	case 0:
		step.SQL += " ORDER BY _seq"
	case 1:
		step.SQL += " WHERE _seq >= $p1 ORDER BY _seq"
		step.Params = []history.Value{history.Uint64Value(uint64(1 + rng.IntN(20)))}
	}
	return QueryStepOp(tn, step)
}

// streamFinalReads returns the Queries that read every event of each Stream
// of the load after the load with CROSS TENANT, of the Streams without
// TENANT KEY and of the Stream of h_org, and the events of the Stream that
// keeps them with each tenant ID of tenants, and then the scheduled events
// of the Stream of the scheduled events, with CROSS TENANT and with each
// tenant ID.
func StreamFinalReads(tenants []string) []TxOp {
	var ops []TxOp
	for _, s := range LoadStreams {
		ops = append(ops, QueryStepOp("", history.Step{SQL: "CROSS TENANT SELECT * FROM " + s.Name}))
	}
	for _, sql := range []string{"SELECT * FROM " + GlobalKeepStream, "SELECT * FROM " + EmptyStream, "CROSS TENANT SELECT * FROM " + OrgStream} {
		ops = append(ops, QueryStepOp("", history.Step{SQL: sql}))
	}
	for _, tn := range tenants {
		ops = append(ops, QueryStepOp(tn, history.Step{SQL: "SELECT * FROM " + KeepStream}))
	}
	ops = append(ops, QueryStepOp("", history.Step{SQL: "CROSS TENANT " + ScheduledRead}))
	for _, tn := range tenants {
		ops = append(ops, QueryStepOp(tn, history.Step{SQL: ScheduledRead}))
	}
	return ops
}

// finalMarkers is the marker of the first batch of promoteOps of life 0,
// and promoteMarkers the number of the markers of the batches of each life.
// No batch of the load has a marker as high, and the batches after the
// workers have higher ones.
const (
	FinalMarkers   = FillerMarkers / 2
	promoteMarkers = 64
)

// promoteOps returns the batches that end the reads of the life life after
// the load: one without a tenant ID, and one with each tenant ID of tenants,
// each on its own shard. Each reads the events of its tenant of the Stream
// of the scheduled events, or the events of the Stream without TENANT KEY
// without a tenant ID, below the first sequence number, which it has none
// of, and inserts its marker. A batch that writes
// makes the scheduled events of the Streams that it reads on its shard
// visible when their time came, in entries before its own, so these
// batches make visible the events that a kill left scheduled: the life
// holds the pass of the transitions back from them with the clock fault
// promotion_hold. The range of the read has no key that those entries
// write, so the batch does not conflict with them, and its entry has their
// leader time.
func PromoteOps(life int, tenants []string) []TxOp {
	var ops []TxOp
	for k, tn := range append([]string{""}, tenants...) {
		read := history.Step{SQL: "SELECT _seq FROM " + SchedStream + " WHERE _seq < 1"}
		if tn == "" {
			read.SQL = "SELECT _seq FROM " + GlobalKeepStream + " WHERE _seq < 1"
		}
		m := FinalMarkers + int64(life)*promoteMarkers + int64(k)
		ops = append(ops, ExecuteTxOp(tn, read, MarkerStepIn(tn, m)))
	}
	return ops
}

// skipEmitOp returns a batch with the tenant ID tn that emits two to four
// events to a Stream of loadStreams with one EMIT with ON ROW ERROR SKIP,
// with the random numbers of rng: with VALUES, or with FROM unnest of a
// parameter without ORDER BY, whose rows have positions. The value of n of
// a row breaks the CHECK constraint of the Stream at times, or is a CAST of
// the marker of the names of the events, which fails with INVALID_VALUE and
// which no error may hold. An EMIT with VALUES has a VISIBLE AFTER longer
// than visibleLimit at times, which fails every row. The EMIT returns the
// receipts at times.
func (p *Planner) skipEmitOp(rng *rand.Rand, tn string) TxOp {
	m := p.Markers + 1
	stream := LoadStreams[rng.IntN(len(LoadStreams))].Name
	n := 2 + rng.IntN(3)
	amount := func() string {
		switch rng.IntN(4) {
		case 0:
			return "-1"
		case 1:
			return MarkerEventName + "-n"
		}
		return fmt.Sprint(rng.IntN(10))
	}
	payload := func(k int) history.Value { return history.BytesValue([]byte(EventTag(m, k) + "skip")) }
	typ := history.StringValue(EventTypes[rng.IntN(len(EventTypes))])
	var sql strings.Builder
	var params []history.Value
	add := func(v history.Value) string {
		params = append(params, v)
		return Mark(len(params) - 1)
	}
	sql.WriteString("EMIT INTO " + stream + " (type, payload, n)")
	if rng.IntN(2) == 0 {
		rows := make([]history.Value, n)
		for k := range n {
			rows[k] = history.StructValue(typ, payload(k), history.StringValue(amount()))
		}
		sql.WriteString(" VALUES (u.type, u.payload, CAST(u.n AS INT64)) FROM unnest(" + add(history.ArrayValue(rows...)) + ") AS u(type STRING, payload BYTES, n STRING)")
	} else {
		var tuples []string
		for k := range n {
			tuples = append(tuples, "("+add(typ)+", "+add(payload(k))+", CAST(lower("+add(history.StringValue(amount()))+") AS INT64))")
		}
		sql.WriteString(" VALUES " + strings.Join(tuples, ", "))
		if rng.IntN(4) == 0 {
			iv, _ := timeval.IntervalFromMicros((VisibleLimit + time.Hour).Microseconds())
			sql.WriteString(" VISIBLE AFTER " + add(sqlmodel.IntervalValue(iv)))
		}
	}
	sql.WriteString(" ON ROW ERROR SKIP")
	if rng.IntN(2) == 0 {
		sql.WriteString(" RETURNING _receipt")
	}
	return ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{SQL: sql.String(), Params: params}})...)
}
