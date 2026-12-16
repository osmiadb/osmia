package harness

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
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
// of their own (streamEvents):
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
// the batch (check.EventTag), so that no two events of the load are the same, and
// the checks find the batch of an event from its payload. An event of the
// Stream without columns has its tag in its header tag.

// createStreamSteps returns the statements that create the Streams of the
// load.
func createStreamSteps() []history.Step {
	var out []history.Step
	for _, s := range slices.Concat(check.LoadStreams, check.OtherStreams) {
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
	burstEvents  = 3
	burstPayload = 360 << 10
	burstSpread  = 40 << 10
)

// eventTypes are the TYPEs of the events of the load.
var eventTypes = []string{"order.created", "order.paid", "invoice.sent", "a.b-c_d.e9"}

// headerNames are the names of the headers of the events of the load.
var headerNames = []string{"trace", "source", "kind"}

// loadEvent is an event that a batch of the load emits.
type loadEvent struct {
	stream      string
	typ         string
	orderingKey string
	headers     map[string]string
	payload     []byte
	// cols are the values of the typed columns of the event after type and
	// payload that its EMIT gives: it leaves out the others, which take
	// their DEFAULT, their expression, or NULL.
	cols []colValue
	// nullKey says ORDERING KEY NULL, which gives the event no ordering
	// key.
	nullKey bool
	// structured says that the event goes as a structured EmitMutation, and
	// not as an EMIT.
	structured bool
	// join says that the event goes in the EMIT of the event before it, as
	// one more row of its VALUES, when the two have the same Stream, the
	// same clauses, and the same columns. from says that the EMIT of the
	// event takes its rows from a FROM unnest of a parameter.
	join, from bool
	// vis is when the event becomes visible, and its name (schedload.go).
	vis visibility
	// skip says that the EMIT of the event has ON ROW ERROR SKIP.
	skip bool
}

// colValue is the value of a typed column of an event.
type colValue struct {
	name string
	v    history.Value
}

// streamOp returns a request on the Streams, with the random numbers of rng.
func (p *planner) streamOp(rng *rand.Rand) txOp {
	tn := p.tenants[rng.IntN(len(p.tenants))]
	batch := func(steps []history.Step, emits []history.Emit) txOp {
		op := txOp{method: history.MethodExecuteTx, tenant: tn, steps: steps, emits: emits}
		if len(emits) == 0 && rng.IntN(100) < sameStatementsPercent {
			op.method, op.rollback = history.MethodTransaction, rng.IntN(rollbackOneIn) == 0
		}
		return op
	}
	switch k := rng.IntN(100); {
	case k < 40:
		events := p.events(rng, tn, 1+rng.IntN(2), false)
		steps, emits := p.emitSteps(tn, events)
		return batch(p.markedIn(tn, append(p.writes(rng, tn), steps...)), emits)
	case k < 55:
		events := p.events(rng, tn, 1+rng.IntN(3), false)
		steps, emits := p.emitSteps(tn, events)
		return batch(p.markedIn(tn, steps), emits)
	case k < 62:
		return p.otherEmitOp(rng)
	case k < 66:
		return p.fromEmitOp(rng, tn)
	case k < 69:
		return p.skipEmitOp(rng, tn)
	case k < 76:
		return batch(p.markedIn(tn, p.truncateStream(rng, tn)), nil)
	}
	return p.streamRead(rng, tn)
}

// events returns n events of the next batch, with the tenant ID tn, to any
// Stream of loadStreams. With burst, they are large events, more than 1 MiB
// in all. An event joins the EMIT of the event before it now and then.
func (p *planner) events(rng *rand.Rand, tn string, n int, burst bool) []loadEvent {
	m := p.markers + 1
	out := make([]loadEvent, n)
	for k := range out {
		e := loadEvent{stream: check.LoadStreams[rng.IntN(len(check.LoadStreams))].Name, typ: eventTypes[rng.IntN(len(eventTypes))]}
		if k > 0 && !burst && rng.IntN(3) == 0 {
			prev := out[k-1]
			e.stream, e.orderingKey, e.nullKey, e.headers, e.join = prev.stream, prev.orderingKey, prev.nullKey, prev.headers, true
			e.cols = typedColsFor(rng, colNames(prev.cols))
		} else {
			switch rng.IntN(6) {
			case 0, 1:
				e.orderingKey = fmt.Sprintf("order:%d", rng.IntN(5))
			case 2:
				e.nullKey = true
			}
			for _, h := range headerNames {
				if rng.IntN(3) == 0 {
					if e.headers == nil {
						e.headers = map[string]string{}
					}
					e.headers[h] = fmt.Sprintf("%s-%d", h, rng.IntN(100))
				}
			}
			e.cols = typedCols(rng, check.TypedShape)
			e.structured = rng.IntN(3) == 0
		}
		size := rng.IntN(smallPayload + 1)
		if burst {
			size = burstPayload + rng.IntN(burstSpread)
		}
		tag := check.EventTag(m, k)
		e.payload = append([]byte(tag), slices.Repeat([]byte{byte('a' + k%26)}, size)...)
		out[k] = e
	}
	return out
}

// typedCols returns the values of some of the typed columns of the shape
// after type and payload, with the random numbers of rng.
func typedCols(rng *rand.Rand, shape check.EventShape) []colValue {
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
func typedColsFor(rng *rand.Rand, names []string) []colValue {
	out := make([]colValue, len(names))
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
		out[k] = colValue{name: name, v: v}
	}
	return out
}

// colNames returns the names of the columns of cols.
func colNames(cols []colValue) []string {
	out := make([]string, len(cols))
	for k, c := range cols {
		out[k] = c.name
	}
	return out
}

// emitSteps returns the EMIT statements of the events of a batch with the
// tenant ID tn that do not go structured, in their order,
// and the structured EmitMutations of the others.
func (p *planner) emitSteps(tn string, events []loadEvent) ([]history.Step, []history.Emit) {
	steps, emits, _ := p.emitStepsSoon(tn, events)
	return steps, emits
}

// joins reports whether the event e can go in the EMIT of the events of
// group, as one more row of its VALUES.
func joins(group []loadEvent, e loadEvent) bool {
	if len(group) == 0 || !e.join || e.structured {
		return false
	}
	h := group[0]
	return h.stream == e.stream && h.orderingKey == e.orderingKey && h.nullKey == e.nullKey && maps.Equal(h.headers, e.headers) &&
		h.vis == e.vis && h.from == e.from && h.skip == e.skip && slices.Equal(colNames(h.cols), colNames(e.cols)) && h.typ != "" && e.typ != ""
}

// emitStepsSoon returns what emitSteps returns, and the parameters of VISIBLE
// AT of its statements that the client sets at the send.
func (p *planner) emitStepsSoon(tn string, events []loadEvent) ([]history.Step, []history.Emit, []soonParam) {
	var steps []history.Step
	var emits []history.Emit
	var soon []soonParam
	var groups [][]loadEvent
	for _, e := range events {
		if e.structured {
			em := history.Emit{Stream: e.stream, Type: e.typ, OrderingKey: e.orderingKey, Headers: e.headers, Payload: e.payload}
			e.vis.structured(&em)
			emits = append(emits, em)
			continue
		}
		if n := len(groups); n > 0 && joins(groups[n-1], e) {
			groups[n-1] = append(groups[n-1], e)
			continue
		}
		groups = append(groups, []loadEvent{e})
	}
	for _, group := range groups {
		step, at, ok := emitStatement(group)
		if ok {
			soon = append(soon, soonParam{place: paramPlace{step: len(steps), param: at}, after: group[0].vis.soon})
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
func emitStatement(group []loadEvent) (st history.Step, at int, ok bool) {
	h := group[0]
	var sql strings.Builder
	var params []history.Value
	sql.WriteString("EMIT INTO " + h.stream)
	names := append([]string{"type", "payload"}, colNames(h.cols)...)
	switch {
	case h.typ == "":
	case h.from:
		var refs []string
		for _, name := range names {
			refs = append(refs, "u."+name)
		}
		sql.WriteString(" (" + strings.Join(names, ", ") + ") VALUES (" + strings.Join(refs, ", ") + ")")
	default:
		var tuples []string
		for _, e := range group {
			tuples = append(tuples, "("+check.ParamMarks(len(params), len(names))+")")
			params = append(params, history.StringValue(e.typ), history.BytesValue(e.payload))
			for _, c := range e.cols {
				params = append(params, c.v)
			}
		}
		sql.WriteString(" (" + strings.Join(names, ", ") + ") VALUES " + strings.Join(tuples, ", "))
	}
	switch {
	case h.orderingKey != "":
		sql.WriteString(" ORDERING KEY " + check.Mark(len(params)))
		params = append(params, history.StringValue(h.orderingKey))
	case h.nullKey:
		sql.WriteString(" ORDERING KEY " + check.Mark(len(params)))
		params = append(params, history.NullValue())
	}
	var headers []history.MapEntry
	for _, name := range slices.Sorted(maps.Keys(h.headers)) {
		headers = append(headers, history.MapEntry{Key: history.StringValue(name), Value: history.StringValue(h.headers[name])})
	}
	if len(headers) > 0 {
		sql.WriteString(" HEADERS " + check.Mark(len(params)))
		params = append(params, history.Value{Map: &headers})
	}
	var vis strings.Builder
	at, ok = h.vis.clause(&vis, &params, h.from)
	clauses := vis.String()
	if h.skip {
		if head, ret, found := strings.Cut(clauses, " RETURNING "); found {
			clauses = head + " ON ROW ERROR SKIP RETURNING " + ret
		} else {
			clauses += " ON ROW ERROR SKIP"
		}
	}
	sql.WriteString(clauses)
	if h.from {
		rows := make([]history.Value, len(group))
		for k, e := range group {
			fields := []history.Value{history.StringValue(e.typ), history.BytesValue(e.payload)}
			for _, c := range e.cols {
				fields = append(fields, c.v)
			}
			rows[k] = history.StructValue(fields...)
		}
		var alias []string
		for _, name := range names {
			alias = append(alias, name+" "+fromColumnTypes[name])
		}
		sql.WriteString(" FROM unnest(" + check.Mark(len(params)) + ") AS u(" + strings.Join(alias, ", ") + ") ORDER BY u.payload")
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
func (p *planner) fromEmitOp(rng *rand.Rand, tn string) txOp {
	events := p.events(rng, tn, 2+rng.IntN(3), false)
	var names []string
	for _, name := range []string{"n", "amt"} {
		if rng.IntN(2) == 0 {
			names = append(names, name)
		}
	}
	for k := range events {
		e := &events[k]
		e.stream, e.orderingKey, e.nullKey, e.headers = events[0].stream, events[0].orderingKey, events[0].nullKey, events[0].headers
		e.cols, e.from, e.join, e.structured = typedColsFor(rng, names), true, k > 0, false
	}
	steps, _ := p.emitSteps(tn, events)
	return txOp{method: history.MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)}
}

// otherEmitOp returns a batch that emits events to a Stream of
// otherStreams, with the random numbers of rng: to the Stream of h_org with
// a tenant ID of that type, or to a Stream without TENANT KEY with none. An
// event of the Stream without columns has an EMIT without columns, which
// gives the tag of the event in its header tagHeader.
func (p *planner) otherEmitOp(rng *rand.Rand) txOp {
	spec := check.OtherStreams[rng.IntN(len(check.OtherStreams))]
	tn := ""
	if spec.Shape.TenantType != "" {
		tn = spec.Shape.TenantType + sqlmodel.TenantRefSep + p.tenants[rng.IntN(len(p.tenants))]
	}
	events := p.events(rng, tn, 1+rng.IntN(3), false)
	for k := range events {
		e := &events[k]
		e.stream, e.structured = spec.Name, false
		switch {
		case spec.Shape.Cols == "":
			e.typ, e.payload, e.cols, e.join = "", nil, nil, false
			e.headers = maps.Clone(e.headers)
			if e.headers == nil {
				e.headers = map[string]string{}
			}
			e.headers[check.TagHeader] = check.EventTag(p.markers+1, k)
		case !e.join:
			e.cols = typedCols(rng, spec.Shape)
		default:
			e.cols = typedColsFor(rng, colNames(events[k-1].cols))
		}
	}
	steps, _ := p.emitSteps(tn, events)
	return txOp{method: history.MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)}
}

// truncateStream returns the statements of a batch with the tenant ID tn
// that truncate a Stream: the events of the tenant, sometimes with an EMIT
// to the Stream before or after the truncate.
func (p *planner) truncateStream(rng *rand.Rand, tn string) []history.Step {
	s := check.LoadStreams[rng.IntN(len(check.LoadStreams))].Name
	steps := []history.Step{{SQL: "TRUNCATE STREAM " + s}}
	switch rng.IntN(3) {
	case 0:
		events := p.events(rng, tn, 1, false)
		events[0].stream, events[0].structured = s, false
		emit, _ := p.emitSteps(tn, events)
		steps = append(emit, steps...)
	case 1:
		events := p.events(rng, tn, 1, false)
		events[0].stream, events[0].structured = s, false
		emit, _ := p.emitSteps(tn, events)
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
func (p *planner) setupEvents(tn string, steps []history.Step) ([]history.Step, []history.Emit) {
	events := make([]loadEvent, 3)
	for k := range events {
		events[k] = loadEvent{stream: check.KeepStream, typ: eventTypes[k], payload: []byte(check.EventTag(p.markers+1, k)), structured: k == 1}
	}
	events[2].stream, events[2].vis = check.SchedStream, visibility{kind: visAfter, after: time.Hour, name: eventNames[0]}
	emit, emits := p.emitSteps(tn, events)
	return append(steps, emit...), emits
}

// addStreamOps adds to l the requests on the Streams that each load has, with
// the random numbers of rng: a burst that passes a limit of its Stream, as a
// batch, and a purge of a tenant in the second half of the requests of a
// worker. It also makes the requests that wait for the max_age of a Stream
// in about one load in agedOneIn.
func (p *planner) addStreamOps(rng *rand.Rand, l *txLoad) {
	// The burst goes to a Stream that rejects it, or drops its oldest
	// events, with a tenant whose limit it passes.
	tn := p.tenants[rng.IntN(len(p.tenants))]
	var stream string
	switch rng.IntN(3) {
	case 0:
		stream = "ev_reject"
	case 1:
		stream = "ev_quota"
	default:
		stream = "ev_drop"
	}
	events := p.events(rng, tn, burstEvents, true)
	for k := range events {
		events[k].stream = stream
	}
	steps, emits := p.emitSteps(tn, events)
	burst := txOp{method: history.MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), emits: emits}
	w := &l.workers[rng.IntN(len(l.workers))]
	w.ops = slices.Insert(w.ops, rng.IntN(len(w.ops)+1), burst)

	tn = p.tenants[rng.IntN(len(p.tenants))]
	purge := txOp{method: history.MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []history.Step{{SQL: "PURGE TENANT FORCE"}})}
	w = &l.workers[rng.IntN(len(l.workers))]
	w.ops = slices.Insert(w.ops, len(w.ops)/2+rng.IntN(len(w.ops)/2+1), purge)

	if rng.IntN(agedOneIn) == 0 {
		l.aged = p.agedEvents()
	}
}

// withAged returns l with its requests that wait for the max_age of a
// Stream in the middle of the requests of its first worker.
func (l txLoad) withAged() txLoad {
	if len(l.aged) == 0 {
		return l
	}
	l.workers = slices.Clone(l.workers)
	w := &l.workers[0]
	w.ops = slices.Insert(slices.Clone(w.ops), len(w.ops)/2, l.aged...)
	return l
}

// agedEvents returns two batches with the first tenant of the load that
// emit an event to the Stream of the load with max_age, the second after a
// wait for longer than the max_age.
func (p *planner) agedEvents() []txOp {
	i := slices.IndexFunc(check.LoadStreams, func(s check.StreamSpec) bool { return s.MaxAge > 0 })
	spec := check.LoadStreams[i]
	tn := p.tenants[0]
	ops := make([]txOp, 2)
	for k := range ops {
		events := []loadEvent{{stream: spec.Name, typ: eventTypes[0], payload: []byte(check.EventTag(p.markers+1, 0))}}
		steps, _ := p.emitSteps(tn, events)
		ops[k] = txOp{method: history.MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)}
	}
	ops[1].wait = spec.MaxAge + 200*time.Millisecond
	return ops
}

// streamRead returns a Query with the tenant ID tn that reads the events of
// a Stream: all of them, in the order of _seq or in no order, or those from
// a _seq.
func (p *planner) streamRead(rng *rand.Rand, tn string) txOp {
	s := check.LoadStreams[rng.IntN(len(check.LoadStreams))].Name
	step := history.Step{SQL: "SELECT * FROM " + s}
	switch rng.IntN(3) {
	case 0:
		step.SQL += " ORDER BY _seq"
	case 1:
		step.SQL += " WHERE _seq >= $p1 ORDER BY _seq"
		step.Params = []history.Value{history.Uint64Value(uint64(1 + rng.IntN(20)))}
	}
	return txOp{method: history.MethodQuery, tenant: tn, steps: []history.Step{step}}
}

// streamFinalReads returns the Queries that read every event of each Stream
// of the load after the load with CROSS TENANT, of the Streams without
// TENANT KEY and of the Stream of h_org, and the events of the Stream that
// keeps them with each tenant ID of tenants, and then the scheduled events
// of the Stream of the scheduled events, with CROSS TENANT and with each
// tenant ID.
func streamFinalReads(tenants []string) []txOp {
	var ops []txOp
	for _, s := range check.LoadStreams {
		ops = append(ops, txOp{method: history.MethodQuery, steps: []history.Step{{SQL: "CROSS TENANT SELECT * FROM " + s.Name}}})
	}
	for _, sql := range []string{"SELECT * FROM " + check.GlobalKeepStream, "SELECT * FROM " + check.EmptyStream, "CROSS TENANT SELECT * FROM " + check.OrgStream} {
		ops = append(ops, txOp{method: history.MethodQuery, steps: []history.Step{{SQL: sql}}})
	}
	for _, tn := range tenants {
		ops = append(ops, txOp{method: history.MethodQuery, tenant: tn, steps: []history.Step{{SQL: "SELECT * FROM " + check.KeepStream}}})
	}
	ops = append(ops, txOp{method: history.MethodQuery, steps: []history.Step{{SQL: "CROSS TENANT " + check.ScheduledRead}}})
	for _, tn := range tenants {
		ops = append(ops, txOp{method: history.MethodQuery, tenant: tn, steps: []history.Step{{SQL: check.ScheduledRead}}})
	}
	return ops
}

// finalMarkers is the marker of the first batch of promoteOps of life 0,
// and promoteMarkers the number of the markers of the batches of each life.
// No batch of the load has a marker as high, and the batches after the
// workers have higher ones.
const (
	finalMarkers   = fillerMarkers / 2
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
func promoteOps(life int, tenants []string) []txOp {
	var ops []txOp
	for k, tn := range append([]string{""}, tenants...) {
		read := history.Step{SQL: "SELECT _seq FROM " + check.SchedStream + " WHERE _seq < 1"}
		if tn == "" {
			read.SQL = "SELECT _seq FROM " + check.GlobalKeepStream + " WHERE _seq < 1"
		}
		m := finalMarkers + int64(life)*promoteMarkers + int64(k)
		ops = append(ops, txOp{method: history.MethodExecuteTx, tenant: tn, steps: []history.Step{read, check.MarkerStepIn(tn, m)}})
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
func (p *planner) skipEmitOp(rng *rand.Rand, tn string) txOp {
	m := p.markers + 1
	stream := check.LoadStreams[rng.IntN(len(check.LoadStreams))].Name
	n := 2 + rng.IntN(3)
	amount := func() string {
		switch rng.IntN(4) {
		case 0:
			return "-1"
		case 1:
			return check.MarkerEventName + "-n"
		}
		return fmt.Sprint(rng.IntN(10))
	}
	payload := func(k int) history.Value { return history.BytesValue([]byte(check.EventTag(m, k) + "skip")) }
	typ := history.StringValue(eventTypes[rng.IntN(len(eventTypes))])
	var sql strings.Builder
	var params []history.Value
	add := func(v history.Value) string {
		params = append(params, v)
		return check.Mark(len(params) - 1)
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
			iv, _ := timeval.IntervalFromMicros((check.VisibleLimit + time.Hour).Microseconds())
			sql.WriteString(" VISIBLE AFTER " + add(sqlmodel.IntervalValue(iv)))
		}
	}
	sql.WriteString(" ON ROW ERROR SKIP")
	if rng.IntN(2) == 0 {
		sql.WriteString(" RETURNING _receipt")
	}
	return txOp{method: history.MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []history.Step{{SQL: sql.String(), Params: params}})}
}
