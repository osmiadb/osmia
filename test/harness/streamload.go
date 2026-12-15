package harness

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
// the batch (eventTag), so that no two events of the load are the same, and
// the checks find the batch of an event from its payload. An event of the
// Stream without columns has its tag in its header tag.

// eventShape is the columns of the events of a Stream or a Queue of the
// load: the text of its column definitions after its name, with TENANT KEY,
// or "" for none, the names of its columns, and the tenant type of its
// TENANT KEY, or "" for none.
type eventShape struct {
	cols       string
	names      []string
	tenantType string
}

// The event shapes of the load. typedShape has TENANT KEY of h_tenant and a
// link to a table of the same tenant type, globalShape no TENANT KEY and a
// link to a table without one, orgShape TENANT KEY of h_org and a link to a
// SHARED table, and noneShape no column. baseShape is the shape of the
// Streams of the checks of the scale and of the package, whose nodes have no
// other table, and plainShape the shape of the Stream of the crash load.
var (
	typedShape = eventShape{
		cols:  "(g h_tenant, type STRING, payload BYTES, " + typedEventColumns + ", LINK el (lk) TO " + apTable + ") TENANT KEY (g)",
		names: typedEventNames, tenantType: tenantTypeName,
	}
	globalShape = eventShape{
		cols:  "(g Nullable(STRING), type STRING, payload BYTES, " + typedEventColumns + ", LINK el (lk) TO " + npTable + ")",
		names: typedEventNames,
	}
	orgShape = eventShape{
		cols:  "(g h_org, type STRING, payload BYTES, n INT64 DEFAULT 1, n2 INT64 AS (n * 2) STORED, lk Nullable(INT64), CHECK (n >= 0), LINK el (lk) TO " + shCfgTable + ") TENANT KEY (g)",
		names: []string{"g", "type", "payload", "n", "n2", "lk"}, tenantType: "h_org",
	}
	// schedShape is typedShape without the link: the load drops and
	// creates the Stream of the scheduled events again, and the definition
	// of the target of a link lists the objects whose links name it.
	schedShape = eventShape{cols: "(g h_tenant, type STRING, payload BYTES, " + typedEventColumns + ") TENANT KEY (g)", names: typedEventNames, tenantType: tenantTypeName}
	noneShape  = eventShape{}
	baseShape  = eventShape{cols: loadEventColumns, names: []string{"g", "type", "payload"}, tenantType: tenantTypeName}
	plainShape = eventShape{cols: "(g Nullable(STRING), type STRING, payload BYTES)", names: []string{"g", "type", "payload"}}
)

// typedEventColumns are the typed columns of typedShape and globalShape
// after type and payload, and typedEventNames the names of all the columns
// of these shapes.
const typedEventColumns = "n INT64 DEFAULT 1, amt DECIMAL(10, 2) DEFAULT 0, meta Nullable(Struct(a INT64, b Nullable(STRING))), " +
	"tags Array(STRING) DEFAULT ARRAY[], code Nullable(" + nomCodeType + "), n2 INT64 AS (n * 2) STORED, lk Nullable(INT64), CHECK (n >= 0)"

var typedEventNames = []string{"g", "type", "payload", "n", "amt", "meta", "tags", "code", "n2", "lk"}

// streamSpec is a Stream or a Queue of the load: its name, the shape of its
// events, the settings of its CREATE STREAM or CREATE QUEUE, and the limits
// that the settings give.
type streamSpec struct {
	name     string
	shape    eventShape
	settings string
	// queue says that the object is a Queue, with the definition qdef, with
	// no object ID and no columns.
	queue bool
	qdef  catalog.Queue
	// maxSize and maxSizePerTenant are the limits in bytes, or 0 for none,
	// and maxAge the time that the Stream keeps an event, or 0 for no limit.
	maxSize, maxSizePerTenant uint64
	maxAge                    time.Duration
	dropOldest                bool
}

// global reports whether the object has no TENANT KEY.
func (s streamSpec) global() bool { return s.shape.tenantType == "" }

// loadEventColumns are the columns of the events of baseShape: the column g
// of TENANT KEY, then type and payload, which the checks read
// (eventColumns).
const loadEventColumns = "(g h_tenant, type STRING, payload BYTES) TENANT KEY (g)"

// create returns the CREATE STREAM or the CREATE QUEUE of s.
func (s streamSpec) create() string {
	kind := "STREAM"
	if s.queue {
		kind = "QUEUE"
	}
	sql := "CREATE " + kind + " " + s.name
	if s.shape.cols != "" {
		sql += " " + s.shape.cols
	}
	if s.settings != "" {
		sql += " WITH (" + s.settings + ")"
	}
	return sql
}

// eventDecodeColumns are the columns type and payload of the event shapes,
// with the column IDs that CREATE STREAM gives them.
var eventDecodeColumns = []catalog.Column{
	{ID: 2, Name: "type", Type: types.Of(types.String)},
	{ID: 3, Name: "payload", Type: types.Of(types.Bytes)},
}

// eventColumns returns the type and the payload of an event of the load,
// from the bytes of its columns. An event of a Stream without columns has
// neither, and returns "" for each.
func eventColumns(data []byte) (typ, payload string, err error) {
	if len(data) == 0 {
		return "", "", nil
	}
	vals := make([]types.Value, len(eventDecodeColumns))
	if err := access.DecodeEventColumnsInto(eventDecodeColumns, nil, data, vals); err != nil {
		return "", "", err
	}
	switch {
	case vals[0].IsNull() && vals[1].IsNull():
		return "", "", nil
	case vals[0].IsNull() || vals[1].IsNull():
		return "", "", errors.New("the event has a type and no payload, or a payload and no type")
	}
	return vals[0].AsString(), vals[1].AsBytes(), nil
}

// loadStreams are the Streams of the load of h_tenant. A name of a Stream or
// a Queue of the load, and no name of a table, begins with streamPrefix.
var loadStreams = []streamSpec{
	{
		name: "ev_reject", shape: typedShape,
		settings: "max_size = '1 MiB', on_full = 'REJECT'",
		maxSize:  1 << 20,
	},
	{
		name: "ev_quota", shape: typedShape,
		settings:         "max_size = '4 MiB', max_size_per_tenant = '1 MiB'",
		maxSize:          4 << 20,
		maxSizePerTenant: 1 << 20,
	},
	{
		name: "ev_drop", shape: typedShape,
		settings:         "max_age = '1 second', max_size = '1 MiB', max_size_per_tenant = '1 MiB', on_full = 'DROP_OLDEST'",
		maxSize:          1 << 20,
		maxSizePerTenant: 1 << 20,
		maxAge:           time.Second,
		dropOldest:       true,
	},
	{
		name: "ev_keep", shape: typedShape,
		settings:   "max_size = '64 MiB', on_full = 'DROP_OLDEST'",
		maxSize:    64 << 20,
		dropOldest: true,
	},
	{
		name: schedStream, shape: schedShape,
		settings:         "max_size = '16 MiB', max_size_per_tenant = '4 MiB'",
		maxSize:          16 << 20,
		maxSizePerTenant: 4 << 20,
	},
}

// globalKeepStream is the Stream of the load without TENANT KEY: the
// requests without a tenant ID that seed and fill the segments of the
// Global Shard emit to it, and it keeps their events. orgStream is the
// Stream of h_org, and emptyStream the Stream without columns, whose
// events the requests without a tenant ID emit with no column.
const (
	globalKeepStream = "ev_gkeep"
	orgStream        = "ev_org"
	emptyStream      = "ev_g0"
)

var globalKeepSpec = streamSpec{
	name: globalKeepStream, shape: globalShape,
	settings:   "max_size = '64 MiB', on_full = 'DROP_OLDEST'",
	maxSize:    64 << 20,
	dropOldest: true,
}

// otherStreams are the Streams of the load of other shapes than loadStreams.
var otherStreams = []streamSpec{
	globalKeepSpec,
	{name: orgStream, shape: orgShape, settings: "max_size = '16 MiB'", maxSize: 16 << 20},
	{name: emptyStream, shape: noneShape, settings: "max_size = '16 MiB'", maxSize: 16 << 20},
}

// crashStream is a Stream created, emitted to, and dropped in crashTxLoad.
const crashStream = "ev_crash"

var crashStreamSpec = streamSpec{
	name: crashStream, shape: plainShape,
	settings: "max_size = '1 MiB'",
	maxSize:  1 << 20,
}

// streamPrefix begins the name of each Stream and each Queue of the load.
const streamPrefix = "ev_"

// isStreamName reports whether name is the name of a Stream or a Queue of
// the load.
func isStreamName(name string) bool { return strings.HasPrefix(name, streamPrefix) }

// streamSpecOf returns the Stream or the Queue of the load with the name
// name.
func streamSpecOf(name string) (streamSpec, bool) {
	if name == crashStream {
		return crashStreamSpec, true
	}
	all := slices.Concat(loadStreams, consumerStreams, otherStreams, loadQueues, typeProbeObjects)
	i := slices.IndexFunc(all, func(s streamSpec) bool { return s.name == name })
	if i < 0 {
		return streamSpec{}, false
	}
	return all[i], true
}

// createStreamSteps returns the statements that create the Streams of the
// load.
func createStreamSteps() []Step {
	var out []Step
	for _, s := range slices.Concat(loadStreams, otherStreams) {
		out = append(out, Step{SQL: s.create()})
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
	v    Value
}

// eventTag returns the tag that begins the payload of event k of the batch
// with the marker m.
func eventTag(m int64, k int) string { return fmt.Sprintf("e%d.%d;", m, k) }

// tagHeader is the header that holds the tag of an event of a Stream
// without columns.
const tagHeader = "tag"

// streamOp returns a request on the Streams, with the random numbers of rng.
func (p *planner) streamOp(rng *rand.Rand) txOp {
	tn := p.tenants[rng.IntN(len(p.tenants))]
	batch := func(steps []Step, emits []Emit) txOp {
		op := txOp{method: MethodExecuteTx, tenant: tn, steps: steps, emits: emits}
		if len(emits) == 0 && rng.IntN(100) < sameStatementsPercent {
			op.method, op.rollback = MethodTransaction, rng.IntN(rollbackOneIn) == 0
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
		e := loadEvent{stream: loadStreams[rng.IntN(len(loadStreams))].name, typ: eventTypes[rng.IntN(len(eventTypes))]}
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
			e.cols = typedCols(rng, typedShape)
			e.structured = rng.IntN(3) == 0
		}
		size := rng.IntN(smallPayload + 1)
		if burst {
			size = burstPayload + rng.IntN(burstSpread)
		}
		tag := eventTag(m, k)
		e.payload = append([]byte(tag), slices.Repeat([]byte{byte('a' + k%26)}, size)...)
		out[k] = e
	}
	return out
}

// typedCols returns the values of some of the typed columns of the shape
// after type and payload, with the random numbers of rng.
func typedCols(rng *rand.Rand, shape eventShape) []colValue {
	var names []string
	for _, name := range shape.names[3:] {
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
		var v Value
		switch name {
		case "n":
			v = Int64Value(int64(rng.IntN(10)))
		case "amt":
			v = DecimalValue(fmt.Sprintf("%d.%02d", rng.IntN(1000), rng.IntN(100)))
		case "meta":
			v = NullValue()
			if rng.IntN(3) > 0 {
				b := NullValue()
				if rng.IntN(2) == 0 {
					b = StringValue(fmt.Sprintf("b%d", rng.IntN(10)))
				}
				v = StructValue(Int64Value(int64(rng.IntN(100))), b)
			}
		case "tags":
			tags := make([]Value, rng.IntN(3))
			for i := range tags {
				tags[i] = StringValue(fmt.Sprintf("t%d", rng.IntN(5)))
			}
			v = ArrayValue(tags...)
		case "code":
			v = StringValue(fmt.Sprintf("c%d", rng.IntN(5)))
		case "lk":
			v = NullValue()
			if rng.IntN(2) == 0 {
				v = Int64Value(int64(rng.IntN(50)))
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
func (p *planner) emitSteps(tn string, events []loadEvent) ([]Step, []Emit) {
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
func (p *planner) emitStepsSoon(tn string, events []loadEvent) ([]Step, []Emit, []soonParam) {
	var steps []Step
	var emits []Emit
	var soon []soonParam
	var groups [][]loadEvent
	for _, e := range events {
		if e.structured {
			em := Emit{Stream: e.stream, Type: e.typ, OrderingKey: e.orderingKey, Headers: e.headers, Payload: e.payload}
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
func emitStatement(group []loadEvent) (st Step, at int, ok bool) {
	h := group[0]
	var sql strings.Builder
	var params []Value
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
			tuples = append(tuples, "("+paramMarks(len(params), len(names))+")")
			params = append(params, StringValue(e.typ), BytesValue(e.payload))
			for _, c := range e.cols {
				params = append(params, c.v)
			}
		}
		sql.WriteString(" (" + strings.Join(names, ", ") + ") VALUES " + strings.Join(tuples, ", "))
	}
	switch {
	case h.orderingKey != "":
		sql.WriteString(" ORDERING KEY " + mark(len(params)))
		params = append(params, StringValue(h.orderingKey))
	case h.nullKey:
		sql.WriteString(" ORDERING KEY " + mark(len(params)))
		params = append(params, NullValue())
	}
	var headers []MapEntry
	for _, name := range slices.Sorted(maps.Keys(h.headers)) {
		headers = append(headers, MapEntry{Key: StringValue(name), Value: StringValue(h.headers[name])})
	}
	if len(headers) > 0 {
		sql.WriteString(" HEADERS " + mark(len(params)))
		params = append(params, Value{Map: &headers})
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
		rows := make([]Value, len(group))
		for k, e := range group {
			fields := []Value{StringValue(e.typ), BytesValue(e.payload)}
			for _, c := range e.cols {
				fields = append(fields, c.v)
			}
			rows[k] = StructValue(fields...)
		}
		var alias []string
		for _, name := range names {
			alias = append(alias, name+" "+fromColumnTypes[name])
		}
		sql.WriteString(" FROM unnest(" + mark(len(params)) + ") AS u(" + strings.Join(alias, ", ") + ") ORDER BY u.payload")
		params = append(params, ArrayValue(rows...))
	}
	return Step{SQL: sql.String(), Params: params}, at, ok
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
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)}
}

// otherEmitOp returns a batch that emits events to a Stream of
// otherStreams, with the random numbers of rng: to the Stream of h_org with
// a tenant ID of that type, or to a Stream without TENANT KEY with none. An
// event of the Stream without columns has an EMIT without columns, which
// gives the tag of the event in its header tagHeader.
func (p *planner) otherEmitOp(rng *rand.Rand) txOp {
	spec := otherStreams[rng.IntN(len(otherStreams))]
	tn := ""
	if spec.shape.tenantType != "" {
		tn = spec.shape.tenantType + tenantRefSep + p.tenants[rng.IntN(len(p.tenants))]
	}
	events := p.events(rng, tn, 1+rng.IntN(3), false)
	for k := range events {
		e := &events[k]
		e.stream, e.structured = spec.name, false
		switch {
		case spec.shape.cols == "":
			e.typ, e.payload, e.cols, e.join = "", nil, nil, false
			e.headers = maps.Clone(e.headers)
			if e.headers == nil {
				e.headers = map[string]string{}
			}
			e.headers[tagHeader] = eventTag(p.markers+1, k)
		case !e.join:
			e.cols = typedCols(rng, spec.shape)
		default:
			e.cols = typedColsFor(rng, colNames(events[k-1].cols))
		}
	}
	steps, _ := p.emitSteps(tn, events)
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)}
}

// truncateStream returns the statements of a batch with the tenant ID tn
// that truncate a Stream: the events of the tenant, sometimes with an EMIT
// to the Stream before or after the truncate.
func (p *planner) truncateStream(rng *rand.Rand, tn string) []Step {
	s := loadStreams[rng.IntN(len(loadStreams))].name
	steps := []Step{{SQL: "TRUNCATE STREAM " + s}}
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
func (p *planner) setupEvents(tn string, steps []Step) ([]Step, []Emit) {
	events := make([]loadEvent, 3)
	for k := range events {
		events[k] = loadEvent{stream: keepStream, typ: eventTypes[k], payload: []byte(eventTag(p.markers+1, k)), structured: k == 1}
	}
	events[2].stream, events[2].vis = schedStream, visibility{kind: visAfter, after: time.Hour, name: eventNames[0]}
	emit, emits := p.emitSteps(tn, events)
	return append(steps, emit...), emits
}

// keepStream is the Stream of the load that keeps its events: no limit of it
// is within the reach of the load, and it has no max_age.
const keepStream = "ev_keep"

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
	burst := txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), emits: emits}
	w := &l.workers[rng.IntN(len(l.workers))]
	w.ops = slices.Insert(w.ops, rng.IntN(len(w.ops)+1), burst)

	tn = p.tenants[rng.IntN(len(p.tenants))]
	purge := txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{{SQL: "PURGE TENANT"}})}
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
	i := slices.IndexFunc(loadStreams, func(s streamSpec) bool { return s.maxAge > 0 })
	spec := loadStreams[i]
	tn := p.tenants[0]
	ops := make([]txOp, 2)
	for k := range ops {
		events := []loadEvent{{stream: spec.name, typ: eventTypes[0], payload: []byte(eventTag(p.markers+1, 0))}}
		steps, _ := p.emitSteps(tn, events)
		ops[k] = txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)}
	}
	ops[1].wait = spec.maxAge + 200*time.Millisecond
	return ops
}

// streamRead returns a Query with the tenant ID tn that reads the events of
// a Stream: all of them, in the order of _seq or in no order, or those from
// a _seq.
func (p *planner) streamRead(rng *rand.Rand, tn string) txOp {
	s := loadStreams[rng.IntN(len(loadStreams))].name
	step := Step{SQL: "SELECT * FROM " + s}
	switch rng.IntN(3) {
	case 0:
		step.SQL += " ORDER BY _seq"
	case 1:
		step.SQL += " WHERE _seq >= $p1 ORDER BY _seq"
		step.Params = []Value{Uint64Value(uint64(1 + rng.IntN(20)))}
	}
	return txOp{method: MethodQuery, tenant: tn, steps: []Step{step}}
}

// streamFinalReads returns the Queries that read every event of each Stream
// of the load after the load with CROSS TENANT, of the Streams without
// TENANT KEY and of the Stream of h_org, and the events of the Stream that
// keeps them with each tenant ID of tenants, and then the scheduled events
// of the Stream of the scheduled events, with CROSS TENANT and with each
// tenant ID.
func streamFinalReads(tenants []string) []txOp {
	var ops []txOp
	for _, s := range loadStreams {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT SELECT * FROM " + s.name}}})
	}
	for _, sql := range []string{"SELECT * FROM " + globalKeepStream, "SELECT * FROM " + emptyStream, "CROSS TENANT SELECT * FROM " + orgStream} {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: sql}}})
	}
	for _, tn := range tenants {
		ops = append(ops, txOp{method: MethodQuery, tenant: tn, steps: []Step{{SQL: "SELECT * FROM " + keepStream}}})
	}
	ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT " + scheduledRead}}})
	for _, tn := range tenants {
		ops = append(ops, txOp{method: MethodQuery, tenant: tn, steps: []Step{{SQL: scheduledRead}}})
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
		read := Step{SQL: "SELECT _seq FROM " + schedStream + " WHERE _seq < 1"}
		if tn == "" {
			read.SQL = "SELECT _seq FROM " + globalKeepStream + " WHERE _seq < 1"
		}
		m := finalMarkers + int64(life)*promoteMarkers + int64(k)
		ops = append(ops, txOp{method: MethodExecuteTx, tenant: tn, steps: []Step{read, markerStepIn(tn, m)}})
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
	stream := loadStreams[rng.IntN(len(loadStreams))].name
	n := 2 + rng.IntN(3)
	amount := func() string {
		switch rng.IntN(4) {
		case 0:
			return "-1"
		case 1:
			return markerEventName + "-n"
		}
		return fmt.Sprint(rng.IntN(10))
	}
	payload := func(k int) Value { return BytesValue([]byte(eventTag(m, k) + "skip")) }
	typ := StringValue(eventTypes[rng.IntN(len(eventTypes))])
	var sql strings.Builder
	var params []Value
	add := func(v Value) string {
		params = append(params, v)
		return mark(len(params) - 1)
	}
	sql.WriteString("EMIT INTO " + stream + " (type, payload, n)")
	if rng.IntN(2) == 0 {
		rows := make([]Value, n)
		for k := range n {
			rows[k] = StructValue(typ, payload(k), StringValue(amount()))
		}
		sql.WriteString(" VALUES (u.type, u.payload, CAST(u.n AS INT64)) FROM unnest(" + add(ArrayValue(rows...)) + ") AS u(type STRING, payload BYTES, n STRING)")
	} else {
		var tuples []string
		for k := range n {
			tuples = append(tuples, "("+add(typ)+", "+add(payload(k))+", CAST(lower("+add(StringValue(amount()))+") AS INT64))")
		}
		sql.WriteString(" VALUES " + strings.Join(tuples, ", "))
		if rng.IntN(4) == 0 {
			iv, _ := timeval.IntervalFromMicros((visibleLimit + time.Hour).Microseconds())
			sql.WriteString(" VISIBLE AFTER " + add(IntervalValue(iv)))
		}
	}
	sql.WriteString(" ON ROW ERROR SKIP")
	if rng.IntN(2) == 0 {
		sql.WriteString(" RETURNING _receipt")
	}
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{{SQL: sql.String(), Params: params}})}
}
