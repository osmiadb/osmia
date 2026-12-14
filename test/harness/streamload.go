package harness

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
//     structured EmitMutation, which only a batch has,
//   - a batch that only emits events,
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
// Each Stream of the load has TENANT KEY (g) of the tenant type h_tenant,
// and the columns type and payload (loadEventColumns), so each request on
// the Streams has a tenant ID, and an event has the tenant of its batch: its
// EMIT leaves out the column g. The payload of each event begins with a tag
// of the marker of its batch and of its place in the batch (eventTag), so
// that no two events of the load are the same, and the checks find the
// batch of an event from its payload.

// streamSpec is a Stream of the load: its name, the settings of its CREATE
// STREAM, and the limits that the settings give.
type streamSpec struct {
	name     string
	settings string
	// maxSize and maxSizePerTenant are the limits in bytes, or 0 for none,
	// and maxAge the time that the Stream keeps an event, or 0 for no limit.
	maxSize, maxSizePerTenant uint64
	maxAge                    time.Duration
	dropOldest                bool
	// global says that the Stream has no TENANT KEY: its events have the
	// columns of globalEventColumns, and no tenant.
	global bool
}

// loadEventColumns are the columns of the events of each Stream of the load:
// the column g of TENANT KEY, then type and payload, which the checks read
// (eventColumns).
const loadEventColumns = "(g h_tenant, type STRING, payload BYTES) TENANT KEY (g)"

// globalEventColumns are the columns of the events of a Stream of the load
// without TENANT KEY, with the column IDs of loadEventColumns.
const globalEventColumns = "(g Nullable(STRING), type STRING, payload BYTES)"

// create returns the CREATE STREAM of s.
func (s streamSpec) create() string {
	cols := loadEventColumns
	if s.global {
		cols = globalEventColumns
	}
	sql := "CREATE STREAM " + s.name + " " + cols
	if s.settings != "" {
		sql += " WITH (" + s.settings + ")"
	}
	return sql
}

// eventDecodeColumns are the columns type and payload of loadEventColumns,
// with the column IDs that CREATE STREAM gives them.
var eventDecodeColumns = []catalog.Column{
	{ID: 2, Name: "type", Type: types.Of(types.String)},
	{ID: 3, Name: "payload", Type: types.Of(types.Bytes)},
}

// eventColumns returns the type and the payload of an event of the load,
// from the bytes of its columns.
func eventColumns(data []byte) (typ, payload string, err error) {
	vals := make([]types.Value, len(eventDecodeColumns))
	if err := access.DecodeEventColumnsInto(eventDecodeColumns, nil, data, vals); err != nil {
		return "", "", err
	}
	if vals[0].IsNull() || vals[1].IsNull() {
		return "", "", errors.New("the event has no type or no payload")
	}
	return vals[0].AsString(), vals[1].AsBytes(), nil
}

// loadStreams are the Streams of the load. A name of a Stream of the load,
// and no name of a table, begins with streamPrefix.
var loadStreams = []streamSpec{
	{
		name:     "ev_reject",
		settings: "max_size = '1 MiB', on_full = 'REJECT'",
		maxSize:  1 << 20,
	},
	{
		name:             "ev_quota",
		settings:         "max_size = '4 MiB', max_size_per_tenant = '1 MiB'",
		maxSize:          4 << 20,
		maxSizePerTenant: 1 << 20,
	},
	{
		name:             "ev_drop",
		settings:         "max_age = '1 second', max_size = '1 MiB', max_size_per_tenant = '1 MiB', on_full = 'DROP_OLDEST'",
		maxSize:          1 << 20,
		maxSizePerTenant: 1 << 20,
		maxAge:           time.Second,
		dropOldest:       true,
	},
	{
		name:       "ev_keep",
		settings:   "max_size = '64 MiB', on_full = 'DROP_OLDEST'",
		maxSize:    64 << 20,
		dropOldest: true,
	},
	{
		name:             schedStream,
		settings:         "max_size = '16 MiB', max_size_per_tenant = '4 MiB'",
		maxSize:          16 << 20,
		maxSizePerTenant: 4 << 20,
	},
}

// globalKeepStream is the Stream of the load without TENANT KEY: the
// requests without a tenant ID that seed and fill the segments of the
// Global Shard emit to it, and it keeps their events.
const globalKeepStream = "ev_gkeep"

var globalKeepSpec = streamSpec{
	name:       globalKeepStream,
	settings:   "max_size = '64 MiB', on_full = 'DROP_OLDEST'",
	maxSize:    64 << 20,
	dropOldest: true,
	global:     true,
}

// crashStream is a Stream created, emitted to, and dropped in crashTxLoad.
const crashStream = "ev_crash"

var crashStreamSpec = streamSpec{
	name:     crashStream,
	settings: "max_size = '1 MiB'",
	maxSize:  1 << 20,
	global:   true,
}

// streamPrefix begins the name of each Stream of the load.
const streamPrefix = "ev_"

// isStreamName reports whether name is the name of a Stream of the load.
func isStreamName(name string) bool { return strings.HasPrefix(name, streamPrefix) }

// streamSpecOf returns the Stream of the load with the name name.
func streamSpecOf(name string) (streamSpec, bool) {
	if name == crashStream {
		return crashStreamSpec, true
	}
	all := slices.Concat(loadStreams, consumerStreams, []streamSpec{globalKeepSpec})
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
	for _, s := range loadStreams {
		out = append(out, Step{SQL: s.create()})
	}
	return append(out, Step{SQL: globalKeepSpec.create()})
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
	// structured says that the event goes as a structured EmitMutation, and
	// not as an EMIT.
	structured bool
	// vis is when the event becomes visible, and its name (schedload.go).
	vis visibility
}

// eventTag returns the tag that begins the payload of event k of the batch
// with the marker m.
func eventTag(m int64, k int) string { return fmt.Sprintf("e%d.%d;", m, k) }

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
	case k < 45:
		events := p.events(rng, tn, 1+rng.IntN(2), false)
		steps, emits := p.emitSteps(tn, events)
		return batch(p.markedIn(tn, append(p.writes(rng, tn), steps...)), emits)
	case k < 62:
		events := p.events(rng, tn, 1+rng.IntN(3), false)
		steps, emits := p.emitSteps(tn, events)
		return batch(p.markedIn(tn, steps), emits)
	case k < 75:
		return batch(p.markedIn(tn, p.truncateStream(rng, tn)), nil)
	}
	return p.streamRead(rng, tn)
}

// events returns n events of the next batch, with the tenant ID tn, to any
// Stream. With burst, they are large events, more than 1 MiB in
// all.
func (p *planner) events(rng *rand.Rand, tn string, n int, burst bool) []loadEvent {
	m := p.markers + 1
	out := make([]loadEvent, n)
	for k := range out {
		e := loadEvent{stream: loadStreams[rng.IntN(len(loadStreams))].name, typ: eventTypes[rng.IntN(len(eventTypes))]}
		if rng.IntN(3) == 0 {
			e.orderingKey = fmt.Sprintf("order:%d", rng.IntN(5))
		}
		for _, h := range headerNames {
			if rng.IntN(3) == 0 {
				if e.headers == nil {
					e.headers = map[string]string{}
				}
				e.headers[h] = fmt.Sprintf("%s-%d", h, rng.IntN(100))
			}
		}
		size := rng.IntN(smallPayload + 1)
		if burst {
			size = burstPayload + rng.IntN(burstSpread)
		}
		tag := eventTag(m, k)
		e.payload = append([]byte(tag), slices.Repeat([]byte{byte('a' + k%26)}, size)...)
		e.structured = rng.IntN(3) == 0
		out[k] = e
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

// emitStepsSoon returns what emitSteps returns, and the parameters of VISIBLE
// AT of its statements that the client sets at the send.
func (p *planner) emitStepsSoon(tn string, events []loadEvent) ([]Step, []Emit, []soonParam) {
	var steps []Step
	var emits []Emit
	var soon []soonParam
	for _, e := range events {
		if e.structured {
			em := Emit{Stream: e.stream, Type: e.typ, OrderingKey: e.orderingKey, Headers: e.headers, Payload: e.payload}
			e.vis.structured(&em)
			emits = append(emits, em)
			continue
		}
		var sql strings.Builder
		params := []Value{StringValue(e.typ), BytesValue(e.payload)}
		sql.WriteString("EMIT INTO " + e.stream + " (type, payload) VALUES ($p1, $p2)")
		if e.orderingKey != "" {
			sql.WriteString(" ORDERING KEY " + mark(len(params)))
			params = append(params, StringValue(e.orderingKey))
		}
		var headers []MapEntry
		for _, h := range headerNames {
			if v, ok := e.headers[h]; ok {
				headers = append(headers, MapEntry{Key: StringValue(h), Value: StringValue(v)})
			}
		}
		if len(headers) > 0 {
			sql.WriteString(" HEADERS " + mark(len(params)))
			params = append(params, Value{Map: &headers})
		}
		if at, ok := e.vis.clause(&sql, &params); ok {
			soon = append(soon, soonParam{place: paramPlace{step: len(steps), param: at}, after: e.vis.soon})
		}
		steps = append(steps, Step{SQL: sql.String(), Params: params})
	}
	return steps, emits, soon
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
// of the load after the load with CROSS TENANT, and the events of the
// Stream that keeps them with each tenant ID of tenants, and then the
// scheduled events of the Stream of the scheduled events, with CROSS TENANT
// and with each tenant ID.
func streamFinalReads(tenants []string) []txOp {
	var ops []txOp
	for _, s := range loadStreams {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT SELECT * FROM " + s.name}}})
	}
	ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT * FROM " + globalKeepStream}}})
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
