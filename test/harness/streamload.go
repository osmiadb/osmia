package harness

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"
)

// The load of the Streams of a run on a server. The setup creates the
// Streams of loadStreams in its batch of DDL, with the tables. Their limits
// are small, so that the load reaches them: a burst of large events passes
// the max_size or the max_size_per_tenant of its Stream, which then rejects
// the EMIT, or drops the oldest events of the shard or of the tenant. One
// Stream keeps its events for max_age only.
//
// Between their other requests, the workers send requests on the Streams,
// from streams of random numbers of their own (streamEvents):
//
//   - a batch that writes rows, as writes does, and emits events in the same
//     transaction: with EMIT, and with structured EmitMutations. It goes as a
//     batch or as a Transaction, as the other batches do, unless it has a
//     structured EmitMutation, which only a batch has,
//   - a batch that only emits events,
//   - a burst: a batch that emits large events to one Stream with a limit,
//     more bytes than the limit,
//   - a batch that truncates the events of a Stream, of its tenant, or of no
//     tenant without a tenant ID, sometimes with an EMIT before or after the
//     truncate, in the same transaction,
//   - a Query that reads the events of a Stream: of its tenant, or of every
//     tenant without a tenant ID.
//
// The PURGE TENANT of the load (removal) deletes the events of the tenant in
// each Stream too. In about one load in agedOneIn, a worker emits an event to
// the Stream with max_age, waits for longer than the max_age, and emits
// another, so that the Stream deletes the first event, at the latest when it
// takes the second.
//
// An event of a batch with a tenant ID has the tenant of the batch: its EMIT
// leaves out TENANT, or names the tenant of the batch. An event of a batch
// without one has no tenant. The payload of each event begins with a tag of
// the marker of its batch and of its place in the batch (eventTag), so that
// no two events of the load are the same, and the checks find the batch of
// an event from its payload.

// streamSpec is a Stream of the load: its name, the settings of its CREATE
// STREAM, and the limits that the settings give.
type streamSpec struct {
	name     string
	settings string
	// maxSize and maxSizePerTenant are the limits in bytes, or 0 for none,
	// and maxAge the time that the Stream keeps an event, or 0 for no limit.
	maxSize, maxSizePerTenant uint64
	maxAge                    time.Duration
	dropOldest, workQueue     bool
}

// loadStreams are the Streams of the load. A name of a Stream of the load,
// and no name of a table, begins with streamPrefix.
var loadStreams = []streamSpec{
	{
		name:     "ev_reject",
		settings: "retention = 'LIMITS', max_size = '1 MiB', on_full = 'REJECT'",
		maxSize:  1 << 20,
	},
	{
		name:             "ev_quota",
		settings:         "retention = 'WORKQUEUE', max_size = '4 MiB', max_size_per_tenant = '1 MiB'",
		maxSize:          4 << 20,
		maxSizePerTenant: 1 << 20,
		workQueue:        true,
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
		settings:   "retention = 'WORKQUEUE', max_size = '64 MiB', on_full = 'DROP_OLDEST'",
		maxSize:    64 << 20,
		dropOldest: true,
		workQueue:  true,
	},
}

// streamPrefix begins the name of each Stream of the load.
const streamPrefix = "ev_"

// isStreamName reports whether name is the name of a Stream of the load.
func isStreamName(name string) bool { return strings.HasPrefix(name, streamPrefix) }

// streamSpecOf returns the Stream of the load with the name name.
func streamSpecOf(name string) (streamSpec, bool) {
	i := slices.IndexFunc(loadStreams, func(s streamSpec) bool { return s.name == name })
	if i < 0 {
		return streamSpec{}, false
	}
	return loadStreams[i], true
}

// createStreamSteps returns the statements that create the Streams of the
// load.
func createStreamSteps() []Step {
	var out []Step
	for _, s := range loadStreams {
		out = append(out, Step{SQL: "CREATE STREAM " + s.name + " (" + s.settings + ")"})
	}
	return out
}

// streamOpOneIn says how often a worker sends a request on the Streams:
// before each of its requests, in about one in streamOpOneIn.
const streamOpOneIn = 4

// The sizes of the payloads of the events. A small event has up to
// smallPayload bytes after its tag. A burst has burstEvents events of
// burstPayload to burstPayload+burstSpread bytes each, more than burstLimit
// in all, so that it passes each limit of burstLimit of its Stream. A burst
// goes to a Stream with such a limit.
const (
	smallPayload = 200
	burstEvents  = 3
	burstPayload = 360 << 10
	burstSpread  = 40 << 10
	burstLimit   = 1 << 20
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
	// tenantClause says that the EMIT, or the EmitMutation, names the
	// tenant of its batch.
	tenantClause bool
}

// eventTag returns the tag that begins the payload of event k of the batch
// with the marker m.
func eventTag(m int64, k int) string { return fmt.Sprintf("e%d.%d;", m, k) }

// streamOp returns a request on the Streams, with the random numbers of rng.
func (p *planner) streamOp(rng *rand.Rand) txOp {
	tn := ""
	if rng.IntN(2) == 0 {
		tn = p.tenants[rng.IntN(len(p.tenants))]
	}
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
	case k < 65:
		events := p.events(rng, tn, burstEvents, true)
		steps, emits := p.emitSteps(tn, events)
		return batch(p.markedIn(tn, steps), emits)
	case k < 75:
		return batch(p.markedIn(tn, p.truncateStream(rng, tn)), nil)
	}
	return p.streamRead(rng, tn)
}

// events returns n events of the next batch, with the tenant ID tn or with
// none. With burst, they are large events to one Stream with a limit of 1
// MiB. Otherwise they are small events to any Stream.
func (p *planner) events(rng *rand.Rand, tn string, n int, burst bool) []loadEvent {
	m := p.markers + 1
	var stream string
	if burst {
		limited := slices.DeleteFunc(slices.Clone(loadStreams), func(s streamSpec) bool {
			return s.maxSize > burstLimit && s.maxSizePerTenant != burstLimit
		})
		stream = limited[rng.IntN(len(limited))].name
	}
	out := make([]loadEvent, n)
	for k := range out {
		e := loadEvent{stream: stream, typ: eventTypes[rng.IntN(len(eventTypes))]}
		if !burst {
			e.stream = loadStreams[rng.IntN(len(loadStreams))].name
		}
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
		e.tenantClause = tn != "" && rng.IntN(3) == 0
		out[k] = e
	}
	return out
}

// emitSteps returns the EMIT statements of the events of a batch with the
// tenant ID tn, or with none, that do not go structured, in their order,
// and the structured EmitMutations of the others.
func (p *planner) emitSteps(tn string, events []loadEvent) ([]Step, []Emit) {
	var steps []Step
	var emits []Emit
	for _, e := range events {
		if e.structured {
			em := Emit{Stream: e.stream, Type: e.typ, OrderingKey: e.orderingKey, Headers: e.headers, Payload: e.payload}
			if e.tenantClause {
				em.Tenant = tn
			}
			emits = append(emits, em)
			continue
		}
		var sql strings.Builder
		params := []Value{StringValue(e.typ)}
		sql.WriteString("EMIT INTO " + e.stream + " TYPE ?")
		if e.tenantClause {
			sql.WriteString(" TENANT ?")
			params = append(params, StringValue(tn))
		}
		if e.orderingKey != "" {
			sql.WriteString(" ORDERING KEY ?")
			params = append(params, StringValue(e.orderingKey))
		}
		var names []string
		for _, h := range headerNames {
			if v, ok := e.headers[h]; ok {
				names = append(names, "'"+h+"' = ?")
				params = append(params, StringValue(v))
			}
		}
		if len(names) > 0 {
			sql.WriteString(" HEADERS (" + strings.Join(names, ", ") + ")")
		}
		sql.WriteString(" PAYLOAD ?")
		params = append(params, BytesValue(e.payload))
		steps = append(steps, Step{SQL: sql.String(), Params: params})
	}
	return steps, emits
}

// truncateStream returns the statements of a batch with the tenant ID tn, or
// with none, that truncate a Stream: of the tenant, or of no tenant, with
// FOR TENANT or FOR NO TENANT, or without the clause, and sometimes with an
// EMIT to the Stream before or after the truncate.
func (p *planner) truncateStream(rng *rand.Rand, tn string) []Step {
	s := loadStreams[rng.IntN(len(loadStreams))].name
	sql := "TRUNCATE STREAM " + s
	var params []Value
	switch {
	case rng.IntN(2) == 0:
	case tn != "":
		sql += " FOR TENANT ?"
		params = []Value{StringValue(tn)}
	default:
		sql += " FOR NO TENANT"
	}
	steps := []Step{{SQL: sql, Params: params}}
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

// agedEvents returns two batches without a tenant ID that emit an event to
// the Stream of the load with max_age, the second after a wait for longer
// than the max_age.
func (p *planner) agedEvents() []txOp {
	i := slices.IndexFunc(loadStreams, func(s streamSpec) bool { return s.maxAge > 0 })
	spec := loadStreams[i]
	ops := make([]txOp, 2)
	for k := range ops {
		events := []loadEvent{{stream: spec.name, typ: eventTypes[0], payload: []byte(eventTag(p.markers+1, 0))}}
		steps, _ := p.emitSteps("", events)
		ops[k] = txOp{method: MethodExecuteTx, steps: p.marked(steps)}
	}
	ops[1].wait = spec.maxAge + 200*time.Millisecond
	return ops
}

// streamRead returns a Query with the tenant ID tn, or with none, that reads
// the events of a Stream: all of them, in the order of seq or in no order,
// or those from a seq.
func (p *planner) streamRead(rng *rand.Rand, tn string) txOp {
	s := loadStreams[rng.IntN(len(loadStreams))].name
	step := Step{SQL: "SELECT * FROM " + s}
	switch rng.IntN(3) {
	case 0:
		step.SQL += " ORDER BY seq"
	case 1:
		step.SQL += " WHERE seq >= ? ORDER BY seq"
		step.Params = []Value{Uint64Value(uint64(1 + rng.IntN(20)))}
	}
	return txOp{method: MethodQuery, tenant: tn, steps: []Step{step}}
}

// streamFinalReads returns the Queries that read every event of each Stream
// of the load after the load: without a tenant ID, and with each tenant ID
// of tenants.
func streamFinalReads(tenants []string) []txOp {
	var ops []txOp
	for _, s := range loadStreams {
		read := Step{SQL: "SELECT * FROM " + s.name}
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{read}})
		for _, tn := range tenants {
			ops = append(ops, txOp{method: MethodQuery, tenant: tn, steps: []Step{read}})
		}
	}
	return ops
}
