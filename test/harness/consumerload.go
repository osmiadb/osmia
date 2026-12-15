package harness

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// The load of the Consumers of a run on a server. The setup creates the
// Streams of consumerStreams with the other Streams, the Consumers of
// consumerSpecs on them, and the tables of the effects of the workers of the
// Consumers: cwTenantTable for the events of the tenants, and cwTable, which
// the load reads, for no event: the Streams of the load have TENANT KEY.
//
// Between their other requests, the workers of the load emit events to the
// Streams of the Consumers, from streams of random numbers of their own
// (streamConsumers): events of the tenants of the load,
// with the types of consumerTypes, with ordering keys, and some with VISIBLE
// AFTER a few milliseconds, so that a Consumer delivers scheduled events in
// the order in which they become visible. Some of these requests truncate a
// Stream of the Consumers, some emit events of queueTypes to the Queues of
// loadQueues, with their typed columns (queueOp), some with ON ROW ERROR
// SKIP and rows that break a CHECK constraint, and some put events in the
// DLQ of c_fan or of ev_q with INSERT INTO dead_letters() (dlqInsertOp),
// some with ON ROW ERROR SKIP and rows whose _deliver_count of 0 fails them.
// Each load also has (addConsumerOps):
//
//   - before the other requests of the first worker, a batch of each tenant
//     of the load that emits keyedEvents events of one ordering key, which
//     c_fan delivers one at a time, and which c_idle keeps, and a batch of
//     ev_q and of ev_gq that emits an event that the workers DEFER until
//     max_defer moves it to the DLQ, with events of its ordering key after
//     it, which wait while it is deferred (deferredKeyOp),
//   - a flood: a batch of a tenant on the shard of the first tenant of the
//     load that emits floodEvents events, right before a batch of the first
//     tenant that emits a few, so that the two tenants of one shard wait
//     for their deliveries at the same time,
//   - two events of almost 1 MiB of a tenant to the Stream of c_fan, which
//     the workers of c_fan TERM, so that its DLQ passes its
//     dead_letter_max_size,
//   - an ALTER CONSUMER in the middle of the requests of a worker, while
//     the Consumers deliver,
//   - a batch of a tenant of the load that emits termBurst events of
//     cw.term, which the workers of c_fan TERM, so that the DLQ of the tenant
//     holds enough events for the REDRIVE near the limit of the writes of a
//     transaction (consumerworker.go),
//   - seekOps SEEKs of c_fan, each with the delete of the effects of c_fan
//     of its tenant in the same transaction, as a projection is rebuilt:
//     TO EARLIEST, TO LATEST, TO TIMESTAMP a few milliseconds before NOW(),
//     or TO SEQ a small number,
//   - redriveOps REDRIVEs of c_fan, c_work, ev_q, or ev_gq, some with a
//     WHERE on the type or the reason of the events and some with a LIMIT,
//   - an INSERT INTO dead_letters() of an event into the DLQ of c_idle, a
//     REDRIVE of it, which puts it out of the Stream, and a SEEK of c_idle,
//     which keeps it (idleKeepOps),
//   - dlqDeleteOps deletes from the DLQ of c_fan of the tenant of the burst,
//     some with a LIMIT, after the burst in its worker, each followed by a
//     SEEK TO EARLIEST or TO SEQ 1 of c_fan of the tenant, which gives the
//     events that the delete took again.
//
// The SEEKs, the REDRIVEs, and the deletes from a DLQ go after the first
// third of the requests of their workers, when the DLQs hold events.
//
// The workers of the Consumers (consumerworker.go) attach to the Consumers
// with Consume while the workers of the load run, and settle what they get,
// while the controller (consumercontrol.go) pauses and resumes them.
//
// The PURGE TENANT of the load (removal) deletes the state of the Consumers
// for the tenant too. The last life reads the tables of the effects, the
// Streams of the Consumers, the DLQ of each Consumer and of each Queue with
// dead_letters(), and the scheduled events of each Queue.

// consumerStreams are the Streams of the Consumers: the Stream of c_work,
// the Stream of c_fan and c_idle, and the Stream that the workers of the
// Consumers emit to when they settle an event. Their limits are out of the
// reach of the load. The Stream of c_work has the columns of baseShape
// alone: the load of the compaction of the Stream Store fills its segments
// with events of a size (newCrashTxLoad).
var consumerStreams = []streamSpec{
	{name: "ev_cw", shape: baseShape, settings: "max_size = '16 MiB'", maxSize: 16 << 20},
	{name: "ev_cl", shape: typedShape, settings: "max_size = '16 MiB'", maxSize: 16 << 20},
	{name: "ev_out", shape: typedShape, settings: "max_size = '16 MiB'", maxSize: 16 << 20},
}

// The Queues of the load. Two workers of the Consumers share ev_q, which
// has TENANT KEY of h_tenant, one takes ev_gq, which has none, and one
// takes the events of one tenant of h_org of ev_qo, with
// SubscribeInit.tenant. The workers DEFER the events of cwDeferType until
// max_defer moves them to the DLQ. ev_qcap and ev_scap are the Queue and the
// Stream of the probes of the limits (consumerprobe), which only the worker
// of the probes writes.
const (
	queueName    = "ev_q"
	gqueueName   = "ev_gq"
	orgQueueName = "ev_qo"
	capQueue     = "ev_qcap"
	capStream    = "ev_scap"
)

// queueSettings are the settings of the deliveries of the Queues of the
// workers, after their limit of the events in process.
const queueSettings = "ack_wait = '1 second', max_deliver = 3, max_defer = 2, retry_delay_min = '5 milliseconds', retry_delay_max = '20 milliseconds', dead_letter_max_size = '1 MiB'"

// queueDef returns the definition of a Queue of the load with
// queueSettings, the limit of the events in process of a Queue with TENANT
// KEY perTenant or of one without global, and the max_size size.
func queueDef(perTenant, global, size uint64) catalog.Queue {
	return catalog.Queue{
		HasMaxSize: size > 0, MaxSizeBytes: size, MaxInflightPerTenant: perTenant, MaxInflight: global,
		AckWaitMicros: time.Second.Microseconds(), MaxDeliver: 3, MaxDefer: 2,
		RetryDelayMinMicros: (5 * time.Millisecond).Microseconds(), RetryDelayMaxMicros: (20 * time.Millisecond).Microseconds(),
		HasDeadLetterMaxSize: true, DeadLetterMaxSize: 1 << 20,
	}
}

// loadQueues are the Queues of the load, and the Stream of the probes.
var loadQueues = []streamSpec{
	{name: queueName, shape: typedShape, queue: true, settings: "max_size = '16 MiB', max_inflight_per_tenant = 3, " + queueSettings, maxSize: 16 << 20, qdef: queueDef(3, 0, 16<<20)},
	{name: gqueueName, shape: globalShape, queue: true, settings: "max_size = '16 MiB', max_inflight = 4, " + queueSettings, maxSize: 16 << 20, qdef: queueDef(0, 4, 16<<20)},
	{name: orgQueueName, shape: orgShape, queue: true, settings: "max_inflight_per_tenant = 2, " + queueSettings, qdef: queueDef(2, 0, 0)},
	{
		name: capQueue, shape: typedShape, queue: true, settings: "max_size = '1536 KiB', max_size_per_tenant = '1 MiB', max_inflight_per_tenant = 2, " + strings.Replace(queueSettings, "ack_wait = '1 second'", "ack_wait = '30 seconds'", 1),
		maxSize: 1536 << 10, maxSizePerTenant: 1 << 20,
		qdef: func() catalog.Queue {
			q := queueDef(2, 0, 1536<<10)
			q.HasMaxSizePerTenant, q.MaxSizePerTenantBytes, q.AckWaitMicros = true, 1<<20, (30 * time.Second).Microseconds()
			return q
		}(),
	},
	{name: capStream, shape: typedShape, settings: "max_size = '1536 KiB', max_size_per_tenant = '1 MiB'", maxSize: 1536 << 10, maxSizePerTenant: 1 << 20},
}

// isQueueName reports whether name is the name of a Queue of the load.
func isQueueName(name string) bool {
	return slices.ContainsFunc(loadQueues, func(s streamSpec) bool { return s.name == name && s.queue })
}

// The Streams of the Consumers by their roles.
const (
	cwWorkStream  = "ev_cw"
	cwFanStream   = "ev_cl"
	cwOutStream   = "ev_out"
	cwWorkName    = "c_work"
	cwFanName     = "c_fan"
	cwIdleName    = "c_idle"
	cwTable       = "cw_done"
	cwTenantTable = "cw_tdone"
	// cwPadTable is the table of the writes of the REDRIVE near the limit of
	// the writes of a transaction, which no batch commits.
	cwPadTable = "cw_pad"
)

// consumerSpec is a Consumer of the load: its name, its Stream, the START AT
// and the settings of its CREATE CONSUMER, and the definition that they
// give, with no object IDs.
type consumerSpec struct {
	name, stream, start, settings string
	def                           catalog.Consumer
}

// create returns the CREATE CONSUMER of c.
func (c consumerSpec) create() string {
	sql := "CREATE CONSUMER " + c.name + " ON " + c.stream + c.start
	if c.settings != "" {
		sql += " WITH (" + c.settings + ")"
	}
	return sql
}

// consumerSpecs are the Consumers of the load. c_work takes every event of
// its Stream, two at a time for each tenant, and its DLQ keeps an event for
// a second. A server makes it deliver after its first pass over the times
// of its Consumers, up to a second after its start. c_fan takes the events
// of its Stream that become visible after its creation, at once. c_idle
// takes them too, and no worker attaches to it, so its events wait for
// their deliveries for the whole run.
var consumerSpecs = []consumerSpec{
	{
		name: cwWorkName, stream: cwWorkStream, start: " START AT EARLIEST",
		settings: "max_inflight_per_tenant = 2, ack_wait = '1 second', max_deliver = 3, retry_delay_min = '5 milliseconds', retry_delay_max = '20 milliseconds', dead_letter_max_age = '1 second', dead_letter_max_size = '1 MiB'",
		def: catalog.Consumer{
			StartAt: catalog.StartEarliest, MaxInflightPerTenant: 2, AckWaitMicros: time.Second.Microseconds(), MaxDeliver: 3, MaxDefer: catalog.ConsumerMaxDeferDefault,
			RetryDelayMinMicros: (5 * time.Millisecond).Microseconds(), RetryDelayMaxMicros: (20 * time.Millisecond).Microseconds(),
			HasDeadLetterMaxAge: true, DeadLetterMaxAge: time.Second.Microseconds(), HasDeadLetterMaxSize: true, DeadLetterMaxSize: 1 << 20,
		},
	},
	{
		name: cwFanName, stream: cwFanStream,
		settings: "max_inflight_per_tenant = 6, ack_wait = '1 second', max_deliver = 2, retry_delay_min = '5 milliseconds', retry_delay_max = '20 milliseconds', dead_letter_max_size = '1 MiB'",
		def: catalog.Consumer{
			StartAt: catalog.StartLatest, MaxInflightPerTenant: 6, AckWaitMicros: time.Second.Microseconds(), MaxDeliver: 2, MaxDefer: catalog.ConsumerMaxDeferDefault,
			RetryDelayMinMicros: (5 * time.Millisecond).Microseconds(), RetryDelayMaxMicros: (20 * time.Millisecond).Microseconds(),
			HasDeadLetterMaxSize: true, DeadLetterMaxSize: 1 << 20,
		},
	},
	{
		name: cwIdleName, stream: cwFanStream,
		def: catalog.Consumer{
			StartAt: catalog.StartLatest, MaxInflightPerTenant: 16, AckWaitMicros: (30 * time.Second).Microseconds(), MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault,
			RetryDelayMinMicros: time.Second.Microseconds(), RetryDelayMaxMicros: (5 * time.Minute).Microseconds(),
		},
	},
}

// consumerSpecOf returns the Consumer of the load with the name name.
func consumerSpecOf(name string) (consumerSpec, bool) {
	i := slices.IndexFunc(consumerSpecs, func(s consumerSpec) bool { return s.name == name })
	if i < 0 {
		return consumerSpec{}, false
	}
	return consumerSpecs[i], true
}

// consumerAlter is an ALTER CONSUMER of the load: its statement, and the
// change that it makes to the definition of the Consumer.
type consumerAlter struct {
	consumer, sql string
	apply         func(*catalog.Consumer)
}

// consumerAlters are the ALTER CONSUMER statements of the load. A load has
// one of them.
var consumerAlters = []consumerAlter{
	{consumer: cwFanName, sql: "ALTER CONSUMER " + cwFanName + " SET (max_inflight_per_tenant = 7, ack_wait = '2 seconds')", apply: func(c *catalog.Consumer) {
		c.MaxInflightPerTenant, c.AckWaitMicros = 7, (2 * time.Second).Microseconds()
	}},
	{consumer: cwWorkName, sql: "ALTER CONSUMER " + cwWorkName + " SET (max_deliver = 4, max_inflight_per_tenant = 3)", apply: func(c *catalog.Consumer) {
		c.MaxDeliver, c.MaxInflightPerTenant = 4, 3
	}},
}

// consumerAlterOf returns the ALTER CONSUMER of the load whose statement
// begins with prefix.
func consumerAlterOf(prefix string) (consumerAlter, bool) {
	i := slices.IndexFunc(consumerAlters, func(a consumerAlter) bool { return strings.HasPrefix(a.sql, prefix+" ") })
	if i < 0 {
		return consumerAlter{}, false
	}
	return consumerAlters[i], true
}

// consumerCreateSteps returns the statements of the setup that create the
// Streams and the Consumers of the load, and the tables of the effects.
func consumerCreateSteps() []Step {
	var out []Step
	for _, s := range consumerStreams {
		out = append(out, Step{SQL: s.create()})
	}
	for _, c := range consumerSpecs {
		out = append(out, Step{SQL: c.create()})
	}
	for _, q := range loadQueues {
		out = append(out, Step{SQL: q.create()})
	}
	return append(out,
		Step{SQL: "CREATE TABLE " + cwTable + " (k STRING, PRIMARY KEY (k))"},
		Step{SQL: createTenantType},
		Step{SQL: "CREATE TABLE " + cwTenantTable + " (g h_tenant, k STRING, PRIMARY KEY (k)) TENANT KEY (g)"},
		Step{SQL: "CREATE TABLE " + cwPadTable + " (g h_tenant, id INT64, v BYTES, PRIMARY KEY (id)) TENANT KEY (g)"},
	)
}

// The types of the events of the Consumers. A worker of the Consumers
// settles an event by its type: it TERMs cwTermType and cwBigType, NAKs
// cwNakType until the event moves to the DLQ, and processes the others.
const (
	cwJobType  = "cw.job"
	cwPaidType = "cw.paid.card"
	cwNakType  = "cw.nak"
	cwTermType = "cw.term"
	cwBigType  = "cw.big"
)

// consumerTypes are the types of the events that the requests of the
// workers of the load emit to the Streams of the Consumers.
var consumerTypes = []string{cwJobType, cwJobType, cwPaidType, cwNakType, cwTermType}

// The shape of the requests on the Streams of the Consumers. A worker sends
// one before each of its requests in about one in consumerOpOneIn, and one
// such request in consumerTruncateOneIn truncates a Stream. floodEvents is
// the number of the events of the flood, keyedEvents the number of the
// events of one ordering key of each tenant, and bigEvents the number of the
// events of almost 1 MiB, of bigPayload bytes each, which pass the
// dead_letter_max_size of c_fan together. termBurst is the number of the
// events of cw.term of the burst, and seekOps, redriveOps, and dlqDeleteOps
// the numbers of the SEEKs to a random place, the REDRIVEs, and the deletes
// from a DLQ of a load.
const (
	consumerOpOneIn       = 32
	consumerTruncateOneIn = 25
	floodEvents           = 16
	keyedEvents           = 3
	bigEvents             = 2
	bigPayload            = 530 << 10
	termBurst             = 8
	seekOps               = 2
	redriveOps            = 2
	dlqDeleteOps          = 1
)

// consumerOp returns a request on the Streams of the Consumers, with the
// random numbers of rng: a batch that emits events, or that truncates a
// Stream of the Consumers.
func (p *planner) consumerOp(rng *rand.Rand) txOp {
	switch rng.IntN(8) {
	case 0, 1, 2:
		return p.queueOp(rng)
	case 3:
		return p.dlqInsertOp(rng)
	}
	tn := p.tenants[rng.IntN(len(p.tenants))]
	if rng.IntN(consumerTruncateOneIn) == 0 {
		s := cwWorkStream
		if rng.IntN(2) == 0 {
			s = cwFanStream
		}
		return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{{SQL: "TRUNCATE STREAM " + s}})}
	}
	events := make([]loadEvent, 1+rng.IntN(3))
	m := p.markers + 1
	for k := range events {
		e := loadEvent{stream: cwWorkStream, typ: consumerTypes[rng.IntN(len(consumerTypes))]}
		if rng.IntN(2) == 0 {
			e.stream = cwFanStream
		}
		if rng.IntN(2) == 0 {
			e.orderingKey = fmt.Sprintf("ok:%d", rng.IntN(3))
		}
		e.payload = append([]byte(eventTag(m, k)), slices.Repeat([]byte{byte('a' + k%26)}, rng.IntN(64))...)
		e.structured = rng.IntN(3) == 0
		if rng.IntN(5) == 0 {
			e.vis = visibility{kind: visAfter, after: time.Duration(5+rng.IntN(56)) * time.Millisecond}
		}
		if e.stream == cwFanStream && !e.structured {
			e.cols = typedCols(rng, typedShape)
		}
		events[k] = e
	}
	steps, emits := p.emitSteps(tn, events)
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), emits: emits}
}

// queueTypes are the types of the events that the requests of the workers
// of the load emit to the Queues. A worker DEFERs an event of cwDeferType
// at each of its deliveries, so that the DEFER at max_defer moves it to the
// DLQ.
var queueTypes = []string{cwJobType, cwJobType, cwPaidType, cwNakType, cwTermType, cwDeferType, cwDeferType}

// cwDeferType is the type of the events that the workers DEFER.
const cwDeferType = "cw.defer"

// queueOp returns a batch that emits events to a Queue of the load, with
// the random numbers of rng: to ev_q with a tenant of the load, to ev_gq
// with none, or to ev_qo with a tenant of h_org, mostly the tenant of the
// worker of ev_qo, with the typed columns of the Queue, ordering keys, and
// some with VISIBLE AFTER a few milliseconds. Some batches emit with ON ROW
// ERROR SKIP, and a value of n of -1 breaks the CHECK constraint of the
// Queue at times.
func (p *planner) queueOp(rng *rand.Rand) txOp {
	spec := loadQueues[rng.IntN(3)]
	tn := ""
	switch spec.name {
	case queueName:
		tn = p.tenants[rng.IntN(len(p.tenants))]
	case orgQueueName:
		tn = spec.shape.tenantType + tenantRefSep + p.tenants[0]
		if rng.IntN(4) == 0 {
			tn = spec.shape.tenantType + tenantRefSep + p.tenants[rng.IntN(len(p.tenants))]
		}
	}
	events := p.events(rng, tn, 1+rng.IntN(3), false)
	skip := rng.IntN(4) == 0
	for k := range events {
		e := &events[k]
		// The serial run leaves out the events of the Queues, which a
		// structured EmitMutation would send.
		e.stream, e.typ, e.structured, e.skip = spec.name, queueTypes[rng.IntN(len(queueTypes))], false, skip
		switch {
		case !e.join:
			e.cols = typedCols(rng, spec.shape)
			e.orderingKey, e.nullKey = "", false
			if rng.IntN(2) == 0 {
				e.orderingKey = fmt.Sprintf("ok:%d", rng.IntN(3))
			}
			if rng.IntN(5) == 0 {
				e.vis = visibility{kind: visAfter, after: time.Duration(5+rng.IntN(56)) * time.Millisecond}
			}
		default:
			e.orderingKey, e.cols, e.vis = events[k-1].orderingKey, typedColsFor(rng, colNames(events[k-1].cols)), events[k-1].vis
		}
		if at := slices.IndexFunc(e.cols, func(c colValue) bool { return c.name == "n" }); skip && at >= 0 && rng.IntN(3) == 0 {
			e.cols[at].v = Int64Value(-1)
		}
	}
	steps, emits := p.emitSteps(tn, events)
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), emits: emits}
}

// dlqInsertOp returns a batch that puts one or two events in the DLQ of
// c_fan or of ev_q with INSERT INTO dead_letters(), with the random numbers
// of rng: with a tenant of the load, the columns type and payload, and some
// of the writable system columns. Its events go to no other Consumer of
// their Stream (EV-3).
func (p *planner) dlqInsertOp(rng *rand.Rand) txOp {
	tn := p.tenants[rng.IntN(len(p.tenants))]
	target := cwFanName
	if rng.IntN(2) == 0 {
		target = queueName
	}
	step := p.dlqInsertStep(rng, target, 1+rng.IntN(2))
	if rng.IntN(3) == 0 {
		step = p.dlqSkipStep(rng, target)
	}
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{step})}
}

// dlqSkipStep returns an INSERT INTO dead_letters() with ON ROW ERROR SKIP
// of two or three events of the type cw.job into the DLQ of target, with
// the random numbers of rng, and the tags of the next marker: with VALUES,
// or from unnest of a parameter. The _deliver_count of an event is 0 at
// times, which fails its row with INVALID_VALUE. It returns the types of
// the events at times.
func (p *planner) dlqSkipStep(rng *rand.Rand, target string) Step {
	m := p.markers + 1
	n := 2 + rng.IntN(2)
	count := func() Value { return Uint64Value(uint64(rng.IntN(3))) }
	head := "INSERT INTO dead_letters(" + target + ") (type, payload, _deliver_count)"
	var st Step
	if rng.IntN(2) == 0 {
		elems := make([]Value, n)
		for k := range n {
			elems[k] = StructValue(StringValue(cwJobType), BytesValue([]byte(eventTag(m, k)+"dlq")), count())
		}
		st = Step{SQL: head + " SELECT u.t, u.p, u.c FROM unnest($p1) AS u(t STRING, p BYTES, c UINT64)", Params: []Value{ArrayValue(elems...)}}
	} else {
		var ts tuples
		for k := range n {
			ts.add(StringValue(cwJobType), BytesValue([]byte(eventTag(m, k)+"dlq")), count())
		}
		st = ts.step(head)
	}
	st.SQL += " ON ROW ERROR SKIP"
	if rng.IntN(2) == 0 {
		st.SQL += " RETURNING type"
	}
	return st
}

// dlqInsertStep returns an INSERT INTO dead_letters() of n events of the
// type cw.job into the DLQ of target, with the random numbers of rng, and
// the tags of the next marker.
func (p *planner) dlqInsertStep(rng *rand.Rand, target string, n int) Step {
	cols := []string{"type", "payload"}
	sys := []string{"_ordering_key", "_dead_letter_reason", "_last_error", "_deliver_count", "_headers"}
	var with []string
	for _, c := range sys {
		if rng.IntN(2) == 0 {
			with = append(with, c)
		}
	}
	cols = append(cols, with...)
	var tuples []string
	var params []Value
	m := p.markers + 1
	for k := range n {
		tuples = append(tuples, "("+paramMarks(len(params), len(cols))+")")
		params = append(params, StringValue(cwJobType), BytesValue([]byte(eventTag(m, k)+"dlq")))
		for _, c := range with {
			switch c {
			case "_ordering_key":
				params = append(params, StringValue(fmt.Sprintf("ok:%d", rng.IntN(3))))
			case "_dead_letter_reason":
				params = append(params, StringValue([]string{"TERM", "MAX_DELIVER"}[rng.IntN(2)]))
			case "_last_error":
				params = append(params, StringValue("imported"))
			case "_deliver_count":
				params = append(params, Uint64Value(uint64(1+rng.IntN(5))))
			case "_headers":
				params = append(params, MapValue(MapEntry{Key: StringValue("source"), Value: StringValue("import")}))
			}
		}
	}
	return Step{SQL: "INSERT INTO dead_letters(" + target + ") (" + strings.Join(cols, ", ") + ") VALUES " + strings.Join(tuples, ", "), Params: params}
}

// idleKeepOps returns the batches of the tenant tn that put an event in the
// DLQ of c_idle with INSERT INTO dead_letters(), move it back with a
// REDRIVE, which puts it out of the Stream, as no worker takes the events
// of c_idle, and SEEK c_idle for the tenant, which keeps the event.
func (p *planner) idleKeepOps(rng *rand.Rand, tn string) []txOp {
	ins := txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{p.dlqInsertStep(rng, cwIdleName, 1)})}
	redrive := txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{{SQL: "REDRIVE FROM dead_letters(" + cwIdleName + ") WHERE type = '" + cwJobType + "'"}})}
	seek := txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{{SQL: "SEEK CONSUMER " + cwIdleName + " TO LATEST"}})}
	return []txOp{ins, redrive, seek}
}

// floodTenant returns the tenant of the flood: a tenant that is not a
// tenant of tenants, on the shard of the first of them.
func floodTenant(tenants []string) string {
	sm := shardmap.Default()
	shard := sm.ShardForTenant(tenantType, tenants[0])
	for i := 0; ; i++ {
		tn := fmt.Sprintf("flood-%d", i)
		if sm.ShardForTenant(tenantType, tn) == shard && !slices.Contains(tenants, tn) {
			return tn
		}
	}
}

// consumerTenants returns the tenants of the events of the Consumers: the
// tenants of the load, and the tenant of the flood.
func consumerTenants(tenants []string) []string {
	return append(slices.Clone(tenants), floodTenant(tenants))
}

// eventsOf returns the batch of the tenant tn that emits n events of the
// type typ, each with the payload of size bytes after its tag and the
// ordering key key, or none for "", to the Stream stream.
func (p *planner) eventsOf(tn, stream, typ string, n, size int, key string) txOp {
	m := p.markers + 1
	events := make([]loadEvent, n)
	for k := range events {
		events[k] = loadEvent{stream: stream, typ: typ, orderingKey: key, payload: append([]byte(eventTag(m, k)), slices.Repeat([]byte{'f'}, size)...)}
	}
	steps, emits := p.emitSteps(tn, events)
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), emits: emits}
}

// deferredKeyOp returns the batch of the tenant tn that emits an event of
// cwDeferType to the Queue queue, and then keyedEvents events of cw.job, all
// of the ordering key dk: the workers DEFER the first event until max_defer
// moves it to the DLQ, and the others of its ordering key wait while it is
// deferred.
func (p *planner) deferredKeyOp(tn, queue string) txOp {
	m := p.markers + 1
	events := make([]loadEvent, 1+keyedEvents)
	for k := range events {
		events[k] = loadEvent{stream: queue, typ: cwJobType, orderingKey: "dk", payload: []byte(eventTag(m, k))}
	}
	events[0].typ = cwDeferType
	steps, emits := p.emitSteps(tn, events)
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), emits: emits}
}

// addConsumerOps adds to l the requests on the Consumers that each load has,
// with the random numbers of rng: the events of one ordering key of each
// tenant first, the flood, the events of almost 1 MiB, and an ALTER CONSUMER.
func (p *planner) addConsumerOps(rng *rand.Rand, l *txLoad) {
	var keyed []txOp
	for _, tn := range p.tenants {
		keyed = append(keyed, p.eventsOf(tn, cwFanStream, cwPaidType, keyedEvents, 8, "ok:0"))
	}
	keyed = append(keyed, p.deferredKeyOp(p.tenants[0], queueName), p.deferredKeyOp("", gqueueName))
	l.workers[0].ops = slices.Insert(l.workers[0].ops, 0, keyed...)

	w := &l.workers[rng.IntN(len(l.workers))]
	at := rng.IntN(len(w.ops)/2 + 1)
	flood := []txOp{
		p.eventsOf(floodTenant(p.tenants), cwFanStream, cwJobType, floodEvents, 8, ""),
		p.eventsOf(p.tenants[0], cwFanStream, cwJobType, 4, 8, ""),
	}
	w.ops = slices.Insert(w.ops, at, flood...)

	w = &l.workers[rng.IntN(len(l.workers))]
	w.ops = slices.Insert(w.ops, rng.IntN(len(w.ops)+1), p.eventsOf(p.tenants[rng.IntN(len(p.tenants))], cwFanStream, cwBigType, bigEvents, bigPayload, ""))

	alter := consumerAlters[rng.IntN(len(consumerAlters))]
	w = &l.workers[rng.IntN(len(l.workers))]
	w.ops = slices.Insert(w.ops, len(w.ops)/2, p.ddlOp([]Step{{SQL: alter.sql}}))

	burst := &l.workers[rng.IntN(len(l.workers))]
	burstAt := rng.IntN(len(burst.ops)/2 + 1)
	burstTenant := p.tenants[rng.IntN(len(p.tenants))]
	burst.ops = slices.Insert(burst.ops, burstAt, p.eventsOf(burstTenant, cwFanStream, cwTermType, termBurst, 8, ""))
	var dlqOps []txOp
	for range seekOps {
		dlqOps = append(dlqOps, p.seekOp(rng))
	}
	for range redriveOps {
		dlqOps = append(dlqOps, p.redriveOp(rng))
	}
	w = &l.workers[rng.IntN(len(l.workers))]
	w.ops = slices.Insert(w.ops, rng.IntN(len(w.ops)+1), p.idleKeepOps(rng, p.tenants[rng.IntN(len(p.tenants))])...)
	for _, op := range dlqOps {
		w = &l.workers[rng.IntN(len(l.workers))]
		w.ops = slices.Insert(w.ops, len(w.ops)/3+rng.IntN(len(w.ops)-len(w.ops)/3+1), op)
	}
	for range dlqDeleteOps {
		rest := len(burst.ops) - burstAt - 1
		at := burstAt + 1 + rest/2 + rng.IntN(rest-rest/2+1)
		burst.ops = slices.Insert(burst.ops, at, p.dlqDeleteOp(rng, burstTenant))
		target := "EARLIEST"
		if rng.IntN(2) == 0 {
			target = "SEQ 1"
		}
		burst.ops = slices.Insert(burst.ops, at+1+rng.IntN(len(burst.ops)-at), p.seekOpTo(burstTenant, target))
	}
}

// dlqTenant returns the tenant of a SEEK, a REDRIVE, or a delete from a DLQ
// of the load, with the random numbers of rng: a tenant of the load.
func (p *planner) dlqTenant(rng *rand.Rand) string {
	return p.tenants[rng.IntN(len(p.tenants))]
}

// seekOp returns a batch that deletes the effects of c_fan of its tenant,
// and SEEKs c_fan for the tenant, with the random numbers of rng.
func (p *planner) seekOp(rng *rand.Rand) txOp {
	var target string
	switch k := rng.IntN(8); {
	case k < 3:
		target = "EARLIEST"
	case k < 4:
		target = "LATEST"
	case k < 6:
		target = fmt.Sprintf("TIMESTAMP NOW() - INTERVAL '%d milliseconds'", 5+rng.IntN(60))
	default:
		target = fmt.Sprintf("SEQ %d", 1+rng.IntN(3))
	}
	return p.seekOpTo(p.dlqTenant(rng), target)
}

// seekOpTo returns a batch of the tenant tn that deletes the effects of
// c_fan of the tenant, and SEEKs c_fan TO target.
func (p *planner) seekOpTo(tn, target string) txOp {
	table := cwTable
	if tn != "" {
		table = cwTenantTable
	}
	from, to := effectKeySpan(cwFanName)
	reset := Step{SQL: "DELETE FROM " + table + " WHERE k >= $p1 AND k < $p2", Params: []Value{StringValue(from), StringValue(to)}}
	seek := Step{SQL: "SEEK CONSUMER " + cwFanName + " TO " + target}
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{reset, seek})}
}

// redriveOp returns a batch that REDRIVEs c_fan, or c_work in about one in
// four, with the random numbers of rng: with a WHERE on the type or the
// reason of the events in some, and with a LIMIT in some.
func (p *planner) redriveOp(rng *rand.Rand) txOp {
	tn := p.dlqTenant(rng)
	consumer := cwFanName
	switch rng.IntN(6) {
	case 0:
		consumer = cwWorkName
	case 1, 2:
		consumer = queueName
	case 3:
		consumer, tn = gqueueName, ""
	}
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{{SQL: "REDRIVE FROM dead_letters(" + consumer + ")" + dlqSelection(rng)}})}
}

// dlqDeleteOp returns a batch of the tenant tn that deletes events from the
// DLQ of c_fan, with no WHERE, so that it takes events of a DLQ that holds
// some, and a LIMIT of 1 to 3 in about one in two, with the random numbers of
// rng.
func (p *planner) dlqDeleteOp(rng *rand.Rand, tn string) txOp {
	sql := "DELETE FROM dead_letters(" + cwFanName + ")"
	if rng.IntN(2) == 0 {
		sql += fmt.Sprintf(" LIMIT %d", 1+rng.IntN(3))
	}
	return txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{{SQL: sql}})}
}

// dlqSelection returns the WHERE and the LIMIT of a REDRIVE of the load,
// with the random numbers of rng: a condition on the type or the reason of
// the events in about one in two, and a LIMIT of 1 to 3 in about one in two.
// dlqSelectionOf reads them.
func dlqSelection(rng *rand.Rand) string {
	var out string
	switch rng.IntN(4) {
	case 0:
		out = " WHERE type = '" + []string{cwTermType, cwNakType, cwJobType}[rng.IntN(3)] + "'"
	case 1:
		out = " WHERE _dead_letter_reason = '" + []string{"TERM", "MAX_DELIVER", "MAX_DEFER"}[rng.IntN(3)] + "'"
	}
	if rng.IntN(2) == 0 {
		out += fmt.Sprintf(" LIMIT %d", 1+rng.IntN(3))
	}
	return out
}

// consumerFinalReads returns the Queries that read the tables of the
// effects, without a tenant ID and with each tenant ID of tenants, the
// Streams of the Consumers and the DLQ of each Consumer with CROSS TENANT,
// and the state of each Consumer and each Queue (pauseStatsReads).
func consumerFinalReads(tenants []string) []txOp {
	ops := []txOp{{method: MethodQuery, steps: []Step{selectAll(cwTable)}}}
	for _, tn := range tenants {
		ops = append(ops, txOp{method: MethodQuery, tenant: tn, steps: []Step{selectAll(cwTenantTable)}})
	}
	for _, s := range consumerStreams {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT SELECT * FROM " + s.name}}})
	}
	for _, c := range consumerSpecs {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT SELECT * FROM dead_letters(" + c.name + ")"}}})
	}
	for _, q := range loadQueues {
		cross := "CROSS TENANT "
		if q.global() {
			cross = ""
		}
		if q.queue {
			ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: cross + "SELECT * FROM dead_letters(" + q.name + ")"}}})
		}
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: cross + "SELECT * FROM scheduled_events(" + q.name + ")"}}})
	}
	return append(ops, pauseStatsReads()...)
}

// isConsumerStreamName reports whether name is the name of a Stream of the
// Consumers.
func isConsumerStreamName(name string) bool {
	return slices.ContainsFunc(consumerStreams, func(s streamSpec) bool { return s.name == name })
}

// effectKey returns the key of the row of the table of the effects that a
// worker of the Consumer consumer writes when it processes the delivery
// number n of the event id.
func effectKey(consumer, id string, n uint64) string {
	return fmt.Sprintf("%s/%s/%d", consumer, id, n)
}

// effectKeySpan returns the range of the keys of the rows of the effects of
// the Consumer consumer: from from up to to.
func effectKeySpan(consumer string) (from, to string) {
	return consumer + "/", consumer + "0"
}

// parseEffectKey returns the Consumer and the event ID of the key of a row
// of a table of the effects.
func parseEffectKey(key string) (consumer, id string, ok bool) {
	parts := strings.Split(key, "/")
	if len(parts) != 3 {
		return "", "", false
	}
	return parts[0], parts[1], true
}
