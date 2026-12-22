package workload

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
)

// The load of the Consumers of a run on a server. The setup creates the
// Streams of consumerStreams with the other Streams, the Consumers of
// consumerSpecs on them, and the tables of the effects of the workers of the
// Consumers: cwTenantTable for the events of the tenants, and cwTable, which
// the load reads, for no event: the Streams of the load have TENANT KEY.
//
// Between their other requests, the workers of the load emit events to the
// Streams of the Consumers, from streams of random numbers of their own
// (StreamConsumers): events of the tenants of the load,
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
//     dead_letter_max_size_per_tenant,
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

// The Streams of the Consumers by their roles.
const (
	CwOutStream = "ev_out"
	// cwPadTable is the table of the writes of the REDRIVE near the limit of
	// the writes of a transaction, which no batch commits.
	CwPadTable = "cw_pad"
)

// consumerCreateSteps returns the statements of the setup that create the
// Streams and the Consumers of the load, and the tables of the effects.
func consumerCreateSteps() []history.Step {
	var out []history.Step
	for _, s := range ConsumerStreams {
		out = append(out, history.Step{SQL: s.Create()})
	}
	for _, c := range ConsumerSpecs {
		out = append(out, history.Step{SQL: c.Create()})
	}
	for _, q := range LoadQueues {
		out = append(out, history.Step{SQL: q.Create()})
	}
	return append(out,
		history.Step{SQL: "CREATE TABLE " + CwTable + " (k STRING, PRIMARY KEY (k))"},
		history.Step{SQL: CreateTenantType},
		history.Step{SQL: "CREATE TABLE " + CwTenantTable + " (g h_tenant, k STRING, PRIMARY KEY (k)) TENANT KEY (g)"},
		history.Step{SQL: "CREATE TABLE " + CwPadTable + " (g h_tenant, id INT64, v BYTES, PRIMARY KEY (id)) TENANT KEY (g)"},
	)
}

// The types of the events of the Consumers. A worker of the Consumers
// settles an event by its type: it TERMs cwTermType and cwBigType, NAKs
// cwNakType until the event moves to the DLQ, and processes the others.
const (
	cwPaidType = "cw.paid.card"
	CwNakType  = "cw.nak"
	CwTermType = "cw.term"
	CwBigType  = "cw.big"
)

// consumerTypes are the types of the events that the requests of the
// workers of the load emit to the Streams of the Consumers.
var consumerTypes = []string{CwJobType, CwJobType, cwPaidType, CwNakType, CwTermType}

// The shape of the requests on the Streams of the Consumers. A worker sends
// one before each of its requests in about one in consumerOpOneIn, and one
// such request in consumerTruncateOneIn truncates a Stream. floodEvents is
// the number of the events of the flood, keyedEvents the number of the
// events of one ordering key of each tenant, and bigEvents the number of the
// events of almost 1 MiB, of bigPayload bytes each, which pass the
// dead_letter_max_size_per_tenant of c_fan together. termBurst is the
// number of the events of cw.term of the burst, and seekOps, redriveOps,
// and dlqDeleteOps the numbers of the SEEKs to a random place, the
// REDRIVEs, and the deletes from a DLQ of a load.
const (
	consumerOpOneIn       = 32
	consumerTruncateOneIn = 25
	keyedEvents           = 3
	BigEvents             = 2
	BigPayload            = 530 << 10
	termBurst             = 8
	seekOps               = 2
	redriveOps            = 2
	dlqDeleteOps          = 1
)

// consumerOp returns a request on the Streams of the Consumers, with the
// random numbers of rng: a batch that emits events, or that truncates a
// Stream of the Consumers.
func (p *Planner) ConsumerOp(rng *rand.Rand) TxOp {
	switch rng.IntN(8) {
	case 0, 1, 2:
		return p.queueOp(rng)
	case 3:
		return p.DLQInsertOp(rng)
	}
	tn := p.Tenants[rng.IntN(len(p.Tenants))]
	if rng.IntN(consumerTruncateOneIn) == 0 {
		s := CwWorkStream
		if rng.IntN(2) == 0 {
			s = CwFanStream
		}
		return ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{SQL: "TRUNCATE STREAM " + s}})...)
	}
	events := make([]LoadEvent, 1+rng.IntN(3))
	m := p.Markers + 1
	for k := range events {
		e := LoadEvent{Stream: CwWorkStream, Typ: consumerTypes[rng.IntN(len(consumerTypes))]}
		if rng.IntN(2) == 0 {
			e.Stream = CwFanStream
		}
		if rng.IntN(2) == 0 {
			e.OrderingKey = fmt.Sprintf("ok:%d", rng.IntN(3))
		}
		e.Payload = append([]byte(EventTag(m, k)), slices.Repeat([]byte{byte('a' + k%26)}, rng.IntN(64))...)
		e.Structured = rng.IntN(3) == 0
		if rng.IntN(5) == 0 {
			e.Vis = Visibility{Kind: VisAfter, After: time.Duration(5+rng.IntN(56)) * time.Millisecond}
		}
		if e.Stream == CwFanStream && !e.Structured {
			e.Cols = typedCols(rng, TypedShape)
		}
		events[k] = e
	}
	steps, emits := p.EmitSteps(tn, events)
	return TxOp{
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
}

// queueTypes are the types of the events that the requests of the workers
// of the load emit to the Queues. A worker DEFERs an event of cwDeferType
// at each of its deliveries, so that the DEFER at max_defer moves it to the
// DLQ.
var QueueTypes = []string{CwJobType, CwJobType, cwPaidType, CwNakType, CwTermType, CwDeferType, CwDeferType}

// cwDeferType is the type of the events that the workers DEFER.
const CwDeferType = "cw.defer"

// queueOp returns a batch that emits events to a Queue of the load, with
// the random numbers of rng: to ev_q with a tenant of the load, to ev_gq
// with none, or to ev_qo with a tenant of h_org, mostly the tenant of the
// worker of ev_qo, with the typed columns of the Queue, ordering keys, and
// some with VISIBLE AFTER a few milliseconds. Some batches emit with ON ROW
// ERROR SKIP, and a value of n of -1 breaks the CHECK constraint of the
// Queue at times.
func (p *Planner) queueOp(rng *rand.Rand) TxOp {
	spec := LoadQueues[rng.IntN(3)]
	tn := ""
	switch spec.Name {
	case QueueName:
		tn = p.Tenants[rng.IntN(len(p.Tenants))]
	case OrgQueueName:
		tn = spec.Shape.TenantType + sqlmodel.TenantRefSep + p.Tenants[0]
		if rng.IntN(4) == 0 {
			tn = spec.Shape.TenantType + sqlmodel.TenantRefSep + p.Tenants[rng.IntN(len(p.Tenants))]
		}
	}
	events := p.Events(rng, tn, 1+rng.IntN(3), false)
	skip := rng.IntN(4) == 0
	for k := range events {
		e := &events[k]
		// The serial run leaves out the events of the Queues, which a
		// structured EmitMutation would send.
		e.Stream, e.Typ, e.Structured, e.Skip = spec.Name, QueueTypes[rng.IntN(len(QueueTypes))], false, skip
		switch {
		case !e.Join:
			e.Cols = typedCols(rng, spec.Shape)
			e.OrderingKey, e.NullKey = "", false
			if rng.IntN(2) == 0 {
				e.OrderingKey = fmt.Sprintf("ok:%d", rng.IntN(3))
			}
			if rng.IntN(5) == 0 {
				e.Vis = Visibility{Kind: VisAfter, After: time.Duration(5+rng.IntN(56)) * time.Millisecond}
			}
		default:
			e.OrderingKey, e.Cols, e.Vis = events[k-1].OrderingKey, typedColsFor(rng, colNames(events[k-1].Cols)), events[k-1].Vis
		}
		if at := slices.IndexFunc(e.Cols, func(c ColValue) bool { return c.Name == "n" }); skip && at >= 0 && rng.IntN(3) == 0 {
			e.Cols[at].V = history.Int64Value(-1)
		}
	}
	steps, emits := p.EmitSteps(tn, events)
	return TxOp{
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
}

// dlqInsertOp returns a batch that puts one or two events in the DLQ of
// c_fan or of ev_q with INSERT INTO dead_letters(), with the random numbers
// of rng: with a tenant of the load, the columns type and payload, and some
// of the writable system columns. Its events go to no other Consumer of
// their Stream (EV-3).
func (p *Planner) DLQInsertOp(rng *rand.Rand) TxOp {
	tn := p.Tenants[rng.IntN(len(p.Tenants))]
	target := CwFanName
	if rng.IntN(2) == 0 {
		target = QueueName
	}
	step := p.DLQInsertStep(rng, target, 1+rng.IntN(2))
	if rng.IntN(3) == 0 {
		step = p.DLQSkipStep(rng, target)
	}
	return ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{step})...)
}

// dlqSkipStep returns an INSERT INTO dead_letters() with ON ROW ERROR SKIP
// of two or three events of the type cw.job into the DLQ of target, with
// the random numbers of rng, and the tags of the next marker: with VALUES,
// or from unnest of a parameter. The _deliver_count of an event is 0 at
// times, which fails its row with INVALID_VALUE. It returns the types of
// the events at times.
func (p *Planner) DLQSkipStep(rng *rand.Rand, target string) history.Step {
	m := p.Markers + 1
	n := 2 + rng.IntN(2)
	count := func() history.Value { return history.Uint64Value(uint64(rng.IntN(3))) }
	head := "INSERT INTO dead_letters(" + target + ") (type, payload, _deliver_count)"
	var st history.Step
	if rng.IntN(2) == 0 {
		elems := make([]history.Value, n)
		for k := range n {
			elems[k] = history.StructValue(history.StringValue(CwJobType), history.BytesValue([]byte(EventTag(m, k)+"dlq")), count())
		}
		st = history.Step{SQL: head + " SELECT u.t, u.p, u.c FROM unnest($p1) AS u(t STRING, p BYTES, c UINT64)", Params: []history.Value{history.ArrayValue(elems...)}}
	} else {
		var ts tuples
		for k := range n {
			ts.add(history.StringValue(CwJobType), history.BytesValue([]byte(EventTag(m, k)+"dlq")), count())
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
func (p *Planner) DLQInsertStep(rng *rand.Rand, target string, n int) history.Step {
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
	var params []history.Value
	m := p.Markers + 1
	for k := range n {
		tuples = append(tuples, "("+ParamMarks(len(params), len(cols))+")")
		params = append(params, history.StringValue(CwJobType), history.BytesValue([]byte(EventTag(m, k)+"dlq")))
		for _, c := range with {
			switch c {
			case "_ordering_key":
				params = append(params, history.StringValue(fmt.Sprintf("ok:%d", rng.IntN(3))))
			case "_dead_letter_reason":
				params = append(params, history.StringValue([]string{"TERM", "MAX_DELIVER"}[rng.IntN(2)]))
			case "_last_error":
				params = append(params, history.StringValue("imported"))
			case "_deliver_count":
				params = append(params, history.Uint64Value(uint64(1+rng.IntN(5))))
			case "_headers":
				params = append(params, history.MapValue(history.MapEntry{Key: history.StringValue("source"), Value: history.StringValue("import")}))
			}
		}
	}
	return history.Step{SQL: "INSERT INTO dead_letters(" + target + ") (" + strings.Join(cols, ", ") + ") VALUES " + strings.Join(tuples, ", "), Params: params}
}

// idleKeepOps returns the batches of the tenant tn that put an event in the
// DLQ of c_idle with INSERT INTO dead_letters(), move it back with a
// REDRIVE, which puts it out of the Stream, as no worker takes the events
// of c_idle, and SEEK c_idle for the tenant, which keeps the event.
func (p *Planner) idleKeepOps(rng *rand.Rand, tn string) []TxOp {
	ins := ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{p.DLQInsertStep(rng, CwIdleName, 1)})...)
	redrive := ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{SQL: "REDRIVE FROM dead_letters(" + CwIdleName + ") WHERE type = '" + CwJobType + "'"}})...)
	seek := ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{SQL: "SEEK CONSUMER " + CwIdleName + " TO LATEST"}})...)
	return []TxOp{ins, redrive, seek}
}

// FloodTenant returns the tenant of the flood: a tenant that is not a
// tenant of tenants, on the shard of the first of them.
func FloodTenant(tenants []string) string {
	return FloodTenantFor(sqlmodel.DefaultTenantLayout(), tenants)
}

// FloodTenantFor returns the flood tenant on the shard of tenants[0] under
// layout.
func FloodTenantFor(layout sqlmodel.TenantLayout, tenants []string) string {
	sm := shardmap.Default()
	shard := sm.ShardForTenant(layout.PrimaryTypeID(), tenants[0])
	for i := 0; ; i++ {
		tn := fmt.Sprintf("flood-%d", i)
		if sm.ShardForTenant(layout.PrimaryTypeID(), tn) == shard && !slices.Contains(tenants, tn) {
			return tn
		}
	}
}

// ConsumerTenants returns the tenants of the events of the Consumers: the
// tenants of the load, and the tenant of the flood.
func ConsumerTenants(tenants []string) []string {
	return ConsumerTenantsFor(sqlmodel.DefaultTenantLayout(), tenants)
}

// ConsumerTenantsFor returns the consumer tenants under layout.
func ConsumerTenantsFor(layout sqlmodel.TenantLayout, tenants []string) []string {
	return append(slices.Clone(tenants), FloodTenantFor(layout, tenants))
}

// EventsOf returns the batch of the tenant tn that emits n events of the
// type typ, each with the payload of size bytes after its tag and the
// ordering key key, or none for "", to the Stream stream.
func (p *Planner) EventsOf(tn, stream, typ string, n, size int, key string) TxOp {
	m := p.Markers + 1
	events := make([]LoadEvent, n)
	for k := range events {
		events[k] = LoadEvent{Stream: stream, Typ: typ, OrderingKey: key, Payload: append([]byte(EventTag(m, k)), slices.Repeat([]byte{'f'}, size)...)}
	}
	steps, emits := p.EmitSteps(tn, events)
	return TxOp{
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
}

// deferredKeyOp returns the batch of the tenant tn that emits an event of
// cwDeferType to the Queue queue, and then keyedEvents events of cw.job, all
// of the ordering key dk: the workers DEFER the first event until max_defer
// moves it to the DLQ, and the others of its ordering key wait while it is
// deferred.
func (p *Planner) deferredKeyOp(tn, queue string) TxOp {
	m := p.Markers + 1
	events := make([]LoadEvent, 1+keyedEvents)
	for k := range events {
		events[k] = LoadEvent{Stream: queue, Typ: CwJobType, OrderingKey: "dk", Payload: []byte(EventTag(m, k))}
	}
	events[0].Typ = CwDeferType
	steps, emits := p.EmitSteps(tn, events)
	return TxOp{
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
}

// addConsumerOps adds to l the requests on the Consumers that each load has,
// with the random numbers of rng: the events of one ordering key of each
// tenant first, the flood, the events of almost 1 MiB, and an ALTER CONSUMER.
func (p *Planner) AddConsumerOps(rng *rand.Rand, l *TxLoad) {
	var keyed []TxOp
	for _, tn := range p.Tenants {
		keyed = append(keyed, p.EventsOf(tn, CwFanStream, cwPaidType, keyedEvents, 8, "ok:0"))
	}
	keyed = append(keyed, p.deferredKeyOp(p.Tenants[0], QueueName), p.deferredKeyOp("", GqueueName))
	l.Workers[0].Ops = slices.Insert(l.Workers[0].Ops, 0, keyed...)

	w := &l.Workers[rng.IntN(len(l.Workers))]
	at := rng.IntN(len(w.Ops)/2 + 1)
	flood := []TxOp{
		p.EventsOf(FloodTenantFor(p.Layout, p.Tenants), CwFanStream, CwJobType, FloodEvents, 8, ""),
		p.EventsOf(p.Tenants[0], CwFanStream, CwJobType, 4, 8, ""),
	}
	w.Ops = slices.Insert(w.Ops, at, flood...)

	w = &l.Workers[rng.IntN(len(l.Workers))]
	w.Ops = slices.Insert(w.Ops, rng.IntN(len(w.Ops)+1), p.EventsOf(p.Tenants[rng.IntN(len(p.Tenants))], CwFanStream, CwBigType, BigEvents, BigPayload, ""))

	alter := ConsumerAlters[rng.IntN(len(ConsumerAlters))]
	w = &l.Workers[rng.IntN(len(l.Workers))]
	w.Ops = slices.Insert(w.Ops, len(w.Ops)/2, p.DDLOp([]history.Step{{SQL: alter.SQL}}))

	burst := &l.Workers[rng.IntN(len(l.Workers))]
	burstAt := rng.IntN(len(burst.Ops)/2 + 1)
	burstTenant := p.Tenants[rng.IntN(len(p.Tenants))]
	burst.Ops = slices.Insert(burst.Ops, burstAt, p.EventsOf(burstTenant, CwFanStream, CwTermType, termBurst, 8, ""))
	var dlqOps []TxOp
	for range seekOps {
		dlqOps = append(dlqOps, p.seekOp(rng))
	}
	for range redriveOps {
		dlqOps = append(dlqOps, p.redriveOp(rng))
	}
	w = &l.Workers[rng.IntN(len(l.Workers))]
	w.Ops = slices.Insert(w.Ops, rng.IntN(len(w.Ops)+1), p.idleKeepOps(rng, p.Tenants[rng.IntN(len(p.Tenants))])...)
	for _, op := range dlqOps {
		w = &l.Workers[rng.IntN(len(l.Workers))]
		w.Ops = slices.Insert(w.Ops, len(w.Ops)/3+rng.IntN(len(w.Ops)-len(w.Ops)/3+1), op)
	}
	for range dlqDeleteOps {
		rest := len(burst.Ops) - burstAt - 1
		at := burstAt + 1 + rest/2 + rng.IntN(rest-rest/2+1)
		burst.Ops = slices.Insert(burst.Ops, at, p.dlqDeleteOp(rng, burstTenant))
		target := "EARLIEST"
		if rng.IntN(2) == 0 {
			target = "SEQ 1"
		}
		burst.Ops = slices.Insert(burst.Ops, at+1+rng.IntN(len(burst.Ops)-at), p.SeekOpTo(burstTenant, target))
	}
}

// dlqTenant returns the tenant of a SEEK, a REDRIVE, or a delete from a DLQ
// of the load, with the random numbers of rng: a tenant of the load.
func (p *Planner) dlqTenant(rng *rand.Rand) string {
	return p.Tenants[rng.IntN(len(p.Tenants))]
}

// seekOp returns a batch that deletes the effects of c_fan of its tenant,
// and SEEKs c_fan for the tenant, with the random numbers of rng.
func (p *Planner) seekOp(rng *rand.Rand) TxOp {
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
	return p.SeekOpTo(p.dlqTenant(rng), target)
}

// SeekOpTo returns a batch of the tenant tn that deletes the effects of
// c_fan of the tenant, and SEEKs c_fan TO target.
func (p *Planner) SeekOpTo(tn, target string) TxOp {
	table := CwTable
	if tn != "" {
		table = CwTenantTable
	}
	from, to := effectKeySpan(CwFanName)
	reset := history.Step{SQL: "DELETE FROM " + table + " WHERE k >= $p1 AND k < $p2", Params: []history.Value{history.StringValue(from), history.StringValue(to)}}
	seek := history.Step{SQL: "SEEK CONSUMER " + CwFanName + " TO " + target}
	return ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{reset, seek})...)
}

// redriveOp returns a batch that REDRIVEs c_fan, or c_work in about one in
// four, with the random numbers of rng: with a WHERE on the type or the
// reason of the events in some, and with a LIMIT in some.
func (p *Planner) redriveOp(rng *rand.Rand) TxOp {
	tn := p.dlqTenant(rng)
	consumer := CwFanName
	switch rng.IntN(6) {
	case 0:
		consumer = CwWorkName
	case 1, 2:
		consumer = QueueName
	case 3:
		consumer, tn = GqueueName, ""
	}
	return ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{SQL: "REDRIVE FROM dead_letters(" + consumer + ")" + dlqSelection(rng)}})...)
}

// dlqDeleteOp returns a batch of the tenant tn that deletes events from the
// DLQ of c_fan, with no WHERE, so that it takes events of a DLQ that holds
// some, and a LIMIT of 1 to 3 in about one in two, with the random numbers of
// rng.
func (p *Planner) dlqDeleteOp(rng *rand.Rand, tn string) TxOp {
	sql := "DELETE FROM dead_letters(" + CwFanName + ")"
	if rng.IntN(2) == 0 {
		sql += fmt.Sprintf(" LIMIT %d", 1+rng.IntN(3))
	}
	return ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{SQL: sql}})...)
}

// dlqSelection returns the WHERE and the LIMIT of a REDRIVE of the load,
// with the random numbers of rng: a condition on the type or the reason of
// the events in about one in two, and a LIMIT of 1 to 3 in about one in two.
// dlqSelectionOf reads them.
func dlqSelection(rng *rand.Rand) string {
	var out string
	switch rng.IntN(4) {
	case 0:
		out = " WHERE type = '" + []string{CwTermType, CwNakType, CwJobType}[rng.IntN(3)] + "'"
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
func ConsumerFinalReads(tenants []string) []TxOp {
	ops := []TxOp{QueryStepOp("", SelectAll(CwTable))}
	for _, tn := range tenants {
		ops = append(ops, QueryStepOp(tn, SelectAll(CwTenantTable)))
	}
	for _, s := range ConsumerStreams {
		ops = append(ops, QueryStepOp("", history.Step{SQL: "CROSS TENANT SELECT * FROM " + s.Name}))
	}
	for _, c := range ConsumerSpecs {
		ops = append(ops, QueryStepOp("", history.Step{SQL: "CROSS TENANT SELECT * FROM dead_letters(" + c.Name + ")"}))
	}
	for _, q := range LoadQueues {
		cross := "CROSS TENANT "
		if q.Global() {
			cross = ""
		}
		if q.Queue {
			ops = append(ops, QueryStepOp("", history.Step{SQL: cross + "SELECT * FROM dead_letters(" + q.Name + ")"}))
		}
		ops = append(ops, QueryStepOp("", history.Step{SQL: cross + "SELECT * FROM scheduled_events(" + q.Name + ")"}))
	}
	return append(ops, PauseStatsReads()...)
}

// isConsumerStreamName reports whether name is the name of a Stream of the
// Consumers.
func IsConsumerStreamName(name string) bool {
	return slices.ContainsFunc(ConsumerStreams, func(s StreamSpec) bool { return s.Name == name })
}

// effectKeySpan returns the range of the keys of the rows of the effects of
// the Consumer consumer: from from up to to.
func effectKeySpan(consumer string) (from, to string) {
	return consumer + "/", consumer + "0"
}

// pauseStatsOp returns the Query of the state and of paused_at of the
// Consumer or the Queue name of the kind kind.
func PauseStatsOp(kind, name string) TxOp {
	return QueryStepOp("", history.Step{SQL: PauseStatsSQL(kind, name)})
}

// pauseStatsReads returns the Queries of the state of each Consumer and
// each Queue of the load, which the last life reads.
func PauseStatsReads() []TxOp {
	var ops []TxOp
	for _, c := range ConsumerSpecs {
		ops = append(ops, PauseStatsOp(KindConsumer, c.Name))
	}
	for _, q := range LoadQueues {
		if q.Queue {
			ops = append(ops, PauseStatsOp(KindQueue, q.Name))
		}
	}
	return ops
}
