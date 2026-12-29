package adjudicator

import (
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// insertDLQ returns an INSERT INTO dead_letters() of one event of the
// tenant with n bytes of payload into the DLQ of c, with the ID id.
func insertDLQ(c Consumer, tenant string, n int, id uint32) commitrequest.ConsumerInsertDLQ {
	ev := logentry.StreamEvent{HasTenant: true, TenantTypeID: testTenantType, Tenant: tenant, Payload: logentry.NewEventBytes(make([]byte, n))}
	ev.EventID = [16]byte{0x0d, 12: byte(id >> 24), 13: byte(id >> 16), 14: byte(id >> 8), 15: byte(id)}
	return commitrequest.ConsumerInsertDLQ{Stream: c.Stream, Consumer: c.ID, Event: ev, Reason: consumerkey.DeadLetterTerm}
}

// insertMany puts count events of the tenant with n bytes of payload each
// into the DLQ of c, with the IDs from *next on, in requests of 100.
func (e *consumerEnv) insertMany(t *testing.T, c Consumer, tenant string, n, count int, next *uint32) {
	t.Helper()
	for count > 0 {
		var ops []commitrequest.StreamOp
		for range min(count, 100) {
			*next++
			ops = append(ops, insertDLQ(c, tenant, n, *next))
		}
		e.mustCommit(t, ops...)
		count -= len(ops)
	}
}

// tenantOf returns the state of the tenant of c on the shard.
func (st *consumerState) tenantOf(t *testing.T, tenant string) *tenantState {
	t.Helper()
	part, err := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, tenant))
	if err != nil {
		t.Fatal(err)
	}
	if ts := st.tenants[string(part)]; ts != nil {
		return ts
	}
	return &tenantState{}
}

// smallSize is the size of an event with a payload of one byte, which the
// limits count as their smallest event.
var smallSize = uint64(insertDLQ(Consumer{}, "a", 1, 0).Event.Size())

// An event that enters the DLQ of a tenant above its
// dead_letter_max_bytes_per_tenant deletes the oldest events of that tenant
// alone, and then dead_letter_max_bytes deletes the oldest events of the
// shard, of any tenant.
func TestTheTenantLimitOfTheDLQDeletesTheOldestEventsOfItsTenant(t *testing.T) {
	c := testConsumer(10, 1)
	c.DeadLetterMaxSizePerTenant = opt.Some(3 * smallSize)
	c.DeadLetterMaxSize = opt.Some(4 * smallSize)
	e := newConsumerEnv(newTestSet().add(c))
	var id uint32
	e.insertMany(t, c, "b", 1, 1, &id)
	for range 5 {
		e.clk.add(time.Second)
		e.insertMany(t, c, "a", 1, 1, &id)
	}
	st := e.checkConsumer(t, c)
	a, b := st.tenantOf(t, "a"), st.tenantOf(t, "b")
	if len(a.dlq) != 3 || len(b.dlq) != 1 || st.meta.DLQDroppedCount != 2 {
		t.Fatalf("the DLQ holds %d events of the noisy tenant and %d of the other, and dropped %d, want 3, 1, and 2", len(a.dlq), len(b.dlq), st.meta.DLQDroppedCount)
	}
	for _, kept := range []uint32{4, 5, 6} {
		if _, ok := a.dlq[insertDLQ(c, "a", 1, kept).Event.EventID]; !ok {
			t.Fatalf("the DLQ of the noisy tenant lost its event %d, want its 3 newest events kept", kept)
		}
	}
	if st.meta.ConvergedPerTenantBytes > valueOf(c.DeadLetterMaxSizePerTenant) {
		t.Fatalf("the bound of the bytes of a tenant is %d, more than the limit %d", st.meta.ConvergedPerTenantBytes, valueOf(c.DeadLetterMaxSizePerTenant))
	}
	e.clk.add(time.Second)
	e.insertMany(t, c, "b", 1, 1, &id)
	st = e.checkConsumer(t, c)
	a, b = st.tenantOf(t, "a"), st.tenantOf(t, "b")
	if len(a.dlq) != 3 || len(b.dlq) != 1 || st.meta.HeldBytes() != 4*smallSize {
		t.Fatalf("after dead_letter_max_bytes the DLQ holds %d events of one tenant and %d of the other, %d bytes, want 3, 1, and 4 events", len(a.dlq), len(b.dlq), st.meta.HeldBytes())
	}
	if _, ok := b.dlq[insertDLQ(c, "b", 1, 1).Event.EventID]; ok {
		t.Fatal("dead_letter_max_bytes kept the oldest event of the shard")
	}
}

// The events that a REDRIVE moved back from the DLQ count in both limits of
// the DLQ until they are settled: a REDRIVE, a move out of the Stream when
// the Stream deletes them, and a move back to the DLQ change no bytes that
// the limits count; a new event in the DLQ deletes events of the DLQ so that
// the limits hold; an ACK, a SEEK, and a TRUNCATE take the bytes out.
func TestTheRedrivenEventsCountInTheLimitsOfTheDLQ(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicros((2 * time.Hour).Microseconds())
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "a", ""), e.event(1, "b", ""))
	ds := e.deliver(t, c, 3)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	size := e.checkConsumer(t, c).meta.ShardDLQBytes / 3
	c.DeadLetterMaxSizePerTenant = opt.Some(2 * size)
	c.DeadLetterMaxSize = opt.Some(3 * size)
	e.alter(t, c)
	var ofA, ofB []commitrequest.Delivery
	for _, d := range ds {
		if tenantID(d.Tenant) == "a" {
			ofA = append(ofA, d)
		} else {
			ofB = append(ofB, d)
		}
	}
	check := func(step string, heldA, heldB uint64) *consumerState {
		t.Helper()
		st := e.checkConsumer(t, c)
		a, b := st.tenantOf(t, "a").stats.HeldBytes(), st.tenantOf(t, "b").stats.HeldBytes()
		if a != heldA*size || b != heldB*size || st.meta.HeldBytes() != (heldA+heldB)*size {
			t.Fatalf("%s: the tenants hold %d and %d bytes and the shard %d, want %d and %d events", step, a, b, st.meta.HeldBytes(), heldA, heldB)
		}
		return st
	}
	e.mustCommit(t, e.redriveOf(t, c, ofA...), e.redriveOf(t, c, ofB...))
	if st := check("after the REDRIVE", 2, 1); st.meta.ShardDLQCount != 0 || st.meta.ShardInStreamRedrivenBytes != 3*size {
		t.Fatalf("after the REDRIVE the counts are %+v, want 3 events in the Stream that came back", st.meta)
	}
	e.mustCommit(t, e.event(1, "a", ""))
	var got []commitrequest.Delivery
	for len(got) < 4 {
		more := e.deliver(t, c, 10)
		if len(more) == 0 {
			t.Fatalf("got %d deliveries, want 4", len(got))
		}
		got = append(got, more...)
	}
	var fresh commitrequest.Delivery
	var back []commitrequest.Delivery
	for _, d := range got {
		switch {
		case d.RedriveCount == 0:
			fresh = d
		case tenantID(d.Tenant) == "a":
			back = append(back, d)
		}
	}
	e.settleAll(t, c, commitrequest.SettleTerm, fresh)
	if st := check("after a new event entered the DLQ", 2, 1); st.meta.ShardDLQCount != 0 || st.meta.DLQDroppedCount != 1 {
		t.Fatalf("after a new event entered the full DLQ the counts are %+v, want the new event dropped", st.meta)
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
	if st := check("after the Stream deleted the events", 2, 1); st.meta.ShardInStreamRedrivenBytes != 0 || st.meta.ShardOutOfStreamBytes != 3*size {
		t.Fatalf("after the Stream deleted the events the counts are %+v, want 3 events out of the Stream", st.meta)
	}
	e.settleAll(t, c, commitrequest.SettleAck, back[0])
	check("after an ACK", 1, 1)
	e.settleAll(t, c, commitrequest.SettleTerm, back[1])
	check("after a TERM", 1, 1)
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "b")})
	check("after the TRUNCATE", 1, 0)

	e.mustCommit(t, e.event(1, "c", ""))
	dc := e.deliver(t, c, 1)
	e.settleAll(t, c, commitrequest.SettleTerm, dc...)
	e.mustCommit(t, e.redriveOf(t, c, dc...))
	if st := e.checkConsumer(t, c); st.tenantOf(t, "c").stats.InStreamRedrivenBytes != size {
		t.Fatalf("after the REDRIVE of the tenant c its counts are %+v, want the event in the Stream that came back", st.tenantOf(t, "c").stats)
	}
	e.mustCommit(t, seekOf(c, "c", commitrequest.SeekLatest, 0, 0))
	check("after the SEEK", 1, 0)
}

// An ALTER that lowers dead_letter_max_bytes_per_tenant leaves the bound of
// the bytes of each tenant above the new limit, and steps of ConsumerExpire
// bring each tenant within it: a step reads at most walkWindow tenants and
// deletes at most maxConsumerChanges events, and a step that deletes nothing
// appends no entry. The walk ends with the bound at the limit.
func TestAnAlterOfTheTenantLimitConvergesInBoundedSteps(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	var id uint32
	for i := range walkWindow + 2 {
		e.insertMany(t, c, fmt.Sprintf("p%03d", i), 1, 1, &id)
	}
	e.clk.add(time.Second)
	e.insertMany(t, c, "q", 1, maxConsumerChanges+5, &id)
	expire := commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID}
	e.run(t, expire)
	c.DeadLetterMaxSizePerTenant = opt.Some(smallSize)
	e.alter(t, c)
	before := e.a.appender.appended
	if ans := e.mustCommit(t, expire); !ans.More || e.a.appender.appended != before {
		t.Fatalf("the first step = %+v, appended %d after %d, want more work and no entry: its tenants are within the limit", ans, e.a.appender.appended, before)
	}
	if ans := e.mustCommit(t, expire); !ans.More {
		t.Fatalf("the second step = %+v, want more work: it stops at the most changes of an entry", ans)
	}
	st := e.checkConsumer(t, c)
	if st.meta.DLQDroppedCount != maxConsumerChanges || st.meta.ConvergedPerTenantBytes <= valueOf(c.DeadLetterMaxSizePerTenant) {
		t.Fatalf("after two steps the counts are %+v, want %d events dropped and the bound above the limit", st.meta, maxConsumerChanges)
	}
	if ans := e.mustCommit(t, expire); ans.More {
		t.Fatalf("the third step = %+v, want the end of the walk", ans)
	}
	st = e.checkConsumer(t, c)
	if st.meta.DLQDroppedCount != maxConsumerChanges+4 || st.meta.ConvergedPerTenantBytes != valueOf(c.DeadLetterMaxSizePerTenant) {
		t.Fatalf("after the walk the counts are %+v, want %d events dropped and the bound at the limit", st.meta, maxConsumerChanges+4)
	}
	if s := e.a.streams.cons.scheds[c.ID]; s.dlqWalk != nil {
		t.Fatalf("the walk ended and its cursor is %x", s.dlqWalk)
	}
}

// When a move to the DLQ stops at the most changes of an entry with its
// tenant above dead_letter_max_bytes_per_tenant, the walk of the tenants
// goes back to that tenant, also when it passed it: it does not end with the
// tenant above the limit.
func TestTheWalkOfTheTenantLimitGoesBackToATenantLeftAboveIt(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	var id uint32
	e.insertMany(t, c, "a", 1, maxConsumerChanges+50, &id)
	e.clk.add(time.Second)
	for i := range walkWindow {
		e.insertMany(t, c, fmt.Sprintf("p%03d", i), 1, 1, &id)
	}
	e.clk.add(time.Second)
	e.insertMany(t, c, "q", 1, maxConsumerChanges+200, &id)
	expire := commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID}
	e.run(t, expire)
	c.DeadLetterMaxSizePerTenant = opt.Some((maxConsumerChanges + 100) * smallSize)
	e.alter(t, c)
	if ans := e.mustCommit(t, expire); !ans.More || e.checkConsumer(t, c).meta.DLQDroppedCount != 0 {
		t.Fatal("the first step of the walk deleted events of tenants within the limit")
	}
	overhead := insertDLQ(c, "a", 1000, 0).Event.Size() - 1000
	big := insertDLQ(c, "a", int(valueOf(c.DeadLetterMaxSizePerTenant))-40*int(smallSize)-int(overhead), 1<<30)
	e.mustCommit(t, big)
	st := e.checkConsumer(t, c)
	if a := st.tenantOf(t, "a").stats.HeldBytes(); a <= valueOf(c.DeadLetterMaxSizePerTenant) || st.meta.DLQDroppedCount != maxConsumerChanges {
		t.Fatalf("the move to the DLQ left the tenant with %d bytes and dropped %d events, want it above the limit after %d", a, st.meta.DLQDroppedCount, maxConsumerChanges)
	}
	e.run(t, expire)
	st = e.checkConsumer(t, c)
	for _, tn := range []string{"a", "q"} {
		if held := st.tenantOf(t, tn).stats.HeldBytes(); held > valueOf(c.DeadLetterMaxSizePerTenant) {
			t.Fatalf("after the walk the tenant %s holds %d bytes, more than the limit %d", tn, held, valueOf(c.DeadLetterMaxSizePerTenant))
		}
	}
	if st.meta.ConvergedPerTenantBytes != valueOf(c.DeadLetterMaxSizePerTenant) {
		t.Fatalf("after the walk the bound is %d, want the limit %d", st.meta.ConvergedPerTenantBytes, valueOf(c.DeadLetterMaxSizePerTenant))
	}
}

// An ALTER of dead_letter_max_bytes_per_tenant starts the walk of the tenants
// again from the first tenant, also when a later ALTER sets the limit of a
// walk that stopped before: a tenant that the stopped walk passed can grow
// above that limit while the Consumer has another limit, and the walk does
// not end with that tenant above the limit.
func TestAWalkOfTheTenantLimitStartsAgainAfterAnAlter(t *testing.T) {
	for _, tc := range []struct {
		name     string
		has      bool
		meantime uint64
	}{
		{"no limit in the meantime", false, 0},
		{"a higher limit in the meantime", true, 20 * smallSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testConsumer(10, 1)
			e := newConsumerEnv(newTestSet().add(c))
			var id uint32
			e.insertMany(t, c, "a", 1, 1, &id)
			e.clk.add(time.Second)
			for i := range walkWindow {
				e.insertMany(t, c, fmt.Sprintf("p%03d", i), 1, 1, &id)
			}
			e.clk.add(time.Second)
			e.insertMany(t, c, "q", 1, 15, &id)
			expire := commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID}
			e.run(t, expire)
			limit := 10 * smallSize
			c.DeadLetterMaxSizePerTenant = opt.Some(limit)
			e.alter(t, c)
			if ans := e.mustCommit(t, expire); !ans.More {
				t.Fatalf("the first step = %+v, want more work: it stops after walkWindow tenants", ans)
			}
			if s := e.a.streams.cons.scheds[c.ID]; s.dlqWalk == nil {
				t.Fatal("the first step left no cursor of the walk")
			}
			c.DeadLetterMaxSizePerTenant = limitIf(tc.has, tc.meantime)
			e.alter(t, c)
			e.insertMany(t, c, "a", 1, 14, &id)
			if s := e.a.streams.cons.scheds[c.ID]; s.dlqWalk != nil {
				t.Fatalf("after the ALTER the cursor of the walk is %x, want none", s.dlqWalk)
			}
			if held := e.checkConsumer(t, c).tenantOf(t, "a").stats.HeldBytes(); held <= limit {
				t.Fatalf("the tenant a holds %d bytes, want more than %d", held, limit)
			}
			c.DeadLetterMaxSizePerTenant = opt.Some(limit)
			e.alter(t, c)
			e.run(t, expire)
			st := e.checkConsumer(t, c)
			for _, tn := range []string{"a", "q"} {
				if held := st.tenantOf(t, tn).stats.HeldBytes(); held > limit {
					t.Fatalf("after the walk the tenant %s holds %d bytes, more than the limit %d", tn, held, limit)
				}
			}
			if st.meta.ConvergedPerTenantBytes != limit {
				t.Fatalf("after the walk the bound is %d, want the limit %d", st.meta.ConvergedPerTenantBytes, limit)
			}
		})
	}
}

// valueOf returns the value of v, or the zero value when v holds none.
func valueOf[T any](v opt.Val[T]) T {
	x, _ := v.Get()
	return x
}

// limitIf returns the limit most when has is true, and no limit otherwise.
func limitIf(has bool, most uint64) opt.Val[uint64] {
	if !has {
		return opt.None[uint64]()
	}
	return opt.Some(most)
}
