//go:build osmiatest

package node

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The tests in this file run the node on a standingClock, which never
// reaches a deadline of a task and whose timers never fire, so the pass of
// the transitions runs only when a write wakes it.

// standingClock is a clock that stands at one time, and makes timers that
// never fire.
type standingClock struct{ at time.Time }

func (c standingClock) WallNow() clock.Wall { return clock.WallOf(c.at) }
func (c standingClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(0) }

func (standingClock) NewTimer(time.Duration) clock.Timer { return standingTimer{} }

type standingTimer struct{}

func (standingTimer) C() <-chan time.Time { return nil }

func (standingTimer) Stop() bool { return true }

// standingNode opens a node on a standingClock.
func standingNode(t *testing.T) *Node {
	t.Helper()
	return streamNode(t, standingClock{at: time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)}, nil)
}

// commitAsProcessor commits req on sh through the Adjudicator that the Query
// Processor of sh uses, and fails the test when it does not commit.
func commitAsProcessor(t *testing.T, n *Node, sh *shardUnit, req commitrequest.Request) {
	t.Helper()
	if req.DiskFullPolicy == commitrequest.DiskFullPolicyUnset {
		req.DiskFullPolicy = commitrequest.DiskFullAllowInternal
	}
	ans, err := shardAdjudicator{termAdjudicator{n: n, sh: sh}}.Commit(t.Context(), req)
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit on shard %q = %+v, %v", sh.id, ans, err)
	}
	sh.currentAdj().Release(ans.Ticket)
}

// A change of the catalog that adds a Consumer that starts at the earliest
// event wakes the pass, which backfills the Consumer with the events from
// before it. createConsumer returns after the pass ran.
func TestANewConsumerWakesItsBackfill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := standingNode(t)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		emitEvents(t, n, def.ID, *def, "tenant-a", 2)
		c := consumerDef()
		c.Start = catalog.StartEarliest{}
		id := createConsumer(t, n, "w", def, "jobs", c)
		meta := readState(t, shardOf(n, "tenant-a"), func(v *statemachine.View) (consumerkey.ConsumerShardMeta, error) {
			m, err := consumerupkeep.ConsumerMeta(v, id)
			if err != nil {
				return consumerkey.ConsumerShardMeta{}, err
			}
			val, _ := m.Get()
			return val, nil
		})
		if !meta.BackfillDone {
			t.Errorf("the state of the Consumer on the shard is %+v, want the backfill done", meta)
		}
	})
}

// A SEEK with more events than its entry gives wakes the pass, which
// backfills the rest, and then ends the SEEK.
func TestASeekWakesItsBackfill(t *testing.T) {
	useSmallThresholds(t)
	synctest.Test(t, func(t *testing.T) {
		n := standingNode(t)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		id := createConsumer(t, n, "w", def, "jobs", consumerDef())
		emitEvents(t, n, def.ID, *def, "tenant-a", commitrequest.MaxSeekEvents()+1)
		sh := shardOf(n, "tenant-a")
		commitAsProcessor(t, n, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), StreamOps: []commitrequest.StreamOp{
			commitrequest.ConsumerSeek{Stream: def.ID, Consumer: id, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "tenant-a"), To: commitrequest.SeekEarliest},
		}})
		n.o.Executor.RunUntilQuiet()
		seeking := readState(t, sh, func(v *statemachine.View) (bool, error) {
			key, err := streamupkeep.FirstKey(v, consumerkey.ConsumerSeekSpan(id))
			return key.IsSome(), err
		})
		if seeking {
			t.Error("the SEEK still goes on: no pass backfilled the rest of its events")
		}
	})
}

// A TRUNCATE STREAM and a PURGE TENANT wake the pass, which retires the
// positions of the events that they deleted.
func TestATruncateAndAPurgeWakeTheRetirement(t *testing.T) {
	for _, c := range []struct {
		name string
		op   func(id catalog.ObjectID, tenant string) commitrequest.StreamOp
	}{
		{"truncate", func(id catalog.ObjectID, tenant string) commitrequest.StreamOp {
			return commitrequest.StreamTruncate{Stream: id, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), tenant)}
		}},
		{"purge", func(id catalog.ObjectID, tenant string) commitrequest.StreamOp {
			return commitrequest.StreamPurgeTenant{Stream: id, TenantTypeID: testTenantType, Tenant: tenant}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := standingNode(t)
				def := catalog.Stream{OnFull: catalog.OnFullReject}
				id := createStream(t, n, "s", def)
				emitEvents(t, n, id, def, "tenant-a", 3)
				sh := shardOf(n, "tenant-a")
				commitAsProcessor(t, n, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), StreamOps: []commitrequest.StreamOp{c.op(id, "tenant-a")}})
				n.o.Executor.RunUntilQuiet()
				if got := readStream(t, sh, id); got.runs != 1 || len(got.live) != 0 {
					t.Errorf("after the %s, the stream has %d runs of deleted positions and the events at %v, want 1 run and none", c.name, got.runs, got.live)
				}
			})
		})
	}
}

// The pass that a commit wakes reads the entry of the commit, also when the
// shard applies it after the pass woke: the hook holds the apply of the
// entry before the TRUNCATE, an event of another tenant of the shard, so the
// TRUNCATE commits and wakes the pass while the shard has not applied it.
// The pass runs on a goroutine of the test while the hook holds the apply,
// and the test lets the apply go once the pass waits for it.
func TestAWokenPassReadsTheEntryThatWokeIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := standingNode(t)
		def := catalog.Stream{OnFull: catalog.OnFullReject}
		id := createStream(t, n, "s", def)
		a, b := sameShardTenants(t)
		emitEvents(t, n, id, def, a, 3)
		sh := shardOf(n, a)
		held := sh.log.CommittedLSN() + 1
		paused, resume := make(chan struct{}), make(chan struct{})
		var once sync.Once
		hook := func(lsn logentry.LSN) {
			if lsn == held {
				once.Do(func() {
					close(paused)
					<-resume
				})
			}
		}
		n.hooks.afterApply.Store(&hook)
		var eid [16]byte
		eid[0] = 0x03
		ans, err := sh.currentAdj().Commit(t.Context(), commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), DiskFullPolicy: commitrequest.DiskFullAllowInternal, StreamOps: []commitrequest.StreamOp{
			commitrequest.StreamEmit{Stream: logentry.StreamID(id), Limits: consumerupkeep.AdjudicatorLimits(def.Limits()), Event: logentry.StreamEvent{EventID: eid, HasTenant: true, TenantTypeID: testTenantType, Tenant: b, Payload: logentry.NewEventBytes([]byte("held"))}},
		}})
		if err != nil || ans.Kind != commitrequest.Committed || ans.LSN != held {
			t.Fatalf("the commit of the held entry = %+v, %v, want committed at LSN %d", ans, err, held)
		}
		sh.currentAdj().Release(ans.Ticket)
		<-paused
		commitAsProcessor(t, n, sh, commitrequest.Request{Snapshot: held, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), StreamOps: []commitrequest.StreamOp{
			commitrequest.StreamTruncate{Stream: id, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), a)},
		}})
		quiet := make(chan struct{})
		go func() {
			n.o.Executor.RunUntilQuiet()
			close(quiet)
		}()
		synctest.Wait()
		close(resume)
		<-quiet
		if got := readStream(t, sh, id); len(got.live) != 1 || got.runs != 1 {
			t.Errorf("after the truncate, the stream has %d runs of deleted positions and the events at %v, want 1 run below the held event", got.runs, got.live)
		}
	})
}

// A move to the DLQ that stops at the most changes of an entry, with its
// tenant above dead_letter_max_bytes_per_tenant, wakes the pass, which
// deletes the rest of the oldest events of the tenant. The DLQ holds 1005
// small events of the tenant within the limit, and a large event then needs
// the delete of all of them.
func TestAMoveToTheDLQThatStopsWakesThePass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := standingNode(t)
		def := tenantStream()
		def.ID = createStream(t, n, "jobs", *def)
		cdef := consumerDef()
		limit := uint64(catalog.DeadLetterMaxSizeMinBytes)
		cdef.DeadLetterMaxSizePerTenant = opt.Some(limit)
		id := createConsumer(t, n, "w", def, "jobs", cdef)
		sh := shardOf(n, "tenant-a")
		next := uint32(0)
		insert := func(payload int) commitrequest.StreamOp {
			next++
			ev := logentry.StreamEvent{HasTenant: true, TenantTypeID: testTenantType, Tenant: "tenant-a", Payload: logentry.NewEventBytes(make([]byte, payload))}
			ev.EventID = [16]byte{0x0d, 12: byte(next >> 24), 13: byte(next >> 16), 14: byte(next >> 8), 15: byte(next)}
			return commitrequest.ConsumerInsertDLQ{Stream: def.ID, Consumer: id, Event: ev, Reason: consumerkey.DeadLetterTerm}
		}
		const small = 1005
		size := insert(900).(commitrequest.ConsumerInsertDLQ).Event.Size()
		next = 0
		if small*size > limit {
			t.Fatalf("%d events of %d bytes do not fit the limit %d", small, size, limit)
		}
		for rem := small; rem > 0; {
			batch := min(rem, 100)
			ops := make([]commitrequest.StreamOp, 0, batch)
			for range batch {
				ops = append(ops, insert(900))
			}
			commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), StreamOps: ops})
			rem -= batch
		}
		overhead := insert(0).(commitrequest.ConsumerInsertDLQ).Event.Size()
		commitAsProcessor(t, n, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), StreamOps: []commitrequest.StreamOp{
			insert(int(limit - size/2 - overhead)),
		}})
		n.o.Executor.RunUntilQuiet()
		if got := deadLettersOn(t, sh, id); got != 1 {
			t.Errorf("the DLQ holds %d events, want only the large one: no pass deleted the rest of the small ones", got)
		}
	})
}

// useSmallThresholds turns on the small thresholds of the test-only build
// for the test t, so that a SEEK and a backfill of tens of events take
// several entries, and at the end of t turns them back to what they were.
func useSmallThresholds(t *testing.T) {
	t.Helper()
	prev := testport.Threshold(0, 1) == 1
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(prev) })
}
