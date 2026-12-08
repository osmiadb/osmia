package harness

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The scenes of the Consumers of a run on a server. The harness counts them
// from the history, the record of the Consumers, the committed entries, and
// the kills that it made: each is a situation that a worker of a Consumer
// can meet.
const (
	// SceneRedeliveredAfterExpiry is a redelivery of an event whose
	// delivery before ended because its ack_wait passed.
	SceneRedeliveredAfterExpiry = "consumer_redelivered_after_expiry"
	// SceneStaleSettleRejected is a settlement that failed with
	// RECEIPT_INVALID, of a delivery that an entry ended because its ack_wait
	// passed: the server decided the settlement after the deadline.
	SceneStaleSettleRejected = "consumer_stale_settle_rejected"
	// SceneSettleAborted is a transaction with a settlement that did not
	// commit: it ended with RollbackTx, or failed.
	SceneSettleAborted = "consumer_settle_aborted"
	// SceneDLQMaxDeliver is a move of an event to the DLQ because its
	// deliveries reached max_deliver.
	SceneDLQMaxDeliver = "consumer_dlq_max_deliver"
	// SceneKillAfterDelivery is a delivery that a worker got in a life that
	// SIGKILL ended while the delivery was in process, before its ack_wait
	// passed.
	SceneKillAfterDelivery = "consumer_kill_after_delivery"
	// SceneConsumeCut is an end of a stream of Consume by its worker while
	// the worker had deliveries of the stream that it had not settled.
	SceneConsumeCut = "consumer_disconnect_in_process"
	// SceneDLQLimitDeleted is a deletion of an event of a DLQ by its
	// dead_letter_max_age or its dead_letter_max_size.
	SceneDLQLimitDeleted = "consumer_dlq_limit_deleted"
	// SceneAlterWhileDelivering is an ALTER CONSUMER that committed while
	// the Consumer had an event in delivery.
	SceneAlterWhileDelivering = "consumer_alter_while_delivering"
	// SceneTenantFlood is a delivery of an event of a tenant while another
	// tenant of the same Consumer and shard had floodPending events or more
	// waiting for their deliveries.
	SceneTenantFlood = "consumer_tenant_flood"
	// SceneTenantAtMaxInflight is a first delivery after which the tenant
	// has max_inflight_per_tenant events in process, and more events that
	// wait.
	SceneTenantAtMaxInflight = "consumer_tenant_at_max_inflight"
	// SceneOrderingKeyBlockedByNak is a NAK of an event with an ordering
	// key while another event of its ordering key waits.
	SceneOrderingKeyBlockedByNak = "consumer_ordering_key_blocked_by_nak"
	// SceneOrderingKeyResumedAfterDLQ is a first delivery of an event of an
	// ordering key that waited while an event of the ordering key was in
	// process, after that event moved to the DLQ.
	SceneOrderingKeyResumedAfterDLQ = "consumer_ordering_key_resumed_after_dlq"
	// SceneTenantAndNoTenant is a stream of Consume that got events of no
	// tenant and events of a tenant.
	SceneTenantAndNoTenant = "consumer_tenant_and_no_tenant"
	// SceneStreamSegmentCompacted is a rewrite of a segment of a Stream
	// without its deleted events, which a server process counts.
	SceneStreamSegmentCompacted = "stream_segment_compacted"
)

// ConsumerSceneNames are the scenes of the Consumers. A run of many faults
// on servers reaches each of them: a single run reaches only some of them.
var ConsumerSceneNames = []string{
	SceneRedeliveredAfterExpiry, SceneStaleSettleRejected, SceneSettleAborted, SceneDLQMaxDeliver, SceneKillAfterDelivery,
	SceneConsumeCut, SceneDLQLimitDeleted, SceneAlterWhileDelivering, SceneTenantFlood, SceneTenantAtMaxInflight,
	SceneOrderingKeyBlockedByNak, SceneOrderingKeyResumedAfterDLQ, SceneTenantAndNoTenant, SceneStreamSegmentCompacted,
}

// floodPending is the number of the events that a tenant has waiting for
// their deliveries in a flood.
const floodPending = floodEvents / 2

// countAlterScene counts SceneAlterWhileDelivering for the commit of the
// batch of operation i, when it alters a Consumer that has an event in
// delivery on a shard.
func (c *txChecker) countAlterScene(i int) {
	cc := c.consumers
	for _, s := range c.statements[i] {
		a, ok := s.(*syntax.AlterConsumer)
		if !ok {
			continue
		}
		for _, sh := range cc.shards {
			for g, st := range sh.groups {
				if cc.names[g.consumer] != a.Name.Name.Name {
					continue
				}
				for _, v := range st.inflight {
					if !v.inflight.RetryWaiting {
						cc.scenes[SceneAlterWhileDelivering]++
						return
					}
				}
			}
		}
	}
}

// countGroupScenes counts the scenes of the deliveries of the entry on the
// shard: the deliveries delivered to each tenant, and the first deliveries
// firsts.
func (c *txChecker) countGroupScenes(shard string, delivered map[cgroup]int, firsts map[cgroup][]cval) {
	cc := c.consumers
	s := cc.shards[shard]
	for g := range delivered {
		for o, st := range s.groups {
			if o.consumer == g.consumer && o != g && len(st.pending) >= floodPending {
				cc.scenes[SceneTenantFlood]++
				break
			}
		}
	}
	for g := range firsts {
		st := s.groups[g]
		if d := cc.def(g.consumer); g.tenant.HasTenant() && d != nil && uint64(len(st.inflight)) == d.MaxInflightPerTenant && len(st.pending) > 0 {
			cc.scenes[SceneTenantAtMaxInflight]++
		}
	}
}

// countMoveScenes counts the scenes of the move of the event ev of the
// tenant g on the shard from b to a, with the settlement action.
func (c *txChecker) countMoveScenes(shard string, g cgroup, ev cevent, b, a cstate, action string) {
	cc := c.consumers
	st := cc.shards[shard].groups[g]
	key, hasKey := "", false
	if b.kind == ckInflight {
		key, hasKey = b.val.inflight.Event.OrderingKey, b.val.inflight.Event.HasOrderingKey
	}
	waits := func() bool {
		if st == nil || !hasKey {
			return false
		}
		for _, p := range st.pending {
			if p.event.HasOrderingKey && p.event.OrderingKey == key {
				return true
			}
		}
		return false
	}
	switch {
	case b.kind == ckInflight && !b.val.inflight.RetryWaiting && a.kind == ckInflight && a.val.inflight.RetryWaiting:
		if action == "" {
			cc.lastExpired[ev] = true
		} else {
			delete(cc.lastExpired, ev)
		}
		if action == SettleNak && waits() {
			cc.scenes[SceneOrderingKeyBlockedByNak]++
		}
	case b.kind == ckInflight && b.val.inflight.RetryWaiting && a.kind == ckInflight && !a.val.inflight.RetryWaiting:
		if cc.lastExpired[ev] {
			cc.scenes[SceneRedeliveredAfterExpiry]++
		}
		delete(cc.lastExpired, ev)
	case b.kind == ckInflight && a.kind == ckDLQ:
		if waits() {
			cc.resume[orderingScope{group: g, key: key}] = true
		}
	case (b.kind == ckPending || b.kind == ckOther) && a.kind == ckInflight:
		f := a.val.inflight.Event
		if scope := (orderingScope{group: g, key: f.OrderingKey}); f.HasOrderingKey && cc.resume[scope] {
			cc.scenes[SceneOrderingKeyResumedAfterDLQ]++
			delete(cc.resume, scope)
		}
	}
}

// orderingScope is an ordering key of a tenant of a Consumer.
type orderingScope struct {
	group cgroup
	key   string
}

// countConsumerScenes counts the scenes of the Consumers that need every
// commit, and adds the scenes of the Consumers to the scenes of c.
func (c *txChecker) countConsumerScenes() {
	cc := c.consumers
	s := cc.scenes
	for _, name := range []string{SceneStaleSettleRejected, SceneSettleAborted, SceneConsumeCut, SceneTenantAndNoTenant} {
		s[name] += 0
	}
	stale := func(receipt string) bool {
		d, ok := deliveryOf(receipt)
		if !ok {
			return false
		}
		_, ok = cc.expired[d]
		return ok
	}
	for i, op := range c.ops {
		acts := cc.batchActs[i]
		if len(acts) == 0 {
			continue
		}
		switch {
		case op.Outcome == Fail && isReceiptInvalid(op.Reason):
			if slices.ContainsFunc(op.Request.Steps, func(st Step) bool {
				return slices.ContainsFunc(st.Params, func(v Value) bool { return v.String != nil && stale(*v.String) })
			}) || slices.ContainsFunc(op.Request.Settlements, func(st Settlement) bool { return stale(st.Receipt) }) {
				s[SceneStaleSettleRejected]++
			}
		case op.Outcome == Fail, op.Finish == FinishRollback:
			s[SceneSettleAborted]++
		}
	}
	mixed := map[[3]int][2]bool{}
	for _, rc := range c.consumes {
		switch rc.Kind {
		case ConsumeSettle:
			for j, a := range rc.Settle.Actions {
				if j < len(rc.Settle.Reasons) && isReceiptInvalid(rc.Settle.Reasons[j]) && stale(a.Receipt) {
					s[SceneStaleSettleRejected]++
				}
			}
		case ConsumeDisconnect:
			if rc.Unsettled > 0 {
				s[SceneConsumeCut]++
			}
		case ConsumeDelivery:
			k := [3]int{rc.Life, rc.Worker, rc.Conn}
			m := mixed[k]
			m[min(1, len(rc.Delivery.Tenant))] = true
			if !mixed[k][0] || !mixed[k][1] {
				if m[0] && m[1] {
					s[SceneTenantAndNoTenant]++
				}
			}
			mixed[k] = m
		}
	}
	c.scenes.Add(s)
}

// countLifeConsumerScenes counts the scenes of the Consumers that the kills
// of the lives of a run on a server ends show, with the history and the
// committed entries that c checked: a delivery in a life that a kill ended,
// which was in process at the last commit of a batch of the life, before
// its deadline. The kill came after that commit, while the workers sent
// their batches.
func countLifeConsumerScenes(c *txChecker, ends lifeEnds) Scenes {
	s := Scenes{SceneKillAfterDelivery: 0}
	last := map[int]logentry.LSN{}
	for _, lsn := range c.lsns {
		if i, ok := c.commitOp[lsn]; ok && slices.Contains(ends.killed, c.ops[i].Request.Life) {
			last[c.ops[i].Request.Life] = lsn
		}
	}
	for _, rc := range c.consumes {
		at, ok := last[rc.Life]
		if rc.Kind != ConsumeDelivery || !ok {
			continue
		}
		d, ok := deliveryOf(rc.Delivery.Receipt)
		start := c.consumers.deliveries[d]
		if ok && start != nil && start.lsn <= at && (start.end == 0 || at < start.end) && c.leaderTime[at].UnixMicro() < start.f.DueAt {
			s[SceneKillAfterDelivery]++
		}
	}
	return s
}
