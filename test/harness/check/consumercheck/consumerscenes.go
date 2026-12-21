package consumercheck

import (
	"bytes"
	"cmp"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func compareEventID(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }

// compareCEvents orders events of Consumers by their Consumers and IDs.
func compareCEvents(a, b cevent) int {
	return cmp.Or(cmp.Compare(a.consumer, b.consumer), bytes.Compare(a.id[:], b.id[:]))
}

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
	// SceneStreamSegmentCompacted is a rewrite of a segment of a Stream
	// without its deleted events, which a server process counts.
	SceneStreamSegmentCompacted = "stream_segment_compacted"
	// SceneSeekStaleSettleRejected is a settlement that failed with
	// RECEIPT_INVALID, of a delivery that the entry of a SEEK of its tenant
	// ended: the SEEK committed while the worker held the delivery.
	SceneSeekStaleSettleRejected = "consumer_seek_stale_settle_rejected"
	// SceneRedriveWhileDelivering is a REDRIVE that moved events back from
	// a DLQ while its Consumer had an event in delivery.
	SceneRedriveWhileDelivering = "consumer_redrive_while_delivering"
	// SceneRedriveRepeatedWithLimit is a REDRIVE that failed with
	// TX_TOO_LARGE in a transaction near the limit of its writes, after
	// which REDRIVEs with a LIMIT, one after another, moved the events of the
	// DLQ until one moved none.
	SceneRedriveRepeatedWithLimit = "consumer_redrive_repeated_with_limit"
	// SceneDLQCLIInterrupted is a run of osmia dlq redrive whose summary had
	// two tenants or more, that got an interrupt after its first chunk, which
	// REDRIVEd events, committed, and that sent no other chunk and ended with
	// the exit code 1, and a run of the command after it that ended with the
	// exit code 0 (test/harness/dlqcli.go).
	SceneDLQCLIInterrupted = "consumer_dlq_cli_interrupted"
	// SceneSeekBackfilled is a SEEK whose entry gave a part of the events
	// that it gives, and whose backfill gave others in later entries and
	// ended: an entry that is not a SEEK of the tenant and keeps the counts
	// of the tenant deleted the key of the tenant among the tenants whose
	// SEEK goes on.
	SceneSeekBackfilled = "consumer_seek_backfilled"
	// SceneSeekKeptOutOfStream is a SEEK after whose entry its tenant still
	// has an event that a REDRIVE moved back out of the Stream: an event
	// that INSERT INTO dead_letters() put in the DLQ.
	SceneSeekKeptOutOfStream = "consumer_seek_kept_out_of_stream"
	// SceneDLQInserted is an event that INSERT INTO dead_letters() put in
	// the DLQ of a Consumer or a Queue.
	SceneDLQInserted = "consumer_dlq_inserted"
	// SceneDLQMaxDefer is a move of an event to the DLQ because a DEFER
	// came at max_defer.
	SceneDLQMaxDefer = "consumer_dlq_max_defer"
	// SceneQueueDelivered is a delivery of an event of a Queue to a worker
	// of one of the workers that share it.
	SceneQueueDelivered = "queue_delivered"
	// SceneTenantSubscription is a delivery to a stream of Consume of one
	// tenant, which SubscribeInit.tenant names.
	SceneTenantSubscription = "consume_one_tenant"
	// SceneDeferredHoldsKey is a first delivery of an event of a tenant
	// while an event of the tenant waits deferred by a DEFER, and another
	// event of the ordering key of the deferred event waits: the deferred
	// event holds its ordering key and its place in the limit of the events
	// in process.
	SceneDeferredHoldsKey = "consumer_deferred_holds_key"
	// SceneBackoffAfterExpiry is an end of a delivery whose ack_wait passed,
	// after which the event waits for its redelivery from retry_delay_min up
	// to retry_delay_max.
	SceneBackoffAfterExpiry = "consumer_backoff_after_expiry"
	// ScenePauseHeld is a first delivery, after the RESUME of a paused
	// window, of an event that a batch emitted to the target in the window
	// (consumerpausecheck.go).
	ScenePauseHeld = "consumer_pause_held"
	// ScenePauseUnchanged is a PAUSE of a paused target or a RESUME of an
	// active one, which succeeded with changed false.
	ScenePauseUnchanged = "consumer_pause_unchanged"
	// SceneSettleWhilePaused is a lone settlement or an Extend that took
	// effect in a paused window of its target.
	SceneSettleWhilePaused = "consumer_settle_while_paused"
	// SceneRedriveWhilePaused is a REDRIVE that moved events back to its
	// target in a paused window of the target.
	SceneRedriveWhilePaused = "consumer_redrive_while_paused"
	// SceneRedeliveredAfterPause is a redelivery, after the RESUME of a
	// paused window, of an event whose delivery before came before the
	// PAUSE: the delivery ended without a settlement that took effect, as
	// its ack_wait passed, or with a NAK.
	SceneRedeliveredAfterPause = "consumer_redelivered_after_pause"
	// ScenePausedAcrossRestart is a read of the state of a target in a
	// later life of the server than the PAUSE of a window that no RESUME
	// closed: the target stayed paused through the stop or the kill of the
	// server.
	ScenePausedAcrossRestart = "consumer_paused_across_restart"
)

// ConsumerSceneNames are the scenes of the Consumers. A run of many faults
// on servers reaches each of them: a single run reaches only some of them.
var ConsumerSceneNames = []string{
	SceneRedeliveredAfterExpiry, SceneStaleSettleRejected, SceneSettleAborted, SceneDLQMaxDeliver, SceneKillAfterDelivery,
	SceneConsumeCut, SceneDLQLimitDeleted, SceneAlterWhileDelivering, SceneTenantFlood, SceneTenantAtMaxInflight,
	SceneOrderingKeyBlockedByNak, SceneOrderingKeyResumedAfterDLQ, SceneStreamSegmentCompacted,
	SceneSeekStaleSettleRejected, SceneRedriveWhileDelivering, SceneRedriveRepeatedWithLimit, SceneDLQCLIInterrupted,
	SceneSeekBackfilled, SceneSeekKeptOutOfStream, SceneDLQInserted, SceneDLQMaxDefer, SceneQueueDelivered,
	SceneTenantSubscription, SceneDeferredHoldsKey, SceneBackoffAfterExpiry,
	ScenePauseHeld, ScenePauseUnchanged, SceneSettleWhilePaused, SceneRedriveWhilePaused, SceneRedeliveredAfterPause,
	ScenePausedAcrossRestart,
}

// floodPending is the number of the events that a tenant has waiting for
// their deliveries in a flood.
const floodPending = workload.FloodEvents / 2

// countAlterScene counts SceneAlterWhileDelivering for the commit of the
// batch of operation i, when it alters a Consumer that has an event in
// delivery on a shard.
func (cc *Checker) countAlterScene(env Env, i int) {
	for _, s := range env.History.Statements[i] {
		a, ok := s.(*syntax.AlterConsumer)
		if !ok {
			continue
		}
		for _, shID := range slices.Sorted(maps.Keys(cc.shards)) {
			sh := cc.shards[shID]
			for _, g := range slices.SortedFunc(maps.Keys(sh.groups), compareCGroups) {
				if cc.names[g.consumer] != a.Name.Name.Name {
					continue
				}
				for _, eid := range slices.SortedFunc(maps.Keys(sh.groups[g].inflight), compareEventID) {
					if sh.groups[g].inflight[eid].inflight.Delivering() {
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
func (cc *Checker) countGroupScenes(env Env, shard ids.ShardID, delivered map[cgroup]int, firsts map[cgroup][]firstDelivery) {
	s := cc.shards[shard]
	for _, g := range slices.SortedFunc(maps.Keys(delivered), compareCGroups) {
		for _, o := range slices.SortedFunc(maps.Keys(s.groups), compareCGroups) {
			if o.consumer == g.consumer && o != g && len(s.groups[o].pending) >= floodPending {
				cc.scenes[SceneTenantFlood]++
				break
			}
		}
	}
	for _, g := range slices.SortedFunc(maps.Keys(firsts), compareCGroups) {
		st := s.groups[g]
		if d := cc.def(g.consumer); g.tenant.HasTenant() && d != nil && d.MaxInflightPerTenant == opt.Some(uint64(len(st.inflight))) && len(st.pending) > 0 {
			cc.scenes[SceneTenantAtMaxInflight]++
		}
	}
}

// countSeekBackfillScene counts SceneSeekBackfilled for each tenant of
// seekLeft, whose key among the tenants whose SEEK goes on the entry of stmts
// on the shard s deleted or wrote, when the entry ended the backfill of the
// last SEEK of the tenant after that backfill gave events.
func (cc *Checker) countSeekBackfillScene(env Env, s *cshard, stmts entryDLQStmts, seekLeft map[cgroup]bool) {
	for _, g := range slices.SortedFunc(maps.Keys(seekLeft), compareCGroups) {
		key, err := consumerkey.ConsumerSeekKey(g.consumer, g.tenant)
		if err != nil || s.kv[string(key)] != nil || has(stmts.seeks, g) || !s.hasStats(g) {
			continue
		}
		if owed := cc.owed[g]; owed != nil && owed.later > 0 {
			cc.scenes[SceneSeekBackfilled]++
		}
	}
}

// countMoveScenes counts the scenes of the move of the event ev of the
// tenant g on the shard from b to a, with the settlement action.
func (cc *Checker) countMoveScenes(env Env, shard ids.ShardID, g cgroup, ev cevent, b, a cstate, action string) {
	st := cc.shards[shard].groups[g]
	key, hasKey := "", false
	if b.kind == ckInflight {
		key, hasKey = b.val.inflight.Event.OrderingKey.Get()
	}
	waits := func() bool {
		if st == nil || !hasKey {
			return false
		}
		for _, eid := range slices.SortedFunc(maps.Keys(st.pending), compareEventID) {
			if st.pending[eid].event.OrderingKey == opt.Some(key) {
				return true
			}
		}
		return false
	}
	switch {
	case b.kind == ckInflight && b.val.inflight.Delivering() && a.kind == ckInflight && !a.val.inflight.Delivering():
		if action == "" {
			cc.lastExpired[ev] = true
		} else {
			delete(cc.lastExpired, ev)
		}
		if action == history.SettleNak && waits() {
			cc.scenes[SceneOrderingKeyBlockedByNak]++
		}
	case b.kind == ckInflight && !b.val.inflight.Delivering() && a.kind == ckInflight && a.val.inflight.Delivering():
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
		key, hasKey := f.OrderingKey.Get()
		if scope := (orderingScope{group: g, key: key}); hasKey && cc.resume[scope] {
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
func (cc *Checker) CountScenes(env Env) {
	s := cc.scenes
	for _, name := range []string{SceneStaleSettleRejected, SceneSettleAborted, SceneConsumeCut, SceneSeekStaleSettleRejected} {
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
	seekStale := func(receipt string) bool {
		d, ok := deliveryOf(receipt)
		if !ok {
			return false
		}
		_, ok = cc.seekEnded[d]
		return ok
	}
	receiptsOf := func(op history.Op) []string {
		var out []string
		for _, st := range op.Request.Steps() {
			for _, v := range st.Params {
				if v.String != nil {
					out = append(out, *v.String)
				}
			}
		}
		if ex, ok := op.Request.ExecuteTx(); ok {
			for _, st := range ex.Settlements {
				out = append(out, st.Receipt)
			}
		}
		return out
	}
	for i, op := range env.History.Ops {
		acts := cc.batchActs[i]
		if len(acts) == 0 {
			continue
		}
		switch {
		case op.Outcome == history.Fail && isReceiptInvalid(op.Reason):
			if slices.ContainsFunc(receiptsOf(op), stale) {
				s[SceneStaleSettleRejected]++
			}
			if slices.ContainsFunc(receiptsOf(op), seekStale) {
				s[SceneSeekStaleSettleRejected]++
			}
		case op.Outcome == history.Fail, op.Finish == history.FinishRollback:
			s[SceneSettleAborted]++
		}
	}
	for _, rc := range env.Consumes {
		switch rc.Kind {
		case history.ConsumeSettle:
			for j, a := range rc.Settle.Actions {
				if j < len(rc.Settle.Reasons) && isReceiptInvalid(rc.Settle.Reasons[j]) && stale(a.Receipt) {
					s[SceneStaleSettleRejected]++
				}
				if j < len(rc.Settle.Reasons) && isReceiptInvalid(rc.Settle.Reasons[j]) && seekStale(a.Receipt) {
					s[SceneSeekStaleSettleRejected]++
				}
			}
		case history.ConsumeDisconnect:
			if rc.Unsettled > 0 {
				s[SceneConsumeCut]++
			}
		}
	}
	s[SceneRedriveRepeatedWithLimit] += cc.redriveDrains(env)
	env.Findings.AddScenes(s)
}

// redriveDrains returns the number of the probes of the REDRIVE near the
// limit of the writes of a transaction (test/harness/consumerworker.go) that failed with
// TX_TOO_LARGE, after which the REDRIVEs with a LIMIT of the same worker in
// the same life and tenant moved events until one committed with no event.
func (cc *Checker) redriveDrains(env Env) uint64 {
	var n uint64
	for k, op := range env.History.Ops {
		if op.Request == nil {
			continue
		}
		ex, isExec := op.Request.ExecuteTx()
		pr, hasProbe := ex.Probe.Get()
		if !isExec || !hasProbe || pr != history.RedriveExecuteTxProbe() || op.Outcome != history.Fail || op.Reason != reasons.TxTooLarge.Reason() || op.ErrorLimit != "writes" {
			continue
		}
		moved := false
		for j := k + 1; j < len(env.History.Ops); j++ {
			next := env.History.Ops[j]
			if next.Worker != op.Worker || next.Request == nil || next.Request.Life != op.Request.Life || next.Request.Tenant != op.Request.Tenant || len(env.History.Statements[j]) == 0 {
				continue
			}
			r, ok := env.History.Statements[j][0].(*syntax.Redrive)
			if !ok || r.Limit == nil {
				break
			}
			if next.Outcome != history.OK || next.Response == nil || len(next.Response.Results) == 0 {
				continue
			}
			if next.Response.Results[0].ChangedCount > 0 {
				moved = true
				continue
			}
			if moved {
				n++
			}
			break
		}
	}
	return n
}

// CountLifeConsumerScenes counts the scenes of the Consumers that the kills
// of the lives of a run on a server ends show, with the history and the
// committed entries that c checked: a delivery in a life that a kill ended,
// which was in process at the last commit of a batch of the life, before
// its deadline. The kill came after that commit, while the workers sent
// their batches.
func (cc *Checker) CountLifeConsumerScenes(env Env, ends workload.LifeEnds) checkcore.Scenes {
	s := checkcore.Scenes{SceneKillAfterDelivery: 0}
	last := map[int]logentry.LSN{}
	for _, lsn := range env.History.LSNs {
		if i, ok := env.History.CommitOp[lsn]; ok && slices.Contains(ends.Killed, env.History.Ops[i].Request.Life) {
			last[env.History.Ops[i].Request.Life] = lsn
		}
	}
	for _, rc := range env.Consumes {
		at, ok := last[rc.Life]
		if rc.Kind != history.ConsumeDelivery || !ok {
			continue
		}
		d, ok := deliveryOf(rc.Delivery.Receipt)
		start := cc.deliveries[d]
		if ok && start != nil && start.lsn <= at && (start.end == 0 || at < start.end) && ids.EpochMicros(env.History.LeaderTime[at].UnixMicro()) < start.f.DueAt {
			s[SceneKillAfterDelivery]++
		}
	}
	return s
}
