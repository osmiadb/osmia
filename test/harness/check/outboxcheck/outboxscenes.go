package outboxcheck

import (
	"bytes"
	"cmp"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func compareTenant(a, b keyspace.Tenant) int {
	ia, ha := a.ID()
	ib, hb := b.ID()
	if ha != hb {
		if !ha {
			return -1
		}
		return 1
	}
	return cmp.Or(cmp.Compare(a.TypeID(), b.TypeID()), strings.Compare(ia, ib))
}

func compareOutboxGroupID(a, b outboxGroupID) int {
	return cmp.Or(cmp.Compare(a.kind, b.kind), cmp.Compare(a.hour, b.hour), compareTenant(a.tenant, b.tenant))
}

// The scenes of the events of EMIT ASYNC INTO. The checks of the outbox
// count them on the committed entries and on the requests of the history,
// and the drive of a run of the outboxes counts those that need what the
// server shows while it runs (test/harness/outboxload.go).
const (
	// SceneOutboxAcrossTypes is a store of an event whose sender and
	// receiver are tenants of two tenant types, SceneOutboxFromGlobal one
	// whose sender is the Global Shard and whose receiver is a tenant, and
	// SceneOutboxToGlobal one whose sender is a tenant and whose target is
	// a global Stream or Queue.
	SceneOutboxAcrossTypes = "outbox_stored_across_tenant_types"
	SceneOutboxFromGlobal  = "outbox_stored_from_global"
	SceneOutboxToGlobal    = "outbox_stored_to_global"
	// SceneOutboxFanOut is a committed EMIT ASYNC INTO with FROM a table
	// whose events go to two receivers or more.
	SceneOutboxFanOut = "outbox_from_table_fan_out"
	// SceneOutboxPausedGroup is a group of events (sender, receiver,
	// target) of which two events or more were emitted while PAUSE OUTBOX
	// held the outbox, and were stored after RESUME OUTBOX.
	SceneOutboxPausedGroup = "outbox_paused_group_stored_after_resume"
	// SceneOutboxRolledBack is a Transaction with EMIT ASYNC INTO that its
	// client ended with RollbackTx.
	SceneOutboxRolledBack = "outbox_emit_rolled_back"
	// SceneOutboxCommitSteps is a committed Transaction whose CommitTx.steps
	// settle a delivery and emit with EMIT ASYNC INTO.
	SceneOutboxCommitSteps = "outbox_emit_in_commit_steps_with_settlement"
	// SceneOutboxFenceHeld is a group whose receiver is fenced that waits in
	// the outbox of its sender while the groups of the same sender to other
	// receivers are stored, and SceneOutboxFullHeld one whose target has no
	// room within max_size_per_tenant for its receiver. The drive counts
	// them from system.outbox.
	SceneOutboxFenceHeld = "outbox_fenced_receiver_held_others_stored"
	SceneOutboxFullHeld  = "outbox_full_target_held_others_stored"
	// SceneOutboxGroupCapped is a group whose receiver is fenced that
	// reached the limit of its bytes, with TENANT_QUOTA_EXCEEDED, and waits
	// while the events of the same sender to another receiver are stored.
	// SceneOutboxSenderCapped is an EMIT ASYNC INTO of a sender tenant into
	// a group with no event that failed with TENANT_QUOTA_EXCEEDED at the
	// limit of the sender, and SceneOutboxGlobalCapped one of the Global
	// Shard that failed with BUFFER_FULL. The drive counts them.
	SceneOutboxGroupCapped  = "outbox_group_capped_others_stored"
	SceneOutboxSenderCapped = "outbox_sender_tenant_capped"
	SceneOutboxGlobalCapped = "outbox_global_shard_capped"
	// SceneOutboxAlteredWhileWaiting is an ALTER STREAM that adds a column
	// to the target of a group that waits, whose events are stored after
	// it. The drive counts it.
	SceneOutboxAlteredWhileWaiting = "outbox_altered_target_while_waiting"
	// The scenes of the statements of Control that succeeded and changed
	// the state: a PAUSE OUTBOX, and a DROP OUTBOX FROM a tenant, TO a
	// tenant, FROM or TO GLOBAL, and with ON, that discarded events.
	// SceneOutboxControlUnchanged is a PAUSE OUTBOX or a RESUME OUTBOX
	// that found the state that it asks for.
	SceneOutboxPaused           = "outbox_paused"
	SceneOutboxControlUnchanged = "outbox_control_unchanged"
	SceneOutboxDropFromTenant   = "outbox_drop_from_tenant"
	SceneOutboxDropToTenant     = "outbox_drop_to_tenant"
	SceneOutboxDropGlobal       = "outbox_drop_global"
	SceneOutboxDropOn           = "outbox_drop_on_target"
	// SceneOutboxTargetDropped is an event that its sender discarded
	// because DROP STREAM dropped its target, and SceneOutboxPurgeForce one
	// that a PURGE TENANT FORCE of its sender discarded.
	SceneOutboxTargetDropped = "outbox_discarded_target_dropped"
	SceneOutboxPurgeForce    = "outbox_discarded_by_purge_force"
	// SceneOutboxPurgeDrained is a committed PURGE TENANT without FORCE of a
	// tenant that sent events with EMIT ASYNC INTO before it.
	SceneOutboxPurgeDrained = "outbox_purge_after_drain"
	// SceneOutboxStoredAfterPurge is a store of an event by a receiver after
	// a PURGE TENANT of the receiver.
	SceneOutboxStoredAfterPurge = "outbox_stored_after_receiver_purge"
	// SceneOutboxRetiredSwept is a retired record of a store that a sweep
	// deleted, and SceneOutboxPayloadSwept a payload of a removed event
	// that a sweep deleted. SceneOutboxSettled is a run whose history says
	// when the background work of the node had ended, after which the
	// checks of the sweeps ran.
	SceneOutboxRetiredSwept = "outbox_retired_record_swept"
	SceneOutboxPayloadSwept = "outbox_payload_swept"
	SceneOutboxSettled      = "outbox_sweeps_settled"
	// SceneSkipAsyncEventRows is a committed EMIT ASYNC INTO with ON ROW
	// ERROR SKIP and RETURNING that returned a row and skipped another.
	SceneSkipAsyncEventRows = "skip_async_event_rows_returned_and_skipped"
	// SceneOutboxRedeliveredAfterKill is an event that a receiver stored
	// in a life of a server that a kill ended, and whose sender removed it
	// as stored in a later life: the sender sent it again after the
	// restart, and the receiver did not store it twice.
	SceneOutboxRedeliveredAfterKill = "outbox_redelivered_after_kill"
	// SceneOutboxClockBack is a committed EMIT ASYNC INTO whose commit time
	// is after the clock of the server, which a jump moved back before the
	// leader time. The drive counts it.
	SceneOutboxClockBack = "outbox_emitted_while_clock_back"
)

// OutboxSceneNames are the scenes of the events of EMIT ASYNC INTO that the
// runs of the outboxes reach (test/harness/outboxload.go).
var OutboxSceneNames = []string{
	SceneOutboxAcrossTypes, SceneOutboxFromGlobal, SceneOutboxToGlobal, SceneOutboxFanOut, SceneOutboxPausedGroup,
	SceneOutboxRolledBack, SceneOutboxCommitSteps, SceneOutboxFenceHeld, SceneOutboxFullHeld, SceneOutboxAlteredWhileWaiting,
	SceneOutboxGroupCapped, SceneOutboxSenderCapped, SceneOutboxGlobalCapped,
	SceneOutboxPaused, SceneOutboxControlUnchanged, SceneOutboxDropFromTenant, SceneOutboxDropToTenant, SceneOutboxDropGlobal, SceneOutboxDropOn,
	SceneOutboxTargetDropped, SceneOutboxPurgeForce, SceneOutboxPurgeDrained, SceneOutboxStoredAfterPurge,
	SceneOutboxRetiredSwept, SceneOutboxPayloadSwept, SceneOutboxSettled, SceneSkipAsyncEventRows,
}

// ConsumeOutboxSettled is the kind of a record of the Consumers that says
// that the background work of the node had ended when the client recorded
// it: a pass of the upkeep of the outboxes whose end read the clock after
// its last move before the batch before the record left no work before a
// later time of the clock. The clock stood still from that move to the
// record, and the commit time of that batch is the time settled of the
// checks of the sweeps (outboxChecker).
const ConsumeOutboxSettled = "outbox_settled"

// The actions of the statements of the outbox that a client sends with
// Control.
const (
	ActionPauseOutbox  = "PAUSE"
	ActionResumeOutbox = "RESUME"
	ActionDropOutbox   = "DROP"
)

// usesOutbox reports whether the history of c holds a request of the
// outbox: a statement EMIT ASYNC INTO, or a statement of the outbox that a
// client sent with Control. The checks of the outbox read the entries only
// of such a run.
func UsesOutbox(h *checkcore.HistoryIndex, consumes []history.ConsumeRecord) bool {
	for _, stmts := range h.Statements {
		if slices.ContainsFunc(stmts, isAsyncEmit) {
			return true
		}
	}
	return slices.ContainsFunc(consumes, func(rc history.ConsumeRecord) bool {
		return rc.Control != nil && rc.Control.Kind == workload.KindOutbox
	})
}

// isAsyncEmit reports whether s is an EMIT ASYNC INTO.
func isAsyncEmit(s syntax.Statement) bool {
	e, ok := s.(*syntax.Emit)
	return ok && e.Async
}

// applyOutbox applies the committed entry at lsn, whose changes are ch, of
// the batch of operation batch, or -1, to the checks of the outbox.
func (o *Checker) Apply(h *checkcore.HistoryIndex, lsn logentry.LSN, batch int, ch ApplyChanges) error {
	var purges []outboxPurge
	if batch >= 0 {
		for _, s := range h.Statements[batch] {
			if p, ok := s.(*syntax.PurgeTenant); ok {
				tn, _ := h.Ops[batch].Request.Tenant.Get()
				purges = append(purges, outboxPurge{tenant: sqlmodel.TenantKeyspace(tn), force: p.Force})
			}
		}
	}
	return o.apply(outboxEntryOf(lsn, h.ShardOf[lsn], ids.EpochMicros(h.LeaderTime[lsn].UnixMicro()), ch, purges))
}

// finishOutbox runs the checks of the outbox that need every entry, with the
// DROP OUTBOX statements and the time settled of the history.
func (o *Checker) Finish(h *checkcore.HistoryIndex, schema checkcore.EventSchemaView, f *checkcore.Findings, consumes []history.ConsumeRecord) {
	o.drops = outboxDrops(h, schema, consumes)
	o.settled = outboxSettled(h, consumes)
	for _, v := range o.finish() {
		f.AddRawViolation(v)
	}
	o.checkDropCounts(h, schema, f, consumes)
	o.countOutboxScenes(h, schema, f, consumes)
}

// commitTimes returns the commit times of the entries of the operations of
// c that ended before the event at of the history (before), and the
// earliest of those of the operations that started at or after the event
// after (after), or 0 for none. Every shard of a node takes its commit
// times from one clock, so a statement that ran between the two events
// committed at times after before and before after.
func commitTimes(h *checkcore.HistoryIndex, at, from int) (before, after int64) {
	for i, op := range h.Ops {
		for _, lsn := range h.Committed[i] {
			t := h.LeaderTime[lsn].UnixMicro()
			if op.Ended >= 0 && op.Ended < at {
				before = max(before, t)
			}
			if op.Invoked >= from && (after == 0 || t < after) {
				after = t
			}
		}
	}
	return before, after
}

// dropScope is what a DROP OUTBOX names: whether it is TO, the tenant of
// TENANT, or no tenant for GLOBAL, and its target with ON, or "".
type dropScope struct {
	to     bool
	tenant keyspace.Tenant
	on     string
}

// parseDropOutbox returns the scope of the DROP OUTBOX sql, and false for
// another statement, or for a tenant that is not a constant text.
func parseDropOutbox(sql string) (dropScope, bool) {
	p, err := syntax.Parse(sql)
	if err != nil {
		return dropScope{}, false
	}
	d, ok := p.Statement.(*syntax.DropOutbox)
	if !ok {
		return dropScope{}, false
	}
	scope := dropScope{to: d.To, tenant: keyspace.NoTenant()}
	if d.TenantType != nil {
		lit, ok := d.Tenant.(*syntax.Literal)
		if !ok || lit.Kind != syntax.LiteralString {
			return dropScope{}, false
		}
		ref := lit.Text.Raw()
		if name := d.TenantType.Name.Name; name != sqlmodel.TenantTypeName {
			ref = name + sqlmodel.TenantRefSep + ref
		}
		scope.tenant = sqlmodel.TenantKeyspace(ref)
	}
	if d.On != nil {
		scope.on = d.On.Name.Name
	}
	return scope, true
}

// outboxDrops returns the DROP OUTBOX statements of the history that did
// not fail, with the commit times that hold each: from the last commit of
// a request that ended before it started, up to the first commit of a
// request that started after its answer, or with no end when its outcome
// is unknown. A DROP OUTBOX with ON gives one drop of each object that had
// its name.
func outboxDrops(h *checkcore.HistoryIndex, schema checkcore.EventSchemaView, consumes []history.ConsumeRecord) []Drop {
	var out []Drop
	for _, rc := range consumes {
		r := rc.Control
		if r == nil || r.Kind != workload.KindOutbox || r.Action != ActionDropOutbox || r.Outcome == history.Fail {
			continue
		}
		scope, ok := parseDropOutbox(r.SQL)
		if !ok {
			continue
		}
		start, end := commitTimes(h, r.Invoked, rc.At)
		if r.Outcome != history.OK {
			end = 0
		}
		d := Drop{to: scope.to, tenant: scope.tenant, start: start, end: end}
		if scope.on == "" {
			out = append(out, d)
			continue
		}
		for _, id := range slices.Sorted(schema.StreamIDsOf(scope.on)) {
			d.target = id
			out = append(out, d)
		}
	}
	return out
}

// outboxSettled returns the time settled of the checks of the sweeps: the
// commit time of the batch before the last record of the Consumers of the
// kind ConsumeOutboxSettled, or 0 for none.
func outboxSettled(h *checkcore.HistoryIndex, consumes []history.ConsumeRecord) int64 {
	var settled int64
	for _, rc := range consumes {
		if rc.Kind == ConsumeOutboxSettled {
			before, _ := commitTimes(h, rc.At, rc.At)
			settled = before
		}
	}
	return settled
}

// checkDropCounts checks the count of each DROP OUTBOX that succeeded,
// whose end the history gives: the events that the drop discarded, which
// the senders removed in its window and in its scope without a store of
// them that they acknowledged, and whose removal neither a PURGE TENANT
// nor the drop of their target explains.
func (o *Checker) checkDropCounts(h *checkcore.HistoryIndex, schema checkcore.EventSchemaView, f *checkcore.Findings, consumes []history.ConsumeRecord) {
	for _, rc := range consumes {
		r := rc.Control
		if r == nil || r.Kind != workload.KindOutbox || r.Action != ActionDropOutbox || r.Outcome != history.OK {
			continue
		}
		scope, ok := parseDropOutbox(r.SQL)
		if !ok {
			continue
		}
		start, end := commitTimes(h, r.Invoked, rc.At)
		if end == 0 {
			continue
		}
		stored := o.storedIDs()
		var n uint64
		for _, id := range slices.SortedFunc(maps.Keys(o.events), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
			ev := o.events[id]
			rm := ev.removal
			if rm == nil || rm.acked && stored[id] || rm.purge != nil || rm.at < ids.EpochMicros(start) || rm.at > ids.EpochMicros(end) {
				continue
			}
			if at, ok := o.dropped[ev.g.Target]; ok && at <= rm.at {
				continue
			}
			party := ev.g.Src
			if scope.to {
				party = ev.g.Dst
			}
			if party != scope.tenant || scope.on != "" && streamName(schema, logentry.StreamID(ev.g.Target)) != scope.on {
				continue
			}
			n++
		}
		if n != r.Count || r.Changed != (n > 0) {
			f.AddViolation("EV-11", "record %d of the Consumers is the statement %q, which discarded %d events with changed %t, and the senders removed %d events of its scope while it ran", rc.Index, r.SQL, r.Count, r.Changed, n)
		}
	}
}

// storedIDs returns the IDs of the events that a receiver stored.
func (o *Checker) storedIDs() map[[16]byte]bool {
	out := make(map[[16]byte]bool, len(o.stores))
	for _, st := range o.stores {
		out[st.event.EventID] = true
	}
	return out
}

// countOutboxScenes counts the scenes of the outbox that the entries and
// the history show (OutboxSceneNames), but those of the drive.
func (o *Checker) countOutboxScenes(h *checkcore.HistoryIndex, schema checkcore.EventSchemaView, f *checkcore.Findings, consumes []history.ConsumeRecord) {
	s := checkcore.Scenes{}
	type group struct {
		g      outboxkey.OutboxGroup
		resets int
	}
	paused := map[group]int{}
	for _, st := range o.stores {
		ev := o.events[st.event.EventID]
		if ev == nil {
			continue
		}
		src, dst := ev.g.Src, ev.g.Dst
		switch {
		case !src.HasTenant() && dst.HasTenant():
			s[SceneOutboxFromGlobal]++
		case src.HasTenant() && !dst.HasTenant():
			s[SceneOutboxToGlobal]++
		case src.HasTenant() && src.TypeID() != dst.TypeID():
			s[SceneOutboxAcrossTypes]++
		}
		if st.resets > 0 {
			s[SceneOutboxStoredAfterPurge]++
		}
		if ev.whilePaused {
			paused[group{ev.g, st.resets}]++
		}
	}
	for _, pg := range slices.SortedFunc(maps.Keys(paused), func(a, b group) int {
		return cmp.Or(compareTenant(a.g.Src, b.g.Src), compareTenant(a.g.Dst, b.g.Dst), cmp.Compare(a.g.Target, b.g.Target), cmp.Compare(a.resets, b.resets))
	}) {
		if paused[pg] >= 2 {
			s[SceneOutboxPausedGroup]++
		}
	}
	stored := o.storedIDs()
	for _, id := range slices.SortedFunc(maps.Keys(o.events), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
		ev := o.events[id]
		if ev.payloadGone > 0 && ev.removal != nil {
			s[SceneOutboxPayloadSwept]++
		}
		r := ev.removal
		switch {
		case r == nil || r.acked && stored[id]:
		case r.purge != nil && r.purge.force:
			s[SceneOutboxPurgeForce]++
		case o.discardedByTarget(ev):
			s[SceneOutboxTargetDropped]++
		}
	}
	for _, k := range slices.Sorted(maps.Keys(o.retired)) {
		if r := o.retired[k]; r.gone > 0 && !r.purged {
			s[SceneOutboxRetiredSwept]++
		}
	}
	if o.settled > 0 {
		s[SceneOutboxSettled]++
	}
	o.countOutboxRequests(h, consumes, s)
	for _, name := range OutboxSceneNames {
		s[name] += 0
	}
	f.AddScenes(s)
}

// countOutboxRequests counts in s the scenes of the outbox of the requests
// of the history and of the statements of Control.
func (o *Checker) countOutboxRequests(h *checkcore.HistoryIndex, consumes []history.ConsumeRecord, s checkcore.Scenes) {
	senders := map[string]bool{}
	for i, op := range h.Ops {
		stmts := h.Statements[i]
		if op.Request == nil || !slices.ContainsFunc(stmts, isAsyncEmit) && !slices.ContainsFunc(stmts, isPurge) {
			continue
		}
		if op.Finish == history.FinishRollback {
			if slices.ContainsFunc(stmts, isAsyncEmit) {
				s[SceneOutboxRolledBack]++
			}
			continue
		}
		if len(h.Committed[i]) == 0 {
			continue
		}
		tn, _ := op.Request.Tenant.Get()
		if slices.ContainsFunc(stmts, func(st syntax.Statement) bool { p, ok := st.(*syntax.PurgeTenant); return ok && !p.Force }) && senders[tn] {
			s[SceneOutboxPurgeDrained]++
		}
		if slices.ContainsFunc(stmts, isAsyncEmit) {
			senders[tn] = true
		}
		if txBody, ok := op.Request.Transaction(); ok && txBody.CommitSteps > 0 && txBody.CommitSteps <= len(stmts) {
			last := stmts[len(stmts)-txBody.CommitSteps:]
			if slices.ContainsFunc(last, isAsyncEmit) && slices.ContainsFunc(last, func(st syntax.Statement) bool { _, ok := st.(*syntax.Settle); return ok }) {
				s[SceneOutboxCommitSteps]++
			}
		}
		if o.fannedOut(h, i) {
			s[SceneOutboxFanOut]++
		}
	}
	for _, rc := range consumes {
		r := rc.Control
		if r == nil || r.Kind != workload.KindOutbox || r.Outcome != history.OK {
			continue
		}
		switch {
		case !r.Changed && r.Action != ActionDropOutbox:
			s[SceneOutboxControlUnchanged]++
		case r.Action == ActionPauseOutbox:
			s[SceneOutboxPaused]++
		case r.Action == ActionDropOutbox && r.Count > 0:
			scope, ok := parseDropOutbox(r.SQL)
			switch {
			case !ok:
			case !scope.tenant.HasTenant():
				s[SceneOutboxDropGlobal]++
			case scope.to:
				s[SceneOutboxDropToTenant]++
			default:
				s[SceneOutboxDropFromTenant]++
			}
			if ok && scope.on != "" {
				s[SceneOutboxDropOn]++
			}
		}
	}
}

// isPurge reports whether s is a PURGE TENANT.
func isPurge(s syntax.Statement) bool {
	_, ok := s.(*syntax.PurgeTenant)
	return ok
}

// fannedOut reports whether a committed entry of operation i emitted
// events with an EMIT ASYNC INTO with FROM a table to two receivers or
// more.
func (o *Checker) fannedOut(h *checkcore.HistoryIndex, i int) bool {
	if !slices.ContainsFunc(h.Statements[i], func(s syntax.Statement) bool {
		e, ok := s.(*syntax.Emit)
		return ok && e.Async && e.From != nil
	}) {
		return false
	}
	dsts := map[keyspace.Tenant]bool{}
	for _, id := range slices.SortedFunc(maps.Keys(o.events), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
		ev := o.events[id]
		if slices.Contains(h.Committed[i], ev.lsn) {
			dsts[ev.g.Dst] = true
		}
	}
	return len(dsts) >= 2
}

// CountOutboxKillScenes counts SceneOutboxRedeliveredAfterKill in the run
// that o checked, whose lives ended as ends says: an event that a receiver
// stored before the start of a life after a kill, and that its sender
// removed as stored after that start.
func (o *Checker) CountOutboxKillScenes(ends workload.LifeEnds) checkcore.Scenes {
	s := checkcore.Scenes{SceneOutboxRedeliveredAfterKill: 0}
	if o == nil {
		return s
	}
	for _, life := range ends.Killed {
		if life+1 >= len(ends.Starts) || ends.Starts[life+1].IsZero() {
			continue
		}
		start := ends.Starts[life+1].UnixMicro()
		for _, st := range o.stores {
			ev := o.events[st.event.EventID]
			if ev != nil && ev.removal != nil && ev.removal.acked && st.at < ids.EpochMicros(start) && ev.removal.at >= ids.EpochMicros(start) {
				s[SceneOutboxRedeliveredAfterKill]++
			}
		}
	}
	return s
}

func streamName(schema checkcore.EventSchemaView, id logentry.StreamID) string {
	name, _ := schema.StreamName(id)
	return name
}
