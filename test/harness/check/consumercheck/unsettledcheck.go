package consumercheck

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// checkUnsettled checks the probes of the unsettled events (test/harness/unsettledload.go)
// and counts their scenes:
//
//   - each read of unsettled_events() that failed did not fail with
//     TX_CONFLICT, INVALID_REQUEST, or INTERNAL: a read-only request reads
//     its snapshot and conflicts with no settlement (TX-3),
//   - each row has a state, and the columns of its state: a waiting event
//     has no delivery, no deadline, and its counts at 0, an event in process
//     a delivery and a deadline, and was delivered, and is visible (EV-2,
//     EV-5),
//   - each path returns its rows in the order of its key, each once, and
//     only the rows of its condition (TX-3),
//   - the paths of one snapshot, of a read_only batch or Transaction, return
//     the same rows: the events in process and those of the ordering key
//     are those of every event (TX-3), and the link of each event gives the
//     row of the table of the link that the Transaction reads (TX-3),
//   - on one snapshot of a Queue, an ordering key has at most one event in
//     process (EV-6), the events in process stay within max_delivering_per_tenant
//     or max_delivering (EV-7), and no count passes max_deliver or max_defer,
//   - each request of refusalSteps failed with its reason, and the objectType
//     and the objectName of its rule, or its pendingCategory,
//   - after the load, the counts of each Consumer and Queue that
//     unsettled_events() gives are those of the views of the tenants, of the
//     view of the stats, and of the metrics; a Queue keeps the unsettled and
//     the scheduled events alone; and no stream of Consume, no Query, and no
//     snapshot is left open.

const (
	SceneUnsettledQueryPages       = "unsettled_query_pages"
	SceneUnsettledReadOnlyBatch    = "unsettled_read_only_batch"
	SceneUnsettledTransactionPages = "unsettled_transaction_pages"
	SceneUnsettledOrderingKey      = "unsettled_ordering_key_path"
	SceneUnsettledDeliveryState    = "unsettled_delivery_state_path"
	SceneUnsettledEventSeq         = "unsettled_event_seq_path"
	SceneUnsettledLink             = "unsettled_link_followed"
	SceneUnsettledOverlapsSettle   = "unsettled_read_overlaps_settlements"
	SceneUnsettledOverlapsAlter    = "unsettled_read_overlaps_alter"
	SceneUnsettledReconciled       = "unsettled_counts_reconciled"
)

// UnsettledSceneNames are the scenes of the probes of unsettled events,
// combined with workload.RefusalSceneNames.
var UnsettledSceneNames = slices.Concat([]string{
	SceneUnsettledQueryPages, SceneUnsettledReadOnlyBatch, SceneUnsettledTransactionPages,
	SceneUnsettledOrderingKey, SceneUnsettledDeliveryState, SceneUnsettledEventSeq, SceneUnsettledLink,
	SceneUnsettledOverlapsSettle, SceneUnsettledOverlapsAlter, SceneUnsettledReconciled,
}, workload.RefusalSceneNames)

func (cc *Checker) checkUnsettled(env Env) {
	for _, name := range UnsettledSceneNames {
		cc.scenes[name] += 0
	}
	for _, rc := range env.Consumes {
		switch {
		case rc.Kind == history.ConsumeWalk && rc.Walk != nil:
			cc.checkWalk(env, rc)
		case rc.Kind == workload.ConsumeRefusal && rc.Probe != nil:
			cc.checkRefusal(env, rc)
		case rc.Kind == history.ConsumeReconcile && rc.Reconcile != nil:
			cc.checkReconcile(env, rc)
		}
	}
}

// checkWalk checks the read of the unsettled events of the record rc.
func (cc *Checker) checkWalk(env Env, rc history.ConsumeRecord) {
	w := rc.Walk
	if w.Outcome != history.OK {
		if w.Reason == reasons.TxConflict.Reason() || w.Reason == reasons.InvalidRequest.Reason() || w.Code == workload.CodeInternal {
			env.Findings.AddViolation("TX-3", "record %d of the Consumers is a read_only read of unsettled_events(%s) with %s, which failed with %s (%s): a read of unsettled_events() reads its snapshot alone", rc.Index, w.Target, w.Method, w.Reason, w.Code)
		}
		return
	}
	t, _ := workload.UnsettledTargetOf(w.Target)
	what := fmt.Sprintf("record %d of the Consumers, a read of unsettled_events(%s) with %s", rc.Index, w.Target, w.Method)
	var all *history.WalkPath
	var visibleBefore map[uint64]bool
	visibleLoaded := false
	allowHidden := func(seq uint64) bool {
		if !env.WallClockMovedFromLife.IsSome() {
			return false
		}
		if !visibleLoaded {
			visibleBefore = cc.visibleBeforeJumpSet(env, t, w.Tenant)
			visibleLoaded = true
		}
		return visibleBefore[seq]
	}
	for i := range w.Paths {
		p := &w.Paths[i]
		cc.checkWalkPath(env, what, t, p, w.Links, w.Method != history.MethodQuery || p.Pages <= 1, allowHidden)
		if len(p.Rows) > 0 {
			cc.scenes[pathScenes[p.Path]]++
		}
		if p.Path == workload.PathEventSeq {
			all = p
		}
	}
	switch w.Method {
	case history.MethodQuery:
		if len(w.Paths) == 1 && w.Paths[0].Pages >= 2 {
			cc.scenes[SceneUnsettledQueryPages]++
		}
	case history.MethodExecuteTx:
		cc.scenes[SceneUnsettledReadOnlyBatch]++
	case history.MethodTransaction:
		if slices.ContainsFunc(w.Paths, func(p history.WalkPath) bool { return p.Pages >= 2 }) {
			cc.scenes[SceneUnsettledTransactionPages]++
		}
	}
	if all != nil && w.Method != history.MethodQuery {
		cc.checkSnapshot(env, what, t, *all, w.Paths)
		for _, r := range all.Rows {
			if r.LK != nil && w.Links != nil {
				if _, ok := w.Links[*r.LK]; ok {
					cc.scenes[SceneUnsettledLink]++
					break
				}
			}
		}
	}
	cc.countWalkOverlaps(env, rc)
}

// pathScenes are the scenes of the paths of a read that returned rows.
var pathScenes = map[string]string{
	workload.PathOrderingKey: SceneUnsettledOrderingKey, workload.PathDeliveryState: SceneUnsettledDeliveryState, workload.PathEventSeq: SceneUnsettledEventSeq,
}

// visibleBeforeJumpSet returns the sequence numbers of events of target t and
// tenant that a committed entry made visible at a date at or after their
// visible_at, so a later read of `_visible_at <= NOW()` can legitimately
// return false after the wall clock jumps backward.
func (cc *Checker) visibleBeforeJumpSet(env Env, t workload.UnsettledTarget, tenant string) map[uint64]bool {
	target := canonicalTargetName(t.Name)
	streams := map[logentry.StreamID]bool{}
	for id, name := range cc.names {
		if canonicalTargetName(name) != target {
			continue
		}
		if d := cc.defs[id]; d != nil {
			streams[logentry.StreamID(d.Stream)] = true
		}
	}
	if t.Queue {
		for sid := range env.EventSchema.StreamIDsOf(t.Name) {
			streams[sid] = true
		}
	}
	out := map[uint64]bool{}
	for ce := range env.Streams.Events() {
		if !streams[ce.Stream] {
			continue
		}
		tn, hasTn := ce.Tenant.Get()
		if (tenant == "") == hasTn || (hasTn && tn != tenant) {
			continue
		}
		if alreadyVisibleBefore(env, opt.None[logentry.LSN](), ce, true, ids.EpochMicros(ce.VisibleAt)) {
			out[ce.Seq] = true
		}
	}
	return out
}

// checkWalkPath checks the rows of the path p of the read what of the target
// t, with the rows of the table of its link that links holds, which its
// snapshot read, or nil. oneSnapshot is whether all the pages of p read one
// snapshot. allowHidden reports whether a row with Visible == false was
// already made visible before a wall-clock jump backward.
func (cc *Checker) checkWalkPath(env Env, what string, t workload.UnsettledTarget, p *history.WalkPath, links map[int64]*string, oneSnapshot bool, allowHidden func(uint64) bool) {
	seen := map[uint64]bool{}
	for k, r := range p.Rows {
		if seen[r.Seq] && p.Path == workload.PathDeliveryState && oneSnapshot {
			// The order of _due_at does not find an event that comes again
			// with a later _due_at. Each page of a Query reads a later
			// snapshot, and the event can move to a later _due_at between
			// two pages, so a Query of several pages can return it again
			// after the cursor. _seq does not change, so the other paths
			// never return an event twice.
			env.Findings.AddViolation("TX-3", "%s returned on the path %s the event %d twice", what, p.Path, r.Seq)
		}
		seen[r.Seq] = true
		if msg := unsettledRowFault(r, t, r.Visible || !allowHidden(r.Seq)); msg != "" {
			inv := "EV-2"
			if !r.Visible && !allowHidden(r.Seq) {
				inv = "EV-5"
			}
			env.Findings.AddViolation(inv, "%s returned on the path %s the event %d, which %s", what, p.Path, r.Seq, msg)
		}
		switch {
		case p.Path == workload.PathDeliveryState && r.State == workload.StatePending:
			env.Findings.AddViolation("TX-3", "%s returned on the path %s the event %d, which waits for a delivery, and the path reads the events in process", what, p.Path, r.Seq)
		case p.Path == workload.PathOrderingKey && (r.Key == nil || *r.Key != p.Key):
			env.Findings.AddViolation("TX-3", "%s returned on the path %s of the ordering key %s the event %d, of another ordering key", what, p.Path, p.Key, r.Seq)
		}
		if r.HasLink {
			want, read := (*string)(nil), true
			if r.LK != nil {
				want, read = links[*r.LK]
			}
			if read && !equalStringPtr(want, r.LinkW) {
				env.Findings.AddViolation("TX-3", "%s returned on the path %s the event %d, whose link el gives w %s, and the row of %s on the snapshot of the read has w %s", what, p.Path, r.Seq, ptrText(r.LinkW), t.LinkTable, ptrText(want))
			}
		}
		if k == 0 {
			continue
		}
		prev := p.Rows[k-1]
		if p.Path == workload.PathDeliveryState {
			if r.Due != nil && prev.Due != nil && cmp.Or(cmp.Compare(*prev.Due, *r.Due), cmp.Compare(prev.Seq, r.Seq)) >= 0 {
				env.Findings.AddViolation("TX-3", "%s returned on the path %s the event %d after the event %d, out of the order of _due_at and _seq", what, p.Path, r.Seq, prev.Seq)
			}
			continue
		}
		if prev.Seq >= r.Seq {
			env.Findings.AddViolation("TX-3", "%s returned on the path %s the event %d after the event %d, out of the order of _seq, or twice", what, p.Path, r.Seq, prev.Seq)
		}
	}
}

// unsettledRowFault returns what is wrong with the row r of the target t, or
// "". checkVisible controls whether !r.Visible is reported.
func unsettledRowFault(r history.UnsettledRow, t workload.UnsettledTarget, checkVisible bool) string {
	switch {
	case checkVisible && !r.Visible:
		return "is not visible yet"
	case r.State == workload.StatePending && (r.Delivered || r.Due != nil || r.DeliverCount != 0 || r.DeferCount != 0):
		return fmt.Sprintf("waits for a delivery, with a delivery (%v), a deadline (%v), %d deliveries, and %d DEFERs", r.Delivered, r.Due != nil, r.DeliverCount, r.DeferCount)
	case r.State == workload.StatePending:
		return ""
	case r.State != workload.StateInflight && r.State != workload.StateRetryWaiting && r.State != workload.StateDeferred:
		return fmt.Sprintf("has the state %q", r.State)
	case !r.Delivered || r.Due == nil || r.DeliverCount == 0:
		return fmt.Sprintf("is %s, with a delivery (%v), a deadline (%v), and %d deliveries", r.State, r.Delivered, r.Due != nil, r.DeliverCount)
	case r.State == workload.StateDeferred && r.DeferCount == 0:
		return "is DEFERRED with no DEFER"
	case t.Queue && (r.DeliverCount > t.MaxDeliver || r.DeferCount > t.MaxDefer):
		return fmt.Sprintf("is %s with %d deliveries and %d DEFERs, past the max_deliver %d or the max_defer %d of the Queue", r.State, r.DeliverCount, r.DeferCount, t.MaxDeliver, t.MaxDefer)
	}
	return ""
}

// checkSnapshot checks the paths of a read on one snapshot of the target t
// against every event of the read, all: the events in process and those of
// an ordering key are those of all, and on a Queue, the ordering keys and
// the limit of the events in process hold. It checks nothing when a path
// stopped before its last page.
func (cc *Checker) checkSnapshot(env Env, what string, t workload.UnsettledTarget, all history.WalkPath, paths []history.WalkPath) {
	if slices.ContainsFunc(paths, func(p history.WalkPath) bool { return p.Truncated }) {
		// A path that stopped before its last page holds only some of the
		// rows of its snapshot.
		return
	}
	for _, p := range paths {
		var keep func(history.UnsettledRow) bool
		switch p.Path {
		case workload.PathDeliveryState:
			keep = func(r history.UnsettledRow) bool { return r.State != workload.StatePending }
		case workload.PathOrderingKey:
			keep = func(r history.UnsettledRow) bool { return r.Key != nil && *r.Key == p.Key }
		default:
			continue
		}
		want := map[uint64]history.UnsettledRow{}
		for _, r := range all.Rows {
			if keep(r) {
				want[r.Seq] = r
			}
		}
		got := map[uint64]history.UnsettledRow{}
		for _, r := range p.Rows {
			got[r.Seq] = r
		}
		for _, seq := range slices.Sorted(maps.Keys(want)) {
			if g, ok := got[seq]; !ok || !sameUnsettled(g, want[seq]) {
				env.Findings.AddViolation("TX-3", "%s returned on one snapshot the event %d on the path %s as %s, and on the path %s as %s", what, seq, workload.PathEventSeq, unsettledText(want[seq]), p.Path, unsettledText(g))
			}
		}
		for _, seq := range slices.Sorted(maps.Keys(got)) {
			if _, ok := want[seq]; !ok {
				env.Findings.AddViolation("TX-3", "%s returned on one snapshot the event %d on the path %s, and not on the path %s", what, seq, p.Path, workload.PathEventSeq)
			}
		}
	}
	if !t.Queue {
		return
	}
	held := map[string]uint64{}
	inProcess := uint64(0)
	for _, r := range all.Rows {
		if r.State == workload.StatePending {
			continue
		}
		inProcess++
		if r.Key != nil {
			if held[*r.Key] > 0 {
				env.Findings.AddViolation("EV-6", "%s returned on one snapshot the event %d in process, and another event of its ordering key %s in process", what, r.Seq, *r.Key)
			}
			held[*r.Key]++
		}
	}
	if inProcess > t.MaxInflight {
		env.Findings.AddViolation("EV-7", "%s returned on one snapshot %d events in process, and the Queue has %d at most", what, inProcess, t.MaxInflight)
	}
}

// countWalkOverlaps counts the scenes of the read of rc that overlaps a
// delivery or a settlement of a worker of the Consumers, and a request with
// ALTER STREAM or ALTER QUEUE.
func (cc *Checker) countWalkOverlaps(env Env, rc history.ConsumeRecord) {
	start, end := rc.Walk.Start, rc.At
	for _, o := range env.Consumes {
		if o.Worker != rc.Worker && o.At > start && o.At <= end && (o.Kind == history.ConsumeDelivery || o.Kind == history.ConsumeSettle) {
			cc.scenes[SceneUnsettledOverlapsSettle]++
			break
		}
	}
	for i, op := range env.History.Ops {
		if op.Invoked >= end || op.Ended >= 0 && op.Ended < start {
			continue
		}
		if slices.ContainsFunc(env.History.Statements[i], func(s syntax.Statement) bool {
			switch s.(type) {
			case *syntax.AlterStream, *syntax.AlterQueue:
				return true
			}
			return false
		}) {
			cc.scenes[SceneUnsettledOverlapsAlter]++
			return
		}
	}
}

// checkRefusal checks the answer of the request of refusalSteps of the
// record rc: it failed with its reason, and with the objectType and the
// objectName of its rule, or the pendingCategory, when the request names
// them.
func (cc *Checker) checkRefusal(env Env, rc history.ConsumeRecord) {
	p := rc.Probe
	if p.Outcome == history.Unknown {
		return
	}
	if p.Reason == reasons.SnapshotExpired.Reason() && canProbeExpire(env, rc) {
		return
	}
	inv := workload.RefusalInvariant[p.Step]
	switch {
	case p.Outcome == history.OK:
		env.Findings.AddViolation(inv, "record %d of the Consumers is the request %s, which succeeded, and the server refuses it with %s", rc.Index, p.Step, p.Want)
	case p.Reason != p.Want:
		env.Findings.AddViolation(inv, "record %d of the Consumers is the request %s, which failed with %s, and the server refuses it with %s", rc.Index, p.Step, p.Reason, p.Want)
	case p.WantType != "" && (p.ObjectType != p.WantType || p.ObjectName != p.WantName):
		env.Findings.AddViolation(inv, "record %d of the Consumers is the request %s, which failed with %s on the %s %s, and the rule is of the %s %s", rc.Index, p.Step, p.Reason, p.ObjectType, p.ObjectName, p.WantType, p.WantName)
	case p.WantCategory != "" && p.Category != p.WantCategory:
		env.Findings.AddViolation(inv, "record %d of the Consumers is the request %s, which failed with %s and the pendingCategory %q, and the tenant has events of the category %q first", rc.Index, p.Step, p.Reason, p.Category, p.WantCategory)
	default:
		cc.scenes[p.Step]++
	}
}

// checkReconcile checks the counts of the unsettled events of a target after
// the load, of the record rc.
func (cc *Checker) checkReconcile(env Env, rc history.ConsumeRecord) {
	r := rc.Reconcile
	what := fmt.Sprintf("record %d of the Consumers, the counts of the unsettled events of %s after the load", rc.Index, r.Target)
	if g := r.Server; g != (history.ServerGauges{}) {
		env.Findings.AddViolation("", "%s: the server has %v streams of Consume, %v running Queries and transactions, and a snapshot of %v seconds open, and no client has one open", what, g.ConsumeStreams, g.Queries, g.OldestSnapshotS)
	}
	if r.Workers != 0 || r.MetricWorkers != 0 {
		env.Findings.AddViolation("", "%s: the view of the stats has %d workers, and the metrics %d, and no client has a stream of Consume open", what, r.Workers, r.MetricWorkers)
	}
	if !r.Quiet {
		return
	}
	var sum history.DeliveryCounts
	for _, tn := range slices.Sorted(maps.Keys(r.Unsettled)) {
		sum.Add(r.Unsettled[tn])
	}
	if !r.Global {
		tenants := map[string]bool{}
		for _, tn := range slices.Sorted(maps.Keys(r.Unsettled)) {
			tenants[tn] = true
		}
		for _, tn := range slices.Sorted(maps.Keys(r.Tenants)) {
			tenants[tn] = true
		}
		for _, tn := range slices.Sorted(maps.Keys(tenants)) {
			if u, v := r.Unsettled[tn], r.Tenants[tn]; u != v {
				env.Findings.AddViolation("EV-2", "%s: the tenant %s has the counts %+v in unsettled_events(), and %+v in system.%s", what, tn, u, v, tenantsView(r))
			}
		}
	}
	if sum != r.Stats {
		env.Findings.AddViolation("EV-2", "%s: unsettled_events() gives the counts %+v, and system.%s %+v", what, sum, statsView(r), r.Stats)
	}
	if sum != r.Metrics {
		env.Findings.AddViolation("EV-2", "%s: unsettled_events() gives the counts %+v, and the metrics %+v", what, sum, r.Metrics)
	}
	if r.Queue && r.Buffer != sum.Total()+r.Scheduled {
		env.Findings.AddViolation("EV-9", "%s: the Queue keeps %d events (osmia_buffer_events), and has %d unsettled and %d scheduled events: an ACK or a move to the DLQ reclaims an event at once", what, r.Buffer, sum.Total(), r.Scheduled)
	}
	cc.scenes[SceneUnsettledReconciled]++
}

// tenantsView and statsView return the names of the views of the tenants
// and of the stats of the target of r.
func tenantsView(r *history.ReconcileRecord) string { return viewOf(r) + "_tenants" }
func statsView(r *history.ReconcileRecord) string   { return viewOf(r) + "_stats" }

func viewOf(r *history.ReconcileRecord) string {
	if r.Queue {
		return "queue"
	}
	return "consumer"
}

// unsettledText returns the values of r.
func unsettledText(r history.UnsettledRow) string {
	i64 := func(p *int64) string {
		if p == nil {
			return "NULL"
		}
		return fmt.Sprint(*p)
	}
	return fmt.Sprintf("{_seq %d, _state %s, _ordering_key %s, delivered %v, _due_at %s, _deliver_count %d, _defer_count %d, _redrive_count %d, visible %v, lk %s, el.w %s}",
		r.Seq, r.State, ptrText(r.Key), r.Delivered, i64(r.Due), r.DeliverCount, r.DeferCount, r.RedriveCount, r.Visible, i64(r.LK), ptrText(r.LinkW))
}

// sameUnsettled reports whether r and o hold the same values.
func sameUnsettled(r, o history.UnsettledRow) bool {
	eq64 := func(a, b *int64) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }
	x, y := r, o
	x.Key, x.Due, x.LK, x.LinkW, y.Key, y.Due, y.LK, y.LinkW = nil, nil, nil, nil, nil, nil, nil, nil
	return x == y && equalStringPtr(r.Key, o.Key) && eq64(r.Due, o.Due) && eq64(r.LK, o.LK) && equalStringPtr(r.LinkW, o.LinkW)
}

// equalStringPtr reports whether a and b are both nil, or hold the same
// text.
func equalStringPtr(a, b *string) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

// ptrText returns the text of p, or NULL.
func ptrText(p *string) string {
	if p == nil {
		return "NULL"
	}
	return fmt.Sprintf("%q", *p)
}
