package adjudicator

import (
	"fmt"
	"slices"
	"strconv"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// A TenantPurge comes before the StreamPurgeTenant operations of its PURGE
// TENANT, so that its check of the events of the tenant sees the state
// after the operations before it, and before any of its deletions. It
// removes the state of EMIT ASYNC INTO of the tenant in the order of the
// operations: an OutboxEmit after it adds an event to an empty outbox.

// purgedStreams returns the Streams and the Queues of the StreamPurgeTenant
// operations of ops for the tenant of p, each once, in increasing order. A
// request with two PURGE TENANT of one tenant has the operations of each
// Stream twice.
func purgedStreams(ops []commitrequest.StreamOp, p commitrequest.TenantPurge) []logentry.StreamID {
	var out []logentry.StreamID
	for _, op := range ops {
		if s, ok := op.(commitrequest.StreamPurgeTenant); ok && s.TenantTypeID == p.TenantTypeID && s.Tenant == p.Tenant {
			out = append(out, s.Stream)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// tenantPurge runs the TenantPurge p of a request whose StreamPurgeTenant
// operations for the tenant of p name streams. With p.RequireDrained, it
// fails with TENANT_NOT_DRAINED when the tenant has events that are not
// finished.
func (r *runCoord) tenantPurge(p commitrequest.TenantPurge, streams []logentry.StreamID) kvstage.Step[struct{}] {
	tn := keyspace.ForTenant(p.TenantTypeID, p.Tenant)
	if p.RequireDrained {
		d, ab, ok := r.tenantDrain(tn, streams).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if err := notDrained(d); err != nil {
			return kvstage.Fault[struct{}](err)
		}
	}
	if _, ab, ok := r.ob.PurgeSender(tn).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if !defectOn(defectPurgeKeepsDedup) {
		return r.ob.PurgeReceiver(tn)
	}
	return kvstage.Ready(struct{}{})
}

// notDrained returns TENANT_NOT_DRAINED for the first kind of d that has
// events, or nil when d has none.
func notDrained(d commitrequest.TenantDrain) error {
	category, n, drained := d.Undrained()
	if drained {
		return nil
	}
	//msgcheck:allow the kind of the events is one of the four values of pendingCategory
	return dberr.New(reasons.TenantNotDrained, fmt.Sprintf("the tenant has %d events of the kind %s that are not finished, so PURGE TENANT does not remove it; finish them first, or write PURGE TENANT FORCE to remove them too", n, category),
		//msgcheck:allow the kind of the events is one of the four values of pendingCategory
		dberr.Field(reasons.MetadataPendingCategory, category),
		//msgcheck:allow the number of the events is no data value
		dberr.Field(reasons.MetadataPendingCount, strconv.FormatUint(n, 10)))
}

// tenantDrain counts the events of the tenant tn that are not finished: in
// each Consumer and Queue of its tenant type, in the Streams and the Queues
// streams, and in its outbox. It reads all of them before returning Missing
// so that the next try of the request reads them at once.
func (r *runCoord) tenantDrain(tn keyspace.Tenant, streams []logentry.StreamID) kvstage.Step[commitrequest.TenantDrain] {
	var d commitrequest.TenantDrain
	var g kvstage.PreloadGather
	for _, id := range r.con.set.OfTenantType(tn.TypeID()) {
		def, found := r.con.set.Consumer(id)
		if !found {
			continue
		}
		c, step := r.con.consumerOf(id, def.Stream)
		hasC, ab, ok := kvstage.Gather(&g, step)
		if !ok {
			if ab.IsFault() {
				return ab.Into[commitrequest.TenantDrain]()
			}
			continue
		}
		if !hasC || c.sched.dropping {
			continue
		}
		t, ab, ok := kvstage.Gather(&g, r.con.ctenant(c, tn))
		if !ok {
			if ab.IsFault() {
				return ab.Into[commitrequest.TenantDrain]()
			}
			continue
		}
		if t.has {
			d.Pending += t.stats.PendingCount() + t.stats.InProcess()
			d.DLQ += t.stats.DLQCount
		}
	}
	for _, id := range streams {
		t, ab, ok := kvstage.Gather(&g, r.str.streamTenant(id, tn))
		if !ok {
			if ab.IsFault() {
				return ab.Into[commitrequest.TenantDrain]()
			}
			continue
		}
		if t.has {
			d.Scheduled += t.stats.ScheduledCount
		}
	}
	obCount, ab, ok := kvstage.Gather(&g, r.ob.SenderCount(tn))
	if !ok && ab.IsFault() {
		return ab.Into[commitrequest.TenantDrain]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[commitrequest.TenantDrain]()
	}
	d.Outbox = obCount
	return kvstage.Ready(d)
}
