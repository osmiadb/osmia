package node

import (
	"context"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
)

// A commit of PURGE TENANT removes the outbox of its tenant and the records
// of the events that the tenant received, and a commit of FENCE TENANT
// stops the sends of its tenant and to it. Before such a commit, the node
// stops the sends of the tenant and to the tenant through its outboxGate,
// and waits until the sends in flight have ended, so that no send of the
// node is in flight across the commit. After the commit, it invalidates
// the groups that the sender read, and lets the sends start again.
//
// A run alone holds the token of serial of the Adjudicator from its
// snapshot to its commit, and a send in flight needs that token to remove
// the events that it delivered, so the commit of a run alone does not wait
// for the sends: it only invalidates the groups after the commit. The
// Adjudicator skips the removal of an event that the outbox no longer
// holds.

// gatedTenants returns the tenants whose sends the commit of req stops: the
// tenant of each TenantPurge, and the tenant of a FENCE TENANT.
func gatedTenants(req commitrequest.Request) []keyspace.Tenant {
	var out []keyspace.Tenant
	for _, op := range req.StreamOps {
		if p, ok := op.(commitrequest.TenantPurge); ok {
			out = append(out, keyspace.ForTenant(p.TenantTypeID, p.Tenant))
		}
	}
	if req.FenceTransition.Fence != commitrequest.NoFenceStep && req.Tenant.HasTenant() {
		out = append(out, req.Tenant)
	}
	return out
}

// quiesceOutbox stops the sends of each tenant of gatedTenants(req) and to
// it, and waits until the sends in flight have ended. The caller calls
// release once after the commit. When ctx ends first, it stops nothing and
// returns the error of ctx.
func (n *Node) quiesceOutbox(ctx context.Context, req commitrequest.Request) (release func(), err error) {
	var releases []func()
	release = func() {
		for _, r := range releases {
			r()
		}
	}
	for _, tn := range gatedTenants(req) {
		src, err := n.outboxGate.stopSource(ctx, tn)
		if err != nil {
			release()
			return nil, err
		}
		releases = append(releases, src)
		dst, err := n.outboxGate.stopDest(ctx, tn)
		if err != nil {
			release()
			return nil, err
		}
		releases = append(releases, dst)
	}
	return release, nil
}

// invalidateOutbox invalidates the groups that the sender of the node read
// when req, which got the answer ans and the error err, removed events of
// the outbox or the records of a receiver without a send, or fenced a
// tenant. An entry of Unknown can commit, so it invalidates them too.
func (n *Node) invalidateOutbox(req commitrequest.Request, ans commitrequest.Answer, err error) {
	if err == nil && (ans.Kind == commitrequest.Committed || ans.Kind == commitrequest.Unknown) && len(gatedTenants(req)) > 0 {
		n.outboxGate.invalidate()
	}
}
