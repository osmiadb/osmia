package delivery

import (
	"context"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// StreamHooks binds a detached Worker to the caller's session registry and
// connection eviction handle between authorization and attachment.
type StreamHooks struct {
	// Register registers the stream against the live auth snapshot, passing
	// fail (which terminates the worker monotonically and discards queued
	// deliveries) and recheck (which enforces target authorization on catalog
	// updates).
	Register func(fail func(error), recheck func(auth.LivePrincipal) error) (unregister func(), err error)
	// Evict cancels and expires the underlying transport stream once the first
	// terminal error is recorded on the worker.
	Evict func(error)
}

func authorizeConsume(lp auth.LivePrincipal, target authz.PrivilegeTarget, hasTenant bool, tenantType ids.TenantTypeID, tn tenant.Key) error {
	if _, err := auth.AuthorizeConsume(lp, tn); err != nil {
		return err
	}
	req := authz.RequiredPrivilege{Privilege: authz.PrivConsume, Target: target}
	if _, reqHasTenant := tn.Get(); reqHasTenant {
		req.Tenant = opt.Some(tn)
	} else if hasTenant {
		if err := auth.AuthorizePrivilege(lp, authz.RequiredPrivilege{
			Privilege: authz.PrivAnyTenant,
			Target:    authz.TenantTypeTarget(tenantType),
		}); err != nil {
			return err
		}
	}
	return auth.AuthorizePrivilege(lp, req)
}

func authorizeExtend(lp auth.LivePrincipal, kind LeaseKind, t eventTarget, tn tenant.Key) error {
	if _, err := auth.AuthorizeExtend(lp, tn); err != nil {
		return err
	}
	target, err := catalog.EventPrivilegeTarget(t.kind, t.schemaName, t.objectName)
	if err != nil {
		return err
	}
	priv := authz.PrivConsume
	if kind == LeaseScheduled {
		priv = authz.PrivEmit
	}
	req := authz.RequiredPrivilege{Privilege: priv, Target: target}
	if _, has := tn.Get(); has {
		req.Tenant = opt.Some(tn)
	}
	return auth.AuthorizePrivilege(lp, req)
}

func (s *Service) verifyLive(p authz.Principal) (auth.LivePrincipal, error) {
	snap, err := s.shards.LoadMetaAuthSnapshot()
	if err != nil {
		return auth.LivePrincipal{}, err
	}
	lp, af := auth.VerifyLiveCredential(p, s.shards.Now(), snap)
	if af != nil {
		return auth.LivePrincipal{}, af
	}
	return lp, nil
}

// SubscribeAuth attaches a worker to name for tn using cap and hooks.
// Authorization is verified against Meta's live auth snapshot strictly before
// shard resolution, Data Shard catch-up, or worker attachment.
func (s *Service) SubscribeAuth(ctx context.Context, name string, tn tenant.Key, minCatalog LSN, cap auth.ConsumeCap, hooks StreamHooks) (*Worker, error) {
	if err := cap.Check(); err != nil {
		return nil, err
	}
	return s.subscribe(ctx, name, tn, minCatalog, cap, hooks)
}
