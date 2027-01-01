package delivery

import (
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func requireUnboundForGlobal(lp auth.LivePrincipal, hasTenant bool) error {
	if !hasTenant && !lp.Principal().Scope().IsUnbound() {
		return dberr.NewMsg(reasons.PermissionDenied, dberr.Const("tenant-scoped credential cannot perform this operation"))
	}
	return nil
}

// StreamBinding is the sealed binding passed to Service.Subscribe. Its zero
// value fails closed with INTERNAL.
//
//sumtype:decl
type StreamBinding interface {
	streamBinding()
}

type loopbackBinding struct {
	evict func(error)
}

func (loopbackBinding) streamBinding() {}

type registeredBinding struct {
	register func(fail func(error), recheck func(auth.LivePrincipal) error) (unregister func(), err error)
	evict    func(error)
}

func (registeredBinding) streamBinding() {}

// LoopbackBinding returns a binding for unauthenticated loopback and internal
// subscriptions. evict is required; passing nil fails closed with INTERNAL.
// Passing it with an authenticated cap or while AuthEnabled is true fails
// closed with INTERNAL.
func LoopbackBinding(evict func(error)) StreamBinding { return loopbackBinding{evict: evict} }

// RegisteredBinding returns a binding for authenticated subscriptions. Both
// register and evict are required; passing nil for either or pairing it with a
// loopback cap fails closed with INTERNAL.
func RegisteredBinding(
	register func(fail func(error), recheck func(auth.LivePrincipal) error) (unregister func(), err error),
	evict func(error),
) StreamBinding {
	return registeredBinding{register: register, evict: evict}
}

type resolvedBinding struct {
	register func(fail func(error), recheck func(auth.LivePrincipal) error) (unregister func(), err error)
	evict    func(error)
}

func resolveBinding(isLoopback, authEnabled bool, binding StreamBinding) (resolvedBinding, error) {
	if isLoopback && authEnabled {
		return resolvedBinding{}, dberr.Internal(errors.New("loopback ConsumeCap used while authentication is enabled"))
	}
	if binding == nil {
		return resolvedBinding{}, dberr.Internal(errors.New("missing StreamBinding for Subscribe"))
	}
	switch b := binding.(type) {
	case loopbackBinding:
		if !isLoopback {
			return resolvedBinding{}, dberr.Internal(errors.New("authenticated ConsumeCap requires RegisteredBinding"))
		}
		if b.evict == nil {
			return resolvedBinding{}, dberr.Internal(errors.New("LoopbackBinding requires a non-nil evict callback"))
		}
		return resolvedBinding{evict: b.evict}, nil
	case registeredBinding:
		if isLoopback {
			return resolvedBinding{}, dberr.Internal(errors.New("loopback ConsumeCap requires LoopbackBinding"))
		}
		if b.register == nil || b.evict == nil {
			return resolvedBinding{}, dberr.Internal(errors.New("RegisteredBinding requires non-nil register and evict callbacks"))
		}
		return resolvedBinding(b), nil
	default:
		return resolvedBinding{}, dberr.Internal(errors.New("invalid StreamBinding for Subscribe"))
	}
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

func authorizeExtend(lp auth.LivePrincipal, kind ExtensionKind, t eventTarget, tn tenant.Key) error {
	if _, err := auth.AuthorizeExtend(lp, tn); err != nil {
		return err
	}
	target, err := catalog.EventPrivilegeTarget(t.kind, t.schemaName, t.objectName)
	if err != nil {
		return err
	}
	priv := authz.PrivConsume
	if kind == ScheduledExtension {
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
	lp, af := auth.VerifyLiveCredential(p, s.shards.WallNow(), snap)
	if af != nil {
		return auth.LivePrincipal{}, af
	}
	return lp, nil
}
