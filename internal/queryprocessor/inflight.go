package queryprocessor

import (
	"context"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// InFlightRegistry tracks active queries, transactions, and watches across a
// node so system.queries can inspect them and KILL QUERY can terminate them.
type InFlightRegistry = inflight.Registry

// NewInFlightRegistry returns an empty InFlightRegistry.
func NewInFlightRegistry() *InFlightRegistry { return inflight.New() }

func initialShape(parsed []*syntax.Parsed) opt.Val[syntax.Shape] {
	if len(parsed) == 0 || parsed[0] == nil || parsed[0].Statement == nil {
		return opt.None[syntax.Shape]()
	}
	return opt.Some(syntax.StatementShapeOf(parsed[0]))
}

func registerInFlight(p *Processor, ctx context.Context, kind inflight.Kind, principal authz.Principal, tn tenant.Key, tag opt.Val[ids.Tag], startedAt time.Time, stmt opt.Val[syntax.Shape]) (context.Context, *inflight.Handle, error) {
	var tenantInfo opt.Val[inflight.TenantInfo]
	if _, ok := tn.Get(); ok {
		typeName, err := p.tenantTypeName(tn.TypeID())
		if err != nil {
			return nil, nil, err
		}
		tenantInfo = opt.Some(inflight.TenantInfo{Key: tn, Type: typeName})
	}
	return p.inFlight.Register(ctx, inflight.Entry{
		Kind:      kind,
		Principal: principal,
		Tenant:    tenantInfo,
		Tag:       tag,
		StartedAt: startedAt,
		Statement: stmt,
	})
}

func finalizeInFlight(h *inflight.Handle, err error) error {
	err = h.MapErr(err)
	switch {
	case err == nil:
		h.Finish(inflight.FinishOK)
	case inflight.IsKilled(err):
		h.Finish(inflight.FinishKilled)
	default:
		h.Finish(inflight.FinishFailed)
	}
	return err
}

func sysviewQueries(reg *InFlightRegistry) func() []sysview.QueryStat {
	return func() []sysview.QueryStat {
		snaps := reg.List()
		out := make([]sysview.QueryStat, len(snaps))
		for i, sn := range snaps {
			roles := sn.Principal.Roles()
			roleNames := make([]string, len(roles))
			for j, r := range roles {
				roleNames[j] = r.String()
			}
			var tokenName, issuerName, subject opt.Val[string]
			if tn, ok := sn.Principal.TokenName().Get(); ok {
				tokenName = opt.Some(tn.String())
			}
			if iss, ok := sn.Principal.IssuerName().Get(); ok {
				issuerName = opt.Some(iss.String())
			}
			if sub, ok := sn.Principal.Subject().Get(); ok {
				subject = opt.Some(sub.CatalogText())
			}
			var qt opt.Val[sysview.QueryTenant]
			if ti, ok := sn.Tenant.Get(); ok {
				qt = opt.Some(sysview.QueryTenant{
					Key:      ti.Key,
					TypeName: ti.Type.String(),
				})
			}
			var stmt opt.Val[string]
			if s, ok := sn.Statement.Get(); ok {
				stmt = opt.Some(s.String())
			}
			out[i] = sysview.QueryStat{
				ID:                 uuid.UUID(sn.ID.Bytes()),
				Kind:               sn.Kind.String(),
				Tenant:             qt,
				Tag:                sn.Tag,
				RoleNames:          roleNames,
				TokenName:          tokenName,
				TokenIssuerName:    issuerName,
				Subject:            subject,
				StartedAt:          sn.StartedAt,
				State:              sn.State.String(),
				Statement:          stmt,
				StatementTruncated: sn.StatementTruncated,
			}
		}
		return out
	}
}
