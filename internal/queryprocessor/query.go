package queryprocessor

import (
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Query runs sql with params and tn on the last committed state.
func (p *Processor) Query(ctx context.Context, tn tenant.Key, sql string, params ParamMap, out exec.Rows) error {
	_, err := p.QueryPage(ctx, tn, sql, params, 0, "", out)
	return err
}

// QueryPage runs sql with optional pagination.
func (p *Processor) QueryPage(ctx context.Context, tn tenant.Key, sql string, params ParamMap, pageSize uint32, pageToken string, out exec.Rows) (exec.PageTokens, error) {
	return p.FencedQueryPage(ctx, tn, fencetoken.Digest{}, sql, params, pageSize, pageToken, out)
}

// FencedQueryPage runs sql as QueryPage does, checking the tenant fence with
// fence.
func (p *Processor) FencedQueryPage(ctx context.Context, tn tenant.Key, fence fencetoken.Digest, sql string, params ParamMap, pageSize uint32, pageToken string, out exec.Rows) (exec.PageTokens, error) {
	parsed, err := parse(sql, statements.RpcQuery, tn, params, pageSize > 0)
	if err != nil {
		return exec.PageTokens{}, err
	}
	page, err := buildPageRequest(parsed, params, tn, pageSize, pageToken)
	if err != nil {
		return exec.PageTokens{}, err
	}
	req := newRequest(ctx, tn)
	if p.multiShard {
		scope, target, err := p.queryTarget(tn, parsed.Statement)
		if err != nil {
			return exec.PageTokens{}, err
		}
		if target != nil {
			if sp, ok := target.Processor(); ok {
				return sp.queryLocalPage(ctx, req, fence, parsed, params, page, target.ID(), out)
			}
		}
		if err := p.slots.Begin(kindQuery); err != nil {
			return exec.PageTokens{}, err
		}
		defer p.slots.End(kindQuery)
		return multiview.Scatter(ctx, multiview.ScatterDeps{
			Router:     mvRouterAdapter{p.router},
			MultiShard: p.multiShard,
			Snapshots:  p.snapshots,
			Catalogs:   p.catalogs,
			SharedRefs: p.sharedRefs,
			Now:        p.now,
			Lead:       p.lead,
			Prepare: func(bindTx *multiview.MetaBindView) (multiview.PreparedScatter, error) {
				pr, err := p.plans.Prepare(bindTx, parsed, bind.Request{Scope: bind.ScopeOf(bindTx.Tenant()), Query: true, ReadOnly: true, Paginated: page.Size > 0}, nil, boundParamValues(params))
				if err != nil {
					return multiview.PreparedScatter{}, err
				}
				return multiview.PreparedScatter{
					Plan: pr.Plan,
					Stream: func(mv *multiview.MultiView, st *account.Statement, lead exec.Leader) (exec.PageTokens, error) {
						return exec.StreamPage(exec.ShardedReadOnly(mv), st, pr.Plan, pr.Values, lead, page, out)
					},
				}, nil
			},
			NewStatement:         p.statement,
			MinCatalogVersion:    minCatalogVersion,
			ReportCatalogVersion: reportCatalogVersion,
		}, req, scope)
	}
	if _, ok := tn.Get(); ok {
		return p.queryLocalPage(ctx, req, fence, parsed, params, page, shardmap.GlobalID, out)
	}
	if err := p.slots.Begin(kindQuery); err != nil {
		return exec.PageTokens{}, err
	}
	defer p.slots.End(kindQuery)
	if err := p.catchUpCatalog(ctx, shardmap.GlobalID); err != nil {
		return exec.PageTokens{}, err
	}
	return p.queryPage(ctx, req, parsed, params, page, out)
}

func (p *Processor) queryTarget(tn tenant.Key, s syntax.Statement) (multiview.QueryScope, Shard, error) {
	if id, ok := tn.Get(); ok {
		sh, err := p.router.ShardForTenant(tn.TypeID(), id)
		return multiview.ScopeTenant, sh, err
	}
	if crossTenant(s) {
		return multiview.ScopeCross, nil, nil
	}
	return multiview.ScopeGlobal, nil, nil
}

func (p *Processor) queryLocalPage(ctx context.Context, req *account.Request, fence fencetoken.Digest, parsed *syntax.Parsed, params ParamMap, page exec.PageRequest, targetShard ids.ShardID, out exec.Rows) (exec.PageTokens, error) {
	if err := p.slots.Begin(kindQuery); err != nil {
		return exec.PageTokens{}, err
	}
	defer p.slots.End(kindQuery)
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		return exec.PageTokens{}, err
	}
	s, err := p.sharedRefs.TenantSnapshot(ctx, req.Tenant(), 0)
	if err != nil {
		return exec.PageTokens{}, err
	}
	var shared *snapshots.Handle
	if p.sharedRefs.IsTenantShard() {
		s, shared, err = p.sharedRefs.Align(ctx, req.Tenant(), s, 0, func(sn *snapshots.Handle) (bool, error) {
			return sharedrefs.StmtReferences(parsed.Statement, sn)
		})
		if err != nil {
			return exec.PageTokens{}, err
		}
	}
	if err := p.admitRead(s.Get, req.Tenant(), fence); err != nil {
		return exec.PageTokens{}, errors.Join(err, s.Close(), snapshots.CloseIfOpen(shared))
	}
	reportCatalogVersion(ctx, s.Catalog().Version())
	return p.queryPageOn(s, shared, req, parsed, params, page, out)
}

// LSN is the position of an entry in the log of a shard.
type LSN = logentry.LSN

type catalogVersionReport struct{}

// WithCatalogVersionReport attaches report to ctx to receive the snapshot's
// catalog version before columns are streamed.
func WithCatalogVersionReport(ctx context.Context, report func(logentry.LSN)) context.Context {
	return context.WithValue(ctx, catalogVersionReport{}, report)
}

func reportCatalogVersion(ctx context.Context, ver logentry.LSN) {
	if report, ok := ctx.Value(catalogVersionReport{}).(func(logentry.LSN)); ok {
		report(ver)
	}
}

func (r *reader) queryPage(ctx context.Context, req *account.Request, parsed *syntax.Parsed, params ParamMap, page exec.PageRequest, out exec.Rows) (exec.PageTokens, error) {
	s, err := r.confirmedSnapshot(ctx, 0)
	if err != nil {
		return exec.PageTokens{}, err
	}
	reportCatalogVersion(ctx, s.Catalog().Version())
	return r.queryPageOn(s, nil, req, parsed, params, page, out)
}

func (r *reader) queryPageOn(s, shared *snapshots.Handle, req *account.Request, parsed *syntax.Parsed, params ParamMap, page exec.PageRequest, out exec.Rows) (exec.PageTokens, error) {
	q := multiview.NewSingleView(s, shared, req)
	r.snapshots.Watch(s.Entry(), snapshots.HolderQuery, q.Expire)
	if shared != nil {
		shared.Registry().Watch(shared.Entry(), snapshots.HolderQuery, q.Expire)
	}
	pr, err := r.plans.Prepare(q, parsed, bind.Request{Scope: bind.ScopeOf(q.Tenant()), Query: true, ReadOnly: true, Paginated: page.Size > 0}, nil, boundParamValues(params))
	var tokens exec.PageTokens
	if err == nil {
		var st *account.Statement
		if st, err = r.statement(q.Account()); err == nil {
			runTx := exec.ReadOnly(q)
			if pr.Crossed {
				runTx = exec.ReadOnly(crossedRead{SingleView: q, tn: pr.Filler})
			}
			tokens, err = exec.StreamPage(runTx, st, pr.Plan, pr.Values, r.lead, page, out)
		}
	}
	if cerr := q.Close(); cerr != nil {
		return exec.PageTokens{}, errors.Join(err, cerr)
	}
	return tokens, err
}
