package queryprocessor

import (
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Query runs the query sql with the values params of its parameters, and
// with the tenant ID tn, or with none for the zero ID, on the last committed
// state. It passes the columns of the result to out, and then each row, as it
// reads them. A query runs at the same time as the batches, and never
// conflicts.
//
// A query is not a transaction: it keeps no record of its reads, so the size
// of what it reads has no limit. While out makes the query wait, as a client
// that does not read does, the query reads no more. When the query holds its
// snapshot more than snapshots.HoldMax of leader time, it fails with
// SNAPSHOT_EXPIRED. The rows that it passed to out before an error are the
// first rows of the result.
func (p *Processor) Query(ctx context.Context, tn tenant.Key, sql string, params ParamMap, out exec.Rows) error {
	_, err := p.QueryPage(ctx, tn, sql, params, 0, "", out)
	return err
}

// QueryPage runs the query sql with optional pagination (pageSize > 0 and
// pageToken), streaming columns and rows to out and returning any
// next_page_token and prev_page_token.
func (p *Processor) QueryPage(ctx context.Context, tn tenant.Key, sql string, params ParamMap, pageSize uint32, pageToken string, out exec.Rows) (exec.PageTokens, error) {
	return p.FencedQueryPage(ctx, tn, fencetoken.Digest{}, sql, params, pageSize, pageToken, out, internalcap.MintLoopbackQuery())
}

// FencedQueryPage runs the query sql as QueryPage does, for a request with
// the fence_token whose digest is fence, or with none for the zero Digest.
// A query of a tenant reads only when the fence of the tenant in its
// snapshot lets it.
func (p *Processor) FencedQueryPage(ctx context.Context, tn tenant.Key, fence fencetoken.Digest, sql string, params ParamMap, pageSize uint32, pageToken string, out exec.Rows, cap auth.QueryCap) (tokens exec.PageTokens, retErr error) {
	if err := cap.CheckTenant(tn); err != nil {
		return exec.PageTokens{}, err
	}
	parsed, err := parse(sql, statements.RpcQuery, tn, params, pageSize > 0)
	if err != nil {
		return exec.PageTokens{}, err
	}
	page, err := buildPageRequest(parsed, params, tn, pageSize, pageToken)
	if err != nil {
		return exec.PageTokens{}, err
	}
	ctx, h, err := registerInFlight(p.inFlight, ctx, inflight.KindQuery, cap.Principal(), tn, requestTag(ctx), p.now(), initialShape([]*syntax.Parsed{parsed}))
	if err != nil {
		return exec.PageTokens{}, err
	}
	defer func() {
		retErr = finalizeInFlight(h, retErr)
		h.Close()
	}()
	req := newRequest(ctx, tn)
	admission := slotgate.Counted
	if isSystemBypassOnlyQuery(parsed.Statement) {
		admission = slotgate.Bypass
	}
	if p.sharedRefs.IsMultiShard() {
		scope, target, err := p.queryTarget(tn, parsed.Statement)
		if err != nil {
			return exec.PageTokens{}, err
		}
		if target != nil {
			if sp, ok := target.Processor(); ok {
				return sp.queryLocalPage(ctx, req, fence, parsed, params, page, target.ID(), cap, admission, out)
			}
		}
		release, err := beginQuerySlot(p.slots, admission)
		if err != nil {
			return exec.PageTokens{}, err
		}
		defer release()
		return multiview.Scatter(ctx, multiview.ScatterDeps{
			Cap:       cap,
			Router:    mvRouterAdapter{r: p.router, admission: admission},
			Snapshots: p.snapshots,
			Catalogs:  p.catalogs,
			Now:       p.now,
			Lead:      p.lead,
			Prepare: func(bindTx *multiview.MetaBindView) (multiview.PreparedScatter, error) {
				cp, bindErr := p.plans.LookupPlan(bindTx, parsed, bind.Request{Scope: bind.ScopeOf(bindTx.Tenant()), Query: true, ReadOnly: true, Paginated: page.Size > 0}, nil)
				if err := p.auth.query(bindTx.AuthSnapshot, cap, bindTx.Tenant(), parsed.Statement.Kind(), cp.Bound); err != nil {
					return multiview.PreparedScatter{}, err
				}
				if bindErr != nil {
					return multiview.PreparedScatter{}, bindErr
				}
				values, err := boundParamValues(params)(cp.Bound.Params, cp.Bound.Optionals)
				if err != nil {
					return multiview.PreparedScatter{}, err
				}
				return multiview.PreparedScatter{
					Plan: cp.Bound.Plan,
					Stream: func(mv *multiview.MultiView, st *account.Statement, lead exec.Leader) (exec.PageTokens, error) {
						return exec.StreamPage(exec.ShardedReadOnly(mv), st, cp.Bound.Plan, values, lead, page, out)
					},
				}, nil
			},
			NewStatement:         p.statement,
			MinCatalogVersion:    minCatalogVersion,
			ReportCatalogVersion: reportCatalogVersion,
		}, req, scope)
	}
	if _, ok := tn.Get(); ok {
		return p.queryLocalPage(ctx, req, fence, parsed, params, page, shardmap.GlobalID, cap, admission, out)
	}
	release, err := beginQuerySlot(p.slots, admission)
	if err != nil {
		return exec.PageTokens{}, err
	}
	defer release()
	if err := p.catchUpCatalog(ctx, shardmap.GlobalID); err != nil {
		return exec.PageTokens{}, err
	}
	return p.queryPage(ctx, req, parsed, params, page, cap, p.auth, out)
}

func beginQuerySlot(slots *slotgate.Gate, mode slotgate.Admission) (func(), error) {
	switch mode {
	case slotgate.Bypass:
		release, atCapacity, err := slots.BeginBypass()
		if err != nil {
			return nil, err
		}
		if atCapacity && testport.Enabled {
			testport.Scene(testport.QuerySlotBypassed)
		}
		return release, nil
	case slotgate.Counted:
		if err := slots.Begin(slotgate.KindQuery); err != nil {
			return nil, err
		}
		return func() { slots.End(slotgate.KindQuery) }, nil
	}
	return nil, dberr.Internal(errors.New("invalid slotgate admission mode"))
}

// isInFlightBypassViewName reports whether name is an in-flight diagnostic
// system view whose standalone queries bypass slotgate.MaxInProgress.
func isInFlightBypassViewName(name string) bool {
	return name == systemviews.Queries.Name()
}

// isSystemBypassOnlyQuery reports whether s is a non-CROSS-TENANT SELECT or
// EXPLAIN SELECT that references at least one relation, references only
// diagnostic bypass system views (and CTEs derived from them), and contains
// no table functions or other tables.
func isSystemBypassOnlyQuery(s syntax.Statement) bool {
	if e, ok := s.(*syntax.Explain); ok {
		s = e.Statement
	}
	q, ok := s.(*syntax.Query)
	if !ok || q == nil {
		return false
	}
	refs := 0
	okAll := true
	syntax.WalkQueryRelations(q, syntax.QueryRelationVisitor{
		Query: func(sub *syntax.Query) bool {
			if sub.CrossTenant {
				okAll = false
				return false
			}
			return true
		},
		Table: func(t *syntax.TableName, isCTE bool) bool {
			if t.Name == nil || t.Name.Name == nil {
				okAll = false
				return false
			}
			if isCTE {
				return true
			}
			if t.Name.Schema != nil && t.Name.Schema.Name == catalog.SystemName && isInFlightBypassViewName(t.Name.Name.Name) {
				refs++
				return true
			}
			okAll = false
			return false
		},
		TableFunc: func(*syntax.TableFunc) bool {
			okAll = false
			return false
		},
	})
	return okAll && refs > 0
}

// queryTarget returns the scope of a Query with the tenant tn of the
// statement s, and the shard whose Processor runs it alone: the Data Shard
// of the tenant. The Processor of Meta runs a Query without a tenant over
// the Global Shard, whose system views read the other shards too, and a
// CROSS TENANT query over every Data Shard.
func (p *Processor) queryTarget(tn tenant.Key, s syntax.Statement) (multiview.QueryScope, Shard, error) {
	if id, ok := tn.Get(); ok {
		sh, err := p.router.ShardForTenant(tn.TypeID(), id)
		return multiview.TenantScope(), sh, err
	}
	if crossTenant(s) {
		ref, ok := p.sharedRefs.CrossRef()
		if !ok {
			return nil, nil, dberr.Internal(errors.New("cross tenant query requires a meta or tenant shard with a shared-table projection"))
		}
		return multiview.CrossScope(ref), nil, nil
	}
	return multiview.GlobalScope(), nil, nil
}

// queryLocalPage runs the query of the request req of a tenant on the shard
// targetShard of p, after the check of the fence of the tenant in its
// snapshot with the digest fence of the fence_token of the request.
func (p *Processor) queryLocalPage(ctx context.Context, req *account.Request, fence fencetoken.Digest, parsed *syntax.Parsed, params ParamMap, page exec.PageRequest, targetShard ids.ShardID, cap auth.QueryCap, admission slotgate.Admission, out exec.Rows) (exec.PageTokens, error) {
	release, err := beginQuerySlot(p.slots, admission)
	if err != nil {
		return exec.PageTokens{}, err
	}
	defer release()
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
	admit := func() error {
		if err := p.admitRead(s.Get, req.Tenant(), fence); err != nil {
			return err
		}
		reportCatalogVersion(ctx, s.Catalog().Version())
		return nil
	}
	return p.queryPageOn(s, shared, req, parsed, params, page, cap, p.auth, admit, out)
}

// LSN is the position of an entry in the log of a shard.
type LSN = logentry.LSN

// catalogVersionReport is the key of the context value of
// WithCatalogVersionReport.
type catalogVersionReport struct{}

// WithCatalogVersionReport returns ctx with report. A query with the
// returned context calls report with the catalog version of its snapshot,
// or of the snapshot of the Meta Shard for a query over shards, before it
// passes its columns on.
func WithCatalogVersionReport(ctx context.Context, report func(logentry.LSN)) context.Context {
	return context.WithValue(ctx, catalogVersionReport{}, report)
}

// reportCatalogVersion passes the catalog version ver of the snapshot of a
// query to the report of ctx, when ctx has one.
func reportCatalogVersion(ctx context.Context, ver logentry.LSN) {
	if report, ok := ctx.Value(catalogVersionReport{}).(func(logentry.LSN)); ok {
		report(ver)
	}
}

// queryPage runs the parsed query of the request req with the values params of
// its parameters and optional pagination on the state at the LSN that the
// Journal committed, passing its result to out.
func (r *reader) queryPage(ctx context.Context, req *account.Request, parsed *syntax.Parsed, params ParamMap, page exec.PageRequest, cap auth.QueryCap, az authorizer, out exec.Rows) (exec.PageTokens, error) {
	s, err := r.confirmedSnapshot(ctx, 0)
	if err != nil {
		return exec.PageTokens{}, err
	}
	admit := func() error {
		reportCatalogVersion(ctx, s.Catalog().Version())
		return nil
	}
	return r.queryPageOn(s, nil, req, parsed, params, page, cap, az, admit, out)
}

func (r *reader) queryPageOn(s, shared *snapshots.Handle, req *account.Request, parsed *syntax.Parsed, params ParamMap, page exec.PageRequest, cap auth.QueryCap, az authorizer, admit func() error, out exec.Rows) (exec.PageTokens, error) {
	q := multiview.NewSingleView(s, shared, req)
	r.snapshots.Watch(s.Entry(), snapshots.HolderQuery, q.Expire)
	if shared != nil {
		shared.Registry().Watch(shared.Entry(), snapshots.HolderQuery, q.Expire)
	}
	cp, bindErr := r.plans.LookupPlan(q, parsed, bind.Request{Scope: bind.ScopeOf(q.Tenant()), Query: true, ReadOnly: true, Paginated: page.Size > 0}, nil)
	err := az.query(q.AuthSnapshot, cap, q.Tenant(), parsed.Statement.Kind(), cp.Bound)
	if err == nil && admit != nil {
		err = admit()
	}
	if err == nil {
		err = bindErr
	}
	var tokens exec.PageTokens
	if err == nil {
		var values *bind.ParamValues
		if values, err = boundParamValues(params)(cp.Bound.Params, cp.Bound.Optionals); err == nil {
			var st *account.Statement
			if st, err = r.statement(q.Account()); err == nil {
				runTx := exec.ReadOnly(q)
				if cp.Crossed {
					runTx = exec.ReadOnly(crossedRead{SingleView: q, tn: cp.Filler})
				}
				tokens, err = exec.StreamPage(runTx, st, cp.Bound.Plan, values, r.lead, page, out)
			}
		}
	}
	if cerr := q.Close(); cerr != nil {
		return exec.PageTokens{}, errors.Join(err, cerr)
	}
	return tokens, err
}
