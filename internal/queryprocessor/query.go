package queryprocessor

import (
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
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
// snapshot more than snapshots.HoldMax, it fails with SNAPSHOT_EXPIRED. The
// rows that it passed to out before an error are the first rows of the result.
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
	page, err := buildPageRequest(p.router, parsed, params, tn, pageSize, pageToken)
	if err != nil {
		return exec.PageTokens{}, err
	}
	minWM := minWatermarkFrom(ctx)
	if minWM != "" && crossTenant(parsed.Statement) {
		return exec.PageTokens{}, dberr.New(reasons.InvalidRequest, "a CROSS TENANT query cannot use min_watermark; send a single-partition query")
	}
	ctx, h, err := registerInFlight(p, ctx, inflight.KindQuery, cap.Principal(), tn, requestTag(ctx), p.now(), initialShape([]*syntax.Parsed{parsed}))
	if err != nil {
		return exec.PageTokens{}, err
	}
	defer func() {
		retErr = finalizeInFlight(h, retErr)
		h.Close()
	}()
	req := newRequest(ctx, tn)
	admission := slotgate.Counted
	var seatPool *seats.Pool
	var seatStmt *seats.Statement
	if isSystemBypassOnlyQuery(parsed.Statement) {
		admission = slotgate.Bypass
	} else {
		seatPool = p.seats
		seatStmt = seats.NewStatement()
		h.SetWaiting(seatStmt.IsWaiting)
	}
	if p.sharedRefs.IsMultiShard() {
		scope, target, err := p.queryTarget(tn, parsed.Statement)
		if err != nil {
			return exec.PageTokens{}, err
		}
		if target != nil {
			if sp, ok := target.Processor(); ok {
				return sp.queryLocalPage(ctx, req, fence, parsed, params, page, target.ID(), cap, admission, seatPool, seatStmt, out)
			}
		}
		release, err := beginQuerySlot(p.slots, admission)
		if err != nil {
			return exec.PageTokens{}, err
		}
		defer release()
		var enableSeats func(*account.Transaction)
		if seatPool != nil {
			enableSeats = func(tx *account.Transaction) { tx.EnableSeats(seatPool, seatStmt) }
		}
		return multiview.Scatter(ctx, multiview.ScatterDeps{
			Cap:       cap,
			Router:    mvRouterAdapter{r: p.router, admission: admission},
			Snapshots: p.snapshots,
			Catalogs:  p.catalogs,
			MonoNow:   p.monoNow,
			Lead:      p.lead,
			Prepare: func(bindTx *multiview.MetaBindView) (multiview.PreparedScatter, error) {
				ss := stmtStatsOf(p)
				cp, bindErr := p.plans.LookupPlan(bindTx, parsed, bind.Request{Scope: bind.ScopeOf(bindTx.Tenant()), Query: true, ReadOnly: true, Paginated: page.Size > 0}, nil)
				if err := p.auth.query(bindTx.AuthSnapshot, cap, bindTx.Tenant(), parsed.Statement.Kind(), cp.Bound); err != nil {
					return multiview.PreparedScatter{}, err
				}
				emitsWM := !crossTenant(parsed.Statement) && !hasNonAutoIncrementSysview(cp.Bound.Sysviews)
				if minWM != "" && !crossTenant(parsed.Statement) && !emitsWM {
					return multiview.PreparedScatter{}, dberr.New(reasons.InvalidRequest, "a query referencing non-auto_increments system views cannot use min_watermark; send a single-partition query")
				}
				var onGlobal func(logentry.LSN, logentry.LSN) error
				if emitsWM {
					reopen, aerr := bindTx.AdmitBeforeOpen(ctx, true, func(wctx context.Context) (logentry.LSN, logentry.LSN, error) {
						if minWM == "" {
							if _, rerr := requireDatabaseID(p.router); rerr != nil {
								return 0, 0, rerr
							}
							return 0, 0, nil
						}
						g := p.router.Global()
						wb, werr := enforceMinWatermark(wctx, p, g.ID(), g.Journal(), bindTx.Tenant(), minWM)
						return wb.minLSN, wb.minCatVer, werr
					})
					if reopen || aerr != nil {
						return multiview.PreparedScatter{}, aerr
					}
					onGlobal = func(lsn, catVer logentry.LSN) error {
						wm, werr := encodeSnapshotWatermark(p.router, bindTx.Tenant(), lsn, 0, opt.None[logentry.LSN](), catVer)
						if werr != nil {
							return werr
						}
						reportWatermark(ctx, wm)
						return nil
					}
				} else if _, rerr := requireDatabaseID(p.router); rerr != nil {
					return multiview.PreparedScatter{}, rerr
				}
				if bindErr != nil {
					ss.record(req, parsed, bindErr, 0, 0, 0, 0, nil, page.Size > 0, true, nil)
					return multiview.PreparedScatter{}, bindErr
				}
				values, err := boundParamValues(params)(cp.Bound.Params, cp.Bound.Optionals)
				if err != nil {
					ss.record(req, parsed, err, 0, 0, 0, 0, nil, page.Size > 0, true, nil)
					return multiview.PreparedScatter{}, err
				}
				return multiview.PreparedScatter{
					Plan:       cp.Bound.Plan,
					NeedGlobal: emitsWM,
					OnGlobal:   onGlobal,
					Stream: func(mv *multiview.MultiView, st *account.Statement, lead exec.Leader) (exec.PageTokens, error) {
						start := ss.startTime()
						tokens, count, err := streamQueryPage(ctx, exec.ShardedReadOnly(mv), st, cp.Bound.Plan, values, lead, page, seatPool, out)
						elapsed := ss.elapsedSince(start)
						ss.record(req, parsed, err, elapsed, count, 0, 0, st, page.Size > 0, true, nil)
						if gs := globalStatsRecorder(p); gs != nil {
							(stmtStats{rec: gs, wall: p.wall, now: p.now}).recordTenantQuery(SnapshotOrigin{}, tenant.Key{}, mv.Time(), elapsed, st)
						}
						if err == nil {
							stTok, stErr := signSnapshotStamp(p.router, mv.LeaderTime(), opt.None[ids.Stamp]())
							if stErr != nil {
								return exec.PageTokens{}, stErr
							}
							reportStamp(ctx, stTok)
						}
						return tokens, err
					},
				}, nil
			},
			NewStatement:         p.statement,
			EnableSeats:          enableSeats,
			MinCatalogVersion:    minCatalogVersion,
			ReportCatalogVersion: reportCatalogVersion,
		}, req, scope)
	}
	if _, ok := tn.Get(); ok {
		return p.queryLocalPage(ctx, req, fence, parsed, params, page, shardmap.GlobalID, cap, admission, seatPool, seatStmt, out)
	}
	release, err := beginQuerySlot(p.slots, admission)
	if err != nil {
		return exec.PageTokens{}, err
	}
	defer release()
	if err := p.catchUpCatalog(ctx, shardmap.GlobalID); err != nil {
		return exec.PageTokens{}, err
	}
	return runSingleMode2(ctx, p, req, parsed, params, page, minWM, cap, seatPool, seatStmt, out)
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
	return name == systemviews.Queries.Name() || name == systemviews.Watches.Name()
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
func (p *Processor) queryLocalPage(ctx context.Context, req *account.Request, fence fencetoken.Digest, parsed *syntax.Parsed, params ParamMap, page exec.PageRequest, targetShard ids.ShardID, cap auth.QueryCap, admission slotgate.Admission, seatPool *seats.Pool, seatStmt *seats.Statement, out exec.Rows) (exec.PageTokens, error) {
	release, err := beginQuerySlot(p.slots, admission)
	if err != nil {
		return exec.PageTokens{}, err
	}
	defer release()
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		return exec.PageTokens{}, err
	}
	minWM := minWatermarkFrom(ctx)
	var minLSN logentry.LSN
	checked := false
	for {
		var s *snapshots.Handle
		if minWM != "" && testport.Enabled && testport.Defect(testport.DefectWatchSkipsMinWatermarkCatchUp) {
			s, err = p.snapshot(ctx, 0, false)
		} else {
			s, err = p.sharedRefs.TenantSnapshot(ctx, req.Tenant(), minLSN)
		}
		if err != nil {
			return exec.PageTokens{}, err
		}
		var shared *snapshots.Handle
		if p.sharedRefs.IsTenantShard() {
			s, shared, err = p.sharedRefs.Align(ctx, req.Tenant(), s, minLSN, func(sn *snapshots.Handle) (bool, error) {
				return sharedrefs.StmtReferences(parsed.Statement, sn)
			})
			if err != nil {
				return exec.PageTokens{}, err
			}
		}
		sLSN, sCatVer, sharedLSN := s.LSN(), s.CatalogVersion(), sharedHandleLSN(shared)
		sLT, sharedLT := s.LeaderTime(), sharedHandleLeaderTime(shared)
		admit := func(_ *plancache.Bound, bindErr error) (bool, error) {
			checkWM := func() (bool, error) {
				wb, werr := enforceMinWatermark(ctx, p, targetShard, p.journal, req.Tenant(), minWM)
				if werr != nil {
					return false, werr
				}
				checked = true
				minLSN = wb.minLSN
				refLSN, hasRef := wb.refLSN.Get()
				if sLSN < wb.minLSN || sCatVer < wb.minCatVer || (hasRef && shared != nil && shared.LSN() < refLSN) {
					return true, nil
				}
				return false, nil
			}
			// If binding failed on a potentially stale snapshot before
			// min_watermark catch-up, catch up first so authorization runs
			// against newly created objects before fence checks.
			// When min_watermark itself fails, report a tenant fence error first.
			if minWM != "" && !checked && bindErr != nil {
				reopen, werr := checkWM()
				if werr != nil {
					if ferr := p.admitRead(s.Get, req.Tenant(), fence); ferr != nil {
						return false, ferr
					}
					return false, werr
				}
				if reopen {
					return true, nil
				}
			}
			if err := p.admitRead(s.Get, req.Tenant(), fence); err != nil {
				return false, err
			}
			if minWM != "" && !checked {
				if reopen, werr := checkWM(); reopen || werr != nil {
					return reopen, werr
				}
			}
			if _, rerr := requireDatabaseID(p.router); rerr != nil {
				return false, rerr
			}
			reportCatalogVersion(ctx, s.Catalog().Version())
			return false, nil
		}
		tokens, reopen, err := p.queryPageOn(s, shared, req, parsed, params, page, cap, p.auth, admit, stmtStatsOf(p), seatPool, seatStmt, out)
		if reopen {
			continue
		}
		if err == nil {
			wm, werr := encodeSnapshotWatermark(p.router, req.Tenant(), sLSN, 0, sharedLSN, sCatVer)
			if werr != nil {
				return exec.PageTokens{}, werr
			}
			reportWatermark(ctx, wm)
			stTok, stErr := signSnapshotStamp(p.router, sLT, sharedLT)
			if stErr != nil {
				return exec.PageTokens{}, stErr
			}
			reportStamp(ctx, stTok)
		}
		return tokens, err
	}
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

type yieldReportKey struct{}

// WithYieldReport attaches report to ctx so Query supplies the row sink with a
// function that releases any held heavy-statement seat before blocking on a
// network send.
func WithYieldReport(ctx context.Context, report func(func())) context.Context {
	if report == nil {
		return ctx
	}
	return context.WithValue(ctx, yieldReportKey{}, report)
}

func hasYieldReport(ctx context.Context) bool {
	_, ok := ctx.Value(yieldReportKey{}).(func(func()))
	return ok
}

func reportYield(ctx context.Context, fn func()) {
	if report, ok := ctx.Value(yieldReportKey{}).(func(func())); ok {
		report(fn)
	}
}

func runSingleMode2(ctx context.Context, p *Processor, req *account.Request, parsed *syntax.Parsed, params ParamMap, page exec.PageRequest, minWM string, cap auth.QueryCap, seatPool *seats.Pool, seatStmt *seats.Statement, out exec.Rows) (exec.PageTokens, error) {
	var minLSN logentry.LSN
	checked := false
	for {
		s, err := p.confirmedSnapshot(ctx, minLSN)
		if err != nil {
			return exec.PageTokens{}, err
		}
		sLSN, sCatVer := s.LSN(), s.CatalogVersion()
		sLT := s.LeaderTime()
		var emitsWM bool
		admit := func(bound *plancache.Bound, _ error) (bool, error) {
			emitsWM = !crossTenant(parsed.Statement) && !hasNonAutoIncrementSysview(bound.Sysviews)
			if minWM != "" && !crossTenant(parsed.Statement) && !emitsWM {
				return false, dberr.New(reasons.InvalidRequest, "a query referencing non-auto_increments system views cannot use min_watermark; send a single-partition query")
			}
			if emitsWM && minWM != "" && !checked {
				wb, werr := enforceMinWatermark(ctx, p, shardmap.GlobalID, p.journal, req.Tenant(), minWM)
				if werr != nil {
					return false, werr
				}
				checked = true
				minLSN = wb.minLSN
				if sLSN < wb.minLSN || sCatVer < wb.minCatVer {
					return true, nil
				}
			}
			if _, rerr := requireDatabaseID(p.router); rerr != nil {
				return false, rerr
			}
			reportCatalogVersion(ctx, s.Catalog().Version())
			return false, nil
		}
		tokens, reopen, err := p.queryPageOn(s, nil, req, parsed, params, page, cap, p.auth, admit, stmtStatsOf(p), seatPool, seatStmt, out)
		if reopen {
			continue
		}
		if err == nil {
			if emitsWM {
				wm, werr := encodeSnapshotWatermark(p.router, req.Tenant(), sLSN, 0, opt.None[logentry.LSN](), sCatVer)
				if werr != nil {
					return exec.PageTokens{}, werr
				}
				reportWatermark(ctx, wm)
			}
			stTok, stErr := signSnapshotStamp(p.router, sLT, opt.None[ids.Stamp]())
			if stErr != nil {
				return exec.PageTokens{}, stErr
			}
			reportStamp(ctx, stTok)
		}
		return tokens, err
	}
}

func streamQueryPage(ctx context.Context, tx exec.ReadContext, st *account.Statement, pl plan.Plan, values *bind.ParamValues, lead exec.Leader, page exec.PageRequest, seatPool *seats.Pool, out exec.Rows) (exec.PageTokens, uint64, error) {
	var sinkYield func()
	var sinkAcct *account.Transaction
	if seatPool != nil {
		sinkAcct = st.Transaction()
		if hasYieldReport(ctx) {
			reportYield(ctx, sinkAcct.Yield)
			defer reportYield(ctx, nil)
		} else {
			sinkYield = sinkAcct.Yield
		}
	}
	cr := &countingRows{out: out, yield: sinkYield, acct: sinkAcct}
	tokens, err := exec.StreamPage(tx, st, pl, values, lead, page, cr)
	st.Transaction().FinishStatement()
	return tokens, cr.count, err
}

func (r *reader) queryPageOn(s, shared *snapshots.Handle, req *account.Request, parsed *syntax.Parsed, params ParamMap, page exec.PageRequest, cap auth.QueryCap, az authorizer, admit func(*plancache.Bound, error) (bool, error), ss stmtStats, seatPool *seats.Pool, seatStmt *seats.Statement, out exec.Rows) (exec.PageTokens, bool, error) {
	q := multiview.NewSingleView(s, shared, req)
	r.snapshots.Watch(s.Entry(), snapshots.HolderQuery, q.Expire)
	if shared != nil {
		shared.Registry().Watch(shared.Entry(), snapshots.HolderQuery, q.Expire)
	}
	cp, bindErr := r.plans.LookupPlan(q, parsed, bind.Request{Scope: bind.ScopeOf(q.Tenant()), Query: true, ReadOnly: true, Paginated: page.Size > 0}, nil)
	err := az.query(q.AuthSnapshot, cap, q.Tenant(), parsed.Statement.Kind(), cp.Bound)
	var reopen bool
	if err == nil && admit != nil {
		reopen, err = admit(cp.Bound, bindErr)
	}
	var tokens exec.PageTokens
	if err == nil && !reopen {
		start := ss.startTime()
		var st *account.Statement
		var count uint64
		if seatPool != nil {
			q.Account().EnableSeats(seatPool, seatStmt)
		}
		err = bindErr
		if err == nil {
			var values *bind.ParamValues
			if values, err = boundParamValues(params)(cp.Bound.Params, cp.Bound.Optionals); err == nil {
				if st, err = r.statement(q.Account()); err == nil {
					runTx := exec.ReadOnly(q)
					if cp.Crossed {
						runTx = exec.ReadOnly(crossedRead{SingleView: q, tn: cp.Filler})
					}
					tokens, count, err = streamQueryPage(req.Context(), runTx, st, cp.Bound.Plan, values, r.lead, page, seatPool, out)
				}
			}
		}
		elapsed := ss.elapsedSince(start)
		ss.record(req, parsed, err, elapsed, count, 0, 0, st, page.Size > 0, true, nil)
		if st != nil || !isQueryValidityRejection(err) {
			ss.recordTenantQuery(SnapshotOrigin{LSN: s.LSN()}, req.Tenant(), s.Taken(), elapsed, st)
		}
	}
	if cerr := q.Close(); cerr != nil {
		return exec.PageTokens{}, false, errors.Join(err, cerr)
	}
	return tokens, reopen && err == nil, err
}
