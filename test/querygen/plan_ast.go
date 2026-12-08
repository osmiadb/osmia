package querygen

import "fmt"

// QueryAST represents a single logical SQL query that renders cleanly into
// both RepIndexed and RepPlain SQL strings, preserving exact result semantics.
type QueryAST struct {
	Name      string
	Store     StoreKind
	Tenanted  bool
	Tenant    string // non-empty for tenant-scoped execution; "" for cross-tenant/shared
	Ordered   bool
	Paginated bool
	PageSize  uint32

	// RenderFn produces SQL for rep (RepIndexed or RepPlain).
	RenderFn func(rep Rep) string
}

// Render returns the SQL string of q for representation rep.
func (q QueryAST) Render(rep Rep) string {
	return q.RenderFn(rep)
}

// Twin returns the Indexed and Plain SQL pair rendered from q.
func (q QueryAST) Twin() Twin {
	return Twin{
		Indexed: q.Render(RepIndexed),
		Plain:   q.Render(RepPlain),
		Ordered: q.Ordered,
	}
}

// TLPQuad holds a Ternary Logic Partitioning (3-valued logic) test case:
// Original rows == TrueBranch U FalseBranch U NullBranch (or aggregate sum/count
// equivalence), plus an optional RowFallback query that disables vectorized
// groupColumns so vectorized aggregation is checked directly against row-by-row
// group execution.
type TLPQuad struct {
	Name        string
	Store       StoreKind
	Tenant      string
	IsAggregate bool
	Predicate   string
	Original    Twin
	TrueBranch  Twin
	FalseBranch Twin
	NullBranch  Twin
	// RowFallback, when non-empty, computes the exact same aggregate as
	// Original but forces row-by-row group execution instead of vectorized
	// groupColumns.
	RowFallback string
}

// GenerateCrossStoreQueries generates cross-store queries combining KV (shared
// + TENANT KEY), Append-Only (shared + TENANT KEY), and Streams/Consumers/DLQ
// with WITH, UNION, UNION ALL, EXISTS, IN, GROUP BY, and forward/backward
// QueryPage pagination.
func (w *World) GenerateCrossStoreQueries() []QueryAST {
	t0 := w.tenants[0]
	t1 := w.tenants[len(w.tenants)-1]
	itemShared := w.kvSharedItems
	orgShared := w.kvSharedOrgs
	itemTen := w.kvTenantItems
	orgTen := w.kvTenantOrgs
	aoShared := w.aoShared
	aoTen := w.aoTenanted
	st := w.streamName
	c := w.consumerName

	pathExpr := func(rep Rep, tbl, target *worldTable, alias string) string {
		if rep == RepIndexed {
			return alias + ".org_link.name"
		}
		if tbl.tenanted {
			return fmt.Sprintf("(SELECT o.name FROM %s AS o WHERE o.tn = %s.tn AND o.id = %s.org)", target.name(rep), alias, alias)
		}
		return fmt.Sprintf("(SELECT o.name FROM %s AS o WHERE o.id = %s.org)", target.name(rep), alias)
	}

	var out []QueryAST

	// 1. Cross-tenant KV + path + bitmap index filter + ORDER BY.
	out = append(out, QueryAST{
		Name:     "cross_tenant_kv_path_bitmap",
		Store:    StoreKV,
		Tenanted: true,
		Ordered:  true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT x.tn, x.id, x.score, %s AS org_name FROM %s AS x WHERE (x.city = 'Tokyo' OR has(x.tags, 'x')) AND x.score IS NOT NULL ORDER BY x.tn, x.id",
				pathExpr(rep, itemTen, orgTen, "x"), itemTen.name(rep),
			)
		},
	})

	// 2. Shared KV + EXISTS over tenanted KV + IN over shared Append-Only.
	out = append(out, QueryAST{
		Name:    "cross_store_kv_exists_ao_in",
		Store:   StoreKV,
		Ordered: true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT x.id, x.score, %s AS org_name FROM %s AS x WHERE x.score IN (SELECT k FROM %s WHERE s IS NOT NULL) AND EXISTS (SELECT 1 FROM %s AS y WHERE y.tn = '%s') ORDER BY x.id",
				pathExpr(rep, itemShared, orgShared, "x"), itemShared.name(rep), aoShared.name(rep), itemTen.name(rep), t0,
			)
		},
	})

	// 3. Cross-store WITH CTE combining KV, Append-Only, and Stream via UNION ALL + GROUP BY.
	out = append(out, QueryAST{
		Name:    "cross_store_with_union_group_by",
		Store:   StoreKV,
		Ordered: true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"WITH src AS ("+
					"SELECT 'kv' AS kind, count(*) AS n FROM %s "+
					"UNION ALL SELECT 'ao' AS kind, count(*) AS n FROM %s "+
					"UNION ALL SELECT 'st' AS kind, count(*) AS n FROM %s"+
					") SELECT kind, sum(n) AS total FROM src GROUP BY kind ORDER BY kind",
				itemTen.name(rep), aoTen.name(rep), st,
			)
		},
	})

	// 4. Cross-store UNION (dedup) across shared & tenanted Append-Only + Stream counts.
	out = append(out, QueryAST{
		Name:    "cross_store_union_dedup_ao_kv",
		Store:   StoreAppendOnly,
		Ordered: true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT k AS v FROM %s WHERE s = '%s' UNION SELECT score AS v FROM %s WHERE score IS NOT NULL ORDER BY v",
				aoShared.name(rep), appendPrefix64+"a", itemShared.name(rep),
			)
		},
	})

	// 5. Append-Only ZoneMap 64B boundary equality & IN across all tenants.
	out = append(out, QueryAST{
		Name:     "ao_tenanted_zonemap_64b_boundary",
		Store:    StoreAppendOnly,
		Tenanted: true,
		Ordered:  true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT tn, k, s FROM %s WHERE s IN ('%s', '%s', '%s') ORDER BY tn, k, s",
				aoTen.name(rep), appendPrefix63, appendPrefix64+"a", appendPrefix95+"1",
			)
		},
	})

	// 6. Stream + scheduled_events + dead_letters cross-shard query (all tenants + NoTenant).
	out = append(out, QueryAST{
		Name:    "stream_scheduled_dlq_all_tenants",
		Store:   StoreStream,
		Ordered: true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT 'ev' AS src, tenant, type FROM %s "+
					"UNION ALL SELECT 'sched' AS src, tenant, type FROM scheduled_events(%s) "+
					"UNION ALL SELECT 'dlq' AS src, tenant, type FROM dead_letters(%s) "+
					"ORDER BY src, tenant NULLS FIRST, type",
				st, st, c,
			)
		},
	})

	// 7. Paginated dead_letters(c) WHERE tenant IS NULL ORDER BY dead_lettered_at DESC (B1 coverage!).
	out = append(out, QueryAST{
		Name:      "dlq_notenant_paginated_desc",
		Store:     StoreStream,
		Ordered:   true,
		Paginated: true,
		PageSize:  2,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT type, dead_lettered_at FROM dead_letters(%s) WHERE tenant IS NULL AND EXISTS (SELECT 1 FROM %s) ORDER BY dead_lettered_at DESC",
				c, st,
			)
		},
	})

	// 8. Paginated dead_letters(c) WHERE tenant = t0 ORDER BY dead_lettered_at ASC.
	out = append(out, QueryAST{
		Name:      "dlq_tenant_paginated_asc",
		Store:     StoreStream,
		Ordered:   true,
		Paginated: true,
		PageSize:  2,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT type, dead_lettered_at FROM dead_letters(%s) WHERE tenant = '%s' ORDER BY dead_lettered_at ASC",
				c, t0,
			)
		},
	})

	// 9. Paginated single-tenant KV with bitmap ORDER BY + WHERE.
	out = append(out, QueryAST{
		Name:      "kv_tenant_paginated_bitmap_order",
		Store:     StoreKV,
		Tenanted:  true,
		Tenant:    t0,
		Ordered:   true,
		Paginated: true,
		PageSize:  2,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT id, score, city FROM %s WHERE score IS NOT NULL ORDER BY score DESC, id ASC",
				itemTen.name(rep),
			)
		},
	})

	// 10. Paginated shared KV with REF path + ORDER BY.
	out = append(out, QueryAST{
		Name:      "kv_shared_paginated_path",
		Store:     StoreKV,
		Ordered:   true,
		Paginated: true,
		PageSize:  2,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT x.id, x.city, %s AS org_name FROM %s AS x ORDER BY x.city NULLS LAST, x.id",
				pathExpr(rep, itemShared, orgShared, "x"), itemShared.name(rep),
			)
		},
	})

	// 11. Paginated single-tenant Append-Only ORDER BY at DESC (timepage reverse scan).
	out = append(out, QueryAST{
		Name:      "ao_tenant_paginated_time_desc",
		Store:     StoreAppendOnly,
		Tenanted:  true,
		Tenant:    t1,
		Ordered:   true,
		Paginated: true,
		PageSize:  3,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT at, k, s FROM %s ORDER BY at DESC",
				aoTen.name(rep),
			)
		},
	})

	// 12. Paginated scheduled_events pinned to NoTenant ORDER BY visible_at DESC.
	out = append(out, QueryAST{
		Name:      "sched_notenant_paginated_desc",
		Store:     StoreStream,
		Ordered:   true,
		Paginated: true,
		PageSize:  1,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT type, visible_at FROM scheduled_events(%s) WHERE tenant IS NULL ORDER BY visible_at DESC",
				st,
			)
		},
	})

	// 13. Single-tenant KV query checking tenant isolation (routed only to one Data Shard).
	out = append(out, QueryAST{
		Name:     "kv_single_tenant_routing",
		Store:    StoreKV,
		Tenanted: true,
		Tenant:   t0,
		Ordered:  true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT id, score, city FROM %s WHERE city IS NOT NULL OR score >= 0 ORDER BY id",
				itemTen.name(rep),
			)
		},
	})

	// 14. Shared Append-Only vectorized GROUP BY + scalar function.
	out = append(out, QueryAST{
		Name:    "ao_shared_vector_group_by",
		Store:   StoreAppendOnly,
		Ordered: true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT k, count(*) AS cnt, sum(n) AS sum_n, min(b) AS min_b, max(s) AS max_s FROM %s WHERE k >= -1 AND k <= 3 GROUP BY k ORDER BY k",
				aoShared.name(rep),
			)
		},
	})

	return out
}

// GenerateTLPQuads generates 3-valued logic partitioning (p / NOT p / p IS NULL)
// quads across KV and Append-Only tables, including vectorized groupColumns vs
// row-by-row group comparisons.
func (w *World) GenerateTLPQuads() []TLPQuad {
	kvShared := w.kvSharedItems
	kvTen := w.kvTenantItems
	aoShared := w.aoShared
	aoTen := w.aoTenanted
	t0 := w.tenants[0]

	makeRowQuad := func(name string, store StoreKind, tb *worldTable, tn, proj, pred string) TLPQuad {
		mk := func(where string) Twin {
			suffix := ""
			if where != "" {
				suffix = " WHERE " + where
			}
			return Twin{
				Indexed: fmt.Sprintf("SELECT %s FROM %s%s", proj, tb.name(RepIndexed), suffix),
				Plain:   fmt.Sprintf("SELECT %s FROM %s%s", proj, tb.name(RepPlain), suffix),
			}
		}
		return TLPQuad{
			Name:        name,
			Store:       store,
			Tenant:      tn,
			Predicate:   pred,
			Original:    mk(""),
			TrueBranch:  mk("(" + pred + ")"),
			FalseBranch: mk("NOT (" + pred + ")"),
			NullBranch:  mk("(" + pred + ") IS NULL"),
		}
	}

	makeAOAggQuad := func(name string, tb *worldTable, tn, pred string) TLPQuad {
		mk := func(where string) Twin {
			suffix := ""
			if where != "" {
				suffix = " WHERE " + where
			}
			return Twin{
				Indexed: fmt.Sprintf("SELECT k, count(*) AS c, sum(n) AS s FROM %s%s GROUP BY k", tb.name(RepIndexed), suffix),
				Plain:   fmt.Sprintf("SELECT k, count(*) AS c, sum(n) AS s FROM %s%s GROUP BY k", tb.name(RepPlain), suffix),
			}
		}
		// CASE WHEN disables vecCompiler pushdown on WHERE, forcing row-by-row group.
		fallback := fmt.Sprintf("SELECT k, count(*) AS c, sum(n) AS s FROM %s WHERE CASE WHEN k IS NOT NULL THEN TRUE ELSE TRUE END GROUP BY k", tb.name(RepIndexed))
		return TLPQuad{
			Name:        name,
			Store:       StoreAppendOnly,
			Tenant:      tn,
			IsAggregate: true,
			Predicate:   pred,
			Original:    mk(""),
			TrueBranch:  mk("(" + pred + ")"),
			FalseBranch: mk("NOT (" + pred + ")"),
			NullBranch:  mk("(" + pred + ") IS NULL"),
			RowFallback: fallback,
		}
	}

	return []TLPQuad{
		makeRowQuad("kv_shared_nullable_score_city", StoreKV, kvShared, "", "id, score, city", "score > 1 AND city = 'Tokyo'"),
		makeRowQuad("kv_shared_decimal_float_or", StoreKV, kvShared, "", "id, amt, ratio", "amt >= 1.00 OR ratio = -0.0e0"),
		makeRowQuad("kv_shared_tags_and_g", StoreKV, kvShared, "", "id, g", "has_any(tags, ARRAY['x', 'z']) AND g > 2"),
		makeRowQuad("kv_tenant_nullable_between", StoreKV, kvTen, t0, "id, score, city", "score BETWEEN 0 AND 3 OR city IN ('Osaka', 'Kyoto')"),
		makeRowQuad("ao_shared_zonemap_boundary", StoreAppendOnly, aoShared, "", "at, k, b, s", fmt.Sprintf("s = '%s' OR b > 3", appendPrefix64+"a")),
		makeRowQuad("ao_tenant_null_predicate", StoreAppendOnly, aoTen, t0, "at, k, b, s", "b BETWEEN 1 AND 6 AND s IS NOT NULL"),
		makeAOAggQuad("ao_shared_vector_group_tlp", aoShared, "", "b > 4"),
		makeAOAggQuad("ao_shared_vector_group_zonemap_tlp", aoShared, "", fmt.Sprintf("s = '%s' OR k >= 1", appendPrefix64+"a")),
		makeAOAggQuad("ao_tenant_vector_group_tlp", aoTen, t0, "b >= 2 AND k <= 2"),
	}
}
