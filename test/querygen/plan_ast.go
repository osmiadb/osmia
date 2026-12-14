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
// equivalence).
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
}

// GenerateCrossStoreQueries generates cross-store queries combining KV (shared
// + TENANT KEY) and Streams/Consumers/DLQ with WITH, UNION, UNION ALL, EXISTS, IN, GROUP BY, and forward/backward
// QueryPage pagination.
func (w *World) GenerateCrossStoreQueries() []QueryAST {
	t0 := w.tenants[0]
	itemShared := w.kvSharedItems
	orgShared := w.kvSharedOrgs
	itemTen := w.kvTenantItems
	orgTen := w.kvTenantOrgs
	st, tst := w.streamName, w.tnStreamName
	c, tc := w.consumerName, w.tnConsumerName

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
				"CROSS TENANT SELECT x.tn, x.id, x.score, %s AS org_name FROM %s AS x WHERE (x.city = 'Tokyo' OR has(x.tags, 'x')) AND x.score IS NOT NULL ORDER BY x.tn, x.id",
				pathExpr(rep, itemTen, orgTen, "x"), itemTen.name(rep),
			)
		},
	})

	// 2. Shared KV + EXISTS over tenanted KV + IN over shared KV.
	out = append(out, QueryAST{
		Name:    "cross_store_kv_exists_in",
		Store:   StoreKV,
		Ordered: true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"CROSS TENANT SELECT x.id, x.score, %s AS org_name FROM %s AS x WHERE x.score IN (SELECT tier FROM %s) AND EXISTS (SELECT 1 FROM %s AS y WHERE y.tn = '%s') ORDER BY x.id",
				pathExpr(rep, itemShared, orgShared, "x"), itemShared.name(rep), orgShared.name(rep), itemTen.name(rep), t0,
			)
		},
	})

	// 3. Cross-store WITH CTE combining KV and Stream via UNION ALL + GROUP BY.
	out = append(out, QueryAST{
		Name:    "cross_store_with_union_group_by",
		Store:   StoreKV,
		Ordered: true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"CROSS TENANT WITH src AS ("+
					"SELECT 'kv' AS kind, count(*) AS n FROM %s "+
					"UNION ALL SELECT 'org' AS kind, count(*) AS n FROM %s "+
					"UNION ALL SELECT 'st' AS kind, count(*) AS n FROM %s"+
					") SELECT kind, sum(n) AS total FROM src GROUP BY kind ORDER BY kind",
				itemTen.name(rep), orgTen.name(rep), tst,
			)
		},
	})

	// 4. Cross-store UNION (dedup) across shared & tenanted KV.
	out = append(out, QueryAST{
		Name:    "cross_store_union_dedup_kv",
		Store:   StoreKV,
		Ordered: true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT tier AS v FROM %s UNION SELECT score AS v FROM %s WHERE score IS NOT NULL ORDER BY v",
				orgShared.name(rep), itemShared.name(rep),
			)
		},
	})

	// 6. Stream + scheduled_events + dead_letters CROSS TENANT query (every tenant).
	out = append(out, QueryAST{
		Name:    "stream_scheduled_dlq_all_tenants",
		Store:   StoreStream,
		Ordered: true,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"CROSS TENANT SELECT 'ev' AS src, tn, type FROM %s "+
					"UNION ALL SELECT 'sched' AS src, tn, type FROM scheduled_events(%s) "+
					"UNION ALL SELECT 'dlq' AS src, tn, type FROM dead_letters(%s) "+
					"ORDER BY src, tn, type",
				tst, tst, tc,
			)
		},
	})

	// 7. Paginated dead_letters(c) of the Stream without TENANT KEY ORDER BY _dead_lettered_at DESC (B1 coverage!).
	out = append(out, QueryAST{
		Name:      "dlq_notenant_paginated_desc",
		Store:     StoreStream,
		Ordered:   true,
		Paginated: true,
		PageSize:  2,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT type, _dead_lettered_at FROM dead_letters(%s) WHERE EXISTS (SELECT 1 FROM %s) ORDER BY _dead_lettered_at DESC",
				c, st,
			)
		},
	})

	// 8. Paginated dead_letters(tc) of the tenant t0 ORDER BY _dead_lettered_at ASC.
	out = append(out, QueryAST{
		Name:      "dlq_tenant_paginated_asc",
		Store:     StoreStream,
		Tenant:    t0,
		Ordered:   true,
		Paginated: true,
		PageSize:  2,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT type, _dead_lettered_at FROM dead_letters(%s) WHERE tn = '%s' ORDER BY _dead_lettered_at ASC",
				tc, t0,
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

	// 12. Paginated scheduled_events of the Stream without TENANT KEY ORDER BY _visible_at DESC.
	out = append(out, QueryAST{
		Name:      "sched_notenant_paginated_desc",
		Store:     StoreStream,
		Ordered:   true,
		Paginated: true,
		PageSize:  1,
		RenderFn: func(rep Rep) string {
			return fmt.Sprintf(
				"SELECT type, _visible_at FROM scheduled_events(%s) ORDER BY _visible_at DESC",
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

	return out
}

// GenerateTLPQuads generates 3-valued logic partitioning (p / NOT p / p IS NULL)
// quads across KV tables, over rows and over aggregates.
func (w *World) GenerateTLPQuads() []TLPQuad {
	kvShared := w.kvSharedItems
	kvTen := w.kvTenantItems
	kvOrgs := w.kvSharedOrgs
	kvTenOrgs := w.kvTenantOrgs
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

	// makeAggQuad groups the orgs table tb by tier: the key, the count, and
	// the sum of the ids of each group.
	makeAggQuad := func(name string, tb *worldTable, tn, pred string) TLPQuad {
		mk := func(where string) Twin {
			suffix := ""
			if where != "" {
				suffix = " WHERE " + where
			}
			return Twin{
				Indexed: fmt.Sprintf("SELECT tier, count(*) AS c, sum(id) AS s FROM %s%s GROUP BY tier", tb.name(RepIndexed), suffix),
				Plain:   fmt.Sprintf("SELECT tier, count(*) AS c, sum(id) AS s FROM %s%s GROUP BY tier", tb.name(RepPlain), suffix),
			}
		}
		return TLPQuad{
			Name:        name,
			Store:       StoreKV,
			Tenant:      tn,
			IsAggregate: true,
			Predicate:   pred,
			Original:    mk(""),
			TrueBranch:  mk("(" + pred + ")"),
			FalseBranch: mk("NOT (" + pred + ")"),
			NullBranch:  mk("(" + pred + ") IS NULL"),
		}
	}

	return []TLPQuad{
		makeRowQuad("kv_shared_nullable_score_city", StoreKV, kvShared, "", "id, score, city", "score > 1 AND city = 'Tokyo'"),
		makeRowQuad("kv_shared_decimal_float_or", StoreKV, kvShared, "", "id, amt, ratio", "amt >= 1.00 OR ratio = -0.0e0"),
		makeRowQuad("kv_shared_tags_and_g", StoreKV, kvShared, "", "id, g", "has_any(tags, ARRAY['x', 'z']) AND g > 2"),
		makeRowQuad("kv_tenant_nullable_between", StoreKV, kvTen, t0, "id, score, city", "score BETWEEN 0 AND 3 OR city IN ('Osaka', 'Kyoto')"),
		makeAggQuad("kv_shared_group_tlp", kvOrgs, "", "id > 1"),
		makeAggQuad("kv_shared_group_or_tlp", kvOrgs, "", "id = 1 OR tier >= 2"),
		makeAggQuad("kv_tenant_group_tlp", kvTenOrgs, t0, "id >= 2 AND tier <= 2"),
	}
}
