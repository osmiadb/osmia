// Package plan is the stage of SQL between bind and the executor. It takes a
// bound statement, and returns its plan: the key and the range of each read,
// and what the executor does with the rows.
//
// A plan is a function of the bound statement, so it depends only on the
// text of the statement, the catalog, and the kinds of the values of the
// parameters. It holds no value of a parameter: the executor evaluates the
// ends of each range with them. So a statement reads the same key and the
// same columns of a range in every run on the same catalog, and Reads gives
// them before the statement runs.
//
// The plan of a query is a tree of nodes, and each kind of node is a type
// that implements Node. The executor runs the nodes, and Reads walks the
// same nodes: a Scan is the one place that holds the table, the key, and
// the range of a read, for both.
//
// The plan of a query takes the clauses in one order, in query. The step of
// each clause is in the file of its area:
//
//   - query.go: the order of the steps, ORDER BY, LIMIT, and the items of
//     the SELECT.
//   - from.go: the items of FROM, their joins, and WHERE. source dispatches
//     each kind of FROM source at compile time via bind.SourceHandlers and
//     bind.MatchSource.
//   - scan.go: the scan of a table and its read/range types.
//     scan_select.go chooses the access path across key ranges and bitmap
//     plans, scan_keys.go derives the ranges of a primary key or a UNIQUE
//     key, scan_bitmap_lower.go lowers expressions to bitmap predicates,
//     scan_bitmap_fold.go folds composite key prefixes and merges sibling
//     ranges, scan_bitmap_query.go inspects bitmap predicates, scan_link.go
//     plans cross-link predicates and cross-link ORDER BY hops,
//     scan_order.go owns the canonical key-order and pagination eligibility
//     contract, narrow.go computes static narrowing widths and exact walk
//     consumption, and scan_reads.go attaches deduplicated EXPLAIN/OCC reads.
//   - cover.go: the columns that a scan gives.
//   - stream.go: the scan of a Stream, and the choice of its index and
//     range.
//   - tenant_range.go: the tenants that a read of every tenant reads.
//   - group.go: GROUP BY and HAVING. distinct.go: DISTINCT.
//   - union.go: UNION.
//   - node.go: the nodes that no area owns.
//
// Invariants of the planned representation:
//
//   - plan is the final stage that inspects *bind.Expr, *bind.Query,
//     bind.Nested, *bind.BoundSubquery, bind.SemiJoin, and bind.OrderSwitch.
//   - Finished plans retain only bind.EvalExpr, opt.Val[bind.EvalExpr],
//     bind.SubqueryRef, bind.PathRef, bind.SemiJoinID, bind.SemiJoinRef,
//     *bind.Path, and precomputed planner metadata (including Scan
//     column-dependency tables).
//   - Build-only state (such as raw Project items and SubqueryMeta) lives in
//     the builder local to Build and is never stored on finished Plan structs.
//   - Every production Node type has one field in NodeHandlers and one case in
//     MatchNode (walk.go).
//   - A cached *Scan or *BitmapPlan is immutable after planning. Execution
//     selects among pre-allocated immutable *ScanRead values (such as
//     BitmapPlan.OrderWidths and BitmapPlan.PKFallbackSource) rather than
//     mutating any *ScanRead.
//
// Internal rules for narrowing widths and read_scope:
//
//   - ScanRead.RangeCols is a scanplan.NarrowCols value (0 when unnarrowed,
//     never -1). ScanRead.Scope stores only the scope of an unnarrowed read:
//     ScopeFull (zero value), ScopeAdaptive, or ScopeCandidates. Read.ReadScope
//     reports "RANGE" whenever RangeColumns is non-empty, guaranteeing that
//     "RANGE" and non-empty range_columns agree by construction across tables,
//     events, dead letters, paths, and link checks.
//   - Static narrowing widths follow the same rules as runtime key extraction:
//     =, IN (values or query), has, IS NULL, IS NOT DISTINCT FROM, <, <=, >,
//     >=, BETWEEN, arithmetic intervals, and tuple IN narrow; NOT does not
//     narrow; matching is by column ID across indexes, primary keys, and
//     UNIQUE constraints; a conjunction stops at the first gap and after an
//     inequality; an OR narrows only when every arm together with the outer
//     conditions narrows at least one column, and each arm either constrains
//     at least one key column before its resolved width or has a narrowed
//     inner OR, reporting the widest arm (so ActiveNarrowWidth is monotone in
//     pulled-back semi-joins); tuples remain paired.
//   - A condition that an ordered walk consumes exactly (including leaves
//     inside a nested AND of an OPTIONAL item) emits no separate read row.
//     For OrderBy[0], OPTIONAL is opened only to check exact consumption, so
//     the required width stays 0.
//   - For primary key or UNIQUE order, width comes from the whole WHERE. For
//     OrderBy[0], width comes from the whole WHERE unless ExtraNullWhere is
//     set (width 0, consumes nothing). For OrderBy[0] with width 0, Scope is
//     ScopeAdaptive only when bp.Where keeps a residual bitmap condition that
//     does not always cover the index (a single NotPred on IsNullPred covers
//     the whole index and is ScopeFull). For OrderBy[1:], an index narrowed by
//     the whole WHERE reuses that RANGE read; otherwise it adds an unnarrowed
//     ScopeCandidates read. For a 1-hop cross-link order, matching uses the
//     full path read name and OrderIndexID; width 0 is always ScopeFull.
//   - Reachable widths of a key or ordered walk with top-level semi-joins are
//     computed in polynomial time (never over all 2^N subsets), collapsing
//     semi-join groups with identical column-state signatures and allocating
//     one immutable *ScanRead per width (ScopeAdaptive for width 0 when a
//     semi-join can narrow the walk, else ScopeFull; RANGE for > 0).
//     SemiJoinPred.Leaf holds no OrPred. For non-bitmap Range plans and bitmap
//     plans with no base OrPred, the 2n+2 probes are exact (0 missing, 0
//     surplus). When base OrPreds are present, exactness for intermediate
//     widths strictly between minW (none pulled) and maxW (all pulled) with
//     multi-column semi-joins is NP-complete; reachableOrderWidths runs
//     polynomial unit propagation and greedy witness search and emits an
//     unrefuted intermediate width conservatively so planning stays strictly
//     polynomial and 100% sound (0 missing widths).
//   - A cross-link inside OR or a compound NOT always pulls back and emits
//     only its pull-back read. Each pull-back owns its own *ScanRead and is
//     never merged with a local key read. On a 0-bitmap origin, pullable means
//     1-hop, non-nullable, and PK-prefix with no OrderByKey walk; if any
//     required pullable link exists, the origin emits PRIMARY_KEY [] ADAPTIVE
//     plus one prefix read per pullable link, else PRIMARY_KEY [] FULL. On a
//     bitmap origin with no required local bitmap condition and no order walk,
//     each top-level link also emits an unnarrowed ADAPTIVE fallback source
//     inheriting optional (PRIMARY_KEY for PKPrefix or sole-PK first non-tenant
//     column, else the INDEX of that column).
//   - A bitmap plan whose WHERE has no SemiJoinPred omits the pull-back read
//     only from EXPLAIN rows while keeping it in Scans(p). When a plan has a
//     SemiJoinPred, PKFallbackSource (PRIMARY_KEY [] ADAPTIVE) is allocated
//     only when there is no other required local condition, no required link,
//     and no order.
//   - Within one scan occurrence (position, object, path, check), reads with
//     the same key type, key name, and range columns merge with optional as
//     logical AND and scope precedence ScopeFull > ScopeAdaptive >
//     ScopeCandidates. Reads sort by key rank, key name, and then length of
//     range_columns ascending (shortest first). Read.same compares the
//     occurrence without optional and scope. When a key of the top read or
//     order has multiple widths, only the shortest width carries top,
//     sort_branch, and key_ordered.
package plan
