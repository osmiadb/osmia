// Package watchcheck validates Watch causal watermark consistency (WT-1),
// result-changing commit coverage (WT-2), bounded convergence across gap
// commits and history eviction (WT-3), send-boundary authorization and
// KILL WATCH enforcement (WT-4), and Phase 1 snapshot release with OLTP
// progress (WT-5). Active Watch termination under tenant fences (TN-4) is
// owned solely by package fencecheck.
//
// # Invariants
//
//   - RawTimeline decodes committed commitlog.FrameEntry records directly per
//     shard before BuildEpochCommits filters catalog-sync entries, retaining
//     CatalogVersion, LeaderTime, catsync 0x08/0x09 mutations,
//     TableDeleteRange cleanups, StreamAppend/StreamDelete object IDs, and
//     non-conflicting 0x07/0x25/0x26/0x27 writes.
//   - Names are tracked by (namespace ID, object name) and ObjectID, never by
//     bare unqualified strings, and no ShardMap epoch variable is shared
//     across shards.
//   - eventpage evaluates FROM <stream> (visible events, timed promotion, and
//     max_age expiry), FROM scheduled_events(<stream|queue>), FROM
//     dead_letters(<consumer|queue>) (with DLQ max_age expiry), 2-item
//     FROM <base>, unnest(...), page_size/page_token windows, and sqlmodel
//     queries (tables, LINKs, SHARED tables, subqueries, ORDER BY SWITCH) over
//     reconstructed raw-WAL state; sqlmodel NotRunForm or unmodeled query
//     errors fail explicitly rather than passing silently.
//   - KILL WATCH authorization is verified directly against unbound admin
//     authority without crediting stmtPrivUnmodelled.
//   - WT-5 evaluates snapshot release evidence with concurrent OLTP progress,
//     rejects non-positive idle thresholds, and never asserts global snapshot
//     age == 0 while concurrent reads run.
package watchcheck
