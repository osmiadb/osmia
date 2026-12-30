// Package outboxstage decides the persistent state of EMIT ASYNC INTO
// operations over a kvstage.Stage and isolates all outboxkey, inbox_dedup,
// and retired_dedup encodings behind a unidirectional DeliverTarget boundary.
//
// # Boundary
//
// The package does not import streamkey, consumerkey, tablekey, bitmap, ring,
// or cron. All target Stream or Queue checks, capacity enforcement, and event
// appending flow through DeliverTarget. Pause status and receiver fence status
// flow through HoldTarget, which DeliverTarget embeds.
//
// # Invariants
//
//   - For every emitted event that remains in the outbox, its entry key and
//     payload key exist, and the sender stats, shard stats, group metadata,
//     sender hour count, shard hour reference count, group age index, and
//     destination index agree on its count, size, and oldest commit time.
//   - A group quota or sender quota violation returns TENANT_QUOTA_EXCEEDED,
//     and a Global Shard quota violation returns BUFFER_FULL, each with limit
//     metadata set to "outbox".
//   - HeldDelivery defers OutboxDeliver when OutboxPaused is true and fails
//     with TENANT_FENCED when ReceiverFenced is true, without staging writes.
//   - Deliver rejects an event whose commit time is not strictly before the
//     delivery commit time, deduplicates against inbox_dedup and
//     retired_dedup (including un-swept older hours), honors receiver cutoffs,
//     and writes inbox_dedup for every event appended through DeliverTarget.
//   - Keys carrying the entry LSN (positions and pending-retire lists) set
//     UsedLSN so the caller can verify the Journal assigned Next.
//   - PurgeSender removes a sender's metadata, hourly payloads, and shard
//     references while keeping up to commitrequest.MaxOutboxEvents IDs per
//     group to retire. PurgeReceiver removes inbox_dedup and retired_dedup
//     keys for the receiver while keeping its fence.
package outboxstage
