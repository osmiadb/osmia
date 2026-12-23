// Package backup ships shard WAL segments, watermarks, and content-addressed
// base checkpoints to one objstore.Store destination and deletes objects that
// no restore point inside retention can use.
//
// # State ownership and locking
//
// Shipper owns all mutable shipping state under mu: per-shard shipped LSNs,
// base generation counters, cut timestamps, WAL bytes since the last base,
// last completed send timestamps, the ref-counted in-flight object hash set,
// the active GC reference set, the sealed marker state, and failure-log edge
// tracking. mu is never held across store I/O, host calls, logging, or test
// hooks.
//
// A single background.Maintenance task named "backup" is the sole caller of
// upload, recovery, and GC steps. Stats, VerifyMarkerAtBoot, and Close may
// execute concurrently and synchronize through mu.
//
// # Marker state machine
//
// The marker state is a sealed set of three types:
//   - markerUnverified: the destination marker has not yet been confirmed to
//     belong to this database (for example when unreachable at boot). Nothing
//     is uploaded or deleted until a retry verifies ownership.
//   - markerVerified: the destination marker matches this database ID. Recovery
//     runs once before any upload or deletion.
//   - markerForeignHalted: the marker holds another database's ID.
//     backup_destination_in_use is logged once and the task stays idle without
//     sending or deleting anything.
//
// # WAL segment payload format
//
// Each shards/<id>/wal/<first>-<last>.wal object is wrapped in the backupfmt
// envelope (32-byte header + payload + 4-byte trailing CRC-32C). The payload
// is a sequence of length-prefixed, CRC-32C-checked frames:
//
//	metaLen(uint32le) | metaBytes(WalEntryMeta) |
//	entryLen(uint32le) | entryBytes(raw logentry) |
//	crc32c(uint32le over preceding frame bytes)
//
// # Upload and GC safety invariant
//
// Uploads and GC run in the same single task, and both cooperate through
// inFlightHashes and gcActiveRefs:
//   - A base upload adds each file's SHA-256 digest to inFlightHashes before
//     checking object existence on the destination.
//   - When a base writes manifest.pb, it adds every referenced digest into the
//     active GC pass's gcActiveRefs before removing the digests from
//     inFlightHashes.
//   - An abandoned base removes its digests from inFlightHashes without adding
//     them to gcActiveRefs.
//   - Before deleting any object, GC checks both gcActiveRefs and
//     inFlightHashes and verifies envelope.DatabaseID via GetRange(0, 32).
//   - After a restart, GC skips sweeping shards/<s>/objects/ until the shard's
//     first base trigger check or pending base attempt finishes, so already
//     uploaded objects are reused.
//
// # Loop invariants
//
//   - WAL pass: potential is target[s] - shippedLSN[s] with target[s] fixed at
//     pass start; each step writes at most one WAL object of at most 8 MiB of
//     frames (or one larger frame alone); later commits belong to the next
//     pass.
//   - Base upload: potential is unconfirmed held files then unsent bytes of
//     the current file; each step transfers at most one part (8 MiB, or
//     ceil(size / 10,000) if larger); the held file set is fixed at hold time.
//   - Retention GC: potential is keys after the listing cursor, which only
//     advances; each step processes one manifest, one deletion candidate, or
//     one 32-byte header check; only this task writes, adding at most one
//     object between two GC steps.
//   - Restart recovery: potential is prefixes and manifests not yet processed;
//     each step handles one prefix list, one manifest read, or one abort;
//     nothing is uploaded or deleted until recovery finishes.
package backup
