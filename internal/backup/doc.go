// Package backup ships shard WAL segments, watermarks, and content-addressed
// base checkpoints to one objstore.Store destination and deletes objects that
// no restore point inside retention can use.
//
// # State ownership and locking
//
// Shipper owns all mutable shipping state under mu: per-shard shipped LSNs,
// recovered base checkpoint LSNs, base generation counters, last base wall and
// monotonic cut and upload end timestamps and live byte counts, WAL bytes since the last base,
// per-shard high timestamps, last completed send timestamps, the ref-counted
// in-flight object hash set, the active GC reference set, the sealed marker
// state, and per-subsystem failure state. mu is never held across store I/O,
// host calls, logging, or test hooks.
//
// A single background.Maintenance task named "backup" is the sole caller of
// upload, recovery, and GC steps. Stats, VerifyMarkerAtBoot, and Close may
// execute concurrently and synchronize through mu.
//
// # Marker state machine
//
// The marker state is a sealed set of three types:
//   - markerUnverified: the destination marker has not yet been confirmed to
//     belong to this database and enforce conditional create (If-None-Match:
//     *). Nothing is uploaded or deleted until verification succeeds,
//     including a self-probe when an own-DB marker already exists.
//   - markerVerified: the destination marker matches this database ID and
//     passed the conditional-create self-probe. Recovery runs once before any
//     upload or deletion.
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
// # Check of the content of the files
//
// An object or a stream never holds a file whose bytes are not the bytes that
// the name of the file stands for. A base upload and an online clone read each
// file that they send from a HeldCheckpoint twice. HeldCheckpoint.Check reads
// it first, and gives the checksums that name the object and that go into
// manifest.pb and CloneShardBegin. The reader of HeldCheckpoint.Open reads it
// for the send, and withholds the last byte when the bytes changed after
// Check, so that a changed file never becomes a whole object. A part of an
// object that the destination did not take is sent again from memory. Restore,
// CloneRemote, and CloneLocal (through TakeSnapshot) check each file with
// statemachine.CheckFile, whether or not its sender did.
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
//   - If a base is abandoned after attempting Put(manifest.pb), any active GC
//     pass is reset and gcDue is set so GC re-lists manifests before sweeping.
//   - If a base is abandoned before attempting Put(manifest.pb), it removes its
//     digests from inFlightHashes without adding them to gcActiveRefs.
//   - If AbortIncomplete fails during abandonBase, gcDue is set so GC sweeps
//     this database's orphaned incomplete uploads under "shards/", its own
//     watermarks key, and marker.
//   - Before deleting any object, GC checks both gcActiveRefs and
//     inFlightHashes and verifies envelope.DatabaseID via GetRange(0, 32).
//   - An unreadable or corrupt manifest stops GC deletions and recovery with an
//     error; only a cleanly decoded manifest with a foreign DatabaseID is
//     skipped.
//   - After a restart, GC skips sweeping shards/<s>/objects/ until the shard's
//     first base trigger check or pending base attempt finishes, so already
//     uploaded objects are reused.
//
// # Decisions from the names on the destination
//
// The package drops local WAL, reuses objects in a base, and deletes objects
// and manifests because of the names that the destination shows, or does not
// show. An objstore.Store gives only answers that a loss of power does not
// change, so no caller here syncs a directory or checks an object again. A
// restore decides nothing about the destination, and takes the weaker
// objstore.Reader, which the Shipper cannot take.
//
// # Failure reporting and DISK_FULL
//
// Destination failure state is tracked per subsystem (marker, recovery, WAL,
// base, GC). backup_failing is emitted once when any subsystem enters failure,
// and backup_recovered is emitted only when all subsystems are healthy.
// DISK_FULL defers queued base checkpoints and aborts active base holds
// without marking the base subsystem as failing, allowing WAL shipping and GC
// to proceed.
//
// # Loop invariants
//
//   - WAL pass: potential is target[s] - shippedLSN[s] with target[s] fixed at
//     pass start; each step writes at most one WAL object of at most 8 MiB of
//     frames (or one larger frame alone), split at any pending recovered base
//     LSN or active base cutLSN; WAL ships even before a shard's first base
//     completes; later commits belong to the next pass.
//   - Base upload: potential is unconfirmed held files then unsent bytes of
//     the current file; each file progresses through the sealed baseFilePhase
//     variants; each step transfers at most one part (8 MiB, or ceil(size /
//     10,000) if larger); the 156h periodic cadence is measured from the wall
//     and monotonic cut time, and the 5m cooldown from the wall and monotonic
//     time at which the upload ended, so that retention GC has its turn however
//     long an upload takes; manifest.CutTime stores the checkpoint's
//     LeaderTime, or the cut time when the checkpoint has no entry; after a
//     restart both are measured from manifest.CutTime.
//   - Retention GC: list calls use ListPage and ListIncompletePage with page
//     size <= 1,000 and key-based cursors that only advance; each step fetches
//     one page, reads one manifest, deletes one candidate, or aborts one
//     orphaned incomplete upload belonging to this database's shards, its own
//     watermarks key, or marker. gcDue is cleared when a pass starts (not when
//     it completes) and restored when Step discards a failed pass, so a base
//     completing or abandoning mid-pass schedules an immediate follow-up pass.
//   - Restart recovery: list calls use ListPage and ListIncompletePage (under
//     "shards/", this database's watermarks key, and marker only) with page
//     size <= 1,000 and advancing cursors; manifest and abort indices advance
//     only on success or ErrNotFound; shippedLSN starts at the oldest retained
//     base (or 0) and advances contiguously, jumping to a newer retained base's
//     contiguous WAL end LSN only on ErrRangeReclaimed.
//
// # Offline reading, restore, and pre-start fixup
//
// OpenSnapshotReader scans a destination read-only (watermarks before shards,
// with bounded re-scans on concurrent objstore.ErrNotFound) without mutating
// identity or touching any data directory, enforces supported envelope and
// manifest versions, rejects mixed DatabaseID values with each database's
// [TMin, TSafe) window, and reconstructs the active shard set from Meta's
// shard_map history per contiguous run of each base checkpoint.
//
// Restore stages files strictly through a vfs.OpenRoot handle inside a sibling
// .osmia-restore-<hex> directory (syncing newly created ancestor directories),
// replays tenant shards <= target, Global >= maxRefLSN, and Meta >= (maxCatVer,
// maxShardMapEpoch) while checking WAL continuity strictly from each selected
// base up to the shard's cut LSN and verifying frame LSNs against segment keys,
// applies the sealed FixupMode (FixupRestore, FixupRestoreQuiesced, or
// FixupClone) via ApplyPreStartFixup in two passes: it reads Meta's 0x08
// descriptors and LeaderTime, reconciles Data-Shard active_dml_job (0x2a)
// records first (killing jobs referencing missing tables or surviving Meta
// DMLReservations while preserving 0x2b subkey 0x03, and pausing surviving
// RUNNING/FAILED jobs), and
// then writes one Meta entry that pauses unfinished 0x06 jobs (RUNNING DDL/DML
// and FAILED DML), updates matching 0x08 PendingDDL and DMLReservation headers,
// kills cross-tenant DML jobs missing a table (excluding their cleared
// reservations from the Data-Shard kill check), and reconciles table_job_lease
// (0x29) to surviving 0x2a jobs so startup catalog sync distributes paused
// descriptors before job workers start), seeds CommitLog from post-fixup
// AppliedLSN values, and publishes by atomic Rename plus durable parent
// SyncDir, removing staging (and dataDir if parent SyncDir fails) on error.
//
// # Online and offline clone
//
// Cloner serves at most one concurrent online Clone stream per node via an
// atomic single-flight flag; a concurrent caller immediately fails with
// SERVER_BUSY and metadata["limit"] = "clone_streams_in_progress". Before
// transferring shard s, StreamClone pins the shard's WAL clone floor at
// max(1, AppliedLSN(s)) before calling HoldShardCheckpoint, advances the floor
// monotonically to heldLSN+1 after the hold returns, advances it to lsn+1 as
// tail WAL entries drain, and clears every clone floor before sending
// CloneComplete and on every abort or cancellation path.
//
// After every shard base has transferred, StreamClone calls ReserveClosedCut
// to obtain T_cut, calls AdvanceWatermarkFloor(T_cut), and scans tenant
// shards, then Global, then Meta in drainFinalCut, stopping each shard at the
// first entry with LeaderTime after T_cut and verifying Global >= maxRefLSN,
// Meta >= maxCatalogVer, and Meta >= maxShardMapEpoch. StreamClone measures
// the 60s stall timeout only around stream send calls; during
// HoldShardCheckpoint, ReserveClosedCut, and file hashing it checks only
// context cancellation, PinnedCloneBytes > 4 GiB, and
// OldestPinnedCloneSegmentAge >= 55m (watching both blocking host calls on a
// child context so stalled flushes abort with SNAPSHOT_EXPIRED), while the
// pre-check rejects OldestSegmentAge >= 1h (both segment ages exclude empty
// segments and measure from the first written frame).
//
// CloneLocal acquires exclusive non-blocking locks only on existing source
// wal/LOCK and shard kv/lock files so it never mutates the source directory,
// copies shards into a confined sibling staging directory, scans the source
// WAL read-only, replays post-checkpoint entries while verifying shard-set
// equality against Meta's shard_map, per-shard AppliedLSN == committedLSN, and
// ref_lsn/catalog_version/shard_map_epoch lower bounds, applies FixupClone
// with PausedAt set to the maximum observed entry time, and publishes
// atomically.
package backup
