// Package backup ships shard WAL, base checkpoints, and retention decisions
// to one objstore.Store destination through a ledger of immutable log items
// and commits, and restores or clones databases from them.
//
// # State ownership and locking
//
// internal/backup/internal/ledger owns the destination log, the commit chain,
// the local record in the data directory (<data-dir>/backup-state), the proof
// of commits, and History.Search (the sole mapping from a timestamp to a
// commit).
//
// Shipper decides when a WAL pass, a base upload, and a retention run execute
// and what each one sends. Shipper is the sole caller that releases local
// CommitLog WAL via Host.MarkShipped, and it does so only for a commit proved
// by a Look begun after the commit was made.
//
// A single background.Maintenance task named "backup" is the sole caller of
// Step. Because nothing wakes the task after Start, every non-error Step
// return on an open Shipper must be Now or a positive After duration; all
// deadline waits go through waitUntil so an already-due pass returns Now
// instead of Idle, which would park the task permanently. Fields before
// mu belong exclusively to that task. Stats, VerifyDestinationAtBoot, Start,
// and Close synchronize through mu, which is never held across store I/O,
// host calls, logging, or test hooks.
//
// # Commits, cuts, and bases
//
//   - Each WAL pass obtains one closed cut stamp and wall-clock date W read at
//     the same moment across all shards from Host.CloseCut and includes every
//     entry up to that cut stamp and none after it. Each commit stores the cut
//     date only when it differs from the cut stamp, along with the place of the
//     preceding commit that carries its own cut date. Small WAL payloads (up to
//     256 KiB total per commit) are stored inline in the commit; larger
//     payloads are written as external objects named with commit sequence, boot
//     sequence, object counter, and hash prefix.
//   - A base checkpoint enters a commit's BaseState only after the preceding
//     commit's cut time has reached the base's cut time and its end LSN has
//     reached the base's checkpoint LSN.
//   - A local WAL gap marks subsequent commits unrestorable until every shard
//     with a gap has a base covering past the gap in the state; the commit that
//     transitions Restorable back to true has a strictly later cut time than
//     the commit before it. Entering and leaving a gap emit
//     backup_unrestorable_started and backup_unrestorable_recovered once each.
//   - Without new entries, a keepalive commit runs once a minute on the
//     monotonic clock (advancing only the cut time) so backup_restorable_to
//     stays current and a copy started after that commit is refused.
//   - Lag is elapsed monotonic time since the last pass that found everything
//     sent (while idle, only when the latest restorable commit is also proved).
//     Unshipped WAL bytes still count until Look proves the commit and releases
//     local WAL.
//   - backup_restorable_to reports the date of the last restorable commit.
//     backup_restorable_from reports the earlier of OldestTime and that date.
//
// # Base uploads and file reuse
//
//   - A base is triggered when WAL bytes since the previous base exceed
//     max(lastLiveBytes, 4 MiB) after the 5-minute monotonic upload-end
//     cooldown, when 156 hours have passed since the previous base's wall or
//     monotonic cut time, when the shard has no base yet, or when the shard has
//     a WAL gap.
//   - A base reuses file object keys only from the immediately preceding
//     state's base of the same shard, so file lifetimes stay contiguous and
//     one manifest per shard suffices for retention. Re-uploaded content gets
//     a new object key carrying boot sequence and object counter.
//   - Each file from a HeldCheckpoint is read twice: Check supplies the
//     checksums before naming and uploading, and Open withholds the last byte
//     if bytes changed. Multipart uploads buffer the current part so retries
//     do not re-read disk. The manifest payload, key, and walFrom are built
//     once and reused across retries.
//   - DISK_FULL defers queued bases and releases active holds without marking
//     the base subsystem as failing. An upload without byte progress for 2
//     minutes aborts and releases the hold.
//
// # Retention
//
//   - Retention runs once an hour, checking the log at round start before any
//     listing or deletion.
//   - Each round first handles what the previous Close item closed once at
//     least gcGrace (1 hour) has passed since that Close item was written.
//     While the last log item is a start after log/1, the server deletes
//     nothing during its first hour on the monotonic clock since startup.
//     Histories are discovered strictly under h/<DestinationID>/ using SkipTo
//     and AfterHistory so list work scales with histories present rather than
//     log length. Across histories with indices in the log: the current
//     history drops closed commits/WAL and unused older base files; open
//     ancestors also drop commits, WAL, and files sent after the cut's base
//     manifests; histories before the closed place drop all commits/WAL and
//     files not named by the oldest retained bases; any other history (such as
//     a losing draft with the same index as the winner or a history branched
//     behind) is removed entirely; and indices beyond the log are untouched.
//     Unfinished uploads follow the same history rules, comparing process boot
//     numbers only within the current history.
//   - Deletions wait until a commit made after listing up to 10,000 names is
//     proved. A round with more names continues immediately without waiting
//     another hour, and a failed round retries immediately on the next wake.
//   - After sweeping, the round maps Host.DeletableUpTo() - retention via
//     History.Search (choosing the earliest commit of equal cut when falling
//     back to the last restorable commit before the edge), computes the
//     earliest WAL commit needed by that commit's bases and its OldestTime, and
//     calls ledger.Close even when no place moves. A Close item accepted from
//     another writer with a different retention emits
//     backup_closed_with_different_retention.
//
// # Clock error limits
//
//   - While the wall clock runs ahead, ranges close too early by at most 24
//     times the length of the error plus 25 minutes.
//   - A jump of the wall clock during the hour before a deletion can break a
//     restore reading at that moment; start the restore again.
//   - After a clock that ran ahead, ranges close and files are deleted late by
//     at most the length of the error, so deleted data stays at the destination
//     that much longer.
//   - When a base was taken while the wall clock was ahead and the server
//     restarts often, the next base runs late by the length of the error.
//   - No date selects a state from the wrong time itself when later entries
//     carry earlier dates.
//   - Date search inspects commit dates. When the wall clock steps back over
//     a target date and forward again between two commits (normally one minute
//     apart, or longer while the destination does not answer), the restore does
//     not observe that dip and selects the earlier state.
//   - After a clock that ran behind, any target date between the wrong date
//     and the start of the error selects the state right after the error (also
//     when the target precedes OldestTime), and restore output notes that the
//     clock went back.
//   - When the first base was uploaded while the wall clock was ahead,
//     backup_restorable_from shows the same date as backup_restorable_to for
//     the length of the error. Restoring to an earlier date still works.
//   - Takeover displays the stamp of the last local entry as its time.
//
// # Boot verification, permanent halts, and clock reads
//
//   - Claim claims an unused destination for a database that does not yet have
//     an identity in Meta (or resumes an open start already recorded in
//     <data-dir>/backup-state). When the data directory exists, Claim holds an
//     exclusive LockDir on it (creating no file inside it) from before the
//     first read of the record until it returns; when it does not exist, Claim
//     performs read-only destination checks first, and then creates and locks
//     the directory. Only the holder of the lock removes a directory that it
//     created, so a claim that cannot take the lock removes nothing. Under the
//     lock, Claim refuses a directory whose restore or clone did not finish
//     (CheckDataDirReady), before it writes anything there or at the
//     destination, refuses with DirInUseError when RequireNoDatabase is set and wal/ exists,
//     removes any stale backup-state.tmp, refuses a record that names an earlier
//     database, reads log/1, the legacy marker, and one bounded ListPage over
//     log/0000000000 after log/1, probes conditional create before writing
//     locally, persists a fresh item ID (reusing any open start identity in the
//     record) durably in <data-dir>/backup-state, sends log/1 at most once and
//     reads it back regardless of result (retrying up to 3 distinct IDs when
//     absent), removes only this URL's open start (deleting backup-state when
//     empty) when another writer won log/1, and never settles the start (Boot
//     settles it after Meta stores the identity).
//   - CheckNoOpenStart returns OpenStartWithoutDestinationError when opening a
//     data directory without --backup-url (or offline create-admin-token) and
//     backup-state holds an open start. NewIdentityWithoutDestination runs that
//     check and makes the identity under the lock of Claim.
//   - VerifyDestinationAtBoot rejects incompatible formats, foreign databases,
//     other branches, superseded histories, history conflicts, missing
//     confirmed logs/commits, and destinations lacking conditional create with
//     DestinationError (exit code 3). When the destination is unreachable at
//     boot, an existing database starts and checks on first contact, unless
//     the record holds a durable superseded mark matching the database
//     identity, in which case startup is refused with DestinationError.
//   - A superseded history encountered after boot (including during first
//     contact, look, GC check, close, stepHalted, or SendRest) returns TakenOverError
//     (implementing halt.Ended) after persisting the superseded mark, stopping
//     the process with backup_superseded and exit code 3. Other refusals
//     encountered after boot permanently halt shipping and retention
//     (recording backup_halt_reason and emitting backup_history_conflict,
//     backup_destination_missing, or backup_destination_in_use) while
//     continuing Look every 5 seconds and keeping the service running.
//   - After Close on a planned stop, SendRest ships remaining WAL and any
//     missing or gap-covering base checkpoint (within Config.LastSend) and
//     proves the resulting restorable commit with a look, logging
//     backup_behind_at_stop if anything remains unsent. A superseded history
//     that SendRest finds returns TakenOverError in its place, without
//     backup_behind_at_stop. If shipping was
//     already permanently halted, SendRest sends nothing, emits no
//     backup_behind_at_stop event, and leaves the halt reason intact.
//   - Shipper.now is the sole function reading the wall clock and monotonic
//     clock in Shipper.
//
// # WAL segment payload format
//
// Inline and external WAL payloads hold a sequence of length-prefixed,
// CRC-32C-checked frames:
//
//	metaLen(uint32le) | metaBytes(WalEntryMeta) |
//	entryLen(uint32le) | entryBytes(raw logentry) |
//	crc32c(uint32le over preceding frame bytes)
//
// # Offline reading, restore, and pre-start fixup
//
// OpenSnapshotReader opens the destination read-only without writing to it,
// distinguishing empty destinations, old-format destinations, and histories
// with no restorable commit yet. RestoreWindow is the closed date interval
// [TMin, TSafe], where TSafe is the date of the last restorable commit and
// TMin is the earlier of OldestTime and TSafe. Explicit target dates are
// rejected above TSafe and resolved through ledger.History.SearchDate
// (rejecting targets before OldestTime only when no dated commit at or before
// the target exists). A restore without a target date ends at the cut stamp of
// the last restorable commit.
//
// # Takeover and BackupSource lifecycle
//
// Takeover uploads commit 1 and all initial shard bases (reusing files from
// the parent cut's base manifests) before switching the active history with a
// single exclusive log create. It advances termclock's watermark floor before
// sending commit 1 so post-takeover entries never precede the cut time. The
// local directory opens with RetainUntilShipped enabled and no background
// compaction or WAL release.
//
// RevertTakeoverSending reverts TakeoverSending to TakeoverNone on every exit
// before TakeoverAsked is saved (and joins any revert error with the returned
// error). Once TakeoverAsked is saved, only OutcomeLost (atomically writing
// SupersededMark for an existing directory) or OutcomeClosed clears it back to
// TakeoverNone. A won takeover promotes its draft into Histories[0], updates
// Meta identity (and pauses unfinished jobs for restored directories), and
// clears Source and any stale SupersededMark or open-start-only entries of
// other identities during the first server start (regardless of --backup-url).
// Restore writes BackupSource, RecordStore.MarkLocalChange sets
// BackupSource.FirstLocalChange on the first client-initiated change, and only
// FinishTakeover and Ledger.save (on a new empty destination's confirmed log/1)
// clear BackupSource and its mark together in one write.
//
// Restore stages files strictly through a vfs.OpenRoot handle owned by
// internal/backup/internal/newdir inside <data-dir>/.osmia-restore-<hex>
// (syncing newly created ancestor directories and marking the target with
// .osmia-restore-in-progress until the final publish step), replays tenant
// shards <= cutTime, Global >= maxRefLSN, and Meta >= (maxCatVer,
// maxShardMapEpoch) while verifying WAL continuity and frame LSNs, applies
// FixupRestore or FixupRestoreQuiesced via ApplyPreStartFixup in two passes,
// seeds CommitLog from post-fixup AppliedLSN values, and publishes through
// newdir.Staging.Commit (moving top-level entries up, removing the empty
// staging dir, and removing the mark as the commit point). On error,
// newdir.Staging.Abort removes the staged entries and mark (and removes
// <data-dir> if Restore created it).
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
// refuses a source directory with an unfinished restore/clone mark, copies
// shards into a confined staging directory inside the target via
// internal/backup/internal/newdir, scans the source WAL read-only, replays
// post-checkpoint entries while verifying shard-set equality against Meta's
// shard_map, per-shard AppliedLSN == committedLSN, and
// ref_lsn/catalog_version/shard_map_epoch lower bounds, applies FixupClone
// with PausedAt set to the wall clock at command time, and publishes through
// newdir.Staging.Commit.
//
// FixupClone derives the key-kind ranges it clears on Meta, Global, and every
// tenant shard from the exhaustive clearedOnClone table.
package backup
