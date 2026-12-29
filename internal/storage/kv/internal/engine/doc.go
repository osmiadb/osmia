// Package engine is the storage engine: it takes batches into memtables,
// flushes them into data files, and reads a snapshot from the memtables and
// the files.
//
// # State
//
// The engine holds, under one lock:
//
//   - the state of the current manifest,
//   - the active memtable, which takes the batches, and at most one frozen
//     memtable, which waits for its flush,
//   - the number of the last batch, and its applied record.
//
// A batch gets the next number when Write takes it: the numbers start at 1
// at each open, and are only in memory. The applied record of the engine is
// the record of the last batch that has one, or the record of the manifest
// when no batch of this open has one. Each memtable keeps the record of its
// last batch that has one, for its flush.
//
// A snapshot holds the number of the last batch, the memtables, the state,
// and the applied record of one moment. View takes them under the lock, and
// takes a manifest.Hold of the state in the same critical section, so that
// the files of the state stay on the disk until the snapshot closes. The
// switch of a flush changes the state and the list of the memtables in one
// change under the same lock: it makes the new state current, and drops the
// flushed memtable. So a snapshot never holds the new state with the flushed
// memtable missing, nor the old state without it.
//
// # Calls
//
// The engine starts no goroutine. The owner calls Step or StepIfRoom while
// they report that they ran a step. A step is the flush of the frozen
// memtable, the rewrite of a data file, the merge of level 0, a push-down,
// or the rewrite of a value file, in the order of the steps below. One step
// runs at a time, but for the check of the liveness of the rewrite of a
// value file, which runs while other steps run. StepIfRoomWhile lets two owners share the steps: one runs
// them while a frozen memtable waits for its flush, which a Write and a
// Flush can wait for, and the other runs them while none waits. Freeze and
// Flush call the function Wake of the owner, so that it calls a step. A Write calls Wake only when it froze the active memtable:
// a Write that froze none changes no step that the order chooses, so it
// does not wake the owner.
//
// StepIfRoom chooses the next step, and runs it when the disk has room for
// it (see "The bound of a step" below). For the optional rows
// (RowValueBacklog, RowDensePushDown, and RowDenseLevel0), when the disk has
// no room, StepIfRoom re-chooses in the same call with optional rows disabled
// (from a fresh snapshot after a RowValueBacklog liveness scan, because that
// scan releases stepGate.mu); if no non-optional step exists, it returns the
// first Result with NoRoom set so the owner waits RoomRetryInterval instead
// of spinning. When a chosen
// non-flush step (after any optional row yields) lacks room and a frozen
// memtable waits, StepIfRoom and StepIfRoomWhile (when frozen is true)
// evaluate StepFlush directly, ignoring Level0RunsMax, and run the flush if
// the disk has room for it. When neither the chosen step nor the flush has
// room, StepIfRoom runs nothing and reports NoRoom, which is not a failure,
// so the owner waits RoomRetryInterval without spinning. While the disk is
// full, user writes are rejected before reaching the engine, and each
// fallback flush checks its own room bound. Because the merge of level 0 takes
// all runs of level 0, each run above Level0RunsMax makes the next level-0
// merge larger, and the DISK_FULL threshold (osmia_disk_write_stop_bytes,
// derived from StepBytesMax) rises by about the size of the extra runs until
// level 0 is merged back to Level0RunsMax runs or fewer. Non-optional rows are
// never skipped except by that flush fallback.
// Its result gives the kind and the row of the
// step, the bytes that it may write, the input that its bound counts, the
// bytes that it read and wrote, and whether a flush flushed a memtable that
// a Write froze because it was full.
//
// Plan returns what the owner needs to wait between the steps: the kind of
// the next step, whether a frozen memtable waits, whether the step is urgent
// (a frozen memtable waits, or RowUrgent or RowSlices chose it), and the
// earliest engine timestamp at which RowRewrite holds for a file (zero in
// InspectMode). StepBytesMax returns the most bytes that a step may write on the
// current state: the largest of the bound of the flush of each memtable, of
// the merge of level 0 with all the data files of the base level, of the
// push-down of each data file, and of the rewrite of each file. The
// threshold of the free space at which the owner refuses writes holds it,
// and the owner reads it again as the state changes. Stats returns the
// numbers of the metrics. A step adds the bytes that it wrote to
// Stats.Written in the change that makes its state the current one, under
// the same lock. So a call of Stats that shows the state of a step also has
// its bytes, and also while the step still removes the files that it
// replaced.
//
// Write acquires writeMu and appends the batch to the active memtable without
// waiting for a flush or for another goroutine other than a concurrent Write.
// An owner can hold its own lock around Write. The lock order is lock of the
// owner around Write -> Engine.writeMu -> stepGate.mu -> spillGate.mu ->
// versionState.mu -> pinPool.mu / memPool.mu.
//
// The step slot of the Pool, which Options.AcquireStep gives, is taken by an
// owner before a step (step slot -> stepGate.mu). Close holds stepGate.mu and
// takes the slot for each step of its flushes (stepGate.mu -> step slot).
// This cannot deadlock because the owner stops and joins each goroutine that
// steps the engine before calling Close.
//
// Write can take a function that the flush of its batch calls after the
// manifest that holds the batch is durable, before AfterFlush. The memtable
// of the batch keeps the function, so the flush of that memtable calls it.
// The owner releases there what only the durable state before the batch
// needs, such as a file that the batch retired. After a break no flush runs,
// so the engine calls no more of them.
//
// Write freezes the active memtable before the batch when the memtable is
// full (when it uses MemtableSize or more, or holds MemtableRangeDeletionsMax
// range deletions or more) and no frozen memtable awaits flush and no hold
// waiter blocks freezing. Otherwise Write marks a deferred freeze and
// appends directly to the active memtable, which may temporarily exceed
// MemtableSize and MemtableRangeDeletionsMax. Write puts its batch into the
// active memtable outside versionState.mu, and publishes its number under
// versionState.mu after the insert. A freeze does not run while a Write
// inserts into the active memtable: a freeze that is asked then runs when the
// Write ends (unless a frozen memtable or hold waiter still blocks it).
//
// Pool tracks active and frozen memtable bytes across engines. HasRoom is a
// pure check under the caller's lock, MakeRoom reads the limit once and
// freezes the largest active memtable without a frozen memtable when active
// memtables hold at least half of the limit, and OnFreed runs outside all
// locks after every flush and when a store closes or breaks. On the first
// break of any store in a Pool or when Pool.Close runs, HasRoom returns true
// and OnFreed runs so waiters do not hang. A break can happen in any call,
// also under a lock, so no call of an open Engine delivers it: its owner
// waits on Broken and calls NotifyBroken of the Pool. Open and Close of the
// Engine, which can run without such an owner, deliver it themselves.
//
// A batch with a delete of a range asks for no freeze. The range deletions
// of the active memtable stay in it with the other writes until the next
// freeze: a full memtable, Freeze, Flush, or Close. So routine range
// deletions with a few writes between them make one run of level 0 at the
// next freeze, not one small run for each deletion. The owner calls Freeze
// or Flush at each of its checkpoints, so no range deletion stays in a
// memtable past the next checkpoint. The flush stamps a narrowed file with
// the time at which Write took the oldest range deletion that overlaps it,
// not the time of the flush, so the wait in the memtable counts toward the
// rewrite of the file. A delete of an empty range deletes nothing: the
// memtable does not keep it.
//
// Freeze asks for a freeze of the active memtable, and does not wait. The
// freeze that is asked waits while a memtable waits for its flush, while a
// Write inserts into the active memtable, and while a FlushBusy waiter holds its slot (until the
// waiter retries ArmHoldAtFlush under its lock or gives up). So the waiter
// can arm its hold before the freeze runs. The freeze runs in the change that
// ends the last of these conditions. When the last FlushBusy hold releases
// and runs the freeze, the engine calls Wake.
// Flush asks for the same freeze, and waits until the batches
// that a Write finished before it are durable. An active memtable with no
// batch is not frozen: its flush would make nothing durable. So Flush
// returns at once when the manifest already holds each finished batch.
//
// Close runs the steps itself, in the goroutine of its caller, after the
// step that runs, until each batch is durable: the flushes, and the steps
// that are not optional and that the order puts before a flush when level 0
// is full. It runs no step of an optional row, so no such step takes the room
// that a flush needs. A frozen memtable for which the order has no step is a
// defect, which breaks the engine. Then Close
// closes the manifest and the open files. Step and Close take turns, so the
// owner may stop its goroutine before Close or not.
//
// # The bound of a step
//
// A step writes at most the raw bytes of the items of its input, itemOverheadOf
// for each of them, and fileOverheadOf for each new file (SE-11). The raw bytes
// of an item are base.Fixed.RawBytes: its key and its value, and its key
// once more and the checksums of its chunks when its value is large. The
// engine computes the bound before the step, from the manifest and the
// memtable:
//
//   - The input of a flush is the writes of its memtable, which counts their
//     raw bytes and their number. The flush writes at most one item for each
//     write.
//   - The input of a merge is the data files that it rewrites, and of the
//     rewrite of a data file that file. The manifest holds the raw bytes and
//     the number of the items of each data file. A merge writes a subset of
//     the items of its input.
//   - The input of the rewrite of a value file is its values. The manifest
//     holds their number and their bytes. Each value has its record and its
//     key in the file, so twice the size of the file less the bytes of the
//     values is at least the raw bytes of the values as items.
//
// Each item that the step writes goes into a data file in the form that its
// input had, or, when the step moves its large value into a value file, as a
// reference. A data file holds at most the raw bytes of its items,
// datafile.ItemOverhead for each item, and datafile.FileOverhead (see the
// package datafile). A value file holds at most the records and the keys of
// its values, valuefile.ValueOverhead for each value, and
// valuefile.FileOverhead. The raw bytes of a large value count its record
// and its key in a value file, so a moved item adds at most the reference
// (base.ValueRefSize) and valuefile.ValueOverhead to what a data file holds
// for an item: itemOverheadOf is the sum. fileOverheadOf is the larger of the
// two overheads of a file. The bound holds for keys of at most
// base.MaxKeySize bytes, the keys of the Table / State layer. Write refuses
// a batch with a longer key, or a longer bound of a range: the callers never
// write one, so it is a defect of the DB. The error has no mark of the disk,
// so the owner stops the process with bug_detected. Write takes no part of
// that batch, and the engine stays usable, because nothing changed.
//
// Before the step, the engine does not know how many files it writes. It
// counts the most files that the step may write: a new data file after the
// item at which a file reached DataFileSizeTarget, before each slice of the
// destination in the range of its input that is not an input, and before
// each data file of the level after the destination that overlaps that
// range, and a new value file at ValueFileSizeTarget and for each group of
// at least ValueSplitMin bytes. The Size of a data file is at most the bound
// of the items that it holds, so a file that ends at DataFileSizeTarget takes
// at least DataFileSizeTarget less fileOverheadOf of the bound of the input,
// and each data file holds an item. The result of the step holds that bound,
// MayWrite, and the input that it counts.
//
// After each step, in each build, the engine checks that the step wrote at
// most its bound with the files that it wrote, and at most the bytes that it
// may write (SE-11), and that a step that is not a flush may write at most
// the bound of its kind that StepBytesMax takes on the state before it. The
// check reads only the manifest. A failed check breaks the engine, with an
// error that names the invariant.
//
// # Time
//
// The engine operates under a sealed TimelineMode:
//
//   - InspectMode (or nil): read-only inspection. It schedules zero rewrites,
//     writes zero manifest bytes, and accepts any valid Verified timestamp.
//   - LiveTimeline: binds the engine to a cumulative-uptime timeline anchored
//     at base.UptimeOrigin() (1970-01-01T00:00:01Z) with a non-zero TimelineID.
//
// In LiveTimeline mode, the time of the engine is the later of
// base.UptimeOrigin().Add(max(0, LiveTimeline.Now())) and the newest time
// that the engine saw (State.newest). So the time of the engine never goes
// back within a timeline. Each step writes the time of the engine and the
// LiveTimeline.ID into its manifest. On Open in LiveTimeline mode, when the
// recorded TimelineID is absent or differs from LiveTimeline.ID, every
// non-zero RangeDeleted, every Verified, and State.newest are unconditionally
// re-based to localNow and persisted immediately in a single manifest edit.
// When the TimelineID matches but any file lacks Verified, only missing
// Verified stamps are backfilled to localNow and persisted once.
//
// A batch with a delete of a range takes the time of the engine when Write
// starts. When TableDeleteRange carries a positive Elapsed duration, the
// origin timestamp is max(base.UptimeOrigin(), batchTime - Elapsed), and
// coalesced range deletions keep the oldest origin timestamp across all
// overlapping deletions (including later-seq deletions backdated earlier).
// The first batch inserted into a memtable in LiveTimeline mode also records
// oldestWrite. Because the owner checkpoints at least every 25m, each
// memtable flushes promptly and Verified reflects the memtable's oldest
// write (with State.newest staying within 25m of the memtable's writes at
// checkpoint time).
//
// Each DataFile and ValueFile records Verified (9-byte extension: present
// flag + UnixNano):
//
//   - StepFlush stamps memtable oldestWrite (falling back to cur.NewestTime()).
//   - StepMergeLevel0 and StepPushDown stamp min(Verified) across read inputs
//     while moved files keep their existing Verified.
//   - StepRewrite stamps cur.NewestTime(), except when at least one KindDelete
//     is retained because olderCursor finds an item for its key in an older
//     data file; then it stamps min(cur.NewestTime(), olderMinVerified), where
//     olderMinVerified is the minimum Verified across all older data files
//     holding kept-delete keys.
//   - StepRewriteValue clears RangeDeleted and stamps cur.NewestTime() on all
//     surviving, kept, or dissolved outputs.
//
// # Reads
//
// A get looks in one place at a time, from the newest, and stops at the
// first answer: the memtables from the newest, then the runs of level 0 from
// the newest, then the levels 1 to 6. In a memtable, the memtable decides
// from the write of the key and the deletes of ranges that hold it. In a
// run, the get finds the slice that holds the key, and asks the data file of
// the slice. It builds no iterator over the places.
//
// A walk has one source for each memtable and each run. It moves each
// source to its first item in the range. When one source has an item, the
// walk walks that source alone. Otherwise it merges the sources by key: for a
// key that several sources hold, the item of the newest source wins. An item
// with a delete mark hides the key. The walk of a memtable gives no key that
// a range deletion of the memtable hides, and gives the range deletions in
// the range: a range deletion of a memtable hides the key in each older
// source, because the memtables hold disjoint numbers and a newer memtable
// holds the larger ones. The files hold no range deletion.
//
// A data file is read through a datafile.Reader, which the engine opens on
// the first read of the file and keeps until the file leaves the disk. The
// Reader reads blocks through the cache of blocks, and the file through the
// cache of open files.
//
// The merges, the rewrites of data files, the check of the liveness of the
// rewrite of a value file, and the checks of the test-only build read the
// data files with datafile.PeekCache: they take a block
// that the cache holds, and keep no block that they read. A step walks whole
// files once, so the blocks that it would keep would drop the blocks that
// the reads use again and again.
//
// When the first item of a key in the state of a snapshot is a value
// reference, a get and a walk read the value whole from the value file of
// that state, through a valuefile.Reader, and check the checksum of the list
// of the chunk checksums and of each chunk. The engine opens the Reader of a
// value file on its first read, keeps it until the file leaves the disk, and
// reads the file through the cache of open files: the chunks of a value do
// not go through the cache of blocks. A first reference to a value file that
// the state does not name is a defect (SE-7), which breaks the engine. The
// engine has no read of a part of a value.
//
// # The flush
//
// The flush first applies the range deletions of the frozen memtable to the
// slices of the state, as the next section says. Then it walks the newest
// item of each key of the memtable: the memtable gives no write that a later
// range deletion of it holds, so the new files hold only the writes after
// the range deletions. Before it writes the first item, it decides which
// groups it splits, from the newest items of the memtable, as the section on
// the large values says. It drops a delete mark when no slice of the state
// after the range deletions holds its key, because no older item needs the
// mark to hide it. It writes the items into new data files under temporary
// names, and starts a new file when the file before it reached
// DataFileSizeTarget: a file ends after the item at which it reached the
// target. The number of a file in its step starts at 0, and the generation
// of a file is the generation of the manifest that the step writes. The
// files are one new run of level 0, the newest. The flush reads no existing
// file.
//
// The new state has the applied record of the last batch of the memtable
// that has one, or keeps the record of the state before. A memtable with no
// item to write adds no run: the flush only writes the manifest.
//
// # Range deletions
//
// Each data file of the state holds only batches older than each range
// deletion of the frozen memtable. Each data file written by this build
// records KeyRanges in the manifest: a bounded, conservative, sorted,
// non-overlapping, non-touching superset of its keys (grouped by GroupFunc,
// bounds truncated conservatively to MaxDataFileKeyRangeBound bytes, and
// coalesced by longest common lower prefix down to MaxDataFileKeyRanges).
// The deleted range is the union of the range deletions of the memtable. The
// flush applies it to each slice of each run, and reads no file:
//
//   - for a data file with KeyRanges, the flush clips KeyRanges to the file's
//     slices and subtracts the deleted range. If no key range overlaps the
//     deleted range, the file and its slices stay untouched. If no key range
//     remains, the file and all its slices leave the run; otherwise slices
//     that overlap no surviving key range are dropped, KeyRanges is updated,
//     and the file receives the oldest overlapping origin time;
//   - for a data file without KeyRanges, a slice whose range the deleted
//     range holds whole leaves its run, and a slice that the deleted range
//     holds in part becomes the parts that it does not hold;
//   - a data file with no slice left leaves the state, and a run with no
//     slice left leaves its level. The switch removes the file from the
//     disk when no snapshot holds it;
//   - a data file that lost a slice, or a part of one, and keeps a slice,
//     is narrowed: it gets the time of the oldest range deletion of the
//     memtable that hit it, unless it has an older time;
//   - the merge position of a level that the deleted range holds goes back
//     to the start of the level, so that no deleted key stays in the
//     manifest.
//
// A run that the deleted range does not overlap stays the same run, so the
// new state shares it. The bounds of a new part are copies, so the state
// does not keep the memory of the memtable. The flush cuts the range
// deletions into pieces that do not overlap, each with the smallest number of
// the range deletions that hold its keys, and finds the time of a piece from
// its number.
//
// The flush applies the deleted range to the value files too, and reads no
// file. The keys of a value file are the range from its smallest key to its
// largest key, which the manifest holds:
//
//   - a value file whose keys the deleted range holds whole leaves the
//     state: each of its values is the value of a deleted key. A range that
//     deletes a whole group, as the drop of a table does, takes each value
//     file of the group out at the flush, and the switch removes them from
//     the disk when no snapshot holds them;
//   - a value file whose keys the deleted range holds in part gets the time
//     of the oldest range deletion that overlaps them, unless it has an
//     older time. The rewrite of the value file finds which of its values
//     are deleted.
//
// # Large values
//
// A large value is a value of LargeValueThreshold bytes or more. A step that
// writes items decides, for each group, before it writes its first item,
// whether it writes the large values of the group into value files: it does
// when the large values of the group that its inputs hold as values add up
// to ValueSplitMin or more. Then each large value of the group that the step
// writes goes into a value file, and the item holds a reference to it.
// Otherwise each such value stays in its item. The inputs are:
//
//   - for a flush, the newest item of each key of the memtable, which are
//     the items that the flush writes. The flush walks the memtable in
//     memory to sum them;
//   - for a merge and the rewrite of a data file, the data files that the
//     step reads, from the bytes of each group in their properties. A data
//     file that a merge moves is not an input that the step reads: the step
//     writes none of its items. The properties count the large values of the
//     whole file, also of the items that the step does not write.
//
// A merge alone knows the large values that it writes only at its end, so
// the decision comes from the inputs, not from a first pass over the items.
//
// The value files of a step come one after the other, and one is open at a
// time, across the data files of the step. A value file holds the values of
// one group: it ends before a value of another group, and after the value
// at which it reached ValueFileSizeTarget. A group whose keys are in one
// range of the key order, as the groups of a table are, fills value files of
// ValueFileSizeTarget. Each value file takes the next ID of the state, in the
// order of the files, and the state that the step writes takes the ID after
// the last one. A value file holds the generation of the manifest that the
// step writes, and the chunks of ValueChunkSize bytes.
//
// A merge and the rewrite of a data file copy a value reference into the
// output as it is: they read no value, and move none. The manifest holds,
// for each value file, an estimate of the bytes of its values that a
// reference refers to: all its bytes when a step writes it. Each step lowers
// the estimate of a value file by the size of each reference that it read
// and did not write: the older item of a key in a merge. The estimate does
// not go below 0, and a reference to a value file that the state no longer
// holds changes nothing. A reference that a step does not read, such as an
// item outside the slices of a narrowed data file, keeps its bytes in the
// estimate, and the rewrite of the value file corrects it.
//
// A value is live when the lookup of its key in the state, from the newest
// place, finds first a reference to the ID of its value file and to its
// ordinal. A reference that is not the first item of its key can name a
// value that is gone: a merge keeps only the newest item of a key, so an
// older item never comes above a newer one, and such a reference never
// becomes first again. So only a first reference has to name a value of the
// state (SE-7).
//
// # The order of the steps
//
// The next step depends only on the state, on whether a frozen memtable
// waits for its flush, on the time of the engine, on whether the engine is
// in InspectMode, and on the fixed values. The order is a table of rows, and
// the next step is the step of the first row whose condition holds:
//
//	row               condition                               step
//	RowValueBacklog   unreferenced value-file bytes exceed    the rewrite of the
//	                  referenced value-file bytes plus        value file with the
//	                  8*ValueFileSizeTarget, no RowUrgent     smallest ID under
//	                  step is eligible, and a value file has  half referenced
//	                  referenced bytes under half of its
//	                  bytes of values
//	RowFlush          a frozen memtable waits, and level 0    the flush
//	                  has fewer runs than Level0RunsMax
//	RowUrgent         a data file or a value file has an      the rewrite of the
//	                  earliest deadline                       file with the
//	                  min(RangeDeleted+RewriteUrgentAge,      earliest deadline
//	                  Verified+OldVersionRewriteUrgentAge)
//	                  <= now
//	RowSlices         the state has more than ExtraSlicesMax  the rewrite of the
//	                  extra slices                            data file with the
//	                                                          most slices
//	RowDensePushDown  a data file in levels 1 to 5 has        the push-down of
//	                  delete-mark hidden bytes >= 1/2 of its  the data file with
//	                  push-down read, and no frozen memtable  the highest ratio
//	                  waits
//	RowPushDown       a level from 1 to 5 is larger than its  the push-down from
//	                  target                                  the highest such
//	                                                          level
//	RowDenseLevel0    level 0 has delete-mark hidden bytes    the merge of
//	                  >= 1/2 of its merge read                level 0
//	RowMergeLevel0    level 0 has Level0MergeRuns runs or     the merge of
//	                  more                                    level 0
//	RowFileSlices     a data file has more than               the rewrite of the
//	                  DataFileSlicesMax slices                one with the most
//	                                                          slices
//	RowRewrite        a data file or a value file has an      the rewrite of the
//	                  earliest deadline                       file with the
//	                  min(RangeDeleted+RewriteStartAge,       earliest deadline
//	                  Verified+OldVersionRewriteStartAge)
//	                  <= now
//	RowValue          a value file has an estimate of the     the rewrite of the
//	                  referenced bytes under half of its      one with the
//	                  bytes of values, or under half of       smallest ID
//	                  ValueSplitMin, and level 0 has fewer
//	                  runs than Level0RunsMax
//
// In InspectMode, RowValueBacklog, RowUrgent, RowSlices, RowDensePushDown,
// RowDenseLevel0, RowFileSlices, RowRewrite, and RowValue never match. Of two
// files with the
// same deadline in RowUrgent or RowRewrite, it picks the oldest place first
// (level 6 down to level 1, then level 0 run 0 up to the newest), then a data
// file before a value file, then the smaller data file name, then the smaller
// value file ID. Of two data files with the most slices that RowSlices or
// RowFileSlices would take, it takes the one with the smaller name. RowValue
// compares the halves as 2a < b, with no division that rounds.
//
// The extra slices of the state are its slices beyond one for each data
// file: the number of the slices minus the number of the data files. Each
// data file has one slice or more, and one is the normal state, so a limit of
// all the slices would hold back the merges for the amount of the data
// alone, and a rewrite of a data file with one slice makes no fewer slices.
// Only a range deletion makes an extra slice, when it splits a slice in two,
// and a rewrite leaves new files of one slice each, so the rewrites of
// RowSlices end.
//
// RowValueBacklog comes before RowFlush so that unreferenced value bytes stay
// bounded even when writes outpace the background speed. It never dissolves a
// value file, so it adds no run to level 0 and does not wait for room there.
// RowUrgent comes before the merges, so that the deleted data leaves the disk
// in its time also when the writes keep level 0 full: then the flush waits
// for the urgent rewrites. RowSlices comes before them too, so that
// the number of the slices, and the size of the manifest, stay bounded.
// RowFileSlices, RowRewrite, and RowValue come after the merges, so that the
// rewrites that are not urgent do not hold back the merges, and a merge that
// takes a narrowed data file as its input makes its rewrite needless. RowValue
// waits for room in level 0, because its rewrite can add a run there.
//
// RowPushDown comes before RowDenseLevel0 and RowMergeLevel0 for two reasons,
// and both must hold. The merge of level 0 writes into the base level, so data
// in a level above the base level would stay above newer data, and a read
// would find the older value first. And the merge of level 0 reads the data
// files of the base level that level 0 overlaps, which is bounded only while
// the base level is within its target. RowPushDown takes the highest level
// first, so that the level below makes room before it takes the data of the
// level above.
//
// RowDensePushDown is disabled while a frozen memtable awaits flush so that a
// waiting flush does not queue behind a backlog of dense push-downs; a writer
// permanently faster than background pace keeps the non-dense space behavior
// until load subsides. RowDensePushDown picks the file with the highest
// hidden-to-read ratio (breaking ties by higher level, then smaller name)
// without advancing the level's round-robin merge position. Before writing any
// merge output for RowDensePushDown or RowDenseLevel0, the engine re-measures
// live hidden bytes across all lower levels (using per-overlapped-slice
// sampling and datafile.MeteredPeekCache, accounting read bytes into
// Result.Read). manifest.DataFile.Hidden is an estimate and row-selection
// filter, not an exact upper bound: hidden key count never grows, but hidden
// bytes (Fixed.RawBytes scaled by Size/RawBytes plus unscaled Ref.Size) can
// grow slightly when a lower merge moves an inline value into a value file.
// Range deletions clear Hidden on cut or trimmed files, and new merge outputs
// leave Hidden unset. Over a multi-hop sequence where delete marks cross live
// intermediate levels to reach deep dead data, extra writes are up to about 2x
// the hidden bytes for each level that the marks still cross. When live
// re-measurement is below half of the step's read bytes, the step writes only
// a manifest update storing the lower Hidden value (or runs RowMergeLevel0 if
// level 0 already holds Level0MergeRuns runs).
//
// Step bounds and dense-merge candidates are precomputed from the next
// manifest.State outside versionState.mu so snapshot open (View) never waits
// for them.
//
// The targets come from the size S of level 6: the sum of the sizes of its
// data files. The number of the levels in use, h, is the smallest number
// from 1 to 6 for which S ≤ BaseSize × LevelMultiplier^(h−1), and the base
// level is 7 − h. The product is exact, with no division that rounds. The
// target of a level from the base level to level 5 is S ÷ LevelMultiplier^(6
// − level), rounded down: a level is over its target when its size is larger
// than the real quotient, which is the same test. A level above the base
// level has the target 0, so any data there is over its target. Level 6 has
// no target.
//
// # Merges
//
// The merge of level 0 takes each run of level 0, and the data files of the
// base level that overlap one of their slices. The push-down from a level
// takes one data file of the level, and the data files of the next level
// that overlap one of its slices. A step that takes a data file takes all
// its slices, so all the slices of a data file stay in one run.
//
// The push-down chooses the data file of the first slice that holds a key
// after the merge position of its level: a data file that spans the position
// counts. When no slice does, or the position is the start of the level, it
// chooses the first data file. The new position is the largest key of the
// data files that the push-down took, from their properties.
//
// A merge reads its inputs from the newest source: for the merge of level 0,
// the runs of level 0 from the newest, then the base level; for a push-down,
// the level, then the next level. Of the items of one key, it keeps the item
// of the newest source. It drops a delete mark when no slice of a place
// older than the output holds its key. The places older than the run i of
// level 0 are the runs of level 0 before it and the levels 1 to 6. The
// places older than a level from 1 to 6 are the levels after it. So a merge
// keeps a mark when a later level holds its key, and drops it when only the
// inputs did. The flush writes a new run of level 0, newer than each run of
// the state, so it looks at each place of the state.
//
// A merge counts the items that it reads, writes, and drops: the older items
// of a key, and the delete marks. A count that does not add up is a defect,
// which breaks the engine before the switch.
//
// A merge writes its new files under temporary names, with the generation of
// its manifest and the number of each file in the step, from 0, in the order
// of the keys. A new file of level 6 has no filter. A new file ends:
//
//   - after the item at which it reached DataFileSizeTarget;
//   - before a key that would make it overlap more than OverlapMax bytes of
//     the level after the destination: the sum of the sizes of the data
//     files of that level that the range of the file overlaps. A key that
//     adds no data file to the sum does not end the file, so a data file
//     larger than the limit makes no file of one key;
//   - before a key when a slice of the destination that is not a new file
//     lies between the key before it and that key: a slice of the
//     destination that is not an input, or a slice of a file that the same
//     merge moves into the destination. A range deletion can split a slice
//     in two, and another data file can come into the hole.
//
// A data file of the inputs moves into the destination with no rewrite when
// it overlaps no slice of another input, is not narrowed, and overlaps at
// most OverlapMax bytes of the level after the destination. A data file is
// narrowed when it has the time of a range deletion, or more than one slice.
// A moved file keeps its bytes, its name, and its filter. When a push-down
// moves the file that it chose, it also moves each data file that follows it
// in the level while that file can move, because each step writes a whole
// manifest.
//
// A merge copies the value references of its inputs, and decides the
// groups that it splits, as the section on the large values says.
//
// # Rewrites
//
// The rewrite of a data file reads the items of each of its slices, in the
// order of their keys, and writes them into new data files. The items of
// the file outside its slices are the deleted data: the rewrite does not
// read them. It also advances a streaming shadowCursor over every place newer
// than the run of the file within the span of its slices, and drops any
// KindValue, KindValueRef, or KindDelete shadowed by a newer entry (lowering
// referenced bytes for dropped value references). The new files take the place of the
// file in its run: the same level, and for level 0 the same run, which keeps
// its age among the runs. A new file has one slice, the range of its keys,
// and no time. When no item is left, the file leaves its run, and a run with
// no slice left leaves its level.
//
// The bytes that a rewrite read, which pace the step, are the size of the data
// file and the blocks that the two cursors read from the disk. The shadowCursor
// too seeks a newer run to the key instead of reading the items before it.
//
// The rewrite drops a delete mark when olderCursor, which seeks each older run
// to the key, finds no item for it in any place older than the run of the file: for a run of level 0, the runs
// of level 0 before it and the levels 1 to 6; for a level from 1 to 6, the
// levels after it. A run of level 0 is not a level: a newer run can hide a
// value of an older run of level 0 with a mark, and that mark must stay. When
// olderCursor keeps one or more delete marks, the rewrite stamps its outputs
// with the earlier of the current engine time and the minimum Verified across
// all older data files holding those keys, so Verified strictly advances on
// every Verified-triggered rewrite while oldest-place-first tie-breaking runs
// the older file first.
//
// The rewrite ends its new files as a merge into the same run does: after
// the item at which a file reached DataFileSizeTarget; before a key when a
// slice of the run that is not of the file lies between the key before it
// and that key; and, for a level from 1 to 5, before a key that would make
// the file overlap more than OverlapMax bytes of the next level. A run of
// level 0 has no next level for that cut, as the flush has none. The rewrite
// counts the items that it reads, writes, and drops, and a count that does
// not add up breaks the engine before the switch. The rewrite copies the
// value references, and decides the groups that it splits from the
// properties of the data file.
//
// The rewrite of a value file checks each value of the file, in the order of
// its ordinals: whether it is live in the state at the start of the step, as
// the section on the large values says. A first reference to the ordinal
// with another size or checksum than the file has is a defect. Then:
//
//   - with no live value, the value file leaves the state, and the rewrite
//     writes no file;
//   - when RowValue (and not RowValueBacklog) chose the rewrite and the live
//     values have fewer bytes than half of ValueSplitMin, the rewrite
//     dissolves the value file: it
//     reads each live value whole, with its checksums, and writes them as
//     values, in the order of their keys, into new data files that end at
//     DataFileSizeTarget, as the files of a flush do. The files are a new
//     run of level 0, the newest, and the value file leaves the state. A
//     live value is the first item of its key, so no place of the state
//     holds a newer item of the key, and the new run reads the same. The
//     old references stop being the first items of their keys;
//   - when each value is live, the rewrite writes no file;
//   - otherwise, the rewrite copies the live values into a new value file
//     with the same ID, the same ordinals, and the generation of its
//     manifest, with valuefile.Copy, which checks each chunk.
//
// In each case, the estimate of the referenced bytes becomes the bytes of
// the live values, and the time of a range deletion goes. No data file
// changes, and the references stay right: they hold the ID and the ordinal.
// The dissolve comes before the case of each value live: a value file under
// half of ValueSplitMin with each value live would otherwise stay as it is,
// and RowValue would take it again with no end. The check of the liveness
// reads no value: it looks up the keys in the data files. The rewrite reads
// the values only to dissolve or copy them.
//
// The check of the liveness only reads, and can take long, so it runs
// without stepGate.mu: the rewrite holds the state of the step with a hold of the
// manifest, so that its files stay on the disk, gives up stepGate.mu, checks the
// values, and takes stepGate.mu again. A flush, and the steps of the other owner,
// run meanwhile. A value that is not live stays not live in a later state: a
// later flush adds newer items, and a merge or a rewrite changes no read. So
// when the state changed, the rewrite looks up again only the keys of the
// live values, in the current state, and rewrites the value file of that
// state; when that state no longer has the value file, the rewrite ends
// with no change. The steps that ran meanwhile can fill level 0, so when
// the rewrite would dissolve the value file and level 0 has Level0RunsMax
// runs, it also ends with no change, and RowValue waits for room again. After
// checking the liveness of the values, it requests free space for r.MayWrite
// when it will write a data file or a value file (a dissolve, or a copy of
// some but not all values), or for the encoded byte length of the next
// manifest when no value is live (or every value is live without a dissolve),
// before switching the manifest. When the disk has less free space than
// required, it writes nothing, switches nothing, and reports NoRoom.
// It writes its files and switches the manifest with stepGate.mu
// held, as each step does. One rewrite of a value file checks its values at
// a time: a step that chooses another one waits for it, and so does Close
// (valueScan).
//
// # Checks of the test-only build
//
// In the test-only build, the switch of each merge and each rewrite checks
// that a walk and a get of each key read the same in the state before and in
// the state after, while the files of both are on the disk. A rewrite of a
// value file runs the same check. It also checks
// that each data file that the step put into a level from 1 to 5 overlaps at
// most OverlapMax bytes of the level after it, or only the data files that
// its first key overlaps. After each step, the engine checks the rules of
// the runs: the slices of a run are in order with no overlap, the slices of
// a data file are in one run, and, after a merge or a rewrite, each slice is
// within the keys of its data file. After a flush, that check reads no file,
// as the flush reads none. Then, after each step, the engine checks SE-7: for
// each key whose first item in the state is a value reference, the state
// names the value file of the ID, the file holds the ordinal with the size
// and the checksum of the reference, and the value reads whole and matches
// its checksums. That check reads the files, also after a flush. Then it
// checks SE-11, as each build does. Last, it checks SE-5: each name
// in the directory is the manifest, a data file or a value file that a held
// state names, the lock file, or the temporary area. The open runs the same
// check at its end, and there the temporary area is also empty. A failed
// check breaks the engine, with an error that names the invariant.
//
// The test-only build also tells a hook of a test the kind of each step
// before it runs, gives another hook the first error of each break after
// the break, and counts two scenes for the tests outside the process: a
// merge or a rewrite of a data file that a range deletion narrowed while a
// snapshot of a state before that deletion is open, and a read of a snapshot
// that started before the engine broke and returns after the break.
//
// # Files
//
// A file leaves the disk once: at the end of the switch of a step, when no
// snapshot holds it, or at the Close of the last snapshot that holds it. The
// manifest claims the name of each obsolete file once, under its lock. Then,
// without that lock, it has the engine forget and close the file, and it
// removes the file. Close of the engine and Close of a snapshot may run at
// the same time. Before a data file or a value file leaves the disk, the
// engine forgets its Reader and closes it in the cache of open files. A value
// file leaves when the state no longer names its name: the
// rewrite of a value file gives a new name to the same ID, and the old name
// leaves.
//
// # Snapshots and memory
//
// A snapshot holds the memtables that were in the list when View made it.
// The engine counts the snapshots that hold each memtable, under its lock. A
// memtable whose flush ended stays pinned while a snapshot holds it, and the
// switch of the flush counts its Size of that moment in the memory of the
// pinned memtables. The engine keeps the pinned memtables in the order of
// their flushes.
//
// When that memory across the Pool (or across the engine when opened without a
// shared Pool) is above PinnedMemtableMemoryMax, the oldest pinned memtable in
// memory across the pool moves to a file in its owning engine's temporary area,
// and then the next oldest, until the memory is not above the limit. Only the
// switch of a flush adds to that memory, so the step that ran the flush makes
// the moves, in the goroutine of its caller, right after the switch: Step, or
// Close when it runs the flushes. A move is not a step: it does not change the
// durable state. Each engine attached to a Pool receives a unique store ID so
// block-cache keys never alias across stores with identical data files, and
// failures while spilling or closing a file stay isolated to the owning engine.
//
// The file is a data file of the format version 1 whose items are the moved
// form of the memtable, as package memtable writes it: every write with its
// number, and every range deletion. The generation of the file is the number
// of the last batch of the memtable, so no two moved memtables of one open
// have the same bytes. The move writes the file under that number and
// TempSuffix, syncs it each SyncInterval bytes and at its end, and renames
// it to its name, the SHA-256 of its bytes. The file is not part of the
// durable state: the manifest never names it, and the move syncs no
// directory for it. The open of a directory does not make the temporary
// area, so the first move of an open makes it when it does not exist, and
// syncs the directory of the engine after it, as for each name that the
// engine makes.
//
// A moved memtable reads its file through the cache of blocks. It opens the
// file for each read of a block that the cache does not hold, and closes it
// after the read, so no moved memtable keeps a file open. It keeps in memory
// the root and the properties of the file, and the number of its range
// deletions. A failed read and bytes that do not match their checksum break
// the engine, as for a data file of the state.
//
// The move writes the file with no lock of the engine held, so Write, View,
// and the Close of a snapshot do not wait for it. Then it changes the form
// that reads read in one atomic store, under the lock: a read takes the form
// once, and reads the memtable whole or its file whole. A read that took the
// memtable before the change goes on with it, and the memory leaves when no
// read uses it.
//
// The Close of the last snapshot that holds a pinned memtable drops it, and
// removes its file before it returns. When that Close runs while the
// memtable moves, the move removes the file that it wrote. Close of the
// engine drops each pinned memtable, and removes the files. The engine
// decides each removal under its lock, so it removes each file once. The
// open empties the temporary area, so no file of a moved memtable outlives
// the process that wrote it.
//
// PinnedBytes returns the two numbers of the bytes that snapshots keep out
// of the current state: the memory of the pinned memtables in memory, and
// the bytes on the disk, which are the files of the moved memtables and the
// data files and value files that only holds keep.
//
// # Failures
//
// The first failure of a write, a sync, a rename, a remove, or a read breaks
// the engine: the disk.FS keeps the first error. A defect that the engine
// finds breaks it in the same way, with an error that has no mark of the
// disk. The goroutine that breaks the engine tells the owner once, through
// OnBroken, which must not call the engine. After the break, each call
// returns the first error, a Flush that waits returns it, and the
// engine writes nothing and removes nothing. The files of a failed step stay
// under their temporary names, and the next open removes them.
package engine
