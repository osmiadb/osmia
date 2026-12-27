// Package kv is the Table / State layer: a sorted key-value store. Store is
// the abstraction, and Open gives the Store on the storage engine of this
// module, EngineStore. The Store reaches the disk through an internal/environment/vfs FS.
// A Store on vfs.Mem keeps nothing on a disk, for a server that does not
// persist its data.
//
// The State Machine writes each entry as one Batch. Each batch carries an
// applied record: opaque bytes that name the entry. The Store keeps the
// applied record of the last batch apart from the keys, so that Get and Scan
// never show it.
//
// # Contract
//
// The sections below are the contract of the Store: the properties that the
// callers of the Store rely on. The contract tests and the model test of this
// package check them.
//
// # Durability
//
// Write does not make a batch durable. The storage engine has no write-ahead
// log of its own, because the Journal keeps the entries. A batch is
// durable when a flush of the storage engine wrote its memtable. The stage
// of the store flushes a memtable that a Write froze because it was full,
// and a memtable that Flush or Freeze froze. Flush freezes the active memtable and waits until the batches that
// a Write finished before it are durable. When Flush returns nil, every
// batch whose Write returned before the call of Flush is durable. Freeze
// freezes the active memtable and does not wait, and DurableApplied returns
// the applied record of the durable state, so that an owner can wait for the
// durability with no stop of the writes.
//
// Each flush first calls BeforeFlush of the options, and then writes its
// files and switches the manifest. The flushes that the stage runs by itself
// call it too, not only Flush and Close. The memtable of the flush
// takes no batch after its freeze, so each batch that the flush makes durable
// came before the call. The owner of the Store makes durable there the data
// of other stores that the batches name, so that no crash leaves a durable
// batch that names data that the crash lost. When BeforeFlush fails, the
// Store breaks with its error, and the flush switches no manifest.
//
// After the switch, each flush calls AfterFlush of the options with the
// number of the last batch of the durable state, as Batches numbers the
// batches. The owner removes there the data of other stores that only the
// durable state before the switch named, so that no crash leaves a durable
// state that names data that the owner removed. A Flush returns after the
// call of AfterFlush of the flush that made its batches durable, so the
// owner removed that data when Flush returns.
//
// ReserveWrite and Insert of its Reservation split a Write in two.
// ReserveWrite acquires the write lock and freezes a full active memtable when
// no frozen memtable or FlushBusy hold slot blocks freezing, without waiting
// for a flush. Insert never waits. So an owner that holds a lock of
// its own around Insert, which its readers take, takes that lock only after
// ReserveWrite returned. Insert can take a function that the flush that
// makes its batch durable calls, after the durable state holds the batch,
// and before AfterFlush. The owner releases there what only the durable
// state before that batch needs, as for AfterFlush, but for one batch.
//
// A flush writes whole memtables, in the order of the batches. So after a
// crash, the Store holds exactly the batches of the last flush that ended:
// every batch up to the last Flush, and the batches after it up to the end
// of a memtable that a later flush wrote. It never holds a part of a batch.
// Its applied record is the record of the last batch in it that had one. The
// model test checks it with the option Exact.
//
// # Failures
//
// A failure breaks the store: a failed write, sync, rename, remove, or read
// of the disk, bytes that do not match their checksum, and a defect that
// the storage engine finds. The error of a failed write, sync, rename, or
// remove has the mark diskerr.ErrWriteFailed, and the error of a failed read
// or of bytes that do not match has the mark diskerr.ErrDataCorrupted.
//
// The storage engine calls a function of the store from the goroutine that
// found the failure, which can hold a lock of the storage engine. That
// function keeps the error and wakes the stage and the task, with no wait,
// so a failed read of an idle store also reaches them. The stage ends. The
// next step of the task returns the error, and the failure function of the
// task calls OnBroken once, with no lock held: in the free mode of the
// executor at once, and in the stepped mode at the next step that the test
// asks for, or at Close. OnBroken may call the store, also Close. Each call
// after the break returns the first error, and a Flush that waits
// returns it. No write reaches the disk after the break, and the store
// starts no step.
//
// A Write of a batch with a key, or a bound of a range, of more than 4 KiB,
// the largest key of the Table / State layer, is not a failure of the store.
// It returns an error with no mark of the disk, which is a defect of the DB,
// and the store takes no part of the batch and stays usable.
//
// The disk keeps every batch that a flush made durable before the failure.
// It can lose the batches after that flush, so the owner of the Store stops
// the process. The next start gets those batches from the Journal again.
//
// # Space of a range deletion
//
// The space of the keys that DeleteRange removes comes back at the flush of
// the memtable of the delete. The batch of the delete does not freeze its
// memtable: the delete waits there, with the batches before and after it,
// until the memtable is full or the owner calls Freeze or Flush. So routine
// deletes between a few writes cost one flush, not one for each delete. The
// owner calls Freeze or Flush at each of its checkpoints, so that no delete
// waits in a memtable past the next one. The flush takes each data file and
// value file that the deleted range holds whole out of the state. Such a file leaves the disk
// when the flush ends, unless a View holds it. A file that the range holds
// in part keeps the deleted data until its rewrite: when the time of the
// deletion is RewriteStartAge old on the clock of the store, or earlier
// through a merge that takes the file. The time of the deletion is the time
// at which the Write of the delete started, not the time of the flush, so
// the wait in the memtable counts toward the rewrite. So a test that looks
// at the files right after a deletion calls Flush, and moves the clock past
// that time first. Stats gives
// the number of such files and the age of the oldest deletion.
//
// A View that is open when the flush of the deletion switches the state
// reads the keys of the range, and holds the files that the flush took out
// of the state. Such a file leaves the disk when each such View closed. So a
// View that the Store made after the Write of the deletion and before that
// switch delays the space too. A View that the Store made after the switch
// does not delay it.
//
// The time of the deletion is in the durable state with the file that holds
// the deleted data in part. So the rewrite of such a file comes also after a
// Close and an Open, and after a crash. After an open, the store takes each
// such time that is older than RewriteStartAge before the time of the open
// as that time, so the time that the store was closed does not count.
//
// # Copies of the durable state
//
// A copy of the durable state is a copy of the files of the durable state at
// one point. The Store has no method that makes one. A copy holds only the
// batches that a flush made durable before it, because the storage engine
// has no write-ahead log. So a copy holds every batch of the Store only
// after a Flush. The applied record of a copy is the record of the last
// batch in the copy, and it can be older than the applied record of the
// Store.
//
// # The background work
//
// The store runs its steps on the executor of the options, as two parts.
// The stage runs the steps while a frozen memtable waits for its flush: the
// flush, and the steps that the order of the steps puts before it. A Write
// and a Flush can wait for them, so they run at once, with no pace, in both
// modes of the executor: a Write never waits for a task. Each freeze, by a
// Write, a Freeze, or a Flush, wakes the stage, and the stage runs its steps
// only after a wake. The task, of the class
// Maintenance, runs the steps while no frozen memtable waits: the merges and
// the rewrites. No request waits for them, so in the stepped mode of the
// executor they run when the test asks. The storage engine runs one step at
// a time, and each part runs only its own steps. The stage wakes the task
// after its steps, and the task leaves the steps of a frozen memtable to the
// stage.
//
// Before a step writes, the storage engine reads the free space of the disk,
// and the step needs room for the bytes that it may write, with two
// exceptions. A rewrite of a value file that writes no file needs room only
// for the encoded next manifest. When the chosen step has no room and a
// frozen memtable waits, the stage runs the flush instead, if the flush has
// room. When no step has room, the storage engine reports no room, and does
// not break. The step then waits for the Close of a View, which can free
// space, or for RoomRetryInterval of the fixed values: another process can
// free space with no wake. The task waits for
// that time as a duration, and wakes the stage at its end when the stage
// found no room, because the stage has no timer.
//
// After a step, the next step that is not urgent waits for the bytes that
// the step read and wrote divided by BackgroundSpeed: the pace. A step is
// urgent when a frozen memtable waits, or when RowUrgent or RowSlices of the
// order of the steps holds. An urgent step does not wait. The pace is a
// duration of the time that passes, as the executor measures it for
// Next.After: on the monotonic clock of the operating system in the server,
// so a clock that goes back does not lengthen it, and a clock that stops
// does not hold it. The pace of an urgent step is the pace of the next step
// of its store that is not urgent, and the pace of the other steps is the
// pace of the Pool, which the next section describes. A Write wakes the
// stage only when it freezes a memtable or asks for a freeze, so the writes
// that freeze no memtable do not end a pace. With no step, the task waits
// for a wake, or for the time at which the next rewrite starts, on the
// clock of the store: that time comes from the time of the data.
//
// Close closes the task, the stage, and then runs the flushes itself. An
// executor that Open made closes last. After a break, the task is not in a
// step when OnBroken runs, and the stage ended, so OnBroken may call Close.
//
// # Shared node resource pool
//
// Multiple EngineStore instances on a node may share a Pool via Options.Pool.
// The Pool enforces the four node-wide KV resource limits across all attached
// stores without multiplying by shard count: block_cache_size, open_files_max,
// background_speed, and pinned_memtable_memory_max. Each store keeps its own
// LSM structural limits (memtable_size, level0_runs_max, extra_slices_max,
// write_buffer_range_deletions_max) and receives a unique store ID so cached
// blocks from identical file names in different stores never alias. When total
// in-memory pinned memtables across the Pool exceed pinned_memtable_memory_max,
// the oldest in-memory pinned memtable across the Pool spills to its owning
// store's temporary area, preserving snapshot isolation and per-store disk
// failure boundaries. The open files of the Pool are a filepool.Pool, which
// PoolOptions.Files can give and Pool.Files returns, so that the other stores
// of the node, such as the Columnar Stores and the Stream layers, keep their
// files open under the same open_files_max. Pool.CacheBytes, Pool.OpenFiles, and
// Pool.PinnedMemoryBytes report shared usage, and EngineStore.Close releases
// that store's cached descriptors and pinned-memtable accounting. When
// Options.Pool is nil, Open allocates an internal single-store Pool owned by
// that EngineStore.
//
// The Pool also bounds the memory of the active and frozen memtables of all
// its stores, at the limit of the memtables pool of PoolOptions.Budget: the part of the memory
// budget of the node that the memtables take, less their part of the
// reservations of the budget. Each store keeps memtable_size for each of its
// memtables inside that limit. A Write that finds the memtables of the Pool
// over the limit first flushes the memtables of the other stores on its own
// goroutine: it takes the store with the largest memtables, freezes its
// active memtable, and runs the next step of the flush, while the sum stays
// over the limit. It skips a store whose step runs, and a store whose step
// runs nothing, so it waits for no other goroutine, and it ends when no other
// store can give back a byte. Then it writes its batch. So a node of many
// stores keeps its memtables within its budget, each store flushes before it
// fills its own memtable, and the executor in any mode cannot stall a Write
// on the flush of another store. The time of that work counts as a stall of
// the Write. The store that a Write flushed counts the bytes of the step, and
// its task plans the steps after it. Under a budget of 2 GiB, the memtables
// take 512 MiB, while a node of 64 data shards has 67 stores whose two
// memtables could hold 2 GiB. With the small thresholds of the test-only
// build, the limit is 128 KiB, about ten small memtables.
//
// The steps that are not urgent of all the stores on a Pool, and the steps
// of the other owners of a Turn of the Pool, run one at a time, and get
// their turns in the order in which they ask for them: a step that ends its
// turn and asks for the next one waits behind the steps that asked before
// it. After each step, the next one waits for its pace. A wake of the task
// while its step waits for the turn plans again, and the step keeps its
// place while it is still not urgent. All the owners of the Turns of a Pool
// measure the time that passes on the readings of one executor.
//
// The cache of blocks takes its size from the memory budget in the options,
// as the fixed values say. The owner of the process decides the budget: the
// Store reads no memory limit of the Go runtime, so that several Stores in one
// process each keep to the budget that they get. Stats returns the numbers of the
// metrics of the store.
package kv
