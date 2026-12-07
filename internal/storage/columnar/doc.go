// Package columnar is the Columnar Store: the rows of the Append-Only tables
// of one shard, in immutable part files (.cpart) and in memory. The State
// Machine owns a Store, as it owns the Table / State layer and the Stream
// layer. The Store reaches the disk through an internal/environment/vfs FS,
// and maps no file into memory.
//
// # Parts and the root of the state
//
// The directory of a Store holds one file for each live part, whose name is
// the hexadecimal SHA-256 hash of its bytes and the suffix .cpart, and the
// files of the writers that did not end, with the suffix .tmp. A part holds
// the rows of one table for one UTC day, sorted by the tenant ID, the time
// index value, and the sequence number, with the LSN of the entry of each
// row. format.go gives the format, and codec.go and alp.go the encodings of
// the columns. The writer gives each list of rows one file, and the reader
// takes no other, so the same rows give the same name on every replica.
//
// The Store keeps no root of its own. The keys of the Table / State layer
// are the root: a key of the kind columnar_part names each live part, with a
// PartInfo, a key of the kind columnar_tombstone each deletion that a part
// can still hold, and a key of the kind columnar_table the columns of each
// table whose columns changed. The owner writes these keys in the batches of its
// entries, with the writes of the Store that Txn.Write and Commit give. Open
// reads them from the durable state, removes each file that no key names,
// and fails with diskerr.ErrDataCorrupted when a named part is missing, has
// another size, or has a footer that is not valid.
//
// # MemParts and flushes
//
// The rows that the owner applies go into the MemPart of their table and
// day. After the mutations of an entry, Txn.Finish writes each MemPart into
// a part when the rows of the MemParts reach the bytes of a flush, and at a
// checkpoint. The bytes count the value, the tenant ID, and the numbers of
// each row that the MemParts hold, so they are a function of the entries,
// and a replay of the same entries flushes at the same entries. A flush does
// not sync its files. The owner calls Sync before each flush of the Table /
// State layer, which syncs them and the directory, so a durable state never
// names a part that a crash lost.
//
// The owner records in the applied record of the Table / State layer the
// columnar flushed LSN: the LSN of the last entry after which the MemParts
// held no row. The parts hold every row of the entries up to it. A start
// applies the entries after it to the MemParts again, with Txn in replay,
// which changes only the MemParts: the Table / State layer already holds the
// keys that those entries wrote. The entries in replay come after the last
// flush up to the durable state, so a replay never reaches the bytes of a
// flush, and Finish reports the durable state as corrupted when it does.
//
// # Deletions
//
// A deletion of a table drops each of its parts, and its tombstones. A
// deletion of a tenant drops each part of that tenant alone, and writes a
// tombstone when another part can hold rows of the tenant: a part whose
// range of tenant IDs holds the tenant and whose horizon is before the
// deletion. An expiry of a day up to a time drops each part of the day whose
// rows are all up to that time, and writes a tombstone of the expiry when
// another part of the day can hold such rows. The rows of the MemParts that
// a deletion or an expiry removes leave head at once. Each deletion removes
// the rows of the entries before its own entry, and not the rows that its
// own entry appends after it: the owner refuses an entry with a deletion of
// a table after an append to the table.
//
// The horizon of a part is the LSN of the state whose tombstones its writer
// applied: a flush at its entry, a step at its plan. A part holds no row that
// a tombstone at its horizon or before it deletes. So a rewrite of a part
// with the tombstones of its plan gives a part that no tombstone at that
// LSN holds, and a tombstone that no part holds leaves the KV Store.
//
// # Changes of the columns
//
// A change of the columns of a table replaces its layout: the columns of
// the table, with their kinds, their indexes, and the value that the rows
// from before each column that ADD COLUMN added hold in it. The key of the
// kind columnar_table of the table holds the layout, and the deletion of the
// whole table deletes it with the parts. The change reshapes the rows of the
// MemParts of the table at once: they lose the values of the dropped
// columns, and take the value of the rows from before each column that they
// lack. A part keeps its bytes. Every part written after a column was added
// holds the column, so a part that lacks a column of the layout holds only
// rows from before it. A drop of columns writes a tombstone of the columns
// when a part of the table can hold them: a part whose horizon is before the
// drop.
//
// A read of a part reshapes its rows in the same way, with the layout and
// the tombstones that it reads: a scan with those of the view of its
// snapshot, and a step with those of head at its plan. The rows lose the
// values of the columns of the drops after the horizon of the part, and
// take the value of the rows from before each column of the layout that
// the part lacks. A step writes its parts with the columns of the reshaped
// inputs and with the indexes of the layout, so a merge writes the values
// of the rows from before a column into its part, and keeps no filter of a
// dropped index. A rewrite of each part that a tombstone of a drop holds
// erases the values of the dropped columns, and the tombstone leaves with
// the last such part, as the tombstones of the deletions of rows do.
//
// # Snapshots
//
// A Snapshot reads a view of the KV Store and a version of the MemParts. The
// owner publishes a version before each write to the KV Store that adds rows
// or a part, and after each write that removes rows or a part, under the lock
// under which a reader takes a view of the KV Store and the current version.
// So the version of a snapshot holds every row and every file that its view
// needs:
//
//   - A version before a write holds the rows that the entry appends, with
//     their LSN, which the view before the write does not read.
//   - It holds the rows that the entry deletes, with a mark of the deletion
//     at its LSN, which hides them from the view after the write only.
//   - It holds the rows of a MemPart before a change of the columns of its
//     table, with the change, which reshapes them for the view after the
//     write only.
//   - It holds the rows of each MemPart that the entry flushes, with the
//     hash of its part: a snapshot reads them when its view names no such
//     part, and the part when it does.
//
// A Snapshot reads the parts that its view names, and drops the rows that the
// tombstones of its view delete. A Snapshot pins its version. A file that
// head no longer has leaves the disk when the durable state of the KV Store
// holds the batch that removed its key, as AfterFlush tells, no pinned
// version is before the version that removed it, and no writer reserves its
// name, which a step of the same rows can write again. A failed removal
// breaks the Store, and OnBroken stops the process.
//
// # Scans
//
// A scan takes the days of its range of times one after another, in
// increasing order or in reverse, and reads the keys of the parts of a day
// when it reaches the day. It reads the tombstones that can delete its
// rows: of its tenant and of the expiries for a scan of one tenant. In a
// day, it merges the rows of the parts and of the MemPart in the order of a
// part, or in the reverse order. A part opens when the merge reaches the first
// row that the part can hold, by its ranges of tenant IDs and of times, and
// a row group is decoded when the merge reaches the first row that it can
// hold. ScanBatches gives the rows in batches, and ends a batch before each
// such read and at the end of each day, so a reader that stops after a
// batch leaves the later row groups, parts, and days unread.
//
// A scan after a place, a time and a sequence number, starts each part
// whose rows of its tenant are in that order at the first row group that
// can hold a row after the place: it searches the row groups by halves, by
// their bounds, and by their keys when the bounds do not decide.
//
// A scan with a Select decodes the columns that Select reads first, and
// gives Select the rows of each row group that the scan reads. It decodes
// the other columns of a row group only when Select keeps one of its rows.
// A failure of Select is the failure of the caller, and breaks nothing.
//
// # Steps
//
// A Step replaces parts: a merge of the unmerged parts of a day, with the
// small merged ones, into parts of the target size, or a rewrite of a part
// that a tombstone holds without the rows and the columns that the
// tombstones delete. Plan
// chooses the step from head alone. Run writes and syncs the new parts with
// no lock of the owner held. Commit replaces the inputs with the outputs
// when each input is still live, and drops the outputs otherwise. A merge
// gives each tenant whose rows reach the bytes of a tenant parts of its own,
// so that a deletion of a large tenant drops whole files.
//
// # Failures
//
// A write, sync, rename, or remove of a file that fails breaks the Store,
// with diskerr.ErrWriteFailed. A part whose bytes do not match their
// CRC-32C, that ends early, or that a decoder refuses breaks the Store, with
// diskerr.ErrDataCorrupted, and a scan returns no row of it. After a break,
// each method returns the first error, and no write reaches the disk. A
// failure outside a method of the owner calls OnBroken once.
//
// # Bounds
//
// The decoders check the number of the rows of a row group, the raw bytes
// of a chunk, and the lengths in a directory against the format and the
// file before they allocate. The Pool bounds the memory of the MemParts of
// the node: WaitRoom makes the new appends wait at its limit, and asks for
// no flush, so the flushes stay at the points of the entries. Stalled tells
// the owner of the node to make the new appends of a shard wait while a day
// has the unmerged parts of a stall, until a merge. Neither wait is for the
// apply of a committed entry, which always runs. The cache of the Pool keeps
// the decompressed chunks and the metadata of the parts within its own bound,
// apart from the cache of the blocks of the KV Store.
package columnar
