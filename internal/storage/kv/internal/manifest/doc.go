// Package manifest keeps the durable state of the storage engine: the
// manifest, a file that names every data file and value file of the state,
// and the switch from one manifest to the next in one rename.
//
// # State
//
// A State is the durable state, as values that do not change: the
// generation, the applied record, the runs of the seven levels and the
// position of the merge of each level, the facts of each data file and each
// value file, the next ID of a value file, and the newest time that the
// storage engine saw. The level 0 holds its runs from the oldest to the
// newest. The levels 1 to 6 hold one run at most. A Run holds its slices in
// the order of their keys, and the facts of the data files that its slices
// show, in the order of their names. All the slices of one data file are in
// one run. Each slice of a run overlaps at least one key range of its data
// file.
//
// Edit starts a new state from a state, with the next generation, and Build
// checks it. A new state shares the runs of each level that it does not
// change, and the list of the value files when it does not change it, so a
// snapshot that holds an old state keeps only what later steps changed.
// NewRun and Build run the same checks as the decoder, so the encoder never
// writes a manifest that the decoder refuses. This package does not decide
// what a step puts into a state.
//
// The IDs of the value files start at 1. A time is stored as the nanoseconds
// since the Unix epoch in an int64, so a state holds the times from the year
// 1677 to the year 2262, and the zero time for "no time".
//
// # Encoding
//
// Every number is in little endian. A key, the applied record, and an
// extension are a length of 4 bytes and their bytes. A flagged part is a
// flag byte, 0 or 1, and then the part; a part whose flag is 0 has no bytes,
// or holds 0. The manifest is:
//
//	offset  size  field
//	0       8     the mark, "OSMIAMNF"
//	8       4     the format version, 1
//	12      4+e   the extension of the manifest: empty when absent, or a
//	              16-byte cumulative-uptime timeline ID followed by trailing
//	              bytes that this build skips
//	        8     the generation
//	        8     the next ID of a value file
//	        1+8   the newest time, flagged
//	        1+4+a the applied record, flagged
//	        7 ×   each level, from the level 0 to the level 6:
//	          4     r, the number of the runs
//	          r ×   each run (below)
//	          1+4+k the position of the merge, flagged: the start of the
//	                level, or a key
//	        4     v, the number of the value files
//	        v ×   each value file (below), in the order of the IDs
//	        4     the checksum: the CRC32C of all the bytes before it
//
// A run is the number of its data files, each data file in the order of the
// names, the number of its slices, and each slice in the order of the keys:
//
//	data file                         slice
//	32    the SHA-256 of the name     4     the index of its data file
//	8     the size                    4+l   the lower bound
//	4     the checksum of the tail    1+4+u the upper bound, flagged: no
//	8     the number of the items           upper bound, or a key
//	8     the number of the delete marks
//	8     the number of the value references
//	8     the raw bytes of the items (base.Fixed.RawBytes)
//	1+8   the time of the oldest range deletion, flagged
//	4+... the key ranges: count k (1 to MaxDataFileKeyRanges) and k pairs
//	      of 4+l lower bound and 1+4+u flagged upper bound, each at most
//	      MaxDataFileKeyRangeBound bytes, sorted, non-overlapping, and
//	      non-touching; each slice of the run overlaps at least one key
//	      range of its data file
//	4+e   the extension of the record: empty when absent, or a 9-byte flagged
//	      verified time, optionally followed by a 9-byte flagged estimate of
//	      hidden bytes in lower levels and trailing bytes that this build skips
//
// A value file is its ID (8 bytes), the SHA-256 of its name (32), its size
// (8), the checksum of its tail (4), the number of its values (8), the bytes
// of its values (8), the estimate of the bytes that references refer to (8),
// its smallest key and its largest key, the time of its oldest range
// deletion, flagged, and the extension of the record (empty when absent, or a
// 9-byte flagged verified time followed by trailing bytes).
//
// Decode checks the mark and the format version before anything else, then
// the checksum, and then each part: a decoder accepts only one encoding of a
// state, and refuses a count that the bytes left cannot hold. A manifest of a
// newer format version than FormatVersion does not decode. Each error has
// the mark diskerr.ErrDataCorrupted. A decoded state keeps the timeline ID
// and trailing extension of the manifest until Edit clears them; callers in
// live-timeline mode set the timeline ID on every edit. A record keeps its
// verified time, hidden byte estimate (for a data file), and trailing
// extension while a state keeps the record. The hidden byte estimate is an
// estimate and filter, not an exact upper bound.
//
// # Directory
//
// The directory of the storage engine holds the manifest, the data files and
// the value files that it names, the lock file LockName, and the temporary
// area TempDir. The name of a manifest is its generation as 20 decimal
// digits and ".manifest". A file that is not written to its end has a name
// that ends with TempSuffix: the manifest of the generation g is written as
// Name(g)+TempSuffix, and CreateTemp and TempPath name a new data file or
// value file with a number and TempSuffix.
//
// Open and Switch run the steps that keep one complete manifest on the disk
// at each point of a crash, and their documentation lists the steps in their
// order. Switch syncs the directory after the renames of the new files and
// again after the rename of the manifest, so it does not rely on a file
// system that keeps the renames of one directory in their order.
//
// Open syncs the parent of the directory also when the directory exists, and
// syncs the directory before it removes anything. A process that stops after
// it renamed a manifest, while the operating system keeps running, leaves a
// manifest whose name is not durable. The open that reads that manifest
// makes it durable before it returns its state, and before it removes the
// manifest of the earlier generation.
//
// # Holds
//
// A Hold keeps the files of a state on the disk, and a Copy keeps the files
// of the durable state and the bytes of its manifest. The current state
// keeps its files too. A file leaves the disk when no state that something
// keeps names it: Switch removes such files after the swap, and Release
// removes them before it returns. The Dir counts the holds and claims the
// names to remove under its lock, then calls the function of SetOnRemove and
// removes each file outside that lock, in the order of their names, while
// tracking the claimed names as removals in progress. So it removes each file
// once, also when Close and a Release run at the same time, without blocking
// holds or copies on the removal of files. Switch waits before it renames any
// file whose name is still being removed, and Close waits until every removal
// in progress ends before it releases the lock file. The function of
// SetOnRemove learns the name of each such file directly before it leaves the
// disk, without the lock of the Dir held, so that the caller can close the
// file and forget what it read of it. HeldBytes is the size of the files that
// holds and copies keep and the current state does not name.
//
// # Failures
//
// A failure of the disk breaks the disk.FS, with the mark of the failure. A
// check of the open that fails is corrupted data, and breaks the FS. A call
// that breaks a rule of the caller, such as a switch to a state that is not
// of the next generation, or a new file whose final name exists already, is
// a defect of the DB: it breaks the FS with an error that has no mark of the
// disk. After the break, the Dir writes nothing and removes nothing.
package manifest
