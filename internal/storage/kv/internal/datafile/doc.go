// Package datafile writes and reads the data files of the storage engine. A
// data file holds items in the order of their keys, with no key twice. It
// does not change after the writer finishes it.
//
// # Layout
//
// A data file is a sequence of physical blocks (see package block), and then
// a tail of TailSize bytes. Every number is in little endian. The parts are,
// in the order of the file:
//
//	data blocks and index blocks  every child before its parent
//	the root index block          the last index block
//	the filter block              only when the file has a filter
//	the properties block
//	the extension of the tail     0 bytes in the format version 1
//	the tail                      TailSize bytes
//
// The index is a tree of index blocks. A handle in a leaf index block names
// a data block, and a handle in an upper index block names an index block of
// the level below. The separator of the handle of a data block is not before
// the largest key of the block, and is before the smallest key of the next
// data block. The writer takes the shortest prefix of that smallest key that
// is so: the common prefix of the two keys and one more byte. When no
// prefix is so, it takes the largest key of the block. The separator of the
// last data block is its largest key. The separator of the handle of an
// index block is the last separator of that block. So the separators of
// long keys that differ early are short. The writer writes an index block
// when the next handle does not fit in it (see below), before it adds that
// handle, and it writes an upper index block in the same way, so that the
// writer streams the file and holds only one block of each level in memory.
// So every child is before its parent in the file.
//
// The checksums form a chain. The caller holds the checksum of the tail: the
// manifest has it. The tail holds the place, the size, and the checksum of
// the root, the filter, the properties, and the extension of the tail. An
// index block holds the checksum of each child. A reader checks each block
// against the checksum that its parent holds before it uses a byte of it.
//
// # Tail
//
//	offset  size  field
//	0       8     the offset of the root index block
//	8       4     the size of the root index block
//	12      4     the checksum of the root index block
//	16      8     the offset of the filter block
//	24      4     the size of the filter block
//	28      4     the checksum of the filter block
//	32      8     the offset of the properties block
//	40      4     the size of the properties block
//	44      4     the checksum of the properties block
//	48      8     the offset of the extension of the tail
//	56      4     the size of the extension of the tail
//	60      4     the checksum of the extension of the tail
//	64      4     the height of the index: 1 when the root is a leaf
//	68      4     the method of the filter: 0 for no filter, 1 for FuseAndSuRF
//	72      4     the format version
//
// The parts follow each other with no gap: the root ends where the filter
// starts, or where the properties start when there is no filter, the filter
// ends where the properties start, the properties end where the extension
// starts, and the extension ends where the tail starts. A file with no
// filter has the method 0, and the place, the size, and the checksum of its
// filter are 0. The extension of the tail is for fields that a later format
// adds. This build does not read it.
//
// The format version is the last field of the file, so that a reader of a
// later format can find it first. The properties report it, and the file
// holds it once, in the tail.
//
// # Properties block
//
// The properties block is a physical block whose body is:
//
//	offset  size  field
//	0       8     the number of items
//	8       8     the number of delete marks
//	16      8     the number of value references
//	24      8     the raw bytes of the items (base.Fixed.RawBytes)
//	32      8     the generation of the manifest of the step that wrote the file
//	40      4     the number of the file in that step
//	44      4     a, the length of the smallest key
//	48      4     b, the length of the largest key
//	52      4     g, the number of groups
//	56      4     e, the length of the extension
//	60      e     the extension, which this build skips
//	        a     the smallest key
//	        b     the largest key
//	        g     the groups, each: the length of its prefix (4 bytes), the
//	              prefix, and the bytes of the large values of the group
//	              that the items hold as values (8 bytes)
//
// A group is the prefix of a key that the GroupFunc of the writer names. A
// large value is a value of LargeValueThreshold bytes or more. The groups are
// in the order of their prefixes, with no prefix twice, and only the groups
// with a large value are there. A step reads these numbers to decide, for
// each group, whether it writes the large values to value files.
//
// The generation and the number make the bytes and the name of a file
// differ from another file with the same items.
//
// # Filter block
//
// The filter block is a physical block. The method 1 (FuseAndSuRF) combines a
// deterministic 8-bit Binary Fuse Filter (package binaryfuse) for point
// lookups with a depth-bounded SuRF (Succinct Range Filter) for range
// lookups. Its body is:
//
//	offset  size   field
//	0       4      bfLen, the byte length of the Binary Fuse Filter
//	4       bfLen  the canonical Binary Fuse Filter payload
//	        sfLen  the canonical SuRF payload (self-delimiting)
//	        4      extLen, the byte length of the extension
//	        extLen the extension, which this build skips
//
// SuRF encodes the minimal distinguishing prefixes of the sorted keys as a
// Fast Succinct Trie capped at 64 bytes of depth, with LOUDS-Dense top levels
// (256-bit label and child bitmaps plus a prefix-key bit per dense node),
// LOUDS-Sparse lower levels (label bytes plus hasChild, louds, and
// isPrefixKey bitvectors indexed by 64-bit block rank headers), and an 8-bit
// real suffix (one byte past each leaf's distinguishing prefix). Identical
// 64-byte prefixes deduplicate into a single depth-64 leaf whose suffix bit is
// cleared so MayOverlap has zero false negatives on all bounded and unbounded
// ranges. A file written into level 6 has no filter.
//
// # Where blocks end
//
// The writer ends a data block when the next item would make it larger than
// DataBlockSizeTarget, with each key counted whole. The block ends after the
// last of its items whose separator has at most 64 bytes more than the bytes
// that the shared prefix of the items up to it saves: the block holds that
// prefix once, not once for each item. The items after that point go into
// the next block. When no item has such a separator, the block takes the
// next item, and it grows past the target.
//
// A separator costs its bytes in the index, once for each data block, and
// keys that share a long prefix with their neighbours give long separators.
// The rule makes a block pay for a long separator with the prefix that it
// holds once. Without the rule, each key of 4 KiB would be alone in its
// block, and the index would grow by about one key for each key.
//
// So a data block holds one item or more. A data block that is larger than
// the target holds one item, or it holds an item whose separator to the
// next item it could not pay for.
//
// The writer ends an index block before a handle when the block holds two
// handles or more, the block would then be larger than DataBlockSizeTarget
// without the prefix that its separators share, and the block pays for its
// last separator, which the level above holds: the separator has at most 64
// bytes more than the bytes that the shared prefix of the separators of the
// block saves. Else the block takes the handle. So separators that share a
// long prefix fill an index block, a separator of a whole key goes into the
// level above only when the block pays for it, and each level of the index
// has at most half the blocks of the level below it. The height of the index
// grows with the logarithm of the number of data blocks.
//
// # The bound of the bytes of a file
//
// A data file of the Writer has at most R + n*ItemOverhead + FileOverhead
// bytes, where n is the number of its items and R the sum of their raw bytes
// (base.Fixed.RawBytes), which the properties hold. This holds when no key
// has more than base.MaxKeySize bytes, and when the caller ends the file
// after the item at which Size reached DataFileSizeTarget, as a step does,
// so that the index has at most MaxHeight levels. A step adds these bounds
// for its new files. The parts of the file add up as follows.
//
//   - A data block of m items whose keys share a prefix of p bytes has
//     block.DataFixedSize bytes, block.ItemFieldsSize bytes for each item,
//     and the keys and the values of the items, less (m-1)*p bytes: it holds
//     the prefix once. Its handle in a leaf index block has
//     block.HandleFieldsSize bytes and its separator s. A data block other
//     than the last one ends only where s has at most freeSeparator +
//     (m-1)*p bytes. So the block and its handle have at most
//     block.DataFixedSize + block.HandleFieldsSize + freeSeparator bytes
//     beyond the fields and the raw bytes of its items. The separator of
//     the last data block is the largest key: FileOverhead counts
//     base.MaxKeySize bytes for it.
//   - An index block of h handles whose separators share a prefix of q bytes
//     has block.IndexFixedSize bytes and its handles, less (h-1)*q bytes. The
//     blocks below count those handles. An index block that is not the last
//     of its level ends only where its last separator, which its handle in
//     the level above holds, has at most freeSeparator + (h-1)*q bytes. So
//     the block and its own handle have at most block.IndexFixedSize +
//     block.HandleFieldsSize + freeSeparator bytes beyond the handles that it
//     holds. Such a block holds two handles or more, so a file has fewer of
//     them than data blocks, and so than items. The last index block of each
//     level has the largest key in its handle above it: FileOverhead counts
//     block.IndexFixedSize + block.HandleFieldsSize + base.MaxKeySize bytes
//     for each of MaxHeight levels.
//   - The filter holds at most filterItemOverhead (48) bytes per item
//     (Binary Fuse <= 2 B/item plus SuRF <= 45.6875 B/item across all depth-64
//     trie shapes) and at most filterFixedSize bytes of fixed overhead.
//   - The properties have their fixed fields, which FileOverhead counts with
//     the smallest and the largest key, and, for each group, groupFieldsSize
//     bytes and its prefix. A group is there only for an item that holds a
//     large value. The raw bytes of such an item count its key twice, and
//     the prefix of the group is a prefix of that key.
//   - The tail has TailSize bytes.
//
// So ItemOverhead is the sum of block.ItemFieldsSize, the bytes of the
// filter for one item, one data block and its handle, one index block and
// its handle, and the fields of one group. FileOverhead is the sum of the
// tail, the fixed fields and the two keys of the properties, the fixed part
// of the filter, the separator of the last data block, and the last index
// block of each level.
//
// # Writing
//
// The writer writes the file under the name that its caller gives, which is
// a temporary name. It syncs the file each time SyncInterval bytes or more
// were written since the last sync, and at the end. It computes the SHA-256
// of the bytes as it writes them, so the name of the file is known at the
// end with no second read. The caller renames the file.
//
// Besides one block of each level, the writer holds the 64-bit hash and
// deduplicated 65-byte prefix of each key for the filter, and the bytes of
// large values of each group that has one. Both grow with the items of one
// file, which the step ends at DataFileSizeTarget.
//
// The bytes of a file depend only on the items, the options of the writer,
// and the format version. A writer reads no clock and no random number, and
// iterates no map in an order that reaches the file.
//
// # Reading
//
// Open reads the tail, the root, the filter, and the properties, and checks
// each. A Reader keeps the root and the filter in memory. A read of a data
// block or an index block below the root goes through a cache.Cache, with
// the name of the file, the offset of the block, and its kind (data or
// index) as its key. On a miss, the Reader reads the block from the disk,
// checks it against its checksum, and decodes and checks every byte of it
// as a block of its kind. So the cache keeps only checked blocks, and a
// block that many readers miss at the same time is read once. On a hit, the
// Reader uses the bytes of the cache, with no copy and no second check: it
// reads only the header of the block, so a hit takes the same time for a
// block of any size. An Iter retains the immutable block slices on its path
// until it moves off them or closes, so closing each Iter lets the garbage
// collector reclaim evicted blocks.
//
// BlockCache selects how a read uses the block cache: FillCache inserts misses
// into the Reader's shared cache, PeekCache takes hits from the shared cache
// without inserting misses, and LocalCache reads through a caller-supplied
// cache without touching the shared cache. Background walks use PeekCache so
// they drop no block that foreground reads use. MeteredPeekCache is PeekCache
// that counts the bytes of the blocks that it reads from the file.
//
// A Reader also checks that each child agrees with its handle: the largest
// key of a data block is not after the separator of its handle, the last
// separator of an index block is the separator of its handle, and the
// smallest key of the child is after the separator of the handle before it.
// So the keys of the file are in order across the blocks.
//
// Each failure of a read breaks the disk.FS: a failed read, a checksum that
// does not match, and bytes that are not of this format. Such a failure has
// the mark diskerr.ErrDataCorrupted, and the read returns the first error of
// the disk.FS. No read returns an item that the writer did not write.
package datafile
