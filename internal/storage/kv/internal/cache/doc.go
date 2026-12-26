// Package cache keeps blocks of the files of the storage engine in memory,
// within a fixed bound.
//
// # Blocks
//
// Cache holds blocks. A Key names a block: the store that holds the file, the
// name of its file, the offset of the block in the file, and a kind that the
// caller chooses. A name is the SHA-256 of all the bytes of a file, and a file
// does not change after it is written. Store separates files of identical
// bytes in different stores, so a corrupted block in one store never poisons
// reads in another. So the bytes of a block at a Key never change, and a hit
// needs no check: the read function checked the bytes when it read them.
//
// Get returns the block of a Key. On a miss, it calls the read function of
// the caller in the goroutine of the caller. Readers that miss the same Key
// while one read runs wait for that read, and get its bytes or its error.
// So a block is read once, however many readers miss it at the same time.
// The cache starts no goroutine.
//
// Get returns the immutable bytes of a block. The caller must not change them.
// Eviction removes the selected block from the cache even if a reader still
// holds its slice; that slice stays valid until the reader stops using it,
// and its memory is no longer counted in Cache.Bytes.
//
// Peek reads a block for a walk that should not change the cache, such as
// the background work of the storage engine. On a hit, it returns the cached
// immutable bytes without copying them. On a miss, it reads the block with
// the read function of the caller. It keeps nothing, so the walk drops no
// block that readers use, and its reads change neither the queues, the hit
// counters, nor the counts of hits and misses.
//
// The cache counts the bytes of a block and a fixed charge for each block,
// which covers the bookkeeping of the block and of one key in the list of
// recent keys below. The count never goes above the budget. The cache takes
// memory as it fills, and takes nothing for the budget when it is made. A
// block lives in a byte slice of its own, which holds no pointers, so the
// garbage collector does not walk it.
//
// When a new block does not fit, the cache drops old blocks, including blocks
// that readers are still reading. A block whose charge is more than a tenth
// of the budget is never kept. Such a block would push out the whole first
// queue below by itself, and a block can be many MiB when it holds a large
// value inline.
//
// # The choice of the block to drop
//
// The cache has two queues of blocks and a list of keys. A new block enters
// the first queue. A Get hit records a hit counter on the block under the
// shared read lock (capped at three). When a block reaches the oldest end of
// the first queue, a block with at least one recorded hit moves to the main
// queue with its counter decremented by one; otherwise its key enters the list
// of recent keys and the block is dropped. A block whose key is in that list
// enters the main queue when it is read again. The list holds at most as many
// keys as the cache holds blocks, and drops its oldest key first.
//
// To make room, the cache takes from the first queue while that queue holds
// a tenth of the budget or more, or while the main queue holds no block. Else
// it takes the oldest block of the main queue. A block of the main queue with
// a non-zero hit counter gets another round with its counter decremented by
// one. Otherwise it is dropped.
//
// One walk over all the data therefore passes through the first queue only,
// and does not push out the blocks of the main queue that readers use again
// and again.
//
// The choice depends only on the order of the calls of Get. It does not
// depend on the order of a map, on time, or on random numbers.
//
// # Metrics
//
// Cache.Bytes is the count of the bytes in the cache. The caller reports it.
package cache
