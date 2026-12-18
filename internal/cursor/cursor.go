// Package cursor holds RangeCursor, the cursor that reads ranges of keys of
// a state one after another.
//
// The KV Store makes the cursors, and the Query Processor reads through
// them. Both name this one type, so neither imports the other, and the KV
// Store, which treats keys and values as opaque bytes, imports no package of
// the byte formats.
package cursor

// RangeCursor reads ranges of a state one after another, each as a scan of
// the state reads it: fn gets each key from lower up to upper and its value,
// in the order of the keys for Scan and in the reverse order for
// ScanReverse. lower is in the range, and upper is not. A nil upper is after
// every key. fn must not keep key or value after it returns. A scan stops at
// the first error of fn, and returns it.
//
// A RangeCursor keeps what it read open between the reads, so a read of a
// range near the range before it reads less: the reads of ranges in the
// order of their keys move forward through the data. A RangeCursor is for
// one goroutine. Close releases it, and returns the first error of a read of
// the data.
type RangeCursor interface {
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error
	Close() error
}
