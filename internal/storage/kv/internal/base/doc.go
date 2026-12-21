// Package base holds the types that every part of the storage engine
// shares: the kinds of an item, the reference to a large value, the names of
// the files, the ranges of keys and the slices, the comparison of keys, the
// iterator over items, the function that gives the group of a key, the
// fixed values, and JoinErr for combining errors without re-wrapping a sticky
// failure.
//
// # Keys and ranges
//
// Keys are byte strings in the order of bytes.Compare. A Range holds the keys
// from its lower bound, included, up to its upper bound, excluded. An Upper
// is either a key or "no upper bound", which is after every key. A Range
// whose lower bound is not before its upper bound is empty.
//
// The range of a new data file is from its smallest key to the key right
// after its largest key. KeyAfter gives that key: the key with one 0 byte
// added at its end. No key is between a key and KeyAfter of it.
//
// # Items
//
// An item is a key and one of three things: a value, a delete mark, or a
// reference to a large value in a value file. The Kind of an item says which.
// A ValueRef names the value file by its ID, the value by its ordinal in the
// file, and holds the size of the value and its checksum.
//
// # Files
//
// A data file and a value file are named by the SHA-256 of all their bytes,
// in lowercase hexadecimal, and an extension for the kind of the file:
// ".data" or ".value". FileName holds such a name.
//
// # Fixed values
//
// The fixed values of the storage engine are constants that tools/defgen
// generates from a definition file. LoadFixed returns them, with small
// values for some of them in the test-only build when a test turns the
// small thresholds on.
package base
