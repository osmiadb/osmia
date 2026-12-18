// Package streamkey builds and reads the keys and the values of the state of
// the Streams on a shard: the end of a Stream, the visible and the scheduled
// events of each tenant, the indexes of the shard, and the state of a
// schedule. It also encodes the receipts that a client gives back to settle
// a delivered event.
//
// The functions of the kinds are generated from the list of the kinds of
// keys, as the package keyspace says. The functions of this package that are
// not generated append the parts that the list does not describe, after a
// byte that says what a key is. AppendEventRef and ReadEventRef encode where
// an event is and how large it is, and the values of the package
// consumerkey hold that encoding too.
package streamkey
