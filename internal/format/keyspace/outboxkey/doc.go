// Package outboxkey builds and reads the keys and the values of the events of
// EMIT ASYNC INTO: the state of each sender and of the shard, the payloads of
// the events by the hour of their emit, and the records of the events that a
// receiver stored, which drop its duplicates.
//
// The functions of the kinds are generated from the list of the kinds of
// keys, as the package keyspace says. The functions of this package that are
// not generated append the parts that the list does not describe, after a
// byte that says what a key is.
package outboxkey
