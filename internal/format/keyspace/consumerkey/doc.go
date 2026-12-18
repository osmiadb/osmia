// Package consumerkey builds and reads the keys and the values of the state
// of a Consumer, or of a Queue, on a shard: for each tenant, the counts, the
// events that are not settled, and the DLQ; and for the shard, the state of
// the Consumer and the tenants that it must visit again.
//
// The functions of the kind are generated from the list of the kinds of
// keys, as the package keyspace says. The functions of this package that are
// not generated append the parts that the list does not describe, after a
// byte that says what a key is. A value of an event holds where the event
// is in the encoding of the package streamkey.
package consumerkey
