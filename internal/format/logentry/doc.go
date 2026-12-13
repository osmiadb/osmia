// Package logentry defines the log entry: the LSN, the term and the ticket
// that name an entry before its commit, the entry, its mutations, and their
// encoding. The leader builds the entries, the Journal keeps their bytes,
// and the State Machine applies them. The package belongs to none of them,
// so that the Journal and the State Machine use these types and do not
// import each other. It also defines the encoding of an event of a stream:
// the bytes of each event of a StreamAppend.
//
// The encoding is the heaviest promise of compatibility: a build
// applies the entries that an earlier build wrote, and refuses an entry with
// a kind of mutation that it does not know.
package logentry
