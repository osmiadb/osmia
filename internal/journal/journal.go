// Package journal defines the Journal. The Journal gives each entry an
// LSN, commits the entries, and passes the committed entries to the State
// Machine. The bytes of an entry are opaque to it.
//
// Every Journal keeps the same promises, so that one Journal can replace
// another without a change to the leader or to the State Machine. A Journal
// of one node and a Journal of a group of nodes keep the same promises:
//
//   - Only the leader receives entries. It gives them LSNs in the order in
//     which it receives them. An entry that it does not receive never
//     commits.
//   - Before an entry commits, its LSN alone does not name it, because
//     another entry can take the same LSN after a change of the leader. A
//     Ticket names it. A wait for a Ticket reports the commit of that entry
//     only, and tells a lost entry from an entry whose fate is unknown.
//   - It never loses an entry that it reported as committed, also across a
//     restart and a change of the leader.
//   - It tells its node whether the node is the leader, and when the first
//     entry of the term of the leader commits. A new leader checks commits
//     and answers reads only after it applied the entries before that first
//     entry.
//   - It confirms with a quorum, before a read, that the node is still the
//     leader, and gives the LSN that the read must see.
//   - Each committed entry reaches the State Machine once, in LSN order,
//     alone or inside a snapshot. A State Machine that is behind the
//     entries that the Journal keeps gets a snapshot in place of the entries
//     that the snapshot holds, at its start or while it runs.
//   - It keeps every committed entry after the last checkpoint that it
//     received: the LSN up to which the state is durable. It asks the State
//     Machine for a snapshot when it must send one that it does not keep.
//
// A Journal of one node is the leader from its start to its Close, in term
// 1. The first entry of its term counts as committed at once, at the last
// committed LSN when the Journal opens. It never passes or asks for a
// snapshot.
//
// The boundary tests in test/boundary check these promises on every Log
// Layer.
package journal

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// Log is a Journal. Its methods are safe for concurrent use.
type Log interface {
	// Append attempts to enqueue the entry with the bytes data for commit.
	// When it returns logentry.Accepted, the Journal received the entry and
	// assigned its Ticket; WaitCommitted waits for the commit. When it
	// returns logentry.Full, the Journal did not receive the entry because a
	// gate limit is reached; Opened closes when room may be available, or
	// when the shared log (CommitLog or Cluster) closes or fails. Closing
	// one shard Log does not close Opened.
	//
	// The leader gives accepted entries LSNs in the order in which it
	// receives them (1, 2, 3, ...). Append does not wait for the commit.
	//
	// When Append returns an error, the Journal did not receive the entry,
	// and never commits it. It returns ErrNotLeader when the node is not the
	// leader, or when the leader drops the entry. Append does not keep data
	// after it returns, so the caller can use data again.
	Append(ctx context.Context, data []byte) (logentry.Appended, error)

	// WaitCommitted waits until the entry of ticket is committed, and
	// returns nil. It returns nil only for that entry, and never for
	// another entry at the same LSN. A committed entry is never lost.
	//
	// It returns ErrEntryLost when the node knows that the entry never
	// commits: another entry took its LSN, or the Journal committed past its
	// LSN without it. This holds also after the node lost the leadership.
	// It returns ErrCommitUnknown only when the node does not know either,
	// and lost the leadership while the fate of the entry is open. A wait
	// that the Close of the Journal ends with the fate open returns
	// ErrClosed, which also leaves the fate unknown. It returns the error of
	// ctx when ctx ends first.
	WaitCommitted(ctx context.Context, ticket logentry.Ticket) error

	// CommittedLSN returns the LSN of the last committed entry that the node
	// knows, or 0 when it knows none. The committed entries are the entries
	// at this LSN and before it. A node that is not the leader can know
	// fewer than the leader. A read uses ReadLSN.
	CommittedLSN() logentry.LSN

	// LeaderState returns the state of the leadership of the node, and a
	// channel that closes at the next change of that state. Both come from
	// one moment.
	LeaderState() (LeaderState, <-chan struct{})

	// ReadLSN confirms with a quorum that the node is the leader, and
	// returns the committed LSN at the time of the call. A read that starts
	// after the call sees the state at this LSN or after it. It fails with
	// ErrNotLeader when it cannot confirm the leadership: the read must not
	// run. It fails with the error of ctx when ctx ends first.
	ReadLSN(ctx context.Context) (logentry.LSN, error)

	// Run passes the committed entries to sm, in LSN order, each one once.
	// It starts after sm.AppliedLSN(), and passes each entry when it is
	// committed. When the Journal no longer has the entry after
	// sm.AppliedLSN(), it passes a snapshot with sm.InstallSnapshot, and
	// then the entries after the snapshot. A Journal that keeps no snapshot
	// fails with ErrDataCorrupted in the chain instead: the state lost what
	// a checkpoint made durable.
	//
	// Run returns when ctx ends, with the error of ctx, when sm fails, with
	// the error of sm, or when the Journal closes, with ErrClosed. When the
	// Journal can commit no more entries because a write failed, Run passes
	// the entries that were committed, and then returns an error with
	// ErrWriteFailed in the chain. Run does not hold a lock of the Journal
	// while it calls sm, so sm can call the methods of the Journal. Only one
	// Run runs at a time.
	Run(ctx context.Context, sm StateMachine) error

	// Checkpointed tells the Journal that the state is durable up to lsn:
	// a checkpoint holds every entry up to lsn. The Journal can drop those
	// entries, and keeps the others. It fails when lsn is after
	// CommittedLSN. A checkpoint that is not after the last one changes
	// nothing.
	Checkpointed(lsn logentry.LSN) error

	// Close stops the Journal. After Close, Run returns ErrClosed, and the
	// other methods that return an error return ErrClosed. Close of a closed
	// Journal returns ErrClosed.
	Close() error
}

// LeaderState is the state of the leadership of a node.
type LeaderState struct {
	// Term is the last term of leadership that the node knows. It grows at
	// each new term.
	Term logentry.Term
	// Leading is true while the node is the leader of Term.
	Leading bool
	// Ready is true when Leading is true and the first entry of Term
	// committed. The leader then checks commits and answers reads, after its
	// State Machine applied the entries up to ReadyLSN.
	Ready bool
	// ReadyLSN is the LSN of the last entry before the first entry of Term,
	// when Ready is true. Every entry of an earlier term that commits is at
	// this LSN or before it.
	ReadyLSN logentry.LSN
	// LeaderID names the leader of Term, or is empty when the node does not
	// know it.
	LeaderID string
}

// StateMachine is the State Machine as the Journal sees it.
type StateMachine interface {
	// AppliedLSN returns the LSN of the last entry in the state, or 0 for
	// the empty state.
	AppliedLSN() logentry.LSN
	// Apply applies the committed entry identified by ticket with the bytes
	// data. ticket.LSN() follows AppliedLSN. Apply must not change data.
	Apply(ticket logentry.Ticket, data []byte) error
	// TakeSnapshot returns a snapshot of the state at AppliedLSN. The
	// Journal calls it when it must send a snapshot that it does not keep.
	// The caller closes the snapshot.
	TakeSnapshot() (Snapshot, error)
	// InstallSnapshot replaces the state with the state of snap, whose LSN
	// is after AppliedLSN. After it returns nil, AppliedLSN is snap.LSN(),
	// and every state that the layers above built from the applied entries
	// is built again from the new state. When it fails, the state stays as
	// it was. The Journal closes snap after the call.
	InstallSnapshot(snap Snapshot) error
}

// Snapshot is the state of a State Machine at one LSN, as a set of files.
// It streams the files, and holds none of them whole in memory. Its methods
// are safe for concurrent use until Close.
type Snapshot interface {
	// LSN returns the LSN of the last entry in the state.
	LSN() logentry.LSN
	// Files returns the files of the snapshot, in increasing order of their
	// paths. The same state gives the same list.
	Files() []SnapshotFile
	// Open returns a reader of the bytes of the file at path. The reader
	// reads at most the size of the file.
	Open(path string) (*io.SectionReader, error)
	// Close lets go of the files.
	Close() error
}

// SnapshotFile is a file of a Snapshot.
type SnapshotFile struct {
	// Path is the path of the file, relative to the snapshot, with slashes.
	Path string
	// Size is the size of the file in bytes.
	Size int64
	// CRC32C is the CRC-32C (Castagnoli) checksum of the bytes of the file.
	CRC32C uint32
}

// ErrClosed is the error of a Journal after Close.
var ErrClosed = errors.New("the log layer is closed")

// ErrNotLeader is in the chain of the error of Append when the Journal did
// not receive the entry because its node is not the leader, or because the
// leader dropped the entry, and of the error of ReadLSN when the node cannot
// confirm that it is the leader. The request did not run.
var ErrNotLeader = errors.New("the node is not the leader of the log layer")

// ErrEntryLost is in the chain of the error of WaitCommitted when the entry
// of the ticket never commits.
var ErrEntryLost = errors.New("the entry is lost, and never commits")

// ErrCommitUnknown is in the chain of the error of WaitCommitted when the
// Journal cannot tell whether the entry of the ticket commits.
var ErrCommitUnknown = errors.New("the log layer cannot tell whether the entry commits")

// ErrWriteFailed is in the chain of an error of a Journal that could not
// make a write durable: a sync failed, or a write had an I/O error. The Log
// Layer cannot tell whether the data reached the disk, and a second sync
// does not make it sure, so the Journal does not try the write again. It is
// diskerr.ErrWriteFailed, which also marks the failed writes of the layers
// under the State Machine.
var ErrWriteFailed = diskerr.ErrWriteFailed

// ErrDataCorrupted is in the chain of an error of a Journal that could not
// read committed data correctly: a checksum did not match, or a read had an
// I/O error. The Journal does not skip or repair the data. It is
// diskerr.ErrDataCorrupted, which also marks the corrupted data of the layers
// under the State Machine.
var ErrDataCorrupted = diskerr.ErrDataCorrupted

// ErrRangeReclaimed reports that a requested range scan starts at an LSN whose
// entries have already been reclaimed.
type ErrRangeReclaimed struct {
	Requested logentry.LSN
	Available logentry.LSN
}

func (e *ErrRangeReclaimed) Error() string {
	return fmt.Sprintf("scan WAL range at LSN %d: entries before LSN %d were already reclaimed", e.Requested, e.Available)
}
