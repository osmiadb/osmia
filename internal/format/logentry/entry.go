package logentry

import (
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// LSN is the log sequence number of a committed entry. The Journal gives
// the entries the LSNs 1, 2, 3, and so on, in the order in which it receives
// them. LSN 0 is the position before the first entry.
type LSN uint64

// Entry is a committed entry: the result of the writes of a transaction, or
// of a transition that the leader decided, such as one that time drives. The
// leader resolves every value that is not deterministic before it makes the
// entry, so that the State Machine applies the mutations and runs no SQL.
type Entry struct {
	// LSN is the position of the entry in the log. The Journal gives it.
	LSN LSN
	// LeaderTime is the stamp of the entry. The stamps of the entries in LSN
	// order strictly increase.
	LeaderTime ids.Stamp
	// Date is the wall-clock date of the entry when it differs from
	// LeaderTime. When None, the date is LeaderTime.EpochMicros().
	Date opt.Val[ids.EpochMicros]
	// CatalogVersion is the Meta catalog version carried by a Data Shard
	// entry, or 0 on Meta entries where catalog mutations advance the catalog
	// version to the entry LSN.
	CatalogVersion LSN
	// ShardMapEpoch is the ShardMap epoch under which the leader built the
	// entry, or 0 when unset.
	ShardMapEpoch ids.ShardMapEpoch
	// RefLSN is the highest RefKV LSN referenced by a Data Shard entry, or
	// missing when the entry referenced no SHARED snapshot.
	RefLSN opt.Val[LSN]
	// TTLOrigin reports whether the entry holds row or column deletions
	// performed by table TTL.
	TTLOrigin bool
	// Mutations are the absolute writes of the entry, in the order in which the
	// State Machine applies them.
	Mutations []Mutation
}

// EntryDate returns the wall-clock date of e: Date when set, and otherwise
// LeaderTime.EpochMicros().
func (e Entry) EntryDate() ids.EpochMicros {
	if d, ok := e.Date.Get(); ok {
		return d
	}
	return e.LeaderTime.EpochMicros()
}

// Mutation is one absolute write of an entry. A mutation gives the value that
// it writes, and never a change to the value that the state has, so that
// applying an entry again builds the same state. The types of this package
// are the only mutations.
type Mutation interface {
	// AcceptMutation calls the method of v for the type of the mutation.
	AcceptMutation(v MutationVisitor)
	isMutation()
}

// MutationVisitor has one method for each type of Mutation. A decision that
// differs for each type implements it, so that a new type of Mutation does
// not compile until each such decision handles it.
type MutationVisitor interface {
	VisitTablePut(TablePut)
	VisitTableDelete(TableDelete)
	VisitTableDeleteRange(TableDeleteRange)
	VisitStreamAppend(StreamAppend)
	VisitStreamDelete(StreamDelete)
}

// TablePut writes Value at Key in the Table / State layer. It replaces the
// value that Key has.
type TablePut struct {
	Key   []byte
	Value []byte
}

// TableDelete removes Key from the Table / State layer. A key that does not
// exist stays absent.
type TableDelete struct {
	Key []byte
}

// TableDeleteRange removes every key of the Table / State layer from Lower up
// to Upper. Lower is in the range, and Upper is not. Lower must be before
// Upper. Elapsed is the elapsed time since the range deletion originated, or 0
// when the deletion originates with this entry. A later mutation of the entry,
// and a later entry, can write a key in the range again. A View taken before
// the entry still reads the keys of the range.
type TableDeleteRange struct {
	Lower   []byte
	Upper   []byte
	Elapsed time.Duration
}

// StreamID identifies a stream of the Stream layer.
type StreamID = ids.ObjectID

// StreamPos identifies the position of an event in a stream of the Stream
// layer.
type StreamPos = ids.StreamPos

// StreamAppend adds Events to the end of a stream of the Stream layer.
// Position is the number of events that the stream got before the first of
// Events, so that the append goes to a fixed position. Each event is opaque
// bytes to the State Machine.
type StreamAppend struct {
	Stream   StreamID
	Position StreamPos
	Events   [][]byte
}

func (m TablePut) AcceptMutation(v MutationVisitor)         { v.VisitTablePut(m) }
func (m TableDelete) AcceptMutation(v MutationVisitor)      { v.VisitTableDelete(m) }
func (m TableDeleteRange) AcceptMutation(v MutationVisitor) { v.VisitTableDeleteRange(m) }
func (m StreamAppend) AcceptMutation(v MutationVisitor)     { v.VisitStreamAppend(m) }
func (m StreamDelete) AcceptMutation(v MutationVisitor)     { v.VisitStreamDelete(m) }

func (TablePut) isMutation()         {}
func (TableDelete) isMutation()      {}
func (TableDeleteRange) isMutation() {}
func (StreamAppend) isMutation()     {}
