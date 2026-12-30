package logentry

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// EncodeEntry encodes the leader time and the mutations of e. It does not
// encode e.LSN, because the Journal gives the LSN when it receives the
// bytes. It fails when a mutation is nil or a pointer, when a TableDeleteRange
// does not have Lower before Upper, when a StreamDelete breaks the rules of
// CheckStreamDelete, or when the leader time is outside the years 1 to 9999. Every build
// refuses to apply such an entry, so the leader must not pass it to the
// Journal.
func EncodeEntry(e Entry) ([]byte, error) {
	ts := timestamppb.New(e.LeaderTime.Time())
	if err := ts.CheckValid(); err != nil {
		return nil, fmt.Errorf("encode the entry: the leader time %s is outside the years 1 to 9999: %w", e.LeaderTime.Time().UTC().Format(time.RFC3339Nano), err)
	}
	msg := &internalv1.Entry{
		LeaderTime:     ts,
		Effects:        make([]*internalv1.Effect, len(e.Mutations)),
		CatalogVersion: uint64(e.CatalogVersion),
		ShardMapEpoch:  uint64(e.ShardMapEpoch),
		TtlOrigin:      e.TTLOrigin,
	}
	if refLSN, ok := e.RefLSN.Get(); ok {
		msg.RefLsn = new(uint64(refLSN))
	}
	if date, ok := e.Date.Get(); ok && date != e.LeaderTime.EpochMicros() {
		msg.DateMicros = new(int64(date))
	}
	for i, eff := range e.Mutations {
		var kind *internalv1.Effect
		switch eff := eff.(type) {
		case TablePut:
			kind = &internalv1.Effect{Kind: &internalv1.Effect_TablePut{TablePut: &internalv1.TablePut{Key: eff.Key, Value: eff.Value}}}
		case TableDelete:
			kind = &internalv1.Effect{Kind: &internalv1.Effect_TableDelete{TableDelete: &internalv1.TableDelete{Key: eff.Key}}}
		case TableDeleteRange:
			if err := CheckRange(i, len(e.Mutations), eff); err != nil {
				return nil, fmt.Errorf("encode the entry: %w", err)
			}
			if eff.Elapsed < 0 {
				return nil, fmt.Errorf("encode the entry: mutation %d of %d has negative elapsed duration %s", i, len(e.Mutations), eff.Elapsed)
			}
			kind = &internalv1.Effect{Kind: &internalv1.Effect_TableDeleteRange{TableDeleteRange: &internalv1.TableDeleteRange{Lower: eff.Lower, Upper: eff.Upper, ElapsedNanos: uint64(eff.Elapsed)}}}
		case StreamAppend:
			kind = &internalv1.Effect{Kind: &internalv1.Effect_StreamAppend{StreamAppend: &internalv1.StreamAppend{StreamId: uint64(eff.Stream), Position: uint64(eff.Position), Events: eff.Events}}}
		case StreamDelete:
			if err := CheckStreamDelete(i, len(e.Mutations), eff); err != nil {
				return nil, fmt.Errorf("encode the entry: %w", err)
			}
			kind = &internalv1.Effect{Kind: &internalv1.Effect_StreamDelete{StreamDelete: streamDeleteMessage(eff)}}
		case nil:
			return nil, fmt.Errorf("encode the entry: mutation %d of %d is nil", i, len(e.Mutations))
		default:
			return nil, fmt.Errorf("encode the entry: mutation %d of %d has the type %T, and the mutations are the types TablePut, TableDelete, TableDeleteRange, StreamAppend, and StreamDelete", i, len(e.Mutations), eff)
		}
		msg.Effects[i] = kind
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode the entry: %w", err)
	}
	return data, nil
}

// ErrUnknownMutation is in the chain of the error of an entry with a mutation of
// a kind that this build does not know. A later build wrote the entry, so
// this build cannot apply it, and skipping the mutation would build another
// state.
var ErrUnknownMutation = errors.New("a mutation has a kind that this build does not know")

// UnknownMutationError is the error of the mutation i of n of the entry at lsn,
// whose kind this build does not know.
type UnknownMutationError struct {
	lsn  LSN
	i, n int
}

func (e *UnknownMutationError) Error() string {
	return fmt.Sprintf("decode the entry at LSN %d: mutation %d of %d has a kind that this build does not know", e.lsn, e.i, e.n)
}

func (e *UnknownMutationError) Is(target error) bool { return target == ErrUnknownMutation }

// CheckRange returns an error when r, the mutation i of n, does not have Lower
// before Upper. A range that is empty or reversed deletes no key, so it is a
// defect of the leader.
func CheckRange(i, n int, r TableDeleteRange) error {
	if bytes.Compare(r.Lower, r.Upper) >= 0 {
		return fmt.Errorf("mutation %d of %d deletes the range from a lower key of %d bytes up to an upper key of %d bytes, and the lower key is not before the upper key", i, n, len(r.Lower), len(r.Upper))
	}
	return nil
}

// DecodeEntry decodes the entry at lsn from data, which EncodeEntry made.
// It skips the fields that it does not know, because a later build can add
// fields that only add information. It fails when data is not an encoded
// entry, when the entry has no valid leader time, or when a mutation has a
// kind that it does not know. The error of an unknown kind has
// ErrUnknownMutation in its chain.
func DecodeEntry(lsn LSN, data []byte) (Entry, error) {
	var msg internalv1.Entry
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return Entry{}, fmt.Errorf("decode the entry at LSN %d: %w", lsn, err)
	}
	if msg.LeaderTime == nil {
		return Entry{}, fmt.Errorf("decode the entry at LSN %d: the entry has no leader time", lsn)
	}
	if err := msg.LeaderTime.CheckValid(); err != nil {
		return Entry{}, fmt.Errorf("decode the entry at LSN %d: the leader time is not valid: %w", lsn, err)
	}
	e := Entry{
		LSN:            lsn,
		LeaderTime:     ids.StampOf(msg.LeaderTime.AsTime()),
		CatalogVersion: LSN(msg.GetCatalogVersion()),
		ShardMapEpoch:  ids.ShardMapEpoch(msg.GetShardMapEpoch()),
		TTLOrigin:      msg.GetTtlOrigin(),
	}
	if msg.RefLsn != nil {
		e.RefLSN = opt.Some(LSN(*msg.RefLsn))
	}
	if msg.DateMicros != nil {
		if date := ids.EpochMicros(*msg.DateMicros); date != e.LeaderTime.EpochMicros() {
			e.Date = opt.Some(date)
		}
	}
	if len(msg.Effects) > 0 {
		e.Mutations = make([]Mutation, len(msg.Effects))
	}
	for i, eff := range msg.Effects {
		switch kind := eff.GetKind().(type) {
		case *internalv1.Effect_TablePut:
			e.Mutations[i] = TablePut{Key: kind.TablePut.GetKey(), Value: kind.TablePut.GetValue()}
		case *internalv1.Effect_TableDelete:
			e.Mutations[i] = TableDelete{Key: kind.TableDelete.GetKey()}
		case *internalv1.Effect_TableDeleteRange:
			r := kind.TableDeleteRange
			elapsed := r.GetElapsedNanos()
			if elapsed > math.MaxInt64 {
				return Entry{}, fmt.Errorf("decode the entry at LSN %d: mutation %d of %d has elapsed_nanos %d above %d", lsn, i, len(msg.Effects), elapsed, int64(math.MaxInt64))
			}
			del := TableDeleteRange{Lower: r.GetLower(), Upper: r.GetUpper(), Elapsed: time.Duration(elapsed)}
			if err := CheckRange(i, len(msg.Effects), del); err != nil {
				return Entry{}, fmt.Errorf("decode the entry at LSN %d: %w", lsn, err)
			}
			e.Mutations[i] = del
		case *internalv1.Effect_StreamAppend:
			a := kind.StreamAppend
			e.Mutations[i] = StreamAppend{Stream: StreamID(a.GetStreamId()), Position: StreamPos(a.GetPosition()), Events: a.GetEvents()}
		case *internalv1.Effect_StreamDelete:
			d := streamDelete(kind.StreamDelete)
			if err := CheckStreamDelete(i, len(msg.Effects), d); err != nil {
				return Entry{}, fmt.Errorf("decode the entry at LSN %d: %w", lsn, err)
			}
			e.Mutations[i] = d
		default:
			return Entry{}, &UnknownMutationError{lsn: lsn, i: i, n: len(msg.Effects)}
		}
	}
	return e, nil
}
