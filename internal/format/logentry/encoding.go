package logentry

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// EncodeEntry encodes the leader time and the mutations of e. It does not
// encode e.LSN, because the Journal gives the LSN when it receives the
// bytes. It fails when a mutation is nil or a pointer, when a TableDeleteRange
// does not have Lower before Upper, when a StreamDelete breaks the rules of
// CheckStreamDelete, when a Columnar mutation breaks the rules of
// CheckColumnarAppend, CheckColumnarDelete, CheckExpireColumnarParts, or
// CheckColumnarAlterTable, or
// when the leader time is outside the years 1 to 9999. Every build
// refuses to apply such an entry, so the leader must not pass it to the
// Journal.
func EncodeEntry(e Entry) ([]byte, error) {
	ts := timestamppb.New(e.LeaderTime)
	if err := ts.CheckValid(); err != nil {
		return nil, fmt.Errorf("encode the entry: the leader time %s is outside the years 1 to 9999: %w", e.LeaderTime.UTC().Format(time.RFC3339Nano), err)
	}
	msg := &internalv1.Entry{
		LeaderTime:     ts,
		Effects:        make([]*internalv1.Effect, len(e.Mutations)),
		CatalogVersion: uint64(e.CatalogVersion),
		ShardMapEpoch:  e.ShardMapEpoch,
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
			kind = &internalv1.Effect{Kind: &internalv1.Effect_TableDeleteRange{TableDeleteRange: &internalv1.TableDeleteRange{Lower: eff.Lower, Upper: eff.Upper}}}
		case StreamAppend:
			kind = &internalv1.Effect{Kind: &internalv1.Effect_StreamAppend{StreamAppend: &internalv1.StreamAppend{StreamId: uint64(eff.Stream), Position: eff.Position, Events: eff.Events}}}
		case ColumnarAppend:
			if err := CheckColumnarAppend(i, len(e.Mutations), eff); err != nil {
				return nil, fmt.Errorf("encode the entry: %w", err)
			}
			kind = &internalv1.Effect{Kind: &internalv1.Effect_ColumnarAppend{ColumnarAppend: columnarAppendMessage(eff)}}
		case ColumnarDelete:
			if err := CheckColumnarDelete(i, len(e.Mutations), eff); err != nil {
				return nil, fmt.Errorf("encode the entry: %w", err)
			}
			kind = &internalv1.Effect{Kind: &internalv1.Effect_ColumnarDelete{ColumnarDelete: &internalv1.ColumnarDelete{TableId: eff.TableID, HasTenant: eff.HasTenant, Tenant: eff.Tenant}}}
		case ExpireColumnarParts:
			if err := CheckExpireColumnarParts(i, len(e.Mutations), eff); err != nil {
				return nil, fmt.Errorf("encode the entry: %w", err)
			}
			kind = &internalv1.Effect{Kind: &internalv1.Effect_ExpireColumnarParts{ExpireColumnarParts: expireMessage(eff)}}
		case StreamDelete:
			if err := CheckStreamDelete(i, len(e.Mutations), eff); err != nil {
				return nil, fmt.Errorf("encode the entry: %w", err)
			}
			kind = &internalv1.Effect{Kind: &internalv1.Effect_StreamDelete{StreamDelete: streamDeleteMessage(eff)}}
		case ColumnarAlterTable:
			if err := CheckColumnarAlterTable(i, len(e.Mutations), eff); err != nil {
				return nil, fmt.Errorf("encode the entry: %w", err)
			}
			kind = &internalv1.Effect{Kind: &internalv1.Effect_ColumnarAlterTable{ColumnarAlterTable: alterMessage(eff)}}
		case nil:
			return nil, fmt.Errorf("encode the entry: mutation %d of %d is nil", i, len(e.Mutations))
		default:
			return nil, fmt.Errorf("encode the entry: mutation %d of %d has the type %T, and the mutations are the types TablePut, TableDelete, TableDeleteRange, StreamAppend, StreamDelete, ColumnarAppend, ColumnarDelete, ExpireColumnarParts, and ColumnarAlterTable", i, len(e.Mutations), eff)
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

// unknownMutationError is the error of the mutation i of n of the entry at lsn,
// whose kind this build does not know.
type unknownMutationError struct {
	lsn  LSN
	i, n int
}

func (e *unknownMutationError) Error() string {
	return fmt.Sprintf("decode the entry at LSN %d: mutation %d of %d has a kind that this build does not know", e.lsn, e.i, e.n)
}

func (e *unknownMutationError) Is(target error) bool { return target == ErrUnknownMutation }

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
		LeaderTime:     msg.LeaderTime.AsTime(),
		CatalogVersion: LSN(msg.GetCatalogVersion()),
		ShardMapEpoch:  msg.GetShardMapEpoch(),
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
			del := TableDeleteRange{Lower: r.GetLower(), Upper: r.GetUpper()}
			if err := CheckRange(i, len(msg.Effects), del); err != nil {
				return Entry{}, fmt.Errorf("decode the entry at LSN %d: %w", lsn, err)
			}
			e.Mutations[i] = del
		case *internalv1.Effect_StreamAppend:
			a := kind.StreamAppend
			e.Mutations[i] = StreamAppend{Stream: StreamID(a.GetStreamId()), Position: a.GetPosition(), Events: a.GetEvents()}
		case *internalv1.Effect_StreamDelete:
			d := streamDelete(kind.StreamDelete)
			if err := CheckStreamDelete(i, len(msg.Effects), d); err != nil {
				return Entry{}, fmt.Errorf("decode the entry at LSN %d: %w", lsn, err)
			}
			e.Mutations[i] = d
		case *internalv1.Effect_ColumnarAppend:
			a, err := columnarAppend(i, len(msg.Effects), kind.ColumnarAppend)
			if err != nil {
				return Entry{}, fmt.Errorf("decode the entry at LSN %d: %w", lsn, err)
			}
			e.Mutations[i] = a
		case *internalv1.Effect_ColumnarDelete:
			d := kind.ColumnarDelete
			del := ColumnarDelete{TableID: d.GetTableId(), HasTenant: d.GetHasTenant(), Tenant: d.GetTenant()}
			if err := CheckColumnarDelete(i, len(msg.Effects), del); err != nil {
				return Entry{}, fmt.Errorf("decode the entry at LSN %d: %w", lsn, err)
			}
			e.Mutations[i] = del
		case *internalv1.Effect_ExpireColumnarParts:
			x := expire(kind.ExpireColumnarParts)
			if err := CheckExpireColumnarParts(i, len(msg.Effects), x); err != nil {
				return Entry{}, fmt.Errorf("decode the entry at LSN %d: %w", lsn, err)
			}
			e.Mutations[i] = x
		case *internalv1.Effect_ColumnarAlterTable:
			a, err := alterTable(i, len(msg.Effects), kind.ColumnarAlterTable)
			if err != nil {
				return Entry{}, fmt.Errorf("decode the entry at LSN %d: %w", lsn, err)
			}
			e.Mutations[i] = a
		default:
			return Entry{}, &unknownMutationError{lsn: lsn, i: i, n: len(msg.Effects)}
		}
	}
	return e, nil
}

// columnarAppendMessage returns the message of a, which CheckColumnarAppend
// accepts.
func columnarAppendMessage(a ColumnarAppend) *internalv1.ColumnarAppend {
	msg := &internalv1.ColumnarAppend{
		TableId:           a.TableID,
		PartitionDay:      a.PartitionDay,
		HasTenant:         a.HasTenant,
		Tenant:            a.Tenant,
		TimeIndexColumnId: a.TimeIndexColumnID,
		Columns:           make([]*internalv1.ColumnarColumn, len(a.Columns)),
		FirstSeq:          a.FirstSeq,
		Timestamps:        a.Timestamps,
		Rows:              a.Rows,
	}
	for j, c := range a.Columns {
		msg.Columns[j] = &internalv1.ColumnarColumn{
			ColumnId: c.ColumnID,
			Kind:     internalv1.TypeKind(c.Kind),
			Nullable: c.Nullable,
			Scale:    uint32(c.Scale),
			Indexed:  c.Indexed,
		}
	}
	return msg
}

// columnarAppend returns the ColumnarAppend of msg, the mutation i of n. It
// fails when a kind or a scale does not fit in a byte, or when the result
// breaks a rule of CheckColumnarAppend.
func columnarAppend(i, n int, msg *internalv1.ColumnarAppend) (ColumnarAppend, error) {
	a := ColumnarAppend{
		TableID:           msg.GetTableId(),
		PartitionDay:      msg.GetPartitionDay(),
		HasTenant:         msg.GetHasTenant(),
		Tenant:            msg.GetTenant(),
		TimeIndexColumnID: msg.GetTimeIndexColumnId(),
		Columns:           make([]ColumnarColumnSpec, len(msg.GetColumns())),
		FirstSeq:          msg.GetFirstSeq(),
		Timestamps:        msg.GetTimestamps(),
		Rows:              msg.GetRows(),
	}
	for j, c := range msg.GetColumns() {
		kind, scale := c.GetKind(), c.GetScale()
		if kind < 0 || kind > math.MaxUint8 || scale > math.MaxUint8 {
			return ColumnarAppend{}, fmt.Errorf("mutation %d of %d appends rows to the Append-Only table %d, and its column %d has the kind %d and the scale %d; each fits in a byte", i, n, a.TableID, j, kind, scale)
		}
		a.Columns[j] = ColumnarColumnSpec{
			ColumnID: c.GetColumnId(),
			Kind:     uint8(kind),
			Nullable: c.GetNullable(),
			Scale:    uint8(scale),
			Indexed:  c.GetIndexed(),
		}
	}
	if err := CheckColumnarAppend(i, n, a); err != nil {
		return ColumnarAppend{}, err
	}
	return a, nil
}

// expireMessage returns the message of x.
func expireMessage(x ExpireColumnarParts) *internalv1.ExpireColumnarParts {
	msg := &internalv1.ExpireColumnarParts{TableId: x.TableID, Partitions: make([]*internalv1.ExpiredPartition, len(x.Partitions))}
	for j, p := range x.Partitions {
		msg.Partitions[j] = &internalv1.ExpiredPartition{PartitionDay: p.PartitionDay, MaxTimestamp: p.MaxTimestamp}
	}
	return msg
}

// expire returns the ExpireColumnarParts of msg.
func expire(msg *internalv1.ExpireColumnarParts) ExpireColumnarParts {
	x := ExpireColumnarParts{TableID: msg.GetTableId(), Partitions: make([]ExpiredPartition, len(msg.GetPartitions()))}
	for j, p := range msg.GetPartitions() {
		x.Partitions[j] = ExpiredPartition{PartitionDay: p.GetPartitionDay(), MaxTimestamp: p.GetMaxTimestamp()}
	}
	return x
}

// alterMessage returns the message of a, which CheckColumnarAlterTable
// accepts.
func alterMessage(a ColumnarAlterTable) *internalv1.ColumnarAlterTable {
	msg := &internalv1.ColumnarAlterTable{TableId: a.TableID, Columns: make([]*internalv1.ColumnarAlterColumn, len(a.Columns)), DroppedColumnIds: a.DroppedColumnIDs}
	for j, c := range a.Columns {
		msg.Columns[j] = &internalv1.ColumnarAlterColumn{
			ColumnId:             c.ColumnID,
			Kind:                 internalv1.TypeKind(c.Kind),
			Scale:                uint32(c.Scale),
			Indexed:              c.Indexed,
			HasOriginDefault:     c.HasOriginDefault,
			OriginDefaultPayload: c.OriginDefault,
		}
	}
	return msg
}

// alterTable returns the ColumnarAlterTable of msg, the mutation i of n. It
// fails when a kind or a scale does not fit in a byte, or when the result
// breaks a rule of CheckColumnarAlterTable.
func alterTable(i, n int, msg *internalv1.ColumnarAlterTable) (ColumnarAlterTable, error) {
	a := ColumnarAlterTable{TableID: msg.GetTableId(), DroppedColumnIDs: msg.GetDroppedColumnIds()}
	if cols := msg.GetColumns(); len(cols) > 0 {
		a.Columns = make([]ColumnarAlterColumn, len(cols))
	}
	for j, c := range msg.GetColumns() {
		kind, scale := c.GetKind(), c.GetScale()
		if kind < 0 || kind > math.MaxUint8 || scale > math.MaxUint8 {
			return ColumnarAlterTable{}, fmt.Errorf("mutation %d of %d changes the columns of the Append-Only table %d, and its column %d has the kind %d and the scale %d; each fits in a byte", i, n, a.TableID, j, kind, scale)
		}
		a.Columns[j] = ColumnarAlterColumn{
			ColumnID:         c.GetColumnId(),
			Kind:             uint8(kind),
			Scale:            uint8(scale),
			Indexed:          c.GetIndexed(),
			HasOriginDefault: c.GetHasOriginDefault(),
			OriginDefault:    c.GetOriginDefaultPayload(),
		}
	}
	if err := CheckColumnarAlterTable(i, n, a); err != nil {
		return ColumnarAlterTable{}, err
	}
	return a, nil
}
