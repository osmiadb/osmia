package queryprocessor

import (
	"bytes"
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
)

// leader provides object IDs and counter numbers to transactions using only the
// narrow ObjectIDAllocator and NumberAllocator roles (or the Alone run's
// allocator during serialized execution).
type leader struct {
	ids         ObjectIDAllocator
	num         NumberAllocator
	alone       Alone
	waitApplied func(ctx context.Context, lsn logentry.LSN) error
	storage     Storage
}

func (l leader) NewObjectID() (uint64, error) { return l.ids.NewObjectID() }

func (l leader) TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN) (uint64, error) {
	return l.numbers().TakeNumber(ctx, m, limit, floor, snapshot, l.read(ctx, m.Key))
}

func (l leader) TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN) (commitrequest.CounterTakeOutcome, error) {
	return l.numbers().TakeNumbersIfMatch(ctx, takes, snapshot, func(key []byte) commitrequest.ReadCounter {
		return l.read(ctx, key)
	})
}

func (l leader) numbers() NumberAllocator {
	if l.alone != nil {
		return l.alone
	}
	return l.num
}

func (l leader) read(ctx context.Context, key []byte) commitrequest.ReadCounter {
	return func(from logentry.LSN) (uint64, logentry.LSN, error) {
		commitrequest.RunWaitHook(ctx)
		if err := l.waitApplied(ctx, from); err != nil {
			return 0, 0, err
		}
		view, err := l.storage.View()
		if err != nil {
			return 0, 0, snapshots.StateStopped()
		}
		at := view.LSN()
		value, found, err := view.Get(key)
		err = errors.Join(err, view.Close())
		if err != nil || !found {
			return 0, at, err
		}
		if kind, ok := keys.KindOf(key); ok && kind == keys.RowIdCounter {
			n, err := codec.DecodeRowIDCounter(value)
			return n, at, err
		}
		n, err := codec.DecodeCounter(value)
		return n, at, err
	}
}

// ReadChunk returns a commitrequest.ReadChunk callback backed by s.View().
func ReadChunk(s Storage) commitrequest.ReadChunk {
	return func(ctx context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
		select {
		case <-s.Wait(from):
		case <-ctx.Done():
			return opt.None[[]byte](), 0, ctx.Err()
		}
		if _, err := s.Applied(); err != nil {
			return opt.None[[]byte](), 0, snapshots.StateStopped()
		}
		view, err := s.View()
		if err != nil {
			return opt.None[[]byte](), 0, snapshots.StateStopped()
		}
		at := view.LSN()
		value, found, err := view.Get(key)
		out := opt.None[[]byte]()
		if err == nil && found {
			out = opt.Some(bytes.Clone(value))
		}
		err = errors.Join(err, view.Close())
		if err != nil {
			return opt.None[[]byte](), at, err
		}
		return out, at, nil
	}
}
