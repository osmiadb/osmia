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
)

// leader is what the leader gives the transactions outside their snapshots:
// the object IDs and the numbers of the counters of the AUTO_INCREMENT
// columns, which the Adjudicator gives. The Adjudicator reads a counter that
// it does not hold from the last state that the State Machine applied. The
// transaction of a run alone takes its numbers through the run, which holds
// the token that an append of the Adjudicator needs.
type leader struct {
	p *Processor
	// alone is the run alone of the transaction, or nil.
	alone Alone
}

// numbers is the part of the Adjudicator and of a run alone that gives the
// numbers of the counters.
type numbers interface {
	TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error)
	TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) (commitrequest.CounterTakeOutcome, error)
}

func (l leader) NewObjectID() (uint64, error) { return l.p.adj.NewObjectID() }

func (l leader) TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN) (uint64, error) {
	return l.numbers().TakeNumber(ctx, m, limit, floor, snapshot, l.read(ctx, m.Key))
}

func (l leader) TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN) (commitrequest.CounterTakeOutcome, error) {
	return l.numbers().TakeNumbersIfMatch(ctx, takes, snapshot, func(key []byte) commitrequest.ReadCounter {
		return l.read(ctx, key)
	})
}

// numbers returns the run alone of the transaction, or the Adjudicator.
func (l leader) numbers() numbers {
	if l.alone != nil {
		return l.alone
	}
	return l.p.adj
}

// read returns the read of the counter at key: it waits until the State
// Machine applied the entry at the LSN from, and reads the counter in the
// last state that the State Machine applied. It fails when ctx ends first,
// and when the State Machine stopped.
func (l leader) read(ctx context.Context, key []byte) commitrequest.ReadCounter {
	return func(from logentry.LSN) (uint64, logentry.LSN, error) {
		if err := l.p.waitApplied(ctx, from); err != nil {
			return 0, 0, err
		}
		view, err := l.p.storage.View()
		if err != nil {
			return 0, 0, stateStopped()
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
// It waits until s has applied at least from, opens a View, reads key, closes
// the View, and returns a cloned copy of the value (no value when the key is
// absent) alongside the View's LSN.
func ReadChunk(s Storage) commitrequest.ReadChunk {
	return func(ctx context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
		select {
		case <-s.Wait(from):
		case <-ctx.Done():
			return opt.None[[]byte](), 0, ctx.Err()
		}
		if _, err := s.Applied(); err != nil {
			return opt.None[[]byte](), 0, stateStopped()
		}
		view, err := s.View()
		if err != nil {
			return opt.None[[]byte](), 0, stateStopped()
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
