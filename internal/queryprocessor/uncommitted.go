package queryprocessor

import (
	"context"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
)

// uncommittedLeader is the txn.Leader of a run that commits nothing. It
// gives the numbers of the counters of AUTO_INCREMENT columns and of row IDs
// from the values of the counters in the state that the run reads, and
// keeps what the run takes to itself: the counters of the Adjudicator do not
// change, so a dry run uses up no number that a later commit could take. The
// numbers are above every number of a row of the state, as the commits write
// the counters with their rows. It takes object IDs from the Adjudicator,
// which never gives an object ID twice.
type uncommittedLeader struct {
	ids   ObjectIDAllocator
	state *snapshots.Handle
	// numbers holds, by the key of each counter that the run used, the
	// highest number that the run took from the counter.
	numbers map[string]uint64
}

func (l *uncommittedLeader) NewObjectID() (uint64, error) { return l.ids.NewObjectID() }

func (l *uncommittedLeader) TakeNumber(_ context.Context, m commitrequest.Mark, limit, floor uint64, _ logentry.LSN) (uint64, error) {
	n, err := l.number(m.Key)
	if n = max(n, floor); err != nil || n >= limit {
		return 0, err
	}
	l.numbers[string(m.Key)] = n + 1
	return n + 1, nil
}

func (l *uncommittedLeader) TakeNumbersIfMatch(_ context.Context, takes []commitrequest.CounterTake, _ logentry.LSN) (commitrequest.CounterTakeOutcome, error) {
	base := make(map[string]uint64, len(takes))
	for _, tk := range takes {
		k := string(tk.Mark.Key)
		if _, ok := base[k]; ok {
			continue
		}
		n, err := l.number(tk.Mark.Key)
		if err != nil {
			return nil, err
		}
		base[k] = n
	}
	outcome := commitrequest.SimulateCounterTakes(takes, base, commitrequest.UseTakeLimit)
	if matched, ok := outcome.(commitrequest.CounterTakesMatched); ok {
		for k, n := range matched.Values {
			l.numbers[k] = max(l.numbers[k], n)
		}
	}
	return outcome, nil
}

// number returns the highest number that the counter at key gave: the
// number that the run took from it, or else its value in the state.
func (l *uncommittedLeader) number(key []byte) (uint64, error) {
	if n, ok := l.numbers[string(key)]; ok {
		return n, nil
	}
	value, found, err := l.state.Get(key)
	if err != nil || !found {
		return 0, err
	}
	if kind, ok := keys.KindOf(key); ok && kind == keys.RowIdCounter {
		return codec.DecodeRowIDCounter(value)
	}
	return codec.DecodeCounter(value)
}
