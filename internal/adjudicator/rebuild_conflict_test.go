package adjudicator

import (
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestAdjudicatorCommitSupportsRowIDCounterRaise(t *testing.T) {
	j := newJournal(0)
	var stored map[string][]byte
	a := Start(Config{
		Journal: j,
		Clock:   fixedClock{},
		ReadChunk: func(_ context.Context, key []byte, _ logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
			if v, ok := stored[string(key)]; ok {
				return opt.Some(v), j.last, nil
			}
			return opt.None[[]byte](), j.last, nil
		},
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) },
	})
	ctrKey, err := tablekey.RowIdCounterKey(ids.ObjectID(99), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	m := RowIDCounterMark(ctrKey)
	ans := commit(t, a, Request{
		Snapshot:      0,
		Marks:         []Mark{m},
		CounterRaises: []commitrequest.CounterRaise{{Key: ctrKey, Limit: ^uint64(0), Floor: 7}},
	})
	if ans.Kind != Committed {
		t.Fatalf("commit RowIdCounter raise = %+v, want Committed", ans)
	}
	next, err := a.TakeRowID(t.Context(), ctrKey, ans.LSN, func(logentry.LSN) (uint64, logentry.LSN, error) {
		return 0, ans.LSN, nil
	})
	if err != nil || next != 8 {
		t.Fatalf("TakeRowID after raise(7) = (%d, %v), want (8, nil)", next, err)
	}
}
