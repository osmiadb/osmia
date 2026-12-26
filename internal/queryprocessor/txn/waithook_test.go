package txn

import (
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type fastLeader struct {
	lastCtx context.Context
	next    uint64
}

func (l *fastLeader) NewObjectID() (uint64, error) { return 1, nil }

func (l *fastLeader) TakeNumber(ctx context.Context, _ commitrequest.Mark, _, _ uint64, _ logentry.LSN) (uint64, error) {
	l.lastCtx = ctx
	l.next++
	return l.next, nil
}

func (l *fastLeader) TakeNumbersIfMatch(ctx context.Context, _ []commitrequest.CounterTake, _ logentry.LSN) (commitrequest.CounterTakeOutcome, error) {
	l.lastCtx = ctx
	return commitrequest.CounterTakesMatched{}, nil
}

var waitHookCtxSink context.Context

func TestWaitHookCtxCachedZeroAllocs(t *testing.T) {
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	lead := &fastLeader{}
	tx := New(newSnapshot(0), lead, acct.Request())
	tx.acct = acct
	tx.alloc.lead = lead

	first := tx.alloc.waitHookCtx(acct)
	second := tx.alloc.waitHookCtx(acct)
	if first != second {
		t.Fatalf("waitHookCtx rebuilt context instead of caching per account")
	}
	// Invoking the cached hook on an account without seats is a no-op.
	commitrequest.RunWaitHook(first)

	if allocs := testing.AllocsPerRun(100, func() {
		waitHookCtxSink = tx.alloc.waitHookCtx(acct)
	}); allocs != 0 {
		t.Fatalf("cached waitHookCtx allocated %v objects/op, want 0", allocs)
	}

	mark := commitrequest.Mark{Key: []byte("counter/1"), Value: commitrequest.Counter}
	// First TakeNumber registers counterUse and charges the account.
	if _, err := tx.TakeNumber(mark, 1_000_000); err != nil {
		t.Fatalf("seed TakeNumber: %v", err)
	}
	firstCtx := lead.lastCtx
	if firstCtx != first {
		t.Fatalf("TakeNumber did not pass cached wait-hook context")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := tx.TakeNumber(mark, 1_000_000); err != nil {
			t.Fatalf("cached TakeNumber: %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("cached fast-path TakeNumber allocated %v objects/op, want 0", allocs)
	}
}
