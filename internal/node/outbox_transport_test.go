package node

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
)

type stubCommitLeader struct {
	answers  []commitrequest.Answer
	requests []commitrequest.Request
	commits  int
	released []logentry.Ticket
}

func (s *stubCommitLeader) Commit(_ context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	s.requests = append(s.requests, req)
	i := s.commits
	s.commits++
	if i < len(s.answers) {
		return s.answers[i], nil
	}
	return commitrequest.Answer{Kind: commitrequest.Committed}, nil
}

func (s *stubCommitLeader) Release(t logentry.Ticket) {
	s.released = append(s.released, t)
}

func TestCommitOutboxRetriesOnAbortedAndBuildAgain(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind commitrequest.Kind
	}{
		{"aborted", commitrequest.Aborted},
		{"build_again", commitrequest.BuildAgain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				n := leadNode(t, Options{InMemory: true, Clock: struct{ clock.Clock }{clk}})
				sh := n.global
				ticket := logentry.NewTicket(1, 7)
				leader := &stubCommitLeader{answers: []commitrequest.Answer{
					{Kind: tc.kind},
					{Kind: commitrequest.Committed, LSN: 7, Ticket: ticket},
				}}
				builds := 0
				ans, err := commitOutbox(
					t.Context(),
					n,
					sh,
					func() (shardcommit.Leader, error) { return leader, nil },
					opt.None[ids.Stamp](),
					commitrequest.DiskFullAllowInternal,
					func(*catalogView) (commitrequest.StreamOp, bool, error) {
						builds++
						return commitrequest.OutboxRetireDedup{}, true, nil
					},
				)
				if err != nil {
					t.Fatalf("commitOutbox(%s) err = %v, want nil", tc.name, err)
				}
				if ans.Kind != commitrequest.Committed || ans.LSN != 7 {
					t.Fatalf("commitOutbox(%s) ans = %+v, want Committed at LSN 7", tc.name, ans)
				}
				if builds != 2 || leader.commits != 2 {
					t.Fatalf("commitOutbox(%s) builds = %d, commits = %d, want 2 and 2", tc.name, builds, leader.commits)
				}
				if len(leader.released) != 1 || leader.released[0] != ticket {
					t.Fatalf("commitOutbox(%s) released = %v, want [%+v]", tc.name, leader.released, ticket)
				}
			})
		})
	}
}

func TestCommitOutboxReturnsLeaderUnavailableAtBuildCap(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind commitrequest.Kind
	}{
		{"aborted", commitrequest.Aborted},
		{"build_again", commitrequest.BuildAgain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				n := leadNode(t, Options{InMemory: true, Clock: struct{ clock.Clock }{clk}})
				sh := n.global
				answers := make([]commitrequest.Answer, maxOutboxBuilds+1)
				for i := range answers {
					answers[i] = commitrequest.Answer{Kind: tc.kind}
				}
				leader := &stubCommitLeader{answers: answers}
				builds := 0
				_, err := commitOutbox(
					t.Context(),
					n,
					sh,
					func() (shardcommit.Leader, error) { return leader, nil },
					opt.None[ids.Stamp](),
					commitrequest.DiskFullAllowInternal,
					func(*catalogView) (commitrequest.StreamOp, bool, error) {
						builds++
						return commitrequest.OutboxRetireDedup{}, true, nil
					},
				)
				if dbErr, ok := errors.AsType[*dberr.Error](err); !ok || dbErr.Reason() != reasons.LeaderUnavailable {
					t.Fatalf("commitOutbox(%s) err = %v, want LEADER_UNAVAILABLE", tc.name, err)
				}
				if builds != maxOutboxBuilds || leader.commits != maxOutboxBuilds {
					t.Fatalf("commitOutbox(%s) builds = %d, commits = %d, want %d and %d", tc.name, builds, leader.commits, maxOutboxBuilds, maxOutboxBuilds)
				}
			})
		})
	}
}

func TestCommitOutboxStampsDiskFullPolicy(t *testing.T) {
	for _, policy := range []commitrequest.DiskFullPolicy{
		commitrequest.DiskFullRejectClient,
		commitrequest.DiskFullAllowInternal,
	} {
		t.Run(policy.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				n := leadNode(t, Options{InMemory: true, Clock: struct{ clock.Clock }{clk}})
				leader := &stubCommitLeader{}
				if _, err := commitOutbox(
					t.Context(),
					n,
					n.global,
					func() (shardcommit.Leader, error) { return leader, nil },
					opt.None[ids.Stamp](),
					policy,
					func(*catalogView) (commitrequest.StreamOp, bool, error) {
						return commitrequest.OutboxRetireDedup{}, true, nil
					},
				); err != nil {
					t.Fatalf("commitOutbox(%s): %v", policy, err)
				}
				if len(leader.requests) != 1 || leader.requests[0].DiskFullPolicy != policy {
					t.Fatalf("stamped DiskFullPolicy = %+v, want %s", leader.requests, policy)
				}
			})
		})
	}
}

func TestOutboxLeaderTimeUsesStampForUpkeepSweepWhenWallClockSteppedBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sc := &wallShiftClock{base: v}
		n := streamNode(t, sc, nil)
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		a, b := ts[0], ts[1]
		sender := shardOf(n, a)
		emitAsync(t, n, a, events, b, 's', 1)
		n.o.Executor.RunUntilQuiet()
		if got := countKeys(t, sender, outboxkey.OutboxHourRefSpan()); got != 1 {
			t.Fatalf("sender outbox hour refs before jump = %d, want 1", got)
		}
		// Advance wall clock 2 hours, raise sender stamp to that hour, then
		// step wall clock back to the emit hour.
		sc.setOffset(2 * time.Hour)
		wantHour, ok := outboxkey.OutboxHour(sender.currentAdj().Stamp())
		if !ok {
			t.Fatal("invalid stamp hour")
		}
		sc.setOffset(0)
		gotHour, ok := outboxkey.OutboxHour(outboxLeader{adj: sender.currentAdj()}.LeaderTime())
		if !ok || gotHour != wantHour {
			t.Fatalf("outboxLeader.LeaderTime hour = %d (ok=%t), want stamp hour %d", gotHour, ok, wantHour)
		}
		n.outbox.WakeUpkeep()
		n.o.Executor.RunUntilQuiet()
		if got := countKeys(t, sender, outboxkey.OutboxHourRefSpan()); got != 0 {
			t.Fatalf("sender outbox hour refs after upkeep sweep = %d, want 0", got)
		}
	})
}
