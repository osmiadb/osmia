package node

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
)

type stubCommitLeader struct {
	answers  []commitrequest.Answer
	commits  int
	released []logentry.Ticket
}

func (s *stubCommitLeader) Commit(_ context.Context, _ commitrequest.Request) (commitrequest.Answer, error) {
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

func TestTransitionIsSingleShotOnAbortedAndBuildAgain(t *testing.T) {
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
				n.transitions.done = map[passWork]bool{}
				w := passWork{promoteWork, ids.ObjectID(42)}
				leader := &stubCommitLeader{answers: []commitrequest.Answer{
					{Kind: tc.kind},
					{Kind: commitrequest.Committed, LSN: 1, Ticket: logentry.NewTicket(1, 1)},
				}}
				err := n.transition(t.Context(), sh, func() (shardcommit.Leader, error) { return leader, nil }, 1, commitrequest.StreamPromote{Stream: 42}, w)
				if err != nil {
					t.Fatalf("transition(%s) err = %v, want nil", tc.name, err)
				}
				if leader.commits != 1 {
					t.Fatalf("transition(%s) performed %d commits, want 1 (no spin retry)", tc.name, leader.commits)
				}
				if !n.transitions.finished(w) {
					t.Fatalf("transition(%s) did not finish work %+v", tc.name, w)
				}
				if len(leader.released) != 0 {
					t.Fatalf("transition(%s) released %v, want none", tc.name, leader.released)
				}
			})
		})
	}

	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := leadNode(t, Options{InMemory: true, Clock: struct{ clock.Clock }{clk}})
		sh := n.global

		// Committed with LSN == 0 and zero ticket finishes work without calling Release.
		n.transitions.done = map[passWork]bool{}
		wZero := passWork{promoteWork, ids.ObjectID(43)}
		leaderZero := &stubCommitLeader{answers: []commitrequest.Answer{
			{Kind: commitrequest.Committed, LSN: 0, NextDue: opt.Some[ids.EpochMicros](100)},
		}}
		if err := n.transition(t.Context(), sh, func() (shardcommit.Leader, error) { return leaderZero, nil }, 1, commitrequest.StreamPromote{Stream: 43}, wZero); err != nil {
			t.Fatalf("transition zero LSN err = %v", err)
		}
		if !n.transitions.finished(wZero) || len(leaderZero.released) != 0 {
			t.Errorf("zero LSN: finished=%v released=%v, want true and []", n.transitions.finished(wZero), leaderZero.released)
		}

		// Committed with non-zero ticket releases ticket and does not mark work finished.
		n.transitions.done = map[passWork]bool{}
		wLive := passWork{promoteWork, ids.ObjectID(44)}
		ticket := logentry.NewTicket(2, 9)
		leaderLive := &stubCommitLeader{answers: []commitrequest.Answer{
			{Kind: commitrequest.Committed, LSN: 9, Ticket: ticket},
		}}
		if err := n.transition(t.Context(), sh, func() (shardcommit.Leader, error) { return leaderLive, nil }, 1, commitrequest.StreamPromote{Stream: 44}, wLive); err != nil {
			t.Fatalf("transition committed err = %v", err)
		}
		if n.transitions.finished(wLive) {
			t.Errorf("committed transition finished work %+v prematurely", wLive)
		}
		if len(leaderLive.released) != 1 || leaderLive.released[0] != ticket {
			t.Errorf("released = %v, want [%+v]", leaderLive.released, ticket)
		}
	})
}

func TestRetireIsSingleShotAndMarksRetryOnAbortedAndBuildAgain(t *testing.T) {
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
				v, err := sh.machine.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if cerr := v.Close(); cerr != nil {
						t.Error(cerr)
					}
				}()
				n.retirement.done = map[passWork]bool{}
				n.retirement.retry = false
				w := passWork{retireWork, ids.ObjectID(77)}
				leader := &stubCommitLeader{answers: []commitrequest.Answer{
					{Kind: tc.kind},
					{Kind: commitrequest.Committed, LSN: 2, Ticket: logentry.NewTicket(1, 2)},
				}}
				del := logentry.StreamDelete{Stream: 77, Ranges: []logentry.StreamPosRange{{Start: 0, End: 5}}}
				err = n.retire(t.Context(), sh, func() (shardcommit.Leader, error) { return leader, nil }, v, del, w)
				if err != nil {
					t.Fatalf("retire(%s) err = %v, want nil", tc.name, err)
				}
				if leader.commits != 1 {
					t.Fatalf("retire(%s) performed %d commits, want 1 (no spin retry)", tc.name, leader.commits)
				}
				if !n.retirement.finished(w) {
					t.Fatalf("retire(%s) did not finish work %+v", tc.name, w)
				}
				if !n.retirement.retry {
					t.Fatalf("retire(%s) did not set retirement.retry = true", tc.name)
				}
				if len(leader.released) != 0 {
					t.Fatalf("retire(%s) released %v, want none", tc.name, leader.released)
				}
			})
		})
	}

	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := leadNode(t, Options{InMemory: true, Clock: struct{ clock.Clock }{clk}})
		sh := n.global
		v, err := sh.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := v.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()

		// Committed with fewer than maxRetiredRanges releases ticket and finishes work.
		n.retirement.done = map[passWork]bool{}
		n.retirement.retry = false
		wDone := passWork{retireWork, ids.ObjectID(78)}
		ticket := logentry.NewTicket(3, 12)
		leaderDone := &stubCommitLeader{answers: []commitrequest.Answer{
			{Kind: commitrequest.Committed, LSN: 12, Ticket: ticket},
		}}
		del := logentry.StreamDelete{Stream: 78, Ranges: []logentry.StreamPosRange{{Start: 0, End: 3}}}
		if err := n.retire(t.Context(), sh, func() (shardcommit.Leader, error) { return leaderDone, nil }, v, del, wDone); err != nil {
			t.Fatalf("retire committed err = %v", err)
		}
		if !n.retirement.finished(wDone) || n.retirement.retry {
			t.Errorf("committed retire: finished=%v retry=%v, want true, false", n.retirement.finished(wDone), n.retirement.retry)
		}
		if len(leaderDone.released) != 1 || leaderDone.released[0] != ticket {
			t.Errorf("released = %v, want [%+v]", leaderDone.released, ticket)
		}
	})
}
