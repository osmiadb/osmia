package shardcommit

import (
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

type fakeLeader struct {
	answers  []commitrequest.Answer
	errs     []error
	commits  int
	released []logentry.Ticket
}

func (f *fakeLeader) Commit(_ context.Context, _ commitrequest.Request) (commitrequest.Answer, error) {
	i := f.commits
	f.commits++
	var err error
	if i < len(f.errs) {
		err = f.errs[i]
	}
	if i < len(f.answers) {
		return f.answers[i], err
	}
	return commitrequest.Answer{}, err
}

func (f *fakeLeader) Release(t logentry.Ticket) {
	f.released = append(f.released, t)
}

func TestSingleShotExitsAfterOneAttempt(t *testing.T) {
	for _, tc := range []struct {
		name      string
		kind      commitrequest.Kind
		wantAbort int
		wantBuild int
	}{
		{"aborted", commitrequest.Aborted, 1, 0},
		{"build_again", commitrequest.BuildAgain, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fl := &fakeLeader{answers: []commitrequest.Answer{
				{Kind: tc.kind},
				{Kind: commitrequest.Committed},
			}}
			var builds, aborts, buildAgains int
			ans, err := Committer{
				Leading: func() (Leader, error) { return fl, nil },
				Build: func(context.Context) (commitrequest.Request, bool, error) {
					builds++
					return commitrequest.Request{}, true, nil
				},
				Committed: func(context.Context, commitrequest.Answer) error {
					t.Error("Committed ran on non-committed answer")
					return nil
				},
				Unknown:      UnknownErr,
				BeforeCommit: nil,
			}.CommitOnce(t.Context(), SingleShot{
				OnAborted: func(commitrequest.Answer) error {
					aborts++
					return nil
				},
				OnBuildAgain: func(context.Context, commitrequest.Answer) error {
					buildAgains++
					return nil
				},
			})
			if err != nil || ans.Kind != 0 {
				t.Fatalf("CommitOnce = (%+v, %v), want zero Answer and nil error", ans, err)
			}
			if fl.commits != 1 || builds != 1 || aborts != tc.wantAbort || buildAgains != tc.wantBuild {
				t.Errorf("commits=%d builds=%d aborts=%d buildAgains=%d, want 1, 1, %d, %d",
					fl.commits, builds, aborts, buildAgains, tc.wantAbort, tc.wantBuild)
			}
		})
	}
}

func TestRetryLoopHonorsOutcomeAndHook(t *testing.T) {
	fl := &fakeLeader{answers: []commitrequest.Answer{
		{Kind: commitrequest.Aborted},
		{Kind: commitrequest.BuildAgain},
		{Kind: commitrequest.Aborted},
	}}
	stop := errors.New("stop retrying")
	var builds, hooks, aborts, buildAgains int
	_, err := Committer{
		Leading: func() (Leader, error) { return fl, nil },
		Build: func(context.Context) (commitrequest.Request, bool, error) {
			builds++
			return commitrequest.Request{}, true, nil
		},
		Committed: CommittedOnly,
		Unknown:   UnknownErr,
		BeforeCommit: func(*commitrequest.Request) {
			hooks++
		},
	}.CommitRetry(t.Context(), RetryLoop{
		OnAborted: func(commitrequest.Answer) (Outcome, error) {
			aborts++
			if aborts == 2 {
				return Stop, stop
			}
			return Again, nil
		},
		OnBuildAgain: func(context.Context, commitrequest.Answer) (Outcome, error) {
			buildAgains++
			return Again, nil
		},
	})
	if !errors.Is(err, stop) {
		t.Fatalf("CommitRetry err = %v, want %v", err, stop)
	}
	if fl.commits != 3 || builds != 3 || hooks != 3 || aborts != 2 || buildAgains != 1 {
		t.Errorf("commits=%d builds=%d hooks=%d aborts=%d buildAgains=%d, want 3, 3, 3, 2, 1",
			fl.commits, builds, hooks, aborts, buildAgains)
	}

	// Zero Outcome (Stop) with nil error terminates without spinning.
	fl2 := &fakeLeader{answers: []commitrequest.Answer{{Kind: commitrequest.Aborted}}}
	var zeroAborts int
	ans, err := Committer{
		Leading:      func() (Leader, error) { return fl2, nil },
		Build:        func(context.Context) (commitrequest.Request, bool, error) { return commitrequest.Request{}, true, nil },
		Committed:    CommittedOnly,
		Unknown:      UnknownErr,
		BeforeCommit: nil,
	}.CommitRetry(t.Context(), RetryLoop{
		OnAborted: func(commitrequest.Answer) (Outcome, error) {
			zeroAborts++
			return Stop, nil
		},
		OnBuildAgain: func(context.Context, commitrequest.Answer) (Outcome, error) { return Stop, nil },
	})
	if err != nil || ans.Kind != 0 || fl2.commits != 1 || zeroAborts != 1 {
		t.Errorf("Stop with nil err = (%+v, %v), commits=%d aborts=%d; want zero, nil, 1, 1", ans, err, fl2.commits, zeroAborts)
	}

	// RetryOnNil adapts nil -> Again and non-nil -> Stop.
	stop2 := errors.New("halt")
	var adapted int
	fn := RetryOnNil(func(commitrequest.Answer) error {
		adapted++
		if adapted == 2 {
			return stop2
		}
		return nil
	})
	if out, err := fn(commitrequest.Answer{}); out != Again || err != nil {
		t.Errorf("RetryOnNil(nil) = (%d, %v), want (Again, nil)", out, err)
	}
	if out, err := fn(commitrequest.Answer{}); out != Stop || !errors.Is(err, stop2) {
		t.Errorf("RetryOnNil(err) = (%d, %v), want (Stop, %v)", out, err, stop2)
	}
}

func TestTicketReleaseAndUnknownAndBuildStop(t *testing.T) {
	// Non-zero ticket is released even when Committed returns an error.
	nonzero := logentry.NewTicket(1, 7)
	fl := &fakeLeader{answers: []commitrequest.Answer{{Kind: commitrequest.Committed, LSN: 7, Ticket: nonzero}}}
	committedErr := errors.New("post-commit wait failed")
	_, err := Committer{
		Leading:      func() (Leader, error) { return fl, nil },
		Build:        func(context.Context) (commitrequest.Request, bool, error) { return commitrequest.Request{}, true, nil },
		Committed:    func(context.Context, commitrequest.Answer) error { return committedErr },
		Unknown:      UnknownErr,
		BeforeCommit: nil,
	}.CommitOnce(t.Context(), SingleShot{
		OnAborted:    func(commitrequest.Answer) error { return nil },
		OnBuildAgain: func(context.Context, commitrequest.Answer) error { return nil },
	})
	if !errors.Is(err, committedErr) {
		t.Fatalf("err = %v, want %v", err, committedErr)
	}
	if len(fl.released) != 1 || fl.released[0] != nonzero {
		t.Fatalf("released = %v, want [%+v]", fl.released, nonzero)
	}

	// Zero ticket is never passed to Release.
	flZero := &fakeLeader{answers: []commitrequest.Answer{{Kind: commitrequest.Committed, LSN: 0}}}
	ans, err := Committer{
		Leading:      func() (Leader, error) { return flZero, nil },
		Build:        func(context.Context) (commitrequest.Request, bool, error) { return commitrequest.Request{}, true, nil },
		Committed:    CommittedOnly,
		Unknown:      UnknownErr,
		BeforeCommit: nil,
	}.CommitOnce(t.Context(), SingleShot{
		OnAborted:    func(commitrequest.Answer) error { return nil },
		OnBuildAgain: func(context.Context, commitrequest.Answer) error { return nil },
	})
	if err != nil || ans.Kind != commitrequest.Committed || len(flZero.released) != 0 {
		t.Errorf("zero ticket commit = (%+v, %v), released=%v; want Committed, nil, []", ans, err, flZero.released)
	}

	// Unknown returns wrapped error from Unknown handler.
	raw := errors.New("lost reply")
	wrapped := errors.New("wrapped unknown")
	flUnk := &fakeLeader{answers: []commitrequest.Answer{{Kind: commitrequest.Unknown, Err: raw}}}
	_, err = Committer{
		Leading:   func() (Leader, error) { return flUnk, nil },
		Build:     func(context.Context) (commitrequest.Request, bool, error) { return commitrequest.Request{}, true, nil },
		Committed: CommittedOnly,
		Unknown: func(got error) error {
			if !errors.Is(got, raw) {
				t.Errorf("Unknown got %v, want %v", got, raw)
			}
			return wrapped
		},
		BeforeCommit: nil,
	}.CommitOnce(t.Context(), SingleShot{
		OnAborted:    func(commitrequest.Answer) error { return nil },
		OnBuildAgain: func(context.Context, commitrequest.Answer) error { return nil },
	})
	if !errors.Is(err, wrapped) {
		t.Errorf("Unknown result = %v, want %v", err, wrapped)
	}

	// Build returning ok=false commits nothing.
	flSkip := &fakeLeader{}
	ans, err = Committer{
		Leading:      func() (Leader, error) { return flSkip, nil },
		Build:        func(context.Context) (commitrequest.Request, bool, error) { return commitrequest.Request{}, false, nil },
		Committed:    CommittedOnly,
		Unknown:      UnknownErr,
		BeforeCommit: nil,
	}.CommitOnce(t.Context(), SingleShot{
		OnAborted:    func(commitrequest.Answer) error { return nil },
		OnBuildAgain: func(context.Context, commitrequest.Answer) error { return nil },
	})
	if err != nil || ans.Kind != 0 || flSkip.commits != 0 {
		t.Errorf("Build ok=false = (%+v, %v), commits=%d; want zero, nil, 0", ans, err, flSkip.commits)
	}
}
