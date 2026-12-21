// Package shardcommit runs a build-and-commit protocol against a shard's
// leading Adjudicator.
//
// Each attempt builds a request, runs an optional BeforeCommit hook on it,
// resolves the current Leader, and calls Commit. A Committed answer runs
// Committed and then releases any non-zero entry Ticket on every exit path,
// including when Committed returns an error. An Unknown answer ends the commit
// with Unknown's error. Aborted and BuildAgain answers follow the RetryPolicy:
// SingleShot always ends the commit after one attempt, while RetryLoop starts
// another attempt only when the handler returns Again and no error.
package shardcommit

import (
	"context"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// Leader is the subset of a shard Adjudicator needed to commit a request and
// release its wait entry.
type Leader interface {
	Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error)
	Release(ticket logentry.Ticket)
}

// Outcome tells RetryLoop whether to stop after handling an Aborted or
// BuildAgain answer or to start another build-and-commit attempt. Its zero
// value is Stop.
type Outcome uint8

const (
	// Stop ends the commit without starting another attempt.
	Stop Outcome = iota
	// Again builds and commits a new request.
	Again
)

// RetryPolicy controls how Committer handles Aborted and BuildAgain answers.
// Only SingleShot and RetryLoop implement it.
type RetryPolicy interface {
	handleAborted(ans commitrequest.Answer) (Outcome, error)
	handleBuildAgain(ctx context.Context, ans commitrequest.Answer) (Outcome, error)
}

// SingleShot runs at most one Commit attempt. On Aborted or BuildAgain it
// runs the corresponding handler and returns immediately without retrying.
//
//exhaustruct:enforce
type SingleShot struct {
	OnAborted    func(commitrequest.Answer) error
	OnBuildAgain func(context.Context, commitrequest.Answer) error
}

func (p SingleShot) handleAborted(ans commitrequest.Answer) (Outcome, error) {
	return Stop, p.OnAborted(ans)
}

func (p SingleShot) handleBuildAgain(ctx context.Context, ans commitrequest.Answer) (Outcome, error) {
	return Stop, p.OnBuildAgain(ctx, ans)
}

// RetryLoop retries on Aborted or BuildAgain only when the handler returns
// Again with a nil error. Returning Stop or a non-nil error ends the commit.
//
//exhaustruct:enforce
type RetryLoop struct {
	OnAborted    func(commitrequest.Answer) (Outcome, error)
	OnBuildAgain func(context.Context, commitrequest.Answer) (Outcome, error)
}

func (p RetryLoop) handleAborted(ans commitrequest.Answer) (Outcome, error) {
	return p.OnAborted(ans)
}

func (p RetryLoop) handleBuildAgain(ctx context.Context, ans commitrequest.Answer) (Outcome, error) {
	return p.OnBuildAgain(ctx, ans)
}

// Committer builds and commits one request through the Leader returned by
// Leading on each attempt. Each field except BeforeCommit must be set.
//
//exhaustruct:enforce
type Committer struct {
	Leading func() (Leader, error)
	// Build returns the request for an attempt. ok false ends the commit with
	// the zero Answer and no error.
	Build func(ctx context.Context) (req commitrequest.Request, ok bool, err error)
	// Committed runs at a Committed answer, before releasing any non-zero
	// entry Ticket. Its error ends the commit.
	Committed func(ctx context.Context, ans commitrequest.Answer) error
	// Unknown returns the error that ends the commit at an Unknown answer.
	Unknown func(err error) error
	// BeforeCommit runs on the request of each attempt before Commit.
	// Tests use it to adjust the request.
	BeforeCommit func(*commitrequest.Request)
}

// CommitOnce runs a single Commit attempt using policy.
func (c Committer) CommitOnce(ctx context.Context, policy SingleShot) (commitrequest.Answer, error) {
	return c.commit(ctx, policy)
}

// CommitRetry runs Commit attempts according to policy until committed,
// stopped, canceled, or failed.
func (c Committer) CommitRetry(ctx context.Context, policy RetryLoop) (commitrequest.Answer, error) {
	return c.commit(ctx, policy)
}

func (c Committer) commit(ctx context.Context, policy RetryPolicy) (commitrequest.Answer, error) {
	for {
		req, ok, err := c.Build(ctx)
		if err != nil || !ok {
			return commitrequest.Answer{}, err
		}
		if c.BeforeCommit != nil {
			c.BeforeCommit(&req)
		}
		adj, err := c.Leading()
		if err != nil {
			return commitrequest.Answer{}, err
		}
		ans, err := adj.Commit(ctx, req)
		if err != nil {
			return commitrequest.Answer{}, err
		}
		type step struct {
			out  commitrequest.Answer
			done bool
			err  error
		}
		s := ans.Match(commitrequest.AnswerCases[step]{
			Committed: func(ans commitrequest.Answer) step {
				if !ans.Ticket.IsZero() {
					defer adj.Release(ans.Ticket)
				}
				return step{out: ans, done: true, err: c.Committed(ctx, ans)}
			},
			Aborted: func(ans commitrequest.Answer) step {
				outcome, err := policy.handleAborted(ans)
				return step{done: isDone(outcome), err: err}
			},
			BuildAgain: func(ans commitrequest.Answer) step {
				outcome, err := policy.handleBuildAgain(ctx, ans)
				return step{done: isDone(outcome), err: err}
			},
			Unknown: func(err error) step {
				return step{done: true, err: c.Unknown(err)}
			},
		})
		if s.err != nil {
			return commitrequest.Answer{}, s.err
		}
		if s.done {
			return s.out, nil
		}
	}
}

func isDone(o Outcome) bool {
	switch o {
	case Stop:
		return true
	case Again:
		return false
	}
	return true
}

// RetryOnNil adapts a handler whose nil error means retry into a RetryLoop
// Aborted handler.
func RetryOnNil(fn func(commitrequest.Answer) error) func(commitrequest.Answer) (Outcome, error) {
	return func(ans commitrequest.Answer) (Outcome, error) {
		if err := fn(ans); err != nil {
			return Stop, err
		}
		return Again, nil
	}
}

// CommittedOnly is the Committed handler for callers that wait for nothing
// after a commit.
func CommittedOnly(context.Context, commitrequest.Answer) error { return nil }

// UnknownErr is the Unknown handler that returns the answer error unchanged.
func UnknownErr(err error) error { return err }
