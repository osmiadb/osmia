package node

import (
	"context"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/opt"
)

// shardCommitter commits one request on the shard sh, and builds it again
// while its policy says so. Each field but beforeCommit is set.
//
// A try builds the request, runs beforeCommit on it, and commits it through
// the Adjudicator that leads sh at that time. A Committed answer ends the
// commit: committed runs, and then the entry of the answer is released, on
// every path, so that the Adjudicator keeps no wait of a caller that left.
// An Unknown answer ends it with the error of unknown. An Aborted answer
// ends it with the error of aborted, or starts the next try when that is
// nil. A BuildAgain answer starts the next try when buildAgain says so.
type shardCommitter struct {
	sh *shardUnit
	// build returns the request of a try. ok false ends the commit with the
	// zero Answer and no error.
	build func(ctx context.Context) (req commitrequest.Request, ok bool, err error)
	// aborted returns the error that ends the commit at an Aborted answer,
	// or nil to start the next try.
	aborted func(ans commitrequest.Answer) error
	// buildAgain runs at a BuildAgain answer. It returns true to start the
	// next try, and false to end the commit with the zero Answer.
	buildAgain func(ctx context.Context, ans commitrequest.Answer) (again bool, err error)
	// committed runs at a Committed answer, before the release of its
	// entry. Its error ends the commit.
	committed func(ctx context.Context, ans commitrequest.Answer) error
	// unknown returns the error that ends the commit at an Unknown answer,
	// from the error of the answer.
	unknown func(err error) error
	// beforeCommit runs on the request of each try before its commit.
	// Tests set it to change the request.
	beforeCommit opt.Val[func(*commitrequest.Request)]
}

// commit commits the request, and returns the Committed answer, or the
// zero Answer when build ended the commit.
func (c shardCommitter) commit(ctx context.Context) (commitrequest.Answer, error) {
	for {
		req, ok, err := c.build(ctx)
		if err != nil || !ok {
			return commitrequest.Answer{}, err
		}
		if hook, ok := c.beforeCommit.Get(); ok {
			hook(&req)
		}
		adj, err := c.sh.leading()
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
				defer adj.Release(ans.Ticket)
				return step{out: ans, done: true, err: c.committed(ctx, ans)}
			},
			Aborted: func(ans commitrequest.Answer) step { return step{err: c.aborted(ans)} },
			BuildAgain: func(ans commitrequest.Answer) step {
				again, err := c.buildAgain(ctx, ans)
				return step{done: !again, err: err}
			},
			Unknown: func(err error) step { return step{done: true, err: c.unknown(err)} },
		})
		if s.err != nil {
			return commitrequest.Answer{}, s.err
		}
		if s.done {
			return s.out, nil
		}
	}
}

// waitCatalog is the buildAgain of a shardCommitter whose build reads the
// catalog of sh: it waits until sh applied the change of the catalog that
// its Adjudicator appended.
func waitCatalog(sh *shardUnit) func(context.Context, commitrequest.Answer) (bool, error) {
	return func(ctx context.Context, _ commitrequest.Answer) (bool, error) {
		return true, waitShardCatalogApplied(ctx, sh)
	}
}

// committedOnly is the committed of a shardCommitter whose caller waits for
// nothing after the commit.
func committedOnly(context.Context, commitrequest.Answer) error { return nil }

// unknownErr is the unknown of a shardCommitter that fails with the error of
// the answer.
func unknownErr(err error) error { return err }

// requestHook returns the beforeCommit of a shardCommitter on the shard sh
// that runs the hook that a test stored in p, when there is one.
func requestHook(p *atomic.Pointer[func(*shardUnit, *commitrequest.Request)], sh *shardUnit) opt.Val[func(*commitrequest.Request)] {
	return opt.Some(func(req *commitrequest.Request) {
		if h := p.Load(); h != nil {
			(*h)(sh, req)
		}
	})
}
