package exec

import (
	"errors"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ShardView is the read of one Data Shard of a CROSS TENANT query: a Txn
// that reads the rows of the tenants of the shard alone, and the rows of
// the tables without a tenant column, and the account of its reads. A part
// of a statement that runs on the view uses no other Txn and no other
// account of a transaction, so the parts on the views of the shards run at
// one time.
type ShardView struct {
	Txn     Txn
	Account *account.Transaction
}

// ShardedTxn is a Txn that reads the Data Shards of a CROSS TENANT query.
type ShardedTxn interface {
	// ShardViews returns the view of each Data Shard that the query reads,
	// in an order that does not change during the query, or nil when the
	// query reads one Data Shard or none, or is not CROSS TENANT. The views
	// of the shards together read the rows that the Txn reads, and two
	// views read no row twice.
	ShardViews() []ShardView
}

// shardViews returns the views of the shards on which the Group n runs
// apart, or nil when it runs on r.tx. It runs apart when r.tx is a
// ShardedTxn of several shards, its input is a Filter or a Scan of one
// table with a tenant column, and the run of its input, its keys, and its
// aggregates is the same on any part of its rows: n is not in a subquery
// and reads no row of an item before it, the statement has no subquery,
// no expression follows a path or is Volatile, each aggregate is
// Mergeable, and each key is of a type of account.EqualSize. The groups of
// a part then hold no more working memory than the groups of all the rows:
// a group keeps the keys of its first row, and the first row of a part can
// have a longer text of an equal JSON document.
func (r *run) shardViews(n *plan.Group, left []types.Value) []ShardView {
	st, ok := r.tx.(ShardedTxn)
	if !ok || len(left) > 0 || len(r.subqueries) > 0 || !shardLocal(n.Input) {
		return nil
	}
	for _, k := range n.Keys {
		if !plain(k) || !account.EqualSize(k.Type()) {
			return nil
		}
	}
	for _, a := range n.Aggregates {
		if !a.Mergeable() || !plain(a.Arg) || !plain(a.Filter) {
			return nil
		}
	}
	views := st.ShardViews()
	if len(views) < 2 {
		return nil
	}
	return views
}

// shardLocal reports whether the node n reads one table with a tenant
// column, through Filters whose conditions are plain.
func shardLocal(n plan.Node) bool {
	switch n := n.(type) {
	case *plan.Scan:
		return n.Table.Def.TenantTypeID() != 0
	case *plan.Filter:
		return plain(n.Cond) && shardLocal(n.Input)
	}
	return false
}

// plain reports whether x is nil, or reads the row alone: it runs no
// subquery, follows no path, and is not Volatile.
func plain(x *bind.Expr) bool { return x == nil || !x.Queries && !x.Volatile }

// groupShards runs the Group n on each view of views at one time, each with
// its own groups and its own account of the statement, as feed does. Then
// it merges the groups of the shards into all, in the order of views, and
// the groups of each shard in the order of their first rows: all then holds
// the states that feed gives on all the rows. The working memory of the
// statement counts what all holds, as it counts the groups of feed: the
// groups after the merge, and the values that their states keep. So the
// statement reaches its limit as it does on one shard. The part on a shard
// holds part of the groups, and part of the values of each, so it reaches
// the limit of its own account only when all does too.
//
// groupShards returns the error of the first view in the order of views
// whose part fails.
func (r *run) groupShards(n *plan.Group, env *bind.Env, views []ShardView, all *groups) error {
	parts := make([]groups, len(views))
	errs := make([]error, len(views))
	background.ForkJoin(len(views), func(i int) {
		acct := views[i].Account.Statement()
		sr := &run{statement: newStatement(views[i].Txn, r.lead, nil), acct: acct}
		sr.fences.excluding, sr.fences.acct = r.fences.excluding, acct
		senv := &bind.Env{Params: env.Params, Omitted: env.Omitted, Now: env.Now, IDs: env.IDs, Work: acct, Queries: sr, Inserts: views[i].Txn}
		parts[i] = newGroups(acct)
		errs[i] = errors.Join(sr.feed(n, senv, nil, &parts[i]), sr.closeCursors())
	})
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	for i := range parts {
		for _, pg := range parts[i].list {
			g, err := all.find(r, pg.keys, n.Aggregates)
			if err != nil {
				return err
			}
			for j, a := range n.Aggregates {
				if err := g.states[j].Merge(&pg.states[j]); err != nil {
					return err
				}
				if a.Keeps() {
					if err := g.keep(all.acct, j); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}
