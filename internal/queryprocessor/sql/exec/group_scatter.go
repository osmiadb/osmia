package exec

import (
	"bytes"
	"cmp"
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// ShardView is the read of one Data Shard of a CROSS TENANT query: a
// pure SnapshotContext that reads the rows of the tenants of the shard alone,
// and the rows of the tables without a tenant column, and the account of its
// reads. A part of a statement that runs on the view uses no other
// SnapshotContext and no other account of a transaction, so the parts on the
// views of the shards run at one time.
type ShardView struct {
	Txn     SnapshotContext
	Account *account.Transaction
}

// shardViews returns the views of the shards on which the Group n runs
// apart, or nil when it runs on r.tx. It runs apart when r.tx carries
// ShardViews of several shards, its input is a Filter or a Scan of one
// table with a tenant column, and the run of its input, its keys, and its
// aggregates is the same on any part of its rows: n is not in a subquery
// and reads no row of an item before it, the statement has no subquery,
// no expression follows a path or is Volatile, each aggregate is
// Mergeable, and each key is of a type of account.EqualSize. The groups of
// a part then hold no more working memory than the groups of all the rows:
// a group keeps the keys of its first row, and the first row of a part can
// have a longer text of an equal JSON document.
func (ge *groupExecutor) shardViews(n *plan.Group, left []types.Value) ([]ShardView, []bind.Merger) {
	if len(left) > 0 || ge.hasSubqueries || !shardLocal(n.Input) {
		return nil, nil
	}
	for _, k := range n.Keys {
		if !plain(k) || !account.EqualSize(k.Type()) {
			return nil, nil
		}
	}
	mergers := make([]bind.Merger, len(n.Aggregates))
	for j, a := range n.Aggregates {
		m, ok := a.Merger()
		if !ok || !plainOpt(a.Arg) || !plainOpt(a.Filter) {
			return nil, nil
		}
		mergers[j] = m
	}
	views := ge.tx.ShardViews()
	if len(views) < 2 {
		return nil, nil
	}
	return views, mergers
}

// shardLocal reports whether the node n reads one table with a tenant
// column, through Filters whose conditions are plain.
func shardLocal(n plan.Node) bool {
	switch n := n.(type) {
	case *plan.Scan:
		return n.Table.Def.TenantTypeID() != 0
	case *plan.Filter:
		return plainOpt(n.Cond) && shardLocal(n.Input)
	}
	return false
}

// onShard returns an isolated run of a part of the statement on the view v,
// with its own account of the statement, its own tableCache, and its
// environment from env.
func onShard(v ShardView, lead Leader, excludingFenced bool, env *bind.Env) (*run, *bind.Env) {
	acct := v.Account.Statement()
	sr := newIsolatedRun(ReadOnly(v.Txn), acct, lead, nil, nil, newTableCache(v.Txn.Tenant()), excludingFenced)
	return sr, &bind.Env{Params: env.Params, Omitted: env.Omitted, Now: env.Now, IDs: env.IDs, Work: acct, Queries: sr.queryRunner()}
}

// plain reports whether x reads the row alone: it runs no subquery, follows no
// path, and is not Volatile.
func plain(x bind.EvalExpr) bool { return !x.Queries() && !x.Volatile() }

// plainOpt reports whether x is absent or plain.
func plainOpt(x opt.Val[bind.EvalExpr]) bool {
	e, ok := x.Get()
	return !ok || plain(e)
}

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
func (ge *groupExecutor) groupShards(n *plan.Group, env *bind.Env, views []ShardView, mergers []bind.Merger, all *groups) error {
	ge.acct.Transaction().Yield()
	for i := range views {
		views[i].Account.InheritTurn(ge.acct.Transaction())
	}
	parts := make([]groups, len(views))
	accts := make([]*account.Statement, len(views))
	errs := make([]error, len(views))
	background.ForkJoin(len(views), func(i int) {
		defer views[i].Account.FinishStatement()
		sr, senv := onShard(views[i], ge.lead, ge.excludingFenced, env)
		accts[i] = sr.acct
		parts[i] = newGroups(sr.acct)
		errs[i] = errors.Join(sr.groups.feed(n, senv, nil, &parts[i]), sr.cursors.close())
	})
	for _, acct := range accts {
		ge.acct.MergeShard(acct)
	}
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	for i := range parts {
		for _, pg := range parts[i].list {
			if err := ge.acct.Pass(account.ValuesMemorySize(pg.keys)); err != nil {
				return err
			}
			g, err := all.find(ge.acct, pg.keys, n.Aggregates)
			if err != nil {
				return err
			}
			for j, a := range n.Aggregates {
				if a.Keeps() {
					if err := ge.acct.Pass(pg.states[j].KeptBytes()); err != nil {
						return err
					}
				}
				if err := mergers[j].Merge(&g.states[j], &pg.states[j]); err != nil {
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

// topShardViews returns the views of the shards on which the Sort n under a
// LIMIT runs apart, as topShards does, or nil when it runs on r.tx. It runs
// apart when r.tx carries ShardViews of several shards, its input is a Filter
// or a Scan of one table with a tenant column, as for shardViews, the
// statement has no subquery, no key follows a path or is Volatile, the
// keys hold each column of the primary key of the table, and the rows hold
// the tenant column: two rows of one tenant then never have equal keys, and
// two rows of two tenants with equal keys come in the order of the keys of
// their tenants.
func (se *sortExecutor) topShardViews(n *plan.Sort, env *bind.Env, left []types.Value) []ShardView {
	if len(left) > 0 || se.hasSubqueries || !shardLocal(n.Input) {
		return nil
	}
	s := scanOf(n.Input)
	def := s.Table.Def
	if pos, _ := def.ColumnIndex(def.TenantColumn); s.Columns != nil && !slices.Contains(s.ColumnsIn(env), int(pos)) {
		return nil
	}
	for _, k := range n.Keys {
		if !plain(k.Expr) {
			return nil
		}
	}
	for _, id := range def.PrimaryKey.Columns {
		pos, _ := def.ColumnIndex(id)
		if !slices.ContainsFunc(n.Keys, func(k plan.OrderKey) bool {
			slot, ok := k.DirectSlot.Get()
			return ok && slot == int(pos)
		}) {
			return nil
		}
	}
	views := se.tx.ShardViews()
	if len(views) < 2 {
		return nil
	}
	return views
}

// scanOf returns the Scan under the Filters of n, a node that shardLocal
// accepts.
func scanOf(n plan.Node) *plan.Scan {
	for {
		switch in := n.(type) {
		case *plan.Scan:
			return in
		case *plan.Filter:
			n = in.Input
		default:
			return nil
		}
	}
}

// topShards runs the Sort n under a LIMIT of k rows on each view of views
// at one time, each with its own account of the statement, as topRows does,
// and returns the first k rows of the order of the sort of all the rows of
// the parts: the rows that topRows gives on all the rows. Rows with equal
// keys are of two tenants, as topShardViews says, and come in the order of
// the keys of their tenants, as a scan of every tenant reads them. scope
// counts the k largest rows of all the parts, as topRows counts them on all
// the rows: the part on a shard counts part of them in its own account, so
// it reaches the limit of its account only when scope does too.
//
// topShards returns the error of the first view in the order of views
// whose part fails.
func (se *sortExecutor) topShards(n *plan.Sort, k int64, env *bind.Env, views []ShardView, scope *account.Statement) ([]held, error) {
	se.acct.Transaction().Yield()
	for i := range views {
		views[i].Account.InheritTurn(se.acct.Transaction())
	}
	parts := make([][]held, len(views))
	sizes := make([][]int, len(views))
	accts := make([]*account.Statement, len(views))
	errs := make([]error, len(views))
	background.ForkJoin(len(views), func(i int) {
		defer views[i].Account.FinishStatement()
		sr, senv := onShard(views[i], se.lead, se.excludingFenced, env)
		accts[i] = sr.acct
		var err error
		parts[i], sizes[i], err = sr.sorts.topRows(n, k, senv, nil, sr.acct.Scope())
		errs[i] = errors.Join(err, sr.cursors.close())
	})
	for _, acct := range accts {
		se.acct.MergeShard(acct)
	}
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	if err := se.acct.PassRows(0, 0); err != nil {
		return nil, err
	}
	all := slices.Concat(sizes...)
	var allFailed error
	slices.SortFunc(all, func(a, b int) int {
		if allFailed == nil {
			allFailed = se.acct.Pass(0)
		}
		return cmp.Compare(b, a)
	})
	if allFailed != nil {
		return nil, allFailed
	}
	for i, size := range all {
		if int64(i) == k {
			break
		}
		if err := se.acct.Pass(0); err != nil {
			return nil, err
		}
		if err := scope.Hold(size); err != nil {
			return nil, err
		}
	}
	type part struct {
		held
		tenant []byte
	}
	def := scanOf(n.Input).Table.Def
	pos, _ := def.ColumnIndex(def.TenantColumn)
	var rows []part
	for _, p := range parts {
		for _, h := range p {
			kt, err := tenant.Of(def.TenantTypeID(), h.row[pos], "the tenant column")
			if err != nil {
				return nil, err
			}
			id, _ := kt.Get()
			prefix, err := tablekey.TableRowPrefix(def.ID, keyspace.ForTenant(def.TenantTypeID(), id))
			if err != nil {
				return nil, err
			}
			if err := se.acct.Pass(len(prefix)); err != nil {
				return nil, err
			}
			rows = append(rows, part{held: h, tenant: prefix})
		}
	}
	var failed error
	slices.SortStableFunc(rows, func(a, b part) int {
		if failed == nil {
			failed = se.acct.Pass(0)
		}
		for i, key := range n.Keys {
			if c := compareSorted(a.keys[i], b.keys[i], key.Desc, key.NullsFirst); c != 0 {
				return c
			}
		}
		return bytes.Compare(a.tenant, b.tenant)
	})
	if failed != nil {
		return nil, failed
	}
	out := make([]held, min(int64(len(rows)), k))
	for i := range out {
		out[i] = rows[i].held
	}
	return out, nil
}
