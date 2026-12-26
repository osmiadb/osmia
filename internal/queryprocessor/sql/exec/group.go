package exec

import (
	"hash/maphash"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// group is a group of the rows of a Group: the values of its keys, the
// state of each aggregate over its rows, and the set of the values that
// each aggregate with DISTINCT took.
type group struct {
	keys   []types.Value
	states []bind.State
	seen   []rowSet
	// keptSize holds, for each aggregate that Keeps a value, the bytes
	// currently counted in the scope of the Group.
	keptSize []int
	// filled is true when the group passed as the group of a bucket of
	// FILL.
	filled bool
}

// groups holds the groups of a Group, in the order of their first rows,
// and finds the group of the values of the keys of a row by their hash.
type groups struct {
	acct  *account.Statement
	seed  maphash.Seed
	index map[uint64][]*group
	list  []*group
}

// groupExecutor runs Group plan nodes, including columnar batch feeding,
// FILL bucket accounting, and cross-shard scatter-merge aggregation.
//
// # Invariants
//
//   - bucketsMade points to the statement-wide counter enforcing MaxFillBuckets
//     across all Groups and subquery runs in the statement.
//   - groupExecutor holds only ReadContext and never writes.
//
//exhaustruct:enforce
type groupExecutor struct {
	tx              ReadContext
	acct            *account.Statement
	lead            Leader
	scanner         *tableScanner
	hasSubqueries   bool
	excludingFenced bool
	bucketsMade     *int
	runRows         func(n plan.Node, env *bind.Env, left []types.Value, out emit) error
}

// group runs the Group n. It reads every row of its input, and evaluates
// the keys and the argument of each aggregate for each row, before it
// passes a row: of each aggregate but those of the OPTIONAL items that the
// run omits, and those whose FILTER is not TRUE for the row. It evaluates
// FILTER before the argument, so the argument of a row that FILTER drops
// does not fail. The working memory of the statement counts what the groups
// hold: each group's fixed overhead, keys, aggregate states, each value that
// an aggregate with DISTINCT takes, and the values that an aggregate such as
// max or percentile keeps until the Group ends. Then it passes the row of
// each group, in the order of the first rows of the groups. A Group with
// Fill counts its buckets before it reads a row, and passes the rows as
// passFilled does. A Group of a CROSS TENANT query whose input reads each
// Data Shard apart runs on the shards at one time, as groupShards does.
func (ge *groupExecutor) group(n *plan.Group, env *bind.Env, left []types.Value, out emit) error {
	var bs *buckets
	if fill, ok := n.Fill.Get(); ok {
		var err error
		if bs, err = ge.fillBuckets(&fill, env, left); err != nil {
			return err
		}
	}
	scope := ge.acct.Scope()
	defer scope.Release()
	all := newGroups(scope)
	var err error
	if views, mergers := ge.shardViews(n, left); views != nil {
		err = ge.groupShards(n, env, views, mergers, &all)
	} else {
		err = ge.feed(n, env, left, &all)
	}
	if err != nil {
		return err
	}
	if bs != nil {
		return ge.passFilled(n.Aggregates, bs, &all, env, out)
	}
	return ge.passGroups(n, &all, env, out)
}

// newGroups returns the groups of a Group with no row, which count what
// they hold in acct.
func newGroups(acct *account.Statement) groups {
	return groups{acct: acct, seed: maphash.MakeSeed(), index: map[uint64][]*group{}}
}

// feed reads every row of the input of the Group n, and adds it to its
// group of all, as group says.
func (ge *groupExecutor) feed(n *plan.Group, env *bind.Env, left []types.Value, all *groups) error {
	if done, err := ge.colFeed(n, env, left, all); done {
		return err
	}
	return ge.runRows(n.Input, env, left, func(row []types.Value, _ int) (bool, error) {
		return true, ge.feedRow(n, env, all, row)
	})
}

// feedRow adds the row row of the input of the Group n to its group of
// all, as group says.
func (ge *groupExecutor) feedRow(n *plan.Group, env *bind.Env, all *groups, row []types.Value) error {
	keys := make([]types.Value, len(n.Keys))
	for i, k := range n.Keys {
		v, err := k.Eval(row, env)
		if err != nil {
			return err
		}
		keys[i] = v
	}
	g, err := all.find(ge.acct, keys, n.Aggregates)
	if err != nil {
		return err
	}
	for i, a := range n.Aggregates {
		if id, ok := a.Optional.Get(); ok && env.Omitted.Omitted(id) {
			continue
		}
		if filter, ok := a.Filter.Get(); ok {
			keep, err := filter.Eval(row, env)
			if err != nil {
				return err
			}
			if keep.IsNull() || !keep.AsBool() {
				continue
			}
		}
		// count(*) takes NULL for each row.
		var v types.Value
		if arg, ok := a.Arg.Get(); ok {
			if v, err = arg.Eval(row, env); err != nil {
				return err
			}
			if v.IsNull() {
				continue
			}
		}
		if err := g.take(ge.acct, all.acct, i, a, v, env); err != nil {
			return err
		}
	}
	return nil
}

// take adds the value v, which is not NULL unless a is count(*), to the
// state of the aggregate a at i of g: once for each value with DISTINCT.
func (g *group) take(passAcct, acct *account.Statement, i int, a *plan.Aggregate, v types.Value, env *bind.Env) error {
	if a.Distinct {
		added, err := g.seen[i].add(passAcct, acct, []types.Value{v})
		if err != nil || !added {
			return err
		}
	}
	if err := g.states[i].Add(v, env); err != nil {
		return err
	}
	if a.Keeps() {
		return g.keep(acct, i)
	}
	return nil
}

// passGroups passes the row of each group of all to out, in the order of
// the first rows of the groups: the one group of a Group with no keys when
// no row came.
func (ge *groupExecutor) passGroups(n *plan.Group, all *groups, env *bind.Env, out emit) error {
	if len(n.Keys) == 0 && len(all.list) == 0 {
		all.list = append(all.list, newGroup(nil, n.Aggregates))
	}
	for _, g := range all.list {
		row, err := g.row(env)
		if err != nil {
			return err
		}
		if more, err := ge.pass(row, out); err != nil || !more {
			return err
		}
	}
	return nil
}

// row returns the row of g: the values of its keys, and then the value of
// each aggregate over its rows, counting work in env.
func (g *group) row(env *bind.Env) ([]types.Value, error) {
	row := make([]types.Value, len(g.keys), len(g.keys)+len(g.states))
	copy(row, g.keys)
	for i := range g.states {
		v, err := g.states[i].Result(env)
		if err != nil {
			return nil, err
		}
		row = append(row, v)
	}
	return row, nil
}

// newGroup returns the group of the keys keys, with the state of each
// aggregate of aggs over no row.
func newGroup(keys []types.Value, aggs []*plan.Aggregate) *group {
	g := &group{keys: keys, states: make([]bind.State, len(aggs)), seen: make([]rowSet, len(aggs)), keptSize: make([]int, len(aggs))}
	for i, a := range aggs {
		g.states[i] = a.Start()
		if a.Distinct {
			g.seen[i] = rowSet{seed: maphash.MakeSeed(), rows: map[uint64][][]types.Value{}}
		}
	}
	return g
}

// keep counts the values that the state of the aggregate i of g keeps, in
// place of the values that it kept before: it holds or releases the
// difference of their sizes only.
func (g *group) keep(acct *account.Statement, i int) error {
	size := g.states[i].KeptBytes()
	switch d := size - g.keptSize[i]; {
	case d > 0:
		if err := acct.Hold(d); err != nil {
			return err
		}
	case d < 0:
		acct.ReleaseBytes(-d)
	}
	g.keptSize[i] = size
	return nil
}

// find returns the group of the values keys of a row, as lookup does. It
// begins the group when s has none, and holds its keys in the working
// memory of the statement.
func (s *groups) find(passAcct *account.Statement, keys []types.Value, aggs []*plan.Aggregate) (*group, error) {
	hash := s.hash(keys)
	if g, err := s.at(passAcct, hash, keys); g != nil || err != nil {
		return g, err
	}
	distinctAggs := 0
	for _, a := range aggs {
		if a.Distinct {
			distinctAggs++
		}
	}
	if err := s.acct.Hold(account.GroupMemorySize(keys, len(aggs), distinctAggs)); err != nil {
		return nil, err
	}
	g := newGroup(keys, aggs)
	s.index[hash] = append(s.index[hash], g)
	s.list = append(s.list, g)
	return g, nil
}

// lookup returns the group of the values keys, or nil when s has none.
func (s *groups) lookup(passAcct *account.Statement, keys []types.Value) (*group, error) {
	return s.at(passAcct, s.hash(keys), keys)
}

// hash returns the hash of the values keys in s.
func (s *groups) hash(keys []types.Value) uint64 {
	var h maphash.Hash
	h.SetSeed(s.seed)
	for _, v := range keys {
		types.WriteHash(&h, v)
	}
	return h.Sum64()
}

// at returns the group of the values keys, whose hash is hash, or nil when
// s has none. Each comparison with the keys of a group of the same hash
// passes its turn through passAcct.
func (s *groups) at(passAcct *account.Statement, hash uint64, keys []types.Value) (*group, error) {
	for _, g := range s.index[hash] {
		if err := passAcct.Pass(0); err != nil {
			return nil, err
		}
		if equalRows(g.keys, keys) {
			return g, nil
		}
	}
	return nil, nil
}
