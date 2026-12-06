package exec

import (
	"hash/maphash"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func init() { register((*run).group) }

// group is a group of the rows of a Group: the values of its keys, the
// state of each aggregate over its rows, and the set of the values that
// each aggregate with DISTINCT took.
type group struct {
	keys   []types.Value
	states []bind.State
	seen   []rowSet
	// kept holds, for each aggregate that Keeps a value, the part of the
	// working memory of the statement that counts the value, and keptSize
	// its size.
	kept     []*account.Statement
	keptSize []int
}

// groups holds the groups of a Group, in the order of their first rows,
// and finds the group of the values of the keys of a row by their hash.
type groups struct {
	seed  maphash.Seed
	index map[uint64][]*group
	list  []*group
}

// group runs the Group n. It reads every row of its input, and evaluates
// the keys and the argument of each aggregate for each row, before it
// passes a row. The working memory of the statement counts what the groups
// hold, which are values that the Group computes and no rows of tables:
// the values of the keys of each group, each value that an aggregate with
// DISTINCT takes, and the values that an aggregate such as max or
// percentile keeps, until it keeps others, or the Group ends. It counts the
// keys and the values of DISTINCT with the size of a row of a result,
// access.ValuesSize, and the kept values with State.KeptBytes. Then it passes the row of each
// group, in the order of the first rows of the groups, with the size of a
// row of a result.
func (r *run) group(n *plan.Group, env *bind.Env, left []types.Value, out emit) error {
	all := groups{seed: maphash.MakeSeed(), index: map[uint64][]*group{}}
	defer all.release()
	err := r.rows(n.Input, env, left, func(row []types.Value, _ int) (bool, error) {
		keys := make([]types.Value, len(n.Keys))
		for i, k := range n.Keys {
			v, err := k.Eval(row, env)
			if err != nil {
				return false, err
			}
			keys[i] = v
		}
		g, err := all.find(r, keys, n.Aggregates)
		if err != nil {
			return false, err
		}
		for i, a := range n.Aggregates {
			// count(*) takes NULL for each row.
			var v types.Value
			if a.Arg != nil {
				if v, err = a.Arg.Eval(row, env); err != nil {
					return false, err
				}
				if v.IsNull() {
					continue
				}
			}
			if a.Distinct {
				added, err := g.seen[i].add(r, []types.Value{v})
				if err != nil {
					return false, err
				}
				if !added {
					continue
				}
			}
			if err := g.states[i].Add(v, env); err != nil {
				return false, err
			}
			if a.Keeps() {
				if err := g.keep(r, i); err != nil {
					return false, err
				}
			}
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	if len(n.Keys) == 0 && len(all.list) == 0 {
		all.list = append(all.list, newGroup(nil, n.Aggregates))
	}
	for _, g := range all.list {
		row := make([]types.Value, len(g.keys), len(g.keys)+len(g.states))
		copy(row, g.keys)
		for i := range g.states {
			v, err := g.states[i].Result()
			if err != nil {
				return err
			}
			row = append(row, v)
		}
		more, err := out(row, access.ValuesSize(row))
		if err != nil || !more {
			return err
		}
		if err := r.acct.Pass(0); err != nil {
			return err
		}
	}
	return nil
}

// newGroup returns the group of the keys keys, with the state of each
// aggregate of aggs over no row.
func newGroup(keys []types.Value, aggs []*bind.Aggregate) *group {
	g := &group{keys: keys, states: make([]bind.State, len(aggs)), seen: make([]rowSet, len(aggs)), kept: make([]*account.Statement, len(aggs)), keptSize: make([]int, len(aggs))}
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
func (g *group) keep(r *run, i int) error {
	size := g.states[i].KeptBytes()
	if g.kept[i] == nil {
		g.kept[i] = r.acct.Scope()
	}
	switch d := size - g.keptSize[i]; {
	case d > 0:
		if err := g.kept[i].Hold(d); err != nil {
			return err
		}
	case d < 0:
		g.kept[i].ReleaseBytes(-d)
	}
	g.keptSize[i] = size
	return nil
}

// release gives back the working memory that counts the values that the
// aggregates of the groups keep.
func (s *groups) release() {
	for _, g := range s.list {
		for _, k := range g.kept {
			if k != nil {
				k.Release()
			}
		}
	}
}

// find returns the group of the values keys of a row. It begins the group
// when s has none, and holds its keys in the working memory of the
// statement. Each comparison with the keys of a group of the same hash
// passes its turn through the account.
func (s *groups) find(r *run, keys []types.Value, aggs []*bind.Aggregate) (*group, error) {
	var h maphash.Hash
	h.SetSeed(s.seed)
	for _, v := range keys {
		types.WriteHash(&h, v)
	}
	hash := h.Sum64()
	for _, g := range s.index[hash] {
		if err := r.acct.Pass(0); err != nil {
			return nil, err
		}
		if equalRows(g.keys, keys) {
			return g, nil
		}
	}
	if err := r.acct.Hold(access.ValuesSize(keys)); err != nil {
		return nil, err
	}
	g := newGroup(keys, aggs)
	s.index[hash] = append(s.index[hash], g)
	s.list = append(s.list, g)
	return g, nil
}
