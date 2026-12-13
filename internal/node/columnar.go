package node

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// The node runs the Columnar Stores of its shards as below.
//
// One task of the executor of the node runs the background steps of the
// Columnar Stores of all the shards, one step of one shard at a time: it
// plans a step under the lock of the shard, runs it with no lock held, at
// the pace of background_speed of the KV Pool unless it is urgent, and
// commits it under the lock of the shard. A change of the parts of a shard
// wakes the task. Each step of the task runs the first urgent step of the
// shards, when one has one, and otherwise the step of the next shard in
// turn. A step that is not urgent claims the turn of the task in the queue
// of the Pool first. When the turn is not free, the task waits for it: for
// the rest of the pace, as a duration that the executor measures on its
// Elapsed, so a clock that goes back or stops neither lengthens it nor
// holds it, or for the wake of the Pool. A change of the parts while the
// task waits plans the steps of all the shards again: an urgent step, such
// as the merge of a day at the stall, runs at once, and leaves the place of
// the task in the queue, so that it never waits behind the pace of a step
// that is not urgent. Otherwise the task keeps its place.

// signal puts a value in c, unless it holds one. It does not wait.
func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// columnarSteps is the task of the background steps of the Columnar Stores
// of the shards, as the doc of this file says. turn is its place in the
// queue of the turns of the KV Pool, and next the index of the shard whose
// step that is not urgent runs next. Only the steps use next.
type columnarSteps struct {
	task *background.Task
	turn *kv.Turn
	next int
}

// startColumnarSteps registers the task of the steps of the Columnar Stores,
// stores it in colTask for the wakes of the stores, and wakes it when a
// shard has a step, as after a start on parts that wait for a merge.
func (n *Node) startColumnarSteps(colTask *atomic.Pointer[background.Task]) {
	c := &n.columnar
	c.task = n.o.Executor.Register("columnar steps", background.Maintenance, n.columnarStep, n.stopOnFailure)
	c.turn = n.pool.Turn(c.task.Wake)
	colTask.Store(c.task)
	for _, sh := range n.shards {
		st, err := planColumnarStep(sh)
		if err != nil || st != nil {
			if st != nil {
				st.Release()
			}
			c.task.Wake()
			return
		}
	}
}

// close closes the task, and leaves the queue of the Pool.
func (c *columnarSteps) close() error {
	err := closeTask("columnar steps", c.task)
	c.turn.Leave()
	return err
}

// columnarStep is the step of the task of the steps of the Columnar Stores,
// as the doc of this file says. It plans the step of each shard, and runs
// the first urgent one, or else the one of the next shard in turn.
func (n *Node) columnarStep(context.Context) (background.Next, error) {
	c := &n.columnar
	plans := make([]*columnar.Step, len(n.shards))
	defer func() {
		for _, st := range plans {
			if st != nil {
				st.Release()
			}
		}
	}()
	for i, sh := range n.shards {
		st, err := planColumnarStep(sh)
		if err != nil {
			c.turn.Leave()
			return background.Next{}, err
		}
		plans[i] = st
	}
	pick := slices.IndexFunc(plans, func(st *columnar.Step) bool { return st != nil && st.Urgent })
	urgent := pick >= 0
	for i := 0; pick < 0 && i < len(plans); i++ {
		if k := (c.next + i) % len(plans); plans[k] != nil {
			pick = k
		}
	}
	if pick < 0 {
		c.turn.Leave()
		return background.Next{}, nil
	}
	if urgent {
		c.turn.Leave()
	} else {
		ok, rest := c.turn.Claim(n.o.Executor.Elapsed())
		if !ok {
			return background.Next{After: rest}, nil
		}
		c.next = (pick + 1) % len(plans)
	}
	st := plans[pick]
	plans[pick] = nil
	for i, other := range plans {
		if other != nil {
			other.Release()
			plans[i] = nil
		}
	}
	return background.Next{More: true}, n.runColumnarStep(n.shards[pick], st, !urgent)
}

// planColumnarStep plans the next step of the Columnar Store of sh under
// the lock of the shard. It returns nil when there is none.
func planColumnarStep(sh *shardUnit) (*columnar.Step, error) {
	sh.applyMu.Lock()
	st, err := sh.machine.PlanColumnarStep()
	sh.applyMu.Unlock()
	if err != nil {
		return nil, fmt.Errorf("plan a step of the columnar store of shard %q: %w", sh.id, err)
	}
	return st, nil
}

// runColumnarStep runs the step st of sh, ends the turn of the Pool that it
// holds with its bytes, as held says, and commits it. It releases st.
func (n *Node) runColumnarStep(sh *shardUnit, st *columnar.Step, held bool) error {
	defer st.Release()
	err := st.Run()
	if held {
		n.columnar.turn.Done(n.o.Executor.Elapsed(), st.Bytes())
	}
	if err != nil {
		return fmt.Errorf("run a step of the columnar store of shard %q: %w", sh.id, err)
	}
	sh.applyMu.Lock()
	err = sh.machine.CommitColumnarStep(st)
	sh.applyMu.Unlock()
	if err != nil {
		return fmt.Errorf("commit a step of the columnar store of shard %q: %w", sh.id, err)
	}
	return nil
}

// columnarMetrics returns the numbers of the metrics of the Columnar Stores
// of the shards, with the names of the Append-Only tables from the catalog
// of the leader.
func (n *Node) columnarMetrics() (metrics.Columnar, error) {
	pool := n.colPool.Stats()
	c := metrics.Columnar{WriteBufferBytes: pool.MemoryBytes, WriteStall: pool.WriteStall}
	steps := make([]uint64, len(columnar.StepKindNames))
	tables := map[uint64]columnar.TableStats{}
	var oldest time.Time
	for _, sh := range n.shards {
		st := sh.machine.Columnar().Stats()
		c.Parts += st.Parts
		c.MaxPartsPerPartition = max(c.MaxPartsPerPartition, st.MaxUnmerged)
		c.DeletedDataParts += st.DeletedDataParts
		c.ExpiredParts += st.ExpiredParts
		if !st.DeletedDataOldest.IsZero() && (oldest.IsZero() || st.DeletedDataOldest.Before(oldest)) {
			oldest = st.DeletedDataOldest
		}
		for i, b := range st.StepBytes {
			steps[i] += b
		}
		for id, t := range st.Tables {
			sum := tables[id]
			sum.Rows += t.Rows
			sum.Bytes += t.Bytes
			tables[id] = sum
		}
	}
	if !oldest.IsZero() {
		c.DeletedDataOldestAge = max(n.o.Clock.Now().Sub(oldest), 0)
	}
	for i, name := range columnar.StepKindNames {
		c.StepBytes = append(c.StepBytes, metrics.StepBytes{Kind: name, Bytes: steps[i]})
	}
	if len(tables) == 0 {
		return c, nil
	}
	names, err := tableNames(n.meta.machine.Views())
	if err != nil {
		return metrics.Columnar{}, err
	}
	for id, t := range tables {
		name, ok := names[catalog.ObjectID(id)]
		if !ok {
			continue
		}
		c.Tables = append(c.Tables, metrics.TableSize{Schema: name[0], Table: name[1], Rows: t.Rows, PartBytes: t.Bytes})
	}
	return c, nil
}

// tableNames returns the schema name and the table name of each table of
// the catalog of views.
func tableNames(views *statemachine.Views) (map[catalog.ObjectID][2]string, error) {
	v, err := views.View()
	if err != nil {
		return nil, err
	}
	defer func() { _ = v.Close() }()
	schemas := map[catalog.ObjectID]string{}
	type tableName struct {
		ns   catalog.ObjectID
		name string
	}
	tables := map[catalog.ObjectID]tableName{}
	err = v.Scan(keys.Name.Tag(), keys.Name.End(), func(key, value []byte) error {
		ns, name, err := catalog.DecodeNameKey(key)
		if err != nil {
			return err
		}
		t, err := catalog.DecodeNameTarget(value)
		if err != nil {
			return err
		}
		switch {
		case t.Kind == catalog.KindNamespace && ns == catalog.NoNamespace:
			schemas[t.ID] = name
		case t.Kind == catalog.KindTable:
			tables[t.ID] = tableName{ns: ns, name: name}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make(map[catalog.ObjectID][2]string, len(tables))
	for id, t := range tables {
		out[id] = [2]string{schemas[t.ns], t.name}
	}
	return out, nil
}
