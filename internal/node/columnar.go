package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// The node runs the Columnar Stores of its shards as below.
//
// A commit of a Data Shard that appends rows waits before the Adjudicator
// decides it, with no lock of the shard held: while the MemParts of the node
// hold the memory limit of the columnar Pool, and while a day of the shard
// has the number of unmerged parts at which the appends stall, until a merge
// lowers it. Only new appends wait. The apply of a committed entry never
// waits, also in the replay of a start and in the apply at Close, so a start
// and a stop always end. The flushes of a shard come at points of its
// entries alone, so the waits change no part.
//
// One goroutine runs the background steps of the Columnar Stores of all the
// shards, one at a time: it plans a step under the lock of the shard, runs
// it with no lock held, at the pace of background_speed of the KV Pool
// unless it is urgent, and commits it under the lock of the shard. A change
// of the parts of a shard wakes it. In each round, it runs the urgent steps
// of all the shards first, and then one step of each shard. A change of the
// parts while a step waits for its pace plans the steps of all the shards
// again: when one is urgent, the step that waits leaves its place in the
// queue of the Pool, and the next round starts, so that an urgent step, such
// as the merge of a day at the stall, never waits behind the pace of a step
// that is not urgent. Otherwise the step keeps its place.
//
// The leader expires the days of the Append-Only tables with a TTL in
// rounds: for each Data Shard, a round reads the days of each such table,
// commits an ExpireColumnarParts for the days whose highest time index value
// plus the TTL is before the leader time, and waits until the shard applied
// it. A round runs each expiryInterval, and at once when AdvanceTransitions
// asks for it. expiryMu makes the rounds run one at a time, so a round reads
// the state after the entries of the round before it. A round that fails
// with an error of the DB, as when the Adjudicators stopped waiting while the
// server stops, leaves the days to the next round. Any other failure of a
// round stops the process.

// expiryInterval is the time between two rounds of the TTL expiry.
const expiryInterval = time.Minute

// signal puts a value in c, unless it holds one. It does not wait.
func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// admitAppends waits before a commit of sh that appends rows, as the doc
// of this file says. It returns the error of ctx when ctx ends first, and
// then the commit does not run.
func (n *Node) admitAppends(ctx context.Context, sh *shardUnit) error {
	if err := n.colPool.WaitRoom(ctx); err != nil {
		return err
	}
	cols := sh.machine.Columnar()
	var start time.Time
	defer func() {
		if !start.IsZero() {
			n.colPool.Stall(n.o.Clock.Now().Sub(start))
		}
	}()
	for {
		stalled, changed := cols.Stalled()
		if !stalled {
			return nil
		}
		if start.IsZero() {
			start = n.o.Clock.Now()
			signal(n.colWake)
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// shardAdjudicator is the Adjudicator of a Data Shard as its Query
// Processor uses it: a commit that appends rows waits in admitAppends
// first.
type shardAdjudicator struct {
	*adjudicator.Adjudicator
	n  *Node
	sh *shardUnit
}

func (a shardAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if len(req.ColumnarAppends) > 0 {
		if err := a.n.admitAppends(ctx, a.sh); err != nil {
			return commitrequest.Answer{}, err
		}
	}
	return a.Adjudicator.Commit(ctx, req)
}

func (a shardAdjudicator) Alone(ctx context.Context) (queryprocessor.Alone, error) {
	r, err := a.Adjudicator.Alone(ctx)
	if err != nil {
		return nil, err
	}
	return shardAlone{Alone: r, a: a}, nil
}

// shardAlone is a run alone of a Data Shard: its commit that appends rows
// waits in admitAppends first.
type shardAlone struct {
	*adjudicator.Alone
	a shardAdjudicator
}

func (r shardAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if len(req.ColumnarAppends) > 0 {
		if err := r.a.n.admitAppends(ctx, r.a.sh); err != nil {
			return commitrequest.Answer{}, err
		}
	}
	return r.Alone.Commit(ctx, req)
}

// runColumnarSteps runs the background steps of the Columnar Stores until
// ctx ends. A failure of a step stops the node.
func (n *Node) runColumnarSteps(ctx context.Context) {
	defer close(n.colDone)
	for {
		worked, err := n.columnarRound(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			_ = n.o.Stop(context.WithoutCancel(ctx), err)
			return
		}
		if worked {
			continue
		}
		select {
		case <-n.colWake:
		case <-ctx.Done():
			return
		}
	}
}

// columnarRound runs the urgent step of each shard that has one, and then
// one step of each shard that has one, and reports whether one ran. When a
// shard has an urgent step while a step waits for its pace, it ends the
// round with no more steps, and reports true, so that the next round runs
// the urgent step first.
func (n *Node) columnarRound(ctx context.Context) (bool, error) {
	worked := false
	for _, urgentOnly := range []bool{true, false} {
		for _, sh := range n.shards {
			st, err := planColumnarStep(sh)
			if err != nil {
				return worked, err
			}
			if st == nil {
				continue
			}
			if urgentOnly && !st.Urgent {
				st.Release()
				continue
			}
			ok, err := n.runStep(ctx, sh, st)
			st.Release()
			if errors.Is(err, kv.ErrWoken) {
				return true, nil
			}
			if err != nil {
				return worked, err
			}
			worked = worked || ok
		}
	}
	return worked, nil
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

// urgentColumnarStep reports whether a shard has an urgent step, or a plan
// that fails, which the next round reports.
func (n *Node) urgentColumnarStep() bool {
	for _, sh := range n.shards {
		st, err := planColumnarStep(sh)
		if err != nil {
			return true
		}
		if st == nil {
			continue
		}
		urgent := st.Urgent
		st.Release()
		if urgent {
			return true
		}
	}
	return false
}

// runStep runs the step st of sh at the pace of the KV Pool, and commits
// it. It reports false when ctx ended first. When a shard has an urgent step
// after a change of the parts while st waits for its pace, it runs nothing,
// and returns kv.ErrWoken.
func (n *Node) runStep(ctx context.Context, sh *shardUnit, st *columnar.Step) (bool, error) {
	done, err := n.pool.Background(ctx, n.o.Clock, st.Urgent, n.colWake, n.urgentColumnarStep)
	if errors.Is(err, kv.ErrWoken) {
		return false, err
	}
	if err != nil {
		return false, nil
	}
	err = st.Run()
	done(st.Bytes())
	if err != nil {
		return false, fmt.Errorf("run a step of the columnar store of shard %q: %w", sh.id, err)
	}
	sh.applyMu.Lock()
	err = sh.machine.CommitColumnarStep(st)
	sh.applyMu.Unlock()
	if err != nil {
		return false, fmt.Errorf("commit a step of the columnar store of shard %q: %w", sh.id, err)
	}
	return true, nil
}

// expireColumnarParts starts the loop of the TTL expiry of the leader.
func (n *Node) expireColumnarParts() {
	ctx, stop := context.WithCancel(context.Background())
	n.stopExpiry, n.expiryDone = stop, make(chan struct{})
	go func() {
		defer close(n.expiryDone)
		for {
			err := n.expireRound(ctx)
			if ctx.Err() != nil {
				return
			}
			if _, ok := errors.AsType[*dberr.Error](err); err != nil && !ok {
				_ = n.o.Stop(context.WithoutCancel(ctx), err)
				return
			}
			if !n.waitExpiry(ctx) {
				return
			}
		}
	}()
}

// expireRound runs one round of the TTL expiry over the Data Shards, as the
// doc of this file says.
func (n *Node) expireRound(ctx context.Context) error {
	n.expiryMu.Lock()
	defer n.expiryMu.Unlock()
	for _, sh := range n.dataShards {
		if err := n.expireShard(ctx, sh); err != nil {
			return fmt.Errorf("expire the days past their TTL on shard %q: %w", sh.id, err)
		}
		if err := waitShardApplied(ctx, sh); err != nil {
			return err
		}
	}
	return nil
}

// waitExpiry waits expiryInterval of the clock of the node. It reports false
// when ctx ended.
func (n *Node) waitExpiry(ctx context.Context) bool {
	t := clock.NewTimer(n.o.Clock, expiryInterval)
	defer t.Stop()
	select {
	case <-t.C():
		return true
	case <-ctx.Done():
		return false
	}
}

// expireShard commits one ExpireColumnarParts for each Append-Only table of
// sh with a TTL that has days to expire at the leader time. An entry that
// the Adjudicator does not commit waits for the next round.
func (n *Node) expireShard(ctx context.Context, sh *shardUnit) error {
	if sh.adj == nil {
		return nil
	}
	now := sh.adj.LeaderTime().UnixMicro()
	v, err := sh.machine.Views().View()
	if err != nil {
		return err
	}
	defer func() { _ = v.Close() }()
	var expires []logentry.ExpireColumnarParts
	err = v.Scan(keys.Descriptor.Tag(), keys.Descriptor.End(), func(key, value []byte) error {
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		d, err := catalog.DecodeDescriptor(id, value)
		if err != nil {
			return err
		}
		t, ok := d.(*catalog.Table)
		if !ok || !t.AppendOnly || t.TTLInterval.Micros() == 0 {
			return nil
		}
		days, err := v.Columnar().Partitions(uint64(t.ID))
		if err != nil {
			return err
		}
		x := logentry.ExpireColumnarParts{TableID: uint64(t.ID)}
		for _, p := range days {
			if p.MaxTime < now-t.TTLInterval.Micros() {
				x.Partitions = append(x.Partitions, logentry.ExpiredPartition{PartitionDay: p.Day, MaxTimestamp: p.MaxTime})
			}
		}
		if len(x.Partitions) > 0 {
			expires = append(expires, x)
		}
		return nil
	})
	if err != nil || len(expires) == 0 {
		return err
	}
	ans, err := sh.adj.Commit(ctx, commitrequest.Request{
		Snapshot:            v.LSN(),
		ExpireColumnarParts: expires,
		Catalog:             v.CatalogVersion(),
	})
	if err != nil {
		return err
	}
	if ans.Kind == commitrequest.Committed {
		sh.adj.Release(ans.LSN)
	}
	return nil
}

// columnarDrops returns the Columnar deletions of the Append-Only tables
// whose descriptor mutations delete on sh, and the deletions of their
// counters of the sequence numbers: the parts, the tombstones, and the
// counters of a dropped Append-Only table leave its Data Shards with the
// entry that removes its descriptor.
func columnarDrops(sh *shardUnit, mutations []logentry.Mutation) ([]logentry.ColumnarDelete, []logentry.Mutation, error) {
	var dropped []catalog.ObjectID
	for _, m := range mutations {
		if d, ok := m.(logentry.TableDelete); ok && bytes.HasPrefix(d.Key, keys.Descriptor.Tag()) {
			id, err := catalog.DecodeDescriptorKey(d.Key)
			if err != nil {
				return nil, nil, err
			}
			dropped = append(dropped, id)
		}
	}
	if len(dropped) == 0 {
		return nil, nil, nil
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = v.Close() }()
	var dels []logentry.ColumnarDelete
	var more []logentry.Mutation
	for _, id := range dropped {
		value, found, err := v.Get(keyspace.DescriptorKey(uint64(id)))
		if err != nil || !found {
			if err != nil {
				return nil, nil, err
			}
			continue
		}
		d, err := catalog.DecodeDescriptor(id, value)
		if err != nil {
			return nil, nil, err
		}
		if t, ok := d.(*catalog.Table); ok && t.AppendOnly {
			dels = append(dels, logentry.ColumnarDelete{TableID: uint64(id)})
			span := keyspace.ColumnarSeqGroupSpan(uint64(id))
			more = append(more, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
		}
	}
	return dels, more, nil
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
