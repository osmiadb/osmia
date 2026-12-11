package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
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
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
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
// unless it is urgent, and commits it under the lock of the shard. The pace
// is a time that passes on the readings of Executor.Elapsed of the node,
// which the goroutine waits for on a timer of the monotonic clock, so a
// clock that goes back or stops neither lengthens it nor holds it. A change
// of the parts of a shard wakes it. In each round, it runs the urgent steps
// of all the shards first, and then one step of each shard. A change of the
// parts while a step waits for its pace plans the steps of all the shards
// again: when one is urgent, the step that waits leaves its place in the
// queue of the Pool, and the next round starts, so that an urgent step, such
// as the merge of a day at the stall, never waits behind the pace of a step
// that is not urgent. Otherwise the step keeps its place.
//
// The leader expires the days of the Append-Only tables with a TTL in
// rounds. A round reads the TTLs from the catalog of Meta, which a Data
// Shard can follow by a version: after ALTER TABLE ... SET TTL or DROP TTL
// commits, no round expires by the TTL before it. Then, for each Data Shard,
// a round reads the days of each such table,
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
// first, and a commit that leaves work for the pass of the transitions wakes
// it.
type shardAdjudicator struct {
	*adjudicator.Adjudicator
	n  *Node
	sh *shardUnit
}

// waitShard0Applied waits until Shard 0 has applied every entry committed or
// appended to Shard 0 up to now, ensuring shard0History holds all prior Shard 0
// writes before a Data Shard write commit validates SharedReads.
func (n *Node) waitShard0Applied(ctx context.Context) error {
	target := n.global.log.CommittedLSN()
	if n.global.adj != nil {
		target = max(target, n.global.adj.AppendedLSN())
	}
	return waitShardAppliedLSN(ctx, n.global, target)
}

func (a shardAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if len(req.ColumnarAppends) > 0 {
		if err := a.n.admitAppends(ctx, a.sh); err != nil {
			return commitrequest.Answer{}, err
		}
	}
	if len(req.SharedReads) > 0 && a.sh != a.n.global {
		if err := a.n.waitShard0Applied(ctx); err != nil {
			return commitrequest.Answer{}, err
		}
	}
	ans, err := a.Adjudicator.Commit(ctx, req)
	a.n.wakeForWork(req, ans, err)
	return ans, err
}

func (a shardAdjudicator) Alone(ctx context.Context) (queryprocessor.Alone, error) {
	r, err := a.Adjudicator.Alone(ctx)
	if err != nil {
		return nil, err
	}
	return shardAlone{Alone: r, a: a}, nil
}

// shardAlone is a run alone of a Data Shard: its commit that appends rows
// waits in admitAppends first, and its commit that leaves work for the pass
// of the transitions wakes it.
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
	if len(req.SharedReads) > 0 && r.a.sh != r.a.n.global {
		if err := r.a.n.waitShard0Applied(ctx); err != nil {
			return commitrequest.Answer{}, err
		}
	}
	ans, err := r.Alone.Commit(ctx, req)
	r.a.n.wakeForWork(req, ans, err)
	return ans, err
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
			if errors.Is(err, errStepWoken) {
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

// errStepWoken is the error of waitTurn when a shard has an urgent step
// after a change of the parts while a step waits for its turn.
var errStepWoken = errors.New("the wait of a columnar step for its turn ended, because a shard has an urgent step")

// runStep runs the step st of sh at the pace of the KV Pool, and commits
// it. It reports false when ctx ended first. When a shard has an urgent step
// after a change of the parts while st waits for its pace, it runs nothing,
// and returns errStepWoken.
func (n *Node) runStep(ctx context.Context, sh *shardUnit, st *columnar.Step) (bool, error) {
	turn, err := n.waitTurn(ctx, st.Urgent)
	if errors.Is(err, errStepWoken) {
		return false, err
	}
	if err != nil {
		return false, nil
	}
	err = st.Run()
	if turn != nil {
		turn.Done(n.o.Executor.Elapsed(), st.Bytes())
	}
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

// waitTurn waits for the turn of a step of the Columnar Stores on the KV
// Pool, and returns it, or nil for an urgent step, which takes no turn. It
// waits for the rest of a pace on a timer of the monotonic clock, and for a
// wake of the Pool. A change of the parts while it waits plans the steps of
// all the shards again: when one is urgent, it leaves its place, and returns
// errStepWoken; otherwise the step keeps its place. It returns the error of
// ctx when ctx ends first.
func (n *Node) waitTurn(ctx context.Context, urgent bool) (*kv.Turn, error) {
	if urgent {
		return nil, nil
	}
	wake := make(chan struct{}, 1)
	turn := n.pool.Turn(func() { signal(wake) })
	for {
		ok, rest := turn.Claim(n.o.Executor.Elapsed())
		if ok {
			return turn, nil
		}
		var paced <-chan time.Time
		var timer clock.Timer
		if rest > 0 {
			timer = clock.NewElapsedTimer(rest)
			paced = timer.C()
		}
		var err error
		select {
		case <-wake:
		case <-paced:
		case <-n.colWake:
			if n.urgentColumnarStep() {
				err = errStepWoken
			}
		case <-ctx.Done():
			err = ctx.Err()
		}
		if timer != nil {
			timer.Stop()
		}
		if err != nil {
			turn.Leave()
			return nil, err
		}
	}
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
	if err := waitShardCatalogApplied(ctx, n.meta); err != nil {
		return err
	}
	ttls, err := appendOnlyTTLs(n.meta)
	if err != nil {
		return fmt.Errorf("read the TTLs of the Append-Only tables: %w", err)
	}
	if len(ttls) == 0 {
		return nil
	}
	for _, sh := range n.dataShards {
		if err := n.expireShard(ctx, sh, ttls); err != nil {
			return fmt.Errorf("expire the days past their TTL on shard %q: %w", sh.id, err)
		}
		if err := waitShardApplied(ctx, sh); err != nil {
			return err
		}
	}
	return nil
}

// appendOnlyTTLs returns the length of the TTL in microseconds of each
// Append-Only table with a TTL in the catalog of meta, by the ID of the
// table.
func appendOnlyTTLs(meta *shardUnit) (map[uint64]int64, error) {
	v, err := meta.machine.Views().View()
	if err != nil {
		return nil, err
	}
	defer func() { _ = v.Close() }()
	ttls := map[uint64]int64{}
	err = v.Scan(keys.Descriptor.Tag(), keys.Descriptor.End(), func(key, value []byte) error {
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		d, err := catalog.DecodeDescriptor(id, value)
		if err != nil {
			return err
		}
		if t, ok := d.(*catalog.Table); ok && t.AppendOnly && t.TTLInterval.Micros() != 0 {
			ttls[uint64(t.ID)] = t.TTLInterval.Micros()
		}
		return nil
	})
	return ttls, err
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
// ttls, the TTLs of the catalog of Meta, that has days to expire on sh at
// the leader time. An entry that the Adjudicator does not commit waits for
// the next round.
func (n *Node) expireShard(ctx context.Context, sh *shardUnit, ttls map[uint64]int64) error {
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
	for _, table := range slices.Sorted(maps.Keys(ttls)) {
		days, err := v.Columnar().Partitions(table)
		if err != nil {
			return err
		}
		x := logentry.ExpireColumnarParts{TableID: table}
		for _, p := range days {
			if p.MaxTime < now-ttls[table] {
				x.Partitions = append(x.Partitions, logentry.ExpiredPartition{PartitionDay: p.Day, MaxTimestamp: p.MaxTime})
			}
		}
		if len(x.Partitions) > 0 {
			expires = append(expires, x)
		}
	}
	if len(expires) == 0 {
		return nil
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

// columnarAlters returns a ColumnarAlterTable for each Append-Only table
// whose definition a TablePut of mutations changes on sh so that the
// Columnar Store reads or writes its rows in another way: a column that the
// change adds or drops, or an index that it adds or drops. The Columnar
// Store reads no descriptor, so the entry of the change carries the columns
// of the table after it. A new table needs none: its appends carry its
// columns.
func columnarAlters(sh *shardUnit, mutations []logentry.Mutation) ([]logentry.Mutation, error) {
	var v *statemachine.View
	defer func() {
		if v != nil {
			_ = v.Close()
		}
	}()
	var out []logentry.Mutation
	for _, m := range mutations {
		put, ok := m.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.Descriptor.Tag()) {
			continue
		}
		id, err := catalog.DecodeDescriptorKey(put.Key)
		if err != nil {
			return nil, err
		}
		d, err := catalog.DecodeDescriptor(id, put.Value)
		if err != nil {
			return nil, err
		}
		def, ok := d.(*catalog.Table)
		if !ok || !def.AppendOnly {
			continue
		}
		if v == nil {
			if v, err = sh.machine.Views().View(); err != nil {
				return nil, err
			}
		}
		value, found, err := v.Get(put.Key)
		if err != nil || !found {
			if err != nil {
				return nil, err
			}
			continue
		}
		before, err := catalog.DecodeDescriptor(id, value)
		if err != nil {
			return nil, err
		}
		old, ok := before.(*catalog.Table)
		if !ok {
			continue
		}
		a, err := columnarAlter(old, def)
		if err != nil {
			return nil, err
		}
		was, err := columnarAlter(old, old)
		if err != nil {
			return nil, err
		}
		if len(a.DroppedColumnIDs) == 0 && reflect.DeepEqual(a.Columns, was.Columns) {
			continue
		}
		out = append(out, a)
	}
	return out, nil
}

// columnarAlter returns the ColumnarAlterTable of the change of the
// Append-Only table old into def: the columns of def, and the columns of old
// that def does not have.
func columnarAlter(old, def *catalog.Table) (logentry.ColumnarAlterTable, error) {
	a := logentry.ColumnarAlterTable{TableID: uint64(def.ID)}
	for _, c := range txn.ColumnarColumns(def) {
		col := logentry.ColumnarAlterColumn{ColumnID: c.ColumnID, Kind: c.Kind, Scale: c.Scale, Indexed: c.Indexed}
		pos, _ := def.ColumnIndex(catalog.ColumnID(c.ColumnID))
		if b := def.Columns[pos].OriginDefault; len(b) > 0 {
			header, n := binary.Uvarint(b)
			if n <= 0 || header == 0 || header-1 != uint64(len(b)-n) {
				return logentry.ColumnarAlterTable{}, fmt.Errorf("the value of the rows before the column %d of the table %d is not the header and the payload of a field", c.ColumnID, def.ID)
			}
			col.HasOriginDefault, col.OriginDefault = true, b[n:]
		}
		a.Columns = append(a.Columns, col)
	}
	for _, c := range old.Columns {
		if _, found := def.ColumnIndex(c.ID); !found {
			a.DroppedColumnIDs = append(a.DroppedColumnIDs, uint32(c.ID))
		}
	}
	slices.Sort(a.DroppedColumnIDs)
	return a, nil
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
