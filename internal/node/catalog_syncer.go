package node

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type catalogDelta struct {
	version   logentry.LSN
	mutations []logentry.Mutation
}

// CatalogSyncer replicates committed Meta catalog mutations (NameKey,
// DescriptorKey, IdCounter, auth keys, and the TableDeleteRange spans of
// dropped tables and of the keys that a change of a table takes away) to
// Data Shards through each Data Shard's Adjudicator and Journal.
// The deletion of the definition of a Stream also deletes, on each Data
// Shard, the keys of its events and of its counts, and drops it from the
// Stream layer. The deletion of the definition of a Consumer also deletes,
// on each Data Shard, the keys of its state, and the deletion of the
// definition of a Queue or a Schedule both, with the state of the automatic
// firing of a Schedule; the workers of the object end with
// OBJECT_NOT_FOUND.
type CatalogSyncer struct {
	node *Node

	mu          sync.Mutex
	baseVersion logentry.LSN
	deltas      []catalogDelta
	// schedules is the last catalog version that changed the definition of
	// a Schedule, or a version at or after it: the Global Shard fires the
	// Schedules of its own catalog, so the pass of the transitions catches
	// it up to this version, which no request of a client may ask for.
	schedules logentry.LSN
}

func newCatalogSyncer(n *Node, baseVersion logentry.LSN) *CatalogSyncer {
	return &CatalogSyncer{
		node:        n,
		baseVersion: baseVersion,
	}
}

// RecordDelta records a committed Meta catalog-changing entry at version,
// before Meta applies it. Mutations unrelated to catalog sync (such as Meta
// idempotency keys or ShardMap) are excluded while catalog keys and
// dropped-table TableDeleteRange spans are preserved. The deletion of the
// definition of a Stream or of a Consumer, which the state of Meta before
// the entry holds, gets the mutations that delete it from a Data Shard.
func (s *CatalogSyncer) RecordDelta(version logentry.LSN, mutations []logentry.Mutation) error {
	dropped, schedules, err := s.recordDelta(version, mutations)
	if err != nil {
		return err
	}
	if schedules {
		s.node.transitions.wake()
	}
	for _, id := range dropped {
		err = errors.Join(err, s.node.consumers.drop(id))
	}
	return err
}

// recordDelta records the catalog delta of mutations at version and returns
// the IDs of any Consumers whose definitions were deleted by the entry, and
// whether the entry puts or deletes the definition of a Schedule. Such an
// entry raises the version that the Global Shard needs for the firing.
func (s *CatalogSyncer) recordDelta(version logentry.LSN, mutations []logentry.Mutation) (droppedConsumers []uint64, schedules bool, err error) {
	if !slices.ContainsFunc(mutations, logentry.ChangesCatalog) {
		return nil, false, nil
	}
	var kept []logentry.Mutation
	for _, m := range mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if logentry.ChangesCatalog(m) {
				kept = append(kept, logentry.TablePut{
					Key:   bytes.Clone(m.Key),
					Value: bytes.Clone(m.Value),
				})
				put, err := putsSchedule(m)
				if err != nil {
					return nil, false, err
				}
				schedules = schedules || put
			}
		case logentry.TableDelete:
			if logentry.ChangesCatalog(m) {
				kept = append(kept, logentry.TableDelete{Key: bytes.Clone(m.Key)})
				drop, consumerID, err := s.droppedObject(m.Key)
				if err != nil {
					return nil, false, err
				}
				if consumerID != 0 {
					droppedConsumers = append(droppedConsumers, consumerID)
				}
				schedules = schedules || slices.ContainsFunc(drop, deletesScheduleState)
				kept = append(kept, drop...)
			}
		case logentry.TableDeleteRange:
			kept = append(kept, logentry.TableDeleteRange{
				Lower: bytes.Clone(m.Lower),
				Upper: bytes.Clone(m.Upper),
			})
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.deltas) == 0 || s.deltas[len(s.deltas)-1].version < version {
		s.deltas = append(s.deltas, catalogDelta{version: version, mutations: kept})
	}
	if schedules {
		s.schedules = max(s.schedules, version)
	}
	return droppedConsumers, schedules, nil
}

// putsSchedule reports whether m puts the definition of a Schedule.
func putsSchedule(m logentry.TablePut) (bool, error) {
	if !bytes.HasPrefix(m.Key, keys.Descriptor.Tag()) {
		return false, nil
	}
	id, err := catalog.DecodeDescriptorKey(m.Key)
	if err != nil {
		return false, err
	}
	d, err := catalog.DecodeDescriptor(id, m.Value)
	if err != nil {
		return false, err
	}
	_, ok := d.(*catalog.Schedule)
	return ok, nil
}

// deletesScheduleState reports whether m deletes the state of the firing of
// a Schedule, as the drop of a Schedule does.
func deletesScheduleState(m logentry.Mutation) bool {
	d, ok := m.(logentry.TableDelete)
	return ok && bytes.HasPrefix(d.Key, keys.ScheduleState.Tag())
}

// scheduleVersion returns the catalog version that the Global Shard needs
// to fire the Schedules of the catalog of Meta.
func (s *CatalogSyncer) scheduleVersion() logentry.LSN {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.schedules
}

// droppedObject returns the mutations that delete a Stream, a Consumer, a
// Queue, or a Schedule from a Data Shard when key is the descriptor key of
// one in the state of Meta, plus the object ID of the workers to detach
// when key is the descriptor of a Consumer, a Queue, or a Schedule.
func (s *CatalogSyncer) droppedObject(key []byte) ([]logentry.Mutation, uint64, error) {
	if !bytes.HasPrefix(key, keys.Descriptor.Tag()) {
		return nil, 0, nil
	}
	id, err := catalog.DecodeDescriptorKey(key)
	if err != nil {
		return nil, 0, err
	}
	v, err := s.node.meta.machine.Views().View()
	if err != nil {
		return nil, 0, err
	}
	d, found, err := catalog.Get(v.Get).Descriptor(id)
	if cerr := v.Close(); err == nil {
		err = cerr
	}
	if err != nil || !found {
		return nil, 0, err
	}
	var consumerID uint64
	switch d := d.(type) {
	case *catalog.Consumer:
		consumerID = uint64(d.ID)
	case *catalog.Queue:
		consumerID = uint64(d.ID)
	case *catalog.Schedule:
		consumerID = uint64(d.ID)
	}
	return dropMutations(d), consumerID, nil
}

// dropMutations returns the mutations that delete the keys of the Stream,
// the Consumer, the Queue, or the Schedule d from a Data Shard when its
// definition is deleted, or none for another object. A Queue has the keys
// of a Stream and of a Consumer, both with its object ID, and a Schedule
// also the state of its automatic firing.
func dropMutations(d catalog.Descriptor) []logentry.Mutation {
	switch d := d.(type) {
	case *catalog.Stream:
		return streamDropMutations(d.ID)
	case *catalog.Consumer:
		return consumerDropMutations(d.ID)
	case *catalog.Queue:
		return append(streamDropMutations(d.ID), consumerDropMutations(d.ID)...)
	case *catalog.Schedule:
		return slices.Concat(streamDropMutations(d.ID), consumerDropMutations(d.ID),
			[]logentry.Mutation{logentry.TableDelete{Key: keyspace.ScheduleStateKey(uint64(d.ID))}})
	}
	return nil
}

// consumerDropMutations returns the mutation that deletes the state of the
// Consumer or the Queue id from a Data Shard.
func consumerDropMutations(id catalog.ObjectID) []logentry.Mutation {
	state := keyspace.ConsumerStateGroupSpan(uint64(id))
	return []logentry.Mutation{logentry.TableDeleteRange{Lower: state.Start, Upper: state.End}}
}

func (s *CatalogSyncer) deltasFor(cur, target logentry.LSN) ([]catalogDelta, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur < s.baseVersion {
		return nil, false
	}
	var out []catalogDelta
	for _, d := range s.deltas {
		if d.version > cur && d.version <= target {
			out = append(out, d)
		}
	}
	if len(out) > 0 && out[len(out)-1].version < target {
		return nil, false
	}
	return out, true
}

// reset drops the catalog changes up to version, and makes version the base:
// Meta installed a snapshot whose catalog has version, so the changes from
// the base to it are missing, and a Data Shard behind version catches up by
// the difference of the catalogs.
func (s *CatalogSyncer) reset(version logentry.LSN) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for n < len(s.deltas) && s.deltas[n].version <= version {
		n++
	}
	s.deltas = slices.Clone(s.deltas[n:])
	s.baseVersion = version
	s.schedules = max(s.schedules, version)
}

// LagVersions returns the number of committed Meta catalog versions after
// applied up to metaVer.
func (s *CatalogSyncer) LagVersions(applied, metaVer logentry.LSN) uint64 {
	if applied >= metaVer {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if applied >= s.baseVersion {
		var lag uint64
		for _, d := range s.deltas {
			if d.version > applied && d.version <= metaVer {
				lag++
			}
		}
		if lag == 0 {
			return 1
		}
		return lag
	}
	lag := uint64(1)
	for _, d := range s.deltas {
		if d.version <= metaVer {
			lag++
		}
	}
	return lag
}

func (s *CatalogSyncer) prune() {
	minVer := s.node.dataShards[0].catalogVersion()
	for _, sh := range s.node.dataShards[1:] {
		v := sh.catalogVersion()
		if v < minVer {
			minVer = v
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for n < len(s.deltas) && s.deltas[n].version <= minVer {
		s.baseVersion = s.deltas[n].version
		n++
	}
	if n > 0 {
		s.deltas = slices.Clone(s.deltas[n:])
	}
}

// SyncAllTo ensures every Data Shard ("global" and shard_1..shard_8) has applied
// at least catalog version target.
func (s *CatalogSyncer) SyncAllTo(ctx context.Context, target logentry.LSN) error {
	if target == 0 {
		return nil
	}
	return s.syncShards(ctx, target, s.node.dataShards)
}

// SyncShardsTo ensures each named shard has applied at least target.
func (s *CatalogSyncer) SyncShardsTo(ctx context.Context, target logentry.LSN, shardIDs ...string) error {
	if target == 0 || len(shardIDs) == 0 {
		return nil
	}
	var targets []*shardUnit
	seen := make(map[string]bool, len(shardIDs))
	for _, id := range shardIDs {
		if seen[id] {
			continue
		}
		seen[id] = true
		sh := s.node.byID[id]
		if sh == nil || sh == s.node.meta {
			continue
		}
		if sh.catalogVersion() >= target {
			continue
		}
		targets = append(targets, sh)
	}
	if len(targets) == 0 {
		return nil
	}
	return s.syncShards(ctx, target, targets)
}

func (s *CatalogSyncer) syncShards(ctx context.Context, target logentry.LSN, shards []*shardUnit) error {
	var needed []*shardUnit
	for _, sh := range shards {
		if sh.catalogVersion() < target {
			needed = append(needed, sh)
		}
	}
	if len(needed) == 0 {
		return nil
	}
	if len(needed) == 1 {
		return s.syncShard(ctx, needed[0], target)
	}
	errs := make([]error, len(needed))
	background.ForkJoin(len(needed), func(i int) {
		errs[i] = s.syncShard(ctx, needed[i], target)
	})
	return errors.Join(errs...)
}

func (s *CatalogSyncer) syncShard(ctx context.Context, sh *shardUnit, target logentry.LSN) error {
	if sh.catalogVersion() >= target {
		return nil
	}
	select {
	case sh.syncGate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-sh.syncGate }()

	if err := waitShardCatalogApplied(ctx, sh); err != nil {
		return err
	}
	cur := sh.catalogVersion()
	if cur >= target {
		return nil
	}

	deltas, ok := s.deltasFor(cur, target)
	if !ok {
		if err := s.syncFromDiff(ctx, sh, target); err != nil {
			return err
		}
		s.prune()
		return nil
	}
	for _, d := range deltas {
		if err := s.applyDelta(ctx, sh, d.version, d.mutations); err != nil {
			return err
		}
	}
	if sh.catalogVersion() < target {
		if err := s.syncFromDiff(ctx, sh, target); err != nil {
			return err
		}
	}
	s.prune()
	return nil
}

// applyDelta commits the catalog mutations of the Meta catalog version
// version on the Data Shard sh. The ranges that the entry writes, which
// decide the conflicts of the transactions of the shard, are the keys that
// it puts and deletes and the ranges that it deletes, except the put of the
// definition of a table, a Stream, a Queue, a Consumer, a Schedule, or a
// nominal type. A
// transaction that used such a definition does not conflict with a change
// of it: when the catalog changed after its snapshot, its commit builds its writes again with the new definitions, as
// txn.Tx.BuildAgain says. The drop of a table deletes its definition, which
// conflicts with each transaction that used the table, and the ranges of
// the keys that a drop or a change of a definition takes away conflict
// with the reads of those keys, such as a scan of a dropped index.
func (s *CatalogSyncer) applyDelta(ctx context.Context, sh *shardUnit, version logentry.LSN, mutations []logentry.Mutation) error {
	writes := make([]commitrequest.Range, 0, len(mutations))
	for _, m := range mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			def, err := isDefinition(m)
			if err != nil {
				return err
			}
			if !def {
				writes = append(writes, commitrequest.Point(m.Key))
			}
		case logentry.TableDelete:
			writes = append(writes, commitrequest.Point(m.Key))
		case logentry.TableDeleteRange:
			writes = append(writes, commitrequest.Range{Lower: m.Lower, Upper: m.Upper})
		case logentry.StreamDelete:
			writes = append(writes, commitrequest.Point(keyspace.StreamEndKey(uint64(m.Stream))))
		}
	}
	curCatalog := sh.catalogVersion()
	if curCatalog >= version {
		return nil
	}
	rewritten, err := rewrittenRows(sh, mutations)
	if err != nil {
		return err
	}
	var liquidations []commitrequest.StreamOp
	if sh == s.node.global {
		if liquidations, err = scheduleLiquidations(sh, mutations); err != nil {
			return err
		}
	}
	req := commitrequest.Request{
		Snapshot:       sh.log.CommittedLSN(),
		Writes:         writes,
		Mutations:      slices.Concat(mutations, rewritten),
		StreamOps:      liquidations,
		Catalog:        curCatalog,
		ChangesCatalog: true,
		CatalogVersion: version,
	}
	adj, err := sh.leading()
	if err != nil {
		return err
	}
	for {
		ans, err := adj.Commit(ctx, req)
		if err != nil {
			return err
		}
		switch ans.Kind {
		case commitrequest.Aborted:
			req.Snapshot = ans.LSN
			continue
		case commitrequest.BuildAgain:
			if err := waitShardAppliedLSN(ctx, sh, max(sh.log.CommittedLSN(), ans.Catalog)); err != nil {
				return err
			}
			cur := sh.catalogVersion()
			if cur >= version {
				return nil
			}
			req.Catalog = cur
			continue
		case commitrequest.Unknown:
			return ans.Err
		case commitrequest.Committed:
		}
		defer adj.Release(ans.Ticket)
		if err := waitShardAppliedLSN(ctx, sh, ans.LSN); err != nil {
			return err
		}
		// The change can add a Consumer, or change where it starts, and
		// the pass of the transitions backfills it.
		s.node.transitions.wake()
		return nil
	}
}

// scheduleLiquidations returns the ScheduleLiquidate operations of the
// change of the catalog mutations on the Global Shard sh, whose state has
// the catalog before the change. A Schedule that the state has not paused
// gets one, with its rule in the state, up to its new anchor when the change
// gives it a new rule. One that the change pauses gets one with the rule of
// the change, up to its paused time. So the scheduled times of each rule
// that passed while it was in force, and that no tick took, are counted in
// the entry that ends the rule, also when the Global Shard catches up by
// the difference of two catalogs.
func scheduleLiquidations(sh *shardUnit, mutations []logentry.Mutation) ([]commitrequest.StreamOp, error) {
	var v *statemachine.View
	defer func() {
		if v != nil {
			_ = v.Close()
		}
	}()
	var ops []commitrequest.StreamOp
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
		next, ok := d.(*catalog.Schedule)
		if !ok {
			continue
		}
		if v == nil {
			if v, err = sh.machine.Views().View(); err != nil {
				return nil, err
			}
		}
		d, found, err := catalog.Get(v.Get).Descriptor(id)
		if err != nil {
			return nil, err
		}
		old, ok := d.(*catalog.Schedule)
		if !found || !ok || old.Paused {
			continue
		}
		if next.AnchorMicros != old.AnchorMicros {
			ops = append(ops, commitrequest.ScheduleLiquidate{
				Schedule: uint64(id), OldCron: old.Cron, OldTimeZone: old.TimeZone, OldAnchorMicros: old.AnchorMicros, UpToMicros: next.AnchorMicros,
			})
		}
		if next.Paused {
			ops = append(ops, commitrequest.ScheduleLiquidate{
				Schedule: uint64(id), OldCron: next.Cron, OldTimeZone: next.TimeZone, OldAnchorMicros: next.AnchorMicros, UpToMicros: next.PausedAtMicros,
			})
		}
	}
	return ops, nil
}

// defectAlterRewritesRows is the defect of the test-only build that makes
// the sync of a change of the definition of a standard table write each row
// of the table again, as a change that rewrote the existing rows would.
const defectAlterRewritesRows = "alter_table_rewrites_rows"

const defectSyncFromDiffSkipsDroppedSpans = "sync_from_diff_skips_dropped_spans"

// rewrittenRows returns a put of each row that the state of sh holds of each
// standard table whose definition, which sh has, mutations change, when the
// defect switch defectAlterRewritesRows is on, and nothing otherwise.
func rewrittenRows(sh *shardUnit, mutations []logentry.Mutation) ([]logentry.Mutation, error) {
	if !testport.Enabled || !testport.Defect(defectAlterRewritesRows) {
		return nil, nil
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return nil, err
	}
	out, err := rowPuts(v, mutations)
	if cerr := v.Close(); err == nil {
		err = cerr
	}
	return out, err
}

// rowPuts returns a put of each row that v holds of each standard table
// whose definition, which v has, mutations change.
func rowPuts(v *statemachine.View, mutations []logentry.Mutation) ([]logentry.Mutation, error) {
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
		if _, ok := d.(*catalog.Table); !ok {
			continue
		}
		if _, found, err := v.Get(put.Key); err != nil || !found {
			if err != nil {
				return nil, err
			}
			continue
		}
		span := keyspace.TableRowGroupSpan(uint64(id))
		if err := v.Scan(span.Start, span.End, func(key, value []byte) error {
			out = append(out, logentry.TablePut{Key: bytes.Clone(key), Value: bytes.Clone(value)})
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// wakeUnpaused wakes the workers on the Data Shard sh of each Consumer and
// Queue whose definition the entry at lsn, which changed the catalog of sh,
// puts not paused, and of each Schedule whose definition it puts. After a
// RESUME, the workers that are connected already
// get the events that waited: no new event and no new credit wakes them.
// The apply wakes them, because the caller of the sync can stop waiting
// before sh applies the entry, and a RESUME sent again syncs nothing. A
// change of another field of a definition that is not paused wakes the
// workers too, which costs one delivery request that can find nothing.
// For the same reason, an entry that puts the definition of a Schedule
// wakes the pass of the transitions, which fires the Schedules: a RESUME
// SCHEDULE gives a new next scheduled time, and an ALTER SCHEDULE can give
// a new rule, or room for a firing that waits.
func (n *Node) wakeUnpaused(sh *shardUnit, lsn logentry.LSN, data []byte) error {
	e, err := logentry.DecodeEntry(lsn, data)
	if err != nil {
		return err
	}
	ids, schedules, err := unpausedDeliveries(e.Mutations)
	if err != nil {
		return err
	}
	if len(ids) > 0 {
		n.consumers.ready(sh, ids)
	}
	if schedules {
		n.transitions.wake()
	}
	return nil
}

// unpausedDeliveries returns the IDs of the Consumers, the Queues, and the
// Schedules whose definitions mutations put not paused, and whether they
// put the definition of a Schedule.
func unpausedDeliveries(mutations []logentry.Mutation) (ids []uint64, schedules bool, err error) {
	for _, m := range mutations {
		put, ok := m.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.Descriptor.Tag()) {
			continue
		}
		id, err := catalog.DecodeDescriptorKey(put.Key)
		if err != nil {
			return nil, false, err
		}
		d, err := catalog.DecodeDescriptor(id, put.Value)
		if err != nil {
			return nil, false, err
		}
		if paused, ok := deliveryPaused(d); ok && !paused {
			ids = append(ids, uint64(id))
		}
		if _, ok := d.(*catalog.Schedule); ok {
			schedules = true
		}
	}
	return ids, schedules, nil
}

// deliveryPaused reports whether d, the definition of a Consumer, a Queue,
// or a Schedule, holds its deliveries. PAUSE SCHEDULE stops only the
// automatic firing, so the ticks of a Schedule are never held. ok is false
// for the definition of another object.
func deliveryPaused(d catalog.Descriptor) (paused, ok bool) {
	switch d := d.(type) {
	case *catalog.Consumer:
		return d.Paused, true
	case *catalog.Queue:
		return d.Paused, true
	case *catalog.Schedule:
		return false, true
	}
	return false, false
}

// isDefinition reports whether m puts the definition of a table, a Stream,
// a Queue, a Consumer, a Schedule, or a nominal type.
func isDefinition(m logentry.TablePut) (bool, error) {
	if !bytes.HasPrefix(m.Key, keys.Descriptor.Tag()) {
		return false, nil
	}
	id, err := catalog.DecodeDescriptorKey(m.Key)
	if err != nil {
		return false, err
	}
	d, err := catalog.DecodeDescriptor(id, m.Value)
	if err != nil {
		return false, err
	}
	switch d.(type) {
	case *catalog.Table, *catalog.Stream, *catalog.Queue, *catalog.Consumer, *catalog.Schedule, *catalog.NominalType:
		return true, nil
	}
	return false, nil
}

func (s *CatalogSyncer) syncFromDiff(ctx context.Context, sh *shardUnit, target logentry.LSN) error {
	if err := waitShardApplied(ctx, s.node.meta); err != nil {
		return err
	}
	metaView, err := s.node.meta.machine.Views().View()
	if err != nil {
		return err
	}
	defer func() { _ = metaView.Close() }()

	if err := waitShardCatalogApplied(ctx, sh); err != nil {
		return err
	}
	shView, err := sh.machine.Views().View()
	if err != nil {
		return err
	}
	defer func() { _ = shView.Close() }()

	metaVer := metaView.CatalogVersion()
	shVer := shView.CatalogVersion()
	if metaVer == 0 || shVer >= metaVer {
		return nil
	}

	metaCatalog := make(map[string][]byte)
	shCatalog := make(map[string][]byte)
	for _, k := range keys.Kinds() {
		if !k.Catalog() {
			continue
		}
		if err := metaView.Scan(k.Tag(), k.End(), func(key, value []byte) error {
			metaCatalog[string(key)] = bytes.Clone(value)
			return nil
		}); err != nil {
			return err
		}
		if err := shView.Scan(k.Tag(), k.End(), func(key, value []byte) error {
			shCatalog[string(key)] = bytes.Clone(value)
			return nil
		}); err != nil {
			return err
		}
	}

	var mutations []logentry.Mutation
	var allKeys []string
	seen := make(map[string]bool, len(metaCatalog)+len(shCatalog))
	for k := range metaCatalog {
		seen[k] = true
		allKeys = append(allKeys, k)
	}
	for k := range shCatalog {
		if !seen[k] {
			allKeys = append(allKeys, k)
		}
	}
	slices.Sort(allKeys)

	skipDropped := testport.Enabled && testport.Defect(defectSyncFromDiffSkipsDroppedSpans)
	for _, k := range allKeys {
		mv, inMeta := metaCatalog[k]
		sv, inSh := shCatalog[k]
		switch {
		case inMeta && (!inSh || !bytes.Equal(mv, sv)):
			mutations = append(mutations, logentry.TablePut{Key: []byte(k), Value: mv})
			if inSh && !skipDropped {
				dropped, err := changedTableSpans([]byte(k), sv, mv)
				if err != nil {
					return err
				}
				mutations = append(mutations, dropped...)
			}
		case !inMeta && inSh:
			kb := []byte(k)
			mutations = append(mutations, logentry.TableDelete{Key: kb})
			if !skipDropped && bytes.HasPrefix(kb, keys.Descriptor.Tag()) {
				id, err := catalog.DecodeDescriptorKey(kb)
				if err == nil {
					if d, derr := catalog.DecodeDescriptor(id, sv); derr == nil {
						if _, ok := d.(*catalog.Table); ok {
							for _, span := range catalog.TableSpans(id) {
								mutations = append(mutations, logentry.TableDeleteRange{
									Lower: span.Start,
									Upper: span.End,
								})
							}
						}
						mutations = append(mutations, dropMutations(d)...)
					}
				}
			}
		}
	}

	return s.applyDelta(ctx, sh, metaVer, mutations)
}

// changedTableSpans returns the deletes of the ranges of the keys that the
// change of the definition of a table at the descriptor key key, from the
// value before to the value after, takes away, as catalog.DroppedSpans gives
// them, or none when key is not the descriptor key of a table. A Data Shard
// that catches up by the difference of two catalogs so removes the keys that
// the entries of the DDL between them removed.
func changedTableSpans(key, before, after []byte) ([]logentry.Mutation, error) {
	if !bytes.HasPrefix(key, keys.Descriptor.Tag()) {
		return nil, nil
	}
	id, err := catalog.DecodeDescriptorKey(key)
	if err != nil {
		return nil, err
	}
	old, err := catalog.DecodeDescriptor(id, before)
	if err != nil {
		return nil, err
	}
	def, err := catalog.DecodeDescriptor(id, after)
	if err != nil {
		return nil, err
	}
	oldTable, ok := old.(*catalog.Table)
	newTable, isTable := def.(*catalog.Table)
	if !ok || !isTable {
		return nil, nil
	}
	spans, err := catalog.DroppedSpans(oldTable, newTable)
	if err != nil {
		return nil, err
	}
	out := make([]logentry.Mutation, len(spans))
	for i, span := range spans {
		out[i] = logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}
	}
	return out, nil
}

func waitShardApplied(ctx context.Context, sh *shardUnit) error {
	return waitShardAppliedLSN(ctx, sh, sh.log.CommittedLSN())
}

func waitShardCatalogApplied(ctx context.Context, sh *shardUnit) error {
	target := sh.log.CommittedLSN()
	if adj := sh.adj.Load(); adj != nil {
		target = max(target, adj.CatalogLSN())
	}
	return waitShardAppliedLSN(ctx, sh, target)
}

func waitShardAppliedLSN(ctx context.Context, sh *shardUnit, target logentry.LSN) error {
	var stopped <-chan struct{}
	if adj := sh.adj.Load(); adj != nil {
		stopped = adj.Stopped()
	}
	select {
	case <-sh.machine.Views().Wait(target):
		applied, err := sh.machine.Views().Applied()
		if err != nil || applied < target {
			return dberr.New(reasons.LeaderUnavailable, "the shard state machine stopped before applying the target entry")
		}
		return nil
	case <-stopped:
		return dberr.New(reasons.LeaderUnavailable, "the server is stopping, so catalog sync did not wait for apply")
	case <-sh.node.stopCh:
		return sh.node.failureErr()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// metaAdjudicator enforces the schema lease around catalog-changing commits on
// Meta: before Meta commits catalog version V_{k+1}, every Data Shard must have
// applied at least V_k. Waiting on max(CommittedLSN, adj.CatalogLSN) ensures
// an appended catalog entry whose caller disconnected during await (Unknown)
// still commits, applies to Meta, and syncs to every Data Shard before the
// next catalog change runs.
type metaAdjudicator struct {
	termAdjudicator
	syncer  *CatalogSyncer
	meta    *shardUnit
	ddlGate chan struct{}
}

func (m *metaAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if !req.ChangesCatalog {
		return m.termAdjudicator.Commit(ctx, req)
	}
	select {
	case m.ddlGate <- struct{}{}:
	case <-ctx.Done():
		return commitrequest.Answer{}, ctx.Err()
	}
	defer func() { <-m.ddlGate }()

	if err := m.syncPrevVersion(ctx); err != nil {
		return commitrequest.Answer{}, err
	}
	return m.termAdjudicator.Commit(ctx, req)
}

func (m *metaAdjudicator) Alone(ctx context.Context) (queryprocessor.Alone, error) {
	select {
	case m.ddlGate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := m.syncPrevVersion(ctx); err != nil {
		<-m.ddlGate
		return nil, err
	}
	adj, err := m.meta.leading()
	if err != nil {
		<-m.ddlGate
		return nil, err
	}
	alone, err := adj.Alone(ctx)
	if err != nil {
		<-m.ddlGate
		return nil, err
	}
	return &metaAlone{alone: alone, ddlGate: m.ddlGate}, nil
}

func (m *metaAdjudicator) syncPrevVersion(ctx context.Context) error {
	if err := waitShardCatalogApplied(ctx, m.meta); err != nil {
		return err
	}
	v := m.meta.catalogVersion()
	if v == 0 {
		return nil
	}
	return m.syncer.SyncAllTo(ctx, v)
}

type metaAlone struct {
	alone   *adjudicator.Alone
	ddlGate chan struct{}
	once    sync.Once
}

func (a *metaAlone) LSN() logentry.LSN { return a.alone.LSN() }

func (a *metaAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	ans, err := a.alone.Commit(ctx, req)
	a.once.Do(func() { <-a.ddlGate })
	return ans, err
}

func (a *metaAlone) TakeNumber(ctx context.Context, mark commitrequest.Mark, limit uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error) {
	return a.alone.TakeNumber(ctx, mark, limit, snapshot, read)
}

func (a *metaAlone) RaiseCounter(ctx context.Context, mark commitrequest.Mark, limit, n uint64, read commitrequest.ReadCounter) error {
	return a.alone.RaiseCounter(ctx, mark, limit, n, read)
}

func (a *metaAlone) End() {
	a.alone.End()
	a.once.Do(func() { <-a.ddlGate })
}
