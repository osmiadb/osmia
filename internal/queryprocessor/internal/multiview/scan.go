package multiview

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func (mv *MultiView) SnapshotLookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.scanWith(lower, upper, fn, func(sn *shardSnap) (scanner, error) {
		return sn.view, nil
	})
}

var errEdgeFound = errors.New("edge key found")

func (mv *MultiView) SnapshotLookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.scanReverseWith(lower, upper, fn, func(sn *shardSnap) (scanner, error) {
		return sn.view, nil
	})
}

func (mv *MultiView) SnapshotLookupFirst(lower, upper []byte) ([]byte, []byte, bool, error) {
	return mv.lookupEdge(lower, upper, false)
}

func (mv *MultiView) SnapshotLookupLast(lower, upper []byte) ([]byte, []byte, bool, error) {
	return mv.lookupEdge(lower, upper, true)
}

func (mv *MultiView) lookupEdge(lower, upper []byte, reverse bool) (key, value []byte, found bool, err error) {
	if err := mv.acct.Check(); err != nil {
		return nil, nil, false, err
	}
	shards, err := mv.scanShards(lower, upper)
	switch {
	case err != nil || len(shards) == 0:
		return nil, nil, false, err
	case len(shards) != 1:
		return nil, nil, false, fmt.Errorf("edge lookup across %d shards is unsupported", len(shards))
	}
	err = shards[0].read(func(v snapshots.View) error {
		if mv.ctx.Err() != nil {
			return context.Cause(mv.ctx)
		}
		visit := func(k, val []byte) error {
			key = bytes.Clone(k)
			value = bytes.Clone(val)
			found = true
			return errEdgeFound
		}
		if reverse {
			return v.ScanReverse(lower, upper, visit)
		}
		return v.Scan(lower, upper, visit)
	})
	if errors.Is(err, errEdgeFound) {
		return key, value, true, nil
	}
	return nil, nil, false, err
}

func (mv *MultiView) scanWith(lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (scanner, error)) error {
	if err := mv.acct.Check(); err != nil {
		return err
	}
	shards, err := mv.scanShards(lower, upper)
	if err != nil {
		return err
	}
	return mv.scanMerged(shards, lower, upper, fn, getScanner)
}

func (mv *MultiView) scanSingle(sn *shardSnap, lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.scanSingleWith(sn, lower, upper, fn, func(s *shardSnap) (scanner, error) {
		return s.view, nil
	})
}

func (mv *MultiView) scanReverseWith(lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (scanner, error)) error {
	if err := mv.acct.Check(); err != nil {
		return err
	}
	shards, err := mv.scanShards(lower, upper)
	switch {
	case err != nil:
		return err
	case len(shards) == 0:
		return nil
	case len(shards) != 1:
		return fmt.Errorf("reverse scan across %d shards is unsupported", len(shards))
	}
	return mv.scanSingleReverseWith(shards[0], lower, upper, fn, getScanner)
}

func (mv *MultiView) scanSingleReverseWith(sn *shardSnap, lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (scanner, error)) error {
	for {
		if err := mv.acct.Check(); err != nil {
			return err
		}
		c, err := scanReverseChunkFromSnap(mv.ctx, sn, lower, upper, getScanner)
		if err != nil {
			return err
		}
		if err := c.Emit(fn); err != nil {
			return err
		}
		next, ok := c.Next.Get()
		if !ok {
			return nil
		}
		upper = next
	}
}

func scanReverseChunkFromSnap(ctx context.Context, sn *shardSnap, lower, upper []byte, getScanner func(*shardSnap) (scanner, error)) (chunk, error) {
	var c chunk
	err := sn.read(func(snapshots.View) error {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		sc, err := getScanner(sn)
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		cs := chunkedScanner{Mode: scanReverse}
		c, err = cs.Finish(sc.ScanReverse(lower, upper, cs.Visitor(ctx)))
		return err
	})
	return c, err
}

func (mv *MultiView) scanSingleWith(sn *shardSnap, lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (scanner, error)) error {
	return emitChunks(mv.ctx, mv.acct.Check, sn, lower, upper, getScanner, fn)
}

func emitChunks(ctx context.Context, check func() error, sn *shardSnap, lower, upper []byte, getScanner func(*shardSnap) (scanner, error), fn func(key, value []byte) error) error {
	for {
		if check != nil {
			if err := check(); err != nil {
				return err
			}
		}
		c, err := scanChunkFromSnap(ctx, sn, lower, upper, false, getScanner)
		if err != nil {
			return err
		}
		if err := c.Emit(fn); err != nil {
			return err
		}
		next, ok := c.Next.Get()
		if !ok {
			return nil
		}
		lower = next
	}
}

func scanChunkFromSnap(ctx context.Context, sn *shardSnap, lower, upper []byte, deferLarge bool, getScanner func(*shardSnap) (scanner, error)) (chunk, error) {
	var c chunk
	mode := scanForward
	if deferLarge {
		mode = scanForwardDeferLarge
	}
	err := sn.read(func(snapshots.View) error {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		sc, err := getScanner(sn)
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		cs := chunkedScanner{Mode: mode}
		c, err = cs.Finish(sc.Scan(lower, upper, cs.Visitor(ctx)))
		return err
	})
	return c, err
}

type shardStream struct {
	sn    *shardSnap
	chunk chunk
	idx   int
	start int
}

func (s *shardStream) key() []byte {
	return s.chunk.Buf[s.start:s.chunk.Ends[s.idx]:s.chunk.Ends[s.idx]]
}

func (s *shardStream) value() []byte {
	return s.chunk.Buf[s.chunk.Ends[s.idx]:s.chunk.Ends[s.idx+1]:s.chunk.Ends[s.idx+1]]
}

func (s *shardStream) advance(ctx context.Context, upper []byte, getScanner func(*shardSnap) (scanner, error)) (bool, error) {
	s.start = s.chunk.Ends[s.idx+1]
	s.idx += 2
	if s.idx < len(s.chunk.Ends) {
		return true, nil
	}
	next, ok := s.chunk.Next.Get()
	s.chunk = chunk{}
	if !ok {
		return false, nil
	}
	for {
		c, err := scanChunkFromSnap(ctx, s.sn, next, upper, true, getScanner)
		if err != nil {
			return false, err
		}
		if len(c.Ends) > 0 {
			s.chunk, s.idx, s.start = c, 0, 0
			return true, nil
		}
		next, ok = c.Next.Get()
		if !ok {
			return false, nil
		}
	}
}

func siftDown(h []*shardStream, i int) {
	for {
		left := 2*i + 1
		if left >= len(h) {
			break
		}
		smallest := left
		if right := left + 1; right < len(h) && bytes.Compare(h[right].key(), h[left].key()) < 0 {
			smallest = right
		}
		if bytes.Compare(h[i].key(), h[smallest].key()) <= 0 {
			break
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
}

func (mv *MultiView) scanMerged(shards []*shardSnap, lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (scanner, error)) error {
	if len(shards) == 0 {
		return nil
	}
	if len(shards) == 1 {
		return mv.scanSingleWith(shards[0], lower, upper, fn, getScanner)
	}

	scanCtx, cancelScan := context.WithCancelCause(mv.ctx)
	defer cancelScan(nil)

	initChunks := make([]chunk, len(shards))
	background.ForkJoin(len(shards), func(i int) {
		c, err := scanChunkFromSnap(scanCtx, shards[i], lower, upper, true, getScanner)
		if err != nil {
			c.Err = err
			cancelScan(err)
		}
		initChunks[i] = c
	})

	var firstErr, cancelErr error
	for _, c := range initChunks {
		switch {
		case c.Err == nil:
		case errors.Is(c.Err, context.Canceled), mv.ctx.Err() != nil && errors.Is(c.Err, context.Cause(mv.ctx)):
			cancelErr = cmp.Or(cancelErr, c.Err)
		default:
			firstErr = cmp.Or(firstErr, c.Err)
		}
	}
	if err := cmp.Or(firstErr, cancelErr); err != nil {
		return err
	}
	if err := mv.acct.Check(); err != nil {
		return err
	}

	heap := make([]*shardStream, 0, len(shards))
	for i, c := range initChunks {
		if len(c.Ends) == 0 {
			continue
		}
		heap = append(heap, &shardStream{sn: shards[i], chunk: c})
	}
	for i := len(heap)/2 - 1; i >= 0; i-- {
		siftDown(heap, i)
	}

	for len(heap) > 0 {
		if err := mv.acct.Check(); err != nil {
			return err
		}
		top := heap[0]
		key := top.key()
		var val []byte
		if top.chunk.Lazy {
			var found bool
			var gerr error
			if err := top.sn.read(func(v snapshots.View) error {
				val, found, gerr = v.Get(key)
				return gerr
			}); err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("merged scan key disappeared from snapshot of shard %q", top.sn.id)
			}
		} else {
			val = top.value()
		}
		if err := fn(key, val); err != nil {
			return err
		}
		ok, err := top.advance(scanCtx, upper, getScanner)
		if err != nil {
			return err
		}
		if ok {
			siftDown(heap, 0)
		} else {
			last := len(heap) - 1
			heap[0] = heap[last]
			heap[last] = nil
			heap = heap[:last]
			if len(heap) > 0 {
				siftDown(heap, 0)
			}
		}
	}
	return nil
}

// SnapshotCursor returns a multi-shard ReadCursor that lazily opens per-shard
// cursors and closes them on Close or snapshot expiry.
func (mv *MultiView) SnapshotCursor() (txn.ReadCursor, error) {
	if err := mv.acct.Check(); err != nil {
		return nil, err
	}
	return &multiCursor{mv: mv, entries: map[*shardSnap]*shardCursorEntry{}}, nil
}

type multiCursor struct {
	mv      *MultiView
	mu      sync.Mutex
	closed  bool
	entries map[*shardSnap]*shardCursorEntry
}

func (mc *multiCursor) scannerFor(sn *shardSnap) (scanner, error) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	if mc.closed {
		return nil, errQueryEnded
	}
	if entry, ok := mc.entries[sn]; ok {
		if entry.closed {
			return nil, sn.err
		}
		return entry.c, nil
	}
	if sn.closed {
		return nil, sn.err
	}
	vc, err := sn.view.Cursor()
	if err != nil {
		return nil, err
	}
	entry := &shardCursorEntry{c: vc}
	sn.cursors = append(sn.cursors, entry)
	mc.entries[sn] = entry
	return vc, nil
}

func (mc *multiCursor) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return mc.mv.scanWith(lower, upper, fn, mc.scannerFor)
}

func (mc *multiCursor) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return mc.mv.scanReverseWith(lower, upper, fn, mc.scannerFor)
}

func (mc *multiCursor) Close() error {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	if mc.closed {
		return nil
	}
	mc.closed = true
	var errs []error
	for sn, entry := range mc.entries {
		sn.mu.Lock()
		if !entry.closed && entry.c != nil {
			errs = append(errs, entry.c.Close())
			entry.closed = true
		}
		sn.mu.Unlock()
	}
	mc.entries = nil
	return errors.Join(errs...)
}

type viewLeader struct {
	exec.Leader
	mv *MultiView
}

func (l viewLeader) SystemLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.LookupFunc {
	return l.mv.SystemLookup
}

func (l viewLeader) SystemShardLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.ShardLookupFunc {
	return l.mv.SystemShardLookup
}

func (l viewLeader) SystemJobsLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.JobsLookupFunc {
	return l.mv.SystemJobsLookup
}

// SystemLookup scans data keys of t across the owning shards without recording
// conflict reads.
func (mv *MultiView) SystemLookup(t *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
	switch {
	case t == nil:
		if err := mv.lookupGlobal(lower, upper, fn); err != nil {
			return err
		}
		return mv.lookupDataShards(lower, upper, fn, mv.router.Global().ID())
	case !t.HasTenant():
		return mv.lookupGlobal(lower, upper, fn)
	}
	return mv.lookupDataShards(lower, upper, fn, "")
}

// SystemShardLookup scans [lower, upper) on Global and each Data Shard,
// tagging each key with its shard ID.
func (mv *MultiView) SystemShardLookup(lower, upper []byte, fn func(shardID ids.ShardID, key, value []byte) error) error {
	global := mv.router.Global().ID()
	if err := mv.lookupGlobal(lower, upper, func(key, value []byte) error { return fn(global, key, value) }); err != nil {
		return err
	}
	return mv.lookupEachDataShard(lower, upper, global, func(id ids.ShardID) func(key, value []byte) error {
		return func(key, value []byte) error { return fn(id, key, value) }
	})
}

// systemJobsTargetShards returns the deduplicated shards that system.jobs
// scans in mode. ModeTenant requires a non-nil tenantShard and returns it
// alone. ModeNoTenant returns Meta and Global without touching Data Shards.
// ModeCrossTenant returns Meta, Global, and every Data Shard.
func systemJobsTargetShards(router Router, mode catalog.QueryMode, tenantShard Shard) ([]Shard, error) {
	var raw []Shard
	switch mode {
	case catalog.ModeTenant:
		if tenantShard == nil {
			return nil, fmt.Errorf("system.jobs mode %d requires a target tenant shard", mode)
		}
		return []Shard{tenantShard}, nil
	case catalog.ModeNoTenant:
		raw = []Shard{router.Meta(), router.Global()}
	case catalog.ModeCrossTenant:
		data := router.DataShards()
		raw = make([]Shard, 0, 2+len(data))
		raw = append(raw, router.Meta(), router.Global())
		raw = append(raw, data...)
	default:
		return nil, fmt.Errorf("unsupported query mode %d for system.jobs", mode)
	}
	out := make([]Shard, 0, len(raw))
	seen := make(map[ids.ShardID]bool, len(raw))
	for _, sh := range raw {
		if sh == nil {
			return nil, fmt.Errorf("system.jobs mode %d resolved a nil shard", mode)
		}
		id := sh.ID()
		if seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, sh)
	}
	return out, nil
}

// SystemJobsLookup exposes one consistent snapshot scan per shard selected by
// mode, each shard at most once: ModeTenant exposes only the single target
// Tenant Shard, ModeNoTenant exposes Meta and Global with zero Tenant Shard
// access, and ModeCrossTenant exposes Meta, Global, and every Tenant Shard.
func (mv *MultiView) SystemJobsLookup(mode catalog.QueryMode, fn func(shardID ids.ShardID, scan catalog.Scan) error) error {
	var tenantShard Shard
	if mode == catalog.ModeTenant {
		if len(mv.dataShards) != 1 || mv.dataShards[0] == nil {
			return fmt.Errorf("system.jobs mode 1 expected 1 open target tenant shard, got %d", len(mv.dataShards))
		}
		tenantShard = mv.dataShards[0].shard
	}
	targets, err := systemJobsTargetShards(mv.router, mode, tenantShard)
	if err != nil {
		return err
	}
	for _, sh := range targets {
		sn, ok := mv.byID[sh.ID()]
		if !ok || sn == nil {
			return fmt.Errorf("shard %q snapshot was not opened for system.jobs", sh.ID())
		}
		scan := func(lower, upper []byte, each func(key, value []byte) error) error {
			return mv.scanSingle(sn, lower, upper, each)
		}
		if err := fn(sn.id, scan); err != nil {
			return err
		}
	}
	return nil
}

func (mv *MultiView) lookupGlobal(lower, upper []byte, fn func(key, value []byte) error) error {
	if mv.global != nil {
		return mv.scanSingle(mv.global, lower, upper, fn)
	}
	return scanTempShard(mv.ctx, mv.acct, nil, mv.router.Global(), lower, upper, fn)
}

func (mv *MultiView) lookupDataShards(lower, upper []byte, fn func(key, value []byte) error, skip ids.ShardID) error {
	return mv.lookupEachDataShard(lower, upper, skip, func(ids.ShardID) func(key, value []byte) error { return fn })
}

func (mv *MultiView) lookupEachDataShard(lower, upper []byte, skip ids.ShardID, fnOf func(shardID ids.ShardID) func(key, value []byte) error) error {
	if len(mv.dataShards) == len(mv.router.DataShards()) {
		for _, sn := range mv.dataShards {
			if sn.id == skip {
				continue
			}
			if err := mv.scanSingle(sn, lower, upper, fnOf(sn.id)); err != nil {
				return err
			}
		}
		return nil
	}
	for _, sh := range mv.router.DataShards() {
		if sh.ID() == skip {
			continue
		}
		if sn, ok := mv.byID[sh.ID()]; ok {
			if err := mv.scanSingle(sn, lower, upper, fnOf(sh.ID())); err != nil {
				return err
			}
			continue
		}
		if err := scanTempShard(mv.ctx, mv.acct, nil, sh, lower, upper, fnOf(sh.ID())); err != nil {
			return err
		}
	}
	return nil
}

func scanTempShard(ctx context.Context, acct *account.Transaction, yield func(), sh Shard, lower, upper []byte, fn func(key, value []byte) error) error {
	var check func() error
	if acct != nil {
		check = acct.Check
		if err := check(); err != nil {
			return err
		}
		acct.Yield()
	}
	if yield != nil {
		yield()
	}
	sn, err := openTempShardSnapshot(ctx, sh)
	if err != nil {
		return err
	}
	defer sn.CloseView(errQueryEnded)
	return emitChunks(ctx, check, sn, lower, upper, func(s *shardSnap) (scanner, error) {
		return s.view, nil
	}, fn)
}

// readLSN is snapshots.ReadLSN for a ctx whose cancellation cause is an error
// of the query: it reports the cancellation of ctx as that cause.
func readLSN(ctx context.Context, j snapshots.Journal) (logentry.LSN, error) {
	lsn, err := snapshots.ReadLSN(ctx, j)
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return 0, context.Cause(ctx)
	}
	return lsn, err
}

func openTempShardSnapshot(ctx context.Context, sh Shard) (*shardSnap, error) {
	lsn, err := readLSN(ctx, sh.Journal())
	if err != nil {
		return nil, err
	}
	select {
	case <-sh.Storage().Wait(lsn):
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if _, err := sh.Storage().Applied(); err != nil {
		return nil, snapshots.StateStopped()
	}
	view, err := sh.Storage().View()
	if err != nil {
		return nil, snapshots.StateStopped()
	}
	return &shardSnap{shard: sh, view: view, catVer: view.CatalogVersion(), taken: sh.LeaderTime(), takenMono: sh.MonoNow()}, nil
}

// SystemShardLookupFunc builds a sysview.ShardLookupFunc reading tn's local
// shard via localLook and all other shards via temporary snapshots. yield,
// when non-nil, releases any held heavy-statement seat before waiting on a
// remote shard's snapshot.
func SystemShardLookupFunc(router Router, ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.ShardLookupFunc {
	localID := router.Global().ID()
	if id, ok := tn.Get(); ok {
		if sh, err := router.ShardForTenant(tn.TypeID(), id); err == nil {
			localID = sh.ID()
		}
	}
	return func(lower, upper []byte, fn func(shardID ids.ShardID, key, value []byte) error) error {
		seen := map[ids.ShardID]bool{}
		for _, sh := range append([]Shard{router.Global()}, router.DataShards()...) {
			id := sh.ID()
			if seen[id] {
				continue
			}
			seen[id] = true
			each := func(key, value []byte) error { return fn(id, key, value) }
			if id == localID {
				if err := localLook(lower, upper, each); err != nil {
					return err
				}
				continue
			}
			if err := scanTempShard(ctx, nil, yield, sh, lower, upper, each); err != nil {
				return err
			}
		}
		return nil
	}
}

func withTempShardScan(ctx context.Context, yield func(), sh Shard, fn func(scan catalog.Scan) error) error {
	if yield != nil {
		yield()
	}
	sn, err := openTempShardSnapshot(ctx, sh)
	if err != nil {
		return err
	}
	defer sn.CloseView(errQueryEnded)
	return fn(func(lower, upper []byte, each func(key, value []byte) error) error {
		return emitChunks(ctx, nil, sn, lower, upper, func(s *shardSnap) (scanner, error) {
			return s.view, nil
		}, each)
	})
}

// SystemJobsLookupFunc builds a sysview.JobsLookupFunc for single-shard or
// tenant-local query execution: ModeTenant exposes only localLook on the
// target Tenant Shard, ModeNoTenant exposes Meta and Global with zero Tenant
// Shard scans, and ModeCrossTenant exposes Meta, Global, and all Data Shards.
// Each remote shard opens at most one temporary snapshot so scans and point
// reads on that shard share one consistent view. yield, when non-nil, releases
// any held heavy-statement seat before waiting on a remote shard's snapshot.
func SystemJobsLookupFunc(router Router, ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.JobsLookupFunc {
	localShard := router.Global()
	if id, ok := tn.Get(); ok {
		if sh, err := router.ShardForTenant(tn.TypeID(), id); err == nil {
			localShard = sh
		}
	}
	return func(mode catalog.QueryMode, fn func(shardID ids.ShardID, scan catalog.Scan) error) error {
		targets, err := systemJobsTargetShards(router, mode, localShard)
		if err != nil {
			return err
		}
		localID := localShard.ID()
		for _, sh := range targets {
			id := sh.ID()
			if id == localID {
				if err := fn(id, localLook); err != nil {
					return err
				}
				continue
			}
			if err := withTempShardScan(ctx, yield, sh, func(scan catalog.Scan) error {
				return fn(id, scan)
			}); err != nil {
				return err
			}
		}
		return nil
	}
}

// SystemLookupFunc builds a sysview.LookupFunc aggregating table sizes across
// relevant shards without recording conflict reads. yield, when non-nil,
// releases any held heavy-statement seat before waiting on a remote shard's
// snapshot.
func SystemLookupFunc(router Router, ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.LookupFunc {
	localID := router.Global().ID()
	if id, ok := tn.Get(); ok {
		if sh, err := router.ShardForTenant(tn.TypeID(), id); err == nil {
			localID = sh.ID()
		}
	}
	return func(t *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
		var targets []Shard
		switch {
		case t == nil:
			targets = append([]Shard{router.Global()}, router.DataShards()...)
		case !t.HasTenant():
			targets = []Shard{router.Global()}
		default:
			targets = router.DataShards()
		}
		seen := map[ids.ShardID]bool{}
		for _, sh := range targets {
			if seen[sh.ID()] {
				continue
			}
			seen[sh.ID()] = true
			if sh.ID() == localID {
				if err := localLook(lower, upper, fn); err != nil {
					return err
				}
				continue
			}
			if err := scanTempShard(ctx, nil, yield, sh, lower, upper, fn); err != nil {
				return err
			}
		}
		return nil
	}
}
