package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func (mv *MultiView) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.Scan(nil, lower, upper, fn)
}

func (mv *MultiView) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.ScanReverse(nil, lower, upper, fn)
}

func (mv *MultiView) RecordReadRange(catalog.ReadSource, []byte, []byte) error { return nil }

func (mv *MultiView) RecordReadKey(catalog.ReadSource, []byte) error { return nil }

func (mv *MultiView) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}

func (mv *MultiView) RemainingReadRecord() int64 { return math.MaxInt64 }

func (mv *MultiView) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.scanWith(lower, upper, fn, func(sn *shardSnap) (scanner, error) {
		return sn.view, nil
	})
}

func (mv *MultiView) ScanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.scanReverseWith(lower, upper, fn, func(sn *shardSnap) (reverseScanner, error) {
		return sn.view, nil
	})
}

func (mv *MultiView) scanWith(lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (scanner, error)) error {
	if err := mv.acct.Check(); err != nil {
		return err
	}
	kind, ok := keys.KindOf(lower)
	if !ok || isMetaKind(kind) {
		return mv.scanSingleWith(mv.meta, lower, upper, fn, getScanner)
	}
	if isStreamKind(kind) {
		shards, err := mv.streamShards(kind, lower, upper)
		if err != nil {
			return err
		}
		return mv.scanMerged(shards, lower, upper, fn, getScanner)
	}
	// The fence of one tenant is on its Data Shard, and the fences of many
	// tenants are on the Data Shards.
	if kind == keys.TenantFence {
		if kt, single := singleTenantRange(kind, lower, upper, 0); single {
			sn, err := mv.viewShard(kt)
			if err != nil || sn == nil {
				return err
			}
			return mv.scanSingleWith(sn, lower, upper, fn, getScanner)
		}
		return mv.scanMerged(mv.dataShards, lower, upper, fn, getScanner)
	}
	if isOutboxKind(kind) {
		shards, err := mv.outboxShards(kind, lower, upper)
		if err != nil {
			return err
		}
		return mv.scanMerged(shards, lower, upper, fn, getScanner)
	}
	if !isTableDataKind(kind) {
		if mv.global != nil {
			return mv.scanSingleWith(mv.global, lower, upper, fn, getScanner)
		}
		return mv.scanSingleWith(mv.meta, lower, upper, fn, getScanner)
	}
	_, group, ok := keyspace.GroupID(lower)
	tableID := ids.ObjectID(group)
	if !ok {
		return fmt.Errorf("cannot route scan range for kind %s", kind.Name())
	}
	typ, err := mv.tenantType(tableID)
	if err != nil {
		return err
	}
	if typ == 0 {
		sn, err := mv.noTenantShard(kind, tableID)
		if err != nil {
			return err
		}
		return mv.scanSingleWith(sn, lower, upper, fn, getScanner)
	}
	if kt, single := singleTenantRange(kind, lower, upper, typ); single {
		sn, err := mv.viewShard(kt)
		if err != nil || sn == nil {
			return err
		}
		return mv.scanSingleWith(sn, lower, upper, fn, getScanner)
	}
	return mv.scanMerged(mv.dataShards, lower, upper, fn, getScanner)
}

func (mv *MultiView) scanSingle(sn *shardSnap, lower, upper []byte, fn func(key, value []byte) error) error {
	return mv.scanSingleWith(sn, lower, upper, fn, func(s *shardSnap) (scanner, error) {
		return s.view, nil
	})
}

func (mv *MultiView) scanReverseWith(lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (reverseScanner, error)) error {
	if err := mv.acct.Check(); err != nil {
		return err
	}
	kind, ok := keys.KindOf(lower)
	if !ok || isMetaKind(kind) {
		return mv.scanSingleReverseWith(mv.meta, lower, upper, fn, getScanner)
	}
	if isStreamKind(kind) {
		shards, err := mv.streamShards(kind, lower, upper)
		if err != nil {
			return err
		}
		if len(shards) != 1 {
			return fmt.Errorf("reverse scan across %d shards is unsupported", len(shards))
		}
		return mv.scanSingleReverseWith(shards[0], lower, upper, fn, getScanner)
	}
	// The fence of one tenant is on its Data Shard, and the fences of many
	// tenants are on the Data Shards.
	if kind == keys.TenantFence {
		if kt, single := singleTenantRange(kind, lower, upper, 0); single {
			sn, err := mv.viewShard(kt)
			if err != nil || sn == nil {
				return err
			}
			return mv.scanSingleReverseWith(sn, lower, upper, fn, getScanner)
		}
		if len(mv.dataShards) == 1 {
			return mv.scanSingleReverseWith(mv.dataShards[0], lower, upper, fn, getScanner)
		}
		return fmt.Errorf("reverse scan across %d data shards is unsupported", len(mv.dataShards))
	}
	if isOutboxKind(kind) {
		shards, err := mv.outboxShards(kind, lower, upper)
		switch {
		case err != nil:
			return err
		case len(shards) == 0:
			return nil
		case len(shards) != 1:
			return fmt.Errorf("reverse scan of the keys of EMIT ASYNC INTO across %d shards is unsupported", len(shards))
		}
		return mv.scanSingleReverseWith(shards[0], lower, upper, fn, getScanner)
	}
	if !isTableDataKind(kind) {
		if mv.global != nil {
			return mv.scanSingleReverseWith(mv.global, lower, upper, fn, getScanner)
		}
		return mv.scanSingleReverseWith(mv.meta, lower, upper, fn, getScanner)
	}
	_, group, ok := keyspace.GroupID(lower)
	tableID := ids.ObjectID(group)
	if !ok {
		return fmt.Errorf("cannot route reverse scan range for kind %s", kind.Name())
	}
	typ, err := mv.tenantType(tableID)
	if err != nil {
		return err
	}
	if typ == 0 {
		sn, err := mv.noTenantShard(kind, tableID)
		if err != nil {
			return err
		}
		return mv.scanSingleReverseWith(sn, lower, upper, fn, getScanner)
	}
	if kt, single := singleTenantRange(kind, lower, upper, typ); single {
		sn, err := mv.viewShard(kt)
		if err != nil || sn == nil {
			return err
		}
		return mv.scanSingleReverseWith(sn, lower, upper, fn, getScanner)
	}
	if len(mv.dataShards) == 1 {
		return mv.scanSingleReverseWith(mv.dataShards[0], lower, upper, fn, getScanner)
	}
	return fmt.Errorf("reverse scan across %d data shards is unsupported", len(mv.dataShards))
}

func (mv *MultiView) scanSingleReverseWith(sn *shardSnap, lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (reverseScanner, error)) error {
	for {
		if err := mv.acct.Check(); err != nil {
			return err
		}
		chunk, more, err := scanReverseChunkFromSnap(mv.ctx, sn, lower, upper, getScanner)
		if err != nil {
			return err
		}
		var lastKey []byte
		start := 0
		for i := 0; i < len(chunk.ends); i += 2 {
			key := chunk.buf[start:chunk.ends[i]:chunk.ends[i]]
			val := chunk.buf[chunk.ends[i]:chunk.ends[i+1]:chunk.ends[i+1]]
			start = chunk.ends[i+1]
			lastKey = key
			if err := fn(key, val); err != nil {
				return err
			}
		}
		if !more {
			return nil
		}
		upper = lastKey
	}
}

func scanReverseChunkFromSnap(ctx context.Context, sn *shardSnap, lower, upper []byte, getScanner func(*shardSnap) (reverseScanner, error)) (scanChunk, bool, error) {
	var chunk scanChunk
	var more bool
	err := sn.read(func(View) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		sc, err := getScanner(sn)
		if err != nil {
			return err
		}
		err = sc.ScanReverse(lower, upper, func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(chunk.ends) > 0 && (len(chunk.ends) == 2*queryChunkKeys || len(chunk.buf)+len(key)+len(value) > queryChunkBytes) {
				more = true
				return errChunkFull
			}
			chunk.buf = append(chunk.buf, key...)
			chunk.ends = append(chunk.ends, len(chunk.buf))
			chunk.buf = append(chunk.buf, value...)
			chunk.ends = append(chunk.ends, len(chunk.buf))
			return nil
		})
		if errors.Is(err, errChunkFull) {
			return nil
		}
		return err
	})
	return chunk, more, err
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
		chunk, err := scanChunkFromSnap(ctx, sn, lower, upper, false, getScanner)
		if err != nil {
			return err
		}
		start := 0
		for i := 0; i < len(chunk.ends); i += 2 {
			key := chunk.buf[start:chunk.ends[i]:chunk.ends[i]]
			val := chunk.buf[chunk.ends[i]:chunk.ends[i+1]:chunk.ends[i+1]]
			start = chunk.ends[i+1]
			if err := fn(key, val); err != nil {
				return err
			}
		}
		if chunk.next == nil {
			return nil
		}
		lower = chunk.next
	}
}

type scanChunk struct {
	buf  []byte
	ends []int
	next []byte
	lazy bool
	err  error
}

// scanChunkFromSnap reads up to queryChunkKeys keys and queryChunkBytes bytes
// from sn in [lower, upper). When deferLarge is true and the first key+value
// exceeds queryChunkBytes, only the key is buffered (chunk.lazy = true) so
// multi-shard merge heaps do not retain multiple large values simultaneously;
// the value is loaded on demand when that key reaches the head of the merge.
func scanChunkFromSnap(ctx context.Context, sn *shardSnap, lower, upper []byte, deferLarge bool, getScanner func(*shardSnap) (scanner, error)) (scanChunk, error) {
	var chunk scanChunk
	err := sn.read(func(View) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		sc, err := getScanner(sn)
		if err != nil {
			return err
		}
		err = sc.Scan(lower, upper, func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(chunk.ends) > 0 && (len(chunk.ends) == 2*queryChunkKeys || chunk.lazy || len(chunk.buf)+len(key)+len(value) > queryChunkBytes) {
				chunk.next = append([]byte(nil), key...)
				return errChunkFull
			}
			if deferLarge && len(key)+len(value) > queryChunkBytes {
				chunk.buf = append(chunk.buf, key...)
				chunk.ends = append(chunk.ends, len(chunk.buf), len(chunk.buf))
				chunk.lazy = true
				return nil
			}
			chunk.buf = append(chunk.buf, key...)
			chunk.ends = append(chunk.ends, len(chunk.buf))
			chunk.buf = append(chunk.buf, value...)
			chunk.ends = append(chunk.ends, len(chunk.buf))
			return nil
		})
		if errors.Is(err, errChunkFull) {
			return nil
		}
		return err
	})
	return chunk, err
}

// shardStream is one shard's cursor in the k-way key-ordered merge heap.
type shardStream struct {
	sn    *shardSnap
	chunk scanChunk
	idx   int
	start int
}

func (s *shardStream) key() []byte {
	return s.chunk.buf[s.start:s.chunk.ends[s.idx]:s.chunk.ends[s.idx]]
}

func (s *shardStream) value() []byte {
	return s.chunk.buf[s.chunk.ends[s.idx]:s.chunk.ends[s.idx+1]:s.chunk.ends[s.idx+1]]
}

func (s *shardStream) advance(ctx context.Context, upper []byte, getScanner func(*shardSnap) (scanner, error)) (bool, error) {
	s.start = s.chunk.ends[s.idx+1]
	s.idx += 2
	if s.idx < len(s.chunk.ends) {
		return true, nil
	}
	next := s.chunk.next
	s.chunk = scanChunk{}
	if next == nil {
		return false, nil
	}
	for next != nil {
		chunk, err := scanChunkFromSnap(ctx, s.sn, next, upper, true, getScanner)
		if err != nil {
			return false, err
		}
		if len(chunk.ends) > 0 {
			s.chunk, s.idx, s.start = chunk, 0, 0
			return true, nil
		}
		next = chunk.next
	}
	return false, nil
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

// scanMerged fetches the initial bounded chunk from each shard in parallel and
// merges results in exact key order via a binary min-heap in O(N log S),
// refilling each shard on demand so at most one chunk per shard is live and
// large values (> queryChunkBytes) are materialized only at the merge head.
func (mv *MultiView) scanMerged(shards []*shardSnap, lower, upper []byte, fn func(key, value []byte) error, getScanner func(*shardSnap) (scanner, error)) error {
	if len(shards) == 0 {
		return nil
	}
	if len(shards) == 1 {
		return mv.scanSingleWith(shards[0], lower, upper, fn, getScanner)
	}

	scanCtx, cancelScan := context.WithCancel(mv.ctx)
	defer cancelScan()

	initChunks := make([]scanChunk, len(shards))
	background.ForkJoin(len(shards), func(i int) {
		chunk, err := scanChunkFromSnap(scanCtx, shards[i], lower, upper, true, getScanner)
		if err != nil {
			chunk.err = err
			cancelScan()
		}
		initChunks[i] = chunk
	})

	heap := make([]*shardStream, 0, len(shards))
	for i, chunk := range initChunks {
		if err := mv.acct.Check(); err != nil {
			return err
		}
		if chunk.err != nil {
			if aerr := mv.acct.Check(); aerr != nil {
				return aerr
			}
			return chunk.err
		}
		if len(chunk.ends) == 0 {
			continue
		}
		heap = append(heap, &shardStream{sn: shards[i], chunk: chunk})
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
		if top.chunk.lazy {
			var found bool
			var gerr error
			if err := top.sn.read(func(v View) error {
				val, found, gerr = v.Get(key)
				return gerr
			}); err != nil {
				if aerr := mv.acct.Check(); aerr != nil {
					return aerr
				}
				return err
			}
			if !found {
				return fmt.Errorf("merged scan key disappeared from snapshot of shard %q", top.sn.id)
			}
		} else {
			val = top.value()
		}
		if err := fn(key, val); err != nil {
			if aerr := mv.acct.Check(); aerr != nil {
				return aerr
			}
			return err
		}
		ok, err := top.advance(scanCtx, upper, getScanner)
		if err != nil {
			if aerr := mv.acct.Check(); aerr != nil {
				return aerr
			}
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

// Cursor returns a multi-shard ReadCursor that lazily opens per-shard cursors
// on demand and closes all of them on Close or snapshot expiry.
func (mv *MultiView) Cursor() (txn.ReadCursor, error) {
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
	return mc.mv.scanReverseWith(lower, upper, fn, func(sn *shardSnap) (reverseScanner, error) {
		sc, err := mc.scannerFor(sn)
		if err != nil {
			return nil, err
		}
		return sc.(reverseScanner), nil
	})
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

// SystemLookup scans the data keys of t across the owning shards ("global"
// for the tables without a tenant column, "shard_1".."shard_8" for TENANT
// KEY tables), or of the events of the Streams on every shard for a nil t,
// without recording conflict reads. The views of the namespace system that
// read every shard read through it: the views of totals of a Query without
// a tenant.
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

// SystemShardLookup scans [lower, upper) on the Global Shard and then on
// each Data Shard, without recording conflict reads, and passes each key
// with the ID of its shard. It is the sysview.ShardLookupFunc of the views
// that read the keys that each shard holds under the same bytes.
func (mv *MultiView) SystemShardLookup(lower, upper []byte, fn func(shardID ids.ShardID, key, value []byte) error) error {
	global := mv.router.Global().ID()
	if err := mv.lookupGlobal(lower, upper, func(key, value []byte) error { return fn(global, key, value) }); err != nil {
		return err
	}
	return mv.lookupEachDataShard(lower, upper, global, func(id ids.ShardID) func(key, value []byte) error {
		return func(key, value []byte) error { return fn(id, key, value) }
	})
}

// lookupGlobal scans [lower, upper) on the Global Shard, as SystemLookup
// does.
func (mv *MultiView) lookupGlobal(lower, upper []byte, fn func(key, value []byte) error) error {
	if mv.global != nil {
		return mv.scanSingle(mv.global, lower, upper, fn)
	}
	return scanTempShard(mv.ctx, mv.acct, mv.router.Global(), lower, upper, fn)
}

// lookupDataShards scans [lower, upper) on each Data Shard but the shard
// skip, one after another, as SystemLookup does.
func (mv *MultiView) lookupDataShards(lower, upper []byte, fn func(key, value []byte) error, skip ids.ShardID) error {
	return mv.lookupEachDataShard(lower, upper, skip, func(ids.ShardID) func(key, value []byte) error { return fn })
}

// lookupEachDataShard scans [lower, upper) on each Data Shard but the shard
// skip, one after another, with the function that fnOf returns for the ID
// of the shard.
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
		if err := scanTempShard(mv.ctx, mv.acct, sh, lower, upper, fnOf(sh.ID())); err != nil {
			return err
		}
	}
	return nil
}

func scanTempShard(ctx context.Context, acct *account.Transaction, sh Shard, lower, upper []byte, fn func(key, value []byte) error) error {
	var check func() error
	if acct != nil {
		check = acct.Check
		if err := check(); err != nil {
			return err
		}
	}
	sn, err := openTempShardSnapshot(ctx, sh)
	if err != nil {
		return err
	}
	defer sn.closeView(errQueryEnded)
	return emitChunks(ctx, check, sn, lower, upper, func(s *shardSnap) (scanner, error) {
		return s.view, nil
	}, fn)
}

func openTempShardSnapshot(ctx context.Context, sh Shard) (*shardSnap, error) {
	lsn, err := readLSN(ctx, sh.Journal())
	if err != nil {
		return nil, err
	}
	select {
	case <-sh.Storage().Wait(lsn):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if _, err := sh.Storage().Applied(); err != nil {
		return nil, stateStopped()
	}
	view, err := sh.Storage().View()
	if err != nil {
		return nil, stateStopped()
	}
	return &shardSnap{shard: sh, view: view, taken: sh.LeaderTime()}, nil
}

// systemShardLookup returns a sysview.ShardLookupFunc for single-shard
// transactions and queries: it reads the shard of the tenant tn, or the
// Global Shard for no tenant, with localLook, and each other shard from a
// snapshot of its own.
func (p *Processor) systemShardLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan) sysview.ShardLookupFunc {
	localID := p.router.Global().ID()
	if id, ok := tn.Get(); ok {
		if sh, err := p.router.ShardForTenant(tn.TypeID(), id); err == nil {
			localID = sh.ID()
		}
	}
	return func(lower, upper []byte, fn func(shardID ids.ShardID, key, value []byte) error) error {
		seen := map[ids.ShardID]bool{}
		for _, sh := range append([]Shard{p.router.Global()}, p.router.DataShards()...) {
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
			if err := scanTempShard(ctx, nil, sh, lower, upper, each); err != nil {
				return err
			}
		}
		return nil
	}
}

// systemLookup returns a sysview.LookupFunc for single-shard transactions and
// queries so system.tables aggregates table sizes across all relevant shards
// without recording conflict reads.
func (p *Processor) systemLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan) sysview.LookupFunc {
	localID := p.router.Global().ID()
	if id, ok := tn.Get(); ok {
		if sh, err := p.router.ShardForTenant(tn.TypeID(), id); err == nil {
			localID = sh.ID()
		}
	}
	return func(t *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
		var targets []Shard
		switch {
		case t == nil:
			targets = append([]Shard{p.router.Global()}, p.router.DataShards()...)
		case !t.HasTenant():
			targets = []Shard{p.router.Global()}
		default:
			targets = p.router.DataShards()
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
			if err := scanTempShard(ctx, nil, sh, lower, upper, fn); err != nil {
				return err
			}
		}
		return nil
	}
}
