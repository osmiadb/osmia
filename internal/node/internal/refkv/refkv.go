// Package refkv maintains the node-local projection of the Global Shard's
// catalog and SHARED tables.
//
// Invariants:
//   - The projection store holds the catalog keys, the data keys of every
//     SHARED table, and a 32-byte Root record storing lastRef, published LSN,
//     catalog version, and total SHARED data bytes.
//   - Each ApplyEntry call must receive LSN == root.published + 1; apply writes
//     the batch and updates the projection root before recording the entry's
//     SHARED table and catalog descriptor/name (0x08/0x09) write ranges in the
//     history and waking waiters while holding mu, so no reader of
//     PublishedLSN, View, Root, SharedData, or Wait observes the new LSN before
//     the history records its writes, and Publish runs before the Global Shard
//     State Machine applies the entry so waiters on the Global Shard observe
//     the projection at least at that LSN.
//   - An entry that touches neither catalog nor SHARED table data advances only
//     the in-memory published LSN and catalog version without writing a batch.
//   - Rebuild replaces the store from a GlobalState snapshot, flushes the
//     store once bytes written since the last flush reach the memtable size
//     (capped by the Pool memtable limit when set) so bulk loads stay bounded
//     without waiting inside kv.Store.Write, and resets the write history floor
//     before publishing when resetHistory is true. The first batch clears the
//     root before any partial flush runs, so an interrupted rebuild is rebuilt
//     by the next Open.
//   - CommitShared holds a tenant RefTicket across catch-up, history conflict
//     checking, and commit until the shard applies the committed entry.
package refkv

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commithistory"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// Dir holds the projection of the SHARED tables in the data directory.
const Dir = "ref_kv"

// DefaultMaxSharedDataBytes is the default limit on the data bytes of SHARED
// tables across the instance.
const DefaultMaxSharedDataBytes = 1 << 30

// batchBytes is the batch flush threshold during Rebuild.
const batchBytes = 4 << 20

// rootBytes is the encoded byte size of Root.
const rootBytes = 32

var errStop = errors.New("stop the scan")

// Store is the projection of the Global Shard's catalog and SHARED tables.
type Store struct {
	store   *kv.EngineStore
	pool    *kv.Pool
	history *commithistory.CommitHistory
	mem     *memlimit.Account

	// shared holds the IDs of SHARED tables at the projection's catalog.
	// Accessed only during Open, Rebuild, and Global Shard Apply.
	shared map[ids.ObjectID]struct{}

	// hooks holds test-only hooks (zero bytes in release builds).
	hooks faultHooks

	// mu guards root, leaderTime, waits, closed, and writes to store so views
	// observe keys matching the published LSN.
	mu         sync.Mutex
	root       Root
	leaderTime time.Time
	waits      []waiter
	closed     bool
}

// Root is the published state summary of a Store.
type Root struct {
	LastRef   logentry.LSN
	Published logentry.LSN
	Catalog   logentry.LSN
	Bytes     int64
}

// Encode serializes r into rootBytes big-endian bytes.
func (r Root) Encode() []byte {
	b := make([]byte, 0, rootBytes)
	b = binary.BigEndian.AppendUint64(b, uint64(r.LastRef))
	b = binary.BigEndian.AppendUint64(b, uint64(r.Published))
	b = binary.BigEndian.AppendUint64(b, uint64(r.Catalog))
	return binary.BigEndian.AppendUint64(b, uint64(r.Bytes))
}

// DecodeRoot decodes bytes produced by Root.Encode. ok is false for any other
// byte slice, including an empty marker left by an interrupted rebuild.
func DecodeRoot(b []byte) (r Root, ok bool) {
	if len(b) != rootBytes {
		return Root{}, false
	}
	r.LastRef = logentry.LSN(binary.BigEndian.Uint64(b[0:]))
	r.Published = logentry.LSN(binary.BigEndian.Uint64(b[8:]))
	r.Catalog = logentry.LSN(binary.BigEndian.Uint64(b[16:]))
	r.Bytes = int64(binary.BigEndian.Uint64(b[24:]))
	return r, true
}

type waiter struct {
	lsn  logentry.LSN
	done chan struct{}
}

// GlobalState is the Global Shard state snapshot read by Open and Rebuild.
type GlobalState interface {
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	LSN() logentry.LSN
	CatalogVersion() logentry.LSN
	LeaderTime() time.Time
}

// Open opens the projection in dir on fsys and aligns it with global,
// rebuilding if the stored Root does not match global's LSN and catalog
// version. Ownership of mem transfers to Store (or is closed on failure).
func Open(fsys vfs.FS, dir string, opts kv.Options, global GlobalState, mem *memlimit.Account) (*Store, error) {
	opts.Group = keyspace.Group
	store, err := kv.Open(fsys, dir, opts)
	if err != nil {
		mem.Close()
		return nil, fmt.Errorf("open the projection of the SHARED tables in %s: %w", dir, err)
	}
	r := &Store{store: store, pool: opts.Pool, mem: mem}
	rec, err := store.Applied()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("read the root of the projection of the SHARED tables: %w", err), r.Close())
	}
	root, ok := DecodeRoot(rec)
	if ok && root.Published == global.LSN() && root.Catalog == global.CatalogVersion() {
		r.root = root
		r.leaderTime = global.LeaderTime()
		r.history = commithistory.NewCommitHistory(root.Published)
		r.history.Reserve(mem)
		if err := r.loadShared(); err != nil {
			return nil, errors.Join(err, r.Close())
		}
		return r, nil
	}
	r.history = commithistory.NewCommitHistory(global.LSN())
	r.history.Reserve(mem)
	if err := r.Rebuild(global, false); err != nil {
		return nil, errors.Join(err, r.Close())
	}
	return r, nil
}

// Root returns the last published Root snapshot.
func (s *Store) Root() Root {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.root
}

// History returns the projection's SHARED table write history.
func (s *Store) History() *commithistory.CommitHistory {
	return s.history
}

// Scan iterates over keys in [lower, upper) in the underlying KV store.
func (s *Store) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.store.Scan(lower, upper, fn)
}

// Batches returns the written and durable batch counts of the underlying KV store.
func (s *Store) Batches() (written, durable uint64) { return s.store.Batches() }

// StepBytesMax returns the most bytes that a step of the projection store
// may write on its current levels.
func (s *Store) StepBytesMax() int64 { return s.store.StepBytesMax() }

// TableStats returns the storage-engine statistics of the projection store.
func (s *Store) TableStats() (kv.EngineStats, error) { return s.store.Stats() }

func (s *Store) loadShared() error {
	shared := map[ids.ObjectID]struct{}{}
	err := catalog.Scan(s.store.Scan).SharedTables(func(id catalog.ObjectID) error {
		shared[id] = struct{}{}
		return nil
	})
	if err != nil {
		return fmt.Errorf("read the SHARED tables of the projection: %w", err)
	}
	s.shared = shared
	return nil
}

// rebuildFlushBytes returns the threshold of bytes written during Rebuild
// after which Rebuild calls s.store.Flush.
func (s *Store) rebuildFlushBytes() int {
	limit := storagefixed.MemtableSize
	if s.pool != nil {
		if pl := s.pool.Stats().MemtableLimit; pl > 0 && pl < limit {
			limit = pl
		}
	}
	return int(max(limit, 1))
}

// Rebuild replaces the projection with the catalog and SHARED tables of v.
// When resetHistory is true, the write history floor resets to v.LSN() before
// publishing. Rebuild flushes the underlying store whenever bytes written since
// the last flush reach the memtable size (capped by the Pool memtable limit
// when set). An interrupted rebuild clears the root before any partial flush
// so the next Open rebuilds.
func (s *Store) Rebuild(v GlobalState, resetHistory bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b kv.Batch
	empty, err := s.empty()
	if err != nil {
		return fmt.Errorf("rebuild the projection of the SHARED tables at LSN %d: %w", v.LSN(), err)
	}
	if !empty {
		b.DeleteRange([]byte{0}, nil)
		b.SetApplied(nil)
	}
	flushAt := s.rebuildFlushBytes()
	batchLimit := min(batchBytes, flushAt)
	size, sinceFlush := 0, 0
	write := func() error {
		written := size
		if err := s.store.Write(&b); err != nil {
			return fmt.Errorf("rebuild the projection of the SHARED tables at LSN %d: %w", v.LSN(), err)
		}
		b, size = kv.Batch{}, 0
		sinceFlush += written
		if sinceFlush >= flushAt {
			if err := s.store.Flush(); err != nil {
				return fmt.Errorf("rebuild the projection of the SHARED tables at LSN %d: %w", v.LSN(), err)
			}
			sinceFlush = 0
		}
		return nil
	}
	put := func(key, value []byte) error {
		b.Set(key, value)
		size += len(key) + len(value)
		if size >= batchLimit {
			return write()
		}
		return nil
	}
	for _, k := range keys.Kinds() {
		if !k.Catalog() {
			continue
		}
		if err := v.Scan(k.Tag(), k.End(), put); err != nil {
			return fmt.Errorf("rebuild the projection of the SHARED tables at LSN %d: %w", v.LSN(), err)
		}
	}
	shared := map[ids.ObjectID]struct{}{}
	var total int64
	err = catalog.Scan(v.Scan).SharedTables(func(id catalog.ObjectID) error {
		shared[id] = struct{}{}
		for _, span := range catalog.SharedSpans(id) {
			err := v.Scan(span.Start, span.End, func(key, value []byte) error {
				total += int64(len(key) + len(value))
				return put(key, value)
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("rebuild the projection of the SHARED tables at LSN %d: %w", v.LSN(), err)
	}
	root := Root{LastRef: v.LSN(), Published: v.LSN(), Catalog: v.CatalogVersion(), Bytes: total}
	b.SetApplied(root.Encode())
	if err := write(); err != nil {
		return err
	}
	s.shared = shared
	if lt := v.LeaderTime(); lt.After(s.leaderTime) {
		s.leaderTime = lt
	}
	if resetHistory {
		s.history.ResetFloor(v.LSN())
	}
	s.publish(root, nil)
	return nil
}

func (s *Store) empty() (bool, error) {
	err := s.store.Scan([]byte{0}, nil, func(_, _ []byte) error { return errStop })
	if errors.Is(err, errStop) {
		return false, nil
	}
	return err == nil, err
}

func refCatalogWatchKind(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && (k == keys.Descriptor || k == keys.Name)
}

func overlapsRefCatalogWatchKind(lower, upper []byte) bool {
	for _, k := range [2]keys.Kind{keys.Descriptor, keys.Name} {
		if bytes.Compare(lower, k.End()) < 0 && (upper == nil || bytes.Compare(k.Tag(), upper) < 0) {
			return true
		}
	}
	return false
}

// change describes the projection mutations and SHARED write ranges of one
// Global Shard entry.
type change struct {
	mutations []logentry.Mutation
	writes    []commitrequest.Range
	catalog   bool
}

// changeOf extracts the catalog and SHARED-table changes of e. Tables already
// in s.shared or newly defined as SHARED by e are included so deletions of a
// dropped table's data are projected.
func (s *Store) changeOf(e logentry.Entry) (change, error) {
	var c change
	var added map[ids.ObjectID]struct{}
	for _, m := range e.Mutations {
		put, ok := m.(logentry.TablePut)
		if !ok || !logentry.ChangesCatalog(m) {
			continue
		}
		kind, group, ok := keyspace.GroupID(put.Key)
		if !ok || kind != keys.Descriptor {
			continue
		}
		var found bool
		err := catalog.Scan(func(_, _ []byte, fn func(key, value []byte) error) error {
			return fn(put.Key, put.Value)
		}).SharedTables(func(catalog.ObjectID) error {
			found = true
			return nil
		})
		if err != nil {
			return change{}, err
		}
		if found {
			if added == nil {
				added = map[ids.ObjectID]struct{}{}
			}
			added[ids.ObjectID(group)] = struct{}{}
		}
	}
	shared := func(key []byte) bool {
		kind, group, ok := keyspace.GroupID(key)
		if !ok || !catalog.IsRowDataKind(kind) {
			return false
		}
		id := ids.ObjectID(group)
		_, in := s.shared[id]
		_, add := added[id]
		return in || add
	}
	for _, m := range e.Mutations {
		if logentry.ChangesCatalog(m) {
			c.mutations = append(c.mutations, m)
			c.catalog = true
			switch m := m.(type) {
			case logentry.TablePut:
				if refCatalogWatchKind(m.Key) {
					c.writes = append(c.writes, commitrequest.Point(m.Key))
				}
			case logentry.TableDelete:
				if refCatalogWatchKind(m.Key) {
					c.writes = append(c.writes, commitrequest.Point(m.Key))
				}
			case logentry.TableDeleteRange:
				if overlapsRefCatalogWatchKind(m.Lower, m.Upper) {
					c.writes = append(c.writes, commitrequest.Range{Lower: bytes.Clone(m.Lower), Upper: bytes.Clone(m.Upper)})
				}
			}
			continue
		}
		switch m := m.(type) {
		case logentry.TablePut:
			if shared(m.Key) {
				c.mutations = append(c.mutations, m)
				c.writes = append(c.writes, commitrequest.Point(m.Key))
			}
		case logentry.TableDelete:
			if shared(m.Key) {
				c.mutations = append(c.mutations, m)
				c.writes = append(c.writes, commitrequest.Point(m.Key))
			}
		case logentry.TableDeleteRange:
			if shared(m.Lower) {
				c.mutations = append(c.mutations, m)
				c.writes = append(c.writes, commitrequest.Range{Lower: bytes.Clone(m.Lower), Upper: bytes.Clone(m.Upper)})
			}
		}
	}
	return c, nil
}

func catalogAfter(lsn logentry.LSN, e logentry.Entry, before logentry.LSN) logentry.LSN {
	switch {
	case e.CatalogVersion > 0:
		return e.CatalogVersion
	case slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog):
		return lsn
	}
	return before
}

// Applied holds the published RefKV Root and tracked SHARED/catalog write
// ranges produced by ApplyEntry.
type Applied struct {
	Root   Root
	Writes []commitrequest.Range
}

// ApplyEntry projects the Global Shard entry (lsn, data) into the Store and
// history before invoking applySM to apply the entry to the Global Shard State
// Machine. Undecodable entries pass straight to applySM and return a zero
// Applied. The caller holds the Global Shard apply lock.
func (s *Store) ApplyEntry(lsn logentry.LSN, data []byte, applySM func(logentry.LSN, []byte) error) (Applied, error) {
	e, err := logentry.DecodeEntry(lsn, data)
	if err != nil {
		return Applied{}, applySM(lsn, data)
	}
	c, err := s.changeOf(e)
	if err != nil {
		return Applied{}, fmt.Errorf("project the entry at LSN %d of the Global Shard: %w", lsn, err)
	}
	root, err := s.apply(lsn, e, c)
	if err != nil {
		return Applied{}, err
	}
	if err := applySM(lsn, data); err != nil {
		return Applied{}, err
	}
	return Applied{Root: root, Writes: c.writes}, nil
}

// apply writes entry (lsn, e) with precomputed change c, updates s.root,
// records c.writes into the history, and wakes Wait callers while holding
// s.mu. Entries that touch neither catalog nor SHARED table data only advance
// the in-memory published LSN and catalog version. The caller holds the Global
// Shard apply lock.
func (s *Store) apply(lsn logentry.LSN, e logentry.Entry, c change) (Root, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Root{}, kv.ErrClosed
	}
	if lsn != s.root.Published+1 {
		return Root{}, fmt.Errorf("project the entry at LSN %d of the Global Shard: the projection of the SHARED tables holds the entries up to LSN %d", lsn, s.root.Published)
	}
	root := s.root
	root.Published = lsn
	root.Catalog = catalogAfter(lsn, e, s.root.Catalog)
	if e.LeaderTime.After(s.leaderTime) {
		s.leaderTime = e.LeaderTime
	}
	if len(c.mutations) == 0 {
		s.publish(root, nil)
		return root, nil
	}
	delta, err := s.bytesDelta(c.mutations)
	if err != nil {
		return Root{}, fmt.Errorf("project the entry at LSN %d of the Global Shard: %w", lsn, err)
	}
	root.LastRef = lsn
	root.Bytes += delta
	var b kv.Batch
	for _, m := range c.mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			b.Set(m.Key, m.Value)
		case logentry.TableDelete:
			b.Delete(m.Key)
		case logentry.TableDeleteRange:
			b.DeleteRangeElapsed(m.Lower, m.Upper, m.Elapsed)
		}
	}
	b.SetApplied(root.Encode())
	if err := s.store.Write(&b); err != nil {
		return Root{}, fmt.Errorf("project the entry at LSN %d of the Global Shard: %w", lsn, err)
	}
	if c.catalog {
		if err := s.loadShared(); err != nil {
			return Root{}, err
		}
	}
	s.publish(root, c.writes)
	return root, nil
}

func (s *Store) bytesDelta(mutations []logentry.Mutation) (int64, error) {
	var delta int64
	sizes := map[string]int64{}
	var deleted []keyspace.Span
	inDeleted := func(key []byte) bool {
		return slices.ContainsFunc(deleted, func(sp keyspace.Span) bool { return sp.Contains(key) })
	}
	old := func(key []byte) (int64, error) {
		if n, ok := sizes[string(key)]; ok {
			return n, nil
		}
		if inDeleted(key) {
			return 0, nil
		}
		v, found, err := s.store.Get(key)
		if err != nil || !found {
			return 0, err
		}
		return int64(len(key) + len(v)), nil
	}
	for _, m := range mutations {
		if logentry.ChangesCatalog(m) {
			continue
		}
		switch m := m.(type) {
		case logentry.TablePut:
			n, err := old(m.Key)
			if err != nil {
				return 0, err
			}
			size := int64(len(m.Key) + len(m.Value))
			delta += size - n
			sizes[string(m.Key)] = size
		case logentry.TableDelete:
			n, err := old(m.Key)
			if err != nil {
				return 0, err
			}
			delta -= n
			sizes[string(m.Key)] = 0
		case logentry.TableDeleteRange:
			span := keyspace.Span{Start: m.Lower, End: m.Upper}
			err := s.store.Scan(m.Lower, m.Upper, func(key, value []byte) error {
				if _, ok := sizes[string(key)]; !ok && !inDeleted(key) {
					delta -= int64(len(key) + len(value))
				}
				return nil
			})
			if err != nil {
				return 0, err
			}
			for k, n := range sizes {
				if span.Contains([]byte(k)) {
					delta -= n
					sizes[k] = 0
				}
			}
			deleted = append(deleted, span)
		}
	}
	return delta, nil
}

func (s *Store) publish(root Root, writes []commitrequest.Range) {
	s.hooks.onBeforePublish(root)
	s.root = root
	if len(writes) > 0 {
		s.hooks.onBeforeHistoryAdd(root.Published)
		s.history.Add(root.Published, writes)
	}
	kept := s.waits[:0]
	for _, w := range s.waits {
		if w.lsn <= root.Published {
			close(w.done)
			continue
		}
		kept = append(kept, w)
	}
	clear(s.waits[len(kept):])
	s.waits = kept
}

// View returns a snapshot view of the published projection state.
func (s *Store) View() (queryprocessor.View, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, kv.ErrClosed
	}
	v, err := s.store.View()
	if err != nil {
		return nil, err
	}
	return &view{View: v, lsn: s.root.Published, catalog: s.root.Catalog}, nil
}

// PublishedLSN returns the latest Global Shard LSN held by the projection.
func (s *Store) PublishedLSN() logentry.LSN {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.root.Published
}

// LeaderTime returns the latest Global Shard leader time observed by the
// projection.
func (s *Store) LeaderTime() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.leaderTime
}

// SharedData returns the published LSN and current SHARED table data bytes.
func (s *Store) SharedData() (logentry.LSN, int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.root.Published, s.root.Bytes
}

// Wait returns a channel closed once the projection holds lsn or closes.
func (s *Store) Wait(lsn logentry.LSN) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	done := make(chan struct{})
	if s.closed || s.root.Published >= lsn {
		close(done)
		return done
	}
	s.waits = append(s.waits, waiter{lsn: lsn, done: done})
	return done
}

// Flush writes the current Root and makes the projection store durable.
func (s *Store) Flush() error {
	s.mu.Lock()
	var b kv.Batch
	b.SetApplied(s.root.Encode())
	err := s.store.Write(&b)
	s.mu.Unlock()
	if err != nil {
		return fmt.Errorf("write the root of the projection of the SHARED tables: %w", err)
	}
	if err := s.store.Flush(); err != nil {
		return fmt.Errorf("flush the projection of the SHARED tables: %w", err)
	}
	return nil
}

// Close closes the projection, releases all waiters, and releases the memory
// reservation.
func (s *Store) Close() error {
	s.mu.Lock()
	s.closed = true
	for _, w := range s.waits {
		close(w.done)
	}
	s.waits = nil
	s.mu.Unlock()
	s.mem.Close()
	if err := s.store.Close(); err != nil {
		return fmt.Errorf("close the projection of the SHARED tables: %w", err)
	}
	return nil
}

type view struct {
	kv.View
	lsn, catalog logentry.LSN
}

var _ queryprocessor.View = (*view)(nil)

func (v *view) LSN() logentry.LSN            { return v.lsn }
func (v *view) CatalogVersion() logentry.LSN { return v.catalog }
func (v *view) Columnar() (colpart.State, bool) {
	return nil, false
}

func (v *view) StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error) {
	return nil, fmt.Errorf("read the event at position %d of the stream %d: the projection of the SHARED tables holds no event", pos, id)
}

// RefTicketLeader is the subset of a Tenant Shard Adjudicator needed to hold
// a SHARED-table read ticket across catch-up, conflict check, and commit.
type RefTicketLeader interface {
	AcquireRefTicket(tn keyspace.Tenant) uint64
	ReleaseRefTicket(tn keyspace.Tenant, gen uint64, entry bool)
	AppendedLSN() logentry.LSN
	Stopped() <-chan struct{}
}

// SourceConfig configures a Source implementing queryprocessor.Ref and
// SHARED-table commit coordination.
//
//exhaustruct:enforce
type SourceConfig struct {
	Store       *Store
	ReadLSN     func(ctx context.Context) (logentry.LSN, error)
	AppendedLSN func() logentry.LSN
	StopCh      <-chan struct{}
	FailureErr  func() error
}

// Source exposes a Store as a queryprocessor.Ref and handles CommitShared for
// Tenant Shards.
type Source struct {
	store       *Store
	readLSN     func(ctx context.Context) (logentry.LSN, error)
	appendedLSN func() logentry.LSN
	stopCh      <-chan struct{}
	failureErr  func() error
}

var _ queryprocessor.Ref = Source{}

// NewSource constructs a Source from cfg.
func NewSource(cfg SourceConfig) Source {
	return Source{
		store:       cfg.Store,
		readLSN:     cfg.ReadLSN,
		appendedLSN: cfg.AppendedLSN,
		stopCh:      cfg.StopCh,
		failureErr:  cfg.FailureErr,
	}
}

// ReadIndex confirms Global Shard leadership via readLSN, waits for the
// projection to hold that LSN (and any LSN appended since), and returns the
// published LSN.
func (s Source) ReadIndex(ctx context.Context) (logentry.LSN, error) {
	target, err := s.readLSN(ctx)
	if err != nil {
		return 0, err
	}
	target = max(target, s.appendedLSN())
	if err := s.Wait(ctx, target); err != nil {
		return 0, err
	}
	return s.store.PublishedLSN(), nil
}

// CatchUp waits until the projection reflects the Global Shard's latest
// committed and appended entries.
func (s Source) CatchUp(ctx context.Context) error {
	_, err := s.ReadIndex(ctx)
	return err
}

// Wait blocks until the projection holds lsn, the node stops, or ctx ends.
func (s Source) Wait(ctx context.Context, lsn logentry.LSN) error {
	//detcheck:allow a read waits for the projection of the SHARED tables, the stop of the node, or the end of its request
	select {
	case <-s.store.Wait(lsn):
	case <-s.stopCh:
		return s.failureErr()
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.store.PublishedLSN() < lsn {
		return dberr.New(reasons.LeaderUnavailable, "the projection of the SHARED tables closed")
	}
	return nil
}

func (s Source) View() (queryprocessor.View, error) { return s.store.View() }

func (s Source) PublishedLSN() logentry.LSN { return s.store.PublishedLSN() }

func (s Source) Check(snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	return s.store.history.Check(snapshot, reads)
}

// CheckWatch checks watched SHARED-table reads taken at snapshot against the
// projection's continuous-apply history and eviction floor.
func (s *Store) CheckWatch(snapshot logentry.LSN, reads []commitrequest.Range) commithistory.WatchHistoryResult {
	return s.history.CheckWatch(snapshot, reads)
}

// CommitShared commits req on a Tenant Shard that read SHARED tables. It holds
// the tenant's RefTicket across catchUp, history conflict checking, and commit
// until the shard applies the committed entry (or the term/ctx ends).
//
// Each commit catches up at its own commit, including a run alone: a write of
// the Global Shard can commit after the run pinned its snapshot of the
// projection and before a commit of the shard that the run reads. No wait for
// the Global Shard holds the Adjudicator's serial token, so a run alone must
// catch up outside the token (via Alone.Outside) and recheck its reads against
// the shard's entries after reacquiring the token.
func (s Source) CommitShared(
	ctx context.Context,
	waitApplied func(logentry.LSN) <-chan struct{},
	adj RefTicketLeader,
	req commitrequest.Request,
	commit func(context.Context, commitrequest.Request) (commitrequest.Answer, error),
	catchUp func(context.Context) error,
) (commitrequest.Answer, error) {
	gen := adj.AcquireRefTicket(req.Tenant)
	if err := catchUp(ctx); err != nil {
		adj.ReleaseRefTicket(req.Tenant, gen, false)
		return commitrequest.Answer{}, err
	}
	sharedSnap, _ := req.SharedSnapshot.Get()
	if reason, read, conflict := s.store.history.Check(sharedSnap, req.SharedReads); conflict {
		defer adj.ReleaseRefTicket(req.Tenant, gen, false)
		return sharedConflict(ctx, adj, req, reason, read, commit)
	}
	if gt := s.store.LeaderTime(); gt.After(req.MinCommitTime) {
		req.MinCommitTime = gt
	}
	req.RefTicket = gen
	ans, err := commit(ctx, req)
	defer adj.ReleaseRefTicket(req.Tenant, gen, err == nil)
	if err == nil && ans.Kind == commitrequest.Committed && !ans.Ticket.IsZero() {
		//detcheck:allow the ticket of a commit lasts until the shard applied its entry, the end of the term, or the end of its request
		select {
		case <-waitApplied(ans.LSN):
		case <-adj.Stopped():
		case <-ctx.Done():
		}
	}
	return ans, err
}

func sharedConflict(
	ctx context.Context,
	adj RefTicketLeader,
	req commitrequest.Request,
	reason commitrequest.Reason,
	read int,
	commit func(context.Context, commitrequest.Request) (commitrequest.Answer, error),
) (commitrequest.Answer, error) {
	shared := commitrequest.Answer{Kind: commitrequest.Aborted, Reason: reason, LSN: adj.AppendedLSN(), SharedConflict: true}
	if reason == commitrequest.Conflict {
		shared.Read = read
	}
	local, err := commit(ctx, commitrequest.Request{Snapshot: req.Snapshot, Reads: req.Reads})
	if err != nil {
		return commitrequest.Answer{}, err
	}
	if local.Kind != commitrequest.Aborted {
		return shared, nil
	}
	shared.LSN = local.LSN
	switch {
	case local.Reason != commitrequest.Conflict:
		local.Read = 0
		return local, nil
	case reason != commitrequest.Conflict, read < local.Read:
		return shared, nil
	}
	return local, nil
}
