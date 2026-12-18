package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// RefKVDir holds the projection of the SHARED tables in the data directory.
const RefKVDir = "ref_kv"

// defaultMaxSharedDataBytes is the limit of the bytes of the data of the
// SHARED tables of the instance.
const defaultMaxSharedDataBytes = 1 << 30

// refBatchBytes is the size of the batches of a rebuild of the projection.
const refBatchBytes = 4 << 20

// refRootBytes is the size of the encoded root of the projection.
const refRootBytes = 32

// refKV is the projection of the SHARED tables of the Global Shard on the
// node, as the package documentation says.
type refKV struct {
	store *kv.EngineStore
	// history holds the writes of the SHARED tables of the entries that the
	// projection published after its floor.
	history *adjudicator.CommitHistory
	// mem holds the memory of history in the budget of the node.
	mem *memlimit.Account

	// shared holds the IDs of the SHARED tables at the catalog of the
	// projection. Only the apply of the Global Shard, a rebuild, and the
	// open use it.
	shared map[ids.ObjectID]struct{}

	// mu guards the fields below, and the writes of store, so that a view
	// reads the keys of store with the LSN that they have.
	mu sync.Mutex
	// root is the state that the projection published.
	root refRoot
	// waits are the waits for an LSN that the projection did not publish.
	waits []refWait
	// closed is true after close.
	closed bool

	// beforePublish, when it is not nil, runs in publish before the waits
	// end, with the root that publish publishes. Tests set it.
	beforePublish atomic.Pointer[func(refRoot)]
}

// refRoot is the root of the projection: lastRef is the LSN of the last
// entry that changed the keys of the projection, published the LSN of the
// last entry of the Global Shard that the projection holds, catalog the
// catalog version at published, and bytes the bytes of the data of the
// SHARED tables.
type refRoot struct {
	lastRef, published, catalog logentry.LSN
	bytes                       int64
}

func (r refRoot) encode() []byte {
	b := make([]byte, 0, refRootBytes)
	b = binary.BigEndian.AppendUint64(b, uint64(r.lastRef))
	b = binary.BigEndian.AppendUint64(b, uint64(r.published))
	b = binary.BigEndian.AppendUint64(b, uint64(r.catalog))
	return binary.BigEndian.AppendUint64(b, uint64(r.bytes))
}

// decodeRefRoot decodes a root that encode encoded. ok is false for another
// record, such as the empty record of a rebuild that did not end.
func decodeRefRoot(b []byte) (r refRoot, ok bool) {
	if len(b) != refRootBytes {
		return refRoot{}, false
	}
	r.lastRef = logentry.LSN(binary.BigEndian.Uint64(b[0:]))
	r.published = logentry.LSN(binary.BigEndian.Uint64(b[8:]))
	r.catalog = logentry.LSN(binary.BigEndian.Uint64(b[16:]))
	r.bytes = int64(binary.BigEndian.Uint64(b[24:]))
	return r, true
}

// refWait is a wait for the LSN lsn.
type refWait struct {
	lsn  logentry.LSN
	done chan struct{}
}

// globalState is a state of the Global Shard that a rebuild of the
// projection reads.
type globalState interface {
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	LSN() logentry.LSN
	CatalogVersion() logentry.LSN
}

// openRefKV opens the projection in the data directory of o, or in memory,
// on the State Machine of the Global Shard whose last state global reads.
// It rebuilds the projection from global when the root of the projection is
// not at the LSN of global.
//
// The history of the projection holds its memory in mem, as a reservation of
// the budget of the node, until close.
func openRefKV(o Options, opts kv.Options, global globalState, mem *memlimit.Account) (*refKV, error) {
	fsys, dir := vfs.FS(vfs.NewMem()), RefKVDir
	if !o.InMemory {
		fsys, dir = o.FS, filepath.Join(o.Dir, RefKVDir)
		if err := makeDataDir(fsys, dir); err != nil {
			return nil, err
		}
	}
	opts.Group = keyspace.Group
	store, err := kv.Open(fsys, dir, opts)
	if err != nil {
		mem.Close()
		return nil, fmt.Errorf("open the projection of the SHARED tables in %s: %w", dir, err)
	}
	r := &refKV{store: store, mem: mem}
	rec, err := store.Applied()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("read the root of the projection of the SHARED tables: %w", err), store.Close())
	}
	root, ok := decodeRefRoot(rec)
	if ok && root.published == global.LSN() && root.catalog == global.CatalogVersion() {
		r.root = root
		r.history = adjudicator.NewCommitHistory(root.published)
		r.history.Reserve(mem)
		if err := r.loadShared(); err != nil {
			return nil, errors.Join(err, r.close())
		}
		return r, nil
	}
	r.history = adjudicator.NewCommitHistory(global.LSN())
	r.history.Reserve(mem)
	if err := r.rebuild(global, false); err != nil {
		return nil, errors.Join(err, r.close())
	}
	return r, nil
}

// loadShared reads the IDs of the SHARED tables from the catalog that the
// projection holds.
func (r *refKV) loadShared() error {
	shared := map[ids.ObjectID]struct{}{}
	err := catalog.Scan(r.store.Scan).SharedTables(func(id catalog.ObjectID) error {
		shared[id] = struct{}{}
		return nil
	})
	if err != nil {
		return fmt.Errorf("read the SHARED tables of the projection: %w", err)
	}
	r.shared = shared
	return nil
}

// rebuild replaces the projection with the catalog and the SHARED tables of
// the state v. With resetHistory, it sets the floor of the history at the
// LSN of v before it publishes v, so that a wait for that LSN ends on the
// history of v. A rebuild that does not end leaves a root that no open
// takes, so the next open rebuilds again.
func (r *refKV) rebuild(v globalState, resetHistory bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var b kv.Batch
	empty, err := r.empty()
	if err != nil {
		return fmt.Errorf("rebuild the projection of the SHARED tables at LSN %d: %w", v.LSN(), err)
	}
	if !empty {
		b.DeleteRange([]byte{0}, nil)
		b.SetApplied(nil)
	}
	size := 0
	write := func() error {
		if err := r.store.Write(&b); err != nil {
			return fmt.Errorf("rebuild the projection of the SHARED tables at LSN %d: %w", v.LSN(), err)
		}
		b, size = kv.Batch{}, 0
		return nil
	}
	put := func(key, value []byte) error {
		b.Set(key, value)
		size += len(key) + len(value)
		if size >= refBatchBytes {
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
		for _, span := range sharedSpans(id) {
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
	root := refRoot{lastRef: v.LSN(), published: v.LSN(), catalog: v.CatalogVersion(), bytes: total}
	b.SetApplied(root.encode())
	if err := write(); err != nil {
		return err
	}
	r.shared = shared
	if resetHistory {
		r.history.ResetFloor(v.LSN())
	}
	r.publish(root)
	return nil
}

// errStop ends a scan early.
var errStop = errors.New("stop the scan")

// empty reports whether the store of the projection holds no key.
func (r *refKV) empty() (bool, error) {
	err := r.store.Scan([]byte{0}, nil, func(_, _ []byte) error { return errStop })
	if errors.Is(err, errStop) {
		return false, nil
	}
	return err == nil, err
}

// sharedSpans returns the spans of the data of the table id: its rows, its
// row ID map, and the entries of its indexes and of its unique constraints.
func sharedSpans(id ids.ObjectID) []keyspace.Span {
	return []keyspace.Span{
		tablekey.TableRowGroupSpan(id),
		tablekey.IndexEntryGroupSpan(id),
		tablekey.UniqueEntryGroupSpan(id),
		tablekey.RowIdMapGroupSpan(id),
	}
}

// sharedKind reports whether the keys of the kind k are the data of the
// rows of a table.
func sharedKind(k keys.Kind) bool {
	return k == keys.TableRow || k == keys.IndexEntry || k == keys.UniqueEntry || k == keys.RowIdMap
}

// refChange is what an entry of the Global Shard changes in the
// projection: the mutations of the catalog and of the SHARED tables, in
// their order, and the ranges of the SHARED tables that they write.
type refChange struct {
	mutations []logentry.Mutation
	writes    []commitrequest.Range
	catalog   bool
}

// change returns what the entry e changes in the projection. A table is
// SHARED when the catalog before e has it, or when e writes its definition
// as a SHARED table, so the deletions of the data of a table that e drops
// are in it.
func (r *refKV) change(e logentry.Entry) (refChange, error) {
	var c refChange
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
			return refChange{}, err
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
		if !ok || !sharedKind(kind) {
			return false
		}
		id := ids.ObjectID(group)
		_, in := r.shared[id]
		_, add := added[id]
		return in || add
	}
	for _, m := range e.Mutations {
		if logentry.ChangesCatalog(m) {
			c.mutations = append(c.mutations, m)
			c.catalog = true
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

// catalogAfter returns the catalog version after the entry e at lsn, on the
// catalog version before, as the State Machine counts it.
func catalogAfter(lsn logentry.LSN, e logentry.Entry, before logentry.LSN) logentry.LSN {
	switch {
	case e.CatalogVersion > 0:
		return e.CatalogVersion
	case slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog):
		return lsn
	}
	return before
}

// apply publishes the entry e at lsn of the Global Shard, with the change c
// that change returned, before the State Machine applies it. An entry that changes no key of the projection
// only moves its LSN, and writes nothing. The caller holds the lock of the
// apply of the Global Shard.
func (r *refKV) apply(lsn logentry.LSN, e logentry.Entry, c refChange) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return kv.ErrClosed
	}
	if lsn != r.root.published+1 {
		return fmt.Errorf("project the entry at LSN %d of the Global Shard: the projection of the SHARED tables holds the entries up to LSN %d", lsn, r.root.published)
	}
	root := r.root
	root.published = lsn
	root.catalog = catalogAfter(lsn, e, r.root.catalog)
	if len(c.mutations) == 0 {
		r.publish(root)
		return nil
	}
	delta, err := r.bytesDelta(c.mutations)
	if err != nil {
		return fmt.Errorf("project the entry at LSN %d of the Global Shard: %w", lsn, err)
	}
	root.lastRef = lsn
	root.bytes += delta
	var b kv.Batch
	for _, m := range c.mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			b.Set(m.Key, m.Value)
		case logentry.TableDelete:
			b.Delete(m.Key)
		case logentry.TableDeleteRange:
			b.DeleteRange(m.Lower, m.Upper)
		}
	}
	b.SetApplied(root.encode())
	if err := r.store.Write(&b); err != nil {
		return fmt.Errorf("project the entry at LSN %d of the Global Shard: %w", lsn, err)
	}
	if c.catalog {
		if err := r.loadShared(); err != nil {
			return err
		}
	}
	r.publish(root)
	return nil
}

// bytesDelta returns the change of the bytes of the data of the SHARED
// tables that mutations make on the keys of the projection. The caller
// holds mu.
func (r *refKV) bytesDelta(mutations []logentry.Mutation) (int64, error) {
	var delta int64
	sizes := map[string]int64{}
	var deleted []keyspace.Span
	inDeleted := func(key []byte) bool {
		return slices.ContainsFunc(deleted, func(s keyspace.Span) bool { return s.Contains(key) })
	}
	old := func(key []byte) (int64, error) {
		if n, ok := sizes[string(key)]; ok {
			return n, nil
		}
		if inDeleted(key) {
			return 0, nil
		}
		v, found, err := r.store.Get(key)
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
			err := r.store.Scan(m.Lower, m.Upper, func(key, value []byte) error {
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

// publish makes root the state that the views read, and ends the waits for
// its LSN. The caller holds mu.
func (r *refKV) publish(root refRoot) {
	if fn := r.beforePublish.Load(); fn != nil {
		(*fn)(root)
	}
	r.root = root
	kept := r.waits[:0]
	for _, w := range r.waits {
		if w.lsn <= root.published {
			close(w.done)
			continue
		}
		kept = append(kept, w)
	}
	clear(r.waits[len(kept):])
	r.waits = kept
}

// view returns a view of the state that the projection published: its keys
// and its LSN and catalog version.
func (r *refKV) view() (queryprocessor.View, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, kv.ErrClosed
	}
	v, err := r.store.View()
	if err != nil {
		return nil, err
	}
	return &refView{View: v, lsn: r.root.published, catalog: r.root.catalog}, nil
}

// publishedLSN returns the LSN of the last entry of the Global Shard that the
// projection holds.
func (r *refKV) publishedLSN() logentry.LSN {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.root.published
}

// sharedData returns the LSN of the last entry of the Global Shard that the
// projection holds, and the bytes of the data of the SHARED tables then.
func (r *refKV) sharedData() (logentry.LSN, int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.root.published, r.root.bytes
}

// wait returns a channel that closes when the projection holds the entry
// at lsn, or closed.
func (r *refKV) wait(lsn logentry.LSN) <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	done := make(chan struct{})
	if r.closed || r.root.published >= lsn {
		close(done)
		return done
	}
	r.waits = append(r.waits, refWait{lsn: lsn, done: done})
	return done
}

// flush writes the root of the projection with the LSN that it published,
// and makes the projection durable. The checkpoint of the Global Shard
// flushes it, so that the root names the LSN of the checkpoint.
func (r *refKV) flush() error {
	r.mu.Lock()
	var b kv.Batch
	b.SetApplied(r.root.encode())
	err := r.store.Write(&b)
	r.mu.Unlock()
	if err != nil {
		return fmt.Errorf("write the root of the projection of the SHARED tables: %w", err)
	}
	if err := r.store.Flush(); err != nil {
		return fmt.Errorf("flush the projection of the SHARED tables: %w", err)
	}
	return nil
}

// close closes the projection, and ends every wait.
func (r *refKV) close() error {
	r.mu.Lock()
	r.closed = true
	for _, w := range r.waits {
		close(w.done)
	}
	r.waits = nil
	r.mu.Unlock()
	r.mem.Close()
	if err := r.store.Close(); err != nil {
		return fmt.Errorf("close the projection of the SHARED tables: %w", err)
	}
	return nil
}

// refView is a view of the projection: the keys of the store, with the LSN
// and the catalog version that the projection published with them.
type refView struct {
	kv.View
	lsn, catalog logentry.LSN
}

var _ queryprocessor.View = (*refView)(nil)

func (v *refView) LSN() logentry.LSN            { return v.lsn }
func (v *refView) CatalogVersion() logentry.LSN { return v.catalog }

// Columnar reports false: the projection of the SHARED tables has no
// columnar projection.
func (v *refView) Columnar() (colpart.State, bool) { return nil, false }

// StreamEvent fails: the projection holds the SHARED tables only.
func (v *refView) StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error) {
	return nil, fmt.Errorf("read the event at position %d of the stream %d: the projection of the SHARED tables holds no event", pos, id)
}

// refSource is the projection as the Query Processor of a Tenant Shard
// reads it.
type refSource struct{ n *Node }

var _ queryprocessor.Ref = refSource{}

// ReadIndex confirms the leadership of the Global Shard with ReadLSN, and
// waits until the projection holds each entry that the Global Shard
// committed up to then, or that its Adjudicator on this node appended since.
// It returns the LSN that the projection then holds.
func (s refSource) ReadIndex(ctx context.Context) (logentry.LSN, error) {
	n := s.n
	target, err := n.global.log.ReadLSN(ctx)
	if err != nil {
		return 0, readLSNError(ctx, n.global, err)
	}
	if adj := n.global.adj.Load(); adj != nil {
		target = max(target, adj.AppendedLSN())
	}
	if err := s.waitLSN(ctx, target); err != nil {
		return 0, err
	}
	return n.ref.publishedLSN(), nil
}

// waitLSN waits until the projection holds the entry at lsn.
func (s refSource) waitLSN(ctx context.Context, lsn logentry.LSN) error {
	n := s.n
	//detcheck:allow a read waits for the projection of the SHARED tables, the stop of the node, or the end of its request
	select {
	case <-n.ref.wait(lsn):
	case <-n.stopCh:
		return n.failureErr()
	case <-ctx.Done():
		return ctx.Err()
	}
	if n.ref.publishedLSN() < lsn {
		return dberr.New(reasons.LeaderUnavailable, "the projection of the SHARED tables closed")
	}
	return nil
}

func (s refSource) View() (queryprocessor.View, error) { return s.n.ref.view() }

func (s refSource) PublishedLSN() logentry.LSN { return s.n.ref.publishedLSN() }

func (s refSource) Wait(ctx context.Context, lsn logentry.LSN) error { return s.waitLSN(ctx, lsn) }

func (s refSource) Check(snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	return s.n.ref.history.Check(snapshot, reads)
}
