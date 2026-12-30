//go:build osmiatest

package statemachine_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

const (
	umDir     = "state"
	umSegSize = 192 // 32B header + 8*(16B+4B) = 192B; drives frequent rotation and gen 0->1->2 compaction
)

// Pure 2-store reference model (does not call statemachine package logic).

type umStream struct {
	events  [][]byte
	deleted bitmap.RoaringBitmap
}

func (s *umStream) clone() *umStream {
	if s == nil {
		return nil
	}
	evs := make([][]byte, len(s.events))
	for i, e := range s.events {
		evs[i] = bytes.Clone(e)
	}
	return &umStream{events: evs, deleted: *s.deleted.Clone()}
}

type UnifiedModel struct {
	lsn        logentry.LSN
	leaderTime opt.Val[ids.Stamp]
	catalog    logentry.LSN
	kv         map[string][]byte
	streams    map[uint64]*umStream
}

func NewUnifiedModel() *UnifiedModel {
	return &UnifiedModel{
		kv:      map[string][]byte{},
		streams: map[uint64]*umStream{},
	}
}

func (m *UnifiedModel) Apply(lsn logentry.LSN, e logentry.Entry) error {
	m.lsn = lsn
	m.leaderTime = opt.Some(e.LeaderTime)
	switch {
	case e.CatalogVersion > 0:
		m.catalog = e.CatalogVersion
	case slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog):
		m.catalog = lsn
	}

	changedStreams := map[uint64]bool{}
	for _, mu := range e.Mutations {
		switch mu := mu.(type) {
		case logentry.TablePut:
			m.kv[string(mu.Key)] = bytes.Clone(mu.Value)
		case logentry.TableDelete:
			delete(m.kv, string(mu.Key))
		case logentry.TableDeleteRange:
			for k := range m.kv {
				if k >= string(mu.Lower) && k < string(mu.Upper) {
					delete(m.kv, k)
				}
			}
		case logentry.StreamAppend:
			if len(mu.Events) > 0 {
				id := uint64(mu.Stream)
				st := m.streams[id]
				if st == nil {
					st = &umStream{}
					m.streams[id] = st
				}
				for _, ev := range mu.Events {
					st.events = append(st.events, bytes.Clone(ev))
				}
				changedStreams[id] = true
			}
		case logentry.StreamDelete:
			id := uint64(mu.Stream)
			if st := m.streams[id]; st != nil {
				for _, r := range mu.Ranges {
					st.deleted.AddRange(uint64(r.Start), uint64(r.End))
				}
				if mu.Drop {
					delete(m.streams, id)
				}
			}
			changedStreams[id] = true
		}
	}

	for _, id := range slices.Sorted(maps.Keys(changedStreams)) {
		key := string(streamkey.StreamEndKey(ids.ObjectID(id)))
		if st := m.streams[id]; st != nil && len(st.events) > 0 {
			val := append(binary.BigEndian.AppendUint64(nil, uint64(len(st.events))), st.deleted.Encode()...)
			m.kv[key] = val
		} else {
			delete(m.kv, key)
		}
	}
	return nil
}

type UnifiedSnap struct {
	lsn        logentry.LSN
	leaderTime opt.Val[ids.Stamp]
	catalog    logentry.LSN
	kv         map[string][]byte
	streams    map[uint64]*umStream
}

func (m *UnifiedModel) Snapshot() UnifiedSnap {
	kvCopy := make(map[string][]byte, len(m.kv))
	for k, v := range m.kv {
		kvCopy[k] = bytes.Clone(v)
	}
	stCopy := make(map[uint64]*umStream, len(m.streams))
	for id, st := range m.streams {
		if len(st.events) > 0 {
			stCopy[id] = st.clone()
		}
	}
	return UnifiedSnap{
		lsn:        m.lsn,
		leaderTime: m.leaderTime,
		catalog:    m.catalog,
		kv:         kvCopy,
		streams:    stCopy,
	}
}

// Digest computes the 3-domain SHA-256 state digest directly from s,
// independently of statemachine.Machine.Digest and (*statemachine.View).Digest.
func (s UnifiedSnap) Digest() statemachine.Digest {
	h := sha256.New()
	var buf [8]byte
	wUint := func(v uint64) {
		binary.BigEndian.PutUint64(buf[:], v)
		h.Write(buf[:])
	}
	wBytes := func(b []byte) {
		wUint(uint64(len(b)))
		h.Write(b)
	}

	const (
		domHeader = 1
		domKV     = 2
		domStream = 3
		endMark   = 0
		itemMark  = 1
	)

	wUint(domHeader)
	wUint(uint64(s.lsn))
	if st, ok := s.leaderTime.Get(); ok {
		wUint(1)
		wUint(uint64(st))
	} else {
		wUint(0)
		wUint(0)
	}
	wUint(uint64(s.catalog))

	wUint(domKV)
	for _, k := range slices.Sorted(maps.Keys(s.kv)) {
		wUint(itemMark)
		wBytes([]byte(k))
		wBytes(s.kv[k])
	}
	wUint(endMark)

	wUint(domStream)
	for _, id := range slices.Sorted(maps.Keys(s.streams)) {
		st := s.streams[id]
		wUint(itemMark)
		wUint(id)
		for pos, ev := range st.events {
			if st.deleted.Contains(uint64(pos)) {
				continue
			}
			wUint(itemMark)
			wUint(uint64(pos))
			wBytes(ev)
		}
		wUint(endMark)
	}
	wUint(endMark)

	var d statemachine.Digest
	h.Sum(d[:0])
	return d
}

// verifyUnifiedView checks KV forward/reverse/cursor scans, StreamRoot/StreamEvent,
// CatalogVersion, and v.Digest() against snap and wantDigest.
func verifyUnifiedView(v *statemachine.View, snap UnifiedSnap, wantDigest statemachine.Digest, streamIDs []uint64) error {
	if v.LSN() != snap.lsn {
		return fmt.Errorf("View.LSN() = %d, want %d", v.LSN(), snap.lsn)
	}
	if v.LeaderTime() != snap.leaderTime {
		return fmt.Errorf("View.LeaderTime() = %v, want %v", v.LeaderTime(), snap.leaderTime)
	}
	if v.CatalogVersion() != snap.catalog {
		return fmt.Errorf("View.CatalogVersion() = %d, want %d", v.CatalogVersion(), snap.catalog)
	}
	gotDig, err := v.Digest()
	if err != nil {
		return fmt.Errorf("View.Digest() at LSN %d: %w", snap.lsn, err)
	}
	if gotDig != wantDigest {
		return fmt.Errorf("View.Digest() at LSN %d = %s, want %s", snap.lsn, gotDig, wantDigest)
	}
	if modelDig := snap.Digest(); modelDig != wantDigest {
		return fmt.Errorf("UnifiedSnap.Digest() at LSN %d = %s, want %s", snap.lsn, modelDig, wantDigest)
	}

	// KV forward scan.
	gotKV := map[string][]byte{}
	var fwdKeys []string
	if err := v.Scan(nil, nil, func(k, val []byte) error {
		ks := string(k)
		gotKV[ks] = bytes.Clone(val)
		fwdKeys = append(fwdKeys, ks)
		return nil
	}); err != nil {
		return fmt.Errorf("View.Scan at LSN %d: %w", snap.lsn, err)
	}
	if len(gotKV) != len(snap.kv) {
		return fmt.Errorf("View KV count at LSN %d = %d, want %d", snap.lsn, len(gotKV), len(snap.kv))
	}
	for k, wantV := range snap.kv {
		gotV, ok := gotKV[k]
		if !ok || !bytes.Equal(gotV, wantV) {
			return fmt.Errorf("View KV[%x] at LSN %d = (%x, %t), want %x", k, snap.lsn, gotV, ok, wantV)
		}
	}

	// KV reverse scan matches reverse of forward scan.
	var revKeys []string
	if err := v.ScanReverse(nil, nil, func(k, val []byte) error {
		ks := string(k)
		if !bytes.Equal(val, snap.kv[ks]) {
			return fmt.Errorf("View.ScanReverse[%x] value mismatch", k)
		}
		revKeys = append(revKeys, ks)
		return nil
	}); err != nil {
		return fmt.Errorf("View.ScanReverse at LSN %d: %w", snap.lsn, err)
	}
	slices.Reverse(revKeys)
	if !slices.Equal(revKeys, fwdKeys) {
		return fmt.Errorf("View.ScanReverse keys at LSN %d != reverse of Scan", snap.lsn)
	}

	// KV Cursor forward + reverse + point Get checks.
	cur, err := v.Cursor()
	if err != nil {
		return fmt.Errorf("View.Cursor at LSN %d: %w", snap.lsn, err)
	}
	var curKeys []string
	if err := cur.Scan(nil, nil, func(k, val []byte) error {
		ks := string(k)
		if !bytes.Equal(val, snap.kv[ks]) {
			return fmt.Errorf("Cursor.Scan[%x] value mismatch", k)
		}
		curKeys = append(curKeys, ks)
		return nil
	}); err != nil {
		_ = cur.Close()
		return fmt.Errorf("Cursor.Scan at LSN %d: %w", snap.lsn, err)
	}
	if !slices.Equal(curKeys, fwdKeys) {
		_ = cur.Close()
		return fmt.Errorf("Cursor.Scan keys at LSN %d != View.Scan keys", snap.lsn)
	}
	var curRev []string
	if err := cur.ScanReverse(nil, nil, func(k, _ []byte) error {
		curRev = append(curRev, string(k))
		return nil
	}); err != nil {
		_ = cur.Close()
		return fmt.Errorf("Cursor.ScanReverse at LSN %d: %w", snap.lsn, err)
	}
	slices.Reverse(curRev)
	if !slices.Equal(curRev, fwdKeys) {
		_ = cur.Close()
		return fmt.Errorf("Cursor.ScanReverse keys at LSN %d != reverse of Scan", snap.lsn)
	}
	if err := cur.Close(); err != nil {
		return fmt.Errorf("Cursor.Close at LSN %d: %w", snap.lsn, err)
	}

	// StreamRoot and StreamEvent checks (live, deleted endpoints, dropped/unborn).
	for _, id := range streamIDs {
		st := snap.streams[id]
		gotRoot, found, err := v.StreamRoot(logentry.StreamID(id))
		if err != nil {
			return fmt.Errorf("View.StreamRoot(%d) at LSN %d: %w", id, snap.lsn, err)
		}
		wantFound := st != nil && len(st.events) > 0
		if found != wantFound {
			return fmt.Errorf("View.StreamRoot(%d) found = %t, want %t at LSN %d", id, found, wantFound, snap.lsn)
		}
		if !wantFound {
			if _, err := v.StreamEvent(logentry.StreamID(id), 0); !errors.Is(err, statemachine.ErrNoEvent) {
				return fmt.Errorf("View.StreamEvent(%d, 0) on absent stream = %w, want ErrNoEvent", id, err)
			}
			continue
		}
		if uint64(gotRoot.End) != uint64(len(st.events)) {
			return fmt.Errorf("View.StreamRoot(%d).End = %d, want %d", id, gotRoot.End, len(st.events))
		}
		if !bytes.Equal(gotRoot.Deleted.Encode(), st.deleted.Encode()) {
			return fmt.Errorf("View.StreamRoot(%d).Deleted encoding mismatch at LSN %d", id, snap.lsn)
		}
		for pos := uint64(0); pos < uint64(gotRoot.End); pos++ {
			ev, err := v.StreamEvent(logentry.StreamID(id), pos)
			if st.deleted.Contains(pos) {
				if !errors.Is(err, statemachine.ErrNoEvent) {
					return fmt.Errorf("View.StreamEvent(%d, %d) deleted = (%x, %w), want ErrNoEvent", id, pos, ev, err)
				}
			} else {
				if err != nil {
					return fmt.Errorf("View.StreamEvent(%d, %d): %w", id, pos, err)
				}
				if !bytes.Equal(ev, st.events[pos]) {
					return fmt.Errorf("View.StreamEvent(%d, %d) = %x, want %x", id, pos, ev, st.events[pos])
				}
			}
		}
		if _, err := v.StreamEvent(logentry.StreamID(id), uint64(gotRoot.End)); !errors.Is(err, statemachine.ErrNoEvent) {
			return fmt.Errorf("View.StreamEvent(%d, end=%d) = %w, want ErrNoEvent", id, gotRoot.End, err)
		}
	}

	return nil
}

// crossSectionFS wraps a *vfs.Mem and captures a CoW mem.Clone() snapshot on
// every <dir>/kv directory Sync after a .manifest rename, and on every Remove
// in <dir>/streams (post-reclaim states).
type crossSection struct {
	label string
	sig   string
	disk  *vfs.Mem
}

type crossSectionFS struct {
	vfstest.HookFS
	mem   *vfs.Mem
	kvDir string
	stDir string

	mu              sync.Mutex
	manifestRenamed bool
	sections        []crossSection
}

func newCrossSectionFS(mem *vfs.Mem, rootDir string) *crossSectionFS {
	c := &crossSectionFS{
		mem:   mem,
		kvDir: filepath.Clean(filepath.Join(rootDir, "kv")),
		stDir: filepath.Clean(filepath.Join(rootDir, "streams")),
	}
	c.HookFS = vfstest.HookFS{
		Base:      mem,
		OnRename:  c.rename,
		OnRemove:  c.remove,
		OnOpenDir: c.openDir,
	}
	return c
}

func (c *crossSectionFS) capture(label string) {
	snap := c.mem.Clone()
	sig := diskSignature(snap, umDir)
	c.mu.Lock()
	c.sections = append(c.sections, crossSection{label: label, sig: sig, disk: snap})
	c.mu.Unlock()
}

func (c *crossSectionFS) rename(base vfs.FS, oldname, newname string) error {
	err := base.Rename(oldname, newname)
	if err == nil && filepath.Clean(filepath.Dir(newname)) == c.kvDir && strings.HasSuffix(newname, ".manifest") {
		c.mu.Lock()
		c.manifestRenamed = true
		c.mu.Unlock()
	}
	return err
}

func (c *crossSectionFS) remove(base vfs.FS, name string) error {
	err := base.Remove(name)
	if err == nil {
		clean := filepath.Clean(name)
		if strings.HasPrefix(clean, c.stDir+string(filepath.Separator)) {
			c.capture("post-reclaim-remove:" + filepath.Base(clean))
		}
	}
	return err
}

func (c *crossSectionFS) openDir(base vfs.FS, name string) (vfs.Dir, error) {
	d, err := base.OpenDir(name)
	if err != nil {
		return nil, err
	}
	if filepath.Clean(name) != c.kvDir {
		return d, nil
	}
	return &vfstest.HookDir{Base: d, OnSync: func(base vfs.Dir) error {
		if err := base.Sync(); err != nil {
			return err
		}
		c.mu.Lock()
		fire := c.manifestRenamed
		c.manifestRenamed = false
		c.mu.Unlock()
		if fire {
			c.capture("kv-manifest-sync")
		}
		return nil
	}}, nil
}

// diskSignature hashes all paths and file contents under dir in sorted order.
func diskSignature(fsys vfs.FS, dir string) string {
	h := sha256.New()
	var walk func(p string)
	walk = func(p string) {
		names, err := fsys.List(p)
		if err != nil {
			return
		}
		for _, n := range names {
			full := filepath.Join(p, n)
			info, err := fsys.Stat(full)
			if err != nil {
				continue
			}
			if info.IsDir() {
				h.Write([]byte("D:" + full + "\n"))
				walk(full)
				continue
			}
			data, err := vfs.ReadFile(fsys, full)
			if err != nil {
				continue
			}
			var lenBuf [8]byte
			binary.BigEndian.PutUint64(lenBuf[:], uint64(len(data)))
			h.Write([]byte("F:" + full + ":"))
			h.Write(lenBuf[:])
			h.Write(data)
		}
	}
	walk(dir)
	return hex.EncodeToString(h.Sum(nil))
}

// diskContainsBytes scans every file under dir on fsys and returns all file
// paths whose raw contents contain needle.
func diskContainsBytes(fsys vfs.FS, dir string, needle []byte) ([]string, error) {
	var hits []string
	var walk func(p string) error
	walk = func(p string) error {
		names, err := fsys.List(p)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		for _, n := range names {
			full := filepath.Join(p, n)
			info, err := fsys.Stat(full)
			if err != nil {
				return err
			}
			if info.IsDir() {
				if err := walk(full); err != nil {
					return err
				}
				continue
			}
			data, err := vfs.ReadFile(fsys, full)
			if err != nil {
				return err
			}
			if bytes.Contains(data, needle) {
				hits = append(hits, full)
			}
		}
		return nil
	}
	err := walk(dir)
	return hits, err
}

// checkDiskHygiene verifies post-Open directory hygiene: dir holds only kv/,
// streams/, and columnar/, and streams/ has zero .tmp files, zero stale dropped stream
// dirs, and zero duplicate .seg generations for the same first position.
func checkDiskHygiene(fsys vfs.FS, dir string, m *statemachine.Machine) error {
	tables, _ := m.Layers()
	names, err := fsys.List(dir)
	if err != nil {
		return fmt.Errorf("list %s: %w", dir, err)
	}
	for _, n := range names {
		if n != "kv" && n != "streams" && n != "columnar" {
			return fmt.Errorf("%s holds %q after Open, want only kv, streams, and columnar", dir, n)
		}
	}

	liveStreams := map[ids.ObjectID]bool{}
	if err := tables.Scan(keys.StreamEnd.Tag(), keys.StreamEnd.End(), func(key, _ []byte) error {
		id, err := streamkey.DecodeStreamEndKey(key)
		if err != nil {
			return err
		}
		liveStreams[id] = true
		return nil
	}); err != nil {
		return fmt.Errorf("scan live stream ends: %w", err)
	}
	stDir := filepath.Join(dir, "streams")
	if stDirs, err := fsys.List(stDir); err == nil {
		for _, d := range stDirs {
			if strings.Contains(d, ".") {
				return fmt.Errorf("stale dropped/temp stream dir %q after Open", d)
			}
			id, err := strconv.ParseUint(d, 10, 64)
			if err != nil || !liveStreams[ids.ObjectID(id)] {
				return fmt.Errorf("orphan stream dir %q not named by stream_end after Open", d)
			}
			files, err := fsys.List(filepath.Join(stDir, d))
			if err != nil {
				return fmt.Errorf("list stream %s dir: %w", d, err)
			}
			seenFirst := map[string]string{}
			for _, f := range files {
				if strings.HasSuffix(f, ".tmp") {
					return fmt.Errorf("orphan stream temp file %s/%s after Open", d, f)
				}
				if base, ok := strings.CutSuffix(f, ".seg"); ok {
					first, _, ok := strings.Cut(base, "-")
					if !ok {
						return fmt.Errorf("malformed segment name %s/%s", d, f)
					}
					if prev, dup := seenFirst[first]; dup {
						return fmt.Errorf("duplicate segment generation for stream %s pos %s: %s and %s", d, first, prev, f)
					}
					seenFirst[first] = f
				}
			}
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("list streams dir: %w", err)
	}
	return nil
}

// kvRowKey builds a valid TableRow key in group tableID so large values group together.
func kvRowKey(tableID uint64, suffix string) []byte {
	k, err := tablekey.TableRowKey(ids.ObjectID(tableID), keyspace.Tenant{}, []tablekey.Value{tablekey.String(suffix)})
	if err != nil {
		panic(err)
	}
	return k
}

type pinnedView struct {
	v          *statemachine.View
	snap       UnifiedSnap
	wantDigest statemachine.Digest
}

type umCoverage struct {
	sawValueFile             bool
	sawValueRewrite          bool
	sawMultiGenSeg           bool
	sawStreamDropWhilePinned bool
	sawDataShardCatalogOnly  bool
	sawRejectedInvalid       bool
}

type umRunResult struct {
	entries  [][]byte
	decoded  []logentry.Entry
	cov      umCoverage
	sections []crossSection
}

// runUnifiedDriver runs the deterministic 11-operation 2-store workload inside
// its own synctest bubble and returns the committed WAL and captured cross-sections.
func runUnifiedDriver(t *testing.T, seed uint64, randomOps int, doQuiescence bool) umRunResult {
	t.Helper()
	var res umRunResult
	synctest.Test(t, func(t *testing.T) {
		r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
		mem := vfs.NewMem()
		csfs := newCrossSectionFS(mem, umDir)

		v := clock.NewVirtual(clock.Real{})
		start := v.Freeze().Now.Time()
		ex := backgroundtest.New(t, v)
		tl := kv.LiveTimeline{
			ID:  kv.TimelineID{1},
			Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
		}
		m, err := statemachine.Open(csfs, umDir, statemachine.Options{
			Tables:            kv.Options{Clock: v, Timeline: tl, Executor: ex},
			StreamSegmentSize: umSegSize,
		})
		if err != nil {
			t.Fatalf("Open(seed=%d): %v", seed, err)
		}
		defer func() {
			if m != nil {
				if err := m.Close(); err != nil {
					t.Errorf("Close(seed=%d): %v", seed, err)
				}
			}
		}()

		model := NewUnifiedModel()
		var commits [][]byte
		var decoded []logentry.Entry
		var cov umCoverage
		curTime := t0
		var lsn logentry.LSN

		allStreams := []uint64{1, 2, 3, 4, 99} // 99 stays unborn

		// Anchor + sliding ring of up to 6 PinnedViews.
		var anchor *pinnedView
		var ring []*pinnedView
		closeAllViews := func() {
			if anchor != nil {
				if err := verifyUnifiedView(anchor.v, anchor.snap, anchor.wantDigest, allStreams); err != nil {
					t.Fatalf("anchor view before close: %v", err)
				}
				closeView(t, anchor.v)
				anchor = nil
			}
			for _, pv := range ring {
				if err := verifyUnifiedView(pv.v, pv.snap, pv.wantDigest, allStreams); err != nil {
					t.Fatalf("ring view before close: %v", err)
				}
				closeView(t, pv.v)
			}
			ring = nil
		}
		defer closeAllViews()

		pinCurrentView := func(asAnchor bool) {
			v := view(t, m)
			d, err := m.Digest()
			if err != nil {
				t.Fatalf("Machine.Digest before pin: %v", err)
			}
			pv := &pinnedView{v: v, snap: model.Snapshot(), wantDigest: d}
			if asAnchor {
				if anchor != nil {
					if err := verifyUnifiedView(anchor.v, anchor.snap, anchor.wantDigest, allStreams); err != nil {
						t.Fatalf("rotating anchor view: %v", err)
					}
					closeView(t, anchor.v)
				}
				anchor = pv
				return
			}
			if len(ring) >= 5 {
				old := ring[0]
				ring = ring[1:]
				if err := verifyUnifiedView(old.v, old.snap, old.wantDigest, allStreams); err != nil {
					t.Fatalf("evicting ring view at LSN %d: %v", old.snap.lsn, err)
				}
				closeView(t, old.v)
			}
			ring = append(ring, pv)
		}

		verifyAllPinned := func() {
			if anchor != nil {
				if err := verifyUnifiedView(anchor.v, anchor.snap, anchor.wantDigest, allStreams); err != nil {
					t.Fatalf("anchor view check at live LSN %d: %v", lsn, err)
				}
			}
			for _, pv := range ring {
				if err := verifyUnifiedView(pv.v, pv.snap, pv.wantDigest, allStreams); err != nil {
					t.Fatalf("ring view check at live LSN %d: %v", lsn, err)
				}
			}
		}

		applyEntry := func(e logentry.Entry) {
			t.Helper()
			if e.LeaderTime == 0 {
				curTime = curTime.Add(time.Millisecond)
				e.LeaderTime = ids.StampOf(curTime)
			} else {
				curTime = e.LeaderTime.Time()
			}
			lsn++
			raw := mustEncode(t, e)
			if err := m.Apply(lsn, raw); err != nil {
				t.Fatalf("Apply LSN %d: %v", lsn, err)
			}
			if err := model.Apply(lsn, e); err != nil {
				t.Fatalf("UnifiedModel.Apply LSN %d: %v", lsn, err)
			}
			commits = append(commits, raw)
			decoded = append(decoded, e)
			gotDig := digest(t, m)
			wantDig := model.Snapshot().Digest()
			if gotDig != wantDig {
				t.Fatalf("LSN %d: Machine.Digest %s != UnifiedModel.Digest %s", lsn, gotDig, wantDig)
			}
		}

		streamEnd := func(id uint64) uint64 {
			if st := model.streams[id]; st != nil {
				return uint64(len(st.events))
			}
			return 0
		}

		// --- Deterministic preamble covering every required mechanism cleanly ---

		// 1. Composite 2-store entry (LSN 1: KV + Catalog + Stream).
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kvRowKey(1, "k0"), Value: []byte("v0")},
				logentry.TablePut{Key: keyspace.DescriptorKey(10), Value: []byte("desc-v1")},
				logentry.StreamAppend{Stream: 1, Position: 0, Events: [][]byte{
					[]byte("s1-0"), []byte("s1-1"), []byte("s1-2"), []byte("s1-3"),
					[]byte("s1-4"), []byte("s1-5"), []byte("s1-6"), []byte("s1-7"),
					[]byte("s1-8"), []byte("s1-9"),
				}},
				logentry.StreamAppend{Stream: 2, Position: 0, Events: [][]byte{[]byte("s2-0"), []byte("s2-1"), []byte("s2-2"), []byte("s2-3")}},
			},
		})

		// 2. Multi-generation stream compaction (gen 0 -> gen 1 -> gen 2) on stream 1 seg 0.
		// Seg 0 holds 8 events (pos 0..7); delete 5 (leaves 3 < 50% of 8) -> gen 1.
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: 5}}},
			},
		})
		checkpointAndWait(t, ex, m)
		// Delete 2 more (pos 5..7, leaves 1 < 50% of 3) -> gen 2.
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 5, End: 7}}},
			},
		})
		checkpointAndWait(t, ex, m)
		if segs, err := mem.List(filepath.Join(umDir, "streams", fmt.Sprintf("%020d", 1))); err == nil {
			if slices.Contains(segs, "00000000000000000000-00000002.seg") {
				cov.sawMultiGenSeg = true
			}
		}

		// 3. Pin anchor View, then Drop stream 2 while anchor View is open.
		pinCurrentView(true)
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				logentry.StreamDelete{Stream: 2, Drop: true},
			},
		})
		checkpointAndWait(t, ex, m)
		// Verify anchor view still reads stream 2 events despite Drop + Checkpoint.
		if err := verifyUnifiedView(anchor.v, anchor.snap, anchor.wantDigest, allStreams); err != nil {
			t.Fatalf("anchor view after stream 2 drop: %v", err)
		}
		cov.sawStreamDropWhilePinned = true

		// 4. Large KV values (>256B under small thresholds, sum >= 2KiB ValueSplitMin -> .value file)
		// followed by >50% deletions to trigger .value garbage rewrite.
		var largePuts []logentry.Mutation
		for i := range 10 {
			val := bytes.Repeat([]byte{byte('A' + i)}, 400)
			largePuts = append(largePuts, logentry.TablePut{Key: kvRowKey(2, fmt.Sprintf("lv-%02d", i)), Value: val})
		}
		applyEntry(logentry.Entry{Mutations: largePuts})
		checkpointAndWait(t, ex, m)
		if kvFiles, err := mem.List(filepath.Join(umDir, "kv")); err == nil {
			for _, fn := range kvFiles {
				if strings.HasSuffix(fn, ".value") {
					cov.sawValueFile = true
				}
			}
		}
		// Overwrite/delete 7 of 10 (>50% garbage) + flush so KV rewrites the value file.
		var largeDels []logentry.Mutation
		for i := range 7 {
			largeDels = append(largeDels, logentry.TableDelete{Key: kvRowKey(2, fmt.Sprintf("lv-%02d", i))})
		}
		applyEntry(logentry.Entry{Mutations: largeDels})
		checkpointAndWait(t, ex, m)
		backgroundtest.RunFor(t, ex, v, time.Second)
		if tables, _ := m.Layers(); tables != nil {
			if st, err := tables.Stats(); err == nil && st.StepBytes[4] > 0 {
				cov.sawValueRewrite = true
			}
		}

		// 5. TableDeleteRange + StreamDelete.
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kvRowKey(3, "a"), Value: []byte("1")},
				logentry.TablePut{Key: kvRowKey(3, "b"), Value: []byte("2")},
				logentry.TablePut{Key: kvRowKey(3, "c"), Value: []byte("3")},
				logentry.TablePut{Key: kvRowKey(3, "d"), Value: []byte("4")},
			},
		})
		// 4 TableDeleteRanges hit MemtableRangeDeletionsMax=4 -> automatic KV flush.
		for i := range 4 {
			lo := kvRowKey(3, string(byte('a'+i)))
			hi := kvRowKey(3, string(byte('b'+i)))
			muts := []logentry.Mutation{logentry.TableDeleteRange{Lower: lo, Upper: hi}}
			if i == 0 && streamEnd(1) > 7 {
				muts = append(muts, logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 7, End: 8}}})
			}
			applyEntry(logentry.Entry{Mutations: muts})
		}

		// 6. Data-Shard catalog-version-only entry (CatalogVersion > 0, empty KV mutations).
		applyEntry(logentry.Entry{CatalogVersion: lsn + 100})
		cov.sawDataShardCatalogOnly = true
		if m.CatalogVersion() != lsn-1+100 {
			t.Fatalf("Data-Shard CatalogVersion = %d, want %d", m.CatalogVersion(), lsn-1+100)
		}

		// 7. Rejected invalid entries leave Machine, Digest(), and all open Views unharmed.
		rejectCases := func() {
			beforeDig := digest(t, m)
			beforeLSN := m.AppliedLSN()
			badEntries := []struct {
				lsn logentry.LSN
				raw []byte
			}{
				{lsn + 1, []byte{0xff, 0x01}},
				{lsn + 2, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(curTime)})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(curTime.Add(-time.Second))})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(curTime), Mutations: []logentry.Mutation{
					logentry.TablePut{Key: streamkey.StreamEndKey(1), Value: binary.BigEndian.AppendUint64(nil, 1)},
				}})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(curTime), Mutations: []logentry.Mutation{
					logentry.StreamAppend{Stream: 1, Position: logentry.StreamPos(streamEnd(1) + 5), Events: [][]byte{[]byte("bad")}},
				}})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(curTime), Mutations: []logentry.Mutation{
					logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: logentry.StreamPos(streamEnd(1) + 1)}}},
				}})},
				{lsn + 1, reservedKindEntry(t)},
			}
			for idx, bc := range badEntries {
				if err := m.Apply(bc.lsn, bc.raw); err == nil {
					t.Fatalf("invalid entry case %d unexpectedly succeeded", idx)
				}
			}
			if m.AppliedLSN() != beforeLSN || digest(t, m) != beforeDig {
				t.Fatalf("rejected invalid entries mutated Machine state")
			}
			verifyAllPinned()
			cov.sawRejectedInvalid = true
		}
		rejectCases()

		// --- Randomized 11-operation loop ---
		for step := range randomOps {
			switch r.IntN(11) {
			case 0: // Composite 2-store entry
				sid := uint64(r.IntN(3) + 1)
				applyEntry(logentry.Entry{
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: kvRowKey(1, fmt.Sprintf("k%02d", r.IntN(24))), Value: fmt.Appendf(nil, "v-%d", step)},
						logentry.StreamAppend{Stream: logentry.StreamID(sid), Position: logentry.StreamPos(streamEnd(sid)), Events: [][]byte{
							fmt.Appendf(nil, "e-%d-%d-0", sid, step),
							fmt.Appendf(nil, "e-%d-%d-1", sid, step),
						}},
					},
				})
			case 1: // TableDeleteRange + StreamDelete
				loIdx := r.IntN(20)
				hiIdx := loIdx + 1 + r.IntN(4)
				muts := []logentry.Mutation{
					logentry.TableDeleteRange{Lower: kvRowKey(1, fmt.Sprintf("k%02d", loIdx)), Upper: kvRowKey(1, fmt.Sprintf("k%02d", hiIdx))},
				}
				sid := uint64(r.IntN(3) + 1)
				if end := streamEnd(sid); end > 0 {
					p := uint64(r.IntN(int(end)))
					muts = append(muts, logentry.StreamDelete{Stream: logentry.StreamID(sid), Ranges: []logentry.StreamPosRange{{Start: logentry.StreamPos(p), End: logentry.StreamPos(p + 1)}}})
				}
				applyEntry(logentry.Entry{Mutations: muts})
			case 2: // Large KV value put or delete (>256B)
				key := kvRowKey(2, fmt.Sprintf("lv-%02d", r.IntN(14)))
				if r.IntN(3) == 0 {
					applyEntry(logentry.Entry{Mutations: []logentry.Mutation{logentry.TableDelete{Key: key}}})
				} else {
					sz := 300 + r.IntN(300)
					val := bytes.Repeat([]byte{byte('a' + (step % 26))}, sz)
					applyEntry(logentry.Entry{Mutations: []logentry.Mutation{logentry.TablePut{Key: key, Value: val}}})
				}
			case 3: // Stream append (multiple events to seal segments)
				sid := uint64(r.IntN(4) + 1)
				cnt := 2 + r.IntN(5)
				evs := make([][]byte, cnt)
				for j := range cnt {
					evs[j] = fmt.Appendf(nil, "ev-%d-%d", step, j)
				}
				applyEntry(logentry.Entry{
					Mutations: []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(sid), Position: logentry.StreamPos(streamEnd(sid)), Events: evs}},
				})
			case 4: // Stream range delete or Drop
				sid := uint64(r.IntN(4) + 1)
				end := streamEnd(sid)
				if end == 0 || r.IntN(4) == 0 {
					applyEntry(logentry.Entry{Mutations: []logentry.Mutation{logentry.StreamDelete{Stream: logentry.StreamID(sid), Drop: true}}})
				} else {
					a := uint64(r.IntN(int(end)))
					b := a + 1 + uint64(r.IntN(int(end-a)))
					if b > end {
						b = end
					}
					applyEntry(logentry.Entry{Mutations: []logentry.Mutation{logentry.StreamDelete{Stream: logentry.StreamID(sid), Ranges: []logentry.StreamPosRange{{Start: logentry.StreamPos(a), End: logentry.StreamPos(b)}}}}})
				}
			case 5: // Catalog update (Meta descriptor put or Data-Shard CatalogVersion-only)
				if r.IntN(2) == 0 {
					applyEntry(logentry.Entry{CatalogVersion: model.catalog + 1})
				} else {
					applyEntry(logentry.Entry{Mutations: []logentry.Mutation{
						logentry.TablePut{Key: keyspace.DescriptorKey(ids.ObjectID(10 + r.IntN(4))), Value: fmt.Appendf(nil, "d-%d", step)},
					}})
				}
			case 6: // Rejected invalid entry
				rejectCases()
			case 7: // Explicit Checkpoint
				checkpointAndWait(t, ex, m)
				if kvFiles, err := mem.List(filepath.Join(umDir, "kv")); err == nil {
					for _, fn := range kvFiles {
						if strings.HasSuffix(fn, ".value") {
							cov.sawValueFile = true
						}
					}
				}
			case 8: // Pin View into sliding ring (up to 6 open Views total)
				pinCurrentView(false)
			case 9: // Rotate/close oldest view to let Stream reclaim advance
				if len(ring) > 0 {
					pv := ring[0]
					ring = ring[1:]
					if err := verifyUnifiedView(pv.v, pv.snap, pv.wantDigest, allStreams); err != nil {
						t.Fatalf("close ring view: %v", err)
					}
					closeView(t, pv.v)
				} else if anchor != nil {
					pinCurrentView(true)
				}
			case 10: // Virtual clock advance (minor step during active workload)
				backgroundtest.RunFor(t, ex, v, time.Minute)
			}

			if step%10 == 0 || step == randomOps-1 {
				verifyAllPinned()
				cur := view(t, m)
				if err := verifyUnifiedView(cur, model.Snapshot(), digest(t, m), allStreams); err != nil {
					closeView(t, cur)
					t.Fatalf("live View check at step %d (LSN %d): %v", step, lsn, err)
				}
				closeView(t, cur)
			}
		}

		// Check if KV value rewrite ran during the workload.
		tables, _ := m.Layers()
		if st, err := tables.Stats(); err == nil && st.StepBytes[4] > 0 {
			cov.sawValueRewrite = true
		}

		// --- Quiescence & Physical Byte-Erasure check (+12h, +20h, +24h) ---
		if doQuiescence {
			closeAllViews()

			const (
				sentKVSmall = "SENTINEL_KV_SMALL_9F3A7C1D"
				sentKVLarge = "SENTINEL_KV_LARGE_8B2E6A4C"
				sentStream  = "SENTINEL_STREAM_EV_7D1C5B3A"
			)

			// Write sentinels into KV (small + large .value group) and Stream.
			var largeGroup []logentry.Mutation
			for i := range 8 {
				payload := bytes.Repeat([]byte(sentKVLarge), 14) // 364B > 256B; 8*364B = 2912B >= 2KiB
				largeGroup = append(largeGroup, logentry.TablePut{Key: kvRowKey(9, fmt.Sprintf("er-%02d", i)), Value: payload})
			}
			largeGroup = append(largeGroup,
				logentry.TablePut{Key: kvRowKey(8, "small-a"), Value: []byte(sentKVSmall)},
				logentry.TablePut{Key: kvRowKey(8, "small-b"), Value: []byte("keep-neighbor")},
				logentry.StreamAppend{Stream: 4, Position: logentry.StreamPos(streamEnd(4)), Events: [][]byte{[]byte(sentStream), []byte("s4-tail")}},
			)
			applyEntry(logentry.Entry{Mutations: largeGroup})
			checkpointAndWait(t, ex, m)

			// Prove every sentinel is genuinely persisted on disk before deletion.
			for _, sc := range []struct {
				sent   string
				subdir string
			}{
				{sentKVSmall, filepath.Join(umDir, "kv")},
				{sentKVLarge, filepath.Join(umDir, "kv")},
				{sentStream, filepath.Join(umDir, "streams")},
			} {
				hits, err := diskContainsBytes(mem, sc.subdir, []byte(sc.sent))
				if err != nil {
					t.Fatalf("pre-delete scan for %s: %v", sc.sent, err)
				}
				if len(hits) == 0 {
					t.Fatalf("sentinel %s was not present on disk under %s before deletion", sc.sent, sc.subdir)
				}
			}

			// Delete all sentinels across both stores.
			delMuts := []logentry.Mutation{
				logentry.TableDeleteRange{Lower: kvRowKey(8, "small-a"), Upper: kvRowKey(8, "small-b")},
				logentry.TableDeleteRange{Lower: kvRowKey(9, "er-00"), Upper: kvRowKey(9, "er-99")},
				logentry.StreamDelete{Stream: 4, Drop: true},
			}
			applyEntry(logentry.Entry{Mutations: delMuts})
			checkpointAndWait(t, ex, m)

			// Advance virtual clock past RewriteStartAge (12h), RewriteUrgentAge (20h), and +24h quiescence.
			backgroundtest.RunFor(t, ex, v, storagefixed.RewriteStartAge+time.Second)
			backgroundtest.RunFor(t, ex, v, storagefixed.RewriteUrgentAge-storagefixed.RewriteStartAge+time.Second)
			backgroundtest.RunFor(t, ex, v, 24*time.Hour-storagefixed.RewriteUrgentAge)
			checkpointAndWait(t, ex, m)

			if st, err := tables.Stats(); err == nil && st.StepBytes[4] > 0 {
				cov.sawValueRewrite = true
			}

			// Verify deleted sentinel bytes appear in ZERO files across kv/ and streams/.
			for _, sent := range []string{sentKVSmall, sentKVLarge, sentStream} {
				hits, err := diskContainsBytes(mem, umDir, []byte(sent))
				if err != nil {
					t.Fatalf("scan disk for %s: %v", sent, err)
				}
				if len(hits) != 0 {
					t.Fatalf("after +24h quiescence, deleted sentinel %s still appears in files %v", sent, hits)
				}
			}
		}

		closeAllViews()
		checkpointAndWait(t, ex, m)
		if err := m.Close(); err != nil {
			t.Fatalf("final Close: %v", err)
		}
		m = nil

		csfs.mu.Lock()
		secs := slices.Clone(csfs.sections)
		csfs.mu.Unlock()
		res = umRunResult{entries: commits, decoded: decoded, cov: cov, sections: secs}
	})
	return res
}

// TestUnifiedModelOpsAndQuiescenceErasure drives the unified 2-store State
// Machine through all 11 operations across multiple seeds, verifies UnifiedModel
// and pinned Views (anchor + sliding ring up to 6), and proves +24h physical
// byte erasure across kv/ and streams/.
func TestUnifiedModelOpsAndQuiescenceErasure(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	for i, seed := range []uint64{101, 202, 303} {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			res := runUnifiedDriver(t, seed, 55, i == 0)
			c := res.cov
			if !c.sawValueFile {
				t.Errorf("seed %d: never observed KV .value file creation", seed)
			}
			if i == 0 && !c.sawValueRewrite {
				t.Errorf("seed %d: never observed KV .value garbage rewrite", seed)
			}
			if !c.sawMultiGenSeg {
				t.Errorf("seed %d: never observed multi-generation gen 0->1->2 stream compaction", seed)
			}
			if !c.sawStreamDropWhilePinned {
				t.Errorf("seed %d: never observed stream drop while older View open", seed)
			}
			if !c.sawDataShardCatalogOnly || !c.sawRejectedInvalid {
				t.Errorf("seed %d: missing data-shard catalog-only (%t) or rejected invalid (%t)",
					seed, c.sawDataShardCatalogOnly, c.sawRejectedInvalid)
			}
		})
	}
}

type refState struct {
	digest     statemachine.Digest
	catalog    logentry.LSN
	leaderTime opt.Val[ids.Stamp]
	snap       UnifiedSnap
}

// buildReferenceTable precomputes Ref[0..N] in one O(N) empty-replay pass,
// checking that Machine.Digest() agrees with UnifiedModel.Digest() at every LSN.
func buildReferenceTable(t *testing.T, commits [][]byte, decoded []logentry.Entry) []refState {
	t.Helper()
	m, err := statemachine.Open(vfs.NewMem(), umDir, statemachine.Options{
		Tables:            kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})},
		StreamSegmentSize: umSegSize,
	})
	if err != nil {
		t.Fatalf("Open ref Machine: %v", err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Errorf("Close ref Machine: %v", err)
		}
	}()
	md := NewUnifiedModel()
	ref := make([]refState, len(commits)+1)
	d0 := digest(t, m)
	s0 := md.Snapshot()
	if d0 != s0.Digest() {
		t.Fatalf("empty Machine.Digest %s != UnifiedModel.Digest %s", d0, s0.Digest())
	}
	ref[0] = refState{digest: d0, catalog: m.CatalogVersion(), leaderTime: m.LeaderTime(), snap: s0}

	for i, raw := range commits {
		lsn := logentry.LSN(i + 1)
		if err := m.Apply(lsn, raw); err != nil {
			t.Fatalf("ref Apply LSN %d: %v", lsn, err)
		}
		if err := md.Apply(lsn, decoded[i]); err != nil {
			t.Fatalf("ref model Apply LSN %d: %v", lsn, err)
		}
		d := digest(t, m)
		s := md.Snapshot()
		if d != s.Digest() {
			t.Fatalf("ref LSN %d: Machine.Digest %s != UnifiedModel.Digest %s", lsn, d, s.Digest())
		}
		ref[lsn] = refState{digest: d, catalog: m.CatalogVersion(), leaderTime: m.LeaderTime(), snap: s}
	}
	return ref
}

// VerifyAllCrossSections captures every unique persistence cross-section (CoW
// vfs.Mem.Clone at every KV manifest sync + post-reclaim, plus vfs.Recording
// LoseUnsynced/KeepUnsynced crash images) and verifies WAL replay against
// Ref[0..N] in parallel via testworkers.Each.
func TestVerifyAllCrossSections(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	// 1. Run rich 2-store driver capturing every CoW cross-section on KV manifest sync & reclaim.
	res := runUnifiedDriver(t, 777, 45, false)

	// 2. Also record a focused crash-boundary run over vfs.Recording (LoseUnsynced & KeepUnsynced)
	// exercising Stream compaction/drop and Checkpoint on the SAME WAL.
	rec := vfs.NewRecording(vfs.NewMem())
	synctest.Test(t, func(t *testing.T) {
		ex := backgroundtest.New(t, clock.Real{})
		m, err := statemachine.Open(rec, umDir, statemachine.Options{
			Tables:            kv.Options{Clock: clock.Real{}, Executor: ex},
			StreamSegmentSize: umSegSize,
		})
		if err != nil {
			t.Fatalf("Open recording Machine: %v", err)
		}
		for i, raw := range res.entries {
			lsn := logentry.LSN(i + 1)
			if err := m.Apply(lsn, raw); err != nil {
				t.Fatalf("recording Apply LSN %d: %v", lsn, err)
			}
			if i%11 == 9 {
				checkpointAndWait(t, ex, m)
			}
		}
		if err := m.Close(); err != nil {
			t.Fatalf("Close recording Machine: %v", err)
		}
	})

	// 3. Precompute empty-replay reference table Ref[0..N] in one O(N) pass.
	ref := buildReferenceTable(t, res.entries, res.decoded)
	N := logentry.LSN(len(res.entries))

	// 4. Collect and deduplicate cross-sections from both CoW hooks and vfs.Recording crash images.
	seen := map[string]bool{}
	var unique []crossSection
	addSection := func(cs crossSection) {
		if seen[cs.sig] {
			return
		}
		seen[cs.sig] = true
		unique = append(unique, cs)
	}
	for _, cs := range res.sections {
		addSection(cs)
	}
	recOps := rec.Ops()
	for b, op := range recOps {
		if op.Kind != vfs.OpRename && op.Kind != vfs.OpSyncDir && op.Kind != vfs.OpRemove {
			continue
		}
		for _, fate := range []struct {
			name  string
			crash vfs.Crash
		}{{"lose", vfs.LoseUnsynced}, {"keep", vfs.KeepUnsynced}} {
			disk, err := rec.Crash(b+1, fate.crash)
			if err != nil {
				t.Fatalf("Crash(%d, %s): %v", b+1, fate.name, err)
			}
			addSection(crossSection{
				label: fmt.Sprintf("rec-%d-%s-%s", b+1, fate.name, op.Kind),
				sig:   diskSignature(disk, umDir),
				disk:  disk,
			})
		}
	}

	if len(unique) == 0 {
		t.Fatal("captured zero cross-sections")
	}

	// 5. Verify every unique cross-section in parallel via testworkers.Each.
	var checkpointCount atomic.Int64
	err := testworkers.Each(len(unique), func(i int) error {
		cs := unique[i]
		disk := cs.disk.Clone()
		m, err := statemachine.Open(disk, umDir, statemachine.Options{
			Tables:            kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})},
			StreamSegmentSize: umSegSize,
		})
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): Open: %w", i, cs.label, err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = m.Close()
			}
		}()

		K := m.AppliedLSN()
		if K > N {
			return fmt.Errorf("cross-section %d (%s): starts at LSN %d after N=%d", i, cs.label, K, N)
		}
		if err := checkDiskHygiene(disk, umDir, m); err != nil {
			return fmt.Errorf("cross-section %d (%s, K=%d): hygiene: %w", i, cs.label, K, err)
		}
		if K > 0 {
			checkpointCount.Add(1)
		}

		// At LSN K: Machine.Digest(), View.Digest(), CatalogVersion, and LeaderTime must match Ref[K].
		gotK, err := m.Digest()
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): Digest at K=%d: %w", i, cs.label, K, err)
		}
		if gotK != ref[K].digest {
			return fmt.Errorf("cross-section %d (%s, K=%d): Digest = %s, want Ref[%d] %s", i, cs.label, K, gotK, K, ref[K].digest)
		}
		if m.CatalogVersion() != ref[K].catalog {
			return fmt.Errorf("cross-section %d (%s): CatalogVersion at K=%d = %d, want %d", i, cs.label, K, m.CatalogVersion(), ref[K].catalog)
		}
		if m.LeaderTime() != ref[K].leaderTime {
			return fmt.Errorf("cross-section %d (%s): LeaderTime at K=%d = %v, want %v", i, cs.label, K, m.LeaderTime(), ref[K].leaderTime)
		}
		vK, err := m.Views().View()
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): View at K=%d: %w", i, cs.label, K, err)
		}
		vKDig, err := vK.Digest()
		err = errors.Join(err, vK.Close())
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): View.Digest at K=%d: %w", i, cs.label, K, err)
		}
		if vKDig != ref[K].digest {
			return fmt.Errorf("cross-section %d (%s): View.Digest at K=%d = %s, want %s", i, cs.label, K, vKDig, ref[K].digest)
		}

		// Replay remaining entries K+1..N, checkpoint, and verify Ref[N].
		for next := K + 1; next <= N; next++ {
			if err := m.Apply(next, res.entries[next-1]); err != nil {
				return fmt.Errorf("cross-section %d (%s): forward Apply LSN %d: %w", i, cs.label, next, err)
			}
		}
		if err := m.Checkpoint(); err != nil {
			return fmt.Errorf("cross-section %d (%s): final Checkpoint: %w", i, cs.label, err)
		}
		gotN, err := m.Digest()
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): final Digest: %w", i, cs.label, err)
		}
		if gotN != ref[N].digest {
			return fmt.Errorf("cross-section %d (%s): final Digest = %s, want Ref[%d] %s", i, cs.label, gotN, N, ref[N].digest)
		}
		vN, err := m.Views().View()
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): final View: %w", i, cs.label, err)
		}
		vNDig, err := vN.Digest()
		err = errors.Join(err, vN.Close())
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): final View.Digest: %w", i, cs.label, err)
		}
		if vNDig != ref[N].digest {
			return fmt.Errorf("cross-section %d (%s): final View.Digest = %s, want %s", i, cs.label, vNDig, ref[N].digest)
		}
		closed = true
		return m.Close()
	})
	if err != nil {
		t.Fatal(err)
	}
	if checkpointCount.Load() == 0 {
		t.Fatalf("verified %d unique cross-sections, but 0 started after a checkpoint (K > 0)", len(unique))
	}
	t.Logf("verified %d unique cross-sections (%d after a checkpoint)", len(unique), checkpointCount.Load())
}
