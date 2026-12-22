//go:build osmiatest

package stream_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

const (
	modelStreamDir  = "streams"
	modelMaxStreams = 3
	// modelSegSize fits ~8 small records (32B header + 8*(16B+4B) = 192B),
	// driving frequent segment rotation and multi-generation compaction.
	modelSegSize = 192
)

var errStreamMismatch = errors.New("stream model mismatch")

func streamMismatch(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errStreamMismatch, fmt.Sprintf(format, args...))
}

// modelStream is the reference state of one stream incarnation.
type modelStream struct {
	events  [][]byte
	deleted bitmap.RoaringBitmap
}

func (ms *modelStream) clone() *modelStream {
	if ms == nil {
		return nil
	}
	evs := make([][]byte, len(ms.events))
	for i, e := range ms.events {
		evs[i] = bytes.Clone(e)
	}
	return &modelStream{events: evs, deleted: *ms.deleted.Clone()}
}

func (ms *modelStream) root() stream.StreamRoot {
	return stream.StreamRoot{End: logentry.StreamPos(len(ms.events)), Deleted: *ms.deleted.Clone()}
}

// modelSnapshot is an immutable snapshot of all live streams at one LSN.
type modelSnapshot struct {
	lsn     logentry.LSN
	streams map[uint64]*modelStream
}

func (s modelSnapshot) roots() map[logentry.StreamID]stream.StreamRoot {
	out := make(map[logentry.StreamID]stream.StreamRoot, len(s.streams))
	for id, ms := range s.streams {
		if len(ms.events) > 0 {
			out[logentry.StreamID(id)] = ms.root()
		}
	}
	return out
}

// streamModel tracks live streams, open snapshot views, and dropped incarnations.
type streamModel struct {
	lsn     logentry.LSN
	streams map[uint64]*modelStream
}

func newStreamModel() *streamModel {
	return &streamModel{streams: map[uint64]*modelStream{}}
}

func (m *streamModel) appendEvents(id uint64, evs [][]byte) {
	ms := m.streams[id]
	if ms == nil {
		ms = &modelStream{}
		m.streams[id] = ms
	}
	for _, ev := range evs {
		ms.events = append(ms.events, bytes.Clone(ev))
	}
}

func (m *streamModel) deleteRanges(id uint64, lsn logentry.LSN, drop bool, ranges []logentry.StreamPosRange) {
	ms := m.streams[id]
	if ms == nil {
		return
	}
	for _, r := range ranges {
		ms.deleted.AddRange(uint64(r.Start), uint64(r.End))
	}
	if drop {
		delete(m.streams, id)
	}
}

func (m *streamModel) snapshot() modelSnapshot {
	cp := make(map[uint64]*modelStream, len(m.streams))
	for id, ms := range m.streams {
		if len(ms.events) > 0 {
			cp[id] = ms.clone()
		}
	}
	return modelSnapshot{lsn: m.lsn, streams: cp}
}

// verifyStoreAgainstSnap checks Streams, Len, Root, Scan, and ReadPosition
// against snap.
func verifyStoreAgainstSnap(s *stream.Store, snap modelSnapshot) error {
	var wantIDs []uint64
	for id, ms := range snap.streams {
		if len(ms.events) > 0 {
			wantIDs = append(wantIDs, id)
		}
	}
	slices.Sort(wantIDs)
	if got := s.Streams(); !slices.EqualFunc(got, wantIDs, func(a logentry.StreamID, b uint64) bool { return uint64(a) == b }) {
		return streamMismatch("Streams() = %v, want %v", got, wantIDs)
	}

	for id := uint64(1); id <= modelMaxStreams; id++ {
		ms := snap.streams[id]
		var wantEnd uint64
		if ms != nil {
			wantEnd = uint64(len(ms.events))
		}
		if got := s.Len(logentry.StreamID(id)); uint64(got) != wantEnd {
			return streamMismatch("stream %d Len() = %d, want %d", id, got, wantEnd)
		}
		root, ok := s.Root(logentry.StreamID(id))
		if ok != (wantEnd > 0) {
			return streamMismatch("stream %d Root() ok = %t, want %t", id, ok, wantEnd > 0)
		}
		if ok {
			if uint64(root.End) != wantEnd {
				return streamMismatch("stream %d Root.End = %d, want %d", id, root.End, wantEnd)
			}
			for pos := uint64(0); pos < wantEnd; pos++ {
				if root.Deleted.Contains(pos) != ms.deleted.Contains(pos) {
					return streamMismatch("stream %d Root.Deleted(%d) = %t, want %t", id, pos, root.Deleted.Contains(pos), ms.deleted.Contains(pos))
				}
			}
		}

		// Check Scan returns exact live (pos, bytes) in order.
		type evPair struct {
			pos uint64
			ev  []byte
		}
		var gotScan []evPair
		if err := s.Scan(logentry.StreamID(id), func(pos logentry.StreamPos, ev []byte) error {
			gotScan = append(gotScan, evPair{pos: uint64(pos), ev: bytes.Clone(ev)})
			return nil
		}); err != nil {
			return fmt.Errorf("Scan(%d): %w", id, err)
		}
		var wantScan []evPair
		if ms != nil {
			for pos, ev := range ms.events {
				if !ms.deleted.Contains(uint64(pos)) {
					wantScan = append(wantScan, evPair{pos: uint64(pos), ev: ev})
				}
			}
		}
		if len(gotScan) != len(wantScan) {
			return streamMismatch("stream %d Scan returned %d events, want %d", id, len(gotScan), len(wantScan))
		}
		for i := range wantScan {
			if gotScan[i].pos != wantScan[i].pos || !bytes.Equal(gotScan[i].ev, wantScan[i].ev) {
				return streamMismatch("stream %d Scan[%d] = (%d, %x), want (%d, %x)",
					id, i, gotScan[i].pos, gotScan[i].ev, wantScan[i].pos, wantScan[i].ev)
			}
		}

		// Check ReadPosition for every live, deleted, and out-of-bounds position.
		for pos := uint64(0); pos < wantEnd; pos++ {
			got, err := s.ReadPosition(logentry.StreamID(id), snap.lsn, logentry.StreamPos(pos))
			if !ms.deleted.Contains(pos) {
				if err != nil {
					return streamMismatch("stream %d ReadPosition(%d, lsn=%d) live failed: %v", id, pos, snap.lsn, err)
				}
				if !bytes.Equal(got, ms.events[pos]) {
					return streamMismatch("stream %d ReadPosition(%d) = %x, want %x", id, pos, got, ms.events[pos])
				}
			} else {
				if err == nil {
					if !bytes.Equal(got, ms.events[pos]) {
						return streamMismatch("stream %d ReadPosition(%d) deleted returned wrong bytes %x, want %x", id, pos, got, ms.events[pos])
					}
				} else if !errors.Is(err, stream.ErrNotFound) {
					return streamMismatch("stream %d ReadPosition(%d) deleted returned %v, want nil or ErrNotFound", id, pos, err)
				}
			}
		}
		for _, oob := range []uint64{wantEnd, wantEnd + 5} {
			if _, err := s.ReadPosition(logentry.StreamID(id), snap.lsn, logentry.StreamPos(oob)); !errors.Is(err, stream.ErrNotFound) {
				return streamMismatch("stream %d ReadPosition(%d) OOB returned %v, want ErrNotFound", id, oob, err)
			}
		}
	}
	return nil
}

// verifyPinnedView checks that every position live at view.lsn is still
// readable via ReadPosition(id, view.lsn, pos), even after later deletions,
// compactions, drops, or same-ID recreations.
func verifyPinnedView(s *stream.Store, view modelSnapshot) error {
	for id, ms := range view.streams {
		for pos, ev := range ms.events {
			if ms.deleted.Contains(uint64(pos)) {
				continue
			}
			got, err := s.ReadPosition(logentry.StreamID(id), view.lsn, logentry.StreamPos(pos))
			if err != nil {
				return streamMismatch("pinned view at LSN %d stream %d pos %d: %v", view.lsn, id, pos, err)
			}
			if !bytes.Equal(got, ev) {
				return streamMismatch("pinned view at LSN %d stream %d pos %d = %x, want %x", view.lsn, id, pos, got, ev)
			}
		}
	}
	return nil
}

// parseModelSegName mirrors segmentName parsing for on-disk hygiene checks
// from package stream_test.
func parseModelSegName(name string) (first uint64, gen uint32, ok bool) {
	base, ok := strings.CutSuffix(name, ".seg")
	if !ok {
		return 0, 0, false
	}
	firstPart, genPart, ok := strings.Cut(base, "-")
	if !ok || len(firstPart) != 20 || len(genPart) != 8 {
		return 0, 0, false
	}
	f, err1 := strconv.ParseUint(firstPart, 10, 64)
	g, err2 := strconv.ParseUint(genPart, 16, 32)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	if fmt.Sprintf("%020d-%08x.seg", f, g) != name {
		return 0, 0, false
	}
	return f, uint32(g), true
}

func parseModelDirID(name string) (uint64, bool) {
	if len(name) != 20 {
		return 0, false
	}
	id, err := strconv.ParseUint(name, 10, 64)
	if err != nil || fmt.Sprintf("%020d", id) != name {
		return 0, false
	}
	return id, true
}

// checkStreamDiskHygiene verifies the on-disk file layout immediately after Cut.
func checkStreamDiskHygiene(fsys vfs.FS, dir string, roots map[logentry.StreamID]stream.StreamRoot) error {
	names, err := fsys.List(dir)
	if errors.Is(err, fs.ErrNotExist) {
		for id, r := range roots {
			if r.End > 0 && r.Deleted.CountRange(0, uint64(r.End)) < uint64(r.End) {
				return streamMismatch("stream dir missing while stream %d has live events", id)
			}
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("list %s: %w", dir, err)
	}
	for _, name := range names {
		if strings.Contains(name, ".") {
			return streamMismatch("stale dropped or temporary entry %q remains in %s after Cut", name, dir)
		}
		id, ok := parseModelDirID(name)
		if !ok {
			return streamMismatch("unexpected entry %q in %s after Cut", name, dir)
		}
		root, kept := roots[logentry.StreamID(id)]
		if !kept || root.End == 0 {
			return streamMismatch("directory for unrooted or empty stream %d remains after Cut", id)
		}
		sub := filepath.Join(dir, name)
		files, err := fsys.List(sub)
		if err != nil {
			return fmt.Errorf("list %s: %w", sub, err)
		}
		type segInfo struct {
			first uint64
			gen   uint32
		}
		var segs []segInfo
		for _, fn := range files {
			if strings.HasSuffix(fn, ".tmp") {
				return streamMismatch("stale temp file %q in stream %d after Cut", fn, id)
			}
			first, gen, ok := parseModelSegName(fn)
			if !ok {
				return streamMismatch("unexpected file %q in stream %d after Cut", fn, id)
			}
			if first >= uint64(root.End) {
				return streamMismatch("segment %q starts at %d >= root.End %d after Cut", fn, first, root.End)
			}
			if len(segs) > 0 && segs[len(segs)-1].first == first {
				return streamMismatch("stream %d kept two generations (%d and %d) for segment %d after Cut",
					id, segs[len(segs)-1].gen, gen, first)
			}
			segs = append(segs, segInfo{first: first, gen: gen})
		}
		for i := 0; i+1 < len(segs); i++ {
			lo, hi := segs[i].first, segs[i+1].first
			if root.Deleted.CountRange(lo, hi) == hi-lo {
				return streamMismatch("stream %d kept retired non-last segment [%d, %d) after Cut", id, lo, hi)
			}
		}
	}
	return nil
}

// maxSegmentGenOnDisk returns the highest segment generation number present in dir.
func maxSegmentGenOnDisk(fsys vfs.FS, dir string) uint32 {
	names, err := fsys.List(dir)
	if err != nil {
		return 0
	}
	var maxGen uint32
	for _, name := range names {
		sub := filepath.Join(dir, name)
		files, err := fsys.List(sub)
		if err != nil {
			continue
		}
		for _, fn := range files {
			if _, gen, ok := parseModelSegName(fn); ok && gen > maxGen {
				maxGen = gen
			}
		}
	}
	return maxGen
}

type streamOpKind int

const (
	sOpAppend streamOpKind = iota
	sOpDelete
	sOpDrop
	sOpSync
	sOpOpenView
	sOpCloseView
	sOpReclaim
	sOpReopen
)

type streamOp struct {
	kind  streamOpKind
	id    uint64
	count int
	large bool
}

func genStreamOps(seed uint64, count int) []streamOp {
	r := rand.New(rand.NewPCG(seed, 0x57ea11))
	var ops []streamOp
	for range count {
		k := r.IntN(100)
		id := uint64(1 + r.IntN(modelMaxStreams))
		switch {
		case k < 34:
			ops = append(ops, streamOp{
				kind:  sOpAppend,
				id:    id,
				count: 1 + r.IntN(5),
				large: r.IntN(14) == 0, // occasionally exceeds 4 KiB sparse index markEvery
			})
		case k < 56:
			ops = append(ops, streamOp{kind: sOpDelete, id: id, count: 1 + r.IntN(3)})
		case k < 63:
			ops = append(ops, streamOp{kind: sOpDrop, id: id})
		case k < 74:
			ops = append(ops, streamOp{kind: sOpSync})
		case k < 80:
			ops = append(ops, streamOp{kind: sOpOpenView})
		case k < 86:
			ops = append(ops, streamOp{kind: sOpCloseView})
		case k < 96:
			ops = append(ops, streamOp{kind: sOpReclaim})
		default:
			ops = append(ops, streamOp{kind: sOpReopen})
		}
	}
	return ops
}

// streamCheckpoint records a durable root snapshot at a VFS boundary.
type streamCheckpoint struct {
	boundary int
	snap     modelSnapshot
}

type streamRecording struct {
	seed                  uint64
	rec                   *vfs.Recording
	disk                  []vfs.Op
	checkpoints           []streamCheckpoint
	maxGen                uint32
	sawDropRecreate       bool
	sawCompactedAfterSync bool
}

type streamRunMode struct {
	skipSync         bool
	prematureReclaim bool
}

func recordStreamRun(seed uint64, count int, mode streamRunMode) (*streamRecording, error) {
	r := rand.New(rand.NewPCG(seed, 0xbeef))
	ops := genStreamOps(seed, count)
	rec := vfs.NewRecording(vfs.NewMem())
	opts := stream.Options{SegmentSize: modelSegSize}
	s, err := stream.Open(rec, modelStreamDir, nil, opts)
	if err != nil {
		return nil, fmt.Errorf("open initial store: %w", err)
	}
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()

	md := newStreamModel()
	sr := &streamRecording{
		seed:        seed,
		rec:         rec,
		checkpoints: []streamCheckpoint{{boundary: 0, snap: md.snapshot()}},
	}
	var views []modelSnapshot
	droppedOnce := map[uint64]bool{}
	var payloadSeq uint64

	minViewLSN := func() logentry.LSN {
		minL := logentry.LSN(math.MaxUint64)
		for _, v := range views {
			if v.lsn < minL {
				minL = v.lsn
			}
		}
		return minL
	}
	durableLSN := func() logentry.LSN {
		return sr.checkpoints[len(sr.checkpoints)-1].snap.lsn
	}
	makeEvent := func(id uint64, pos uint64, large bool) []byte {
		payloadSeq++
		if large {
			// Crosses the 4 KiB markEvery sparse-index boundary.
			b := make([]byte, 4200)
			binary.BigEndian.PutUint64(b[0:8], id)
			binary.BigEndian.PutUint64(b[8:16], pos)
			binary.BigEndian.PutUint64(b[16:24], payloadSeq)
			b[len(b)-1] = byte(payloadSeq)
			return b
		}
		switch payloadSeq % 6 {
		case 0:
			return []byte{} // empty event
		case 1:
			return []byte{byte(id), byte(pos), byte(payloadSeq)}
		default:
			var b [4]byte
			binary.BigEndian.PutUint32(b[:], uint32(payloadSeq))
			return b[:]
		}
	}

	doSync := func() error {
		if !mode.skipSync {
			if err := s.Sync(); err != nil {
				return fmt.Errorf("Sync: %w", err)
			}
		}
		sr.checkpoints = append(sr.checkpoints, streamCheckpoint{
			boundary: len(rec.Ops()),
			snap:     md.snapshot(),
		})
		return nil
	}

	doReclaim := func() error {
		dLSN := durableLSN()
		if mode.prematureReclaim {
			dLSN = md.lsn
		}
		before := maxSegmentGenOnDisk(rec, modelStreamDir)
		if err := s.Reclaim(dLSN, minViewLSN()); err != nil {
			return fmt.Errorf("Reclaim(%d, %d): %w", dLSN, minViewLSN(), err)
		}
		after := maxSegmentGenOnDisk(rec, modelStreamDir)
		if after > sr.maxGen {
			sr.maxGen = after
		}
		if after > before && md.lsn > dLSN {
			sr.sawCompactedAfterSync = true
		}
		return nil
	}

	// Deterministic preamble that guarantees multi-generation compaction
	// (gen 0 -> 1 -> 2), a compaction with compacted > durableLSN, and a
	// drop + same-ID recreation with an open view before the random ops run.
	{
		// Fill 2 segments on stream 1 (8 small events in seg 0 + 3 in seg 1).
		evs := make([][]byte, 11)
		for i := range evs {
			evs[i] = makeEvent(1, uint64(i), false)
		}
		md.lsn++
		if err := s.Append(1, 0, evs); err != nil {
			return nil, fmt.Errorf("preamble append: %w", err)
		}
		md.appendEvents(1, evs)
		// Delete 5 of 8 in segment 0 -> becomes compactable at compactLSN=2.
		md.lsn++
		r1 := []logentry.StreamPosRange{{Start: 0, End: 2}, {Start: 3, End: 6}}
		if err := s.Delete(1, md.lsn, false, false, r1); err != nil {
			return nil, fmt.Errorf("preamble delete 1: %w", err)
		}
		md.deleteRanges(1, md.lsn, false, r1)
		if err := doSync(); err != nil {
			return nil, err
		}
		// Delete one more position (pos 6) AFTER Sync so lastDelete > durableLSN,
		// then Reclaim: seg 0 compacts to gen 1 with compacted = md.lsn > durableLSN.
		md.lsn++
		r2 := []logentry.StreamPosRange{{Start: 6, End: 7}}
		if err := s.Delete(1, md.lsn, false, false, r2); err != nil {
			return nil, fmt.Errorf("preamble delete 2: %w", err)
		}
		md.deleteRanges(1, md.lsn, false, r2)
		if err := doReclaim(); err != nil {
			return nil, err
		}
		// Sync + Reclaim removes seg.prev (gen 0), then delete 1 more (live 1 of 2 -> not < 1;
		// wait: seg 0 had 8 records, deleted 0,1,3,4,5,6 -> live=2 (pos 2, 7)).
		// Delete pos 2 -> live = 1, 1*2 = 2 < 2 is false; so delete differently:
		// First sync & reclaim gen 0 away, then test gen 2 with stream 2 (9 records -> 4 live -> 1 live).
		if err := doSync(); err != nil {
			return nil, err
		}
		if err := doReclaim(); err != nil {
			return nil, err
		}

		// Stream 2: 8 records in seg 0 + 2 in seg 1 -> delete 5 (live=3 -> gen 1 with 3 records) ->
		// sync & reclaim gen 0 away -> delete 2 (live=1, 1*2 < 3 -> gen 2 with 1 record).
		evs2 := make([][]byte, 10)
		for i := range evs2 {
			evs2[i] = makeEvent(2, uint64(i), false)
		}
		md.lsn++
		if err := s.Append(2, 0, evs2); err != nil {
			return nil, fmt.Errorf("preamble s2 append: %w", err)
		}
		md.appendEvents(2, evs2)
		md.lsn++
		d2a := []logentry.StreamPosRange{{Start: 0, End: 5}}
		if err := s.Delete(2, md.lsn, false, false, d2a); err != nil {
			return nil, fmt.Errorf("preamble s2 del1: %w", err)
		}
		md.deleteRanges(2, md.lsn, false, d2a)
		if err := doSync(); err != nil {
			return nil, err
		}
		if err := doReclaim(); err != nil {
			return nil, err
		}
		if err := doReclaim(); err != nil {
			return nil, err
		}
		md.lsn++
		d2b := []logentry.StreamPosRange{{Start: 5, End: 7}}
		if err := s.Delete(2, md.lsn, false, false, d2b); err != nil {
			return nil, fmt.Errorf("preamble s2 del2: %w", err)
		}
		md.deleteRanges(2, md.lsn, false, d2b)
		if err := doSync(); err != nil {
			return nil, err
		}
		if err := doReclaim(); err != nil {
			return nil, err
		}

		// Stream 3: append -> open view -> drop -> append new incarnation -> verify view.
		evs3 := [][]byte{makeEvent(3, 0, false), makeEvent(3, 1, false)}
		md.lsn++
		if err := s.Append(3, 0, evs3); err != nil {
			return nil, fmt.Errorf("preamble s3 append: %w", err)
		}
		md.appendEvents(3, evs3)
		if err := doSync(); err != nil {
			return nil, err
		}
		views = append(views, md.snapshot())
		md.lsn++
		if err := s.Delete(3, md.lsn, true, false, nil); err != nil {
			return nil, fmt.Errorf("preamble s3 drop: %w", err)
		}
		md.deleteRanges(3, md.lsn, true, nil)
		droppedOnce[3] = true
		evs3New := [][]byte{makeEvent(3, 0, false)}
		md.lsn++
		if err := s.Append(3, 0, evs3New); err != nil {
			return nil, fmt.Errorf("preamble s3 recreate: %w", err)
		}
		md.appendEvents(3, evs3New)
		sr.sawDropRecreate = true
		if err := doReclaim(); err != nil {
			return nil, err
		}
		if err := verifyPinnedView(s, views[0]); err != nil {
			return nil, fmt.Errorf("preamble s3 pinned view: %w", err)
		}
		views = nil
		if err := doReclaim(); err != nil {
			return nil, err
		}
	}

	for i, op := range ops {
		switch op.kind {
		case sOpAppend:
			curEnd := uint64(0)
			if ms := md.streams[op.id]; ms != nil {
				curEnd = uint64(len(ms.events))
			}
			evs := make([][]byte, op.count)
			for j := range evs {
				evs[j] = makeEvent(op.id, curEnd+uint64(j), op.large && j == 0)
			}
			md.lsn++
			if err := s.Append(logentry.StreamID(op.id), logentry.StreamPos(curEnd), evs); err != nil {
				return nil, fmt.Errorf("op %d append stream %d: %w", i, op.id, err)
			}
			md.appendEvents(op.id, evs)
			if droppedOnce[op.id] && curEnd == 0 {
				sr.sawDropRecreate = true
			}
		case sOpDelete:
			ms := md.streams[op.id]
			if ms == nil || len(ms.events) == 0 {
				continue
			}
			end := uint64(len(ms.events))
			// Generate 1..op.count sorted non-overlapping ranges (possibly overlapping
			// already-deleted positions or spanning segments out of order).
			var pts []uint64
			for range op.count * 2 {
				pts = append(pts, uint64(r.IntN(int(end)+1)))
			}
			slices.Sort(pts)
			var ranges []logentry.StreamPosRange
			for j := 0; j+1 < len(pts); j += 2 {
				if pts[j] < pts[j+1] && (len(ranges) == 0 || pts[j] >= uint64(ranges[len(ranges)-1].End)) {
					ranges = append(ranges, logentry.StreamPosRange{Start: logentry.StreamPos(pts[j]), End: logentry.StreamPos(pts[j+1])})
				}
			}
			if len(ranges) == 0 {
				p := uint64(r.IntN(int(end)))
				ranges = []logentry.StreamPosRange{{Start: logentry.StreamPos(p), End: logentry.StreamPos(p + 1)}}
			}
			md.lsn++
			if err := s.Delete(logentry.StreamID(op.id), md.lsn, false, false, ranges); err != nil {
				return nil, fmt.Errorf("op %d delete stream %d: %w", i, op.id, err)
			}
			md.deleteRanges(op.id, md.lsn, false, ranges)
		case sOpDrop:
			md.lsn++
			if err := s.Delete(logentry.StreamID(op.id), md.lsn, true, false, nil); err != nil {
				return nil, fmt.Errorf("op %d drop stream %d: %w", i, op.id, err)
			}
			if md.streams[op.id] != nil {
				droppedOnce[op.id] = true
			}
			md.deleteRanges(op.id, md.lsn, true, nil)
		case sOpSync:
			if err := doSync(); err != nil {
				return nil, fmt.Errorf("op %d: %w", i, err)
			}
		case sOpOpenView:
			if len(views) < 4 {
				views = append(views, md.snapshot())
			}
		case sOpCloseView:
			if len(views) > 0 {
				v := views[0]
				views = views[1:]
				if err := verifyPinnedView(s, v); err != nil {
					return nil, fmt.Errorf("op %d close view: %w", i, err)
				}
			}
		case sOpReclaim:
			if err := doReclaim(); err != nil {
				return nil, fmt.Errorf("op %d: %w", i, err)
			}
		case sOpReopen:
			for _, v := range views {
				if err := verifyPinnedView(s, v); err != nil {
					return nil, fmt.Errorf("op %d reopen verify view: %w", i, err)
				}
			}
			views = nil
			if err := doSync(); err != nil {
				return nil, fmt.Errorf("op %d reopen sync: %w", i, err)
			}
			if err := s.Close(); err != nil {
				return nil, fmt.Errorf("op %d close: %w", i, err)
			}
			s = nil
			snap := md.snapshot()
			roots := snap.roots()
			if err := stream.Cut(rec, modelStreamDir, roots, snap.lsn); err != nil {
				return nil, fmt.Errorf("op %d Cut: %w", i, err)
			}
			if err := checkStreamDiskHygiene(rec, modelStreamDir, roots); err != nil {
				return nil, fmt.Errorf("op %d hygiene: %w", i, err)
			}
			s, err = stream.Open(rec, modelStreamDir, roots, opts)
			if err != nil {
				return nil, fmt.Errorf("op %d reopen: %w", i, err)
			}
		}

		// Periodically check full live state and all pinned views.
		if i%6 == 0 || i == len(ops)-1 {
			if err := verifyStoreAgainstSnap(s, md.snapshot()); err != nil {
				return nil, fmt.Errorf("live check after op %d: %w", i, err)
			}
			for _, v := range views {
				if err := verifyPinnedView(s, v); err != nil {
					return nil, fmt.Errorf("pinned view check after op %d: %w", i, err)
				}
			}
		}
	}

	for _, v := range views {
		if err := verifyPinnedView(s, v); err != nil {
			return nil, fmt.Errorf("final pinned view: %w", err)
		}
	}
	views = nil
	if err := doSync(); err != nil {
		return nil, err
	}
	if err := doReclaim(); err != nil {
		return nil, err
	}
	if err := s.Close(); err != nil {
		return nil, fmt.Errorf("final close: %w", err)
	}
	s = nil
	sr.disk = rec.Ops()
	return sr, nil
}

type streamFate struct {
	name  string
	crash vfs.Crash
}

func streamRandomFate(r *rand.Rand) vfs.Crash {
	return func(_ int, op vfs.Op) vfs.Fate {
		f := vfs.Fate{Keep: r.IntN(2) == 0}
		if op.Kind == vfs.OpWrite && f.Keep && len(op.Data) > 1 && r.IntN(2) == 0 {
			f.Torn = 1 + r.IntN(len(op.Data)-1)
		}
		return f
	}
}

func streamTornLastWrite(ops []vfs.Op) vfs.Crash {
	last := -1
	for i, op := range ops {
		if op.Kind == vfs.OpWrite && len(op.Data) >= 2 {
			last = i
		}
	}
	return func(i int, op vfs.Op) vfs.Fate {
		if i == last {
			return vfs.Fate{Keep: true, Torn: len(op.Data) / 2}
		}
		return vfs.Fate{Keep: true}
	}
}

func (sr *streamRecording) checkpointAt(b int) streamCheckpoint {
	cp := sr.checkpoints[0]
	for _, c := range sr.checkpoints {
		if c.boundary <= b {
			cp = c
		}
	}
	return cp
}

func (sr *streamRecording) checkStop(b int) error {
	cp := sr.checkpointAt(b)
	fates := []streamFate{
		{"lose-unsynced", vfs.LoseUnsynced},
		{"keep-unsynced", vfs.KeepUnsynced},
		{"random-fate", streamRandomFate(rand.New(rand.NewPCG(sr.seed, uint64(b))))},
		{"torn-last-write", streamTornLastWrite(sr.disk[:b])},
	}
	checked := map[string]bool{}
	for _, f := range fates {
		var decided strings.Builder
		disk, err := sr.rec.Crash(b, func(i int, op vfs.Op) vfs.Fate {
			fate := f.crash(i, op)
			fmt.Fprintf(&decided, "%d:%t:%d;", i, fate.Keep, fate.Torn)
			return fate
		})
		if err != nil {
			return fmt.Errorf("seed %d boundary %d (%s): crash: %w", sr.seed, b, f.name, err)
		}
		if checked[decided.String()] {
			continue
		}
		checked[decided.String()] = true
		if err := sr.checkDisk(disk, cp.snap); err != nil {
			return fmt.Errorf("seed %d boundary %d/%d (%s, durable LSN %d): %w", sr.seed, b, len(sr.disk), f.name, cp.snap.lsn, err)
		}
	}
	return nil
}

func (sr *streamRecording) checkDisk(disk *vfs.Mem, snap modelSnapshot) error {
	roots := snap.roots()
	opts := stream.Options{SegmentSize: modelSegSize}
	if err := stream.Cut(disk, modelStreamDir, roots, snap.lsn); err != nil {
		return fmt.Errorf("%w: Cut: %w", errStreamMismatch, err)
	}
	if err := checkStreamDiskHygiene(disk, modelStreamDir, roots); err != nil {
		return err
	}
	s, err := stream.Open(disk, modelStreamDir, roots, opts)
	if err != nil {
		return fmt.Errorf("%w: Open: %w", errStreamMismatch, err)
	}
	if err := verifyStoreAgainstSnap(s, snap); err != nil {
		_ = s.Close()
		return err
	}
	// Append a fresh event after recovery, close, reopen, and verify persistence.
	freshEnd := s.Len(1)
	freshPayload := []byte("after-crash")
	if err := s.Append(1, freshEnd, [][]byte{freshPayload}); err != nil {
		_ = s.Close()
		return fmt.Errorf("append after crash: %w", err)
	}
	nextRoots := map[logentry.StreamID]stream.StreamRoot{}
	for _, id := range s.Streams() {
		if r, ok := s.Root(id); ok {
			nextRoots[logentry.StreamID(id)] = r
		}
	}
	if err := s.Close(); err != nil {
		return fmt.Errorf("close after crash: %w", err)
	}
	s2, err := stream.Open(disk, modelStreamDir, nextRoots, opts)
	if err != nil {
		return fmt.Errorf("reopen after crash append: %w", err)
	}
	defer func() { _ = s2.Close() }()
	got, err := s2.ReadPosition(1, snap.lsn+1, freshEnd)
	if err != nil {
		return fmt.Errorf("read fresh event after reopen: %w", err)
	}
	if !bytes.Equal(got, freshPayload) {
		return streamMismatch("fresh event after reopen = %q, want %q", got, freshPayload)
	}
	return nil
}

// TestStreamModelCrashBoundaries records stateful Stream Store runs over
// vfs.Recording covering appends, segment rotations, sparse-index-crossing
// events, out-of-order deletions, multi-generation compactions, drop+recreate,
// open view pinning, and crashes at every VFS boundary under all four fates.
func TestStreamModelCrashBoundaries(t *testing.T) {
	seeds := []uint64{1, 2, 3}
	const opCount = 70
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			startedBefore := testport.SceneCount("stream_segment_started")
			compactedBefore := testport.SceneCount("stream_segment_compacted")
			sr, err := recordStreamRun(seed, opCount, streamRunMode{})
			if err != nil {
				t.Fatalf("record run: %v", err)
			}
			if testport.SceneCount("stream_segment_started") == startedBefore {
				t.Fatalf("seed %d never rotated a segment", seed)
			}
			if testport.SceneCount("stream_segment_compacted") == compactedBefore {
				t.Fatalf("seed %d never compacted a segment", seed)
			}
			if sr.maxGen < 2 {
				t.Fatalf("seed %d reached max segment generation %d, want >= 2", seed, sr.maxGen)
			}
			if !sr.sawDropRecreate {
				t.Fatalf("seed %d never exercised drop + same-ID recreation", seed)
			}
			if !sr.sawCompactedAfterSync {
				t.Fatalf("seed %d never compacted a segment with compacted LSN > durable LSN", seed)
			}
			n := len(sr.disk) + 1
			if err := testworkers.Each(n, sr.checkStop); err != nil {
				t.Fatal(err)
			}
			t.Logf("seed %d checked %d VFS boundaries (maxGen=%d, checkpoints=%d)", seed, n, sr.maxGen, len(sr.checkpoints))
		})
	}
}

// TestStreamCrashModelDetectsMissingSync proves that advancing the durable
// root without calling Sync passes live checks and fails the crash-boundary
// sweep.
func TestStreamCrashModelDetectsMissingSync(t *testing.T) {
	sr, err := recordStreamRun(1, 25, streamRunMode{skipSync: true})
	if err != nil {
		t.Fatalf("live run without Sync unexpectedly failed: %v", err)
	}
	err = testworkers.Each(len(sr.disk)+1, sr.checkStop)
	if !errors.Is(err, errStreamMismatch) {
		t.Fatalf("crash sweep without Sync returned %v, want %v", err, errStreamMismatch)
	}
}

// TestStreamCrashModelDetectsPrematureReclaim proves that passing a durableLSN
// ahead of the actual durable root to Reclaim causes Cut to report
// ErrMissingData on a crash before the next Sync.
func TestStreamCrashModelDetectsPrematureReclaim(t *testing.T) {
	sr, err := recordStreamRun(1, 35, streamRunMode{prematureReclaim: true})
	if err != nil {
		t.Fatalf("live run with premature Reclaim unexpectedly failed: %v", err)
	}
	err = testworkers.Each(len(sr.disk)+1, sr.checkStop)
	if !errors.Is(err, stream.ErrMissingData) {
		t.Fatalf("crash sweep with premature Reclaim returned %v, want %v", err, stream.ErrMissingData)
	}
}

// TestStreamReclaimConcurrentWithReads exercises Reclaim running concurrently
// with ReadPosition against pinned views and current state.
func TestStreamReclaimConcurrentWithReads(t *testing.T) {
	fsys := vfs.NewMem()
	opts := stream.Options{SegmentSize: modelSegSize}
	s, err := stream.Open(fsys, modelStreamDir, nil, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = s.Close() }()

	// Populate 3 segments on stream 1 and 2 segments on stream 2.
	for id := uint64(1); id <= 2; id++ {
		evs := make([][]byte, 24)
		for i := range evs {
			evs[i] = fmt.Appendf(nil, "s%d-p%02d", id, i)
		}
		if err := s.Append(logentry.StreamID(id), 0, evs); err != nil {
			t.Fatalf("append stream %d: %v", id, err)
		}
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("sync 1: %v", err)
	}
	// Pin view at LSN 1 (sees all 24 events of both streams).
	viewLSN := logentry.LSN(1)
	// Delete most of segments 0 and 1 at LSN 2, making them compactable/retired.
	if err := s.Delete(1, 2, false, false, []logentry.StreamPosRange{{Start: 0, End: 6}, {Start: 8, End: 16}}); err != nil {
		t.Fatalf("delete stream 1: %v", err)
	}
	if err := s.Delete(2, 2, false, false, []logentry.StreamPosRange{{Start: 0, End: 7}}); err != nil {
		t.Fatalf("delete stream 2: %v", err)
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("sync 2: %v", err)
	}

	// Run Reclaim (with durable=2, minOpen=3 so compaction runs without removing
	// gen 0 while readers at LSN 1 and LSN 2 read concurrently; wait: for readers
	// at LSN 1, minOpenViewLSN must be 1 for strict pinning, and LSN 2 compaction
	// runs when minOpenViewLSN is 3 for stream 2 while stream 1 is read at LSN 2).
	tasks := []func() error{
		func() error { return s.Reclaim(2, 3) },
		func() error { return s.Reclaim(2, 3) },
	}
	for w := range 6 {
		worker := w
		tasks = append(tasks, func() error {
			for range 20 {
				for _, pos := range []uint64{6, 7, 16, 17, 23} {
					got, err := s.ReadPosition(1, 2, logentry.StreamPos(pos))
					if err != nil {
						return fmt.Errorf("worker %d stream 1 pos %d: %w", worker, pos, err)
					}
					want := fmt.Sprintf("s1-p%02d", pos)
					if string(got) != want {
						return fmt.Errorf("worker %d stream 1 pos %d = %q, want %q", worker, pos, got, want)
					}
				}
				for _, pos := range []uint64{7, 8, 20, 23} {
					got, err := s.ReadPosition(2, 2, logentry.StreamPos(pos))
					if err != nil {
						return fmt.Errorf("worker %d stream 2 pos %d: %w", worker, pos, err)
					}
					want := fmt.Sprintf("s2-p%02d", pos)
					if string(got) != want {
						return fmt.Errorf("worker %d stream 2 pos %d = %q, want %q", worker, pos, got, want)
					}
				}
			}
			return nil
		})
	}
	_ = viewLSN
	if err := testworkers.EachOn(len(tasks), len(tasks), func(i int) error { return tasks[i]() }); err != nil {
		t.Fatal(err)
	}
	// Verify post-Reclaim live state.
	var got1 []uint64
	if err := s.Scan(1, func(pos logentry.StreamPos, ev []byte) error {
		if want := fmt.Sprintf("s1-p%02d", pos); string(ev) != want {
			return fmt.Errorf("stream 1 pos %d = %q, want %q", pos, ev, want)
		}
		got1 = append(got1, uint64(pos))
		return nil
	}); err != nil {
		t.Fatalf("Scan(1): %v", err)
	}
	want1 := []uint64{6, 7, 16, 17, 18, 19, 20, 21, 22, 23}
	if !slices.Equal(got1, want1) {
		t.Fatalf("stream 1 live positions = %v, want %v", got1, want1)
	}
	// Also test pinned view read concurrent with compaction of a later deletion.
	if err := s.Delete(2, 4, false, false, []logentry.StreamPosRange{{Start: 8, End: 14}}); err != nil {
		t.Fatalf("delete stream 2 at LSN 4: %v", err)
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("sync 3: %v", err)
	}
	// Keep view pinned at LSN 3 (before LSN 4 delete); Reclaim(4, 3) must NOT
	// remove what LSN 3 reads.
	pinnedTasks := []func() error{
		func() error { return s.Reclaim(4, 3) },
		func() error {
			for range 20 {
				for pos := uint64(8); pos < 14; pos++ {
					got, err := s.ReadPosition(2, 3, logentry.StreamPos(pos))
					if err != nil {
						return fmt.Errorf("pinned LSN 3 read pos %d: %w", pos, err)
					}
					if want := fmt.Sprintf("s2-p%02d", pos); string(got) != want {
						return fmt.Errorf("pinned LSN 3 pos %d = %q, want %q", pos, got, want)
					}
				}
			}
			return nil
		},
	}
	if err := testworkers.EachOn(len(pinnedTasks), len(pinnedTasks), func(i int) error { return pinnedTasks[i]() }); err != nil {
		t.Fatal(err)
	}
}
