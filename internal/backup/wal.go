package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/opt"
)

const walFrameOverhead = 4 + 4 + 4 // metaLen + entryLen + crc32c

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

var errWALBatchFull = errors.New("wal batch reached size bound")

// EncodeWALFrame appends one CRC-32C-checked WAL backup frame to dst.
func EncodeWALFrame(dst []byte, meta backupfmt.WalEntryMeta, entryBytes []byte) ([]byte, error) {
	metaBytes, err := backupfmt.EncodeWalEntryMeta(meta)
	if err != nil {
		return nil, err
	}
	if len(metaBytes) > math.MaxUint32 {
		return nil, fmt.Errorf("encode backup WAL frame: metadata size %d exceeds uint32", len(metaBytes))
	}
	if len(entryBytes) > math.MaxUint32 {
		return nil, fmt.Errorf("encode backup WAL frame: entry size %d exceeds uint32", len(entryBytes))
	}
	start := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(metaBytes)))
	dst = append(dst, metaBytes...)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(entryBytes)))
	dst = append(dst, entryBytes...)
	crc := crc32.Checksum(dst[start:], crc32cTable)
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}

// DecodedWALFrame holds one decoded WAL backup frame and its byte offset
// within the segment payload.
type DecodedWALFrame struct {
	Offset int
	Meta   backupfmt.WalEntryMeta
	Entry  []byte
}

// DecodeWALFrames decodes and verifies every frame inside a backup WAL segment
// payload.
func DecodeWALFrames(payload []byte) ([]DecodedWALFrame, error) {
	var out []DecodedWALFrame
	off := 0
	for off < len(payload) {
		frameStart := off
		if len(payload)-off < 4 {
			return nil, fmt.Errorf("decode backup WAL frame at offset %d: truncated metadata length", frameStart)
		}
		metaLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if metaLen < 0 || len(payload)-off < metaLen+4 {
			return nil, fmt.Errorf("decode backup WAL frame at offset %d: truncated metadata (%d bytes)", frameStart, metaLen)
		}
		metaBytes := payload[off : off+metaLen]
		off += metaLen
		entryLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if entryLen < 0 || len(payload)-off < entryLen+4 {
			return nil, fmt.Errorf("decode backup WAL frame at offset %d: truncated entry (%d bytes)", frameStart, entryLen)
		}
		entryBytes := payload[off : off+entryLen]
		off += entryLen
		wantCRC := binary.LittleEndian.Uint32(payload[off : off+4])
		gotCRC := crc32.Checksum(payload[frameStart:off], crc32cTable)
		off += 4
		if gotCRC != wantCRC {
			return nil, fmt.Errorf("decode backup WAL frame at offset %d: crc32c mismatch: got %08x, want %08x", frameStart, gotCRC, wantCRC)
		}
		meta, err := backupfmt.DecodeWalEntryMeta(metaBytes)
		if err != nil {
			return nil, fmt.Errorf("decode backup WAL frame at offset %d: %w", frameStart, err)
		}
		out = append(out, DecodedWALFrame{
			Offset: frameStart,
			Meta:   meta,
			Entry:  bytes.Clone(entryBytes),
		})
	}
	return out, nil
}

// inlineWALBytes is the size up to which the WAL of a commit rides inside the
// commit object itself.
const inlineWALBytes = 256 << 10

// walPass collects what one commit adds. Its cut is one time for all shards,
// and it takes only entries up to the cut.
type walPass struct {
	cut             time.Time
	startedMono     time.Time
	shards          []ids.ShardID
	ends            map[ids.ShardID]logentry.LSN
	bytes           map[ids.ShardID]int64
	holes           map[ids.ShardID]logentry.LSN
	newHoleShard    opt.Val[ids.ShardID]
	wal             []backupfmt.CommitWAL
	inline          int
	baseTarget      *baseUploadState
	basePostCut     int64
	uploadedPostCut map[ids.ShardID]int64
}

// startPass starts a pass up to cut when a commit is due. Without force, a
// commit is due for a new entry, a waiting base, a retention proof commit, or
// keepaliveInterval.
func (s *Shipper) startPass(cut time.Time, force bool) {
	now := s.now()
	made, _ := s.led.Made()
	p := &walPass{
		cut:             cut,
		startedMono:     now.mono,
		shards:          s.host.ShardIDs(),
		ends:            maps.Clone(s.ends),
		bytes:           maps.Clone(s.bytes),
		holes:           maps.Clone(s.holes),
		baseTarget:      s.base,
		uploadedPostCut: map[ids.ShardID]int64{},
	}
	due := force || len(s.uploaded) > 0 || s.gc.waitsForCommit(made) ||
		now.wall.Sub(s.written.wall) >= s.keepaliveInterval ||
		now.mono.Sub(s.written.mono) >= s.keepaliveInterval
	if !due && len(s.holes) == 0 {
		if last, ok := s.led.Last().Get(); ok && !last.Commit.Restorable && cut.UTC().UnixNano() > int64(last.Commit.CutTime) {
			st := s.led.State()
			allHaveBases := len(p.shards) > 0
			for _, id := range p.shards {
				if !baseOf(st, id).IsSome() {
					allHaveBases = false
					break
				}
			}
			if allHaveBases {
				due = true
			}
		}
	}
	for _, id := range p.shards {
		if committed, err := s.host.CommittedLSN(id); err != nil || committed > s.ends[id] {
			due = true
		}
	}
	if due {
		s.pass = p
		return
	}
	proved, hasProved := s.led.Proved()
	if last, ok := s.led.Last().Get(); ok && last.Commit.Restorable && hasProved && proved == made {
		s.noteComplete(now.wall)
	}
}

func (s *Shipper) stepPass(ctx context.Context) error {
	p := s.pass
	if len(p.shards) == 0 {
		s.pass = nil
		return s.commitPass(ctx, p)
	}
	id := p.shards[0]
	committed, err := s.host.CommittedLSN(id)
	if err != nil {
		return err
	}
	var baseCutLSN opt.Val[logentry.LSN]
	if p.baseTarget != nil && p.baseTarget.shard == id {
		baseCutLSN = opt.Some(p.baseTarget.held.LSN())
	}
	var uploadedCutLSN opt.Val[logentry.LSN]
	for _, u := range s.uploaded {
		if u.base.ShardID == id {
			uploadedCutLSN = opt.Some(u.base.CheckpointLSN)
			break
		}
	}
	b, err := s.readWALBatch(ctx, id, p.ends[id], committed, p.cut, baseCutLSN, uploadedCutLSN)
	if gone, ok := errors.AsType[*RangeReclaimedError](err); ok {
		// WAL goes on after the hole; commits stay unrestorable until a base
		// covers past the hole on this shard.
		p.holes[id] = gone.Available - 1
		p.ends[id] = gone.Available - 1
		if !p.newHoleShard.IsSome() {
			p.newHoleShard = opt.Some(id)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if b.last == 0 {
		p.shards = p.shards[1:]
		return nil
	}
	var payload backupfmt.WalPayload
	if p.inline+len(b.payload) <= inlineWALBytes {
		payload = backupfmt.InlineWAL{Frames: b.payload}
		p.inline += len(b.payload)
	} else {
		key, err := s.led.NewWAL(sha256.Sum256(b.payload))
		if err != nil {
			return err
		}
		if err := s.put(ctx, key, b.payload); err != nil {
			return err
		}
		payload = backupfmt.ObjectWAL{Key: key}
	}
	p.wal = append(p.wal, backupfmt.CommitWAL{
		ShardID:  id,
		FirstLSN: b.first,
		LastLSN:  b.last,
		Payload:  payload,
	})
	p.ends[id] = b.last
	p.bytes[id] += int64(len(b.payload))
	p.basePostCut += b.basePostCut
	p.uploadedPostCut[id] += b.uploadedPostCut
	return nil
}

// put creates an object under a new unique name. If the name already exists,
// it holds the same object because no other write reuses that name.
func (s *Shipper) put(ctx context.Context, key backupfmt.ObjectKey, payload []byte) error {
	id, ok := s.ownDBID().Get()
	if !ok {
		return errors.New("put backup object: database ID is unset")
	}
	env, err := backupfmt.EncodeEnvelope(id, payload)
	if err != nil {
		return err
	}
	if err := s.store.PutExclusive(ctx, key, env); err != nil && !errors.Is(err, objstore.ErrAlreadyExists) {
		return err
	}
	return nil
}

func (s *Shipper) commitPass(ctx context.Context, p *walPass) error {
	prevState := s.led.State()
	last, hasLast := s.led.Last().Get()
	nextBases := slices.Clone(prevState.Bases)
	stateChanged := false
	for _, u := range s.uploaded {
		ref := u.base
		id := ref.ShardID
		// A base enters the state only after the commit before reached its cut
		// time and checkpoint LSN, so the base serves every time mapped to
		// this commit.
		if hasLast && (ref.CutTime > last.Commit.CutTime || ref.CheckpointLSN > s.ends[id]) {
			continue
		}
		nextBases = slices.DeleteFunc(nextBases, func(b backupfmt.ShardBase) bool { return b.ShardID == id })
		nextBases = append(nextBases, ref)
		stateChanged = true
		// Keep WAL bytes written after the base's checkpoint LSN counted.
		p.bytes[id] = u.postCutWALBytes + p.uploadedPostCut[id]
		if hole, hasHole := p.holes[id]; hasHole && ref.CheckpointLSN >= hole {
			delete(p.holes, id)
		}
	}
	var newState opt.Val[backupfmt.BaseState]
	var effectiveState backupfmt.BaseState
	if stateChanged {
		effectiveState = backupfmt.BaseState{Bases: nextBases}
		newState = opt.Some(effectiveState)
	} else {
		effectiveState = prevState
	}

	cutNanos := backupfmt.UnixNanos(p.cut.UTC().UnixNano())
	if hasLast && cutNanos < last.Commit.CutTime {
		cutNanos = last.Commit.CutTime
	}
	allShards := s.host.ShardIDs()
	restorable := len(p.holes) == 0
	ends := make([]backupfmt.ShardEnd, 0, len(allShards))
	for _, id := range allShards {
		restorable = restorable && baseOf(effectiveState, id).IsSome()
		var hole opt.Val[logentry.LSN]
		if h, ok := p.holes[id]; ok && h > 0 {
			hole = opt.Some(h)
		}
		ends = append(ends, backupfmt.ShardEnd{
			ShardID:           id,
			LSN:               p.ends[id],
			WalBytesSinceBase: uint64(max(0, p.bytes[id])),
			HoleLSN:           hole,
		})
	}
	// Transitioning back to restorable requires a strictly later cut time.
	if hasLast && !last.Commit.Restorable && restorable && cutNanos <= last.Commit.CutTime {
		restorable = false
	}

	// No entry of this node gets a time up to the cut after a restart.
	if err := s.host.AdvanceWatermarkFloor(p.cut); err != nil {
		return err
	}

	// Commit post-cut WAL deltas to active/waiting bases before calling Commit
	// so retries reuse the same accounting.
	if s.base != nil && s.base == p.baseTarget {
		s.base.postCutWALBytes += p.basePostCut
	}
	for _, u := range s.uploaded {
		if delta := p.uploadedPostCut[u.base.ShardID]; delta > 0 {
			u.postCutWALBytes += delta
		}
	}

	known, hasKnown := s.led.Item()
	hasFloor := hasKnown && known.Item.ItemFloor().IsSome()
	if restorable && !hasFloor && !s.cachedOldestTime.IsSome() {
		if !hasLast {
			if len(effectiveState.Bases) > 0 {
				latest := effectiveState.Bases[0].CutTime
				for _, b := range effectiveState.Bases[1:] {
					latest = max(latest, b.CutTime)
				}
				s.cachedOldestTime = opt.Some(latest)
			}
		} else if !s.cachedRestorableTo.IsSome() {
			s.cachedOldestTime = opt.Some(last.Commit.CutTime + 1)
		}
	}

	writtenAt := instant{wall: time.Unix(0, int64(cutNanos)).UTC(), mono: p.startedMono}
	err := s.led.Commit(ctx, ledger.CommitInput{
		CutTime:    cutNanos,
		Restorable: restorable,
		Ends:       ends,
		WAL:        p.wal,
		NewState:   newState,
	})
	s.flushLedgerEvents(ctx)
	if err != nil {
		return err
	}
	s.written = writtenAt
	if err := s.adopt(ctx, false); err != nil {
		return err
	}
	if restorable {
		s.noteComplete(writtenAt.wall)
	}
	s.updateUnrestorableEvents(ctx, p.newHoleShard, restorable)
	if defectOn(defectBackupReleasesWithoutProof) {
		if rerr := s.releaseEnds(); rerr != nil {
			return rerr
		}
	}
	s.fireHook(hookAfterWALPass, "", backupfmt.ObjectKey{})
	return nil
}

func (s *Shipper) updateUnrestorableEvents(ctx context.Context, newHoleShard opt.Val[ids.ShardID], restorable bool) {
	s.mu.Lock()
	wasUnrestorable := s.unrestorable
	var emitStarted, emitRecovered bool
	if len(s.holes) > 0 && !wasUnrestorable {
		s.unrestorable = true
		emitStarted = true
	} else if wasUnrestorable && len(s.holes) == 0 && restorable {
		s.unrestorable = false
		emitRecovered = true
	}
	s.mu.Unlock()
	if s.logger == nil {
		return
	}
	if emitStarted {
		var shard ids.ShardID
		if sh, ok := newHoleShard.Get(); ok {
			shard = sh
		} else {
			for id := range s.holes {
				shard = id
				break
			}
		}
		s.logger.Log(ctx, events.BackupUnrestorableStarted(shardMsg(shard)))
	}
	if emitRecovered {
		s.logger.Log(ctx, events.BackupUnrestorableRecovered())
	}
}

func baseOf(state backupfmt.BaseState, shard ids.ShardID) opt.Val[backupfmt.ShardBase] {
	for _, b := range state.Bases {
		if b.ShardID == shard {
			return opt.Some(b)
		}
	}
	return opt.None[backupfmt.ShardBase]()
}

// walBatch holds the content of one WAL payload. The zero value has no entry.
type walBatch struct {
	first, last     logentry.LSN
	payload         []byte
	basePostCut     int64
	uploadedPostCut int64
}

// readWALBatch reads entries after afterLSN up to upToLSN with a time up to cut,
// as many as one object holds.
func (s *Shipper) readWALBatch(
	ctx context.Context,
	shardID ids.ShardID,
	afterLSN, upToLSN logentry.LSN,
	cut time.Time,
	baseCutLSN, uploadedCutLSN opt.Val[logentry.LSN],
) (b walBatch, err error) {
	if afterLSN >= upToLSN {
		return walBatch{}, nil
	}
	type pendingFrame struct {
		lsn  logentry.LSN
		meta backupfmt.WalEntryMeta
		data []byte
	}
	skipDefect := defectOn(defectBackupSkipsWALFrame)
	var (
		held    opt.Val[pendingFrame]
		dropped bool
	)
	appendFrame := func(lsn logentry.LSN, meta backupfmt.WalEntryMeta, data []byte) error {
		before := len(b.payload)
		nextPayload, eerr := EncodeWALFrame(b.payload, meta, data)
		if eerr != nil {
			return eerr
		}
		frameBytes := int64(len(nextPayload) - before)
		b.payload = nextPayload
		if b.first == 0 {
			b.first = lsn
		}
		b.last = lsn
		if cutLSN, ok := baseCutLSN.Get(); ok && lsn > cutLSN {
			b.basePostCut += frameBytes
		}
		if cutLSN, ok := uploadedCutLSN.Get(); ok && lsn > cutLSN {
			b.uploadedPostCut += frameBytes
		}
		return nil
	}
	err = s.host.ScanShardRange(ctx, shardID, afterLSN, upToLSN, func(lsn logentry.LSN, data []byte) error {
		entry, derr := logentry.DecodeEntry(lsn, data)
		if derr != nil {
			return fmt.Errorf("decode WAL entry of shard %q at LSN %d: %w", shardID, lsn, derr)
		}
		if entry.LeaderTime.After(cut) || len(b.payload) > 0 && len(b.payload)+len(data)+walFrameOverhead+64 > maxWALObjectBytes {
			return errWALBatchFull
		}
		meta := backupfmt.WalEntryMeta{
			LSN:            lsn,
			Time:           backupfmt.UnixNanos(entry.LeaderTime.UTC().UnixNano()),
			CatalogVersion: ids.CatalogVersion(entry.CatalogVersion),
			ShardMapEpoch:  entry.ShardMapEpoch,
			RefLSN:         entry.RefLSN,
		}
		if skipDefect && !dropped && len(b.payload) > 0 {
			if !held.IsSome() {
				held = opt.Some(pendingFrame{lsn: lsn, meta: meta, data: bytes.Clone(data)})
				return nil
			}
			// Drop the held interior frame only once a subsequent frame fits in
			// this same segment so the gap is strictly interior.
			held = opt.None[pendingFrame]()
			dropped = true
		}
		return appendFrame(lsn, meta, data)
	})
	if h, ok := held.Get(); ok {
		if aerr := appendFrame(h.lsn, h.meta, h.data); aerr != nil {
			return walBatch{}, aerr
		}
	}
	if errors.Is(err, errWALBatchFull) {
		err = nil
	}
	return b, err
}
