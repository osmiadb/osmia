package backup

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

const walFrameOverhead = 4 + 4 + 4 // metaLen + entryLen + crc32c

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

var errWALBatchFull = errors.New("wal batch reached size bound")

var unixEpoch = time.Unix(0, 0).UTC()

type walShardTarget struct {
	id         ids.ShardID
	closedTime time.Time
	targetLSN  logentry.LSN
	skipped    bool
}

type walPassState struct {
	targets  []walShardTarget
	shardIdx int
	finalize bool
}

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

func (s *Shipper) stepWAL(ctx context.Context) (bool, error) {
	myID, err := s.resolveDBID()
	if err != nil {
		return false, err
	}
	s.mu.Lock()
	p := s.activeWAL
	s.mu.Unlock()

	if p == nil {
		shardIDs := s.host.ShardIDs()
		now := s.clk.Now()
		mono := clock.Monotonic()
		s.mu.Lock()
		for _, id := range shardIDs {
			due, _ := s.baseDueLocked(id, now, mono)
			if due {
				s.enqueueBaseLocked(id)
			} else if s.activeBase == nil || s.activeBase.shard != id {
				s.pendingBaseChecked[id] = true
			}
		}
		s.mu.Unlock()

		targets := make([]walShardTarget, 0, len(shardIDs))
		for _, id := range shardIDs {
			closed, targetLSN, err := s.host.CloseShardTime(ctx, id)
			if err != nil {
				return false, err
			}
			targets = append(targets, walShardTarget{
				id:         id,
				closedTime: closed.UTC(),
				targetLSN:  targetLSN,
			})
		}
		p = &walPassState{targets: targets}
		s.mu.Lock()
		s.activeWAL = p
		s.mu.Unlock()
		return true, nil
	}

	if p.finalize {
		return false, s.finalizeWALPass(ctx, myID, p)
	}

	if p.shardIdx >= len(p.targets) {
		p.finalize = true
		return true, nil
	}

	t := &p.targets[p.shardIdx]
	s.mu.Lock()
	afterLSN := s.shippedLSN[t.id]
	forceBase := s.forceBaseAdvance[t.id]
	batchUpTo := t.targetLSN
	// Split WAL segments at retained base checkpoints and any active base
	// cutLSN so gap recovery and post-cut byte accounting stay exact.
	for _, b := range s.retainedBases[t.id] {
		if b.lsn > afterLSN && b.lsn < batchUpTo {
			batchUpTo = b.lsn
			break
		}
	}
	if s.activeBase != nil && s.activeBase.shard == t.id {
		cut := s.activeBase.cutLSN
		if cut > afterLSN && cut < batchUpTo {
			batchUpTo = cut
		}
	}
	s.mu.Unlock()

	if forceBase {
		t.skipped = true
		p.shardIdx++
		return true, nil
	}
	if t.targetLSN <= afterLSN {
		p.shardIdx++
		return true, nil
	}

	firstLSN, lastLSN, payload, err := s.readWALBatch(ctx, t.id, afterLSN, batchUpTo)
	if err != nil {
		if reclaimed, ok := errors.AsType[*RangeReclaimedError](err); ok {
			return s.handleReclaimedWAL(ctx, p, t, afterLSN, reclaimed), nil
		}
		if errors.Is(err, ErrRangeReclaimed) {
			return s.handleReclaimedWAL(ctx, p, t, afterLSN, nil), nil
		}
		return false, err
	}
	if lastLSN == 0 {
		p.shardIdx++
		return true, nil
	}
	key, err := backupfmt.WalSegmentKey(t.id, firstLSN, lastLSN)
	if err != nil {
		return false, err
	}
	env, err := backupfmt.EncodeEnvelope(myID, payload)
	if err != nil {
		return false, err
	}
	if err := s.store.Put(ctx, key, env); err != nil {
		return false, err
	}
	s.mu.Lock()
	if lastLSN > s.shippedLSN[t.id] {
		s.shippedLSN[t.id] = lastLSN
		s.pruneRetainedBasesLocked(t.id, lastLSN)
	}
	s.shippedWALBytesSinceBase[t.id] += int64(len(payload))
	if s.activeBase != nil && s.activeBase.shard == t.id && firstLSN > s.activeBase.cutLSN {
		s.activeBase.postCutWALBytes += int64(len(payload))
	}
	moreForShard := s.shippedLSN[t.id] < t.targetLSN
	s.mu.Unlock()
	if !moreForShard {
		p.shardIdx++
	}
	return true, nil
}

func (s *Shipper) handleReclaimedWAL(ctx context.Context, p *walPassState, t *walShardTarget, afterLSN logentry.LSN, reclaimed *RangeReclaimedError) bool {
	if reclaimed != nil {
		need := reclaimed.Available
		if need > 0 {
			need--
		}
		s.mu.Lock()
		for _, b := range s.retainedBases[t.id] {
			if b.lsn > afterLSN && b.contiguousEnd >= need {
				s.shippedLSN[t.id] = b.contiguousEnd
				s.pruneRetainedBasesLocked(t.id, b.contiguousEnd)
				more := b.contiguousEnd < t.targetLSN
				s.mu.Unlock()
				if !more {
					p.shardIdx++
				}
				return true
			}
		}
		s.mu.Unlock()
	}
	s.noteFailure(ctx, subsysWAL)
	s.mu.Lock()
	s.forceBaseAdvance[t.id] = true
	s.enqueueBaseLocked(t.id)
	s.mu.Unlock()
	t.skipped = true
	p.shardIdx++
	return true
}

func (s *Shipper) readWALBatch(ctx context.Context, shardID ids.ShardID, afterLSN, upToLSN logentry.LSN) (firstLSN, lastLSN logentry.LSN, payload []byte, err error) {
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
		nextPayload, eerr := EncodeWALFrame(payload, meta, data)
		if eerr != nil {
			return eerr
		}
		if len(payload) == 0 {
			firstLSN = lsn
		}
		payload = nextPayload
		lastLSN = lsn
		return nil
	}
	err = s.host.ScanShardRange(ctx, shardID, afterLSN, upToLSN, func(lsn logentry.LSN, data []byte) error {
		entry, derr := logentry.DecodeEntry(lsn, data)
		if derr != nil {
			return fmt.Errorf("decode WAL entry of shard %q at LSN %d: %w", shardID, lsn, derr)
		}
		meta := backupfmt.WalEntryMeta{
			LSN:            lsn,
			Time:           backupfmt.UnixNanos(entry.LeaderTime.UTC().UnixNano()),
			CatalogVersion: ids.CatalogVersion(entry.CatalogVersion),
			ShardMapEpoch:  entry.ShardMapEpoch,
			RefLSN:         entry.RefLSN,
		}
		estSize := len(data) + walFrameOverhead + 64
		if len(payload) > 0 && len(payload)+estSize > maxWALObjectBytes {
			return errWALBatchFull
		}
		if skipDefect && !dropped && len(payload) > 0 {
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
			return 0, 0, nil, aerr
		}
	}
	if errors.Is(err, errWALBatchFull) {
		err = nil
	}
	return firstLSN, lastLSN, payload, err
}

func (s *Shipper) finalizeWALPass(ctx context.Context, myID ids.DatabaseID, p *walPassState) error {
	var maxClosed opt.Val[time.Time]
	allIDs := make([]ids.ShardID, 0, len(p.targets))
	completedIDs := make([]ids.ShardID, 0, len(p.targets))
	s.mu.Lock()
	for _, t := range p.targets {
		allIDs = append(allIDs, t.id)
		if t.skipped {
			continue
		}
		if t.closedTime.After(unixEpoch) {
			if cur, ok := maxClosed.Get(); !ok || t.closedTime.After(cur) {
				maxClosed = opt.Some(t.closedTime)
			}
			if cur, ok := s.highTime[t.id].Get(); !ok || t.closedTime.After(cur) {
				s.highTime[t.id] = opt.Some(t.closedTime)
			}
		}
		completedIDs = append(completedIDs, t.id)
	}
	if len(completedIDs) == 0 {
		s.activeWAL = nil
		s.mu.Unlock()
		return nil
	}
	wms := make([]backupfmt.ShardWatermark, 0, len(p.targets))
	for _, t := range p.targets {
		ht, ok := s.highTime[t.id].Get()
		if !ok || !ht.After(unixEpoch) {
			continue
		}
		ns := ht.UTC().UnixNano()
		if ns <= 0 {
			continue
		}
		wms = append(wms, backupfmt.ShardWatermark{
			ShardID:    t.id,
			ShippedLSN: s.shippedLSN[t.id],
			HighTime:   backupfmt.UnixNanos(ns),
		})
	}
	s.mu.Unlock()

	if mc, ok := maxClosed.Get(); ok {
		if err := s.host.AdvanceWatermarkFloor(mc); err != nil {
			return err
		}
	}
	if len(wms) > 0 {
		wmPayload, err := backupfmt.EncodeNodeWatermarks(backupfmt.NodeWatermarks{
			DatabaseID: myID,
			WriterID:   s.writerID,
			Watermarks: wms,
		})
		if err != nil {
			return err
		}
		wmEnv, err := backupfmt.EncodeEnvelope(myID, wmPayload)
		if err != nil {
			return err
		}
		if err := s.store.Put(ctx, s.watermarksKey, wmEnv); err != nil {
			return err
		}
	}
	for _, t := range p.targets {
		if t.skipped {
			continue
		}
		s.mu.Lock()
		markLSN := min(s.shippedLSN[t.id], t.targetLSN)
		s.mu.Unlock()
		if markLSN > 0 {
			if err := s.host.MarkShipped(t.id, markLSN); err != nil {
				return err
			}
		}
	}
	s.mu.Lock()
	s.activeWAL = nil
	s.mu.Unlock()
	s.recordShardSendCompleted(allIDs, completedIDs, s.clk.Now())
	if len(completedIDs) == len(allIDs) {
		s.noteSuccess(ctx, subsysWAL)
	}
	s.fireHook(hookAfterWALPass, "", s.watermarksKey)
	return nil
}
