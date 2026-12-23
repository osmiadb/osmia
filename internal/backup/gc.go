package backup

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

type gcPhase uint8

const (
	gcListBases gcPhase = iota
	gcReadManifest
	gcDeleteManifest
	gcListWAL
	gcDeleteWAL
	gcListObjects
	gcDeleteObject
)

type gcManifestInfo struct {
	key     backupfmt.ObjectKey
	lsn     logentry.LSN
	gen     backupfmt.BaseGen
	cutTime time.Time
	hashes  [][32]byte
}

type gcPassState struct {
	phase        gcPhase
	shards       []ids.ShardID
	shardIdx     int
	floor        time.Time
	manifestKeys []backupfmt.ObjectKey
	manifestIdx  int
	manifests    []gcManifestInfo
	deleteKeys   []backupfmt.ObjectKey
	deleteIdx    int
	anchorLSN    logentry.LSN
	hasAnchor    bool
	walKeys      []backupfmt.ObjectKey
	walIdx       int
	objectKeys   []backupfmt.ObjectKey
	objectIdx    int
	retainedRefs map[[32]byte]struct{}
}

func (s *Shipper) stepGC(ctx context.Context) (bool, error) {
	myID, err := s.resolveDBID()
	if err != nil {
		return false, err
	}
	s.mu.Lock()
	g := s.activeGC
	if g == nil {
		g = &gcPassState{
			phase:        gcListBases,
			shards:       s.host.ShardIDs(),
			floor:        s.clk.Now().Add(-s.retention),
			retainedRefs: map[[32]byte]struct{}{},
		}
		s.activeGC = g
	}
	s.mu.Unlock()

	if g.shardIdx >= len(g.shards) {
		s.mu.Lock()
		s.activeGC = nil
		clear(s.gcActiveRefs)
		s.mu.Unlock()
		return false, nil
	}
	shard := g.shards[g.shardIdx]

	switch g.phase {
	case gcListBases:
		objs, err := s.store.List(ctx, fmt.Sprintf("shards/%s/bases/", shard))
		if err != nil {
			return false, err
		}
		g.manifestKeys = g.manifestKeys[:0]
		g.manifests = g.manifests[:0]
		g.deleteKeys = g.deleteKeys[:0]
		g.walKeys = g.walKeys[:0]
		g.objectKeys = g.objectKeys[:0]
		g.hasAnchor = false
		g.anchorLSN = 0
		clear(g.retainedRefs)
		s.mu.Lock()
		if s.gcActiveRefs[shard] == nil {
			s.gcActiveRefs[shard] = map[[32]byte]struct{}{}
		}
		s.mu.Unlock()
		for _, obj := range objs {
			if _, _, ok := parseBaseKey(obj.Key); ok {
				g.manifestKeys = append(g.manifestKeys, obj.Key)
			}
		}
		g.manifestIdx = 0
		g.phase = gcReadManifest
		return true, nil

	case gcReadManifest:
		if g.manifestIdx >= len(g.manifestKeys) {
			g.planBaseRetention()
			g.deleteIdx = 0
			g.phase = gcDeleteManifest
			return true, nil
		}
		key := g.manifestKeys[g.manifestIdx]
		g.manifestIdx++
		data, err := s.store.Get(ctx, key)
		if errors.Is(err, objstore.ErrNotFound) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		hdr, payload, err := backupfmt.DecodeEnvelope(data)
		if err != nil || hdr.DatabaseID != myID {
			return true, nil
		}
		m, err := backupfmt.DecodeBaseManifest(payload)
		if err != nil || m.DatabaseID != myID {
			return true, nil
		}
		hashes := make([][32]byte, len(m.Files))
		for i, f := range m.Files {
			hashes[i] = f.SHA256
		}
		g.manifests = append(g.manifests, gcManifestInfo{
			key:     key,
			lsn:     m.CheckpointLSN,
			gen:     m.Generation,
			cutTime: time.Unix(0, int64(m.CutTime)).UTC(),
			hashes:  hashes,
		})
		return true, nil

	case gcDeleteManifest:
		if g.deleteIdx >= len(g.deleteKeys) {
			g.phase = gcListWAL
			return true, nil
		}
		key := g.deleteKeys[g.deleteIdx]
		g.deleteIdx++
		if err := s.deleteOwnedKey(ctx, myID, shard, key, false); err != nil {
			return false, err
		}
		return true, nil

	case gcListWAL:
		if !g.hasAnchor {
			g.phase = gcListObjects
			return true, nil
		}
		objs, err := s.store.List(ctx, fmt.Sprintf("shards/%s/wal/", shard))
		if err != nil {
			return false, err
		}
		g.walKeys = g.walKeys[:0]
		for _, obj := range objs {
			if _, last, ok := parseWALKey(obj.Key); ok && last <= g.anchorLSN {
				g.walKeys = append(g.walKeys, obj.Key)
			}
		}
		g.walIdx = 0
		g.phase = gcDeleteWAL
		return true, nil

	case gcDeleteWAL:
		if g.walIdx >= len(g.walKeys) {
			g.phase = gcListObjects
			return true, nil
		}
		key := g.walKeys[g.walIdx]
		g.walIdx++
		if err := s.deleteOwnedKey(ctx, myID, shard, key, false); err != nil {
			return false, err
		}
		return true, nil

	case gcListObjects:
		s.mu.Lock()
		baseChecked := s.pendingBaseChecked[shard]
		s.mu.Unlock()
		if !baseChecked {
			// Skip sweeping objects of this shard until its first base check or
			// pending base attempt completes, so uploaded objects are reused.
			s.advanceGCShard(g, shard)
			return true, nil
		}
		objs, err := s.store.List(ctx, fmt.Sprintf("shards/%s/objects/", shard))
		if err != nil {
			return false, err
		}
		g.objectKeys = g.objectKeys[:0]
		for _, obj := range objs {
			g.objectKeys = append(g.objectKeys, obj.Key)
		}
		g.objectIdx = 0
		g.phase = gcDeleteObject
		return true, nil

	case gcDeleteObject:
		if g.objectIdx >= len(g.objectKeys) {
			s.advanceGCShard(g, shard)
			return true, nil
		}
		key := g.objectKeys[g.objectIdx]
		g.objectIdx++
		digest, ok := parseObjectDigest(key)
		if !ok {
			return true, nil
		}
		if s.objectReferenced(shard, g.retainedRefs, digest) {
			return true, nil
		}
		if err := s.deleteOwnedKey(ctx, myID, shard, key, true); err != nil {
			return false, err
		}
		return true, nil

	default:
		return false, fmt.Errorf("unexpected backup GC phase %d", g.phase)
	}
}

func (s *Shipper) advanceGCShard(g *gcPassState, shard ids.ShardID) {
	s.mu.Lock()
	delete(s.gcActiveRefs, shard)
	s.mu.Unlock()
	g.shardIdx++
	g.phase = gcListBases
}

func (g *gcPassState) planBaseRetention() {
	if len(g.manifests) == 0 {
		return
	}
	// Keep only the highest generation per CheckpointLSN.
	bestByLSN := map[logentry.LSN]gcManifestInfo{}
	for _, m := range g.manifests {
		prev, ok := bestByLSN[m.lsn]
		if !ok || m.gen > prev.gen {
			if ok {
				g.deleteKeys = append(g.deleteKeys, prev.key)
			}
			bestByLSN[m.lsn] = m
		} else {
			g.deleteKeys = append(g.deleteKeys, m.key)
		}
	}

	// Pick B_anchor: latest base with cut_time <= floor, else oldest base.
	var anchor gcManifestInfo
	hasEligible := false
	for _, m := range bestByLSN {
		if !m.cutTime.After(g.floor) {
			if !hasEligible || m.cutTime.After(anchor.cutTime) ||
				(m.cutTime.Equal(anchor.cutTime) && (m.lsn > anchor.lsn || (m.lsn == anchor.lsn && m.gen > anchor.gen))) {
				anchor = m
				hasEligible = true
			}
		}
	}
	if !hasEligible {
		first := true
		for _, m := range bestByLSN {
			if first || m.lsn < anchor.lsn || (m.lsn == anchor.lsn && m.cutTime.Before(anchor.cutTime)) {
				anchor = m
				first = false
			}
		}
	}
	g.anchorLSN = anchor.lsn
	g.hasAnchor = true

	for _, m := range bestByLSN {
		// Retain B_anchor, every newer base by LSN, and every base whose
		// cut_time is still inside retention.
		if m.lsn >= anchor.lsn || m.cutTime.After(g.floor) {
			for _, h := range m.hashes {
				g.retainedRefs[h] = struct{}{}
			}
			continue
		}
		g.deleteKeys = append(g.deleteKeys, m.key)
	}
}

func (s *Shipper) objectReferenced(shard ids.ShardID, retained map[[32]byte]struct{}, digest [32]byte) bool {
	if _, ok := retained[digest]; ok {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inFlightHashes[digest] > 0 {
		return true
	}
	if refs := s.gcActiveRefs[shard]; refs != nil {
		if _, ok := refs[digest]; ok {
			return true
		}
	}
	return false
}

func (s *Shipper) deleteOwnedKey(ctx context.Context, myID ids.DatabaseID, shard ids.ShardID, key backupfmt.ObjectKey, isObject bool) error {
	s.fireHook(hookBeforeGCDelete, shard, key)
	hdrBytes, err := s.store.GetRange(ctx, key, 0, backupfmt.EnvelopeHeaderSize)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil
		}
		return err
	}
	if len(hdrBytes) < backupfmt.EnvelopeHeaderSize {
		return nil
	}
	hdr, err := backupfmt.DecodeEnvelopeHeader(hdrBytes)
	if err != nil || hdr.DatabaseID != myID {
		return nil
	}
	if isObject {
		if digest, ok := parseObjectDigest(key); ok {
			s.mu.Lock()
			inFlight := s.inFlightHashes[digest] > 0
			activeRef := false
			if refs := s.gcActiveRefs[shard]; refs != nil {
				_, activeRef = refs[digest]
			}
			s.mu.Unlock()
			if inFlight || activeRef {
				return nil
			}
		}
	}
	if err := s.store.Delete(ctx, key); err != nil && !errors.Is(err, objstore.ErrNotFound) {
		return err
	}
	return nil
}

func parseObjectDigest(key backupfmt.ObjectKey) ([32]byte, bool) {
	var out [32]byte
	s := key.String()
	const marker = "/objects/"
	idx := len(s) - 64 - len(marker)
	if idx < 0 || s[idx:idx+len(marker)] != marker {
		return out, false
	}
	hexPart := s[idx+len(marker):]
	for i := range 32 {
		hi, ok1 := fromHex(hexPart[2*i])
		lo, ok2 := fromHex(hexPart[2*i+1])
		if !ok1 || !ok2 {
			return out, false
		}
		out[i] = hi<<4 | lo
	}
	return out, true
}

func fromHex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	default:
		return 0, false
	}
}
