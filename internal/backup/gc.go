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
	"github.com/osmiadb/osmia/internal/opt"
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
	gcListIncomplete
	gcAbortIncomplete
)

type gcManifestInfo struct {
	key     backupfmt.ObjectKey
	lsn     logentry.LSN
	gen     backupfmt.BaseGen
	cutTime time.Time
	hashes  [][32]byte
}

type gcPassState struct {
	phase               gcPhase
	shards              []ids.ShardID
	shardIdx            int
	floor               time.Time
	baseCursor          opt.Val[objstore.PageCursor]
	manifestKeys        []backupfmt.ObjectKey
	manifestIdx         int
	manifests           []gcManifestInfo
	deleteKeys          []backupfmt.ObjectKey
	deleteIdx           int
	anchorLSN           opt.Val[logentry.LSN]
	walCursor           opt.Val[objstore.PageCursor]
	walKeys             []backupfmt.ObjectKey
	walIdx              int
	objectCursor        opt.Val[objstore.PageCursor]
	objectKeys          []backupfmt.ObjectKey
	objectIdx           int
	incompletePrefixes  []string
	incompletePrefixIdx int
	incompleteCursor    opt.Val[objstore.PageCursor]
	incompleteQueue     []objstore.IncompleteUpload
	incompleteIdx       int
	retainedRefs        map[[32]byte]struct{}
}

func (s *Shipper) stepGC(ctx context.Context) (bool, error) {
	myID, err := s.resolveDBID()
	if err != nil {
		return false, err
	}
	s.mu.Lock()
	g := s.activeGC
	s.mu.Unlock()
	if g == nil {
		g = &gcPassState{
			phase:        gcListBases,
			shards:       s.host.ShardIDs(),
			floor:        s.clk.Now().Add(-s.retention),
			retainedRefs: map[[32]byte]struct{}{},
		}
		s.mu.Lock()
		s.activeGC = g
		s.mu.Unlock()
	}

	switch g.phase {
	case gcListBases:
		if g.shardIdx >= len(g.shards) {
			g.incompletePrefixes = s.incompletePrefixes()
			g.incompletePrefixIdx = 0
			g.incompleteCursor = opt.None[objstore.PageCursor]()
			g.incompleteQueue = g.incompleteQueue[:0]
			g.incompleteIdx = 0
			g.phase = gcListIncomplete
			return true, nil
		}
		shard := g.shards[g.shardIdx]
		if !g.baseCursor.IsSome() {
			g.manifestKeys = g.manifestKeys[:0]
			g.manifests = g.manifests[:0]
			g.deleteKeys = g.deleteKeys[:0]
			g.walCursor = opt.None[objstore.PageCursor]()
			g.walKeys = g.walKeys[:0]
			g.objectCursor = opt.None[objstore.PageCursor]()
			g.objectKeys = g.objectKeys[:0]
			g.anchorLSN = opt.None[logentry.LSN]()
			clear(g.retainedRefs)
			s.mu.Lock()
			if s.gcActiveRefs[shard] == nil {
				s.gcActiveRefs[shard] = map[[32]byte]struct{}{}
			}
			s.mu.Unlock()
		}
		page, err := s.store.ListPage(ctx, fmt.Sprintf("shards/%s/bases/", shard), g.baseCursor, s.listPageSize)
		if err != nil {
			return false, err
		}
		for _, obj := range page.Objects {
			if _, _, ok := parseBaseKey(obj.Key); ok {
				g.manifestKeys = append(g.manifestKeys, obj.Key)
			}
		}
		g.baseCursor = page.NextCursor
		if !g.baseCursor.IsSome() {
			g.manifestIdx = 0
			g.phase = gcReadManifest
		}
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
		if err != nil {
			// Never silently skip an unreadable manifest: stop GC for this
			// shard so no referenced object can be swept.
			return false, fmt.Errorf("backup GC decode manifest %s: %w", key, err)
		}
		if hdr.DatabaseID != myID {
			return true, nil
		}
		m, err := backupfmt.DecodeBaseManifest(payload)
		if err != nil {
			return false, fmt.Errorf("backup GC decode manifest %s payload: %w", key, err)
		}
		if m.DatabaseID != myID {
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
		shard := g.shards[g.shardIdx]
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
		shard := g.shards[g.shardIdx]
		anchor, hasAnchor := g.anchorLSN.Get()
		if !hasAnchor {
			g.phase = gcListObjects
			return true, nil
		}
		page, err := s.store.ListPage(ctx, fmt.Sprintf("shards/%s/wal/", shard), g.walCursor, s.listPageSize)
		if err != nil {
			return false, err
		}
		g.walKeys = g.walKeys[:0]
		for _, obj := range page.Objects {
			if _, last, ok := parseWALKey(obj.Key); ok && last <= anchor {
				g.walKeys = append(g.walKeys, obj.Key)
			}
		}
		g.walCursor = page.NextCursor
		g.walIdx = 0
		g.phase = gcDeleteWAL
		return true, nil

	case gcDeleteWAL:
		shard := g.shards[g.shardIdx]
		if g.walIdx >= len(g.walKeys) {
			if g.walCursor.IsSome() {
				g.phase = gcListWAL
			} else {
				g.phase = gcListObjects
			}
			return true, nil
		}
		key := g.walKeys[g.walIdx]
		g.walIdx++
		if err := s.deleteOwnedKey(ctx, myID, shard, key, false); err != nil {
			return false, err
		}
		return true, nil

	case gcListObjects:
		shard := g.shards[g.shardIdx]
		if !g.objectCursor.IsSome() {
			s.mu.Lock()
			baseChecked := s.pendingBaseChecked[shard]
			s.mu.Unlock()
			if !baseChecked {
				// Skip sweeping objects of this shard until its first base
				// check or pending base attempt completes, so uploaded objects
				// are reused.
				s.advanceGCShard(g, shard)
				return true, nil
			}
		}
		page, err := s.store.ListPage(ctx, fmt.Sprintf("shards/%s/objects/", shard), g.objectCursor, s.listPageSize)
		if err != nil {
			return false, err
		}
		g.objectKeys = g.objectKeys[:0]
		for _, obj := range page.Objects {
			g.objectKeys = append(g.objectKeys, obj.Key)
		}
		g.objectCursor = page.NextCursor
		g.objectIdx = 0
		g.phase = gcDeleteObject
		return true, nil

	case gcDeleteObject:
		shard := g.shards[g.shardIdx]
		if g.objectIdx >= len(g.objectKeys) {
			if g.objectCursor.IsSome() {
				g.phase = gcListObjects
			} else {
				s.advanceGCShard(g, shard)
			}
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

	case gcListIncomplete:
		if g.incompletePrefixIdx >= len(g.incompletePrefixes) {
			s.mu.Lock()
			s.activeGC = nil
			clear(s.gcActiveRefs)
			s.mu.Unlock()
			return false, nil
		}
		prefix := g.incompletePrefixes[g.incompletePrefixIdx]
		page, err := s.store.ListIncompletePage(ctx, prefix, g.incompleteCursor, s.listPageSize)
		if err != nil {
			return false, err
		}
		g.incompleteQueue = g.incompleteQueue[:0]
		for _, up := range page.Uploads {
			if s.isOwnedIncompleteKey(g.shards, up.Key) {
				g.incompleteQueue = append(g.incompleteQueue, up)
			}
		}
		g.incompleteCursor = page.NextCursor
		g.incompleteIdx = 0
		if len(g.incompleteQueue) > 0 {
			g.phase = gcAbortIncomplete
			return true, nil
		}
		if !g.incompleteCursor.IsSome() {
			g.incompletePrefixIdx++
		}
		if g.incompletePrefixIdx >= len(g.incompletePrefixes) {
			s.mu.Lock()
			s.activeGC = nil
			clear(s.gcActiveRefs)
			s.mu.Unlock()
			return false, nil
		}
		return true, nil

	case gcAbortIncomplete:
		if g.incompleteIdx >= len(g.incompleteQueue) {
			if !g.incompleteCursor.IsSome() {
				g.incompletePrefixIdx++
			}
			if g.incompletePrefixIdx >= len(g.incompletePrefixes) {
				s.mu.Lock()
				s.activeGC = nil
				clear(s.gcActiveRefs)
				s.mu.Unlock()
				return false, nil
			}
			g.phase = gcListIncomplete
			return true, nil
		}
		up := g.incompleteQueue[g.incompleteIdx]
		s.mu.Lock()
		isActive := s.isActiveUploadLocked(up)
		s.mu.Unlock()
		if isActive {
			g.incompleteIdx++
			return true, nil
		}
		if err := s.store.AbortIncomplete(ctx, up); err != nil && !errors.Is(err, objstore.ErrNotFound) {
			return false, err
		}
		g.incompleteIdx++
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
	g.baseCursor = opt.None[objstore.PageCursor]()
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
	var eligible opt.Val[gcManifestInfo]
	for _, m := range bestByLSN {
		if m.cutTime.After(g.floor) {
			continue
		}
		cur, ok := eligible.Get()
		if !ok || m.cutTime.After(cur.cutTime) ||
			(m.cutTime.Equal(cur.cutTime) && (m.lsn > cur.lsn || (m.lsn == cur.lsn && m.gen > cur.gen))) {
			eligible = opt.Some(m)
		}
	}
	anchor, ok := eligible.Get()
	if !ok {
		var oldest opt.Val[gcManifestInfo]
		for _, m := range bestByLSN {
			cur, has := oldest.Get()
			if !has || m.lsn < cur.lsn || (m.lsn == cur.lsn && m.cutTime.Before(cur.cutTime)) {
				oldest = opt.Some(m)
			}
		}
		anchor, _ = oldest.Get()
	}
	g.anchorLSN = opt.Some(anchor.lsn)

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
