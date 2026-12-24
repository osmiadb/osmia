package statstore

import (
	"bytes"
	"errors"
	"io"
	"slices"

	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
)

type tenantDeltaRaw struct {
	rawKey []byte
	entry  sysview.TenantStatsEntry
}

// shardTenantStream streams one shard's visible tenant_stats (0x25) rows in
// two bounded-memory phases: first NoTenant rows (tenantless then "other") in
// CompareTenantStatsNoTenantKeys order, then epoch-owned tenant rows in raw
// key order.
type shardTenantStream struct {
	view       View
	cur        cursor.RangeCursor
	isGlobal   bool
	ownsTenant func(keyspace.Tenant) bool
	hasMinVis  bool
	minVis     ids.StatsPeriodStart

	// Cached ownership decision for the most recently seen tenant prefix.
	hasLastTenant bool
	lastTenant    keyspace.Tenant
	lastOwned     bool

	phase  uint8 // 0 = noTenant, 1 = tenant, 2 = done
	lower  []byte
	upper  []byte
	buf    []tenantDeltaRaw
	bufIdx int
	eof    bool

	noTenantDeltas []tenantDeltaRaw
	noTenantIdx    int
	tenantDeltas   []tenantDeltaRaw
	tenantIdx      int

	noTenantEnd []byte
	closed      bool
}

func (s *tenantShardState) openStream(ownsTenant func(keyspace.Tenant) bool) (sysview.TenantStatsStream, error) {
	floor, err := s.cfg.AppliedLSN()
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.nextPinID++
	pid := s.nextPinID
	s.readers = append(s.readers, readerPin{id: pid, floorLSN: floor})
	s.mu.Unlock()

	releasePin := func() {
		applied, aerr := s.cfg.AppliedLSN()
		if aerr != nil {
			applied = 0
		}
		s.mu.Lock()
		s.readers = slices.DeleteFunc(s.readers, func(p readerPin) bool { return p.id == pid })
		s.pruneRetiredLocked(applied)
		s.mu.Unlock()
	}

	view, err := s.cfg.OpenView()
	if err != nil {
		releasePin()
		return nil, err
	}
	viewLSN := view.LSN()
	applied, aerr := s.cfg.AppliedLSN()
	if aerr != nil {
		applied = viewLSN
	}

	minVisKey := keyspace.TenantStatsMinVisiblePeriodKey()
	minVisRaw, hasMinVis, gerr := view.Get(minVisKey)
	if gerr != nil {
		releasePin()
		return nil, errors.Join(gerr, view.Close())
	}
	var minVis ids.StatsPeriodStart
	if hasMinVis {
		minVis, gerr = keyspace.DecodeStatsPeriodValue(minVisRaw)
		if gerr != nil {
			releasePin()
			return nil, errors.Join(gerr, view.Close())
		}
	}

	s.mu.Lock()
	merged := make(map[tenantDeltaKey]keyspace.TenantStatsValue)
	mergeInto := func(k tenantDeltaKey, v keyspace.TenantStatsValue) {
		if hasMinVis && k.period < minVis {
			return
		}
		if k.tenant.HasTenant() && !ownsTenant(k.tenant) {
			return
		}
		merged[k] = sysview.MergeTenantStatsValue(merged[k], v)
	}
	for _, rf := range s.retired {
		if rf.appliedLSN > viewLSN {
			for k, v := range rf.deltas {
				mergeInto(k, v)
			}
		}
	}
	if t, ok := s.term.Get(); ok {
		switch c := t.chunk.(type) {
		case tenantChunkIdle:
		case tenantChunkBuilding:
			for _, it := range c.items {
				if it.key.period >= t.diskFullCut {
					mergeInto(it.key, it.val)
				}
			}
		case tenantChunkInFlight:
			for k, v := range c.deltas {
				if k.tenant.HasTenant() {
					if c.snapLSN < t.leaderFloorLSN && viewLSN >= t.leaderFloorLSN {
						continue
					}
					if rec, purged := t.purgedAt[k.tenant]; purged && rec.lsn > c.snapLSN && viewLSN >= rec.lsn {
						continue
					}
				}
				mergeInto(k, v)
			}
		}
		for _, it := range t.swapped {
			mergeInto(it.key, it.val)
		}
		for k, v := range t.pending {
			mergeInto(k, v)
		}
	}
	s.readers = slices.DeleteFunc(s.readers, func(p readerPin) bool { return p.id == pid })
	s.pruneRetiredLocked(applied)
	s.mu.Unlock()

	var noTenantDeltas, tenantDeltas []tenantDeltaRaw
	for k, v := range merged {
		row := k.toRow()
		rawKey, eerr := keyspace.EncodeTenantStatsRowKey(row)
		if eerr != nil {
			return nil, errors.Join(eerr, view.Close())
		}
		item := tenantDeltaRaw{
			rawKey: rawKey,
			entry:  sysview.TenantStatsEntry{Key: row, Value: v},
		}
		if k.tenant.HasTenant() {
			if !s.cfg.IsGlobal {
				tenantDeltas = append(tenantDeltas, item)
			}
		} else {
			noTenantDeltas = append(noTenantDeltas, item)
		}
	}
	slices.SortFunc(noTenantDeltas, func(a, b tenantDeltaRaw) int {
		return bytes.Compare(a.rawKey, b.rawKey)
	})
	slices.SortFunc(tenantDeltas, func(a, b tenantDeltaRaw) int {
		return bytes.Compare(a.rawKey, b.rawKey)
	})

	noTenantPrefix, err := keyspace.TenantStatsPrefix(keyspace.NoTenant())
	if err != nil {
		return nil, errors.Join(err, view.Close())
	}
	cur, err := view.Cursor()
	if err != nil {
		return nil, errors.Join(err, view.Close())
	}
	return &shardTenantStream{
		view:           view,
		cur:            cur,
		isGlobal:       s.cfg.IsGlobal,
		ownsTenant:     ownsTenant,
		hasMinVis:      hasMinVis,
		minVis:         minVis,
		phase:          0,
		lower:          bytes.Clone(noTenantPrefix),
		upper:          minVisKey,
		noTenantEnd:    noTenantPrefix,
		noTenantDeltas: noTenantDeltas,
		tenantDeltas:   tenantDeltas,
	}, nil
}

func (s *shardTenantStream) owned(tn keyspace.Tenant) bool {
	if s.hasLastTenant && s.lastTenant == tn {
		return s.lastOwned
	}
	own := s.ownsTenant(tn)
	s.hasLastTenant = true
	s.lastTenant = tn
	s.lastOwned = own
	return own
}

func (s *shardTenantStream) refill() error {
	if s.eof {
		return nil
	}
	s.buf = s.buf[:0]
	s.bufIdx = 0
	var lastKey []byte
	err := s.cur.Scan(s.lower, s.upper, func(key, value []byte) error {
		lastKey = append(lastKey[:0], key...)
		row, derr := keyspace.DecodeTenantStatsRowKey(key)
		if derr != nil {
			return derr
		}
		k := tenantDeltaKeyOf(row)
		if s.hasMinVis && k.period < s.minVis {
			return nil
		}
		if k.tenant.HasTenant() {
			if s.isGlobal || !s.owned(k.tenant) {
				return nil
			}
		}
		v, derr := keyspace.DecodeTenantStatsValue(value)
		if derr != nil {
			return derr
		}
		s.buf = append(s.buf, tenantDeltaRaw{
			rawKey: bytes.Clone(key),
			entry:  sysview.TenantStatsEntry{Key: row, Value: v},
		})
		if len(s.buf) == cursorBatchKeys {
			return errCursorBatchFull
		}
		return nil
	})
	if errors.Is(err, errCursorBatchFull) {
		s.lower = append(bytes.Clone(lastKey), 0x00)
		return nil
	}
	if err != nil {
		return err
	}
	s.eof = true
	return nil
}

func (s *shardTenantStream) nextInPhase(deltas []tenantDeltaRaw, dIdx *int) (sysview.TenantStatsEntry, bool, error) {
	if s.bufIdx >= len(s.buf) {
		if err := s.refill(); err != nil {
			return sysview.TenantStatsEntry{}, false, err
		}
	}
	hasP := s.bufIdx < len(s.buf)
	hasD := *dIdx < len(deltas)
	if !hasP && !hasD {
		return sysview.TenantStatsEntry{}, false, nil
	}
	if !hasD {
		it := s.buf[s.bufIdx]
		s.bufIdx++
		return it.entry, true, nil
	}
	dIt := deltas[*dIdx]
	if !hasP {
		*dIdx++
		return dIt.entry, true, nil
	}
	pIt := s.buf[s.bufIdx]
	c := bytes.Compare(pIt.rawKey, dIt.rawKey)
	switch {
	case c < 0:
		s.bufIdx++
		return pIt.entry, true, nil
	case c > 0:
		*dIdx++
		return dIt.entry, true, nil
	default:
		s.bufIdx++
		*dIdx++
		return sysview.TenantStatsEntry{
			Key:   pIt.entry.Key,
			Value: sysview.MergeTenantStatsValue(pIt.entry.Value, dIt.entry.Value),
		}, true, nil
	}
}

func (s *shardTenantStream) Next() (sysview.TenantStatsEntry, bool, error) {
	if s.closed {
		return sysview.TenantStatsEntry{}, false, io.ErrClosedPipe
	}
	for {
		switch s.phase {
		case 0:
			e, ok, err := s.nextInPhase(s.noTenantDeltas, &s.noTenantIdx)
			if err != nil || ok {
				return e, ok, err
			}
			if s.isGlobal {
				s.phase = 2
				return sysview.TenantStatsEntry{}, false, nil
			}
			s.phase = 1
			s.lower = bytes.Clone(keys.TenantStats.Tag())
			s.upper = s.noTenantEnd
			s.buf = s.buf[:0]
			s.bufIdx = 0
			s.eof = false
		case 1:
			e, ok, err := s.nextInPhase(s.tenantDeltas, &s.tenantIdx)
			if err != nil || ok {
				return e, ok, err
			}
			s.phase = 2
			return sysview.TenantStatsEntry{}, false, nil
		default:
			return sysview.TenantStatsEntry{}, false, nil
		}
	}
}

func (s *shardTenantStream) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	s.buf = nil
	s.noTenantDeltas = nil
	s.tenantDeltas = nil
	var err error
	if s.cur != nil {
		err = errors.Join(err, s.cur.Close())
	}
	if s.view != nil {
		err = errors.Join(err, s.view.Close())
	}
	return err
}
