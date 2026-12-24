package statstore

import (
	"bytes"
	"errors"
	"io"
	"slices"

	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
)

// shardStream merges one shard's persisted 0x07 cursor (>= minVisiblePeriod)
// with the exact snapshot of unsaved deltas captured for view.LSN().
//
// Because cursor.RangeCursor is push-based (Scan invokes a callback),
// shardStream reads persisted keys in bounded batches of cursorBatchKeys via
// Scan using an exclusive seek lower bound (append(lastKey, 0x00)), keeping
// memory strictly O(cursorBatchKeys) with zero goroutines.
type shardStream struct {
	view View
	cur  cursor.RangeCursor

	lower  []byte
	upper  []byte
	buf    []sysview.StatementStatsEntry
	bufIdx int
	eof    bool

	deltas   []sysview.StatementStatsEntry
	deltaIdx int

	closed bool
}

const cursorBatchKeys = 128

func (s *shardState) openStream() (sysview.StatementStatsStream, error) {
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

	minVisKey := keyspace.StatementStatsMinVisiblePeriodKey()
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
	merged := make(map[keyspace.StatementStatsKey]keyspace.StatementStatsValue)
	mergeInto := func(bk keyspace.StatementStatsKey, v keyspace.StatementStatsValue) {
		if hasMinVis && bk.PeriodStart < minVis {
			return
		}
		merged[bk] = sysview.MergeStatementStatsValue(merged[bk], v)
	}
	// Retired flushes applied strictly after viewLSN are absent from view.
	for _, rf := range s.retired {
		if rf.appliedLSN > viewLSN {
			for bk, v := range rf.deltas {
				mergeInto(bk, v)
			}
		}
	}
	if t, ok := s.term.Get(); ok {
		switch c := t.chunk.(type) {
		case chunkIdle:
		case chunkBuilding:
			for _, it := range c.items {
				if it.key.PeriodStart >= t.diskFullCut {
					mergeInto(it.key, it.val)
				}
			}
		case chunkInFlight:
			for bk, v := range c.deltas {
				mergeInto(bk, v)
			}
		}
		for _, it := range t.swapped {
			mergeInto(it.key, it.val)
		}
		for bk, v := range t.pending {
			mergeInto(bk, v)
		}
	}
	s.readers = slices.DeleteFunc(s.readers, func(p readerPin) bool { return p.id == pid })
	s.pruneRetiredLocked(applied)
	s.mu.Unlock()

	var deltas []sysview.StatementStatsEntry
	if len(merged) > 0 {
		deltas = make([]sysview.StatementStatsEntry, 0, len(merged))
		for bk, v := range merged {
			deltas = append(deltas, sysview.StatementStatsEntry{
				Key:   bk,
				Value: v,
			})
		}
		slices.SortFunc(deltas, func(a, b sysview.StatementStatsEntry) int {
			return sysview.CompareStatementStatsKeys(a.Key, b.Key)
		})
	}

	lower := keyspace.StatementStatsSpan().Start
	if hasMinVis {
		sp, serr := keyspace.StatementStatsPeriodSpan(minVis)
		if serr != nil {
			return nil, errors.Join(serr, view.Close())
		}
		lower = sp.Start
	}
	cur, err := view.Cursor()
	if err != nil {
		return nil, errors.Join(err, view.Close())
	}
	return &shardStream{
		view:   view,
		cur:    cur,
		lower:  bytes.Clone(lower),
		upper:  minVisKey,
		deltas: deltas,
	}, nil
}

var errCursorBatchFull = errors.New("cursor batch full")

func (s *shardStream) refill() error {
	if s.eof {
		return nil
	}
	s.buf = s.buf[:0]
	s.bufIdx = 0
	var lastKey []byte
	err := s.cur.Scan(s.lower, s.upper, func(key, value []byte) error {
		k, derr := keyspace.DecodeStatementStatsKey(key)
		if derr != nil {
			return derr
		}
		v, derr := keyspace.DecodeStatementStatsValue(value)
		if derr != nil {
			return derr
		}
		s.buf = append(s.buf, sysview.StatementStatsEntry{Key: k, Value: v})
		lastKey = append(lastKey[:0], key...)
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

func (s *shardStream) peekPersisted() (sysview.StatementStatsEntry, bool, error) {
	if s.bufIdx >= len(s.buf) {
		if err := s.refill(); err != nil {
			return sysview.StatementStatsEntry{}, false, err
		}
	}
	if s.bufIdx >= len(s.buf) {
		return sysview.StatementStatsEntry{}, false, nil
	}
	return s.buf[s.bufIdx], true, nil
}

func (s *shardStream) Next() (sysview.StatementStatsEntry, bool, error) {
	if s.closed {
		return sysview.StatementStatsEntry{}, false, io.ErrClosedPipe
	}
	pEntry, hasP, err := s.peekPersisted()
	if err != nil {
		return sysview.StatementStatsEntry{}, false, err
	}
	hasD := s.deltaIdx < len(s.deltas)
	if !hasP && !hasD {
		return sysview.StatementStatsEntry{}, false, nil
	}
	if !hasD {
		s.bufIdx++
		return pEntry, true, nil
	}
	dEntry := s.deltas[s.deltaIdx]
	if !hasP {
		s.deltaIdx++
		return dEntry, true, nil
	}
	c := sysview.CompareStatementStatsKeys(pEntry.Key, dEntry.Key)
	switch {
	case c < 0:
		s.bufIdx++
		return pEntry, true, nil
	case c > 0:
		s.deltaIdx++
		return dEntry, true, nil
	default:
		s.bufIdx++
		s.deltaIdx++
		return sysview.StatementStatsEntry{
			Key:   pEntry.Key,
			Value: sysview.MergeStatementStatsValue(pEntry.Value, dEntry.Value),
		}, true, nil
	}
}

func (s *shardStream) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	s.buf = nil
	s.deltas = nil
	var err error
	if s.cur != nil {
		err = errors.Join(err, s.cur.Close())
	}
	if s.view != nil {
		err = errors.Join(err, s.view.Close())
	}
	return err
}
