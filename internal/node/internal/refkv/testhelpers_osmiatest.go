//go:build osmiatest

package refkv

import "github.com/osmiadb/osmia/internal/format/logentry"

// HistoryFloor returns the commit history floor of SHARED table writes.
func (s *Store) HistoryFloor() logentry.LSN { return s.history.Floor() }

// HistorySize returns the current byte size of the SHARED table write history.
func (s *Store) HistorySize() int64 { return s.history.Size() }

// ResetHistoryFloor resets the SHARED table write history floor to lsn.
func (s *Store) ResetHistoryFloor(lsn logentry.LSN) { s.history.ResetFloor(lsn) }
