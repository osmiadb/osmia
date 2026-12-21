//go:build osmiatest

package catsync

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// AcquireGate acquires the per-shard sync gate for id and returns a release
// function. It returns an error if id is not a configured Data Shard.
func (s *Syncer) AcquireGate(id ids.ShardID) (func(), error) {
	g, ok := s.gates[id]
	if !ok {
		return nil, fmt.Errorf("acquire catalog sync gate for unknown shard %q", id)
	}
	g <- struct{}{}
	return func() { <-g }, nil
}

// HasDeltasFor reports whether recorded deltas cover (cur, target].
func (s *Syncer) HasDeltasFor(cur, target logentry.LSN) bool {
	_, ok := s.deltasFor(cur, target)
	return ok
}

// LastDeltaMutations returns a clone of the mutations in the latest recorded
// delta, or nil if no delta is retained.
func (s *Syncer) LastDeltaMutations() []logentry.Mutation {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.deltas) == 0 {
		return nil
	}
	return slices.Clone(s.deltas[len(s.deltas)-1].mutations)
}

// DropDeltas discards retained deltas and raises baseVersion without changing
// the recorded schedule version.
func (s *Syncer) DropDeltas(baseVersion logentry.LSN) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deltas = nil
	s.baseVersion = baseVersion
}
