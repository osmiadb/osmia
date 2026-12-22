package stream

// MaxSegmentBytes returns the largest workspace size that a segment rewrite
// may write: the maximum of the configured segment size and the size of every
// live, previous-generation, or pending-removal segment file.
func (s *Store) MaxSegmentBytes() int64 { return s.maxSegmentBytes.Load() }

// refreshMaxSegmentBytesLocked recomputes maxSegmentBytes from segmentSize and
// all segment files currently tracked by s. The caller holds s.mu.
func (s *Store) refreshMaxSegmentBytesLocked() {
	most := s.segmentSize
	for _, st := range s.all() {
		for _, seg := range st.segments {
			most = max(most, seg.file.size)
			if seg.prev != nil {
				most = max(most, seg.prev.size)
			}
		}
	}
	s.maxSegmentBytes.Store(most)
}
