package queryprocessor

// staleView returns view, which the reader took for a snapshot. Under the
// defect defectStaleSnapshot, it returns the view that it kept at the
// snapshot before, and keeps view for the next snapshot. The registry of
// the snapshots gets the LSN of the view that staleView returns, so the
// conflict check of a batch still holds. A batch that runs alone reads the
// last committed state, and its snapshot does not pass here: the defect
// acts only on the other snapshots.
func (r *reader) staleView(view View) View {
	if !defectOn(defectStaleSnapshot) {
		return view
	}
	r.staleMu.Lock()
	defer r.staleMu.Unlock()
	if r.stale == nil {
		// The first snapshot under the defect keeps a second view of the
		// same state for the next one.
		if next, err := r.storage.View(); err == nil {
			r.stale = next
		}
		return view
	}
	old := r.stale
	r.stale = view
	return old
}
