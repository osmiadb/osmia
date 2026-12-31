package statemachine

import (
	"bytes"
	"slices"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// catalogChangeCap is the maximum number of catalog point-key mutations kept
// per shard before older entries are evicted and CatalogChangesSince falls
// back to ok == false. It is an internal memory bound, not a request limit.
const catalogChangeCap = 4096

type catalogChange struct {
	lsn logentry.LSN
	key []byte
}

// catRing is a lazily allocated ring buffer of recent catalog point-key
// mutations ordered by entry LSN.
//
// Invariants:
//   - For every LSN strictly greater than floor and up to the latest recorded
//     LSN, every catalog point-key mutation applied at that LSN appears in buf
//     in chronological apply order (non-decreasing LSN).
//   - While count < catalogChangeCap, head is 0 and len(buf) == count.
//   - When count == catalogChangeCap, overwriting the oldest slot sets floor to
//     that slot's LSN, so even partial eviction of an entry invalidates queries
//     with from < floor while preserving exact deltas for from >= floor.
//   - A catalog range delete or a single entry with more than catalogChangeCap
//     catalog keys resets the ring at that entry's LSN.
type catRing struct {
	floor logentry.LSN
	buf   []catalogChange
	head  int
	count int
}

// resetAt clears all buffered entries, releases the backing slice, and
// advances floor to lsn.
func (r *catRing) resetAt(lsn logentry.LSN) {
	r.floor = lsn
	r.buf = nil
	r.head = 0
	r.count = 0
}

// record appends the catalog point keys mutated at lsn in apply order, or
// resets the ring at lsn when reset is true or len(keys) exceeds
// catalogChangeCap.
func (r *catRing) record(lsn logentry.LSN, keys [][]byte, reset bool) {
	if reset || len(keys) > catalogChangeCap {
		r.resetAt(lsn)
		return
	}
	if len(keys) == 0 {
		return
	}
	if need := r.count + len(keys); need > cap(r.buf) && cap(r.buf) < catalogChangeCap {
		grow := min(max(cap(r.buf)*2, need), catalogChangeCap)
		next := make([]catalogChange, r.count, grow)
		copy(next, r.buf)
		r.buf = next
	}
	for _, k := range keys {
		ev := catalogChange{lsn: lsn, key: bytes.Clone(k)}
		if r.count < catalogChangeCap {
			r.buf = append(r.buf, ev)
			r.count++
			continue
		}
		r.floor = r.buf[r.head].lsn
		r.buf[r.head] = ev
		r.head = (r.head + 1) % catalogChangeCap
	}
}

// changesSince returns copies of catalog point keys mutated in (from, at] in
// chronological apply order, the number of ring slots inspected, and whether
// the ring proved the complete delta.
func (r *catRing) changesSince(from, at logentry.LSN) (keys [][]byte, visited int, ok bool) {
	if from == at {
		return nil, 0, true
	}
	if from < r.floor || from > at {
		return nil, 0, false
	}
	var out [][]byte
	for step := range r.count {
		idx := (r.head + r.count - 1 - step) % len(r.buf)
		slot := r.buf[idx]
		visited++
		if slot.lsn <= from {
			break
		}
		if slot.lsn <= at {
			out = append(out, bytes.Clone(slot.key))
		}
	}
	slices.Reverse(out)
	return out, visited, true
}
