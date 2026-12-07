package adjudicator

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"sync"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// The rows of an Append-Only table get internal sequence numbers from a
// counter of their table and tenant, a key of the kind columnar_seq. The
// Adjudicator gives the numbers when it decides the commit, under the token
// of serial, so the numbers of one counter grow in the order of the LSNs,
// and two appends never get the same number. An append reads nothing: two
// appends to one counter at the same time both commit, one after the other.
//
// The Adjudicator holds the counters that the term uses in a cache, as it
// holds the bitmap chunks: it reads a counter that it does not hold before
// it takes the token, from a state at the floor of the cache or after it.
// The entry of an append writes the counter, and the cache holds the value
// that the entry wrote. An entry that deletes a counter, such as the entry
// of PURGE TENANT or of DROP TABLE, drops it from the cache, and the counter
// gives its numbers from 1 again. TRUNCATE TABLE and the expiry of the days
// of a TTL keep the counters.

// maxSeqCounters is the most counters of the sequence numbers that the cache
// of one Adjudicator holds, and smallSeqCounters is the limit with the small
// thresholds of the test-only build.
const (
	maxSeqCounters   = 1 << 16
	smallSeqCounters = 1
)

// columnarSeqPrefix is the Protobuf tag of ColumnarSeqCounter.highest_seq,
// which the value of a counter has before the unsigned varint of the number.
var columnarSeqPrefix = func() []byte {
	field := (&internalv1.ColumnarSeqCounter{}).ProtoReflect().Descriptor().Fields().ByName("highest_seq")
	return protowire.AppendTag(nil, field.Number(), protowire.VarintType)
}()

// seqCache is a deterministic LRU cache of the counters of the sequence
// numbers, bounded at max counters. It uses no wall clock, no randomness,
// and no iteration over a map.
//
// Invariant: for every key K in entries, entry.highest is the value of K
// after every entry that the Adjudicator appended, as of entry.lsn, and no
// later entry wrote or deleted K. For any key K not in entries, every entry
// that wrote or deleted K is at floor or before it, so every state at floor
// or after it holds the value of K.
type seqCache struct {
	mu      sync.Mutex
	entries map[string]*seqEntry
	head    *seqEntry // most recently used
	tail    *seqEntry // least recently used
	max     int
	floor   logentry.LSN
}

type seqEntry struct {
	key        string
	highest    uint64
	lsn        logentry.LSN
	prev, next *seqEntry
}

// loadedSeq is the value of a counter in the state at the LSN at.
type loadedSeq struct {
	highest uint64
	at      logentry.LSN
}

// seqs are the sequence numbers of the appends of a request: the first
// number of each append, and the value of each counter after them, in the
// order in which the appends first use the counters.
type seqs struct {
	first   []uint64
	updates []seqUpdate
}

type seqUpdate struct {
	key     []byte
	highest uint64
}

func newSeqCache(floor logentry.LSN, max int) seqCache {
	return seqCache{entries: map[string]*seqEntry{}, max: max, floor: floor}
}

func (c *seqCache) pushFront(e *seqEntry) {
	e.prev, e.next = nil, c.head
	if c.head != nil {
		c.head.prev = e
	} else {
		c.tail = e
	}
	c.head = e
}

func (c *seqCache) unlink(e *seqEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		c.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

// dropLocked removes e from the cache and raises the floor to lsn, the LSN
// from which the states hold the value of e.
func (c *seqCache) dropLocked(e *seqEntry, lsn logentry.LSN) {
	c.unlink(e)
	delete(c.entries, e.key)
	c.floor = max(c.floor, lsn)
}

// putLocked holds highest, the value of the counter at key as of lsn, and
// lets go of the least recently used counters over max.
func (c *seqCache) putLocked(key string, highest uint64, lsn logentry.LSN) {
	if e, ok := c.entries[key]; ok {
		e.highest, e.lsn = highest, lsn
		if c.head != e {
			c.unlink(e)
			c.pushFront(e)
		}
		return
	}
	e := &seqEntry{key: key, highest: highest, lsn: lsn}
	c.entries[key] = e
	c.pushFront(e)
	for len(c.entries) > c.max {
		c.dropLocked(c.tail, c.tail.lsn)
	}
}

// checkColumnarAppends fails when an append of appends has a key of another
// kind than columnar_seq, or when the Adjudicator has no reader for the
// counters that it does not hold. EncodeEntry checks the rest of each
// append.
func checkColumnarAppends(appends []commitrequest.ColumnarAppend, read commitrequest.ReadChunk) error {
	if len(appends) == 0 {
		return nil
	}
	if read == nil {
		return fmt.Errorf("commit request has %d columnar appends, but the Adjudicator has no ReadChunk reader", len(appends))
	}
	for i, ap := range appends {
		if kind, ok := keys.KindOf(ap.SeqKey); !ok || kind != keys.ColumnarSeq {
			return fmt.Errorf("columnar append %d of %d has a sequence key that is not of the kind %s", i, len(appends), keys.ColumnarSeq.Name())
		}
	}
	return nil
}

// decodeSeqCounter returns the number of the value of a counter, or 0 when
// the counter does not exist.
func decodeSeqCounter(value []byte) (uint64, error) {
	var msg internalv1.ColumnarSeqCounter
	if err := proto.Unmarshal(value, &msg); err != nil {
		return 0, fmt.Errorf("decode the counter of the sequence numbers of an Append-Only table: %w", err)
	}
	return msg.GetHighestSeq(), nil
}

// encodeSeqCounter returns the value of a counter with the number highest.
func encodeSeqCounter(highest uint64) []byte {
	return protowire.AppendVarint(bytes.Clone(columnarSeqPrefix), highest)
}

// preload reads each counter of appends that the cache does not hold, from
// a state at the floor or after it, before the caller takes the token of
// serial, and holds it. A counter that a TableDelete or a TableDeleteRange of
// mutations deletes is not read: the appends of the request give its
// numbers from 1.
func (c *seqCache) preload(ctx context.Context, appends []commitrequest.ColumnarAppend, mutations []logentry.Mutation, read commitrequest.ReadChunk) (map[string]loadedSeq, error) {
	if len(appends) == 0 {
		return nil, nil
	}
	deleted := deletedInBatch(mutations)
	var preloaded map[string]loadedSeq
	keep := func(k string, s loadedSeq) {
		if preloaded == nil {
			preloaded = make(map[string]loadedSeq)
		}
		preloaded[k] = s
	}
	for _, ap := range appends {
		k := string(ap.SeqKey)
		if _, done := preloaded[k]; done {
			continue
		}
		if deleted != nil && deleted.holds(commitrequest.Point(ap.SeqKey)) {
			continue
		}
		for {
			c.mu.Lock()
			if e, ok := c.entries[k]; ok {
				keep(k, loadedSeq{highest: e.highest, at: e.lsn})
				c.mu.Unlock()
				break
			}
			floor := c.floor
			c.mu.Unlock()

			raw, at, err := read(ctx, ap.SeqKey, floor)
			if err != nil {
				return nil, err
			}
			highest, err := decodeSeqCounter(raw)
			if err != nil {
				return nil, err
			}
			c.mu.Lock()
			if e, ok := c.entries[k]; ok {
				keep(k, loadedSeq{highest: e.highest, at: e.lsn})
				c.mu.Unlock()
				break
			}
			if at < c.floor {
				// An entry wrote or deleted the counter after the state
				// that the read saw.
				c.mu.Unlock()
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				continue
			}
			c.putLocked(k, highest, at)
			c.mu.Unlock()
			keep(k, loadedSeq{highest: highest, at: at})
			break
		}
	}
	return preloaded, nil
}

// prepare gives the rows of each append of appends their sequence numbers,
// after the value of the counter of the append and after the earlier appends
// of the request to the same counter, without changing the cache. The base
// value of a counter that a mutation of mutations deletes is 0. When the
// cache dropped a counter that the request needs after preload, missing
// holds its key, and the caller lets go of the token of serial and reads it
// again. prepare fails with VALUE_OUT_OF_RANGE when the numbers of a counter
// would pass the highest uint64.
func (c *seqCache) prepare(appends []commitrequest.ColumnarAppend, mutations []logentry.Mutation, preloaded map[string]loadedSeq) (s seqs, missing [][]byte, err error) {
	if len(appends) == 0 {
		return seqs{}, nil, nil
	}
	deleted := deletedInBatch(mutations)
	// byKey holds the index in s.updates of each counter, or -1 for a
	// counter that the cache dropped.
	byKey := make(map[string]int, len(appends))
	c.mu.Lock()
	for _, ap := range appends {
		k := string(ap.SeqKey)
		if _, ok := byKey[k]; ok {
			continue
		}
		var base uint64
		switch e, ok := c.entries[k]; {
		case deleted != nil && deleted.holds(commitrequest.Point(ap.SeqKey)):
		case ok:
			base = e.highest
		default:
			l, ok := preloaded[k]
			if !ok || l.at < c.floor {
				byKey[k] = -1
				missing = append(missing, ap.SeqKey)
				continue
			}
			base = l.highest
		}
		byKey[k] = len(s.updates)
		s.updates = append(s.updates, seqUpdate{key: ap.SeqKey, highest: base})
	}
	c.mu.Unlock()
	if len(missing) > 0 {
		return seqs{}, missing, nil
	}
	s.first = make([]uint64, len(appends))
	for i, ap := range appends {
		u := &s.updates[byKey[string(ap.SeqKey)]]
		n := uint64(len(ap.Rows))
		if n > math.MaxUint64-u.highest {
			return seqs{}, nil, dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the Append-Only table has given every internal sequence number of its rows up to the limit of %d, so it takes no more rows", uint64(math.MaxUint64)))
		}
		s.first[i] = u.highest + 1
		u.highest += n
	}
	return s, nil, nil
}

// columnarMutations returns the Columnar mutations of an entry of req, with
// the sequence numbers s: the deletions, the expiries, each append with its
// first sequence number, and then the write of each counter that the
// appends used.
func columnarMutations(req commitrequest.Request, s seqs) []logentry.Mutation {
	n := len(req.ColumnarDeletes) + len(req.ExpireColumnarParts) + len(req.ColumnarAppends) + len(s.updates)
	if n == 0 {
		return nil
	}
	out := make([]logentry.Mutation, 0, n)
	for _, d := range req.ColumnarDeletes {
		out = append(out, d)
	}
	for _, x := range req.ExpireColumnarParts {
		out = append(out, x)
	}
	for i, ap := range req.ColumnarAppends {
		m := ap.ColumnarAppend
		m.FirstSeq = s.first[i]
		out = append(out, m)
	}
	for _, u := range s.updates {
		out = append(out, logentry.TablePut{Key: u.key, Value: encodeSeqCounter(u.highest)})
	}
	return out
}

// commit records the entry at lsn, which the Journal took: it drops each
// counter that a mutation of mutations writes or deletes, and then holds the
// value of each counter of updates.
func (c *seqCache) commit(lsn logentry.LSN, mutations []logentry.Mutation, updates []seqUpdate) {
	if len(mutations) == 0 && len(updates) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var ranges []commitrequest.Range
	for _, m := range mutations {
		var key []byte
		switch m := m.(type) {
		case logentry.TablePut:
			key = m.Key
		case logentry.TableDelete:
			key = m.Key
		case logentry.TableDeleteRange:
			if bytes.Compare(m.Lower, keys.ColumnarSeq.End()) < 0 && bytes.Compare(keys.ColumnarSeq.Tag(), m.Upper) < 0 {
				ranges = append(ranges, commitrequest.Range{Lower: m.Lower, Upper: m.Upper})
			}
			continue
		default:
			continue
		}
		if kind, ok := keys.KindOf(key); !ok || kind != keys.ColumnarSeq {
			continue
		}
		if e, ok := c.entries[string(key)]; ok {
			c.unlink(e)
			delete(c.entries, e.key)
		}
		c.floor = max(c.floor, lsn)
	}
	if len(ranges) > 0 {
		deleted := newRangeSet(ranges)
		for cur := c.head; cur != nil; {
			next := cur.next
			if deleted.holds(commitrequest.Point([]byte(cur.key))) {
				c.unlink(cur)
				delete(c.entries, cur.key)
			}
			cur = next
		}
		c.floor = max(c.floor, lsn)
	}
	for _, u := range updates {
		c.putLocked(string(u.key), u.highest, lsn)
	}
}
