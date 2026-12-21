package txn

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// Ranges is a delete of ranges of keys that depend on the catalog, such as
// the rows of one tenant in each table with a tenant column. A transaction
// keeps it with the ranges that it built, and the commit builds them again
// with the catalog of the commit when the catalog changed after the
// snapshot.
type Ranges interface {
	// Build returns the spans to delete in a catalog: tables holds the
	// definition of each table of the catalog, in the order of their IDs.
	// It returns one span or more. A request with no mutation commits
	// without the check of its catalog, so a delete that built no range at
	// the snapshot would not be built again at the commit.
	Build(tables []*catalog.Table) ([]keyspace.Span, error)
	// Equal reports whether other represents the same catalog-dependent
	// delete, so repeating it in one transaction keeps a single entry.
	Equal(other Ranges) bool
}

// deletion is one delete of ranges by a transaction: one range, or the
// ranges that a Ranges built.
type deletion struct {
	ranges []KeySpan
	// of builds the ranges with the catalog. It is nil for a range that
	// depends on no catalog.
	of Ranges
}

// delRanges records d, the delete of every key in each range of d: the keys
// at the snapshot, and the writes of the transaction in the ranges before
// the call, which it forgets and removes from the account. A key that the
// transaction writes after the call stays. Deletes of ranges do not count
// toward the limit of the writes. A static span (d.of == nil) already
// subsumed by an earlier static span is skipped, and any earlier static
// spans subsumed by a new static span are removed. A catalog-dependent
// delete (d.of != nil) whose Ranges equals an earlier entry replaces that
// entry's ranges in place.
func (b *buffer) delRanges(d deletion) {
	for _, r := range d.ranges {
		for _, k := range b.keys(r) {
			b.acct.Unwrite([]byte(k), b.writes[k].value)
			delete(b.writes, k)
		}
		b.order.remove(r)
		for _, k := range b.bitmapKeys(r) {
			b.acct.UnwriteOfSize([]byte(k), bitmap.ChunkBitmapEncodedBytes)
			delete(b.bitmaps, k)
		}
		b.bitmapOrder.remove(r)
	}
	if d.of != nil {
		b.addCatalogDeletion(d)
		return
	}
	for _, r := range d.ranges {
		b.addStaticRange(r)
	}
}

// addStaticRange adds the static span r to b.deletes unless an existing
// static span already subsumes it, removing any existing static spans that
// r subsumes.
func (b *buffer) addStaticRange(r KeySpan) {
	for _, d := range b.deletes {
		if d.of != nil {
			continue
		}
		for _, existing := range d.ranges {
			if existing.Subsumes(r) {
				return
			}
		}
	}
	w := 0
	for _, d := range b.deletes {
		if d.of != nil {
			b.deletes[w] = d
			w++
			continue
		}
		d.ranges = slices.DeleteFunc(d.ranges, r.Subsumes)
		if len(d.ranges) > 0 {
			b.deletes[w] = d
			w++
		}
	}
	clear(b.deletes[w:])
	b.deletes = append(b.deletes[:w], deletion{ranges: []KeySpan{r}})
}

// addCatalogDeletion records a catalog-dependent deletion d, replacing the
// ranges of an earlier entry in place when its Ranges equals d.of.
func (b *buffer) addCatalogDeletion(d deletion) {
	for i := range b.deletes {
		if b.deletes[i].of != nil && b.deletes[i].of.Equal(d.of) {
			b.deletes[i].ranges = d.ranges
			return
		}
	}
	b.deletes = append(b.deletes, d)
}

// dropped reports whether key is in a range that the transaction deleted.
func (b *buffer) dropped(key []byte) bool {
	for _, d := range b.deletes {
		for _, r := range d.ranges {
			if r.Contains(key) {
				return true
			}
		}
	}
	return false
}

// dependsOnCatalog reports whether a delete of the transaction depends on
// the catalog.
func (b *buffer) dependsOnCatalog() bool {
	for _, d := range b.deletes {
		if d.of != nil {
			return true
		}
	}
	return false
}

// buildRanges builds the ranges of each delete that depends on the catalog
// again, in the catalog whose tables are tables. The writes stay: a write
// that the delete removed is gone, and a write after the delete stays, as
// at the statement. It fails when a delete does not build, and the
// transaction must not commit.
func (b *buffer) buildRanges(tables []*catalog.Table) error {
	for i, d := range b.deletes {
		if d.of == nil {
			continue
		}
		ranges, err := build(d.of, tables)
		if err != nil {
			return err
		}
		b.deletes[i].ranges = ranges
	}
	return nil
}

// build returns the ranges that r builds in the catalog whose tables are
// tables. It fails when r builds no range, or an empty one.
func build(r Ranges, tables []*catalog.Table) ([]KeySpan, error) {
	spans, err := r.Build(tables)
	if err != nil {
		return nil, err
	}
	if len(spans) == 0 {
		return nil, errors.New("a delete of ranges that depend on the catalog built no range")
	}
	ranges := make([]KeySpan, len(spans))
	for i, s := range spans {
		if bytes.Compare(s.Start, s.End) >= 0 {
			return nil, fmt.Errorf("a delete of ranges that depend on the catalog built the empty range [%x, %x)", s.Start, s.End)
		}
		if ranges[i], err = NewBoundedSpan(s.Start, s.End); err != nil {
			return nil, err
		}
	}
	return ranges, nil
}

// DeleteRange removes every key from lower up to upper: the keys at the
// snapshot, and the keys that t wrote before the call, removing those
// earlier writes from the account. An upper holding none deletes every key
// from lower on. A key that t writes after the call stays. t keeps lower
// and upper. Deletes of ranges do not count toward the limit of the writes.
// It fails, and removes nothing, when t failed before or when upper holds nil.
func (t *Tx) DeleteRange(lower []byte, upper opt.Val[[]byte]) error {
	if err := t.CheckLive(); err != nil {
		return err
	}
	r, err := spanOf(lower, upper)
	if err != nil {
		return err
	}
	t.sp.beforeDelRanges(t, []KeySpan{r})
	t.writes.delRanges(deletion{ranges: []KeySpan{r}})
	t.alloc.dropFloors([]KeySpan{r}, t.sp)
	t.schema.wrote(r.deleteRange())
	return nil
}

// DeleteRanges removes the ranges that r builds in the catalog of t, as
// DeleteRange removes one range. Finding the tables of the catalog is no
// read of t. When the catalog changed after the snapshot, the commit builds
// the ranges again in the catalog of the commit, and deletes those: so the
// delete reaches a table that another transaction created after the
// snapshot. A key that t writes after the call stays, also in a range that
// the commit builds. A counter that a range deletes, as PURGE TENANT
// deletes the counters of its tenant, loses the raise of RaiseOnCommit
// before the call. Deletes of ranges do not count toward the limit of the
// writes. It fails when t failed before or when r does not build.
func (t *Tx) DeleteRanges(r Ranges) error {
	s, err := t.snaps.Live()
	if err != nil {
		return err
	}
	o, err := objects(writesOver{t: t, state: s}, t.Catalog())
	if err != nil {
		return err
	}
	ranges, err := build(r, o.tables)
	if err != nil {
		return err
	}
	t.sp.beforeDelRanges(t, ranges)
	t.writes.delRanges(deletion{ranges: ranges, of: r})
	t.alloc.dropFloors(ranges, t.sp)
	for _, m := range ranges {
		t.schema.wrote(m.deleteRange())
	}
	return nil
}

// Wrote reports whether tx wrote key: a Put, a Delete, or a bitmap edit of key
// that no later DeleteRange removed.
func (t *Tx) Wrote(key []byte) bool {
	if _, ok := t.writes.get(key); ok {
		return true
	}
	_, ok := t.writes.bitmap(key)
	return ok
}
