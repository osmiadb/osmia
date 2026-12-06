package txn

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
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
}

// deletion is one delete of ranges by a transaction: one range, or the
// ranges that a Ranges built.
type deletion struct {
	ranges []logentry.TableDeleteRange
	// of builds the ranges with the catalog. It is nil for a range that
	// depends on no catalog.
	of Ranges
}

// delRanges records d, the delete of every key in each range of d: the keys
// at the snapshot, and the writes of the transaction in the ranges before
// the call, which it forgets. A key that the transaction writes after the
// call stays. The buffer keeps d.
func (b *buffer) delRanges(d deletion) {
	for _, r := range d.ranges {
		for _, k := range b.keys(r.Lower, r.Upper) {
			b.acct.Unwrite([]byte(k), b.writes[k].value)
			delete(b.writes, k)
		}
		b.order.remove(string(r.Lower), r.Upper)
		for _, k := range b.bitmapKeys(r.Lower, r.Upper) {
			b.acct.UnwriteOfSize([]byte(k), bitmap.ChunkBitmapEncodedBytes)
			delete(b.bitmaps, k)
		}
		b.bitmapOrder.remove(string(r.Lower), r.Upper)
	}
	b.deletes = append(b.deletes, d)
}

// dropped reports whether key is in a range that the transaction deleted.
func (b *buffer) dropped(key []byte) bool {
	for _, d := range b.deletes {
		for _, r := range d.ranges {
			if bytes.Compare(key, r.Lower) >= 0 && bytes.Compare(key, r.Upper) < 0 {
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
func build(r Ranges, tables []*catalog.Table) ([]logentry.TableDeleteRange, error) {
	spans, err := r.Build(tables)
	if err != nil {
		return nil, err
	}
	if len(spans) == 0 {
		return nil, errors.New("a delete of ranges that depend on the catalog built no range")
	}
	ranges := make([]logentry.TableDeleteRange, len(spans))
	for i, s := range spans {
		if bytes.Compare(s.Start, s.End) >= 0 {
			return nil, fmt.Errorf("a delete of ranges that depend on the catalog built the empty range [%x, %x)", s.Start, s.End)
		}
		ranges[i] = logentry.TableDeleteRange{Lower: s.Start, Upper: s.End}
	}
	return ranges, nil
}

// tables returns the definition of each table of the catalog c, in the
// order of their IDs. It finds the IDs in the descriptor keys of view, the
// state of c. Its reads are not reads of a transaction.
func tables(view State, c catalog.Reader) ([]*catalog.Table, error) {
	var ids []catalog.ObjectID
	err := view.Scan(keys.Descriptor.Tag(), keys.Descriptor.End(), func(key, _ []byte) error {
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		ids = append(ids, id)
		return nil
	})
	if err != nil {
		return nil, err
	}
	var out []*catalog.Table
	for _, id := range ids {
		d, found, err := c.Descriptor(id)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("the object %d has a descriptor key, and the catalog has no definition of it", id)
		}
		if t, ok := d.(*catalog.Table); ok {
			out = append(out, t)
		}
	}
	return out, nil
}

// DeleteRange removes every key from lower up to upper: the keys at the
// snapshot, and the keys that tx wrote before the call. A key that tx writes
// after the call stays. tx keeps lower and upper.
func (t *Tx) DeleteRange(lower, upper []byte) {
	r := logentry.TableDeleteRange{Lower: lower, Upper: upper}
	t.writes.delRanges(deletion{ranges: []logentry.TableDeleteRange{r}})
	t.wrote(r)
}

// DeleteRanges removes the ranges that r builds in the catalog of t, as
// DeleteRange removes one range. Finding the tables of the catalog is no
// read of t. When the catalog changed after the snapshot, the commit builds
// the ranges again in the catalog of the commit, and deletes those: so the
// delete reaches a table that another transaction created after the
// snapshot. A key that t writes after the call stays, also in a range that
// the commit builds. It fails when t failed before, or when r does not
// build.
func (t *Tx) DeleteRanges(r Ranges) error {
	if err := t.Failed(); err != nil {
		return err
	}
	tabs, err := tables(writesOver{t: t, state: t.snapshot}, t.Catalog())
	if err != nil {
		return err
	}
	ranges, err := build(r, tabs)
	if err != nil {
		return err
	}
	t.writes.delRanges(deletion{ranges: ranges, of: r})
	for _, m := range ranges {
		t.wrote(m)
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
