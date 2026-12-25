package catalog

import (
	"bytes"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
)

// Every table that is not SHARED has row IDs, with or without an index. A
// SHARED table has row IDs only with a bitmap index.
func TestATableHasRowIDsUnlessItIsSharedWithoutAnIndex(t *testing.T) {
	for _, c := range []struct {
		name            string
		shared, tenant  bool
		indexed         bool
		rowIDs, bitmaps bool
	}{
		{name: "GLOBAL", rowIDs: true},
		{name: "GLOBAL with an index", indexed: true, rowIDs: true, bitmaps: true},
		{name: "TENANT KEY", tenant: true, rowIDs: true},
		{name: "TENANT KEY with an index", tenant: true, indexed: true, rowIDs: true, bitmaps: true},
		{name: "SHARED", shared: true},
		{name: "SHARED with an index", shared: true, indexed: true, rowIDs: true, bitmaps: true},
	} {
		tbl := accounts(t, 9)
		if c.tenant {
			withTenant(tbl, 2, 20)
		}
		tbl.Shared = c.shared
		if c.indexed {
			if _, err := tbl.AddIndex(3); err != nil {
				t.Fatal(err)
			}
		}
		if got := HasRowIDs(tbl); got != c.rowIDs {
			t.Errorf("%s: HasRowIDs = %v, want %v", c.name, got, c.rowIDs)
		}
		if got := HasMaintenanceBitmapIndexes(tbl); got != c.bitmaps {
			t.Errorf("%s: HasMaintenanceBitmapIndexes = %v, want %v", c.name, got, c.bitmaps)
		}
	}
}

// TRUNCATE TABLE removes the row ID map and keeps the row ID counter, so a
// row inserted after it takes a row ID that no row had. DROP TABLE removes
// both.
func TestTruncateSpansKeepTheRowIDCounter(t *testing.T) {
	contains := func(spans []keyspace.Span, s keyspace.Span) bool {
		return slices.ContainsFunc(spans, func(x keyspace.Span) bool {
			return bytes.Equal(x.Start, s.Start) && bytes.Equal(x.End, s.End)
		})
	}
	idMap, counter := tablekey.RowIdMapGroupSpan(9), tablekey.RowIdCounterGroupSpan(9)
	truncate, drop := TruncateSpans(9), TableSpans(9)
	if !contains(truncate, idMap) || contains(truncate, counter) {
		t.Errorf("TruncateSpans = %x, want the row ID map and not the row ID counter", truncate)
	}
	if !contains(drop, idMap) || !contains(drop, counter) {
		t.Errorf("TableSpans = %x, want the row ID map and the row ID counter", drop)
	}
}

// Dropping the last bitmap index of a SHARED table removes its index entries
// and row ID map, but retains its row ID counter until DROP TABLE so row IDs
// are never reused if an index is added later.
func TestDroppedSpansRetainRowIDCounterForSharedTable(t *testing.T) {
	contains := func(spans []keyspace.Span, s keyspace.Span) bool {
		return slices.ContainsFunc(spans, func(x keyspace.Span) bool {
			return bytes.Equal(x.Start, s.Start) && bytes.Equal(x.End, s.End)
		})
	}
	old := accounts(t, 9)
	old.Shared = true
	ixID, err := old.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	def := old.Clone()
	def.Indexes = nil
	dropped, err := DroppedSpans(old, def)
	if err != nil {
		t.Fatal(err)
	}
	ixSpan, err := tablekey.IndexEntrySpan(9, ixID, keyspace.AllTenants())
	if err != nil {
		t.Fatal(err)
	}
	idMap, counter := tablekey.RowIdMapGroupSpan(9), tablekey.RowIdCounterGroupSpan(9)
	if !contains(dropped, ixSpan) || !contains(dropped, idMap) {
		t.Fatalf("DroppedSpans = %x, want index span and row ID map span", dropped)
	}
	if contains(dropped, counter) {
		t.Fatalf("DroppedSpans = %x, must retain row ID counter for SHARED table", dropped)
	}
}
