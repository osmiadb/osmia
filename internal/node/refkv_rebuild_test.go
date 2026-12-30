package node

import (
	"bytes"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/refkv"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

type stateEntry struct{ key, value []byte }

// sortedState is a state of the Global Shard that holds the entries, in the
// order of the keys.
type sortedState []stateEntry

func (s sortedState) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	for _, e := range s {
		if bytes.Compare(e.key, lower) < 0 || (upper != nil && bytes.Compare(e.key, upper) >= 0) {
			continue
		}
		if err := fn(e.key, e.value); err != nil {
			return err
		}
	}
	return nil
}

func (sortedState) LSN() logentry.LSN              { return 5 }
func (sortedState) CatalogVersion() logentry.LSN   { return 2 }
func (sortedState) LeaderTime() opt.Val[ids.Stamp] { return opt.None[ids.Stamp]() }

func TestRebuildCopiesEveryRowDataSpanOfASharedTable(t *testing.T) {
	const tblID = catalog.ObjectID(42)
	tbl := catalog.NewTable(tblID)
	tbl.Shared = true
	var cols []catalog.ColumnID
	for _, name := range []string{"id", "val", "email"} {
		c, err := tbl.AddColumn(name, types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		cols = append(cols, c)
	}
	if err := tbl.SetPrimaryKey("pk", cols[:1]); err != nil {
		t.Fatal(err)
	}
	ix, err := tbl.AddIndex(cols[1])
	if err != nil {
		t.Fatal(err)
	}
	uID, err := tbl.AddUnique("uq_email", cols[2:])
	if err != nil {
		t.Fatal(err)
	}
	desc, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	all := keyspace.AllTenants()
	ixSpan, err := tablekey.IndexEntrySpan(tblID, ix, all)
	if err != nil {
		t.Fatal(err)
	}
	uSpan, err := tablekey.UniqueEntrySpan(tblID, uID, all)
	if err != nil {
		t.Fatal(err)
	}
	data := map[string]keyspace.Span{
		"row":          tablekey.TableRowGroupSpan(tblID),
		"index entry":  ixSpan,
		"unique entry": uSpan,
		"row ID map":   tablekey.RowIdMapGroupSpan(tblID),
	}
	rows := []stateEntry{{catalog.DescriptorKey(tblID), desc}}
	for _, span := range data {
		rows = append(rows, stateEntry{append(slices.Clone(span.Start), 1), []byte("v")})
	}
	slices.SortFunc(rows, func(a, b stateEntry) int { return bytes.Compare(a.key, b.key) })

	store, err := refkv.Open(vfs.NewMem(), refkv.Dir, kv.Options{Clock: clock.Real{}}, sortedState(rows))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()
	for name, span := range data {
		found := 0
		if err := store.Scan(span.Start, span.End, func(_, _ []byte) error {
			found++
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if found != 1 {
			t.Errorf("the projection holds %d keys of the %s, want 1", found, name)
		}
	}
}
