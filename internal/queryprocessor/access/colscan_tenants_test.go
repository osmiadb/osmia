package access_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colscan"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// countingProjection is a colpart.State that counts the reads of the tenant
// spans of the Row Groups of its files in spans.
type countingProjection struct {
	*accesstest.Projection
	spans *int
}

func (p *countingProjection) TableProjection(id ids.ObjectID) colpart.TableProjection {
	parts := p.Projection.TableProjection(id).Parts()
	out := make(countedParts, len(parts))
	for i, pv := range parts {
		out[i] = countedPart{PartView: pv, spans: p.spans}
	}
	return out
}

type countedParts []colpart.PartView

func (c countedParts) Parts() []colpart.PartView { return c }

type countedPart struct {
	colpart.PartView
	spans *int
}

func (p countedPart) Tenants(rg int) []colpart.TenantSpan {
	*p.spans++
	return p.PartView.Tenants(rg)
}

// splitColumnar is a Columnar whose tenants are in two projections, as the
// tenants of two Data Shards are: views[i] holds the tenants whose index in
// the world is i modulo 2.
type splitColumnar struct {
	*txn.Tx
	w     *world
	views [2]txn.ColumnarReader
}

func (s splitColumnar) ColumnarView(_ ids.ObjectID, kt keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	for i, tn := range s.w.tenants {
		if s.w.kt(tn) == kt {
			return s.views[i%2], true, nil
		}
	}
	return nil, false, fmt.Errorf("no tenant %v", kt)
}

// manyTenants returns a world of n tenants, with rows rows each, whose rows
// sealFiles seals.
func manyTenants(t *testing.T, seed uint64, n, rows int) *world {
	w := newWorld(t, seed)
	w.tenants = nil
	for i := range n {
		k, err := tenant.Parse(typestest.TenantTypeID, fmt.Sprintf("t%04d", i), "the tenant ID")
		if err != nil {
			t.Fatal(err)
		}
		w.tenants = append(w.tenants, k)
	}
	w.insert(rows)
	return w
}

// sealFiles seals every row of the tenants tns of w into one file of proj,
// of Row Groups of rgRows rows.
func (w *world) sealFiles(proj *accesstest.Projection, tns []tenant.Key, rgRows int) {
	w.t.Helper()
	var kts []keyspace.Tenant
	var upTo []uint64
	for _, tn := range tns {
		k, err := tablekey.RowIdCounterKey(w.tbl.Def.ID, w.kt(tn))
		if err != nil {
			w.t.Fatal(err)
		}
		kts, upTo = append(kts, w.kt(tn)), append(upTo, w.counters[string(k)])
	}
	if err := proj.SealTenants(w.tbl, kts, upTo, rgRows, w.snapshot(false, nil)); err != nil {
		w.t.Fatal(err)
	}
}

// scanAll returns the rows of a scan of every tenant of w through tx and
// the Columnar col, or of the KV Store when col is nil.
func scanAll(t *testing.T, w *world, tx *txn.Tx, col txn.Columnar) []scanned {
	t.Helper()
	rng := access.Range{Key: catalog.PKKey()}
	var out []scanned
	fn := func(row codec.Row, size int) (bool, error) {
		out = append(out, scanned{rowText(row.Values), size})
		return true, nil
	}
	stmt, err := tx.BeginStatement(1)
	if err != nil {
		t.Fatal(err)
	}
	if col == nil {
		err = access.Scan(source.TransactionalScan(tx, tx), stmt, w.tbl, rng, nil, codec.Every(), colSource("rows"), fn)
	} else {
		var req colscan.SpanRequest
		req, err = rng.SpanRequest(w.tbl, stmt)
		if err == nil {
			err = colscan.ScanColumnar(source.TransactionalScan(tx, tx), stmt, w.tbl, req, colSource("rows"), &colscan.Options{Columnar: source.TransactionalColumnar(col), Need: codec.Every()}, fn)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	return sortedRows(out)
}

// A columnar scan of every tenant reads the tenant spans of each Row Group
// of the files once for all its tenants, not once for each tenant: the
// work of the scan grows with the tenants plus the Row Groups, not with
// their product. Its rows are the rows of a scan of the KV Store.
func TestAColumnarScanOfEveryTenantReadsEachRowGroupOnce(t *testing.T) {
	w := manyTenants(t, 21, 1000, 3)
	w.sealFiles(w.proj, w.tenants[:500], 4)
	w.sealFiles(w.proj, w.tenants[500:], 4)
	groups := 0
	for _, p := range w.proj.TableProjection(w.tbl.Def.ID).Parts() {
		groups += p.RowGroups()
	}
	kvTx, colTx := w.tx(false, nil), w.tx(true, nil)
	defer func() { _ = kvTx.Close() }()
	defer func() { _ = colTx.Close() }()
	spans := 0
	col := splitColumnar{Tx: colTx, w: w}
	view := &countingProjection{Projection: w.proj, spans: &spans}
	col.views = [2]txn.ColumnarReader{txn.StateReader(view), txn.StateReader(view)}
	want, got := scanAll(t, w, kvTx, nil), scanAll(t, w, colTx, col)
	if len(want) != 3000 || !slices.Equal(got, want) {
		t.Errorf("the columnar scan of 1000 tenants gives %d rows, and the scan of the KV Store %d", len(got), len(want))
	}
	if spans > groups {
		t.Errorf("the columnar scan of 1000 tenants reads the tenants of a Row Group %d times, more than the %d Row Groups", spans, groups)
	}
}

// A columnar scan of every tenant, whose tenants are in two projections as
// the tenants of two Data Shards are, reads each tenant from its own
// projection, in the order of the tenants: the same rows as a scan of the
// KV Store, after changes of sealed rows and new rows.
func TestAColumnarScanOfTenantsInTwoProjectionsGivesTheRowsOfTheKVStore(t *testing.T) {
	for seed := range uint64(3) {
		w := manyTenants(t, seed, 40, 30)
		other := accesstest.New()
		var even, odd []tenant.Key
		for i, tn := range w.tenants {
			if i%2 == 0 {
				even = append(even, tn)
			} else {
				odd = append(odd, tn)
			}
		}
		w.sealFiles(w.proj, even[:10], 70)
		w.sealFiles(w.proj, even[10:], 50)
		w.sealFiles(other, odd, 64)
		w.commit(func(tx *txn.Tx, acct *account.Statement) { w.change(tx, acct, 200) })
		w.insert(5)
		for proj, tns := range map[*accesstest.Projection][]tenant.Key{w.proj: even, other: odd} {
			if err := markChangedIn(w, proj, tns); err != nil {
				t.Fatal(err)
			}
		}
		kvTx, colTx := w.tx(false, nil), w.tx(true, nil)
		col := splitColumnar{Tx: colTx, w: w, views: [2]txn.ColumnarReader{txn.StateReader(w.proj), txn.StateReader(other)}}
		want, got := scanAll(t, w, kvTx, nil), scanAll(t, w, colTx, col)
		if !slices.Equal(got, want) {
			t.Errorf("seed %d: the columnar scan of two projections gives %d rows, and the scan of the KV Store %d other rows", seed, len(got), len(want))
		}
		if w.proj.Batches == 0 || other.Batches == 0 {
			t.Errorf("seed %d: the columnar scan reads %d and %d batches of the two projections", seed, w.proj.Batches, other.Batches)
		}
		_ = kvTx.Close()
		_ = colTx.Close()
	}
}

// markChangedIn marks the sealed rows of the tenants tns in proj that the
// commits changed.
func markChangedIn(w *world, proj *accesstest.Projection, tns []tenant.Key) error {
	for _, tn := range tns {
		if err := proj.MarkChanged(w.tbl, w.kt(tn), w.snapshot(false, nil)); err != nil {
			return err
		}
	}
	return nil
}

// The decoder of the rows of a table gives each row the tenant of its key,
// also when the keys of the tenants alternate from one row to the next.
func TestADecodedRowHasTheTenantOfItsKey(t *testing.T) {
	w := manyTenants(t, 3, 3, 20)
	var rows []string
	for k := range w.values {
		if kind, _ := keys.KindOf([]byte(k)); kind == keys.TableRow {
			rows = append(rows, k)
		}
	}
	slices.Sort(rows)
	if len(rows) != 60 {
		t.Fatalf("the world has %d rows, want 60", len(rows))
	}
	// Take the rows of the tenants in turn: one row of each, and again.
	var turns []string
	for j := range 20 {
		for tn := range 3 {
			turns = append(turns, rows[tn*20+j])
		}
	}
	rows = turns
	for _, k := range rows {
		st, err := w.tbl.DecodeStored([]byte(k), w.values[k])
		if err != nil {
			t.Fatal(err)
		}
		kv, err := st.Row(nil, codec.Every())
		if err != nil {
			t.Fatal(err)
		}
		values := kv.Values()
		_, kt, _, err := tablekey.DecodeTableRowPrefix([]byte(k), typestest.TenantTypeID)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := kt.ID()
		if got := values[colTenant].AsString(); got != id {
			t.Errorf("the row of the key of the tenant %s has the tenant %s", id, got)
		}
	}
}
