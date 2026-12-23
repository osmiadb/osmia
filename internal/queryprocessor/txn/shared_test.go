package txn

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type testSource struct{ name catalog.ReadName }

func (s *testSource) ReadName() catalog.ReadName { return s.name }

func encodeTableDesc(t *testing.T, tbl *catalog.Table) []byte {
	t.Helper()
	b, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	return b
}

func TestTxSharedSnapshotRoutingBudgetAndUnifiedOrder(t *testing.T) {
	sharedTbl := catalog.NewTable(30)
	c1, _ := sharedTbl.AddColumn("id", types.Of(types.Int64))
	_ = sharedTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{c1})
	sharedTbl.Shared = true

	tenantTbl := catalog.NewTable(31)
	tc, _ := tenantTbl.AddColumn("tn", typestest.Tenant(types.Of(types.String)))
	c2, _ := tenantTbl.AddColumn("id", types.Of(types.Int64))
	_ = tenantTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{c2})
	tenantTbl.TenantColumn, tenantTbl.TenantType = tc, typestest.TenantTypeID

	shRow1, err := tablekey.TableRowKey(sharedTbl.ID, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatalf("TableRowKey shared 1: %v", err)
	}
	shRow2, err := tablekey.TableRowKey(sharedTbl.ID, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(2)})
	if err != nil {
		t.Fatalf("TableRowKey shared 2: %v", err)
	}
	tnRow1, err := tablekey.TableRowKey(tenantTbl.ID, keyspace.ForTenant(typestest.TenantTypeID, "acme"), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatalf("TableRowKey tenant 1: %v", err)
	}

	localSnap := newSnapshot(10)
	localSnap.values[string(catalog.DescriptorKey(sharedTbl.ID))] = encodeTableDesc(t, sharedTbl)
	localSnap.values[string(catalog.DescriptorKey(tenantTbl.ID))] = encodeTableDesc(t, tenantTbl)
	// Put a decoy value at shRow1 on localSnap to prove reads go to sharedSnap.
	localSnap.values[string(shRow1)] = []byte("wrong-local")
	localSnap.values[string(tnRow1)] = []byte("tenant-v1")

	sharedSnap := newSnapshot(77)
	sharedSnap.values[string(shRow1)] = []byte("shared-v1")
	sharedSnap.values[string(shRow2)] = []byte("shared-v2")

	tn, _ := tenant.Parse(typestest.TenantTypeID, "acme", "the tenant ID")
	req := account.NewRequest(t.Context(), tn, account.User)
	tx := NewWithShared(localSnap, sharedSnap, nil, req)

	// Buffer a decoy write at shRow1 in tx.writes to verify SHARED reads never
	// touch tx.writes (even via Lookup/Scan/Cursor).
	if err := tx.Put(shRow1, []byte("buffered-write")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(tnRow1, []byte("tenant-v2")); err != nil {
		t.Fatal(err)
	}

	srcShared := &testSource{name: catalog.ReadName{Schema: "public", Object: "plans", KeyType: "PRIMARY KEY", RangeColumns: []string{"id"}}}
	srcTenant := &testSource{name: catalog.ReadName{Schema: "public", Object: "invoices", KeyType: "PRIMARY KEY", RangeColumns: []string{"id"}}}

	// Step 0: read SHARED row via Get and Lookup.
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	got, found, err := tx.Get(srcShared, shRow1)
	if err != nil || !found || string(got) != "shared-v1" {
		t.Fatalf("Get(shRow1) = (%q, %v, %v), want (shared-v1, true, nil)", got, found, err)
	}
	got, found, err = tx.Lookup(shRow1)
	if err != nil || !found || string(got) != "shared-v1" {
		t.Fatalf("Lookup(shRow1) = (%q, %v, %v), want (shared-v1, true, nil)", got, found, err)
	}

	// Step 1: read tenant row via Get (sees buffered write) and Scan/ScanReverse/Cursor on SHARED span.
	if _, err := tx.BeginStatement(1); err != nil {
		t.Fatal(err)
	}
	got, found, err = tx.Get(srcTenant, tnRow1)
	if err != nil || !found || string(got) != "tenant-v2" {
		t.Fatalf("Get(tnRow1) = (%q, %v, %v), want (tenant-v2, true, nil)", got, found, err)
	}

	shSpan := tablekey.TableRowGroupSpan(sharedTbl.ID)
	var fwd, rev, curVals []string
	if err := tx.Scan(srcShared, shSpan.Start, shSpan.End, func(_, v []byte) error {
		fwd = append(fwd, string(v))
		return nil
	}); err != nil {
		t.Fatalf("Scan shared: %v", err)
	}
	if !slices.Equal(fwd, []string{"shared-v1", "shared-v2"}) {
		t.Fatalf("Scan shared = %v, want [shared-v1 shared-v2]", fwd)
	}
	if err := tx.ScanReverse(srcShared, shSpan.Start, shSpan.End, func(_, v []byte) error {
		rev = append(rev, string(v))
		return nil
	}); err != nil {
		t.Fatalf("ScanReverse shared: %v", err)
	}
	if !slices.Equal(rev, []string{"shared-v2", "shared-v1"}) {
		t.Fatalf("ScanReverse shared = %v, want [shared-v2 shared-v1]", rev)
	}
	cur, err := tx.Cursor()
	if err != nil {
		t.Fatalf("Cursor: %v", err)
	}
	if err := cur.LookupRange(shSpan.Start, shSpan.End, func(_, v []byte) error {
		curVals = append(curVals, string(v))
		return nil
	}); err != nil {
		t.Fatalf("Cursor.LookupRange shared: %v", err)
	}
	if err := cur.Close(); err != nil {
		t.Fatalf("Cursor.Close: %v", err)
	}
	if !slices.Equal(curVals, []string{"shared-v1", "shared-v2"}) {
		t.Fatalf("Cursor.LookupRange shared = %v, want [shared-v1 shared-v2]", curVals)
	}

	// Verify read_record budget accounting matches both Data Shard and SHARED reads.
	if err := tx.Recount(); err != nil {
		t.Fatalf("Recount: %v", err)
	}

	// Build commitrequest.Request and verify unified index alignment.
	creq, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request = (%v, %v), want nil", failure, err)
	}
	if ss, ok := creq.SharedSnapshot.Get(); creq.Snapshot != 10 || !ok || ss != 77 {
		t.Fatalf("snapshots = (%d, %+v), want (10, Some(77))", creq.Snapshot, creq.SharedSnapshot)
	}
	if len(creq.Reads) != len(creq.SharedReads) || len(creq.Reads) != 3 {
		t.Fatalf("len(Reads)=%d len(SharedReads)=%d, want both 3", len(creq.Reads), len(creq.SharedReads))
	}
	// Index 0: step 0 shared Get(shRow1) -> Reads[0] empty, SharedReads[0] = Point(shRow1).
	if !isEmptyRange(creq.Reads[0]) || !bytes.Equal(creq.SharedReads[0].Lower, shRow1) {
		t.Fatalf("index 0 = (local=%+v, shared=%+v), want empty local and shRow1 shared", creq.Reads[0], creq.SharedReads[0])
	}
	// Index 1: step 1 local Get(tnRow1) -> Reads[1] = Point(tnRow1), SharedReads[1] empty.
	if !bytes.Equal(creq.Reads[1].Lower, tnRow1) || !isEmptyRange(creq.SharedReads[1]) {
		t.Fatalf("index 1 = (local=%+v, shared=%+v), want tnRow1 local and empty shared", creq.Reads[1], creq.SharedReads[1])
	}
	// Index 2: step 1 shared Scan(shSpan) -> Reads[2] empty, SharedReads[2] = shSpan.
	if !isEmptyRange(creq.Reads[2]) || !bytes.Equal(creq.SharedReads[2].Lower, shSpan.Start) {
		t.Fatalf("index 2 = (local=%+v, shared=%+v), want empty local and shSpan shared", creq.Reads[2], creq.SharedReads[2])
	}

	// Conflicted resolves unified indices to exact step and source metadata.
	cf0 := tx.Conflicted(0)
	if !cf0.InStep || cf0.Step != 0 || !cf0.Named || cf0.Name.Object != "plans" {
		t.Fatalf("Conflicted(0) = %+v, want step 0 plans", cf0)
	}
	cf1 := tx.Conflicted(1)
	if !cf1.InStep || cf1.Step != 1 || !cf1.Named || cf1.Name.Object != "invoices" {
		t.Fatalf("Conflicted(1) = %+v, want step 1 invoices", cf1)
	}

	// Check expiry on sharedSnapshot propagates through tx.CheckLive().
	sharedSnap.expired = dberr.New(reasons.SnapshotExpired, "shared snapshot expired")
	if err := tx.CheckLive(); err == nil {
		t.Fatal("tx.CheckLive() = nil after sharedSnapshot expired, want SNAPSHOT_EXPIRED")
	} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.SnapshotExpired {
		t.Fatalf("tx.CheckLive() = %v, want SNAPSHOT_EXPIRED", err)
	}
	if err := tx.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestTxSharedReadsRespectTransactionReadBudget(t *testing.T) {
	sharedTbl := catalog.NewTable(40)
	c1, _ := sharedTbl.AddColumn("id", types.Of(types.Int64))
	_ = sharedTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{c1})
	sharedTbl.Shared = true

	localSnap := newSnapshot(1)
	localSnap.values[string(catalog.DescriptorKey(sharedTbl.ID))] = encodeTableDesc(t, sharedTbl)
	sharedSnap := newSnapshot(2)

	tn, _ := tenant.Parse(typestest.TenantTypeID, "acme", "the tenant ID")
	tx := NewWithShared(localSnap, sharedSnap, nil, account.NewRequest(t.Context(), tn, account.User))
	defer func() { _ = tx.Close() }()
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}

	// Record distinct large SHARED keys until the 4 MiB read_record budget trips.
	payload := strings.Repeat("a", 4096)
	var hitLimit bool
	for i := range 2000 {
		k, err := tablekey.TableRowKey(sharedTbl.ID, keyspace.NoTenant(), []tablekey.Value{tablekey.String(fmt.Sprintf("%04d-%s", i, payload))})
		if err != nil {
			t.Fatalf("TableRowKey: %v", err)
		}
		if err := tx.RecordReadKey(nil, k); err != nil {
			if de, ok := errors.AsType[*dberr.Error](err); ok && de.Reason() == reasons.TxTooLarge {
				hitLimit = true
				break
			}
			t.Fatalf("RecordReadKey(%d) = %v, want TX_TOO_LARGE", i, err)
		}
	}
	if !hitLimit {
		t.Fatal("expected SHARED reads to hit TX_TOO_LARGE within 4 MiB read_record budget")
	}
	if err := tx.Recount(); err != nil {
		t.Fatalf("Recount: %v", err)
	}
}

func isEmptyRange(r commitrequest.Range) bool {
	return r.Upper != nil && bytes.Compare(r.Lower, r.Upper) >= 0
}
