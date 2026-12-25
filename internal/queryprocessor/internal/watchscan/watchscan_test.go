package watchscan

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type testCat struct {
	names map[catName]catalog.NameTarget
	descs map[catalog.ObjectID]catalog.Descriptor
	err   error
}

type catName struct {
	ns   catalog.ObjectID
	name string
}

func (c testCat) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if c.err != nil {
		return catalog.NameTarget{}, false, c.err
	}
	t, ok := c.names[catName{ns: ns, name: name}]
	return t, ok, nil
}

func (c testCat) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if c.err != nil {
		return nil, false, c.err
	}
	d, ok := c.descs[id]
	return d, ok, nil
}

func newTestCat(t *testing.T) testCat {
	t.Helper()
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)

	local := catalog.NewTable(10)
	_, _ = local.AddColumn("id", i64)
	_, _ = local.AddColumn("shared_id", i64)
	_ = local.SetPrimaryKey("_pkey", []catalog.ColumnID{1})

	shared := catalog.NewTable(11)
	shared.Shared = true
	_, _ = shared.AddColumn("id", i64)
	_, _ = shared.AddColumn("label", str)
	_ = shared.SetPrimaryKey("_pkey", []catalog.ColumnID{1})

	grand := catalog.NewTable(12)
	_, _ = grand.AddColumn("id", i64)
	_ = grand.SetPrimaryKey("_pkey", []catalog.ColumnID{1})

	pub, err := types.ParseName("schema", catalog.PublicName)
	if err != nil {
		t.Fatal(err)
	}
	shName, err := types.ParseName("link", "sh")
	if err != nil {
		t.Fatal(err)
	}
	gName, err := types.ParseName("link", "g")
	if err != nil {
		t.Fatal(err)
	}
	sharedName, err := types.ParseName("table", "shared")
	if err != nil {
		t.Fatal(err)
	}
	grandName, err := types.ParseName("table", "grand")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shared.AddLink(catalog.NewLink(gName, []catalog.ColumnID{1}, grand.ID, pub, grandName, false, 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := local.AddLink(catalog.NewLink(shName, []catalog.ColumnID{2}, shared.ID, pub, sharedName, false, 0)); err != nil {
		t.Fatal(err)
	}
	for _, ln := range []string{"version", "ev_col", "msg", "_event_id", "_seq", "_receipt", "_state", "_scheduled_at", "_outcome", "ws", "unnest", "b"} {
		lname, err := types.ParseName("link", ln)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := local.AddLink(catalog.NewLink(lname, []catalog.ColumnID{2}, shared.ID, pub, sharedName, false, 0)); err != nil {
			t.Fatal(err)
		}
	}

	st := catalog.NewStream(20)
	_, _ = st.Schema.AddColumn("shared_id", i64)
	_, _ = st.Schema.AddColumn("ev_col", i64)
	if _, err := st.Schema.AddLink(catalog.NewLink(shName, []catalog.ColumnID{1}, shared.ID, pub, sharedName, false, 0)); err != nil {
		t.Fatal(err)
	}
	q := &catalog.Queue{ID: 21}
	_, _ = q.Schema.AddColumn("msg", str)
	cn := catalog.NewConsumer(st.ID, catalog.PublicName, "s")
	cn.ID = 22
	sch := &catalog.Schedule{ID: 23}

	ts := catalog.NewStream(24)
	wsID, _ := ts.Schema.AddColumn("ws", str)
	ts.Schema.TenantColumn = wsID
	ts.Schema.TenantType = 1
	_, _ = ts.Schema.AddColumn("ev_col", i64)
	tc := catalog.NewConsumer(ts.ID, catalog.PublicName, "ts")
	tc.ID = 25

	shadowed := catalog.NewTable(30)
	_, _ = shadowed.AddColumn("id", i64)
	_ = shadowed.SetPrimaryKey("_pkey", []catalog.ColumnID{1})

	arrI64, err := types.ArrayOf(i64)
	if err != nil {
		t.Fatal(err)
	}
	other := catalog.NewTable(31)
	_, _ = other.AddColumn("id", i64)
	_, _ = other.AddColumn("arr", arrI64)
	_ = other.SetPrimaryKey("_pkey", []catalog.ColumnID{1})

	appNS := catalog.ObjectID(40)
	appTbl := catalog.NewTable(41)
	_, _ = appTbl.AddColumn("id", i64)
	_ = appTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1})

	plain := catalog.NewTable(32)
	_, _ = plain.AddColumn("id", i64)
	_, _ = plain.AddColumn("sh", i64)
	_ = plain.SetPrimaryKey("_pkey", []catalog.ColumnID{1})

	shStruct, err := types.StructOf([]types.Field{{Name: "label", Type: str}})
	if err != nil {
		t.Fatal(err)
	}
	structy := catalog.NewTable(33)
	_, _ = structy.AddColumn("id", i64)
	_, _ = structy.AddColumn("sh", shStruct)
	_ = structy.SetPrimaryKey("_pkey", []catalog.ColumnID{1})

	return testCat{
		names: map[catName]catalog.NameTarget{
			{ns: catalog.NoNamespace, name: catalog.PublicName}: {Kind: catalog.KindNamespace, ID: catalog.PublicID},
			{ns: catalog.NoNamespace, name: "app"}:              {Kind: catalog.KindNamespace, ID: appNS},
			{ns: catalog.PublicID, name: "local"}:               local.Object(),
			{ns: catalog.PublicID, name: "shared"}:              shared.Object(),
			{ns: catalog.PublicID, name: "grand"}:               grand.Object(),
			{ns: catalog.PublicID, name: "s"}:                   st.Object(),
			{ns: catalog.PublicID, name: "q"}:                   q.Object(),
			{ns: catalog.PublicID, name: "c"}:                   cn.Object(),
			{ns: catalog.PublicID, name: "sched"}:               sch.Object(),
			{ns: catalog.PublicID, name: "ts"}:                  ts.Object(),
			{ns: catalog.PublicID, name: "tc"}:                  tc.Object(),
			{ns: catalog.PublicID, name: "cte"}:                 shadowed.Object(),
			{ns: catalog.PublicID, name: "other"}:               other.Object(),
			{ns: catalog.PublicID, name: "plain"}:               plain.Object(),
			{ns: catalog.PublicID, name: "structy"}:             structy.Object(),
			{ns: appNS, name: "t"}:                              appTbl.Object(),
		},
		descs: map[catalog.ObjectID]catalog.Descriptor{
			local.ID:    local,
			shared.ID:   shared,
			grand.ID:    grand,
			st.ID:       st,
			q.ID:        q,
			cn.ID:       cn,
			sch.ID:      sch,
			ts.ID:       ts,
			tc.ID:       tc,
			shadowed.ID: shadowed,
			other.ID:    other,
			plain.ID:    plain,
			structy.ID:  structy,
			appTbl.ID:   appTbl,
		},
	}
}

func TestRecorderExactLimit256KiBAndPlusOne(t *testing.T) {
	rec := NewRecorder(nil, false)
	exact := bytes.Repeat([]byte("k"), int(MaxReadRecordBytes))
	if err := rec.RecordReadKey(nil, exact); err != nil {
		t.Fatalf("exact %d-byte key failed: %v", MaxReadRecordBytes, err)
	}
	if rec.Bytes() != MaxReadRecordBytes || rec.RemainingReadRecord() != 0 {
		t.Fatalf("Bytes=%d Remaining=%d, want %d and 0", rec.Bytes(), rec.RemainingReadRecord(), MaxReadRecordBytes)
	}
	// Duplicate key adds zero bytes and passes.
	if err := rec.RecordReadKey(nil, exact); err != nil {
		t.Fatalf("duplicate key at limit failed: %v", err)
	}
	// One more byte fails with TX_TOO_LARGE limit=watch_read_record without mutating state.
	err := rec.RecordReadKey(nil, []byte("x"))
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.TxTooLarge {
		t.Fatalf("limit+1 error = %v, want TX_TOO_LARGE", err)
	}
	if got, ok := de.Value(reasons.MetadataLimit); !ok || got != "watch_read_record" {
		t.Fatalf("limit metadata = (%q, %t), want (watch_read_record, true)", got, ok)
	}
	out := rec.Record()
	if len(out.LocalReads) != 1 || out.Bytes != MaxReadRecordBytes || out.ReadsShared {
		t.Fatalf("state mutated on rejected read: %+v", out)
	}

	// Range read boundary: exact 262144 passes, +1 fails.
	r2 := NewRecorder(nil, false)
	lo := bytes.Repeat([]byte("a"), 131072)
	hi := bytes.Repeat([]byte("b"), 131072)
	if err := r2.RecordReadRange(nil, lo, hi); err != nil {
		t.Fatalf("exact range failed: %v", err)
	}
	if err := r2.RecordReadRange(nil, []byte("c"), nil); err == nil {
		t.Fatal("range exceeding MaxReadRecordBytes succeeded")
	}
}

func TestRecorderSharedLocalCatalogRefsAndDedup(t *testing.T) {
	cat := newTestCat(t)
	rec := NewRecorder(cat, true)
	localKey, err := tablekey.TableRowKey(10, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	sharedKey, err := tablekey.TableRowKey(11, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	if err := rec.RecordReadKey(nil, localKey); err != nil {
		t.Fatal(err)
	}
	if err := rec.RecordReadKey(nil, localKey); err != nil {
		t.Fatal(err)
	}
	if err := rec.RecordReadKey(nil, sharedKey); err != nil {
		t.Fatal(err)
	}
	if err := rec.RecordReadRange(nil, localKey, append(bytes.Clone(localKey), 0xff)); err != nil {
		t.Fatal(err)
	}
	if err := rec.RecordReadRange(nil, localKey, append(bytes.Clone(localKey), 0xff)); err != nil {
		t.Fatal(err)
	}
	refs := []bind.CatalogRef{
		bind.NameCatalogRef(catalog.PublicID, "local"),
		bind.DescriptorCatalogRef(10),
	}
	if err := rec.RecordCatalogRefs(refs); err != nil {
		t.Fatal(err)
	}
	if err := rec.RecordCatalogRefs([]bind.CatalogRef{{}}); err == nil {
		t.Fatal("zero CatalogRef must fail closed")
	}

	out := rec.Record()
	if !out.ReadsShared {
		t.Fatal("ReadsShared = false, want true")
	}
	if len(out.SharedReads) != 1 || !bytes.Equal(out.SharedReads[0].Lower, sharedKey) {
		t.Fatalf("unexpected SharedReads: %+v", out.SharedReads)
	}
	// localKey + local range + 2 catalog ref point keys = 4 local reads.
	if len(out.LocalReads) != 4 {
		t.Fatalf("len(LocalReads) = %d, want 4", len(out.LocalReads))
	}
	wantBytes := account.KeyReadSize(localKey) +
		account.KeyReadSize(sharedKey) +
		account.RangeReadSize(localKey, append(bytes.Clone(localKey), 0xff)) +
		account.KeyReadSize(catalog.NameKey(catalog.PublicID, "local")) +
		account.KeyReadSize(catalog.DescriptorKey(10))
	if out.Bytes != wantBytes {
		t.Fatalf("Bytes = %d, want %d", out.Bytes, wantBytes)
	}

	// hasShared = false routes even SHARED table keys to LocalReads.
	globalRec := NewRecorder(nil, false)
	if err := globalRec.RecordReadKey(nil, sharedKey); err != nil {
		t.Fatal(err)
	}
	if g := globalRec.Record(); g.ReadsShared || len(g.SharedReads) != 0 || len(g.LocalReads) != 1 {
		t.Fatalf("global recorder misclassified shared key: %+v", g)
	}

	// hasShared = true with nil catalog fails closed on row data keys.
	badRec := NewRecorder(nil, true)
	if err := badRec.RecordReadKey(nil, sharedKey); err == nil {
		t.Fatal("expected error with nil catalog and hasShared=true")
	}
}

func TestRecorderRecordsNameKeyOnlyRef(t *testing.T) {
	rec := NewRecorder(newTestCat(t), true)
	wantKey := catalog.NameKey(catalog.PublicID, "renamed_only")
	if err := rec.RecordCatalogRefs([]bind.CatalogRef{bind.NameCatalogRef(catalog.PublicID, "renamed_only")}); err != nil {
		t.Fatal(err)
	}
	out := rec.Record()
	if out.ReadsShared || len(out.SharedReads) != 0 {
		t.Fatalf("name key ref routed to SharedReads: %+v", out)
	}
	if len(out.LocalReads) != 1 || !bytes.Equal(out.LocalReads[0].Lower, wantKey) {
		t.Fatalf("LocalReads = %+v, want single NameKey %x", out.LocalReads, wantKey)
	}
	if want := account.KeyReadSize(wantKey); out.Bytes != want {
		t.Fatalf("Bytes = %d, want %d", out.Bytes, want)
	}
}

func TestRecorderReverseBitmapMergeAndShrinkDelta(t *testing.T) {
	cat := newTestCat(t)
	rec := NewRecorder(cat, true)
	bm1 := bitmap.NewRoaring()
	for i := uint64(0); i < 400; i += 2 {
		bm1.Add(i)
	}
	bm2 := bitmap.NewRoaring()
	for i := uint64(1); i < 400; i += 2 {
		bm2.Add(i)
	}
	if err := rec.RecordReadReverseBitmap(nil, 11, 1, keyspace.NoTenant(), bm1); err != nil {
		t.Fatal(err)
	}
	sizeAfter1 := rec.Bytes()
	if err := rec.RecordReadReverseBitmap(nil, 11, 1, keyspace.NoTenant(), bm2); err != nil {
		t.Fatal(err)
	}
	// Merging odd+even into a single contiguous run [0..399] compresses smaller.
	merged := bm1.Clone()
	merged.Or(bm2)
	merged.RunOptimize()
	prefix, err := tablekey.BitmapReversePrefix(11, 1, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	want := account.ReverseBitmapReadSize(prefix, merged.EncodedLen())
	out := rec.Record()
	if !out.ReadsShared || len(out.SharedReads) != 1 {
		t.Fatalf("expected 1 shared reverse bitmap read, got %+v", out)
	}
	if out.Bytes != want || out.Bytes >= sizeAfter1 {
		t.Fatalf("merged bytes = %d (after1=%d), want %d (strictly smaller)", out.Bytes, sizeAfter1, want)
	}
	if err := rec.RecordReadReverseBitmap(nil, 11, 1, keyspace.NoTenant(), bitmap.NewRoaring()); err != nil {
		t.Fatal(err)
	}
	if rec.Bytes() != want {
		t.Fatalf("empty bitmap altered bytes: %d vs %d", rec.Bytes(), want)
	}
}

func TestRecorderSharedRange(t *testing.T) {
	cat := newTestCat(t)
	rec := NewRecorder(cat, true)
	sharedLo, err := tablekey.TableRowKey(11, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	sharedHi, err := tablekey.TableRowKey(11, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(10)})
	if err != nil {
		t.Fatal(err)
	}
	if err := rec.RecordReadRange(nil, sharedLo, sharedHi); err != nil {
		t.Fatal(err)
	}
	out := rec.Record()
	if !out.ReadsShared || len(out.SharedReads) != 1 || len(out.LocalReads) != 0 {
		t.Fatalf("shared range misclassified: %+v", out)
	}
	if !bytes.Equal(out.SharedReads[0].Lower, sharedLo) || !bytes.Equal(out.SharedReads[0].Upper, sharedHi) {
		t.Fatalf("unexpected SharedReads[0]: %+v", out.SharedReads[0])
	}
}

func bitmapChunks(start, count uint64) *bitmap.RoaringBitmap {
	bm := bitmap.NewRoaring()
	for c := range count {
		base := (start + c) << 16
		for i := range uint64(4100) {
			bm.Add(base + i*2)
		}
	}
	return bm
}

func assertWatchReadRecordLimit(t *testing.T, err error) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.TxTooLarge {
		t.Fatalf("error = %v, want TX_TOO_LARGE", err)
	}
	if got, ok := de.Value(reasons.MetadataLimit); !ok || got != "watch_read_record" {
		t.Fatalf("limit metadata = (%q, %t), want (watch_read_record, true)", got, ok)
	}
}

func TestRecorderReverseBitmapLimit(t *testing.T) {
	cat := newTestCat(t)

	// First insert exceeding 256 KiB fails without mutating state.
	rec1 := NewRecorder(cat, true)
	over := bitmapChunks(0, 33)
	assertWatchReadRecordLimit(t, rec1.RecordReadReverseBitmap(nil, 11, 1, keyspace.NoTenant(), over))
	if out := rec1.Record(); out.Bytes != 0 || len(out.SharedReads) != 0 || out.ReadsShared {
		t.Fatalf("state mutated on rejected initial reverse bitmap: %+v", out)
	}

	// Merge delta pushing total over 256 KiB fails without mutating state.
	rec2 := NewRecorder(cat, true)
	first := bitmapChunks(0, 31)
	if err := rec2.RecordReadReverseBitmap(nil, 11, 1, keyspace.NoTenant(), first); err != nil {
		t.Fatalf("initial under-cap reverse bitmap failed: %v", err)
	}
	beforeBytes := rec2.Bytes()
	beforeLen := rec2.Record().SharedReads[0].ReverseRows.EncodedLen()
	delta := bitmapChunks(31, 2)
	assertWatchReadRecordLimit(t, rec2.RecordReadReverseBitmap(nil, 11, 1, keyspace.NoTenant(), delta))
	after := rec2.Record()
	if after.Bytes != beforeBytes || len(after.SharedReads) != 1 || after.SharedReads[0].ReverseRows.EncodedLen() != beforeLen {
		t.Fatalf("state mutated on rejected reverse bitmap merge: before=%d/%d after=%d/%d",
			beforeBytes, beforeLen, after.Bytes, after.SharedReads[0].ReverseRows.EncodedLen())
	}
}

func TestSurvivingSelectPrivileges(t *testing.T) {
	cat := newTestCat(t)
	var tn tenant.Key
	if _, err := SurvivingSelectPrivileges(nil, nil, tn); err == nil {
		t.Fatal("nil catalog must fail closed")
	}
	if reqs, err := SurvivingSelectPrivileges(nil, cat, tn); err != nil || len(reqs) != 0 {
		t.Fatalf("nil query = (%+v, %v), want (nil, nil)", reqs, err)
	}

	pub, err := types.ParseName("schema", catalog.PublicName)
	if err != nil {
		t.Fatal(err)
	}
	app, err := types.ParseName("schema", "app")
	if err != nil {
		t.Fatal(err)
	}
	mustTarget := func(fn func(types.ValidName, types.ValidName) authz.PrivilegeTarget, ns types.ValidName, name string) string {
		on, err := types.ParseName("object", name)
		if err != nil {
			t.Fatal(err)
		}
		return targetSortKey(fn(ns, on))
	}

	cases := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "cte shadows unqualified but not qualified",
			sql:  "WITH cte AS (SELECT id FROM local) SELECT id FROM cte UNION SELECT id FROM public.cte",
			want: []string{
				mustTarget(authz.TableTarget, pub, "cte"),
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "cte self reference sees surviving catalog table before definition",
			sql:  "WITH cte AS (SELECT id FROM cte) SELECT id FROM cte",
			want: []string{
				mustTarget(authz.TableTarget, pub, "cte"),
			},
		},
		{
			name: "surviving links and correlated subquery link",
			sql:  "SELECT l.sh.label, l.sh.(g.id), l.dropped_col FROM local AS l WHERE EXISTS (SELECT 1 FROM dropped AS d WHERE d.x = l.sh.g.id)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "grand"),
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "shared"),
			},
		},
		{
			name: "dropped schema and object ignored while surviving schema kept",
			sql:  "SELECT 1 FROM gone_ns.x UNION SELECT 1 FROM app.t UNION SELECT 1 FROM system.tables",
			want: []string{
				mustTarget(authz.TableTarget, app, "t"),
			},
		},
		{
			name: "event table functions and stream links",
			sql:  "SELECT ev.sh.label FROM s AS ev UNION SELECT msg FROM scheduled_events(q) UNION SELECT msg FROM dead_letters(c)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "shared"),
				mustTarget(authz.StreamTarget, pub, "s"),
				mustTarget(authz.QueueTarget, pub, "q"),
				mustTarget(authz.ConsumerTarget, pub, "c"),
			},
		},
		{
			name: "cte shadows catalog table without qualified reference",
			sql:  "WITH cte AS (SELECT id FROM local) SELECT id FROM cte",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "dropped alias shadows outer link",
			sql:  "SELECT 1 FROM local AS x WHERE EXISTS (SELECT 1 FROM dropped AS x WHERE x.sh.label = 'a')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "cte alias shadows outer link",
			sql:  "WITH cte AS (SELECT id FROM other) SELECT 1 FROM local AS x WHERE EXISTS (SELECT 1 FROM cte AS x WHERE x.sh.label = 'a')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "other"),
			},
		},
		{
			name: "surviving table without link shadows outer link",
			sql:  "SELECT 1 FROM local AS x WHERE EXISTS (SELECT 1 FROM other AS x WHERE x.sh.label = 'a')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "other"),
			},
		},
		{
			name: "unnest alias shadows outer link",
			sql:  "SELECT 1 FROM local AS x WHERE EXISTS (SELECT 1 FROM other, unnest(other.arr) AS x WHERE x.sh.label = 'a')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "other"),
			},
		},
		{
			name: "order by link privilege",
			sql:  "SELECT id FROM local ORDER BY sh.label",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "shared"),
			},
		},
		{
			name: "order by switch link privilege",
			sql:  "SELECT id FROM local ORDER BY SWITCH $s WHEN 'a' THEN sh.label WHEN 'b' THEN id END",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "shared"),
			},
		},
		{
			name: "group by link privilege",
			sql:  "SELECT id FROM local GROUP BY sh.label",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "shared"),
			},
		},
		{
			name: "having subquery privilege",
			sql:  "SELECT id FROM local GROUP BY id HAVING EXISTS (SELECT 1 FROM grand)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "grand"),
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "inner surviving table column shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM plain WHERE plain.id = local.id AND sh = 1) AND EXISTS (SELECT 1 FROM dropped)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "plain"),
			},
		},
		{
			name: "inner struct column shadows outer link path",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM structy WHERE sh.label = 'a')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "structy"),
			},
		},
		{
			name: "unqualified unnest alias shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM unnest(ARRAY[1]) AS sh WHERE sh = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "unnest column list shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM unnest(ARRAY[STRUCT(1 AS sh)]) AS u(sh) WHERE sh = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "cte output alias shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (WITH c AS (SELECT id AS sh FROM plain) SELECT 1 FROM c WHERE sh = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "plain"),
			},
		},
		{
			name: "cte star output column shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (WITH c AS (SELECT * FROM plain) SELECT 1 FROM c WHERE sh = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "plain"),
			},
		},
		{
			name: "cte qualified star struct column shadows outer link path",
			sql:  "SELECT 1 FROM local WHERE EXISTS (WITH c AS (SELECT s.* FROM structy AS s) SELECT 1 FROM c WHERE sh.label = 'a')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "structy"),
			},
		},
		{
			name: "select alias shadows outer link in order by",
			sql:  "SELECT id AS sh FROM local ORDER BY sh",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "select alias shadows outer link in order by switch",
			sql:  "SELECT id AS sh FROM local ORDER BY SWITCH $s WHEN 'a' THEN sh WHEN 'b' THEN id END",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "multi-part order by ref ignores select alias and follows link",
			sql:  "SELECT id AS sh FROM local ORDER BY sh.label",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "shared"),
			},
		},
		{
			name: "unshadowed unqualified link path adds target privilege",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM other WHERE sh.label = 'a')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "other"),
				mustTarget(authz.TableTarget, pub, "shared"),
			},
		},
		{
			name: "dropped relation does not shadow unknown unqualified link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM dropped WHERE sh = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "shared"),
			},
		},
		{
			name: "event function argument is not walked as outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM dead_letters(sh))",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "dropped event function argument qualifier shadows outer link",
			sql:  "SELECT 1 FROM local AS gone WHERE EXISTS (SELECT 1 FROM dead_letters(gone) WHERE gone.sh.label = 'a')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "system view column shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM system.server WHERE version = 'x')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "stream user and system columns shadow outer links",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM s WHERE ev_col = 1 AND _event_id = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.StreamTarget, pub, "s"),
			},
		},
		{
			name: "queue user and system columns shadow outer links",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM q WHERE msg = 'a' AND _seq = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.QueueTarget, pub, "q"),
			},
		},
		{
			name: "consumer dead_letters user and system columns shadow outer links",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM dead_letters(c) WHERE ev_col = 1 AND _event_id = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.ConsumerTarget, pub, "c"),
			},
		},
		{
			name: "scheduled_events user and system columns shadow outer links",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM scheduled_events(q) WHERE msg = 'a' AND _receipt = 'r')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.QueueTarget, pub, "q"),
			},
		},
		{
			name: "unsettled_events user and system columns shadow outer links",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM unsettled_events(q) WHERE msg = 'a' AND _state = 's')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.QueueTarget, pub, "q"),
			},
		},
		{
			name: "schedule dead_letters system column shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM dead_letters(sched) WHERE _scheduled_at = 't')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.ScheduleTarget, pub, "sched"),
			},
		},
		{
			name: "completed_events consumer payload column does not shadow outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM completed_events(c) WHERE ev_col = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "shared"),
				mustTarget(authz.ConsumerTarget, pub, "c"),
			},
		},
		{
			name: "completed_events queue payload column does not shadow outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM completed_events(q) WHERE msg = 'a')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "shared"),
				mustTarget(authz.QueueTarget, pub, "q"),
			},
		},
		{
			name: "completed_events system column shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM completed_events(c) WHERE _outcome = 'ACK')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.ConsumerTarget, pub, "c"),
			},
		},
		{
			name: "completed_events schedule system column shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM completed_events(sched) WHERE _outcome = 'ACK')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.ScheduleTarget, pub, "sched"),
			},
		},
		{
			name: "completed_events tenant key shadows outer link while payload does not",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM completed_events(tc) WHERE ws = 'acme' AND ev_col = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "shared"),
				mustTarget(authz.ConsumerTarget, pub, "tc"),
			},
		},
		{
			name: "completed_events tenant key alone shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM completed_events(tc) WHERE ws = 'acme')",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.ConsumerTarget, pub, "tc"),
			},
		},
		{
			name: "unaliased unnest default name shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (SELECT 1 FROM unnest(ARRAY[1]) WHERE unnest = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
			},
		},
		{
			name: "cte qualified star exposes only matching relation column",
			sql:  "SELECT 1 FROM local WHERE EXISTS (WITH c AS (SELECT a.* FROM plain AS a, unnest(ARRAY[1]) AS b) SELECT 1 FROM c WHERE sh = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "plain"),
			},
		},
		{
			name: "cte qualified star does not expose non-matching relation column",
			sql:  "SELECT 1 FROM local WHERE EXISTS (WITH c AS (SELECT a.* FROM plain AS a, unnest(ARRAY[1]) AS b) SELECT 1 FROM c WHERE b = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "plain"),
				mustTarget(authz.TableTarget, pub, "shared"),
			},
		},
		{
			name: "cte postfix field output name shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (WITH c AS (SELECT (s).sh FROM structy AS s) SELECT 1 FROM c WHERE sh = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "structy"),
			},
		},
		{
			name: "cte postfix project output name shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (WITH c AS (SELECT s.sh.(label) FROM structy AS s) SELECT 1 FROM c WHERE sh = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "structy"),
			},
		},
		{
			name: "cte postfix field then project output name shadows outer link",
			sql:  "SELECT 1 FROM local WHERE EXISTS (WITH c AS (SELECT (s).sh.(label) FROM structy AS s) SELECT 1 FROM c WHERE sh = 1)",
			want: []string{
				mustTarget(authz.TableTarget, pub, "local"),
				mustTarget(authz.TableTarget, pub, "structy"),
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parsed, perr := syntax.Parse(tc.sql)
			if perr != nil {
				t.Fatalf("parse %q: %v", tc.sql, perr)
			}
			reqs, err := SurvivingSelectPrivileges(parsed.Statement.(*syntax.Query), cat, tn)
			if err != nil {
				t.Fatalf("SurvivingSelectPrivileges(%q): %v", tc.sql, err)
			}
			var got []string
			for _, req := range reqs {
				if req.Privilege != authz.PrivSelect || req.Tenant != opt.None[tenant.Key]() {
					t.Fatalf("unexpected privilege/tenant: %+v", req)
				}
				got = append(got, targetSortKey(req.Target))
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("targets = %v, want %v", got, tc.want)
			}
		})
	}

	// Propagates catalog read error immediately.
	boom := errors.New("catalog unavailable")
	parsed, perr := syntax.Parse("SELECT * FROM local")
	if perr != nil {
		t.Fatal(perr)
	}
	if _, err := SurvivingSelectPrivileges(parsed.Statement.(*syntax.Query), testCat{err: boom}, tn); !errors.Is(err, boom) {
		t.Fatalf("catalog error = %v, want %v", err, boom)
	}
}

func TestSurvivingSelectPrivilegesTenantField(t *testing.T) {
	cat := newTestCat(t)
	parsed, perr := syntax.Parse("SELECT id FROM local")
	if perr != nil {
		t.Fatal(perr)
	}
	q := parsed.Statement.(*syntax.Query)

	nonEmpty, err := tenant.Parse(ids.TenantTypeID(1), "acme", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	reqs, err := SurvivingSelectPrivileges(q, cat, nonEmpty)
	if err != nil {
		t.Fatal(err)
	}
	if len(reqs) != 1 || reqs[0].Tenant != opt.Some(nonEmpty) {
		t.Fatalf("non-empty tenant reqs = %+v, want Tenant=%+v", reqs, opt.Some(nonEmpty))
	}

	emptyReqs, err := SurvivingSelectPrivileges(q, cat, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	if len(emptyReqs) != 1 || emptyReqs[0].Tenant != opt.None[tenant.Key]() {
		t.Fatalf("empty tenant reqs = %+v, want Tenant=None", emptyReqs)
	}
}

func TestSurvivingSelectPrivilegesIgnoresNonPublicLinksAndColumns(t *testing.T) {
	cat := newTestCat(t)
	i64 := types.Of(types.Int64)
	pub, err := types.ParseName("schema", catalog.PublicName)
	if err != nil {
		t.Fatal(err)
	}
	secret := catalog.NewTable(99)
	_, _ = secret.AddColumn("id", i64)
	_ = secret.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	secretName, err := types.ParseName("table", "secret")
	if err != nil {
		t.Fatal(err)
	}
	cat.descs[secret.ID] = secret
	cat.names[catName{ns: catalog.PublicID, name: "secret"}] = catalog.NameTarget{Kind: catalog.KindTable, ID: secret.ID}

	local := cat.descs[10].(*catalog.Table).Clone()
	woName, err := types.ParseName("link", "wo_link")
	if err != nil {
		t.Fatal(err)
	}
	woLink := catalog.NewLink(woName, []catalog.ColumnID{1}, secret.ID, pub, secretName, true, 0)
	woLink.Stage = catalog.StageWriteOnly
	if _, err := local.AddLink(woLink); err != nil {
		t.Fatal(err)
	}
	cat.descs[10] = local

	// A hidden column of an inner relation has the name of the outer link sh.
	grand := cat.descs[12].(*catalog.Table).Clone()
	if _, err := grand.AddColumn("sh", i64); err != nil {
		t.Fatal(err)
	}
	grand.Columns[len(grand.Columns)-1].Stage = catalog.StageWriteOnly
	cat.descs[12] = grand

	shared := cat.descs[11].(*catalog.Table).Clone()
	stepWOName, err := types.ParseName("link", "step_wo")
	if err != nil {
		t.Fatal(err)
	}
	stepWOLink := catalog.NewLink(stepWOName, []catalog.ColumnID{1}, secret.ID, pub, secretName, true, 0)
	stepWOLink.Stage = catalog.StageWriteOnly
	if _, err := shared.AddLink(stepWOLink); err != nil {
		t.Fatal(err)
	}
	cat.descs[11] = shared

	onName := func(n string) types.ValidName {
		t.Helper()
		v, err := types.ParseName("object", n)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, tc := range []struct {
		name string
		sql  string
		want []string
	}{
		{
			// Traversing a StageWriteOnly link directly (wo_link) or via
			// stepLink (sh.step_wo) must not emit secret.
			name: "non-public links",
			sql:  "SELECT wo_link.id, sh.step_wo.id, sh.g.id FROM local",
			want: []string{"grand", "local", "shared"},
		},
		{
			name: "non-public inner column does not shadow outer link",
			sql:  "SELECT 1 FROM local AS l WHERE EXISTS (SELECT 1 FROM grand WHERE sh.label = 'a')",
			want: []string{"grand", "local", "shared"},
		},
	} {
		parsed, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		reqs, err := SurvivingSelectPrivileges(parsed.Statement.(*syntax.Query), cat, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}
		got := make([]string, len(reqs))
		for i, r := range reqs {
			got[i] = targetSortKey(r.Target)
		}
		slices.Sort(got)
		want := make([]string, len(tc.want))
		for i, n := range tc.want {
			want[i] = targetSortKey(authz.TableTarget(pub, onName(n)))
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: SurvivingSelectPrivileges = %v, want %v", tc.name, got, want)
		}
	}
}

func targetSortKey(t authz.PrivilegeTarget) string {
	return t.Match(authz.PrivilegeTargetCases[string]{
		Instance:   func() string { return "0:" },
		Schema:     func(s types.ValidName) string { return "1:" + s.String() },
		TenantType: func(id ids.TenantTypeID) string { return fmt.Sprintf("2:%d", id) },
		Table:      func(s, n types.ValidName) string { return "3:" + s.String() + "\x00" + n.String() },
		Stream:     func(s, n types.ValidName) string { return "4:" + s.String() + "\x00" + n.String() },
		Queue:      func(s, n types.ValidName) string { return "5:" + s.String() + "\x00" + n.String() },
		Consumer:   func(s, n types.ValidName) string { return "6:" + s.String() + "\x00" + n.String() },
		Schedule:   func(s, n types.ValidName) string { return "7:" + s.String() + "\x00" + n.String() },
		SystemView: func(v types.ValidName) string { return "8:" + v.String() },
	})
}
