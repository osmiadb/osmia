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

	st := catalog.NewStream(20)
	_, _ = st.Schema.AddColumn("shared_id", i64)
	if _, err := st.Schema.AddLink(catalog.NewLink(shName, []catalog.ColumnID{1}, shared.ID, pub, sharedName, false, 0)); err != nil {
		t.Fatal(err)
	}
	q := &catalog.Queue{ID: 21}
	_, _ = q.Schema.AddColumn("msg", str)
	cn := catalog.NewConsumer(st.ID, catalog.PublicName, "s")
	cn.ID = 22
	sch := &catalog.Schedule{ID: 23}

	shadowed := catalog.NewTable(30)
	_, _ = shadowed.AddColumn("id", i64)
	_ = shadowed.SetPrimaryKey("_pkey", []catalog.ColumnID{1})

	appNS := catalog.ObjectID(40)
	appTbl := catalog.NewTable(41)
	_, _ = appTbl.AddColumn("id", i64)
	_ = appTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1})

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
			{ns: catalog.PublicID, name: "cte"}:                 shadowed.Object(),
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
			shadowed.ID: shadowed,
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
