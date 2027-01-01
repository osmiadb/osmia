package exec

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type countingMapTxn struct {
	*readsTxn
	originPrefix []byte
	originMaps   int
}

func (c *countingMapTxn) Lookup(key []byte) ([]byte, bool, error) {
	if bytes.HasPrefix(key, c.originPrefix) {
		c.originMaps++
	}
	return c.readsTxn.Lookup(key)
}

func (c *countingMapTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if err := c.RecordReadKey(src, key); err != nil {
		return nil, false, err
	}
	return c.Lookup(key)
}

// TestCrossLinkPageUsesColumnarPKs verifies that ScanCrossLinkPage serves
// sealed origin primary keys from .cpart files, skipping origin row_id_map
// lookups while matching the KV-only path in rows, tokens, peak memory, and
// recorded OCC reads.
func TestCrossLinkPageUsesColumnarPKs(t *testing.T) {
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}
	str := types.Of(types.String)

	targets := catalog.NewTable(481)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "grp", Type: ni64}} {
		if _, err := targets.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := targets.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := targets.AddIndex(2); err != nil {
		t.Fatal(err)
	}

	origins := catalog.NewTable(482)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "tid", Type: ni64}, {Name: "pad", Type: str}} {
		if _, err := origins.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := origins.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := origins.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := origins.AddLink(catalog.Link{Name: "tgt", Columns: []catalog.ColumnID{2}, TargetTable: targets.ID, TargetSchema: "public", TargetName: "targets", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	cat := newMultiCatalog(namedTable{"targets", targets}, namedTable{"origins", origins})
	kv := newPageTestTxn(cat)
	atTargets := codec.Prepare(catalog.TableRef{Def: targets, Name: "public.targets"})
	atOrigins := codec.Prepare(catalog.TableRef{Def: origins, Name: "public.origins"})
	setupAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()

	for _, r := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(10)},
		{types.Int64Value(2), types.Int64Value(20)},
		{types.Int64Value(3), types.Int64Value(30)},
		{types.Int64Value(4), types.Null()},
	} {
		row, err := rowwrite.NewCheckedRow(atTargets, r, nil, allowAllCheck)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, setupAcct, &atTargets, "VALUES", rowwrite.Change{New: opt.Some(row)}); err != nil {
			t.Fatal(err)
		}
	}
	kv.nextNum = 0
	for id := int64(1); id <= 40; id++ {
		tid := types.Int64Value((id % 4) + 1)
		if id%10 == 0 {
			tid = types.Null()
		}
		row, err := rowwrite.NewCheckedRow(atOrigins, []types.Value{types.Int64Value(id), tid, types.StringValue("p")}, nil, allowAllCheck)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, setupAcct, &atOrigins, "VALUES", rowwrite.Change{New: opt.Some(row)}); err != nil {
			t.Fatal(err)
		}
	}
	counterKey, err := tablekey.RowIdCounterKey(origins.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	counterVal, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: kv.nextNum})
	if err != nil {
		t.Fatal(err)
	}
	kv.keys[string(counterKey)] = counterVal

	proj := accesstest.New()
	if err := proj.Seal(atOrigins, keyspace.NoTenant(), kv.nextNum, 16, colState{kv}); err != nil {
		t.Fatal(err)
	}
	emptyProj := accesstest.New()
	originMapSpan, err := tablekey.RowIdMapSpan(origins.ID, keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}

	const sql = "SELECT o.id, o.pad FROM origins AS o ORDER BY o.tgt.grp ASC"
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
	if err != nil {
		t.Fatal(err)
	}
	p := plan.Build(bound.Statement)
	fp := QueryFingerprint(testDatabaseHistory(), parsed, nil, tenant.Key{})

	runOne := func(pr *accesstest.Projection, token string) (res orderRun, mapLookups int) {
		base := &readsTxn{colTestTxn: &colTestTxn{pageTestTxn: kv, proj: pr}, reverse: map[string]*bitmap.RoaringBitmap{}}
		tx := &countingMapTxn{readsTxn: base, originPrefix: originMapSpan.Start}
		acct := newMemAcct(t, nil)
		sink := &pageStreamSink{}
		tokens, err := StreamPage(Transactional(tx), acct, p, nil, &pageTestLeader{}, PageRequest{Size: 12, Token: token, Fingerprint: fp}, sink)
		if err != nil {
			t.Fatalf("StreamPage: %v", err)
		}
		return orderRun{
			rows:  idList(sink.rows),
			next:  tokens.Next,
			prev:  tokens.Prev,
			peak:  acct.PeakMemory(),
			reads: base.record(),
		}, tx.originMaps
	}

	var allFiles, allKV []int64
	var lastPrevFiles, lastPrevKV string
	for tokF, tokK := "", ""; ; {
		f, fMaps := runOne(proj, tokF)
		k, kMaps := runOne(emptyProj, tokK)
		if !slices.Equal(f.rows, k.rows) || f.next != k.next || f.prev != k.prev {
			t.Fatalf("token %q: files=%v(%q,%q) kv=%v(%q,%q)", tokF, f.rows, f.next, f.prev, k.rows, k.next, k.prev)
		}
		if f.peak != k.peak {
			t.Fatalf("token %q: peak files=%d kv=%d", tokF, f.peak, k.peak)
		}
		if f.reads != k.reads {
			t.Fatalf("token %q: reads differ:\nfiles: %s\nkv:    %s", tokF, f.reads, k.reads)
		}
		if fMaps != 0 || kMaps == 0 {
			t.Fatalf("token %q: origin row_id_map lookups files=%d kv=%d, want 0 and >0", tokF, fMaps, kMaps)
		}
		allFiles = append(allFiles, f.rows...)
		allKV = append(allKV, k.rows...)
		lastPrevFiles, lastPrevKV = f.prev, k.prev
		if f.next == "" {
			break
		}
		tokF, tokK = f.next, k.next
	}
	if len(allFiles) != 40 || !slices.Equal(allFiles, allKV) {
		t.Fatalf("collected %d rows (kv %d), want 40 matching rows", len(allFiles), len(allKV))
	}
	if lastPrevFiles != "" {
		f, fMaps := runOne(proj, lastPrevFiles)
		k, kMaps := runOne(emptyProj, lastPrevKV)
		if !slices.Equal(f.rows, k.rows) || f.reads != k.reads || f.peak != k.peak || fMaps != 0 || kMaps == 0 {
			t.Fatalf("reverse page mismatch: files=%v(maps=%d,peak=%d) kv=%v(maps=%d,peak=%d)", f.rows, fMaps, f.peak, k.rows, kMaps, k.peak)
		}
	}
}

// TestSplitOrderWhereDisjointNullOrder verifies that combining IS NULL and
// non-NULL equality on the same index collapses to Some(empty) via TakeKeys.
func TestSplitOrderWhereDisjointNullOrder(t *testing.T) {
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}
	tbl := catalog.NewTable(491)
	if _, err := tbl.AddColumn("id", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("grp", ni64); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	grpIdx, err := tbl.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	tx := newPageTestTxn(oneTable{t: tbl})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	parsed, perr := syntax.ParseCanonical("SELECT 10 FROM t")
	if perr != nil {
		t.Fatal(perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: oneTable{t: tbl}}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	p := plan.Build(bound.Statement)
	r, _ := newRun(Transactional(tx), tx, acct, p, nil, &pageTestLeader{})
	defer func() { _ = r.cursors.close() }()
	scope := &lazyScope{acct: acct}
	defer scope.release()

	disjoint := access.AndPred{Children: []access.BitmapPredicate{
		access.IsNullPred{IndexID: grpIdx},
		access.EqPred{IndexID: grpIdx, Value: types.Int64Value(10)},
	}}
	ks, rest, err := access.TakeKeys(r.tables.table(catalog.TableRef{Def: tbl}), acct, catalog.IndexKey(grpIdx), disjoint)
	if err != nil {
		t.Fatalf("TakeKeys: %v", err)
	}
	gotKS, ok := ks.Get()
	if !ok || !gotKS.IsEmpty() || rest != nil {
		t.Fatalf("TakeKeys disjoint = (ks=%v, rest=%T), want Some(empty) and nil rest", ks, rest)
	}
}

type overlayWriteTxn struct {
	*pageTestTxn
	written map[string]bool
}

func (o *overlayWriteTxn) Put(key, value []byte) error {
	o.written[string(key)] = false
	return o.pageTestTxn.Put(key, value)
}

func (o *overlayWriteTxn) PutRow(key, value []byte, _ txn.Rows) error {
	return o.Put(key, value)
}

func (o *overlayWriteTxn) Delete(key []byte) error {
	o.written[string(key)] = true
	return o.pageTestTxn.Delete(key)
}

func (o *overlayWriteTxn) DeleteRow(key []byte, _ txn.Rows) error {
	return o.Delete(key)
}

type overlayColTxn struct {
	*readsTxn
	written map[string]bool
}

func (o *overlayColTxn) Columnar() (txn.Columnar, bool, error) { return o, true, nil }

func (o *overlayColTxn) Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (bool, error) {
	up, hasUpper := upper.Get()
	keys := make([]string, 0, len(o.written))
	for k := range o.written {
		if k >= string(lower) && (!hasUpper || k < string(up)) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		if err := fn([]byte(k), o.written[k]); err != nil {
			return false, err
		}
	}
	return false, nil
}

type countingOverlayMapTxn struct {
	*overlayColTxn
	originPrefix []byte
	originMaps   int
	lookedMaps   []uint64
}

func (c *countingOverlayMapTxn) Lookup(key []byte) ([]byte, bool, error) {
	if bytes.HasPrefix(key, c.originPrefix) {
		c.originMaps++
		if _, _, rid, err := tablekey.DecodeRowIdMapKey(key, typestest.TenantTypeID); err == nil {
			c.lookedMaps = append(c.lookedMaps, uint64(rid))
		}
	}
	return c.overlayColTxn.Lookup(key)
}

func (c *countingOverlayMapTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if err := c.RecordReadKey(src, key); err != nil {
		return nil, false, err
	}
	return c.Lookup(key)
}

// TestCrossLinkPageTenantedMixedColumnarOverlay exercises ScanCrossLinkPage
// over a tenanted table combining sealed .cpart rows, marked rows, hot-tail
// rows, and an uncommitted overlay (INSERT, UPDATE moving link target, UPDATE
// keeping row ID, DELETE), asserting parity with KV-only reads and exact
// row_id_map fallback counts.
func TestCrossLinkPageTenantedMixedColumnarOverlay(t *testing.T) {
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}
	str := types.Of(types.String)
	tStr := typestest.Tenant(str)

	targets := catalog.NewTable(495)
	targets.TenantType, targets.TenantColumn = typestest.TenantTypeID, 2
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "org", Type: tStr}, {Name: "grp", Type: ni64}} {
		if _, err := targets.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := targets.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := targets.AddIndex(3); err != nil {
		t.Fatal(err)
	}

	origins := catalog.NewTable(496)
	origins.TenantType, origins.TenantColumn = typestest.TenantTypeID, 2
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "org", Type: tStr}, {Name: "tid", Type: ni64}, {Name: "pad", Type: str}} {
		if _, err := origins.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := origins.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := origins.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := origins.AddLink(catalog.Link{Name: "tgt", Columns: []catalog.ColumnID{3}, TargetTable: targets.ID, TargetSchema: "public", TargetName: "targets", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	tnAlpha := tenantKey(t, "alpha")
	tnBeta := tenantKey(t, "beta")
	ktAlpha := keyspace.ForTenant(typestest.TenantTypeID, "alpha")
	ktBeta := keyspace.ForTenant(typestest.TenantTypeID, "beta")

	cat := newMultiCatalog(namedTable{"targets", targets}, namedTable{"origins", origins})
	kv := newPageTestTxn(cat)
	atTargets := codec.Prepare(catalog.TableRef{Def: targets, Name: "public.targets"})
	atOrigins := codec.Prepare(catalog.TableRef{Def: origins, Name: "public.origins"})
	setupAcct := account.NewRequest(t.Context(), tnAlpha, account.User).Transaction(func() error { return nil }).Statement()

	insertTarget := func(tx *pageTestTxn, kt tenant.Key, id int64, grp types.Value) {
		t.Helper()
		tx.tenant = kt
		name, _ := kt.Get()
		row, err := rowwrite.NewCheckedRow(atTargets, []types.Value{types.Int64Value(id), types.StringValue(name), grp}, nil, allowAllCheck)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, setupAcct, &atTargets, "VALUES", rowwrite.Change{New: opt.Some(row)}); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range []struct {
		id  int64
		grp types.Value
	}{
		{1, types.Int64Value(10)},
		{2, types.Int64Value(20)},
		{3, types.Int64Value(30)},
		{4, types.Null()},
	} {
		insertTarget(kv, tnAlpha, r.id, r.grp)
		insertTarget(kv, tnBeta, r.id, r.grp)
	}

	originRows := map[int64]codec.Row{}
	insertOrigin := func(tx rowwrite.TableWriter, tn tenant.Key, id int64, tid types.Value, pad string) codec.Row {
		t.Helper()
		kv.tenant = tn
		name, _ := tn.Get()
		row, err := rowwrite.NewCheckedRow(atOrigins, []types.Value{types.Int64Value(id), types.StringValue(name), tid, types.StringValue(pad)}, nil, allowAllCheck)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, setupAcct, &atOrigins, "VALUES", rowwrite.Change{New: opt.Some(row)}); err != nil {
			t.Fatal(err)
		}
		val, found, err := tx.Lookup(row.Key())
		if err != nil || !found {
			t.Fatalf("lookup inserted origin %d: found=%t err=%v", id, found, err)
		}
		st, err := atOrigins.DecodeStored(row.Key(), val)
		if err != nil {
			t.Fatal(err)
		}
		kvRow, err := st.Row(nil, codec.Every())
		if err != nil {
			t.Fatal(err)
		}
		return kvRow.Row()
	}
	tidFor := func(id int64) types.Value {
		if id%10 == 0 {
			return types.Null()
		}
		return types.Int64Value((id % 4) + 1)
	}

	// Insert tenant beta rows and tenant alpha rows to seal.
	kv.nextNum = 0
	for id := int64(101); id <= 110; id++ {
		insertOrigin(kv, tnBeta, id, tidFor(id), "b")
	}
	sealedBeta := kv.nextNum
	for id := int64(1); id <= 32; id++ {
		originRows[id] = insertOrigin(kv, tnAlpha, id, tidFor(id), "s")
	}
	sealedAlpha := kv.nextNum

	writeCounter := func(kt keyspace.Tenant, highest uint64) {
		t.Helper()
		ck, err := tablekey.RowIdCounterKey(origins.ID, kt)
		if err != nil {
			t.Fatal(err)
		}
		cv, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: highest})
		if err != nil {
			t.Fatal(err)
		}
		kv.keys[string(ck)] = cv
	}
	writeCounter(ktBeta, sealedBeta)
	writeCounter(ktAlpha, sealedAlpha)

	proj := accesstest.New()
	if err := proj.SealTenants(atOrigins, []keyspace.Tenant{ktBeta, ktAlpha}, []uint64{sealedBeta, sealedAlpha}, 8, colState{kv}); err != nil {
		t.Fatal(err)
	}

	// Track expected non-clean alpha row IDs that must fall back to KV row_id_map.
	nonClean := map[uint64]bool{}
	kv.tenant = tnAlpha
	kvOf := func(tx rowwrite.TableWriter, r codec.Row) codec.KVRow {
		t.Helper()
		val, found, err := tx.Lookup(r.Key())
		if err != nil || !found {
			t.Fatalf("lookup origin %x: found=%t err=%v", r.Key(), found, err)
		}
		st, err := atOrigins.DecodeStored(r.Key(), val)
		if err != nil {
			t.Fatal(err)
		}
		kvRow, err := st.Row(nil, codec.Every())
		if err != nil {
			t.Fatal(err)
		}
		return kvRow
	}
	updateOrigin := func(tx rowwrite.TableWriter, id int64, tid types.Value, pad string) codec.Row {
		t.Helper()
		old := originRows[id]
		updated, err := rowwrite.NewCheckedRow(atOrigins, []types.Value{types.Int64Value(id), types.StringValue("alpha"), tid, types.StringValue(pad)}, nil, allowAllCheck)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, setupAcct, &atOrigins, "UPDATE", rowwrite.Change{Old: opt.Some(kvOf(tx, old)), New: opt.Some(updated)}); err != nil {
			t.Fatal(err)
		}
		val, found, err := tx.Lookup(updated.Key())
		if err != nil || !found {
			t.Fatalf("lookup updated origin %d: found=%t err=%v", id, found, err)
		}
		st, err := atOrigins.DecodeStored(updated.Key(), val)
		if err != nil {
			t.Fatal(err)
		}
		kvRow, err := st.Row(nil, codec.Every())
		if err != nil {
			t.Fatal(err)
		}
		originRows[id] = kvRow.Row()
		return kvRow.Row()
	}

	// Marked row (updated after seal, marked in projection).
	oldR2ID := uint64(originRows[2].RowID())
	r2 := updateOrigin(kv, 2, types.Int64Value(1), "marked")
	proj.Mark(origins.ID, ktAlpha, oldR2ID)
	proj.Mark(origins.ID, ktAlpha, uint64(r2.RowID()))
	nonClean[uint64(r2.RowID())] = true

	// Hot-tail rows inserted after seal.
	for id := int64(33); id <= 36; id++ {
		r := insertOrigin(kv, tnAlpha, id, tidFor(id), "hot")
		originRows[id] = r
		nonClean[uint64(r.RowID())] = true
	}
	writeCounter(ktAlpha, kv.nextNum)

	// Uncommitted overlay: INSERT, UPDATE moving link target, UPDATE keeping row ID, DELETE.
	written := map[string]bool{}
	ov := &overlayWriteTxn{pageTestTxn: kv, written: written}
	rIns := insertOrigin(ov, tnAlpha, 37, types.Int64Value(1), "ov-ins")
	nonClean[uint64(rIns.RowID())] = true
	rMove := updateOrigin(ov, 6, types.Int64Value(1), "ov-move")
	nonClean[uint64(rMove.RowID())] = true
	rSame := updateOrigin(ov, 14, tidFor(14), "ov-same")
	nonClean[uint64(rSame.RowID())] = true
	delRow := originRows[18]
	if err := rowwrite.Apply(ov, setupAcct, &atOrigins, "DELETE", rowwrite.Change{Old: opt.Some(kvOf(ov, delRow))}); err != nil {
		t.Fatal(err)
	}
	writeCounter(ktAlpha, kv.nextNum)

	emptyProj := accesstest.New()
	originMapSpan, err := tablekey.RowIdMapSpan(origins.ID, ktAlpha.Scope())
	if err != nil {
		t.Fatal(err)
	}

	const sql = "SELECT o.id, o.pad FROM origins AS o ORDER BY o.tgt.grp ASC"
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true, Scope: bind.ScopeOf(tnAlpha)})
	if err != nil {
		t.Fatal(err)
	}
	p := plan.Build(bound.Statement)
	fp := QueryFingerprint(testDatabaseHistory(), parsed, nil, tnAlpha)

	runOne := func(pr *accesstest.Projection, token string) (res orderRun, mapLookups int, looked []uint64) {
		kv.tenant = tnAlpha
		base := &readsTxn{colTestTxn: &colTestTxn{pageTestTxn: kv, proj: pr}, reverse: map[string]*bitmap.RoaringBitmap{}}
		ovTx := &overlayColTxn{readsTxn: base, written: written}
		tx := &countingOverlayMapTxn{overlayColTxn: ovTx, originPrefix: originMapSpan.Start}
		acct := newMemAcct(t, nil)
		sink := &pageStreamSink{}
		tokens, err := StreamPage(Transactional(tx), acct, p, nil, &pageTestLeader{}, PageRequest{Size: 10, Token: token, Fingerprint: fp}, sink)
		if err != nil {
			t.Fatalf("StreamPage: %v", err)
		}
		return orderRun{
			rows:  idList(sink.rows),
			next:  tokens.Next,
			prev:  tokens.Prev,
			peak:  acct.PeakMemory(),
			reads: base.record(),
		}, tx.originMaps, tx.lookedMaps
	}

	var (
		allFiles, allKV []int64
		totalFMaps      int
		totalKMaps      int
		lastPrevFiles   string
		lastPrevKV      string
		sawNonCleanMap  = map[uint64]bool{}
	)
	for tokF, tokK := "", ""; ; {
		f, fMaps, fLooked := runOne(proj, tokF)
		k, kMaps, _ := runOne(emptyProj, tokK)
		if !slices.Equal(f.rows, k.rows) || f.next != k.next || f.prev != k.prev {
			t.Fatalf("token %q: files=%v(%q,%q) kv=%v(%q,%q)", tokF, f.rows, f.next, f.prev, k.rows, k.next, k.prev)
		}
		if f.reads != k.reads {
			t.Fatalf("token %q: reads differ:\nfiles: %s\nkv:    %s", tokF, f.reads, k.reads)
		}
		for _, rid := range fLooked {
			if !nonClean[rid] {
				t.Fatalf("token %q: columnar path performed row_id_map lookup for clean sealed row ID %d", tokF, rid)
			}
			sawNonCleanMap[rid] = true
		}
		if fMaps >= kMaps {
			t.Fatalf("token %q: expected fewer row_id_map lookups with .cpart (%d) than KV-only (%d)", tokF, fMaps, kMaps)
		}
		if f.peak < k.peak {
			t.Fatalf("token %q: unexpected peak memory files=%d < kv=%d", tokF, f.peak, k.peak)
		}
		totalFMaps += fMaps
		totalKMaps += kMaps
		allFiles = append(allFiles, f.rows...)
		allKV = append(allKV, k.rows...)
		lastPrevFiles, lastPrevKV = f.prev, k.prev
		if f.next == "" {
			break
		}
		tokF, tokK = f.next, k.next
	}
	// 32 sealed + 4 hot-tail + 1 uncommitted insert - 1 uncommitted delete = 36 alpha rows.
	if len(allFiles) != 36 || !slices.Equal(allFiles, allKV) {
		t.Fatalf("collected %d rows (kv %d), want 36 matching alpha rows", len(allFiles), len(allKV))
	}
	if slices.Contains(allFiles, 18) {
		t.Fatalf("deleted row 18 appeared in results: %v", allFiles)
	}
	if !slices.Contains(allFiles, 37) {
		t.Fatalf("uncommitted inserted row 37 missing from results: %v", allFiles)
	}
	for _, id := range allFiles {
		if id >= 100 {
			t.Fatalf("beta tenant row %d leaked into alpha query", id)
		}
	}
	if len(sawNonCleanMap) != len(nonClean) {
		t.Fatalf("saw row_id_map fallback for %d non-clean rows, want %d (saw=%v want=%v)", len(sawNonCleanMap), len(nonClean), sawNonCleanMap, nonClean)
	}
	if totalFMaps == 0 || totalFMaps >= totalKMaps {
		t.Fatalf("total row_id_map lookups files=%d kv=%d, want 0 < files < kv", totalFMaps, totalKMaps)
	}
	if lastPrevFiles != "" {
		f, fMaps, fLooked := runOne(proj, lastPrevFiles)
		k, kMaps, _ := runOne(emptyProj, lastPrevKV)
		if !slices.Equal(f.rows, k.rows) || f.reads != k.reads || fMaps >= kMaps {
			t.Fatalf("reverse page mismatch: files=%v(maps=%d) kv=%v(maps=%d)", f.rows, fMaps, k.rows, kMaps)
		}
		for _, rid := range fLooked {
			if !nonClean[rid] {
				t.Fatalf("reverse page: columnar path performed row_id_map lookup for clean sealed row ID %d", rid)
			}
		}
	}
}

// TestCrossLinkOrderResidualWhere verifies that paginated and LIMIT-ed
// CrossLinkOrder queries with a non-exact residual WHERE rejecting the leading
// rows of a single target-value tie group return complete results and tokens.
func TestCrossLinkOrderResidualWhere(t *testing.T) {
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}
	str := types.Of(types.String)

	targets := catalog.NewTable(497)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "grp", Type: ni64}} {
		if _, err := targets.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := targets.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := targets.AddIndex(2); err != nil {
		t.Fatal(err)
	}

	origins := catalog.NewTable(498)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "tid", Type: ni64}, {Name: "pad", Type: str}} {
		if _, err := origins.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := origins.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := origins.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := origins.AddLink(catalog.Link{Name: "tgt", Columns: []catalog.ColumnID{2}, TargetTable: targets.ID, TargetSchema: "public", TargetName: "targets", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	cat := newMultiCatalog(namedTable{"targets", targets}, namedTable{"origins", origins})
	tx := newPageTestTxn(cat)
	execSQL(t, tx, cat, "INSERT INTO targets (id, grp) VALUES (1, 10)")
	for id := int64(1); id <= 20; id++ {
		pad := "skip"
		if id > 10 {
			pad = "keep"
		}
		execSQL(t, tx, cat, fmt.Sprintf("INSERT INTO origins (id, tid, pad) VALUES (%d, 1, '%s')", id, pad))
	}

	t.Run("paginated", func(t *testing.T) {
		const sql = "SELECT o.id FROM origins AS o WHERE o.pad = 'keep' ORDER BY o.tgt.grp ASC"
		parsed, perr := syntax.ParseCanonical(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
		if err != nil {
			t.Fatal(err)
		}
		sel := plan.Build(bound.Statement).(*plan.Select)
		if sel.Page == nil || sel.Page.Scan.Bitmap == nil || sel.Page.Scan.Bitmap.CrossLinkOrder == nil || sel.Page.Scan.Bitmap.Exact {
			t.Fatalf("expected non-exact CrossLinkOrder page plan, got %+v", sel.Page)
		}
		fp := QueryFingerprint(testDatabaseHistory(), parsed, nil, tenant.Key{})
		var fwd []int64
		var lastPrev string
		tok := ""
		for steps := 0; steps < 10; steps++ {
			acct := newMemAcct(t, nil)
			res, err := ExecutePage(tx, acct, sel, nil, &pageTestLeader{}, PageRequest{Size: 2, Token: tok, Fingerprint: fp})
			if err != nil {
				t.Fatalf("forward step %d: %v", steps, err)
			}
			fwd = append(fwd, idList(res.Rows)...)
			if res.PrevPageToken != "" {
				lastPrev = res.PrevPageToken
			}
			if res.NextPageToken == "" {
				break
			}
			tok = res.NextPageToken
		}
		want := []int64{11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
		if !slices.Equal(fwd, want) {
			t.Fatalf("paginated forward = %v, want %v", fwd, want)
		}
		var rev [][]int64
		tok = lastPrev
		for steps := 0; steps < 10; steps++ {
			acct := newMemAcct(t, nil)
			res, err := ExecutePage(tx, acct, sel, nil, &pageTestLeader{}, PageRequest{Size: 2, Token: tok, Fingerprint: fp})
			if err != nil {
				t.Fatalf("backward step %d: %v", steps, err)
			}
			rev = append(rev, idList(res.Rows))
			if res.PrevPageToken == "" {
				break
			}
			tok = res.PrevPageToken
		}
		slices.Reverse(rev)
		var back []int64
		for _, page := range rev {
			back = append(back, page...)
		}
		wantBack := []int64{11, 12, 13, 14, 15, 16, 17, 18}
		if !slices.Equal(back, wantBack) {
			t.Fatalf("paginated backward = %v, want %v", back, wantBack)
		}
	})

	t.Run("limit", func(t *testing.T) {
		const sql = "SELECT o.id FROM origins AS o WHERE o.pad = 'keep' ORDER BY o.tgt.grp ASC LIMIT 2"
		res := execSQL(t, tx, cat, sql)
		got := idList(res.Rows)
		want := []int64{11, 12}
		if !slices.Equal(got, want) {
			t.Fatalf("limit = %v, want %v", got, want)
		}
	})
}
