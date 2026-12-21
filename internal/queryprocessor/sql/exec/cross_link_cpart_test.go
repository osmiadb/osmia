package exec

import (
	"bytes"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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
		row, err := codec.Encode(atTargets, r)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, setupAcct, &atTargets, "VALUES", rowwrite.Change{New: &row}); err != nil {
			t.Fatal(err)
		}
	}
	kv.nextNum = 0
	for id := int64(1); id <= 40; id++ {
		tid := types.Int64Value((id % 4) + 1)
		if id%10 == 0 {
			tid = types.Null()
		}
		row, err := codec.Encode(atOrigins, []types.Value{types.Int64Value(id), tid, types.StringValue("p")})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, setupAcct, &atOrigins, "VALUES", rowwrite.Change{New: &row}); err != nil {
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
	fp := QueryFingerprint(parsed, nil, tenant.Key{})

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
// non-NULL bounds on the same index column returns empty=true via
// NullOrderMode.Narrow in both splitOrderWhere and splitCrossLinkOrderWhere.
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
	r, env := newRun(Transactional(tx), tx, acct, p, nil, &pageTestLeader{})
	defer func() { _ = r.closeCursors() }()
	scope := &lazyScope{acct: acct}
	defer scope.release()

	val10 := bound.Statement.(*bind.Select).Items[0].AsEval()
	disjoint := &plan.AndPred{Children: []plan.BitmapPredicate{
		&plan.IsNullPred{IndexID: grpIdx},
		&plan.EqPred{IndexID: grpIdx, Value: val10},
	}}
	_, _, nullOrder, _, _, empty, err := r.splitOrderWhere(disjoint, grpIdx, nil, env, scope.get, nil)
	if err != nil {
		t.Fatalf("splitOrderWhere: %v", err)
	}
	if !empty {
		t.Fatalf("splitOrderWhere disjoint returned empty=false (nullOrder=%d), want true", nullOrder)
	}

	hop := plan.PlannedLinkHop{Path: &bind.Path{Index: 1}}
	clo := &plan.CrossLinkOrderBy{
		Hop:          hop,
		OrderIndexID: grpIdx,
	}
	linkDisjoint := &plan.AndPred{Children: []plan.BitmapPredicate{
		&plan.LinkPred{Link: &plan.PlannedLinkExpr{Hops: []plan.PlannedLinkHop{hop}, TargetWhere: &plan.IsNullPred{IndexID: grpIdx}}},
		&plan.LinkPred{Link: &plan.PlannedLinkExpr{Hops: []plan.PlannedLinkHop{hop}, TargetWhere: &plan.EqPred{IndexID: grpIdx, Value: val10}}},
	}}
	_, _, nullOrder, _, _, _, empty, err = r.splitCrossLinkOrderWhere(linkDisjoint, clo, nil, env, scope.get, nil)
	if err != nil {
		t.Fatalf("splitCrossLinkOrderWhere: %v", err)
	}
	if !empty {
		t.Fatalf("splitCrossLinkOrderWhere disjoint returned empty=false (nullOrder=%d), want true", nullOrder)
	}
}
