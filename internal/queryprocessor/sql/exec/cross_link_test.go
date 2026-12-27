package exec

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type namedTable struct {
	name string
	tbl  *catalog.Table
}

type multiCatalog struct {
	byName map[string]*catalog.Table
	byID   map[catalog.ObjectID]*catalog.Table
}

func newMultiCatalog(tables ...namedTable) multiCatalog {
	mc := multiCatalog{
		byName: make(map[string]*catalog.Table, len(tables)),
		byID:   make(map[catalog.ObjectID]*catalog.Table, len(tables)),
	}
	for _, nt := range tables {
		mc.byName[nt.name] = nt.tbl
		mc.byID[nt.tbl.ID] = nt.tbl
	}
	return mc
}

func (c multiCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns == catalog.PublicID:
		if tbl, ok := c.byName[name]; ok {
			return tbl.Object(), true, nil
		}
	}
	return catalog.NameTarget{}, false, nil
}

func (c multiCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if tbl, ok := c.byID[id]; ok {
		return tbl, true, nil
	}
	return nil, false, nil
}

type scanSeekEvent struct {
	path  string
	start []byte
}

type recordedRead struct {
	path  string
	kind  keys.Kind
	lower []byte
	upper []byte
}

type recordingTxn struct {
	*pageTestTxn
	seeks []scanSeekEvent
	reads []recordedRead
}

func (*recordingTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*recordingTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func (r *recordingTxn) record(src catalog.ReadSource, key []byte) {
	if src != nil {
		r.seeks = append(r.seeks, scanSeekEvent{
			path:  src.ReadName().Path,
			start: bytes.Clone(key),
		})
	}
}

func (r *recordingTxn) recordRead(src catalog.ReadSource, lower, upper []byte) {
	k, _ := keys.KindOf(lower)
	path := ""
	if src != nil {
		path = src.ReadName().Path
	}
	r.reads = append(r.reads, recordedRead{
		path:  path,
		kind:  k,
		lower: bytes.Clone(lower),
		upper: bytes.Clone(upper),
	})
}

func (r *recordingTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	r.record(src, key)
	r.recordRead(src, key, nil)
	return r.pageTestTxn.Get(src, key)
}

func (r *recordingTxn) Scan(src catalog.ReadSource, start, end []byte, fn func(key, value []byte) error) error {
	r.record(src, start)
	r.recordRead(src, start, end)
	return r.pageTestTxn.Scan(src, start, end, fn)
}

func (r *recordingTxn) ScanReverse(src catalog.ReadSource, start, end []byte, fn func(key, value []byte) error) error {
	r.record(src, start)
	r.recordRead(src, start, end)
	return r.pageTestTxn.ScanReverse(src, start, end, fn)
}

func (r *recordingTxn) RecordReadRange(src catalog.ReadSource, lower, upper []byte) error {
	r.record(src, lower)
	r.recordRead(src, lower, upper)
	return r.pageTestTxn.RecordReadRange(src, lower, upper)
}

func (r *recordingTxn) RecordReadKey(src catalog.ReadSource, key []byte) error {
	r.recordRead(src, key, nil)
	return r.pageTestTxn.RecordReadKey(src, key)
}

func (r *recordingTxn) Cursor() (txn.ReadCursor, error) {
	return &recordingCursor{r: r}, nil
}

type recordingCursor struct{ r *recordingTxn }

func (c *recordingCursor) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return c.r.Get(src, key)
}
func (c *recordingCursor) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.r.LookupRange(lower, upper, fn)
}
func (c *recordingCursor) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.r.LookupRangeReverse(lower, upper, fn)
}
func (c *recordingCursor) Lookup(key []byte) ([]byte, bool, error) {
	return c.r.Lookup(key)
}
func (c *recordingCursor) Close() error { return nil }

func execSQL(t *testing.T, tx Txn, cat catalog.Reader, sql string, params ...types.Value) Result {
	t.Helper()
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	p := plan.Build(bound.Statement)
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	res, err := Execute(tx, acct, p, bind.Values(params...), &pageTestLeader{})
	if err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
	return res
}

func buildCrossLinkTestSchema(t *testing.T) (multiCatalog, *catalog.Table, *catalog.Table, *catalog.Table, *catalog.Table) {
	t.Helper()
	mustNull := func(typ types.Type) types.Type {
		nt, err := types.NullableOf(typ)
		if err != nil {
			t.Fatal(err)
		}
		return nt
	}
	i64 := types.Of(types.Int64)
	ni64 := mustNull(i64)
	str := types.Of(types.String)
	nstr := mustNull(str)

	// owners (id INT64 PK, name Nullable(STRING), INDEX(name))
	owners := catalog.NewTable(101)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "name", Type: nstr}} {
		if _, err := owners.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := owners.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := owners.AddIndex(2); err != nil {
		t.Fatal(err)
	}

	// projects (id INT64 PK, owner_id Nullable(INT64), name Nullable(STRING),
	//           LINK owner(owner_id) TO owners, INDEX(owner_id), INDEX(name))
	projects := catalog.NewTable(102)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "owner_id", Type: ni64},
		{Name: "name", Type: nstr},
	} {
		if _, err := projects.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := projects.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := projects.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := projects.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := projects.AddLink(catalog.Link{Name: "owner", Columns: []catalog.ColumnID{2}, TargetTable: owners.ID, TargetSchema: "public", TargetName: "owners", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	// tasks (id INT64 PK, project_id Nullable(INT64), tag INT64,
	//        LINK project(project_id) TO projects, INDEX(project_id), INDEX(tag))
	tasks := catalog.NewTable(103)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "project_id", Type: ni64},
		{Name: "tag", Type: i64},
	} {
		if _, err := tasks.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tasks.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.AddLink(catalog.Link{Name: "project", Columns: []catalog.ColumnID{2}, TargetTable: projects.ID, TargetSchema: "public", TargetName: "projects", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	// subtasks (task_id INT64, seq INT64, label STRING, PK(task_id, seq))
	subtasks := catalog.NewTable(104)
	for _, c := range []catalog.Column{
		{Name: "task_id", Type: i64},
		{Name: "seq", Type: i64},
		{Name: "label", Type: str},
	} {
		if _, err := subtasks.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := subtasks.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}

	return newMultiCatalog(
		namedTable{"owners", owners},
		namedTable{"projects", projects},
		namedTable{"tasks", tasks},
		namedTable{"subtasks", subtasks},
	), owners, projects, tasks, subtasks
}

// Finalized LIMIT and paginated SELECT batches unconditional SELECT-list link
// paths (including multi-hop and multi-field projections) and correlated
// subqueries in strictly ascending encoded KV key order with deduplication.
func TestFinalizedBatchAscendingMultiSeekAndDedup(t *testing.T) {
	cat, _, _, _, _ := buildCrossLinkTestSchema(t)
	baseTx := newPageTestTxn(cat)
	tx := &recordingTxn{pageTestTxn: baseTx}

	execSQL(t, tx, cat, "INSERT INTO owners (id, name) VALUES (10, 'Zara'), (20, 'Amy'), (30, 'Ben')")
	execSQL(t, tx, cat, "INSERT INTO projects (id, owner_id, name) VALUES (1, 30, 'P1'), (2, 10, 'P2'), (3, 20, 'P3'), (4, 10, 'P4')")
	// Tasks ordered by id DESC visit projects in reverse order (4, 1, 3, 2, 4, 1) with repeats.
	execSQL(t, tx, cat, "INSERT INTO tasks (id, project_id, tag) VALUES (1, 1, 1), (2, 4, 1), (3, 2, 1), (4, 3, 1), (5, 1, 1), (6, 4, 1)")
	execSQL(t, tx, cat, "INSERT INTO subtasks (task_id, seq, label) VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 1, 'c'), (4, 1, 'd'), (5, 1, 'e'), (6, 1, 'f')")

	t.Run("LimitMultiHopLinkPath", func(t *testing.T) {
		tx.seeks = nil
		res := execSQL(t, tx, cat, "SELECT t.id, t.project.(id, name, owner.(id, name)) AS p FROM tasks AS t ORDER BY t.id DESC LIMIT 5")
		if len(res.Rows) != 5 {
			t.Fatalf("got %d rows, want 5", len(res.Rows))
		}
		var projSeeks, ownerSeeks [][]byte
		for _, ev := range tx.seeks {
			switch ev.path {
			case "t.project":
				projSeeks = append(projSeeks, ev.start)
			case "t.project.owner":
				ownerSeeks = append(ownerSeeks, ev.start)
			}
		}
		// Top 5 tasks DESC are ids 6,5,4,3,2 -> project_ids {4,1,3,2,4} -> 4 distinct keys, strictly ascending.
		if len(projSeeks) != 4 {
			t.Fatalf("t.project sought %d keys, want 4 deduplicated keys", len(projSeeks))
		}
		for i := 1; i < len(projSeeks); i++ {
			if bytes.Compare(projSeeks[i-1], projSeeks[i]) >= 0 {
				t.Fatalf("t.project seeks not strictly ascending at %d: %x >= %x", i, projSeeks[i-1], projSeeks[i])
			}
		}
		// Distinct owners for those 4 projects are {10, 20, 30} -> 3 distinct keys, strictly ascending.
		if len(ownerSeeks) != 3 {
			t.Fatalf("t.project.owner sought %d keys, want 3 deduplicated keys", len(ownerSeeks))
		}
		for i := 1; i < len(ownerSeeks); i++ {
			if bytes.Compare(ownerSeeks[i-1], ownerSeeks[i]) >= 0 {
				t.Fatalf("t.project.owner seeks not strictly ascending at %d: %x >= %x", i, ownerSeeks[i-1], ownerSeeks[i])
			}
		}
	})

	t.Run("LimitCorrelatedSubqueryAscendingOrder", func(t *testing.T) {
		tx.seeks = nil
		res := execSQL(t, tx, cat, "SELECT t.id, ARRAY(SELECT s.label FROM subtasks AS s WHERE s.task_id = t.id ORDER BY s.seq) AS subs FROM tasks AS t ORDER BY t.id DESC LIMIT 4")
		if len(res.Rows) != 4 {
			t.Fatalf("got %d rows, want 4", len(res.Rows))
		}
		// Verify output rows remain in original DESC order (6, 5, 4, 3).
		wantIDs := []int64{6, 5, 4, 3}
		for i, want := range wantIDs {
			if got := res.Rows[i][0].AsInt64(); got != want {
				t.Fatalf("row %d id = %d, want %d", i, got, want)
			}
		}
		// Verify correlated subquery seeks on s ran in strictly ascending task_id key order (3, 4, 5, 6).
		var subSeeks [][]byte
		for _, ev := range tx.seeks {
			if ev.path == "s" {
				subSeeks = append(subSeeks, ev.start)
			}
		}
		if len(subSeeks) != 4 {
			t.Fatalf("subquery s sought %d ranges, want 4", len(subSeeks))
		}
		for i := 1; i < len(subSeeks); i++ {
			if bytes.Compare(subSeeks[i-1], subSeeks[i]) >= 0 {
				t.Fatalf("subquery s seeks not strictly ascending at %d: %x >= %x", i, subSeeks[i-1], subSeeks[i])
			}
		}
	})

	t.Run("PaginatedFinalizedBatchAscending", func(t *testing.T) {
		sql := "SELECT t.id, t.project.name FROM tasks AS t ORDER BY t.id DESC"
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

		tx.seeks = nil
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 4, Fingerprint: fp, ScanLimit: pageScanLimit(t, 64<<20)})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 4 {
			t.Fatalf("got %d rows, want 4", len(res.Rows))
		}
		// Top 4 tasks DESC are ids 6(P4), 5(P1), 4(P3), 3(P2) -> 4 distinct projects sought ascending.
		var projSeeks [][]byte
		for _, ev := range tx.seeks {
			if ev.path == "t.project" {
				projSeeks = append(projSeeks, ev.start)
			}
		}
		if len(projSeeks) != 4 {
			t.Fatalf("paginated t.project sought %d keys, want 4", len(projSeeks))
		}
		for i := 1; i < len(projSeeks); i++ {
			if bytes.Compare(projSeeks[i-1], projSeeks[i]) >= 0 {
				t.Fatalf("paginated t.project seeks not strictly ascending at %d", i)
			}
		}
	})
}

// Cross-link key-order pagination resumes cleanly across tight per-page scan
// byte cutoffs (both forward and backward), merging unset-link rows and target
// NULL rows into one NULL group tie-broken by S's PK.
func TestCrossLinkPaginationByteCutoffAndZeroLeak(t *testing.T) {
	cat, _, _, _, _ := buildCrossLinkTestSchema(t)
	tx := newPageTestTxn(cat)

	execSQL(t, tx, cat, "INSERT INTO owners (id, name) VALUES (1, 'O1')")
	// Projects: two with 'Beta', one with 'Alpha', two with NULL name, one with 'Gamma'.
	execSQL(t, tx, cat, "INSERT INTO projects (id, owner_id, name) VALUES (1, 1, 'Beta'), (2, 1, 'Alpha'), (3, 1, NULL), (4, 1, 'Beta'), (5, 1, NULL), (6, 1, 'Gamma')")
	// Tasks: multiple tasks per parent, multiple unset-link rows (project_id IS NULL), interleaved PKs.
	execSQL(t, tx, cat, "INSERT INTO tasks (id, project_id, tag) VALUES "+
		"(1, 1, 1), (2, NULL, 1), (3, 3, 1), (4, 4, 1), (5, 2, 1), (6, NULL, 1), "+
		"(7, 5, 1), (8, 1, 1), (9, 6, 1), (10, 2, 1), (11, 3, 1), (12, 4, 1)")

	for _, tc := range []struct {
		order   string
		wantIDs []int64
	}{
		{"ORDER BY t.project.name ASC NULLS LAST", []int64{5, 10, 1, 4, 8, 12, 9, 2, 3, 6, 7, 11}},
		{"ORDER BY t.project.name ASC NULLS FIRST", []int64{2, 3, 6, 7, 11, 5, 10, 1, 4, 8, 12, 9}},
		{"ORDER BY t.project.name DESC NULLS FIRST", []int64{11, 7, 6, 3, 2, 9, 12, 8, 4, 1, 10, 5}},
		{"ORDER BY t.project.name DESC NULLS LAST", []int64{9, 12, 8, 4, 1, 10, 5, 11, 7, 6, 3, 2}},
	} {
		t.Run(tc.order, func(t *testing.T) {
			sql := "SELECT t.id, t.project.name FROM tasks AS t " + tc.order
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

			// Verify plan selected CrossLinkOrder.
			scans := plan.Scans(p)
			if len(scans) != 1 || scans[0].Bitmap == nil || scans[0].Bitmap.CrossLinkOrder == nil {
				t.Fatalf("expected CrossLinkOrder plan for %q, got %+v", sql, scans)
			}

			// Forward traversal under tight byte cutoff (200 bytes/page) with page_size=3.
			var fwdIDs []int64
			var lastPrev string
			tok := ""
			for steps := 0; steps < 64; steps++ {
				acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
				res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{
					Size:        3,
					Token:       tok,
					Fingerprint: fp,
					ScanLimit:   pageScanLimit(t, 200),
				})
				if err != nil {
					t.Fatalf("forward step %d: %v", steps, err)
				}
				for _, row := range res.Rows {
					fwdIDs = append(fwdIDs, row[0].AsInt64())
				}
				if res.PrevPageToken != "" {
					lastPrev = res.PrevPageToken
				}
				if res.NextPageToken == "" {
					break
				}
				tok = res.NextPageToken
			}
			if !slices.Equal(fwdIDs, tc.wantIDs) {
				t.Fatalf("forward ids = %v, want %v", fwdIDs, tc.wantIDs)
			}

			// Backward traversal from last page's prev_page_token back to start under tight cutoff.
			if lastPrev == "" {
				t.Fatal("expected non-empty PrevPageToken on final page")
			}
			var pages [][]int64
			tok = lastPrev
			for steps := 0; steps < 64; steps++ {
				acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
				res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{
					Size:        3,
					Token:       tok,
					Fingerprint: fp,
					ScanLimit:   pageScanLimit(t, 200),
				})
				if err != nil {
					t.Fatalf("backward step %d: %v", steps, err)
				}
				if len(res.Rows) > 0 {
					var ids []int64
					for _, row := range res.Rows {
						ids = append(ids, row[0].AsInt64())
					}
					pages = append(pages, ids)
				}
				if res.PrevPageToken == "" {
					break
				}
				tok = res.PrevPageToken
			}
			var revCollected []int64
			for i := len(pages) - 1; i >= 0; i-- {
				revCollected = append(revCollected, pages[i]...)
			}
			if len(revCollected) == 0 || len(revCollected) >= len(tc.wantIDs) {
				t.Fatalf("backward collected %d rows out of %d", len(revCollected), len(tc.wantIDs))
			}
			if !slices.Equal(revCollected, tc.wantIDs[:len(revCollected)]) {
				t.Fatalf("backward ids = %v, want prefix %v", revCollected, tc.wantIDs[:len(revCollected)])
			}
		})
	}
}

// Composite link pull-back verifies exact composite tuple equality when
// |B_target| > 1 so cross-product pairs across constituent columns are never
// returned as false positives by ScanBitmap.
func TestCompositeLinkPullBackEliminatesCrossProductFalsePositives(t *testing.T) {
	mustNull := func(typ types.Type) types.Type {
		nt, err := types.NullableOf(typ)
		if err != nil {
			t.Fatal(err)
		}
		return nt
	}
	i64 := types.Of(types.Int64)
	ni64 := mustNull(i64)
	str := types.Of(types.String)

	// milestones(p_id INT64, m_id INT64, status STRING, PK(p_id, m_id), INDEX(status))
	milestones := catalog.NewTable(201)
	for _, c := range []catalog.Column{
		{Name: "p_id", Type: i64},
		{Name: "m_id", Type: i64},
		{Name: "status", Type: str},
	} {
		if _, err := milestones.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := milestones.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := milestones.AddIndex(3); err != nil {
		t.Fatal(err)
	}

	// items(id INT64 PK, p_id Nullable(INT64), m_id Nullable(INT64),
	//       LINK ms(p_id, m_id) TO milestones, INDEX(p_id), INDEX(m_id))
	items := catalog.NewTable(202)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "p_id", Type: ni64},
		{Name: "m_id", Type: ni64},
	} {
		if _, err := items.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddLink(catalog.Link{Name: "ms", Columns: []catalog.ColumnID{2, 3}, TargetTable: milestones.ID, TargetSchema: "public", TargetName: "milestones", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	cat := newMultiCatalog(namedTable{"milestones", milestones}, namedTable{"items", items})
	tx := newPageTestTxn(cat)
	// Active milestones: (1, 10) and (2, 20). Inactive cross-products: (1, 20) and (2, 10).
	execSQL(t, tx, cat, "INSERT INTO milestones (p_id, m_id, status) VALUES (1, 10, 'ACTIVE'), (2, 20, 'ACTIVE'), (1, 20, 'CLOSED'), (2, 10, 'CLOSED')")
	// Seed many items so |B_target|=2 <= |B_local| and pull-back runs.
	execSQL(t, tx, cat, "INSERT INTO items (id, p_id, m_id) VALUES (1, 1, 10), (2, 2, 20), (3, 1, 20), (4, 2, 10), (5, 1, NULL), (6, NULL, 20), (7, NULL, NULL)")

	// Verify ScanBitmap itself (BEFORE residual Filter!) returns ONLY ids {1, 2}, NOT cross-products {3, 4}!
	sql := "SELECT i.id FROM items AS i WHERE i.ms.status = 'ACTIVE'"
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	p := plan.Build(bound.Statement)
	scans := plan.Scans(p)
	if len(scans) != 1 || scans[0].Bitmap == nil {
		t.Fatalf("expected Bitmap plan, got %+v", scans)
	}

	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	r, env := newRun(Transactional(tx), tx, acct, p, nil, &pageTestLeader{})
	defer func() { _ = r.cursors.close() }()
	var rawIDs []int64
	if err := r.scanner.scan(scans[0], env, nil, func(row codec.Row, _ int) (bool, error) {
		rawIDs = append(rawIDs, row.Values[0].AsInt64())
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(rawIDs)
	want := []int64{1, 2}
	if !slices.Equal(rawIDs, want) {
		t.Fatalf("raw ScanBitmap emitted ids %v, want %v (cross-product false positives leaked!)", rawIDs, want)
	}
}

func TestCompositeOrderByPKWithBitmapPKInListPagination(t *testing.T) {
	i64 := types.Of(types.Int64)
	nstr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	items := catalog.NewTable(301)
	for _, c := range []catalog.Column{
		{Name: "k1", Type: i64},
		{Name: "k2", Type: i64},
		{Name: "s", Type: nstr},
		{Name: "n", Type: i64},
	} {
		if _, err := items.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(4); err != nil {
		t.Fatal(err)
	}
	cat := newMultiCatalog(namedTable{"items", items})
	tx := newPageTestTxn(cat)
	execSQL(t, tx, cat, "INSERT INTO items (k1, k2, s, n) VALUES "+
		"(1, 1, 'a', 10), (1, 2, 'b', 20), (1, 3, 'a', 30), "+
		"(2, 1, 'a', 10), (2, 2, NULL, 20), (2, 3, 'b', 10), "+
		"(3, 1, 'a', 30), (3, 2, 'c', 10), (3, 3, 'a', 20)")

	sql := "SELECT k1 * 10 + k2 AS id FROM items WHERE k1 IN (1, 3) AND s = 'a' ORDER BY k1 DESC"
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

	var got []int64
	tok := ""
	for step := 0; step < 10; step++ {
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 2, Token: tok, Fingerprint: fp, ScanLimit: pageScanLimit(t, 64<<20)})
		if err != nil {
			t.Fatalf("page %d: %v", step, err)
		}
		for _, row := range res.Rows {
			got = append(got, row[0].AsInt64())
		}
		if res.NextPageToken == "" {
			break
		}
		tok = res.NextPageToken
	}
	want := []int64{33, 31, 13, 11}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// Nullable composite PK-shortcut ORDER BY (s.ms.p_id where m_id is Nullable)
// retains rows with (p_id = X, m_id IS NULL) in the merged NULL group when
// WHERE filters the leading local column p_id = X, both paginated and
// non-paginated.
func TestNullableCompositePKShortcutWhereOnLeadingCol(t *testing.T) {
	mustNull := func(typ types.Type) types.Type {
		nt, err := types.NullableOf(typ)
		if err != nil {
			t.Fatal(err)
		}
		return nt
	}
	i64 := types.Of(types.Int64)
	ni64 := mustNull(i64)

	milestones := catalog.NewTable(401)
	for _, c := range []catalog.Column{{Name: "p_id", Type: i64}, {Name: "m_id", Type: i64}} {
		if _, err := milestones.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := milestones.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}

	items := catalog.NewTable(402)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "p_id", Type: i64},
		{Name: "m_id", Type: ni64},
	} {
		if _, err := items.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddLink(catalog.Link{Name: "ms", Columns: []catalog.ColumnID{2, 3}, TargetTable: milestones.ID, TargetSchema: "public", TargetName: "milestones", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	cat := newMultiCatalog(namedTable{"milestones", milestones}, namedTable{"items", items})
	tx := newPageTestTxn(cat)
	execSQL(t, tx, cat, "INSERT INTO milestones (p_id, m_id) VALUES (10, 1), (20, 1)")
	execSQL(t, tx, cat, "INSERT INTO items (id, p_id, m_id) VALUES (1, 10, 1), (2, 10, NULL), (3, 20, 1), (4, 20, NULL)")

	const sql = "SELECT i.id FROM items AS i WHERE i.p_id = 10 ORDER BY i.ms.p_id ASC"
	want := []int64{1, 2}

	res := execSQL(t, tx, cat, sql)
	var got []int64
	for _, row := range res.Rows {
		got = append(got, row[0].AsInt64())
	}
	if !slices.Equal(got, want) {
		t.Fatalf("non-paginated got %v, want %v", got, want)
	}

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

	var paged []int64
	tok := ""
	for step := 0; step < 10; step++ {
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		pr, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 1, Token: tok, Fingerprint: fp, ScanLimit: pageScanLimit(t, 64<<20)})
		if err != nil {
			t.Fatalf("page %d: %v", step, err)
		}
		for _, row := range pr.Rows {
			paged = append(paged, row[0].AsInt64())
		}
		if pr.NextPageToken == "" {
			break
		}
		tok = pr.NextPageToken
	}
	if !slices.Equal(paged, want) {
		t.Fatalf("paginated got %v, want %v", paged, want)
	}
}

// When a cross-link WHERE chooses lazy probing (|B_target| > 1024 and no local
// filter), ScanBitmap with multi-column indexed ORDER BY and LIMIT streams
// value groups of OrderBy[0] in order, resolves ties via 0x01 of OrderBy[1:],
// and stops early at LIMIT.
func TestScanBitmapLazyMultiOrderByAndLimit(t *testing.T) {
	i64 := types.Of(types.Int64)

	targets := catalog.NewTable(411)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "flag", Type: i64}} {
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

	items := catalog.NewTable(412)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "target_id", Type: i64},
		{Name: "priority", Type: i64},
		{Name: "created_at", Type: i64},
	} {
		if _, err := items.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(4); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddLink(catalog.Link{Name: "tgt", Columns: []catalog.ColumnID{2}, TargetTable: targets.ID, TargetSchema: "public", TargetName: "targets", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	cat := newMultiCatalog(namedTable{"targets", targets}, namedTable{"items", items})
	baseTx := newPageTestTxn(cat)
	tx := &recordingTxn{pageTestTxn: baseTx}

	// Insert 1050 matching targets (flag=1) so |B_target| > 1024 forces lazy probe,
	// plus 5 non-matching targets (flag=0).
	var b strings.Builder
	b.WriteString("INSERT INTO targets (id, flag) VALUES ")
	for i := 1; i <= 1050; i++ {
		if i > 1 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "(%d, 1)", i)
	}
	for i := 2001; i <= 2005; i++ {
		fmt.Fprintf(&b, ", (%d, 0)", i)
	}
	execSQL(t, tx, cat, b.String())

	// Insert items in intentionally scrambled order (reverse priority / mixed created_at),
	// with non-matching targets mixed into priority 1 and 2.
	execSQL(t, tx, cat, "INSERT INTO items (id, target_id, priority, created_at) VALUES "+
		"(1, 1, 5, 100), "+
		"(2, 2, 4, 200), "+
		"(3, 2001, 1, 999), "+
		"(4, 3, 2, 10), "+
		"(5, 4, 2, 50), "+
		"(6, 5, 1, 20), "+
		"(7, 6, 1, 80), "+
		"(8, 2002, 2, 999), "+
		"(9, 7, 2, 30), "+
		"(10, 8, 1, 40), "+
		"(11, 9, 3, 70), "+
		"(12, 10, 3, 90)")

	for _, tc := range []struct {
		sql     string
		wantIDs []int64
	}{
		{
			sql:     "SELECT i.id FROM items AS i WHERE i.tgt.flag = 1 ORDER BY i.priority ASC, i.created_at DESC LIMIT 5",
			wantIDs: []int64{7, 10, 6, 5, 9},
		},
		{
			sql:     "SELECT i.id FROM items AS i WHERE i.tgt.flag = 1 ORDER BY i.priority DESC, i.created_at ASC LIMIT 5",
			wantIDs: []int64{1, 2, 11, 12, 4},
		},
	} {
		tx.reads = nil
		res := execSQL(t, tx, cat, tc.sql)
		var got []int64
		for _, row := range res.Rows {
			got = append(got, row[0].AsInt64())
		}
		if !slices.Equal(got, tc.wantIDs) {
			t.Fatalf("%q: got %v, want %v", tc.sql, got, tc.wantIDs)
		}
	}
}

// A 0-bitmap-index table with a PK-prefix link executes compound OR/NOT
// predicates, multi-hop pull-back as an intermediate table, paginated and
// non-paginated OrderByKey, and ScanCrossLinkPage with LazyLinks without
// relying on row_id_map.
func TestZeroBitmapSourceCrossLinkExecution(t *testing.T) {
	mustNull := func(typ types.Type) types.Type {
		nt, err := types.NullableOf(typ)
		if err != nil {
			t.Fatal(err)
		}
		return nt
	}
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)
	nstr := mustNull(str)

	// orgs(id PK, tier, INDEX(tier))
	orgs := catalog.NewTable(421)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "tier", Type: str}} {
		if _, err := orgs.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := orgs.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := orgs.AddIndex(2); err != nil {
		t.Fatal(err)
	}

	// projects(id PK, org_id, status, name, LINK org, INDEX(org_id), INDEX(status), INDEX(name))
	projects := catalog.NewTable(422)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "org_id", Type: i64},
		{Name: "status", Type: str},
		{Name: "name", Type: nstr},
	} {
		if _, err := projects.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := projects.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := projects.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := projects.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := projects.AddIndex(4); err != nil {
		t.Fatal(err)
	}
	if _, err := projects.AddLink(catalog.Link{Name: "org", Columns: []catalog.ColumnID{2}, TargetTable: orgs.ID, TargetSchema: "public", TargetName: "orgs", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	// milestones(project_id, milestone_no, label, PK(project_id, milestone_no), LINK project) -- 0 bitmap indexes!
	milestones := catalog.NewTable(423)
	for _, c := range []catalog.Column{
		{Name: "project_id", Type: i64},
		{Name: "milestone_no", Type: i64},
		{Name: "label", Type: str},
	} {
		if _, err := milestones.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := milestones.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := milestones.AddLink(catalog.Link{Name: "project", Columns: []catalog.ColumnID{1}, TargetTable: projects.ID, TargetSchema: "public", TargetName: "projects", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	// tasks(id PK, project_id, milestone_no, tag, LINK ms(project_id, milestone_no), INDEX(project_id), INDEX(milestone_no), INDEX(tag))
	tasks := catalog.NewTable(424)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "project_id", Type: i64},
		{Name: "milestone_no", Type: i64},
		{Name: "tag", Type: i64},
	} {
		if _, err := tasks.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tasks.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.AddIndex(4); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.AddLink(catalog.Link{Name: "ms", Columns: []catalog.ColumnID{2, 3}, TargetTable: milestones.ID, TargetSchema: "public", TargetName: "milestones", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	cat := newMultiCatalog(
		namedTable{"orgs", orgs},
		namedTable{"projects", projects},
		namedTable{"milestones", milestones},
		namedTable{"tasks", tasks},
	)
	baseTx := newPageTestTxn(cat)
	tx := &recordingTxn{pageTestTxn: baseTx}

	execSQL(t, tx, cat, "INSERT INTO orgs (id, tier) VALUES (1, 'PRO'), (2, 'FREE')")
	execSQL(t, tx, cat, "INSERT INTO projects (id, org_id, status, name) VALUES "+
		"(10, 1, 'ACTIVE', 'Beta'), "+
		"(20, 2, 'CLOSED', 'Alpha'), "+
		"(30, 1, 'CLOSED', 'Gamma')")
	execSQL(t, tx, cat, "INSERT INTO milestones (project_id, milestone_no, label) VALUES "+
		"(10, 1, 'x'), (10, 2, 'y'), "+
		"(20, 1, 'x'), (20, 2, 'z'), "+
		"(30, 1, 'y')")
	execSQL(t, tx, cat, "INSERT INTO tasks (id, project_id, milestone_no, tag) VALUES "+
		"(1, 10, 1, 1), (2, 10, 2, 1), (3, 20, 1, 1), (4, 20, 2, 1), (5, 30, 1, 1)")

	pairIDs := func(res Result) []int64 {
		out := make([]int64, len(res.Rows))
		for i, row := range res.Rows {
			out[i] = row[0].AsInt64()*10 + row[1].AsInt64()
		}
		return out
	}

	t.Run("CompoundOrAndNot", func(t *testing.T) {
		for _, tc := range []struct {
			sql  string
			want []int64
		}{
			{
				sql:  "SELECT m.project_id, m.milestone_no FROM milestones AS m WHERE m.project.status = 'ACTIVE' OR m.project.name = 'Gamma' ORDER BY m.project_id, m.milestone_no",
				want: []int64{101, 102, 301},
			},
			{
				sql:  "SELECT m.project_id, m.milestone_no FROM milestones AS m WHERE NOT (m.project.status = 'ACTIVE' AND m.label = 'x') ORDER BY m.project_id, m.milestone_no",
				want: []int64{102, 201, 202, 301},
			},
			{
				sql:  "SELECT m.project_id, m.milestone_no FROM milestones AS m WHERE NOT (m.project.status = 'CLOSED') ORDER BY m.project_id, m.milestone_no",
				want: []int64{101, 102},
			},
		} {
			got := pairIDs(execSQL(t, tx, cat, tc.sql))
			if !slices.Equal(got, tc.want) {
				t.Fatalf("%q: got %v, want %v", tc.sql, got, tc.want)
			}
		}
	})

	t.Run("OrderByPKNonPaginatedAndPaginated", func(t *testing.T) {
		const sql = "SELECT m.project_id, m.milestone_no FROM milestones AS m WHERE m.project.status = 'ACTIVE' ORDER BY m.project_id DESC, m.milestone_no DESC"
		want := []int64{102, 101}
		if got := pairIDs(execSQL(t, tx, cat, sql)); !slices.Equal(got, want) {
			t.Fatalf("non-paginated got %v, want %v", got, want)
		}

		// Verify raw ScanBitmap (before residual Filter) emits ONLY matching rows.
		parsedNP, perr := syntax.ParseCanonical(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		boundNP, err := bind.Bind(parsedNP, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{})
		if err != nil {
			t.Fatal(err)
		}
		pNP := plan.Build(boundNP.Statement)
		scansNP := plan.Scans(pNP)
		acctNP := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		rNP, envNP := newRun(Transactional(tx), tx, acctNP, pNP, nil, &pageTestLeader{})
		defer func() { _ = rNP.cursors.close() }()
		var rawNP []int64
		if err := rNP.scanner.scan(scansNP[0], envNP, nil, func(row codec.Row, _ int) (bool, error) {
			rawNP = append(rawNP, row.Values[0].AsInt64()*10+row.Values[1].AsInt64())
			return true, nil
		}); err != nil {
			t.Fatalf("raw ScanBitmap OrderByKey: %v", err)
		}
		if !slices.Equal(rawNP, want) {
			t.Fatalf("raw ScanBitmap OrderByKey got %v, want %v", rawNP, want)
		}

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

		// With Size=2, PageLookahead must not see CLOSED projects as matching rows.
		acctLook := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		prFull, err := ExecutePage(tx, acctLook, p, nil, &pageTestLeader{}, PageRequest{Size: 2, Fingerprint: fp, ScanLimit: pageScanLimit(t, 64<<20)})
		if err != nil {
			t.Fatalf("full page: %v", err)
		}
		if prFull.NextPageToken != "" {
			t.Fatalf("expected empty NextPageToken after all 2 ACTIVE rows, got %q", prFull.NextPageToken)
		}

		var paged []int64
		tok := ""
		for step := 0; step < 10; step++ {
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
			pr, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 1, Token: tok, Fingerprint: fp, ScanLimit: pageScanLimit(t, 64<<20)})
			if err != nil {
				t.Fatalf("page %d: %v", step, err)
			}
			for _, row := range pr.Rows {
				paged = append(paged, row[0].AsInt64()*10+row[1].AsInt64())
			}
			if pr.NextPageToken == "" {
				break
			}
			tok = pr.NextPageToken
		}
		if !slices.Equal(paged, want) {
			t.Fatalf("paginated got %v, want %v", paged, want)
		}
	})

	t.Run("CrossLinkPageWithLazyLinkOnZeroBitmapSource", func(t *testing.T) {
		const sql = "SELECT m.project_id, m.milestone_no FROM milestones AS m WHERE m.project.org.tier = 'PRO' ORDER BY m.project.name DESC"
		want := []int64{301, 102, 101}

		// Verify raw ScanCrossLinkPage (before residual Filter) filters via LazyLinks and records OCC on m.project.org.
		parsedNP, perr := syntax.ParseCanonical(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		boundNP, err := bind.Bind(parsedNP, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{})
		if err != nil {
			t.Fatal(err)
		}
		pNP := plan.Build(boundNP.Statement)
		scansNP := plan.Scans(pNP)
		tx.reads = nil
		acctNP := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		rNP, envNP := newRun(Transactional(tx), tx, acctNP, pNP, nil, &pageTestLeader{})
		defer func() { _ = rNP.cursors.close() }()
		var rawNP []int64
		if err := rNP.scanner.scan(scansNP[0], envNP, nil, func(row codec.Row, _ int) (bool, error) {
			rawNP = append(rawNP, row.Values[0].AsInt64()*10+row.Values[1].AsInt64())
			return true, nil
		}); err != nil {
			t.Fatalf("raw ScanCrossLinkPage: %v", err)
		}
		if !slices.Equal(rawNP, want) {
			t.Fatalf("raw ScanCrossLinkPage got %v, want %v", rawNP, want)
		}
		sawOrgRead := false
		for _, rd := range tx.reads {
			if rd.path == "m.project.org" {
				sawOrgRead = true
				break
			}
		}
		if !sawOrgRead {
			t.Fatalf("expected OCC reads on m.project.org during raw ScanCrossLinkPage, got reads: %+v", tx.reads)
		}

		// Verify paginated PageLookahead (Size=3) filters trailing 'Alpha' (FREE) via LazyLinks.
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

		acctFull := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		prFull, err := ExecutePage(tx, acctFull, p, nil, &pageTestLeader{}, PageRequest{Size: 3, Fingerprint: fp, ScanLimit: pageScanLimit(t, 64<<20)})
		if err != nil {
			t.Fatalf("full page: %v", err)
		}
		if prFull.NextPageToken != "" {
			t.Fatalf("expected empty NextPageToken after all 3 PRO rows, got %q", prFull.NextPageToken)
		}
		var gotFull []int64
		for _, row := range prFull.Rows {
			gotFull = append(gotFull, row[0].AsInt64()*10+row[1].AsInt64())
		}
		if !slices.Equal(gotFull, want) {
			t.Fatalf("paginated got %v, want %v", gotFull, want)
		}
	})
}

// Non-paginated OrderByKey streams table_row in PK order with EXPLAIN showing
// PRIMARY_KEY () + the bitmap filter index and returns exact LIMIT results.
func TestNonPaginatedOrderByPKExplainAndExec(t *testing.T) {
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)
	items := catalog.NewTable(431)
	for _, c := range []catalog.Column{
		{Name: "k1", Type: i64},
		{Name: "k2", Type: i64},
		{Name: "s", Type: str},
	} {
		if _, err := items.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	cat := newMultiCatalog(namedTable{"items", items})
	tx := newPageTestTxn(cat)
	execSQL(t, tx, cat, "INSERT INTO items (k1, k2, s) VALUES (1, 1, 'a'), (1, 2, 'b'), (2, 1, 'a'), (2, 2, 'a'), (3, 1, 'b')")

	const sql = "SELECT k1 * 10 + k2 FROM items WHERE s = 'a' ORDER BY k1 DESC, k2 DESC LIMIT 2"
	res := execSQL(t, tx, cat, sql)
	var got []int64
	for _, row := range res.Rows {
		got = append(got, row[0].AsInt64())
	}
	want := []int64{22, 21}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	ex := execSQL(t, tx, cat, "EXPLAIN "+sql)
	if len(ex.Rows) != 2 ||
		ex.Rows[0][3].AsString() != "PRIMARY_KEY" || ex.Rows[0][5].Len() != 0 ||
		ex.Rows[1][3].AsString() != "INDEX" || ex.Rows[1][4].AsString() != "s" {
		t.Fatalf("EXPLAIN = %v, want PRIMARY_KEY () and INDEX s", ex.Rows)
	}
}

// Non-paginated multi-column ORDER BY starting with a link column does not
// activate CrossLinkOrder, and non-paginated single-column DESC PK-shortcut
// ORDER BY tie-breaks equal values and merged NULLs by PK DESC.
func TestCrossLinkOrderMultiColGuardAndDescTieBreak(t *testing.T) {
	cat, _, _, _, _ := buildCrossLinkTestSchema(t)
	tx := newPageTestTxn(cat)
	execSQL(t, tx, cat, "INSERT INTO owners (id, name) VALUES (1, 'O1')")
	execSQL(t, tx, cat, "INSERT INTO projects (id, owner_id, name) VALUES (1, 1, 'Alpha'), (2, 1, 'Beta')")
	execSQL(t, tx, cat, "INSERT INTO tasks (id, project_id, tag) VALUES (1, 1, 10), (2, 1, 30), (3, 1, 20), (4, 2, 5)")

	// Multi-column ORDER BY t.project.name ASC, t.tag DESC must NOT activate CrossLinkOrder.
	const multiSQL = "SELECT t.id FROM tasks AS t ORDER BY t.project.name ASC, t.tag DESC"
	parsed, perr := syntax.ParseCanonical(multiSQL)
	if perr != nil {
		t.Fatal(perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	p := plan.Build(bound.Statement)
	scans := plan.Scans(p)
	if len(scans) != 1 || (scans[0].Bitmap != nil && scans[0].Bitmap.CrossLinkOrder != nil) {
		t.Fatalf("multi-column ORDER BY unexpectedly activated CrossLinkOrder: %+v", scans)
	}
	res := execSQL(t, tx, cat, multiSQL)
	var got []int64
	for _, row := range res.Rows {
		got = append(got, row[0].AsInt64())
	}
	if want := []int64{2, 3, 1, 4}; !slices.Equal(got, want) {
		t.Fatalf("multi-col ORDER BY got %v, want %v", got, want)
	}

	// Single-column DESC PK-shortcut ORDER BY tie-breaks by S's PK DESC (including merged NULLs).
	mustNull := func(typ types.Type) types.Type {
		nt, err := types.NullableOf(typ)
		if err != nil {
			t.Fatal(err)
		}
		return nt
	}
	i64 := types.Of(types.Int64)
	ni64 := mustNull(i64)
	ms := catalog.NewTable(441)
	for _, c := range []catalog.Column{{Name: "p_id", Type: i64}, {Name: "m_id", Type: i64}} {
		if _, err := ms.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := ms.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	items := catalog.NewTable(442)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "p_id", Type: ni64},
		{Name: "m_id", Type: ni64},
	} {
		if _, err := items.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddLink(catalog.Link{Name: "ms", Columns: []catalog.ColumnID{2, 3}, TargetTable: ms.ID, TargetSchema: "public", TargetName: "ms", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	cat2 := newMultiCatalog(namedTable{"ms", ms}, namedTable{"items", items})
	tx2 := newPageTestTxn(cat2)
	execSQL(t, tx2, cat2, "INSERT INTO ms (p_id, m_id) VALUES (10, 1), (10, 2)")
	execSQL(t, tx2, cat2, "INSERT INTO items (id, p_id, m_id) VALUES (1, 10, 1), (2, 10, 2), (3, NULL, 1), (4, 10, NULL)")

	const descSQL = "SELECT i.id FROM items AS i ORDER BY i.ms.p_id DESC"
	parsed2, perr := syntax.ParseCanonical(descSQL)
	if perr != nil {
		t.Fatal(perr)
	}
	bound2, err := bind.Bind(parsed2, bind.Catalog{Uses: cat2, Reads: cat2}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	p2 := plan.Build(bound2.Statement)
	scans2 := plan.Scans(p2)
	if len(scans2) != 1 || scans2[0].Bitmap == nil || !scans2[0].Bitmap.OrderPKDesc {
		t.Fatalf("expected OrderPKDesc=true for %q, got %+v", descSQL, scans2)
	}
	res2 := execSQL(t, tx2, cat2, descSQL)
	var got2 []int64
	for _, row := range res2.Rows {
		got2 = append(got2, row[0].AsInt64())
	}
	// DESC defaults to NULLS FIRST; merged NULLs (ids 4, 3) and non-NULL 10 (ids 2, 1) tie-break by id DESC.
	if want2 := []int64{4, 3, 2, 1}; !slices.Equal(got2, want2) {
		t.Fatalf("DESC PK-shortcut got %v, want %v", got2, want2)
	}
}

// On a 0-bitmap source table with a multi-hop link where a later hop is
// nullable, IS NULL on the target column still returns source rows whose
// intermediate link is NULL even when the target table has zero NULL values.
func TestZeroBitmapMultiHopNullableIsNull(t *testing.T) {
	mustNull := func(typ types.Type) types.Type {
		nt, err := types.NullableOf(typ)
		if err != nil {
			t.Fatal(err)
		}
		return nt
	}
	i64 := types.Of(types.Int64)
	ni64 := mustNull(i64)
	nstr := mustNull(types.Of(types.String))

	orgs := catalog.NewTable(451)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "code", Type: nstr}} {
		if _, err := orgs.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := orgs.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := orgs.AddIndex(2); err != nil {
		t.Fatal(err)
	}

	projects := catalog.NewTable(452)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "org_id", Type: ni64}} {
		if _, err := projects.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := projects.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := projects.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := projects.AddLink(catalog.Link{Name: "org", Columns: []catalog.ColumnID{2}, TargetTable: orgs.ID, TargetSchema: "public", TargetName: "orgs", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	milestones := catalog.NewTable(453)
	for _, c := range []catalog.Column{{Name: "project_id", Type: i64}, {Name: "milestone_no", Type: i64}} {
		if _, err := milestones.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := milestones.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := milestones.AddLink(catalog.Link{Name: "project", Columns: []catalog.ColumnID{1}, TargetTable: projects.ID, TargetSchema: "public", TargetName: "projects", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	cat := newMultiCatalog(
		namedTable{"orgs", orgs},
		namedTable{"projects", projects},
		namedTable{"milestones", milestones},
	)
	tx := newPageTestTxn(cat)
	// orgs has NO NULL code rows; project 20 has org_id IS NULL.
	execSQL(t, tx, cat, "INSERT INTO orgs (id, code) VALUES (1, 'ACME')")
	execSQL(t, tx, cat, "INSERT INTO projects (id, org_id) VALUES (10, 1), (20, NULL)")
	execSQL(t, tx, cat, "INSERT INTO milestones (project_id, milestone_no) VALUES (10, 1), (20, 1), (20, 2)")

	res := execSQL(t, tx, cat, "SELECT m.project_id, m.milestone_no FROM milestones AS m WHERE m.project.org.code IS NULL ORDER BY m.project_id, m.milestone_no")
	var got []int64
	for _, row := range res.Rows {
		got = append(got, row[0].AsInt64()*10+row[1].AsInt64())
	}
	if want := []int64{201, 202}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// Per-page scan byte cutoffs in ScanBitmapPage and ScanCrossLinkPage advance
// monotonically across empty groups and rejected lazyProbes ties without stale
// LastScannedRow tokens, while recording OCC reads for rejected ties.
func TestBitmapAndCrossLinkPageCutoffRejectedProbesAndEmptyGroups(t *testing.T) {
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)

	// targets(id PK, flag, name, INDEX(flag), INDEX(name))
	targets := catalog.NewTable(461)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "flag", Type: i64},
		{Name: "name", Type: str},
	} {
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
	if _, err := targets.AddIndex(3); err != nil {
		t.Fatal(err)
	}

	// items(id PK, target_id, grp, local_ok, pad, LINK tgt(target_id), INDEX(target_id), INDEX(grp), INDEX(local_ok))
	items := catalog.NewTable(462)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "target_id", Type: i64},
		{Name: "grp", Type: i64},
		{Name: "local_ok", Type: i64},
		{Name: "pad", Type: str},
	} {
		if _, err := items.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(4); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddLink(catalog.Link{Name: "tgt", Columns: []catalog.ColumnID{2}, TargetTable: targets.ID, TargetSchema: "public", TargetName: "targets", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	cat := newMultiCatalog(namedTable{"targets", targets}, namedTable{"items", items})
	baseTx := newPageTestTxn(cat)
	tx := &recordingTxn{pageTestTxn: baseTx}

	// Seed 1050 matching targets (flag=1) so lazyProbes triggers (|B_target| > 1024),
	// plus non-matching targets (flag=0) interleaved in name order.
	var tb strings.Builder
	tb.WriteString("INSERT INTO targets (id, flag, name) VALUES ")
	for i := 1; i <= 1050; i++ {
		if i > 1 {
			tb.WriteString(", ")
		}
		name := "T9999"
		if i <= 3 {
			name = fmt.Sprintf("T%04d", i)
		}
		fmt.Fprintf(&tb, "(%d, 1, '%s')", i, name)
	}
	// Interleave non-matching targets (flag=0) and an empty-items target ('T0001e').
	tb.WriteString(", (2001, 0, 'T0000'), (2002, 0, 'T0001b'), (2003, 0, 'T0002b'), (2004, 1, 'T0001e')")
	execSQL(t, tx, cat, tb.String())

	pad := strings.Repeat("p", 80)
	// grp=1: matches; grp=2: empty (local_ok=0); grp=3: 12 rejected lazyProbes ties;
	// grp=4: empty (local_ok=0); grp=5: 2 rejected lazyProbes ties then 1 match.
	var ib strings.Builder
	ib.WriteString("INSERT INTO items (id, target_id, grp, local_ok, pad) VALUES ")
	rows := []struct {
		id, tid, grp, ok int
	}{
		{1, 1, 1, 1},
		{2, 1, 2, 0},
		{3, 2001, 3, 1},
		{4, 2001, 3, 1},
		{5, 2002, 3, 1},
		{6, 2002, 3, 1},
		{7, 2003, 3, 1},
		{13, 2001, 3, 1},
		{14, 2001, 3, 1},
		{15, 2002, 3, 1},
		{16, 2002, 3, 1},
		{17, 2003, 3, 1},
		{18, 2003, 3, 1},
		{19, 2003, 3, 1},
		{8, 2, 4, 0},
		{9, 2001, 5, 1},
		{10, 2002, 5, 1},
		{11, 2, 5, 1},
		{12, 3, 6, 1},
	}
	for i, r := range rows {
		if i > 0 {
			ib.WriteString(", ")
		}
		fmt.Fprintf(&ib, "(%d, %d, %d, %d, '%s')", r.id, r.tid, r.grp, r.ok, pad)
	}
	execSQL(t, tx, cat, ib.String())

	for _, tc := range []struct {
		name    string
		sql     string
		wantIDs []int64
	}{
		{
			name:    "ScanBitmapPage",
			sql:     "SELECT i.id FROM items AS i WHERE i.local_ok = 1 AND i.tgt.flag = 1 ORDER BY i.grp ASC",
			wantIDs: []int64{1, 11, 12},
		},
		{
			name:    "ScanCrossLinkPage",
			sql:     "SELECT i.id FROM items AS i WHERE i.local_ok = 1 AND i.tgt.flag = 1 ORDER BY i.tgt.name ASC",
			wantIDs: []int64{1, 11, 12},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, perr := syntax.ParseCanonical(tc.sql)
			if perr != nil {
				t.Fatal(perr)
			}
			bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
			if err != nil {
				t.Fatal(err)
			}
			p := plan.Build(bound.Statement)
			fp := QueryFingerprint(testDatabaseHistory(), parsed, nil, tenant.Key{})

			tx.reads = nil
			var fwd []int64
			var lastPrev string
			tok := ""
			steps := 0
			for ; steps < 64; steps++ {
				acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
				pr, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{
					Size:        2,
					Token:       tok,
					Fingerprint: fp,
					ScanLimit:   pageScanLimit(t, 150),
				})
				if err != nil {
					t.Fatalf("forward step %d: %v", steps, err)
				}
				for _, row := range pr.Rows {
					fwd = append(fwd, row[0].AsInt64())
				}
				if pr.PrevPageToken != "" {
					lastPrev = pr.PrevPageToken
				}
				if pr.NextPageToken == "" {
					break
				}
				tok = pr.NextPageToken
			}
			if steps >= 64 {
				t.Fatalf("pagination did not terminate (stuck in loop)")
			}
			if !slices.Equal(fwd, tc.wantIDs) {
				t.Fatalf("forward got %v, want %v", fwd, tc.wantIDs)
			}
			// Verify OCC recorded row_id_map reads on base table "i" for rejected ties
			// as well as matched ties, and ScanLimit caused cutoffs across rejected ties.
			baseRowIDMapReads := 0
			for _, rd := range tx.reads {
				if rd.kind == keys.RowIdMap && rd.path == "i" {
					baseRowIDMapReads++
				}
			}
			if baseRowIDMapReads < 14 {
				t.Fatalf("expected base table row_id_map OCC reads for rejected lazyProbes ties (>=14), got %d", baseRowIDMapReads)
			}
			if steps < 10 {
				t.Fatalf("expected ScanLimit=150 to enforce cutoffs across rejected lazyProbes ties (>=10 pages), got %d pages", steps)
			}
			// Backward traversal from lastPrev must also terminate cleanly with exact prefix.
			if lastPrev == "" {
				t.Fatal("expected non-empty PrevPageToken")
			}
			var revPages [][]int64
			tok = lastPrev
			bsteps := 0
			for ; bsteps < 64; bsteps++ {
				acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
				pr, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{
					Size:        2,
					Token:       tok,
					Fingerprint: fp,
					ScanLimit:   pageScanLimit(t, 150),
				})
				if err != nil {
					t.Fatalf("backward step %d: %v", bsteps, err)
				}
				if len(pr.Rows) > 0 {
					var ids []int64
					for _, row := range pr.Rows {
						ids = append(ids, row[0].AsInt64())
					}
					revPages = append(revPages, ids)
				}
				if pr.PrevPageToken == "" {
					break
				}
				tok = pr.PrevPageToken
			}
			if bsteps >= 64 {
				t.Fatalf("backward pagination did not terminate")
			}
			var rev []int64
			for i := len(revPages) - 1; i >= 0; i-- {
				rev = append(rev, revPages[i]...)
			}
			if len(rev) == 0 || !slices.Equal(rev, tc.wantIDs[:len(rev)]) {
				t.Fatalf("backward got %v, want non-empty prefix of %v", rev, tc.wantIDs)
			}
		})
	}
}

// ORDER BY s.<link>.<pk_col> uses key-order pagination when:
// (a) the constituent column leads S's primary key (no duplicate PK column in Order), and
// (b) a composite link's leading column is Nullable while other constituent columns are NOT NULL.
func TestCrossLinkPKShortcutKeyOrderPagination(t *testing.T) {
	mustNull := func(typ types.Type) types.Type {
		nt, err := types.NullableOf(typ)
		if err != nil {
			t.Fatal(err)
		}
		return nt
	}
	i64 := types.Of(types.Int64)
	ni64 := mustNull(i64)

	t.Run("LeadingPKLinkCol", func(t *testing.T) {
		projects := catalog.NewTable(471)
		if _, err := projects.AddColumn("id", i64); err != nil {
			t.Fatal(err)
		}
		if err := projects.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		tasks := catalog.NewTable(472)
		for _, c := range []catalog.Column{{Name: "project_id", Type: i64}, {Name: "seq", Type: i64}} {
			if _, err := tasks.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := tasks.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
			t.Fatal(err)
		}
		if _, err := tasks.AddLink(catalog.Link{Name: "project", Columns: []catalog.ColumnID{1}, TargetTable: projects.ID, TargetSchema: "public", TargetName: "projects", Enforced: true}); err != nil {
			t.Fatal(err)
		}
		cat := newMultiCatalog(namedTable{"projects", projects}, namedTable{"tasks", tasks})
		tx := newPageTestTxn(cat)
		execSQL(t, tx, cat, "INSERT INTO projects (id) VALUES (1), (2)")
		execSQL(t, tx, cat, "INSERT INTO tasks (project_id, seq) VALUES (1, 1), (1, 2), (2, 1), (2, 2)")

		for _, tc := range []struct {
			sql      string
			wantKO   plan.KeyOrder
			wantPair []int64
		}{
			{"SELECT t.project_id, t.seq FROM tasks AS t ORDER BY t.project.id ASC", plan.ForwardKeyOrder, []int64{11, 12, 21, 22}},
			{"SELECT t.project_id, t.seq FROM tasks AS t ORDER BY t.project.id DESC", plan.ReverseKeyOrder, []int64{22, 21, 12, 11}},
		} {
			parsed, perr := syntax.ParseCanonical(tc.sql)
			if perr != nil {
				t.Fatal(perr)
			}
			bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
			if err != nil {
				t.Fatal(err)
			}
			sel := plan.Build(bound.Statement).(*plan.Select)
			if sel.Page == nil || sel.Page.KeyOrder != tc.wantKO {
				t.Fatalf("%q: KeyOrder = %v, want %v", tc.sql, sel.Page.KeyOrder, tc.wantKO)
			}
			if len(sel.Page.Order) != 2 {
				t.Fatalf("%q: len(Page.Order) = %d, want 2 (no duplicate project_id)", tc.sql, len(sel.Page.Order))
			}
			fp := QueryFingerprint(testDatabaseHistory(), parsed, nil, tenant.Key{})
			var got []int64
			tok := ""
			for step := 0; step < 10; step++ {
				acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
				pr, err := ExecutePage(tx, acct, sel, nil, &pageTestLeader{}, PageRequest{Size: 1, Token: tok, Fingerprint: fp, ScanLimit: pageScanLimit(t, 64<<20)})
				if err != nil {
					t.Fatalf("%q page %d: %v", tc.sql, step, err)
				}
				for _, row := range pr.Rows {
					got = append(got, row[0].AsInt64()*10+row[1].AsInt64())
				}
				if pr.NextPageToken == "" {
					break
				}
				tok = pr.NextPageToken
			}
			if !slices.Equal(got, tc.wantPair) {
				t.Fatalf("%q: got %v, want %v", tc.sql, got, tc.wantPair)
			}
		}
	})

	t.Run("CompositeLinkOnlyLeadingNullable", func(t *testing.T) {
		ms := catalog.NewTable(473)
		for _, c := range []catalog.Column{{Name: "p_id", Type: i64}, {Name: "m_id", Type: i64}} {
			if _, err := ms.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := ms.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
			t.Fatal(err)
		}
		items := catalog.NewTable(474)
		for _, c := range []catalog.Column{
			{Name: "id", Type: i64},
			{Name: "p_id", Type: ni64},
			{Name: "m_id", Type: i64},
		} {
			if _, err := items.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		if _, err := items.AddIndex(2); err != nil {
			t.Fatal(err)
		}
		if _, err := items.AddIndex(3); err != nil {
			t.Fatal(err)
		}
		if _, err := items.AddLink(catalog.Link{Name: "ms", Columns: []catalog.ColumnID{2, 3}, TargetTable: ms.ID, TargetSchema: "public", TargetName: "ms", Enforced: true}); err != nil {
			t.Fatal(err)
		}
		cat := newMultiCatalog(namedTable{"ms", ms}, namedTable{"items", items})
		tx := newPageTestTxn(cat)
		execSQL(t, tx, cat, "INSERT INTO ms (p_id, m_id) VALUES (10, 1), (20, 1)")
		execSQL(t, tx, cat, "INSERT INTO items (id, p_id, m_id) VALUES (1, 20, 1), (2, NULL, 1), (3, 10, 1)")

		const sql = "SELECT i.id FROM items AS i ORDER BY i.ms.p_id ASC"
		parsed, perr := syntax.ParseCanonical(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
		if err != nil {
			t.Fatal(err)
		}
		sel := plan.Build(bound.Statement).(*plan.Select)
		if sel.Page == nil || sel.Page.KeyOrder != plan.ForwardKeyOrder {
			t.Fatalf("KeyOrder = %v, want ForwardKeyOrder", sel.Page.KeyOrder)
		}
		if sel.Page.Scan.Bitmap == nil || sel.Page.Scan.Bitmap.ExtraNullWhere != nil {
			t.Fatalf("expected direct local col shortcut with ExtraNullWhere==nil, got %+v", sel.Page.Scan.Bitmap)
		}
		fp := QueryFingerprint(testDatabaseHistory(), parsed, nil, tenant.Key{})
		var got []int64
		tok := ""
		for step := 0; step < 10; step++ {
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
			pr, err := ExecutePage(tx, acct, sel, nil, &pageTestLeader{}, PageRequest{Size: 1, Token: tok, Fingerprint: fp, ScanLimit: pageScanLimit(t, 64<<20)})
			if err != nil {
				t.Fatalf("page %d: %v", step, err)
			}
			for _, row := range pr.Rows {
				got = append(got, row[0].AsInt64())
			}
			if pr.NextPageToken == "" {
				break
			}
			tok = pr.NextPageToken
		}
		if want := []int64{3, 1, 2}; !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})
}

// An inner ARRAY subquery with no link paths does not wipe the outer query's
// prefetched pathBatch cache during projection.
func TestNestedSubqueryDoesNotWipeOuterPathBatch(t *testing.T) {
	cat, _, _, _, _ := buildCrossLinkTestSchema(t)
	baseTx := newPageTestTxn(cat)
	tx := &recordingTxn{pageTestTxn: baseTx}

	execSQL(t, tx, cat, "INSERT INTO owners (id, name) VALUES (10, 'Zara')")
	execSQL(t, tx, cat, "INSERT INTO projects (id, owner_id, name) VALUES (1, 10, 'P1'), (2, 10, 'P2'), (3, 10, 'P3'), (4, 10, 'P4')")
	execSQL(t, tx, cat, "INSERT INTO tasks (id, project_id, tag) VALUES (1, 1, 1), (2, 4, 1), (3, 2, 1), (4, 3, 1), (5, 1, 1), (6, 4, 1)")
	execSQL(t, tx, cat, "INSERT INTO subtasks (task_id, seq, label) VALUES (3, 1, 'c'), (4, 1, 'd'), (5, 1, 'e'), (6, 1, 'f')")

	tx.seeks = nil
	res := execSQL(t, tx, cat, "SELECT t.id, t.project.name, CASE WHEN t.id > 0 THEN ARRAY(SELECT s.seq, (SELECT o.id FROM owners AS o WHERE o.id = s.seq) AS oid FROM subtasks AS s WHERE s.task_id = t.id ORDER BY s.seq) ELSE ARRAY[] END FROM tasks AS t ORDER BY t.id DESC LIMIT 4")
	if len(res.Rows) != 4 {
		t.Fatalf("got %d rows, want 4", len(res.Rows))
	}
	var projSeeks [][]byte
	for _, ev := range tx.seeks {
		if ev.path == "t.project" {
			projSeeks = append(projSeeks, ev.start)
		}
	}
	// Outer prefetch fetches the 4 distinct projects once in ascending order;
	// inner ARRAY subquery must not wipe pathBatch and cause unbatched re-fetches.
	if len(projSeeks) != 4 {
		t.Fatalf("t.project sought %d keys, want 4 (outer pathBatch was wiped)", len(projSeeks))
	}
	for i := 1; i < len(projSeeks); i++ {
		if bytes.Compare(projSeeks[i-1], projSeeks[i]) >= 0 {
			t.Fatalf("t.project seeks not strictly ascending at %d", i)
		}
	}
}

// A failing fixed expression on a target UNIQUE predicate does not attribute
// base-table row_id_map reads to the target UNIQUE ScanRead and preserves
// short-circuit semantics on both bitmap-indexed and 0-bitmap base tables.
func TestFailingFixedExprOnTargetUniqueDoesNotMisattributeOCC(t *testing.T) {
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)

	orgs := catalog.NewTable(481)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "code", Type: str}} {
		if _, err := orgs.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := orgs.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := orgs.AddUnique("uq_code", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}

	tasksBM := catalog.NewTable(482)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "flag", Type: i64}, {Name: "org_id", Type: i64}} {
		if _, err := tasksBM.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tasksBM.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tasksBM.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := tasksBM.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := tasksBM.AddLink(catalog.Link{Name: "org", Columns: []catalog.ColumnID{3}, TargetTable: orgs.ID, TargetSchema: "public", TargetName: "orgs", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	tasksNoBM := catalog.NewTable(483)
	for _, c := range []catalog.Column{{Name: "org_id", Type: i64}, {Name: "seq", Type: i64}, {Name: "flag", Type: i64}} {
		if _, err := tasksNoBM.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tasksNoBM.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := tasksNoBM.AddLink(catalog.Link{Name: "org", Columns: []catalog.ColumnID{1}, TargetTable: orgs.ID, TargetSchema: "public", TargetName: "orgs", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	cat := newMultiCatalog(
		namedTable{"orgs", orgs},
		namedTable{"tasks_bm", tasksBM},
		namedTable{"tasks_nobm", tasksNoBM},
	)
	baseTx := newPageTestTxn(cat)
	tx := &recordingTxn{pageTestTxn: baseTx}

	execSQL(t, tx, cat, "INSERT INTO orgs (id, code) VALUES (1, 'A')")
	execSQL(t, tx, cat, "INSERT INTO tasks_bm (id, flag, org_id) VALUES (1, 1, 1)")
	execSQL(t, tx, cat, "INSERT INTO tasks_nobm (org_id, seq, flag) VALUES (1, 1, 1)")

	t.Run("BitmapIndexedBase", func(t *testing.T) {
		tx.reads = nil
		res := execSQL(t, tx, cat, "SELECT t.id FROM tasks_bm AS t WHERE t.flag = 0 AND t.org.code = CAST(1 / 0 AS STRING)")
		if len(res.Rows) != 0 {
			t.Fatalf("got %d rows, want 0", len(res.Rows))
		}
		for _, rd := range tx.reads {
			if rd.kind == keys.RowIdMap && rd.path == "t.org" {
				t.Fatalf("base row_id_map read misattributed to target UNIQUE source t.org: %+v", rd)
			}
		}
	})

	t.Run("ZeroBitmapBase", func(t *testing.T) {
		tx.reads = nil
		res := execSQL(t, tx, cat, "SELECT t.org_id, t.seq FROM tasks_nobm AS t WHERE t.flag = 0 AND t.org.code = CAST(1 / 0 AS STRING)")
		if len(res.Rows) != 0 {
			t.Fatalf("got %d rows, want 0", len(res.Rows))
		}
		for _, rd := range tx.reads {
			if rd.kind == keys.RowIdMap && rd.path == "t.org" {
				t.Fatalf("row_id_map read misattributed to target UNIQUE source t.org: %+v", rd)
			}
		}
	})
}

// For a nullable composite PK-shortcut ORDER BY (ExtraNullWhere != nil) where
// the link's leading column also leads S's primary key, rows with different
// leading PK values land together in the merged NULL group:
//   - non-paginated ORDER BY s.ms.p_id ASC NULLS FIRST, s.id ASC must keep Sort
//     so merged NULL rows sort by s.id ASC rather than by (s.p_id, s.id);
//   - paginated ORDER BY s.ms.p_id ASC appends full PK (p_id, id) and activates
//     key-order pagination.
func TestNullableCompositePKShortcutFullPKTieBreak(t *testing.T) {
	mustNull := func(typ types.Type) types.Type {
		nt, err := types.NullableOf(typ)
		if err != nil {
			t.Fatal(err)
		}
		return nt
	}
	i64 := types.Of(types.Int64)
	ni64 := mustNull(i64)

	ms := catalog.NewTable(491)
	for _, c := range []catalog.Column{{Name: "p_id", Type: i64}, {Name: "m_id", Type: i64}} {
		if _, err := ms.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := ms.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}

	items := catalog.NewTable(492)
	for _, c := range []catalog.Column{
		{Name: "p_id", Type: i64},
		{Name: "id", Type: i64},
		{Name: "m_id", Type: ni64},
	} {
		if _, err := items.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(1); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddLink(catalog.Link{Name: "ms", Columns: []catalog.ColumnID{1, 3}, TargetTable: ms.ID, TargetSchema: "public", TargetName: "ms", Enforced: true}); err != nil {
		t.Fatal(err)
	}

	cat := newMultiCatalog(namedTable{"ms", ms}, namedTable{"items", items})
	tx := newPageTestTxn(cat)
	execSQL(t, tx, cat, "INSERT INTO ms (p_id, m_id) VALUES (1, 10), (2, 10)")
	execSQL(t, tx, cat, "INSERT INTO items (p_id, id, m_id) VALUES (1, 2, NULL), (2, 1, NULL), (1, 3, 10), (2, 4, 10)")

	t.Run("NonPaginatedSecondaryOrderNeedsSort", func(t *testing.T) {
		const sql = "SELECT i.p_id, i.id FROM items AS i ORDER BY i.ms.p_id ASC NULLS FIRST, i.id ASC"
		res := execSQL(t, tx, cat, sql)
		var got []int64
		for _, row := range res.Rows {
			got = append(got, row[0].AsInt64()*10+row[1].AsInt64())
		}
		// Merged NULL rows (p_id=2,id=1) and (p_id=1,id=2) must sort by id ASC: (2,1) before (1,2).
		want := []int64{21, 12, 13, 24}
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("PaginatedActivatesKeyOrder", func(t *testing.T) {
		const sql = "SELECT i.p_id, i.id FROM items AS i ORDER BY i.ms.p_id ASC"
		parsed, perr := syntax.ParseCanonical(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
		if err != nil {
			t.Fatal(err)
		}
		sel := plan.Build(bound.Statement).(*plan.Select)
		if sel.Page == nil || sel.Page.KeyOrder != plan.ForwardKeyOrder {
			t.Fatalf("KeyOrder = %v, want ForwardKeyOrder", sel.Page.KeyOrder)
		}
		if sel.Page.Scan.Bitmap == nil || sel.Page.Scan.Bitmap.ExtraNullWhere == nil {
			t.Fatalf("expected Bitmap plan with ExtraNullWhere != nil, got %+v", sel.Page.Scan.Bitmap)
		}
		fp := QueryFingerprint(testDatabaseHistory(), parsed, nil, tenant.Key{})
		var got []int64
		tok := ""
		for step := 0; step < 10; step++ {
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
			pr, err := ExecutePage(tx, acct, sel, nil, &pageTestLeader{}, PageRequest{Size: 1, Token: tok, Fingerprint: fp, ScanLimit: pageScanLimit(t, 64<<20)})
			if err != nil {
				t.Fatalf("page %d: %v", step, err)
			}
			for _, row := range pr.Rows {
				got = append(got, row[0].AsInt64()*10+row[1].AsInt64())
			}
			if pr.NextPageToken == "" {
				break
			}
			tok = pr.NextPageToken
		}
		// Non-NULL (1,3), (2,4), then merged NULL group tie-broken by full PK (p_id, id) ASC: (1,2), (2,1).
		want := []int64{13, 24, 12, 21}
		if !slices.Equal(got, want) {
			t.Fatalf("paginated got %v, want %v", got, want)
		}
	})
}

func (*recordingTxn) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}
