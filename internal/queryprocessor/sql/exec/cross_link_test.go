package exec

import (
	"bytes"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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

type recordingTxn struct {
	*pageTestTxn
	seeks []scanSeekEvent
}

func (r *recordingTxn) record(src txn.Source, key []byte) {
	if src != nil {
		r.seeks = append(r.seeks, scanSeekEvent{
			path:  src.ReadName().Path,
			start: bytes.Clone(key),
		})
	}
}

func (r *recordingTxn) Get(src txn.Source, key []byte) ([]byte, bool, error) {
	r.record(src, key)
	return r.pageTestTxn.Get(src, key)
}

func (r *recordingTxn) Scan(src txn.Source, start, end []byte, fn func(key, value []byte) error) error {
	r.record(src, start)
	return r.pageTestTxn.Scan(src, start, end, fn)
}

func (r *recordingTxn) Cursor() (txn.ReadCursor, error) {
	return &recordingCursor{r: r}, nil
}

type recordingCursor struct{ r *recordingTxn }

func (c *recordingCursor) Get(src txn.Source, key []byte) ([]byte, bool, error) {
	return c.r.Get(src, key)
}
func (c *recordingCursor) Scan(src txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	return c.r.Scan(src, lower, upper, fn)
}
func (c *recordingCursor) ScanReverse(src txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	return c.r.ScanReverse(src, lower, upper, fn)
}
func (c *recordingCursor) Lookup(key []byte) ([]byte, bool, error) {
	return c.r.Lookup(key)
}
func (c *recordingCursor) Close() error { return nil }

func execSQL(t *testing.T, tx Txn, cat catalog.Reader, sql string, params ...types.Value) Result {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	p := plan.Build(bound.Statement)
	acct := account.NewRequest(t.Context(), tenant.ID{}, account.User).Transaction(func() error { return nil }).Statement()
	res, err := Execute(tx, acct, p, params, &pageTestLeader{})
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
	if _, err := projects.AddLink("owner", []catalog.ColumnID{2}, owners.ID, "public", "owners"); err != nil {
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
	if _, err := tasks.AddLink("project", []catalog.ColumnID{2}, projects.ID, "public", "projects"); err != nil {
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
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
		if err != nil {
			t.Fatal(err)
		}
		p := plan.Build(bound.Statement)
		fp := QueryFingerprint(sql, parsed, nil, tenant.ID{})

		tx.seeks = nil
		acct := account.NewRequest(t.Context(), tenant.ID{}, account.User).Transaction(func() error { return nil }).Statement()
		res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 4, Fingerprint: fp, ScanLimit: 64 << 20})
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
			parsed, perr := syntax.Parse(sql)
			if perr != nil {
				t.Fatal(perr)
			}
			bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
			if err != nil {
				t.Fatal(err)
			}
			p := plan.Build(bound.Statement)
			fp := QueryFingerprint(sql, parsed, nil, tenant.ID{})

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
				acct := account.NewRequest(t.Context(), tenant.ID{}, account.User).Transaction(func() error { return nil }).Statement()
				res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{
					Size:        3,
					Token:       tok,
					Fingerprint: fp,
					ScanLimit:   200,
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
				acct := account.NewRequest(t.Context(), tenant.ID{}, account.User).Transaction(func() error { return nil }).Statement()
				res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{
					Size:        3,
					Token:       tok,
					Fingerprint: fp,
					ScanLimit:   200,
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
	if _, err := items.AddLink("ms", []catalog.ColumnID{2, 3}, milestones.ID, "public", "milestones"); err != nil {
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
	parsed, perr := syntax.Parse(sql)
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

	acct := account.NewRequest(t.Context(), tenant.ID{}, account.User).Transaction(func() error { return nil }).Statement()
	r, env := newRun(tx, acct, p, nil, &pageTestLeader{})
	defer func() { _ = r.closeCursors() }()
	var rawIDs []int64
	if err := r.scan(scans[0], env, nil, func(row access.Row, _ int) (bool, error) {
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
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
	if err != nil {
		t.Fatal(err)
	}
	p := plan.Build(bound.Statement)
	fp := QueryFingerprint(sql, parsed, nil, tenant.ID{})

	var got []int64
	tok := ""
	for step := 0; step < 10; step++ {
		acct := account.NewRequest(t.Context(), tenant.ID{}, account.User).Transaction(func() error { return nil }).Statement()
		res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 2, Token: tok, Fingerprint: fp, ScanLimit: 64 << 20})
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
