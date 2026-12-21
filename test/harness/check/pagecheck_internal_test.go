package check

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestCheckOutputLeaksReportsAPageToken(t *testing.T) {
	const realTok = "AQAYrealTokenSampleValue1234567890"
	baseOps := []history.Op{
		{
			ID:      0,
			Request: &history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT k FROM t0 ORDER BY k", PageSize: 2, PageToken: workload.PageTokenMarker}}},
			Outcome: history.Fail,
			Reason:  reasons.InvalidValue.Reason(),
			Error:   "invalid_argument: invalid page_token",
		},
		{
			ID:      1,
			Request: &history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT k FROM t0 ORDER BY k", PageSize: 2}}},
			Outcome: history.OK,
			Response: &history.Response{
				Results: []history.StepResult{{NextPageToken: realTok}},
			},
		},
	}
	cleanLogs := []LogLine{{Level: "info", Event: "server_started", Text: `{"level":"info","event":"server_started"}`}}
	if vs := CheckOutputLeaks(baseOps, nil, cleanLogs); len(vs) > 0 {
		t.Fatalf("clean ops/logs reported %v, want none", vs)
	}

	// Leak marker token in client error.
	leakedErrOps := slices.Clone(baseOps)
	leakedErrOps[0].Error = "invalid_argument: bad token " + workload.PageTokenMarker
	vs := CheckOutputLeaks(leakedErrOps, nil, cleanLogs)
	if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "operation 0") {
		t.Errorf("leaked error token = %v, want 1 EL-1 violation on operation 0", vs)
	}

	// Leak real next_page_token in server log line.
	leakedLogs := append(slices.Clone(cleanLogs), LogLine{
		Level: "debug",
		Event: "query_done",
		Text:  `{"level":"debug","event":"query_done","token":"` + realTok + `"}`,
	})
	vs = CheckOutputLeaks(baseOps, nil, leakedLogs)
	if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "server log line 1") || !strings.Contains(vs[0].Message, "a page_token") {
		t.Errorf("leaked log token = %v, want 1 EL-1 violation on server log line 1", vs)
	}
}

// TestSingleSnapshotPaginationAcrossARenameReadsTheStatementOfItsSnapshot
// checks the pages of a batch after RENAME TO or RENAME COLUMN at LSN 2. A
// batch that committed at LSN 3 reads the state before its commit, at LSN 2,
// and the check runs the statement in the names of that state (boundSteps),
// also when checkReads matched the reads of the batch at LSN 1, before the
// rename. A batch that did not commit, and whose reads checkReads matched at
// LSN 1, reads that state, and the check runs the statement as the batch
// sent it. The check passes the right pages and reports the pages that miss
// a row at the state of the snapshot.
func TestSingleSnapshotPaginationAcrossARenameReadsTheStatementOfItsSnapshot(t *testing.T) {
	const sent = "SELECT k, v FROM t ORDER BY k"
	before := catalog.NewTable(10)
	k, err := before.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := before.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := before.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	renamedColumn := before.Clone()
	renamedColumn.Columns[1].Name = "m"
	rows := [][]history.Value{
		{history.Int64Value(1), history.Int64Value(10)},
		{history.Int64Value(2), history.Int64Value(20)},
		{history.Int64Value(3), history.Int64Value(30)},
	}
	renames := []struct {
		name     string
		versions map[string][]*txmodel.TableVersion
		bound    string
	}{
		{
			name: "RENAME TO",
			versions: map[string][]*txmodel.TableVersion{
				"t":  {{LSN: 1, Table: before, Rows: rows}, {LSN: 2}},
				"t2": {{LSN: 2, Table: before, Rows: rows}},
			},
			bound: `SELECT "k", "v" FROM "t2" ORDER BY "k"`,
		},
		{
			name: "RENAME COLUMN",
			versions: map[string][]*txmodel.TableVersion{
				"t": {{LSN: 1, Table: before, Rows: rows}, {LSN: 2, Table: renamedColumn, Rows: rows}},
			},
			bound: `SELECT "k", "m" AS "v" FROM "t" ORDER BY "k"`,
		},
	}
	row := func(k, v int64) []history.Value { return []history.Value{history.Int64Value(k), history.Int64Value(v)} }
	pages := map[string][][]history.Value{
		"right":       {row(3, 30)},
		"missing row": {},
	}
	snapshots := []struct {
		name      string
		committed bool
		matched   bool
		at        string
	}{
		{name: "commit snapshot", committed: true, at: "at LSN 2"},
		{name: "commit snapshot with a matched read", committed: true, matched: true, at: "at LSN 2"},
		{name: "matched snapshot of a batch that did not commit", matched: true, at: "at LSN 1"},
	}
	for _, r := range renames {
		for _, snap := range snapshots {
			for _, second := range []string{"right", "missing row"} {
				t.Run(r.name+"/"+snap.name+"/"+second, func(t *testing.T) {
					op := history.Op{
						ID: 0, Outcome: history.OK, Invoked: 0, Ended: 1,
						Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{
							{SQL: sent, PageSize: 2},
							{SQL: sent, PageSize: 2, PageToken: "next"},
						}}},
						Response: &history.Response{Results: []history.StepResult{
							{Rows: [][]history.Value{row(1, 10), row(2, 20)}, NextPageToken: "next"},
							{Rows: pages[second], PrevPageToken: "prev"},
						}},
					}
					var stmts []syntax.Statement
					for _, s := range op.Request.Steps() {
						p, err := syntax.Parse(s.SQL)
						if err != nil {
							t.Fatal(err)
						}
						stmts = append(stmts, p.Statement)
					}
					m := txmodel.NewModel()
					for name, vs := range r.versions {
						m.SetVersionHistory(name, vs)
					}
					idem := idempotency.NewTracker(1)
					idem.Index().Group = []int{-1}
					for _, lsn := range []logentry.LSN{1, 2, 3} {
						idem.RecordCommit(lsn, opt.None[time.Time]())
					}
					idem.SetBoundSteps(3, []history.Step{{SQL: r.bound}, {SQL: r.bound}})
					probes := probecheck.NewChecker(1)
					probes.Statements()[0] = stmts
					c := &TxChecker{ops: []history.Op{op}, model: m, idem: idem, probes: probes}
					if snap.committed {
						c.idem.SetCommitted(0, []logentry.LSN{3})
					}
					matched := map[int]logentry.LSN{}
					if snap.matched {
						matched[0] = 1
					}
					if err := tablecheck.CheckSingleSnapshotPagination(tablecheck.SingleSnapshotInput{
						History:           c.historyIndex(),
						Idempotency:       c.idem.Index(),
						Model:             c.modelView(),
						MatchedLSN:        matched,
						MatchedSharedSnap: map[int]sharedSnap{},
						SharedLinearizeAt: c.shared.SharedLinearizeAt,
						BeforeMetaAt:      c.shared.BeforeMetaAt,
					}, &c.findings); err != nil {
						t.Fatalf("checkSingleSnapshotPagination = %v, want no error", err)
					}
					want := 0
					if second == "missing row" {
						want = 1
					}
					if len(c.Violations()) != want || want == 1 && (c.Violations()[0].Invariant != "TX-3" || !strings.Contains(c.Violations()[0].Message, "forward pagination") || !strings.Contains(c.Violations()[0].Message, snap.at)) {
						t.Fatalf("violations = %v, want %d of TX-3 on the forward pages %s", c.Violations(), want, snap.at)
					}
				})
			}
		}
	}
}

// pagedRows returns the rows of the paginated read sql of the table t (k
// INT64, v INT64), PRIMARY KEY (k), whose rows have k = 1 to 6 and v = 10 *
// k.
func pagedRows(t *testing.T, sql string) *sqlmodel.Paged {
	t.Helper()
	tbl := catalog.NewTable(10)
	k, err := tbl.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	var rows [][]history.Value
	for k := range int64(6) {
		rows = append(rows, []history.Value{history.Int64Value(k + 1), history.Int64Value(10 * (k + 1))})
	}
	m := txmodel.NewModel()
	m.SetVersionHistory("t", []*txmodel.TableVersion{{LSN: 1, Table: tbl, Rows: rows}})
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	spec, err := readOf(p.Statement.(*syntax.Query))
	if err != nil {
		t.Fatal(err)
	}
	ps, err := spec.Page(m.View(tablecheck.MatchPageResult), m.Source(1, ""), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	return ps
}

// kRows returns the rows of the page of the keys ks of pagedRows.
func kRows(ks ...int64) [][]history.Value {
	out := [][]history.Value{}
	for _, k := range ks {
		out = append(out, []history.Value{history.Int64Value(k), history.Int64Value(10 * k)})
	}
	return out
}

// A page in the order of a key can stop at the limit of its scan before
// page_size rows: it gives the first rows of WHERE after its boundary, the
// rows nearest to it for a read back, and a token in its direction. The
// check takes such a page, and a page with no row and a token. A page with
// fewer rows and no token, and a page that leaves out a row next to its
// boundary, still disagree. The token of a page that stopped resumes past
// its last row, at a place that the rows do not show: a read of it can pass
// over rows of WHERE after that row, and a read back from the token back of
// a page with no row can give them.
func TestAPageThatStopsAtTheLimitOfItsScanGivesTheFirstRowsOfItsRange(t *testing.T) {
	const sql = "SELECT k, v FROM t WHERE v >= 0 ORDER BY k"
	ps := pagedRows(t, sql)
	key := func(k int64) []history.Value { return []history.Value{history.Int64Value(k)} }
	forward := func(k int64, place boundPlace) *pageBoundary {
		return &pageBoundary{SQL: sql, Key: key(k), Place: place}
	}
	back := func(k int64, place boundPlace) *pageBoundary {
		return &pageBoundary{SQL: sql, Key: key(k), IsPrev: true, Place: place}
	}
	// backFrom is the token back of a page with no row that read from a
	// place at or past k.
	backFrom := func(k int64) *pageBoundary {
		return &pageBoundary{SQL: sql, Key: key(k), IsPrev: true, Inclusive: true, Place: placeAtOrBefore}
	}
	for _, c := range []struct {
		name       string
		b          *pageBoundary
		size       uint32
		rows       [][]history.Value
		next, prev string
		agree      bool
	}{
		{"a full first page", nil, 3, kRows(1, 2, 3), "n", "", true},
		{"a first page that stopped", nil, 3, kRows(1), "n", "", true},
		{"a first page with no row that stopped", nil, 3, kRows(), "n", "", true},
		{"a first page with fewer rows and no token", nil, 3, kRows(1), "", "", false},
		{"a first page that leaves out the first row", nil, 3, kRows(2), "n", "", false},
		{"a page at a boundary that stopped", forward(1, placeAt), 3, kRows(2), "n", "p", true},
		{"a page at a boundary that passes over a row", forward(1, placeAt), 3, kRows(3, 4), "n", "p", false},
		{"a page past a boundary that passes over a row", forward(1, placeAtOrPast), 3, kRows(3, 4), "n", "p", true},
		{"a full page past a boundary that passes over a row", forward(1, placeAtOrPast), 3, kRows(3, 4, 5), "n", "p", true},
		{"a full page past a boundary with no token before a row", forward(1, placeAtOrPast), 3, kRows(3, 4, 5), "", "p", false},
		{"a last page past a boundary", forward(1, placeAtOrPast), 3, kRows(5, 6), "", "p", true},
		{"a page past a boundary with no row and no token", forward(1, placeAtOrPast), 3, kRows(), "", "p", true},
		{"a page at a boundary with no row and no token", forward(1, placeAt), 3, kRows(), "", "p", false},
		{"a page back that stopped", back(5, placeAt), 3, kRows(4), "n", "p", true},
		{"a page back that leaves out the row next to its boundary", back(5, placeAt), 3, kRows(3), "n", "p", false},
		{"a page back with fewer rows and no token", back(5, placeAt), 3, kRows(4), "n", "", false},
		{"a page back from a place at or after its key", backFrom(2), 2, kRows(3, 4), "n", "p", true},
		{"a page back with no row from an unknown place", &pageBoundary{SQL: sql, IsPrev: true, Inclusive: true, Place: placeUnknown}, 2, kRows(), "n", "", true},
		{"a page back from a place at or after its key that ends before it", backFrom(2), 2, kRows(1), "n", "", false},
	} {
		step := history.Step{SQL: sql, PageSize: c.size, PageDir: history.PageForward}
		if c.b != nil {
			step.PageToken = "t"
			if c.b.IsPrev {
				step.PageDir = history.PageBackward
			}
		}
		got := history.StepResult{Rows: c.rows, NextPageToken: c.next, PrevPageToken: c.prev}
		mismatch, err := matchPageResult(ps, step, got, history.MethodQuery, c.b, map[string]pageBoundary{})
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if (mismatch == "") != c.agree {
			t.Errorf("%s: matchPageResult = %q, want agreement %v", c.name, mismatch, c.agree)
		}
	}
}

// The token ahead of a page with fewer rows than page_size resumes at or
// past its last row, and of a page with no row at or past the boundary of
// the page. The token back of a page with no row resumes at the boundary
// of the page, which is at or before its key, back, when the boundary was
// at or past it.
func TestTheTokensOfAPageThatStoppedHaveABoundaryPastItsLastRow(t *testing.T) {
	const sql = "SELECT k, v FROM t WHERE v >= 0 ORDER BY k"
	ps := pagedRows(t, sql)
	key := func(k int64) []history.Value { return []history.Value{history.Int64Value(k)} }
	for _, c := range []struct {
		name       string
		b          *pageBoundary
		rows       [][]history.Value
		next, prev pageBoundary
	}{
		{"a full page", &pageBoundary{Key: key(1)}, kRows(2, 3), pageBoundary{Key: key(3)}, pageBoundary{Key: key(2), IsPrev: true}},
		{"a page that stopped", &pageBoundary{Key: key(1)}, kRows(2), pageBoundary{Key: key(2), Place: placeAtOrPast}, pageBoundary{Key: key(2), IsPrev: true}},
		{"a page with no row", &pageBoundary{Key: key(1)}, kRows(), pageBoundary{Key: key(1), Place: placeAtOrPast}, pageBoundary{Key: key(1), IsPrev: true, Inclusive: true}},
		{"a page with no row past a boundary", &pageBoundary{Key: key(1), Place: placeAtOrPast}, kRows(), pageBoundary{Key: key(1), Place: placeAtOrPast}, pageBoundary{Key: key(1), IsPrev: true, Inclusive: true, Place: placeAtOrBefore}},
		{"a page with no row past the start", &pageBoundary{Place: placeAtOrPast}, kRows(), pageBoundary{Place: placeAtOrPast}, pageBoundary{IsPrev: true, Inclusive: true, Place: placeUnknown}},
	} {
		step := history.Step{SQL: sql, PageSize: 2, PageToken: "t"}
		bounds := map[string]pageBoundary{}
		if mismatch, err := matchPageResult(ps, step, history.StepResult{Rows: c.rows, NextPageToken: "n", PrevPageToken: "p"}, history.MethodQuery, c.b, bounds); err != nil || mismatch != "" {
			t.Fatalf("%s: matchPageResult = %q, %v", c.name, mismatch, err)
		}
		c.next.SQL, c.prev.SQL = sql, sql
		for tok, want := range map[string]pageBoundary{"n": c.next, "p": c.prev} {
			if got := bounds[tok]; history.RowText(got.Key) != history.RowText(want.Key) || got.IsPrev != want.IsPrev || got.Inclusive != want.Inclusive || got.Place != want.Place {
				t.Errorf("%s: the boundary of %s is %+v, want %+v", c.name, tok, got, want)
			}
		}
	}
}

// A page of a chain of Query pages that reads from the token of a page that
// stopped at the limit of its scan reads from a place past the last row of
// that page. When it gives no row, its prev_page_token resumes at that
// place, so a page back from it can give a row after the last row of the
// page that stopped: a row that another worker wrote between the pages.
func TestAChainOfPagesTakesARowBackPastAPageThatStopped(t *testing.T) {
	const sql = "SELECT k, v FROM t WHERE v >= 0 ORDER BY k"
	tbl := catalog.NewTable(10)
	k, err := tbl.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	m := txmodel.NewModel()
	m.SetVersionHistory("t", []*txmodel.TableVersion{{LSN: 1, Table: tbl, Rows: kRows(1, 2)}})
	pages := []struct {
		token, dir string
		rows       [][]history.Value
		next, prev string
	}{
		{"", history.PageForward, kRows(1), "n1", ""},
		{"n1", history.PageForward, kRows(), "", "p2"},
		{"p2", history.PageBackward, kRows(2), "n3", ""},
	}
	c := &TxChecker{model: m, idem: idempotency.NewTracker(len(pages)), probes: probecheck.NewChecker(len(pages))}
	stmts := c.probes.Statements()
	for i, p := range pages {
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		c.ops = append(c.ops, history.Op{
			ID: i, Outcome: history.OK, Invoked: 2 * i, Ended: 2*i + 1,
			Request: &history.Request{Body: history.QueryRequest{PageChain: opt.Some(1), Step: history.Step{SQL: sql, PageSize: 2, PageToken: p.token, PageDir: p.dir}}},
			Response: &history.Response{Results: []history.StepResult{{
				Columns: []history.Column{{Name: "k"}, {Name: "v"}}, Rows: p.rows, NextPageToken: p.next, PrevPageToken: p.prev,
			}}},
		})
		stmts[i] = []syntax.Statement{parsed.Statement}
	}
	tablecheck.CheckPageChains(c.historyIndex(), c.modelView(), &c.findings)
	if len(c.Violations()) != 0 {
		t.Fatalf("violations = %v, want none", c.Violations())
	}
}

// A walk of the pages of one Transaction reads one state. A page that
// stopped at the limit of its scan with no row does not tell where it
// stopped, so the reads of the walk fit the state before a commit that
// ended before the walk began, and the state after it. The walk gives the
// rows of the read at the state after the commit, and the check passes it.
// A walk that misses a row at each state of its window is a violation.
func TestAWalkWithAPageThatStoppedWithNoRowReadsAStateOfItsWindow(t *testing.T) {
	const sql = "SELECT k, v FROM t WHERE v >= 0 ORDER BY k"
	tbl := catalog.NewTable(10)
	k, err := tbl.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	// The commit at LSN 2 takes the row k = 1 out of WHERE.
	excluded := append([][]history.Value{{history.Int64Value(1), history.Int64Value(-10)}}, kRows(2, 3)...)
	type page struct {
		token, dir string
		rows       [][]history.Value
		next, prev string
	}
	for _, c := range []struct {
		name       string
		second     [][]history.Value
		violations []string
	}{
		{name: "the rows of the later state", second: kRows(2, 3)},
		{name: "a missing row", second: kRows(3), violations: []string{"forward pagination", "backward pagination"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			pages := []page{
				{"", history.PageForward, kRows(), "n1", ""},
				{"n1", history.PageForward, c.second, "", "p2"},
				{"p2", history.PageBackward, kRows(), "n3", "p3"},
				{"p3", history.PageBackward, kRows(), "n4", ""},
			}
			walk := history.Op{
				ID: 2, Outcome: history.OK, Invoked: 3, Ended: 6,
				Request:  &history.Request{Body: history.TransactionRequest{ReadOnly: true}},
				Response: &history.Response{},
			}
			for _, p := range pages {
				*walk.Request = replaceSteps(*walk.Request, append(walk.Request.Steps(), history.Step{SQL: sql, PageSize: 2, PageToken: p.token, PageDir: p.dir}))
				walk.Response.Results = append(walk.Response.Results, history.StepResult{
					MatchedCount: uint64(len(p.rows)), Columns: []history.Column{{Name: "k"}, {Name: "v"}}, Rows: p.rows, NextPageToken: p.next, PrevPageToken: p.prev,
				})
			}
			write := func(id, invoked, ended int, sql string) history.Op {
				return history.Op{
					ID: id, Outcome: history.OK, Invoked: invoked, Ended: ended,
					Request:  &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}},
					Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}},
				}
			}
			ops := []history.Op{
				write(0, 0, 1, "INSERT INTO t (k, v) VALUES (1, 10), (2, 20), (3, 30)"),
				write(1, 2, 4, "UPDATE t SET v = -10 WHERE k = 1"),
				walk,
			}
			var stmts [][]syntax.Statement
			for _, op := range ops {
				var s []syntax.Statement
				for _, st := range op.Request.Steps() {
					p, err := syntax.Parse(st.SQL)
					if err != nil {
						t.Fatal(err)
					}
					s = append(s, p.Statement)
				}
				stmts = append(stmts, s)
			}
			m := txmodel.NewModel()
			m.SetVersionHistory("t", []*txmodel.TableVersion{{LSN: 1, Table: tbl, Rows: kRows(1, 2, 3)}, {LSN: 2, Table: tbl, Rows: excluded}})
			idem := idempotency.NewTracker(3)
			idem.Index().Group = []int{-1, -1, -1}
			idem.SetCommitted(0, []logentry.LSN{1})
			idem.SetCommitted(1, []logentry.LSN{2})
			idem.SetCommitOp(1, 0)
			idem.SetCommitOp(2, 1)
			idem.RecordCommit(1, opt.None[time.Time]())
			idem.RecordCommit(2, opt.None[time.Time]())
			probes := probecheck.NewChecker(3)
			copy(probes.Statements(), stmts)
			ch := &TxChecker{ops: ops, model: m, idem: idem, probes: probes}
			ch.probes.SetTokenBounds(tablecheck.BuildTokenBounds(ch.historyIndex(), ch.modelView(), &ch.findings))
			pe := ch.probeEnv()
			if err := ch.probes.CheckReads(pe); err != nil {
				t.Fatalf("checkReads = %v, want no error", err)
			}
			if err := tablecheck.CheckSingleSnapshotPagination(tablecheck.SingleSnapshotInput{
				History:           ch.historyIndex(),
				Idempotency:       ch.idem.Index(),
				Model:             ch.modelView(),
				MatchedLSN:        ch.probes.MatchedLSN(),
				MatchedSharedSnap: matchedSharedSnapMap(&ch.probes, len(ch.ops)),
				SharedLinearizeAt: ch.shared.SharedLinearizeAt,
				BeforeMetaAt:      ch.shared.BeforeMetaAt,
				MatchWalk: func(i int, hasSnap bool, done []int, accept acceptState) (sharedSnap, bool, error) {
					return ch.probes.MatchWalk(pe, i, hasSnap, done, accept)
				},
			}, &ch.findings); err != nil {
				t.Fatalf("checkSingleSnapshotPagination = %v, want no error", err)
			}
			if len(ch.Violations()) != len(c.violations) {
				t.Fatalf("violations = %v, want %d of TX-3", ch.Violations(), len(c.violations))
			}
			for n, v := range ch.Violations() {
				if v.Invariant != "TX-3" || !strings.Contains(v.Message, c.violations[n]) {
					t.Errorf("violation %d = %v, want TX-3 on the %s", n, v, c.violations[n])
				}
			}
		})
	}
}

// The walk of a Transaction that committed reads the state before its
// commit, in the order of the commits. Its window can hold other states
// with the rows of its walk, but those do not count. The commits at LSN 2
// and 3 take the row k = 1 out of WHERE and put it back, and the
// Transaction commits at LSN 4. A walk with a page that stopped with no row
// fits the states at LSN 1 to 3. A walk that gives the rows of the state at
// LSN 2 is a violation, and a walk that gives those of the state at LSN 3,
// which a commit at LSN 3 that keeps k = 1 out of WHERE leaves, is not.
func TestAWalkOfATransactionThatCommittedReadsTheStateBeforeItsCommit(t *testing.T) {
	const sql = "SELECT k, v FROM t WHERE v >= 0 ORDER BY k"
	tbl := catalog.NewTable(10)
	k, err := tbl.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	withK1 := func(v int64) [][]history.Value {
		return append([][]history.Value{{history.Int64Value(1), history.Int64Value(v)}}, kRows(2, 3)...)
	}
	type page struct {
		token, dir string
		rows       [][]history.Value
		next, prev string
	}
	pages := []page{
		{"", history.PageForward, kRows(), "n1", ""},
		{"n1", history.PageForward, kRows(2, 3), "", "p2"},
		{"p2", history.PageBackward, kRows(), "n3", "p3"},
		{"p3", history.PageBackward, kRows(), "n4", ""},
	}
	for _, c := range []struct {
		name       string
		third      string
		rows3      [][]history.Value
		violations []string
	}{
		{name: "the rows of a state before the state before the commit", third: "UPDATE t SET v = 10 WHERE k = 1", rows3: withK1(10), violations: []string{"forward pagination", "backward pagination"}},
		{name: "the rows of the state before the commit", third: "UPDATE t SET v = -20 WHERE k = 1", rows3: withK1(-20)},
	} {
		t.Run(c.name, func(t *testing.T) {
			const write = "INSERT INTO t (k, v) VALUES (9, 90)"
			walk := history.Op{
				ID: 3, Outcome: history.OK, Invoked: 3, Ended: 8,
				Request:  &history.Request{Body: history.TransactionRequest{}},
				Response: &history.Response{},
			}
			for _, p := range pages {
				*walk.Request = replaceSteps(*walk.Request, append(walk.Request.Steps(), history.Step{SQL: sql, PageSize: 2, PageToken: p.token, PageDir: p.dir}))
				walk.Response.Results = append(walk.Response.Results, history.StepResult{
					MatchedCount: uint64(len(p.rows)), Columns: []history.Column{{Name: "k"}, {Name: "v"}}, Rows: p.rows, NextPageToken: p.next, PrevPageToken: p.prev,
				})
			}
			*walk.Request = replaceSteps(*walk.Request, append(walk.Request.Steps(), history.Step{SQL: write}))
			walk.Response.Results = append(walk.Response.Results, history.StepResult{ChangedCount: 1})
			writeOp := func(id, invoked, ended int, sql string) history.Op {
				return history.Op{
					ID: id, Outcome: history.OK, Invoked: invoked, Ended: ended,
					Request:  &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}},
					Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}},
				}
			}
			ops := []history.Op{
				writeOp(0, 0, 1, "INSERT INTO t (k, v) VALUES (1, 10), (2, 20), (3, 30)"),
				writeOp(1, 2, 4, "UPDATE t SET v = -10 WHERE k = 1"),
				writeOp(2, 5, 6, c.third),
				walk,
			}
			var stmts [][]syntax.Statement
			for _, op := range ops {
				var s []syntax.Statement
				for _, st := range op.Request.Steps() {
					p, err := syntax.Parse(st.SQL)
					if err != nil {
						t.Fatal(err)
					}
					s = append(s, p.Statement)
				}
				stmts = append(stmts, s)
			}
			m := txmodel.NewModel()
			m.SetVersionHistory("t", []*txmodel.TableVersion{
				{LSN: 1, Table: tbl, Rows: kRows(1, 2, 3)},
				{LSN: 2, Table: tbl, Rows: withK1(-10)},
				{LSN: 3, Table: tbl, Rows: c.rows3},
			})
			idem := idempotency.NewTracker(4)
			idem.Index().Group = []int{-1, -1, -1, -1}
			for opIdx, lsn := range []logentry.LSN{1, 2, 3, 4} {
				idem.RecordCommit(lsn, opt.None[time.Time]())
				idem.SetCommitOp(lsn, opIdx)
				idem.SetCommitted(opIdx, []logentry.LSN{lsn})
			}
			probes := probecheck.NewChecker(4)
			copy(probes.Statements(), stmts)
			ch := &TxChecker{ops: ops, model: m, idem: idem, probes: probes}
			ch.probes.SetTokenBounds(tablecheck.BuildTokenBounds(ch.historyIndex(), ch.modelView(), &ch.findings))
			pe := ch.probeEnv()
			if err := ch.probes.CheckReads(pe); err != nil {
				t.Fatalf("checkReads = %v, want no error", err)
			}
			if len(ch.Violations()) != 0 {
				t.Fatalf("checkReads violations = %v, want none", ch.Violations())
			}
			if err := tablecheck.CheckSingleSnapshotPagination(tablecheck.SingleSnapshotInput{
				History:           ch.historyIndex(),
				Idempotency:       ch.idem.Index(),
				Model:             ch.modelView(),
				MatchedLSN:        ch.probes.MatchedLSN(),
				MatchedSharedSnap: matchedSharedSnapMap(&ch.probes, len(ch.ops)),
				SharedLinearizeAt: ch.shared.SharedLinearizeAt,
				BeforeMetaAt:      ch.shared.BeforeMetaAt,
				MatchWalk: func(i int, hasSnap bool, done []int, accept acceptState) (sharedSnap, bool, error) {
					return ch.probes.MatchWalk(pe, i, hasSnap, done, accept)
				},
			}, &ch.findings); err != nil {
				t.Fatalf("checkSingleSnapshotPagination = %v, want no error", err)
			}
			if len(ch.Violations()) != len(c.violations) {
				t.Fatalf("violations = %v, want %d of TX-3", ch.Violations(), len(c.violations))
			}
			for n, v := range ch.Violations() {
				if v.Invariant != "TX-3" || !strings.Contains(v.Message, c.violations[n]) || !strings.Contains(v.Message, "at LSN 3") {
					t.Errorf("violation %d = %v, want TX-3 on the %s at LSN 3", n, v, c.violations[n])
				}
			}
		})
	}
}

// A send of a key that failed with TX_CONFLICT made no commit, though the
// commit of its key, which a retry made at LSN 3, is also a commit of its
// marker. Its walk reads a state of its window. The commit at LSN 2 takes
// the row k = 1 out of WHERE while the failed send walks, and its walk, with
// a page that stopped with no row, gives the rows of the state at LSN 2. The
// check passes it, and reports a walk that misses a row at each state of
// its window.
func TestAWalkOfASendOfAKeyThatFailedReadsAStateOfItsWindow(t *testing.T) {
	const sql = "SELECT k, v FROM t WHERE v >= 0 ORDER BY k"
	const marker = "INSERT INTO marker (id) VALUES ($p1)"
	tbl := catalog.NewTable(10)
	k, err := tbl.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	excluded := append([][]history.Value{{history.Int64Value(1), history.Int64Value(-10)}}, kRows(2, 3)...)
	type page struct {
		token, dir string
		rows       [][]history.Value
		next, prev string
	}
	send := func(id, invoked, ended int, outcome history.Outcome, second [][]history.Value) history.Op {
		pages := []page{
			{"", history.PageForward, kRows(), "n1", ""},
			{"n1", history.PageForward, second, "", "p2"},
			{"p2", history.PageBackward, kRows(), "n3", "p3"},
			{"p3", history.PageBackward, kRows(), "n4", ""},
		}
		op := history.Op{
			ID: id, Outcome: outcome, Invoked: invoked, Ended: ended,
			Request:  &history.Request{Body: history.TransactionRequest{Key: opt.Some("key")}},
			Response: &history.Response{},
		}
		if outcome != history.OK {
			op.Reason = reasons.TxConflict.Reason()
		}
		for _, p := range pages {
			*op.Request = replaceSteps(*op.Request, append(op.Request.Steps(), history.Step{SQL: sql, PageSize: 2, PageToken: p.token, PageDir: p.dir}))
			op.Response.Results = append(op.Response.Results, history.StepResult{
				MatchedCount: uint64(len(p.rows)), Columns: []history.Column{{Name: "k"}, {Name: "v"}}, Rows: p.rows, NextPageToken: p.next, PrevPageToken: p.prev,
			})
		}
		*op.Request = replaceSteps(*op.Request, append(op.Request.Steps(), history.Step{SQL: marker, Params: []history.Value{history.Int64Value(7)}}))
		op.Response.Results = append(op.Response.Results, history.StepResult{ChangedCount: 1})
		return op
	}
	for _, c := range []struct {
		name       string
		second     [][]history.Value
		violations []string
	}{
		{name: "the rows of a later state", second: kRows(2, 3)},
		{name: "a missing row", second: kRows(3), violations: []string{"forward pagination", "backward pagination"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			write := func(id, invoked, ended int, sql string) history.Op {
				return history.Op{
					ID: id, Outcome: history.OK, Invoked: invoked, Ended: ended,
					Request:  &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}},
					Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}},
				}
			}
			ops := []history.Op{
				write(0, 0, 1, "INSERT INTO t (k, v) VALUES (1, 10), (2, 20), (3, 30)"),
				write(1, 2, 4, "UPDATE t SET v = -10 WHERE k = 1"),
				send(2, 3, 6, history.Fail, c.second),
				send(3, 7, 9, history.OK, kRows(2, 3)),
			}
			var stmts [][]syntax.Statement
			for _, op := range ops {
				var s []syntax.Statement
				for _, st := range op.Request.Steps() {
					p, err := syntax.Parse(st.SQL)
					if err != nil {
						t.Fatal(err)
					}
					s = append(s, p.Statement)
				}
				stmts = append(stmts, s)
			}
			m := txmodel.NewModel()
			m.SetVersionHistory("t", []*txmodel.TableVersion{{LSN: 1, Table: tbl, Rows: kRows(1, 2, 3)}, {LSN: 2, Table: tbl, Rows: excluded}})
			idem := idempotency.NewTracker(4)
			idem.Index().Group = []int{-1, -1, 0, 0}
			idem.Index().Groups = []keyGroup{{Key: "key", Ops: []int{2, 3}, Marker: 7, RecordCommits: 1}}
			idem.Index().Marker = []int64{0, 0, 7, 7}
			idem.SetCommitted(0, []logentry.LSN{1})
			idem.SetCommitted(1, []logentry.LSN{2})
			idem.SetCommitted(2, []logentry.LSN{3})
			idem.SetCommitted(3, []logentry.LSN{3})
			for opIdx, lsn := range []logentry.LSN{1, 2, 3} {
				idem.RecordCommit(lsn, opt.None[time.Time]())
				idem.SetCommitOp(lsn, opIdx)
			}
			probes := probecheck.NewChecker(4)
			copy(probes.Statements(), stmts)
			ch := &TxChecker{ops: ops, model: m, idem: idem, probes: probes}
			ch.probes.SetTokenBounds(tablecheck.BuildTokenBounds(ch.historyIndex(), ch.modelView(), &ch.findings))
			pe := ch.probeEnv()
			if err := ch.probes.CheckReads(pe); err != nil {
				t.Fatalf("checkReads = %v, want no error", err)
			}
			if len(ch.Violations()) != 0 {
				t.Fatalf("checkReads violations = %v, want none", ch.Violations())
			}
			if got := ch.probes.MatchedLSN()[2]; got != 1 {
				t.Fatalf("checkReads matched the failed send at LSN %d, want 1", got)
			}
			if err := tablecheck.CheckSingleSnapshotPagination(tablecheck.SingleSnapshotInput{
				History:           ch.historyIndex(),
				Idempotency:       ch.idem.Index(),
				Model:             ch.modelView(),
				MatchedLSN:        ch.probes.MatchedLSN(),
				MatchedSharedSnap: matchedSharedSnapMap(&ch.probes, len(ch.ops)),
				SharedLinearizeAt: ch.shared.SharedLinearizeAt,
				BeforeMetaAt:      ch.shared.BeforeMetaAt,
				MatchWalk: func(i int, hasSnap bool, done []int, accept acceptState) (sharedSnap, bool, error) {
					return ch.probes.MatchWalk(pe, i, hasSnap, done, accept)
				},
			}, &ch.findings); err != nil {
				t.Fatalf("checkSingleSnapshotPagination = %v, want no error", err)
			}
			if len(ch.Violations()) != len(c.violations) {
				t.Fatalf("violations = %v, want %d of TX-3", ch.Violations(), len(c.violations))
			}
			for n, v := range ch.Violations() {
				if v.Invariant != "TX-3" || !strings.Contains(v.Message, c.violations[n]) || !strings.Contains(v.Message, "operation 2 ") {
					t.Errorf("violation %d = %v, want TX-3 on the %s of operation 2", n, v, c.violations[n])
				}
			}
		})
	}
}

// A commit on a Data Shard that ran across RENAME TO of a SHARED table, on a
// Shard 0 state before the rename, reads the rows that the table has there
// under its old name. The SHARED table s has the ID 20 and its rows at LSN
// 1, Meta renames it to s2 at LSN 2, and a batch with a tenant ID commits at
// LSN 3 with its statement in the names after the rename (boundSteps) and
// the Shard 0 state at LSN 1 (sharedLinearize). The check passes the right
// pages and reports the pages that miss a row.
func TestAWalkAcrossARenameOfASharedTableReadsItsRowsByItsID(t *testing.T) {
	const sent = "SELECT k, v FROM s ORDER BY k"
	shared := catalog.NewTable(20)
	k, err := shared.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shared.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := shared.SetPrimaryKey("s_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	shared.Shared = true
	rows := kRows(1, 2, 3)
	for _, c := range []struct {
		name       string
		second     [][]history.Value
		violations int
	}{
		{name: "right", second: kRows(3)},
		{name: "missing row", second: kRows(), violations: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			op := history.Op{
				ID: 0, Outcome: history.OK, Invoked: 0, Ended: 1,
				Request: &history.Request{Tenant: opt.Some("ta"), Body: history.ExecuteTxRequest{Steps: []history.Step{
					{SQL: sent, PageSize: 2},
					{SQL: sent, PageSize: 2, PageToken: "next"},
				}}},
				Response: &history.Response{Results: []history.StepResult{
					{Rows: kRows(1, 2), NextPageToken: "next"},
					{Rows: c.second, PrevPageToken: "prev"},
				}},
			}
			var stmts []syntax.Statement
			for _, s := range op.Request.Steps() {
				p, err := syntax.Parse(s.SQL)
				if err != nil {
					t.Fatal(err)
				}
				stmts = append(stmts, p.Statement)
			}
			m := txmodel.NewModel()
			m.SetVersionHistory("s", []*txmodel.TableVersion{{LSN: 1, Table: shared, Rows: rows}, {LSN: 2}})
			m.SetVersionHistory("s2", []*txmodel.TableVersion{{LSN: 2, Table: shared, Rows: rows}})
			const bound = `SELECT "k", "v" FROM "s2" ORDER BY "k"`
			idem := idempotency.NewTracker(1)
			idem.Index().Group = []int{-1}
			idem.SetCommitted(0, []logentry.LSN{3})
			for _, lsn := range []logentry.LSN{1, 2, 3} {
				idem.RecordCommit(lsn, opt.None[time.Time]())
			}
			idem.SetBoundSteps(3, []history.Step{{SQL: bound}, {SQL: bound}})
			probes := probecheck.NewChecker(1)
			probes.Statements()[0] = stmts
			ch := &TxChecker{
				ops:    []history.Op{op},
				model:  m,
				idem:   idem,
				probes: probes,
				shared: sharedcheck.NewTrackerFrom(sharedcheck.Seed{
					SharedLinearize: map[logentry.LSN]logentry.LSN{3: 1},
				}),
			}
			if err := tablecheck.CheckSingleSnapshotPagination(tablecheck.SingleSnapshotInput{
				History:           ch.historyIndex(),
				Idempotency:       ch.idem.Index(),
				Model:             ch.modelView(),
				MatchedLSN:        map[int]logentry.LSN{},
				MatchedSharedSnap: map[int]sharedSnap{},
				SharedLinearizeAt: ch.shared.SharedLinearizeAt,
				BeforeMetaAt:      ch.shared.BeforeMetaAt,
			}, &ch.findings); err != nil {
				t.Fatalf("checkSingleSnapshotPagination = %v, want no error", err)
			}
			if len(ch.Violations()) != c.violations || c.violations == 1 && (ch.Violations()[0].Invariant != "TX-3" || !strings.Contains(ch.Violations()[0].Message, "forward pagination")) {
				t.Fatalf("violations = %v, want %d of TX-3 on the forward pages", ch.Violations(), c.violations)
			}
		})
	}
}

// A read with a tenant ID of a SHARED table can match a pair of states: the
// definitions at a Meta LSN, and a state of its Data Shard before it. A
// table that is not SHARED is found at the Data Shard state by its ID. The
// table t has the ID 30 and its rows at LSN 1, and Meta renames it to t2 at
// LSN 2: the read of t2 at the Meta LSN 2 and the Data Shard LSN 1 gives
// the rows. Meta drops t and creates a new table t with the ID 31 at LSN 2:
// the read of t there gives no rows of the dropped table.
func TestATenantSharedSourceFindsATableThatIsNotSharedByItsID(t *testing.T) {
	table := func(id catalog.ObjectID) *catalog.Table {
		tb := catalog.NewTable(id)
		k, err := tb.AddColumn("k", types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tb.AddColumn("v", types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
		if err := tb.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
			t.Fatal(err)
		}
		return tb
	}
	old, created := table(30), table(31)
	rows := kRows(1, 2, 3)
	for _, c := range []struct {
		name     string
		versions map[string][]*txmodel.TableVersion
		read     string
		want     int
	}{
		{
			name: "RENAME TO",
			versions: map[string][]*txmodel.TableVersion{
				"t":  {{LSN: 1, Table: old, Rows: rows}, {LSN: 2}},
				"t2": {{LSN: 2, Table: old, Rows: rows}},
			},
			read: "t2",
			want: 3,
		},
		{
			name: "DROP TABLE and CREATE TABLE",
			versions: map[string][]*txmodel.TableVersion{
				"t": {{LSN: 1, Table: old, Rows: rows}, {LSN: 2, Table: created}},
			},
			read: "t",
			want: 0,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := txmodel.NewModel()
			for name, vs := range c.versions {
				m.SetVersionHistory(name, vs)
			}
			tb, got, err := checkcore.TenantSharedSource(m.View(tablecheck.MatchPageResult), 2, 1, 1, "ta")(c.read)
			if err != nil {
				t.Fatalf("source(%q) = %v, want no error", c.read, err)
			}
			if tb != c.versions[c.read][len(c.versions[c.read])-1].Table || len(got) != c.want {
				t.Fatalf("source(%q) = table ID %d, %d rows, want the table at LSN 2 and %d rows", c.read, tb.ID, len(got), c.want)
			}
		})
	}
}

// madeCommit gives a send the commit that it made: the commit of an
// operation without a key, the one commit of a key to the send that ran and
// committed, and a commit of a key that committed more than once to the
// send that the match of the sends gives it. A send of a key that failed,
// or that the history does not give a commit, made none.
func TestMadeCommitGivesASendOnlyTheCommitThatItMade(t *testing.T) {
	const marker = "INSERT INTO marker (id) VALUES ($p1)"
	p, err := syntax.Parse(marker)
	if err != nil {
		t.Fatal(err)
	}
	send := func(outcome history.Outcome) history.Op {
		return history.Op{Outcome: outcome, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("key"), Steps: []history.Step{{SQL: marker, Params: []history.Value{history.Int64Value(7)}}}}}}
	}
	type want struct {
		lsn  logentry.LSN
		made bool
	}
	for _, c := range []struct {
		name     string
		outcomes []history.Outcome
		keyed    bool
		at       []logentry.LSN
		assigned map[logentry.LSN]int
		want     []want
	}{
		{name: "no key", outcomes: []history.Outcome{history.OK}, at: []logentry.LSN{3}, want: []want{{3, true}}},
		{name: "no commit", outcomes: []history.Outcome{history.OK}, want: []want{{0, false}}},
		{name: "a failed send and its retry", outcomes: []history.Outcome{history.Fail, history.OK}, keyed: true, at: []logentry.LSN{3}, want: []want{{3, false}, {3, true}}},
		{name: "two sends of unknown outcome", outcomes: []history.Outcome{history.Unknown, history.Unknown}, keyed: true, at: []logentry.LSN{3}, want: []want{{3, false}, {3, false}}},
		{name: "two commits matched to the sends", outcomes: []history.Outcome{history.OK, history.OK}, keyed: true, at: []logentry.LSN{3, 5}, assigned: map[logentry.LSN]int{3: 1, 5: 0}, want: []want{{5, true}, {3, true}}},
		{name: "two commits that the match does not give", outcomes: []history.Outcome{history.OK, history.OK}, keyed: true, at: []logentry.LSN{3, 5}, want: []want{{0, false}, {0, false}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			idem := idempotency.NewTracker(len(c.outcomes))
			probes := probecheck.NewChecker(len(c.outcomes))
			ch := &TxChecker{idem: idem, probes: probes}
			var sends []int
			for i, o := range c.outcomes {
				ch.ops = append(ch.ops, send(o))
				ch.probes.Statements()[i] = []syntax.Statement{p.Statement}
				ch.idem.Index().Marker[i] = 7
				ch.idem.Index().Group = append(ch.idem.Index().Group, -1)
				if c.keyed {
					ch.idem.Index().Group[i] = 0
				}
				if len(c.at) > 0 {
					ch.idem.SetCommitted(i, c.at)
				}
				sends = append(sends, i)
			}
			if c.keyed {
				ch.idem.Index().Groups = []keyGroup{{Key: "key", Ops: sends, Marker: 7, RecordCommits: len(c.at)}}
			}
			for lsn, i := range c.assigned {
				ch.idem.SetCommitOp(lsn, i)
				ch.idem.SetMultiAssigned(lsn)
			}
			for i, w := range c.want {
				if lsn, made := ch.historyIndex().MadeCommit(ch.idem.Index(), i); made != w.made || made && lsn != w.lsn {
					t.Errorf("madeCommit(%d) = %d, %t, want %d, %t", i, lsn, made, w.lsn, w.made)
				}
			}
		})
	}
}
