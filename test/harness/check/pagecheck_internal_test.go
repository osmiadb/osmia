package check

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"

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
			ID: 0,
			Request: &history.Request{
				Method: history.MethodQuery,
				Steps:  []history.Step{{SQL: "SELECT k FROM t0 ORDER BY k", PageSize: 2, PageToken: PageTokenMarker}},
			},
			Outcome: history.Fail,
			Reason:  reasons.InvalidValue.Reason(),
			Error:   "invalid_argument: invalid page_token",
		},
		{
			ID: 1,
			Request: &history.Request{
				Method: history.MethodQuery,
				Steps:  []history.Step{{SQL: "SELECT k FROM t0 ORDER BY k", PageSize: 2}},
			},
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
	leakedErrOps[0].Error = "invalid_argument: bad token " + PageTokenMarker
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
// checks the pages of a batch that committed at LSN 3 after RENAME TO or
// RENAME COLUMN at LSN 2. When checkReads matched the reads of the batch at
// LSN 1, before the rename, the check runs the statement as the batch sent
// it. When no read matched, the check runs the statement in the names of the
// state before the commit (boundSteps). The check passes the right pages and
// reports the pages that miss a row.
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
		versions map[string][]*tableVersion
		bound    string
	}{
		{
			name: "RENAME TO",
			versions: map[string][]*tableVersion{
				"t":  {{lsn: 1, table: before, rows: rows}, {lsn: 2}},
				"t2": {{lsn: 2, table: before, rows: rows}},
			},
			bound: `SELECT "k", "v" FROM "t2" ORDER BY "k"`,
		},
		{
			name: "RENAME COLUMN",
			versions: map[string][]*tableVersion{
				"t": {{lsn: 1, table: before, rows: rows}, {lsn: 2, table: renamedColumn, rows: rows}},
			},
			bound: `SELECT "k", "m" AS "v" FROM "t" ORDER BY "k"`,
		},
	}
	row := func(k, v int64) []history.Value { return []history.Value{history.Int64Value(k), history.Int64Value(v)} }
	pages := map[string][][]history.Value{
		"right":       {row(3, 30)},
		"missing row": {},
	}
	for _, r := range renames {
		for _, matched := range []bool{true, false} {
			for _, second := range []string{"right", "missing row"} {
				name := r.name + "/commit snapshot/" + second
				if matched {
					name = r.name + "/matched snapshot/" + second
				}
				t.Run(name, func(t *testing.T) {
					op := history.Op{
						ID: 0, Outcome: history.OK, Invoked: 0, Ended: 1,
						Request: &history.Request{Method: history.MethodExecuteTx, Steps: []history.Step{
							{SQL: sent, PageSize: 2},
							{SQL: sent, PageSize: 2, PageToken: "next"},
						}},
						Response: &history.Response{Results: []history.StepResult{
							{Rows: [][]history.Value{row(1, 10), row(2, 20)}, NextPageToken: "next"},
							{Rows: pages[second], PrevPageToken: "prev"},
						}},
					}
					var stmts []syntax.Statement
					for _, s := range op.Request.Steps {
						p, err := syntax.Parse(s.SQL)
						if err != nil {
							t.Fatal(err)
						}
						stmts = append(stmts, p.Statement)
					}
					m := newTxModel()
					m.versions = r.versions
					c := &TxChecker{
						ops: []history.Op{op}, statements: [][]syntax.Statement{stmts}, model: m,
						refused: map[int]bool{}, group: []int{-1},
						committed:         map[int][]logentry.LSN{0: {3}},
						lsns:              []logentry.LSN{1, 2, 3},
						matchedLSN:        map[int]logentry.LSN{},
						matchedSharedSnap: map[int]sharedSnap{},
						boundSteps:        map[logentry.LSN][]history.Step{3: {{SQL: r.bound}, {SQL: r.bound}}},
						scenes:            Scenes{},
					}
					if matched {
						c.matchedLSN[0] = 1
					}
					if err := c.checkSingleSnapshotPagination(); err != nil {
						t.Fatalf("checkSingleSnapshotPagination = %v, want no error", err)
					}
					want := 0
					if second == "missing row" {
						want = 1
					}
					if len(c.violations) != want || want == 1 && (c.violations[0].Invariant != "TX-3" || !strings.Contains(c.violations[0].Message, "forward pagination")) {
						t.Fatalf("violations = %v, want %d of TX-3 on the forward pages", c.violations, want)
					}
				})
			}
		}
	}
}
