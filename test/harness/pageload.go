package harness

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"

	"github.com/osmiadb/osmia/internal/cli"
	"github.com/osmiadb/osmia/internal/environment/clock"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// sqlCLIPageTarget selects a table and query from the finalReads history of
// life for osmia sql --page-size extraction, returning the SQL, tenant,
// expected rows in completed ORDER BY order, and a page size that yields
// multiple pages (3-5 pages) so clock advances stay well below longTTL.
type sqlCLIPageTarget struct {
	table    string
	tenant   string
	sql      string
	pageSize uint32
	wantRows []map[string]history.Value
}

// pickSQLCLIPageTarget chooses a populated table from the finalReads of life
// in h: preferring a tenant table or shared data table with >= 3 rows, and
// falling back to markerTable (which is never truncated or dropped). It
// ignores any read invalidated by a later non-failed, non-rollback write to
// the same table in life.
func pickSQLCLIPageTarget(seed Seed, plan workload.TxLoad, h []history.Event, life int) (sqlCLIPageTarget, bool) {
	ops, err := history.Ops(h)
	if err != nil {
		return sqlCLIPageTarget{}, false
	}
	byTable := map[string]history.StepResult{}
	for _, op := range ops {
		if op.Request == nil || op.Request.Life != life {
			continue
		}
		if op.Outcome != history.Fail && (op.Request.Method() != history.MethodTransaction || op.Finish != history.FinishRollback) {
			invalidateWrittenTables(byTable, op.Request.Steps())
		}
		if op.Outcome != history.OK || op.Response == nil || len(op.Response.Results) != 1 {
			continue
		}
		q, ok := op.Request.Query()
		if !ok {
			continue
		}
		tbl, ok := plainSelectAllTable(q.Step.SQL)
		if !ok {
			continue
		}
		byTable[tbl] = op.Response.Results[0]
	}

	type candidate struct {
		table  string
		tenant string
		cols   []string
		order  string
		orderC []string
	}
	tn := ""
	if len(plan.Tenants) > 0 {
		tn = plan.Tenants[int(uint64(seed)%uint64(len(plan.Tenants)))]
	}
	cands := []candidate{
		{table: plan.Tables[0], cols: []string{"k", "n", "w"}, order: "k ASC", orderC: []string{"k"}},
		{table: plan.TenantTables[0], tenant: tn, cols: []string{"k", "n", "w"}, order: "k ASC", orderC: []string{"k"}},
		{table: workload.EmTable, tenant: tn, cols: []string{"id", "w"}, order: "id ASC", orderC: []string{"id"}},
		{table: workload.NpTable, cols: []string{"id", "c", "w"}, order: "c ASC", orderC: []string{"c", "id"}},
		{table: workload.MarkerTable, cols: []string{"id"}, order: "id ASC", orderC: []string{"id"}},
	}
	if seed&1 == 1 {
		cands[0], cands[1] = cands[1], cands[0]
	}

	for _, c := range cands {
		sr, ok := byTable[c.table]
		if !ok {
			continue
		}
		colPos := make(map[string]int, len(sr.Columns))
		for idx, col := range sr.Columns {
			colPos[col.Name] = idx
		}
		gPos, hasG := colPos["g"]
		var matched [][]history.Value
		for _, row := range sr.Rows {
			if c.tenant != "" {
				if !hasG || row[gPos].String == nil || *row[gPos].String != c.tenant {
					continue
				}
			}
			matched = append(matched, row)
		}
		if len(matched) < 3 {
			continue
		}
		slices.SortFunc(matched, func(a, b []history.Value) int {
			for _, name := range c.orderC {
				pos := colPos[name]
				cmp, cerr := sqlmodel.SortOrder(a[pos], b[pos], false, false)
				if cerr == nil && cmp != 0 {
					return cmp
				}
			}
			return 0
		})
		want := make([]map[string]history.Value, len(matched))
		for i, row := range matched {
			m := make(map[string]history.Value, len(c.cols))
			for _, name := range c.cols {
				m[name] = row[colPos[name]]
			}
			want[i] = m
		}
		pageSize := uint32(max(1, (len(matched)+3)/4))
		return sqlCLIPageTarget{
			table:    c.table,
			tenant:   c.tenant,
			sql:      "SELECT " + strings.Join(c.cols, ", ") + " FROM " + c.table + " ORDER BY " + c.order,
			pageSize: pageSize,
			wantRows: want,
		}, true
	}
	return sqlCLIPageTarget{}, false
}

// runSQLCLIPagination runs non-interactive osmia sql --page-size --format json
// against addr. When ctl is non-nil, it proxies Query RPCs and advances the
// server OS clock past the 5-minute SNAPSHOT_EXPIRED limit between every page,
// verifying exit code 0, exact row equality, and no page_token leak.
func (l *serverLives) runSQLCLIPagination(ctx context.Context, lifeIdx int, addr string, ctl *control, target sqlCLIPageTarget) (pastLimit bool, vs []history.Violation, err error) {
	connectAddr := addr
	var queryRPCs atomic.Int32
	var clockAdvances atomic.Int32
	var ctlMu sync.Mutex
	var ctlErr error

	if ctl != nil {
		// Park the removal of the expired records before jumping os_clock past 5 minutes so no
		// background WAL write overlaps the forward clock jump and trips vfs.StallLimit.
		if _, err := ctl.do(controlRequest{Op: "stalled", Kind: "clock", Name: testport.IdempotencyRemovalTurn}); err != nil {
			return false, nil, fmt.Errorf("wait for idempotency removal turn stall: %w", err)
		}
		if _, err := l.setOsClock(lifeIdx, ctl, clock.Real{}.WallNow().Time().Add(time.Minute)); err != nil {
			return false, nil, fmt.Errorf("stop os_clock before osmia sql pagination: %w", err)
		}
		parsedURL, err := url.Parse("http://" + addr)
		if err != nil {
			return false, nil, fmt.Errorf("parse server addr %q: %w", addr, err)
		}
		var transportProtocols http.Protocols
		transportProtocols.SetUnencryptedHTTP2(true)
		proxyTransport := &http.Transport{Protocols: &transportProtocols}
		defer proxyTransport.CloseIdleConnections()
		rp := &httputil.ReverseProxy{
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(parsedURL)
			},
			Transport:     proxyTransport,
			FlushInterval: -1,
		}
		proxySrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/Query") {
				n := queryRPCs.Add(1)
				if n > 1 {
					ctlMu.Lock()
					if ctlErr == nil {
						if _, cerr := ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: workload.SnapshotLimitAdvance.String()}); cerr != nil {
							ctlErr = fmt.Errorf("advance os_clock between osmia sql pages: %w", cerr)
						} else {
							clockAdvances.Add(1)
						}
					}
					ctlMu.Unlock()
				}
			}
			rp.ServeHTTP(w, r)
		}))
		var serverProtocols http.Protocols
		serverProtocols.SetUnencryptedHTTP2(true)
		proxySrv.Config.Protocols = &serverProtocols
		proxySrv.Start()
		defer proxySrv.Close()
		connectAddr = proxySrv.Listener.Addr().String()
	}

	args := []string{
		"sql",
		"--addr", connectAddr,
		"--page-size", strconv.FormatUint(uint64(target.pageSize), 10),
		"--format", "json",
		"-c", target.sql,
	}
	if target.tenant != "" {
		args = append(args, "--tenant", target.tenant)
	}
	if tok, ok := l.auth.bearerRaw(); ok {
		args = append(args, "--token", tok)
	}
	var stdout, stderr bytes.Buffer
	code := cli.Run(ctx, args, cli.IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile:  os.ReadFile,
	})
	ctlMu.Lock()
	cErr := ctlErr
	ctlMu.Unlock()
	if cErr != nil {
		return false, nil, cErr
	}
	if code != clidefs.ExitCode0 {
		vs = append(vs, history.Violation{
			Check:     history.CheckNameHistory,
			Invariant: "TX-3",
			Message:   fmt.Sprintf("osmia sql --page-size %d on %s exited with code %d (stderr: %q)", target.pageSize, target.table, code.Code(), strings.TrimSpace(stderr.String())),
		})
		return false, vs, nil
	}
	if stderr.Len() > 0 {
		vs = append(vs, history.Violation{
			Check:     history.CheckNameHistory,
			Invariant: "TX-3",
			Message:   fmt.Sprintf("osmia sql --page-size %d on %s wrote unexpected stderr: %q", target.pageSize, target.table, strings.TrimSpace(stderr.String())),
		})
	}
	got, parseErr := parseJSONLinesRows(stdout.Bytes())
	if parseErr != nil {
		vs = append(vs, history.Violation{
			Check:     history.CheckNameHistory,
			Invariant: "TX-3",
			Message:   fmt.Sprintf("osmia sql --page-size %d on %s wrote invalid JSON lines: %v", target.pageSize, target.table, parseErr),
		})
		return false, vs, nil
	}
	if diff := diffCLIJSONRows(target.wantRows, got); diff != "" {
		vs = append(vs, history.Violation{
			Check:     history.CheckNameHistory,
			Invariant: "TX-3",
			Message:   fmt.Sprintf("osmia sql --page-size %d on %s returned different rows than the final committed state: %s", target.pageSize, target.table, diff),
		})
		return false, vs, nil
	}
	if ctl != nil && queryRPCs.Load() >= 2 && clockAdvances.Load() >= 1 && len(vs) == 0 {
		pastLimit = true
	}
	return pastLimit, vs, nil
}

// parseJSONLinesRows parses JSON Lines output from osmia sql --format json
// into exact raw JSON values per column name.
func parseJSONLinesRows(data []byte) ([]map[string]jsontext.Value, error) {
	var rows []map[string]jsontext.Value
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var obj map[string]jsontext.Value
		if err := json.Unmarshal(line, &obj); err != nil {
			return nil, err
		}
		rows = append(rows, obj)
	}
	return rows, sc.Err()
}

// diffCLIJSONRows compares expected harness rows against JSON Lines rows from
// osmia sql --format json in exact order.
func diffCLIJSONRows(want []map[string]history.Value, got []map[string]jsontext.Value) string {
	if len(want) != len(got) {
		return fmt.Sprintf("got %d rows, want %d rows", len(got), len(want))
	}
	for i := range want {
		w, g := want[i], got[i]
		if len(w) != len(g) {
			return fmt.Sprintf("row %d has %d columns, want %d", i, len(g), len(w))
		}
		for col, wv := range w {
			raw, ok := g[col]
			if !ok {
				return fmt.Sprintf("row %d missing column %q", i, col)
			}
			if !jsonValueMatches(wv, raw) {
				return fmt.Sprintf("row %d column %q = %s, want %s", i, col, string(raw), history.RowText([]history.Value{wv}))
			}
		}
	}
	return ""
}

func jsonValueMatches(want history.Value, raw jsontext.Value) bool {
	s := strings.TrimSpace(string(raw))
	switch {
	case want.IsNull():
		return s == "null"
	case want.Int64 != nil:
		n, err := strconv.ParseInt(s, 10, 64)
		return err == nil && n == *want.Int64
	case want.String != nil:
		var got string
		if err := json.Unmarshal(raw, &got); err != nil {
			return false
		}
		return got == *want.String
	case want.Bool != nil:
		var got bool
		if err := json.Unmarshal(raw, &got); err != nil {
			return false
		}
		return got == *want.Bool
	default:
		return false
	}
}

func invalidateWrittenTables(byTable map[string]history.StepResult, steps []history.Step) {
	for _, st := range steps {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			continue
		}
		switch s := p.Statement.(type) {
		case *syntax.Insert:
			if s.Table != nil {
				delete(byTable, s.Table.Name.Name)
			}
		case *syntax.Update:
			if s.Table != nil {
				delete(byTable, s.Table.Name.Name)
			}
		case *syntax.Delete:
			if s.Table != nil {
				delete(byTable, s.Table.Name.Name)
			}
		case *syntax.TruncateTable:
			if s.Table != nil {
				delete(byTable, s.Table.Name.Name)
			}
		case *syntax.DropTable:
			if s.Name != nil {
				delete(byTable, s.Name.Name.Name)
			}
		case *syntax.AlterTable:
			if s.Name != nil {
				delete(byTable, s.Name.Name.Name)
			}
		case *syntax.PurgeTenant:
			clear(byTable)
		}
	}
}

func plainSelectAllTable(sql string) (string, bool) {
	p, err := syntax.Parse(sql)
	if err != nil {
		return "", false
	}
	q, ok := p.Statement.(*syntax.Query)
	if !ok || q.CrossTenant || q.ExcludingFenced || len(q.Selects) != 1 || q.Selects[0].Where != nil || len(q.OrderBy) != 0 || q.Limit != nil {
		return "", false
	}
	sel := q.Selects[0]
	if sel.Distinct || len(sel.Items) != 1 || !sel.Items[0].Star || sel.Items[0].Table != nil || sel.From == nil || sel.From.Unnest != nil {
		return "", false
	}
	tn, ok := sel.From.First.(*syntax.TableName)
	if !ok || tn.Name.Schema != nil {
		return "", false
	}
	return tn.Name.Name.Name, true
}
