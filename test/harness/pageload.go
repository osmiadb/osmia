package harness

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"math/rand/v2"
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

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/cli"
	"github.com/osmiadb/osmia/internal/environment/clock"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// pageOpOneIn says how often a worker sends a paginated request in newTxLoad.
const pageOpOneIn = 4

// snapshotLimitAdvance exceeds the 5-minute SNAPSHOT_EXPIRED hold limit so
// multi-page osmia sql --page-size extraction verifies each page releases its
// snapshot before the next page begins.
const snapshotLimitAdvance = 6 * time.Minute

// pageQuerySpec describes a paginated SELECT and an alternate-order SQL query
// for mismatched page_token probes. labelProbe, when it is not nil, holds
// the parameters of the SELECT with a label of ORDER BY SWITCH that no
// branch has.
type pageQuerySpec struct {
	table      string
	sql        string
	altSQL     string
	params     []history.Value
	pkOmitSQL  string
	tenantOnly bool
	labelProbe []history.Value
}

// switchOrder is the ORDER BY SWITCH of the paginated reads of the tables of
// the data, with %s for its DEFAULT. Its branches order by the key, which
// the scan of the key gives, and by other columns, with an index or
// without, in both directions; the server completes each branch with the
// key. switchLabels are the labels of its branches.
const switchOrder = " ORDER BY SWITCH $p1 DEFAULT '%s' WHEN 'by_key' THEN k ASC WHEN 'by_key_desc' THEN k DESC WHEN 'by_amount' THEN n DESC WHEN 'by_flag' THEN b ASC NULLS FIRST, n ASC END"

var switchLabels = []string{"by_key", "by_key_desc", "by_amount", "by_flag"}

// switchSpec returns a paginated read of the table tbl of the data, of the
// columns cols, with ORDER BY SWITCH and an OPTIONAL term on b. The label is
// one of switchLabels, or left out for the DEFAULT. Its alternate SQL has
// another DEFAULT, so that a page_token of the read does not fit it.
func switchSpec(rng *rand.Rand, tbl, cols string, tenantOnly bool) pageQuerySpec {
	label := history.OmittedValue()
	if rng.IntN(4) != 0 {
		label = history.StringValue(switchLabels[rng.IntN(len(switchLabels))])
	}
	def := switchLabels[rng.IntN(len(switchLabels))]
	alt := switchLabels[(slices.Index(switchLabels, def)+1)%len(switchLabels)]
	read := "SELECT " + cols + " FROM " + tbl + " WHERE OPTIONAL (b IS NOT DISTINCT FROM $p2)"
	flag := flagParam(rng)
	return pageQuerySpec{
		table:      tbl,
		sql:        read + fmt.Sprintf(switchOrder, def),
		altSQL:     read + fmt.Sprintf(switchOrder, alt),
		params:     []history.Value{label, flag},
		tenantOnly: tenantOnly,
		labelProbe: []history.Value{history.StringValue(check.SwitchLabelMarker), flag},
	}
}

// pageOp returns a multi-page forward and backward paginated read operation
// across Query, ExecuteTx, or interactive Transaction on both TENANT KEY tables
// and shared tables (key-order and non-key-order, with and without indexes).
func (p *planner) pageOp(rng *rand.Rand) txOp {
	tn := ""
	if rng.IntN(2) == 0 {
		tn = p.tenants[rng.IntN(len(p.tenants))]
	}
	spec := p.pageQuery(rng, tn)
	pageSize := uint32(1 + rng.IntN(3))

	step := history.Step{
		SQL:      spec.sql,
		Params:   spec.params,
		PageSize: pageSize,
		PageDir:  history.PageForward,
	}

	switch k := rng.IntN(100); {
	case k < 40:
		p.pageChains++
		pw := &pageWalk{
			chainID:  p.pageChains,
			backward: rng.IntN(3) != 0,
			maxPages: 12,
			yield:    true,
		}
		switch rng.IntN(6) {
		case 0:
			pw.useMarkerToken = true
		case 1:
			pw.invalidProbeSQL = spec.altSQL
		case 2:
			pw.labelProbe = spec.labelProbe
		}
		return txOp{
			method:   history.MethodQuery,
			tenant:   tn,
			steps:    []history.Step{step},
			pageWalk: pw,
		}
	case k < 80:
		if spec.pkOmitSQL != "" && rng.IntN(4) == 0 {
			step.SQL = spec.pkOmitSQL
		}
		pw := &pageWalk{
			backward: true,
			maxPages: 12,
			yield:    true,
		}
		var rollback bool
		if rng.IntN(5) < 2 {
			// Read-then-write interactive Transaction: sometimes scan only page 1
			// so concurrent writes outside scanned bounds can commit while writes
			// inside scanned bounds trigger TX_CONFLICT.
			if rng.IntN(2) == 0 {
				pw.maxPages = 1
				pw.backward = false
			}
			pw.trailing = p.markedIn(tn, p.pageTrailingWrite(rng, tn, spec.table))
		} else {
			rollback = rng.IntN(rollbackOneIn) == 0
		}
		return txOp{
			method:   history.MethodTransaction,
			tenant:   tn,
			steps:    []history.Step{step},
			rollback: rollback,
			pageWalk: pw,
			readOnly: pw.trailing == nil && rng.IntN(2) == 0,
		}
	default:
		pw := &pageWalk{
			backward: rng.IntN(2) == 0,
			maxPages: 3,
		}
		if rng.IntN(2) == 0 {
			pw.trailing = p.markedIn(tn, p.pageTrailingWrite(rng, tn, spec.table))
		}
		return txOp{
			method:   history.MethodExecuteTx,
			tenant:   tn,
			steps:    []history.Step{step},
			pageWalk: pw,
			readOnly: pw.trailing == nil && rng.IntN(2) == 0,
		}
	}
}

// pageQuery chooses a permanent shared or tenant table (with or without
// secondary indexes) and generates a key-order or non-key-order paginated
// SELECT.
func (p *planner) pageQuery(rng *rand.Rand, tn string) pageQuerySpec {
	if tn == "" {
		// Shared tables: bm (multi-index including Array(STRING) + REF), np (indexed on c),
		// and t0..t{created-1} (t0 unindexed, t1+ multi-indexed on b and n).
		switch rng.IntN(5) {
		case 0, 1:
			switch rng.IntN(4) {
			case 0:
				return pageQuerySpec{
					table:  check.BmTable,
					sql:    "SELECT id, cat, flag, tags, w FROM " + check.BmTable + " WHERE cat >= $p1 AND (flag = true OR has(tags, $p2)) ORDER BY cat ASC",
					altSQL: "SELECT id, cat, flag, tags, w FROM " + check.BmTable + " WHERE cat >= $p1 AND (flag = true OR has(tags, $p2)) ORDER BY cat DESC",
					params: []history.Value{history.Int64Value(0), history.StringValue([]string{"a", "b"}[rng.IntN(2)])},
				}
			case 1:
				return pageQuerySpec{
					table:  check.BmTable,
					sql:    "SELECT id, cat, flag, tags, w FROM " + check.BmTable + " WHERE NOT (flag = false) AND has_any(tags, ARRAY[$p1, $p2]) ORDER BY id DESC",
					altSQL: "SELECT id, cat, flag, tags, w FROM " + check.BmTable + " WHERE NOT (flag = false) AND has_any(tags, ARRAY[$p1, $p2]) ORDER BY id ASC",
					params: []history.Value{history.StringValue("a"), history.StringValue("b")},
				}
			case 2:
				return pageQuerySpec{
					table:  check.BmTable,
					sql:    "SELECT id, cat, flag, tags, w FROM " + check.BmTable + " WHERE (cat = $p1 OR cat = $p2) AND (flag IS NULL OR flag = true) ORDER BY cat DESC",
					altSQL: "SELECT id, cat, flag, tags, w FROM " + check.BmTable + " WHERE (cat = $p1 OR cat = $p2) AND (flag IS NULL OR flag = true) ORDER BY cat ASC",
					params: []history.Value{history.Int64Value(0), history.Int64Value(1)},
				}
			default:
				return pageQuerySpec{
					table:  check.BmTable,
					sql:    "SELECT id, cat, flag, tags, w FROM " + check.BmTable + " WHERE cat >= $p1 AND has_any(tags, ARRAY[$p2, $p3]) ORDER BY cat ASC",
					altSQL: "SELECT id, cat, flag, tags, w FROM " + check.BmTable + " WHERE cat >= $p1 AND has_any(tags, ARRAY[$p2, $p3]) ORDER BY cat DESC",
					params: []history.Value{history.Int64Value(0), history.StringValue("a"), history.StringValue("c")},
				}
			}
		case 2:
			switch rng.IntN(4) {
			case 0:
				return pageQuerySpec{
					table:  check.NpTable,
					sql:    "SELECT id, c, u, w FROM " + check.NpTable + " ORDER BY c ASC",
					altSQL: "SELECT id, c, u, w FROM " + check.NpTable + " ORDER BY c DESC",
				}
			case 1:
				return pageQuerySpec{
					table:  check.NpTable,
					sql:    "SELECT id, c, u, w FROM " + check.NpTable + " ORDER BY c DESC",
					altSQL: "SELECT id, c, u, w FROM " + check.NpTable + " ORDER BY c ASC",
				}
			case 2:
				return pageQuerySpec{
					table:  check.NpTable,
					sql:    "SELECT id, u, c, w FROM " + check.NpTable + " ORDER BY u ASC NULLS FIRST",
					altSQL: "SELECT id, u, c, w FROM " + check.NpTable + " ORDER BY u DESC",
				}
			default:
				return pageQuerySpec{
					table:  check.NpTable,
					sql:    "SELECT id, c, w FROM " + check.NpTable + " ORDER BY id ASC",
					altSQL: "SELECT id, c, w FROM " + check.NpTable + " ORDER BY id DESC",
				}
			}
		}
		tbl := p.tables[0]
		if p.created > 1 && rng.IntN(2) == 0 {
			tbl = p.tables[1+rng.IntN(p.created-1)]
		}
		switch rng.IntN(9) {
		case 8:
			// No row has such an amount, and t0 has no index on n: each
			// page in the order of the key reads rows that WHERE excludes
			// until the limit of its scan, which the small thresholds make
			// a few rows, and gives no row and a token.
			return pageQuerySpec{
				table:  p.tables[0],
				sql:    "SELECT k, n, b, w FROM " + p.tables[0] + " WHERE n >= $p1 ORDER BY k ASC",
				altSQL: "SELECT k, n, b, w FROM " + p.tables[0] + " WHERE n >= $p1 ORDER BY k DESC",
				params: []history.Value{history.Int64Value(1 << 40)},
			}
		case 6, 7:
			return switchSpec(rng, tbl, "k, n, b, w", false)
		case 0:
			return pageQuerySpec{
				table:     tbl,
				sql:       "SELECT k, n, b, w FROM " + tbl + " ORDER BY k ASC",
				altSQL:    "SELECT k, n, b, w FROM " + tbl + " ORDER BY k DESC",
				pkOmitSQL: "SELECT n, w FROM " + tbl + " ORDER BY k ASC",
			}
		case 1:
			return pageQuerySpec{
				table:     tbl,
				sql:       "SELECT k, n, b, w FROM " + tbl + " ORDER BY k DESC",
				altSQL:    "SELECT k, n, b, w FROM " + tbl + " ORDER BY k ASC",
				pkOmitSQL: "SELECT n, w FROM " + tbl + " ORDER BY k DESC",
			}
		case 2:
			return pageQuerySpec{
				table:  tbl,
				sql:    "SELECT k, n, b, w FROM " + tbl + " WHERE n >= $p1 ORDER BY k ASC",
				altSQL: "SELECT k, n, b, w FROM " + tbl + " WHERE n >= $p1 ORDER BY k DESC",
				params: []history.Value{history.Int64Value(startAmount - 5)},
			}
		case 3:
			return pageQuerySpec{
				table:     tbl,
				sql:       "SELECT k, n, b, w FROM " + tbl + " ORDER BY n ASC",
				altSQL:    "SELECT k, n, b, w FROM " + tbl + " ORDER BY n DESC",
				pkOmitSQL: "SELECT n, w FROM " + tbl + " ORDER BY n ASC",
			}
		case 4:
			return pageQuerySpec{
				table:  tbl,
				sql:    "SELECT k, n, b, w FROM " + tbl + " WHERE (b = true OR n >= $p1) AND NOT (b = false) ORDER BY n ASC",
				altSQL: "SELECT k, n, b, w FROM " + tbl + " WHERE (b = true OR n >= $p1) AND NOT (b = false) ORDER BY n DESC",
				params: []history.Value{history.Int64Value(startAmount - 5)},
			}
		default:
			return pageQuerySpec{
				table:     tbl,
				sql:       "SELECT k, n, b, w FROM " + tbl + " ORDER BY b ASC NULLS FIRST, n DESC",
				altSQL:    "SELECT k, n, b, w FROM " + tbl + " ORDER BY b DESC, n ASC",
				pkOmitSQL: "SELECT b, n, w FROM " + tbl + " ORDER BY b ASC NULLS FIRST, n DESC",
			}
		}
	}

	// Tenant tables: tn_bm (multi-index including Array(INT64) + REF), tn0..tn{setupTenantTables-1}
	// (tn0 unindexed, tn1+ indexed on b and n), ap (indexed on d), em (7 setup rows),
	// and cc (composite LINK to cp with ORDER BY s.l1.rank).
	switch rng.IntN(9) {
	case 0, 1:
		switch rng.IntN(4) {
		case 0:
			return pageQuerySpec{
				table:      check.TbmTable,
				sql:        "SELECT g, id, cat, flag, tags, w FROM " + check.TbmTable + " WHERE cat >= $p1 AND (flag = true OR has(tags, $p2)) ORDER BY cat ASC",
				altSQL:     "SELECT g, id, cat, flag, tags, w FROM " + check.TbmTable + " WHERE cat >= $p1 AND (flag = true OR has(tags, $p2)) ORDER BY cat DESC",
				params:     []history.Value{history.Int64Value(0), history.Int64Value(int64(1 + rng.IntN(2)))},
				tenantOnly: true,
			}
		case 1:
			return pageQuerySpec{
				table:      check.TbmTable,
				sql:        "SELECT g, id, cat, flag, tags, w FROM " + check.TbmTable + " WHERE NOT (flag = false) AND has_any(tags, ARRAY[$p1, $p2]) ORDER BY id DESC",
				altSQL:     "SELECT g, id, cat, flag, tags, w FROM " + check.TbmTable + " WHERE NOT (flag = false) AND has_any(tags, ARRAY[$p1, $p2]) ORDER BY id ASC",
				params:     []history.Value{history.Int64Value(1), history.Int64Value(2)},
				tenantOnly: true,
			}
		case 2:
			return pageQuerySpec{
				table:      check.TbmTable,
				sql:        "SELECT g, id, cat, flag, tags, w FROM " + check.TbmTable + " WHERE (cat = $p1 OR cat = $p2) AND (flag IS NULL OR flag = true) ORDER BY cat DESC",
				altSQL:     "SELECT g, id, cat, flag, tags, w FROM " + check.TbmTable + " WHERE (cat = $p1 OR cat = $p2) AND (flag IS NULL OR flag = true) ORDER BY cat ASC",
				params:     []history.Value{history.Int64Value(0), history.Int64Value(1)},
				tenantOnly: true,
			}
		default:
			return pageQuerySpec{
				table:      check.TbmTable,
				sql:        "SELECT g, id, cat, flag, tags, w FROM " + check.TbmTable + " WHERE cat >= $p1 AND has_all(tags, ARRAY[$p2]) ORDER BY cat ASC",
				altSQL:     "SELECT g, id, cat, flag, tags, w FROM " + check.TbmTable + " WHERE cat >= $p1 AND has_all(tags, ARRAY[$p2]) ORDER BY cat DESC",
				params:     []history.Value{history.Int64Value(0), history.Int64Value(1)},
				tenantOnly: true,
			}
		}
	case 2:
		switch rng.IntN(3) {
		case 0:
			return pageQuerySpec{
				table:      check.ApTable,
				sql:        "SELECT g, id, n, d, w FROM " + check.ApTable + " ORDER BY d DESC",
				altSQL:     "SELECT g, id, n, d, w FROM " + check.ApTable + " ORDER BY d ASC",
				tenantOnly: true,
			}
		case 1:
			return pageQuerySpec{
				table:      check.ApTable,
				sql:        "SELECT g, id, n, d, w FROM " + check.ApTable + " ORDER BY d ASC",
				altSQL:     "SELECT g, id, n, d, w FROM " + check.ApTable + " ORDER BY d DESC",
				tenantOnly: true,
			}
		default:
			return pageQuerySpec{
				table:      check.ApTable,
				sql:        "SELECT g, id, n, d, w FROM " + check.ApTable + " ORDER BY n ASC",
				altSQL:     "SELECT g, id, n, d, w FROM " + check.ApTable + " ORDER BY n DESC",
				tenantOnly: true,
			}
		}
	case 3:
		return pageQuerySpec{
			table:      check.EmTable,
			sql:        "SELECT g, id, m, w FROM " + check.EmTable + " ORDER BY id ASC",
			altSQL:     "SELECT g, id, m, w FROM " + check.EmTable + " ORDER BY id DESC",
			tenantOnly: true,
		}
	case 4, 5:
		switch rng.IntN(5) {
		case 4:
			return linkSwitchSpec(rng)
		case 0:
			return pageQuerySpec{
				table:      check.CcTable,
				sql:        "SELECT s.id, s.l1.rank, s.w FROM " + check.CcTable + " AS s ORDER BY s.l1.rank ASC NULLS LAST",
				altSQL:     "SELECT s.id, s.l1.rank, s.w FROM " + check.CcTable + " AS s ORDER BY s.l1.rank DESC NULLS FIRST",
				tenantOnly: true,
			}
		case 1:
			return pageQuerySpec{
				table:      check.CcTable,
				sql:        "SELECT s.id, s.l1.rank, s.w FROM " + check.CcTable + " AS s ORDER BY s.l1.rank DESC NULLS FIRST",
				altSQL:     "SELECT s.id, s.l1.rank, s.w FROM " + check.CcTable + " AS s ORDER BY s.l1.rank ASC NULLS LAST",
				tenantOnly: true,
			}
		case 2:
			return pageQuerySpec{
				table:      check.CcTable,
				sql:        "SELECT s.id, s.l1.rank, s.w FROM " + check.CcTable + " AS s ORDER BY s.l1.rank ASC NULLS FIRST",
				altSQL:     "SELECT s.id, s.l1.rank, s.w FROM " + check.CcTable + " AS s ORDER BY s.l1.rank DESC NULLS LAST",
				tenantOnly: true,
			}
		default:
			return pageQuerySpec{
				table:      check.CcTable,
				sql:        "SELECT s.id, s.l1.rank, s.w FROM " + check.CcTable + " AS s WHERE s.l1.rank >= $p1 ORDER BY s.l1.rank ASC NULLS LAST",
				altSQL:     "SELECT s.id, s.l1.rank, s.w FROM " + check.CcTable + " AS s WHERE s.l1.rank >= $p1 ORDER BY s.l1.rank DESC NULLS FIRST",
				params:     []history.Value{history.Int64Value(10)},
				tenantOnly: true,
			}
		}
	default:
		tbl := p.tenantTables[0]
		if setupTenantTables > 1 && rng.IntN(2) == 0 {
			tbl = p.tenantTables[1+rng.IntN(setupTenantTables-1)]
		}
		switch rng.IntN(7) {
		case 5, 6:
			return switchSpec(rng, tbl, "g, k, n, b, w", true)
		case 0:
			return pageQuerySpec{
				table:      tbl,
				sql:        "SELECT g, k, n, b, w FROM " + tbl + " ORDER BY k ASC",
				altSQL:     "SELECT g, k, n, b, w FROM " + tbl + " ORDER BY k DESC",
				pkOmitSQL:  "SELECT n, w FROM " + tbl + " ORDER BY k ASC",
				tenantOnly: true,
			}
		case 1:
			return pageQuerySpec{
				table:      tbl,
				sql:        "SELECT g, k, n, b, w FROM " + tbl + " ORDER BY k DESC",
				altSQL:     "SELECT g, k, n, b, w FROM " + tbl + " ORDER BY k ASC",
				pkOmitSQL:  "SELECT n, w FROM " + tbl + " ORDER BY k DESC",
				tenantOnly: true,
			}
		case 2:
			return pageQuerySpec{
				table:      tbl,
				sql:        "SELECT g, k, n, b, w FROM " + tbl + " ORDER BY n DESC",
				altSQL:     "SELECT g, k, n, b, w FROM " + tbl + " ORDER BY n ASC",
				pkOmitSQL:  "SELECT n, w FROM " + tbl + " ORDER BY n DESC",
				tenantOnly: true,
			}
		case 3:
			return pageQuerySpec{
				table:      tbl,
				sql:        "SELECT g, k, n, b, w FROM " + tbl + " WHERE (b = true OR n >= $p1) AND NOT (b = false) ORDER BY n ASC",
				altSQL:     "SELECT g, k, n, b, w FROM " + tbl + " WHERE (b = true OR n >= $p1) AND NOT (b = false) ORDER BY n DESC",
				params:     []history.Value{history.Int64Value(startAmount - 5)},
				tenantOnly: true,
			}
		default:
			return pageQuerySpec{
				table:      tbl,
				sql:        "SELECT g, k, n, b, w FROM " + tbl + " ORDER BY b ASC, n ASC",
				altSQL:     "SELECT g, k, n, b, w FROM " + tbl + " ORDER BY b DESC, n DESC",
				tenantOnly: true,
			}
		}
	}
}

// linkSwitch is the ORDER BY SWITCH of the paginated reads of ccTable, with
// %s for its DEFAULT: by the key, or by a column of the row that the link
// names.
const linkSwitch = " ORDER BY SWITCH $p1 DEFAULT '%s' WHEN 'by_id' THEN s.id ASC WHEN 'by_rank' THEN s.l1.rank DESC NULLS LAST END"

// linkSwitchSpec returns a paginated read of ccTable with OPTIONAL terms on
// a column of the row that its link names, and with ORDER BY SWITCH. Each
// term has its parameter, NULL for IS NOT DISTINCT FROM, or none.
func linkSwitchSpec(rng *rand.Rand) pageQuerySpec {
	labels := []string{"by_id", "by_rank"}
	label := history.OmittedValue()
	if rng.IntN(3) != 0 {
		label = history.StringValue(labels[rng.IntN(len(labels))])
	}
	rank := history.OmittedValue()
	switch rng.IntN(4) {
	case 0:
		rank = history.NullValue()
	case 1:
		rank = history.Int64Value(int64(10 + 5*rng.IntN(4)))
	}
	read := "SELECT s.id, s.l1.rank, s.w FROM " + check.CcTable + " AS s WHERE OPTIONAL (s.l1.rank >= $p2) AND OPTIONAL (s.l1.rank IS NOT DISTINCT FROM $p3)"
	def := labels[rng.IntN(len(labels))]
	params := []history.Value{label, omitOr(rng, history.Int64Value(int64(10+5*rng.IntN(3)))), rank}
	return pageQuerySpec{
		table:      check.CcTable,
		sql:        read + fmt.Sprintf(linkSwitch, def),
		altSQL:     read + fmt.Sprintf(linkSwitch, labels[1-slices.Index(labels, def)]),
		params:     params,
		tenantOnly: true,
		labelProbe: append([]history.Value{history.StringValue(check.SwitchLabelMarker)}, params[1:]...),
	}
}

// pageTrailingWrite returns a small write on the target table (or a permanent
// table in the same tenant scope) executed after a paginated read inside an
// ExecuteTx or Transaction.
func (p *planner) pageTrailingWrite(rng *rand.Rand, tn, table string) []history.Step {
	if table == check.NpTable || table == check.ApTable || table == check.EmTable || table == check.BmTable || table == check.TbmTable || table == check.CcTable {
		// Keep trailing writes on the primary data tables of the scope so they
		// never fail with CHECK/UNIQUE/REF errors unnecessarily, while still
		// exercising OCC commit conflict checks on the paginated read range.
		table = p.tableFor(rng, tn)
	}
	s, _ := p.insert(rng, table, 0, tn)
	return []history.Step{s}
}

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
// falling back to markerTable (which is never truncated or dropped).
func pickSQLCLIPageTarget(seed Seed, plan txLoad, h []history.Event, life int) (sqlCLIPageTarget, bool) {
	ops, err := history.Ops(h)
	if err != nil {
		return sqlCLIPageTarget{}, false
	}
	byTable := map[string]history.StepResult{}
	for _, op := range ops {
		if op.Request == nil || op.Request.Life != life || op.Request.Method != history.MethodQuery || op.Outcome != history.OK || op.Response == nil || len(op.Response.Results) != 1 {
			continue
		}
		if len(op.Request.Steps) != 1 {
			continue
		}
		tbl, ok := strings.CutPrefix(op.Request.Steps[0].SQL, "SELECT * FROM ")
		if !ok || strings.ContainsAny(tbl, " ") {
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
	if len(plan.tenants) > 0 {
		tn = plan.tenants[int(uint64(seed)%uint64(len(plan.tenants)))]
	}
	cands := []candidate{
		{table: plan.tables[0], cols: []string{"k", "n", "w"}, order: "k ASC", orderC: []string{"k"}},
		{table: plan.tenantTables[0], tenant: tn, cols: []string{"k", "n", "w"}, order: "k ASC", orderC: []string{"k"}},
		{table: check.EmTable, tenant: tn, cols: []string{"id", "w"}, order: "id ASC", orderC: []string{"id"}},
		{table: check.NpTable, cols: []string{"id", "c", "w"}, order: "c ASC", orderC: []string{"c", "id"}},
		{table: check.MarkerTable, cols: []string{"id"}, order: "id ASC", orderC: []string{"id"}},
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
func runSQLCLIPagination(ctx context.Context, addr string, ctl *control, target sqlCLIPageTarget) (pastLimit bool, vs []history.Violation, err error) {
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
		startAt := clock.Real{}.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)
		if _, err := ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Set: startAt}); err != nil {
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
						if _, cerr := ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: snapshotLimitAdvance.String()}); cerr != nil {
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
