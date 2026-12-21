package workload

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

// pageOpOneIn says how often a worker sends a paginated request in newTxLoad.
const pageOpOneIn = 4

// snapshotLimitAdvance exceeds the 5-minute SNAPSHOT_EXPIRED hold limit so
// multi-page osmia sql --page-size extraction verifies each page releases its
// snapshot before the next page begins.
const SnapshotLimitAdvance = 6 * time.Minute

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
const SwitchOrder = " ORDER BY SWITCH $p1 DEFAULT '%s' WHEN 'by_key' THEN k ASC WHEN 'by_key_desc' THEN k DESC WHEN 'by_amount' THEN n DESC WHEN 'by_flag' THEN b ASC NULLS FIRST, n ASC END"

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
		sql:        read + fmt.Sprintf(SwitchOrder, def),
		altSQL:     read + fmt.Sprintf(SwitchOrder, alt),
		params:     []history.Value{label, flag},
		tenantOnly: tenantOnly,
		labelProbe: []history.Value{history.StringValue(SwitchLabelMarker), flag},
	}
}

// pageOp returns a multi-page forward and backward paginated read operation
// across Query, ExecuteTx, or interactive Transaction on both TENANT KEY tables
// and shared tables (key-order and non-key-order, with and without indexes).
func (p *Planner) PageOp(rng *rand.Rand) TxOp {
	tn := ""
	if rng.IntN(2) == 0 {
		tn = p.Tenants[rng.IntN(len(p.Tenants))]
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
		p.PageChains++
		backward := rng.IntN(3) != 0
		followUp := opt.None[QueryPageFollowUp]()
		switch rng.IntN(6) {
		case 0:
			followUp = opt.Some(MarkerTokenFollowUp())
		case 1:
			if spec.altSQL != "" {
				followUp = opt.Some(InvalidSQLFollowUp(spec.altSQL))
			}
		case 2:
			if spec.labelProbe != nil {
				followUp = opt.Some(LabelFollowUp(spec.labelProbe))
			}
		}
		return TxOp{
			Tenant: tn,
			Body: QueryPageWalkBody{
				Step:     step,
				ChainID:  opt.Some(p.PageChains),
				Backward: backward,
				MaxPages: 12,
				Yield:    true,
				Between:  opt.None[TxOp](),
				FollowUp: followUp,
			},
		}
	case k < 80:
		if spec.pkOmitSQL != "" && rng.IntN(4) == 0 {
			step.SQL = spec.pkOmitSQL
		}
		maxPages := 12
		backward := true
		var rollback bool
		var finish PageWalkFinish
		if rng.IntN(5) < 2 {
			// Read-then-write interactive Transaction: sometimes scan only page 1
			// so concurrent writes outside scanned bounds can commit while writes
			// inside scanned bounds trigger TX_CONFLICT.
			if rng.IntN(2) == 0 {
				maxPages = 1
				backward = false
			}
			finish = PageWalkReadWrite(p.MarkedIn(tn, p.pageTrailingWrite(rng, tn, spec.table)))
		} else {
			rollback = rng.IntN(rollbackOneIn) == 0
			if rng.IntN(2) == 0 {
				finish = PageWalkReadOnly()
			} else {
				finish = PageWalkReadWrite(nil)
			}
		}
		return TxOp{
			Tenant: tn,
			Body: TransactionPageWalkBody{
				Step:     step,
				Backward: backward,
				MaxPages: maxPages,
				Yield:    true,
				Finish:   finish,
				Rollback: rollback,
				Cut:      opt.None[TxStreamCut](),
			},
		}
	default:
		backward := rng.IntN(2) == 0
		var finish PageWalkFinish
		if rng.IntN(2) == 0 {
			finish = PageWalkReadWrite(p.MarkedIn(tn, p.pageTrailingWrite(rng, tn, spec.table)))
		} else if rng.IntN(2) == 0 {
			finish = PageWalkReadOnly()
		} else {
			finish = PageWalkReadWrite(nil)
		}
		return TxOp{
			Tenant: tn,
			Body: ExecuteTxPageWalkBody{
				Step:     step,
				Backward: backward,
				Finish:   finish,
				Cut:      opt.None[BatchCut](),
			},
		}
	}
}

// pageQuery chooses a permanent shared or tenant table (with or without
// secondary indexes) and generates a key-order or non-key-order paginated
// SELECT.
func (p *Planner) pageQuery(rng *rand.Rand, tn string) pageQuerySpec {
	if tn == "" {
		// Shared tables: bm (multi-index including Array(STRING) + REF), np (indexed on c),
		// and t0..t{created-1} (t0 unindexed, t1+ multi-indexed on b and n).
		switch rng.IntN(5) {
		case 0, 1:
			switch rng.IntN(4) {
			case 0:
				return pageQuerySpec{
					table:  BmTable,
					sql:    "SELECT id, cat, flag, tags, w FROM " + BmTable + " WHERE cat >= $p1 AND (flag = true OR has(tags, $p2)) ORDER BY cat ASC",
					altSQL: "SELECT id, cat, flag, tags, w FROM " + BmTable + " WHERE cat >= $p1 AND (flag = true OR has(tags, $p2)) ORDER BY cat DESC",
					params: []history.Value{history.Int64Value(0), history.StringValue([]string{"a", "b"}[rng.IntN(2)])},
				}
			case 1:
				return pageQuerySpec{
					table:  BmTable,
					sql:    "SELECT id, cat, flag, tags, w FROM " + BmTable + " WHERE NOT (flag = false) AND has_any(tags, ARRAY[$p1, $p2]) ORDER BY id DESC",
					altSQL: "SELECT id, cat, flag, tags, w FROM " + BmTable + " WHERE NOT (flag = false) AND has_any(tags, ARRAY[$p1, $p2]) ORDER BY id ASC",
					params: []history.Value{history.StringValue("a"), history.StringValue("b")},
				}
			case 2:
				return pageQuerySpec{
					table:  BmTable,
					sql:    "SELECT id, cat, flag, tags, w FROM " + BmTable + " WHERE (cat = $p1 OR cat = $p2) AND (flag IS NULL OR flag = true) ORDER BY cat DESC",
					altSQL: "SELECT id, cat, flag, tags, w FROM " + BmTable + " WHERE (cat = $p1 OR cat = $p2) AND (flag IS NULL OR flag = true) ORDER BY cat ASC",
					params: []history.Value{history.Int64Value(0), history.Int64Value(1)},
				}
			default:
				return pageQuerySpec{
					table:  BmTable,
					sql:    "SELECT id, cat, flag, tags, w FROM " + BmTable + " WHERE cat >= $p1 AND has_any(tags, ARRAY[$p2, $p3]) ORDER BY cat ASC",
					altSQL: "SELECT id, cat, flag, tags, w FROM " + BmTable + " WHERE cat >= $p1 AND has_any(tags, ARRAY[$p2, $p3]) ORDER BY cat DESC",
					params: []history.Value{history.Int64Value(0), history.StringValue("a"), history.StringValue("c")},
				}
			}
		case 2:
			switch rng.IntN(4) {
			case 0:
				return pageQuerySpec{
					table:  NpTable,
					sql:    "SELECT id, c, u, w FROM " + NpTable + " ORDER BY c ASC",
					altSQL: "SELECT id, c, u, w FROM " + NpTable + " ORDER BY c DESC",
				}
			case 1:
				return pageQuerySpec{
					table:  NpTable,
					sql:    "SELECT id, c, u, w FROM " + NpTable + " ORDER BY c DESC",
					altSQL: "SELECT id, c, u, w FROM " + NpTable + " ORDER BY c ASC",
				}
			case 2:
				return pageQuerySpec{
					table:  NpTable,
					sql:    "SELECT id, u, c, w FROM " + NpTable + " ORDER BY u ASC NULLS FIRST",
					altSQL: "SELECT id, u, c, w FROM " + NpTable + " ORDER BY u DESC",
				}
			default:
				return pageQuerySpec{
					table:  NpTable,
					sql:    "SELECT id, c, w FROM " + NpTable + " ORDER BY id ASC",
					altSQL: "SELECT id, c, w FROM " + NpTable + " ORDER BY id DESC",
				}
			}
		}
		tbl := p.Tables[0]
		if p.Created > 1 && rng.IntN(2) == 0 {
			tbl = p.Tables[1+rng.IntN(p.Created-1)]
		}
		switch rng.IntN(9) {
		case 8:
			// No row has such an amount, and t0 has no index on n: each
			// page in the order of the key reads rows that WHERE excludes
			// until the limit of its scan, which the small thresholds make
			// a few rows, and gives no row and a token.
			return pageQuerySpec{
				table:  p.Tables[0],
				sql:    "SELECT k, n, b, w FROM " + p.Tables[0] + " WHERE n >= $p1 ORDER BY k ASC",
				altSQL: "SELECT k, n, b, w FROM " + p.Tables[0] + " WHERE n >= $p1 ORDER BY k DESC",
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
				params: []history.Value{history.Int64Value(StartAmount - 5)},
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
				params: []history.Value{history.Int64Value(StartAmount - 5)},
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
				table:      TbmTable,
				sql:        "SELECT g, id, cat, flag, tags, w FROM " + TbmTable + " WHERE cat >= $p1 AND (flag = true OR has(tags, $p2)) ORDER BY cat ASC",
				altSQL:     "SELECT g, id, cat, flag, tags, w FROM " + TbmTable + " WHERE cat >= $p1 AND (flag = true OR has(tags, $p2)) ORDER BY cat DESC",
				params:     []history.Value{history.Int64Value(0), history.Int64Value(int64(1 + rng.IntN(2)))},
				tenantOnly: true,
			}
		case 1:
			return pageQuerySpec{
				table:      TbmTable,
				sql:        "SELECT g, id, cat, flag, tags, w FROM " + TbmTable + " WHERE NOT (flag = false) AND has_any(tags, ARRAY[$p1, $p2]) ORDER BY id DESC",
				altSQL:     "SELECT g, id, cat, flag, tags, w FROM " + TbmTable + " WHERE NOT (flag = false) AND has_any(tags, ARRAY[$p1, $p2]) ORDER BY id ASC",
				params:     []history.Value{history.Int64Value(1), history.Int64Value(2)},
				tenantOnly: true,
			}
		case 2:
			return pageQuerySpec{
				table:      TbmTable,
				sql:        "SELECT g, id, cat, flag, tags, w FROM " + TbmTable + " WHERE (cat = $p1 OR cat = $p2) AND (flag IS NULL OR flag = true) ORDER BY cat DESC",
				altSQL:     "SELECT g, id, cat, flag, tags, w FROM " + TbmTable + " WHERE (cat = $p1 OR cat = $p2) AND (flag IS NULL OR flag = true) ORDER BY cat ASC",
				params:     []history.Value{history.Int64Value(0), history.Int64Value(1)},
				tenantOnly: true,
			}
		default:
			return pageQuerySpec{
				table:      TbmTable,
				sql:        "SELECT g, id, cat, flag, tags, w FROM " + TbmTable + " WHERE cat >= $p1 AND has_all(tags, ARRAY[$p2]) ORDER BY cat ASC",
				altSQL:     "SELECT g, id, cat, flag, tags, w FROM " + TbmTable + " WHERE cat >= $p1 AND has_all(tags, ARRAY[$p2]) ORDER BY cat DESC",
				params:     []history.Value{history.Int64Value(0), history.Int64Value(1)},
				tenantOnly: true,
			}
		}
	case 2:
		switch rng.IntN(3) {
		case 0:
			return pageQuerySpec{
				table:      ApTable,
				sql:        "SELECT g, id, n, d, w FROM " + ApTable + " ORDER BY d DESC",
				altSQL:     "SELECT g, id, n, d, w FROM " + ApTable + " ORDER BY d ASC",
				tenantOnly: true,
			}
		case 1:
			return pageQuerySpec{
				table:      ApTable,
				sql:        "SELECT g, id, n, d, w FROM " + ApTable + " ORDER BY d ASC",
				altSQL:     "SELECT g, id, n, d, w FROM " + ApTable + " ORDER BY d DESC",
				tenantOnly: true,
			}
		default:
			return pageQuerySpec{
				table:      ApTable,
				sql:        "SELECT g, id, n, d, w FROM " + ApTable + " ORDER BY n ASC",
				altSQL:     "SELECT g, id, n, d, w FROM " + ApTable + " ORDER BY n DESC",
				tenantOnly: true,
			}
		}
	case 3:
		return pageQuerySpec{
			table:      EmTable,
			sql:        "SELECT g, id, m, w FROM " + EmTable + " ORDER BY id ASC",
			altSQL:     "SELECT g, id, m, w FROM " + EmTable + " ORDER BY id DESC",
			tenantOnly: true,
		}
	case 4, 5:
		switch rng.IntN(5) {
		case 4:
			return linkSwitchSpec(rng)
		case 0:
			return pageQuerySpec{
				table:      CcTable,
				sql:        "SELECT s.id, s.l1.rank, s.w FROM " + CcTable + " AS s ORDER BY s.l1.rank ASC NULLS LAST",
				altSQL:     "SELECT s.id, s.l1.rank, s.w FROM " + CcTable + " AS s ORDER BY s.l1.rank DESC NULLS FIRST",
				tenantOnly: true,
			}
		case 1:
			return pageQuerySpec{
				table:      CcTable,
				sql:        "SELECT s.id, s.l1.rank, s.w FROM " + CcTable + " AS s ORDER BY s.l1.rank DESC NULLS FIRST",
				altSQL:     "SELECT s.id, s.l1.rank, s.w FROM " + CcTable + " AS s ORDER BY s.l1.rank ASC NULLS LAST",
				tenantOnly: true,
			}
		case 2:
			return pageQuerySpec{
				table:      CcTable,
				sql:        "SELECT s.id, s.l1.rank, s.w FROM " + CcTable + " AS s ORDER BY s.l1.rank ASC NULLS FIRST",
				altSQL:     "SELECT s.id, s.l1.rank, s.w FROM " + CcTable + " AS s ORDER BY s.l1.rank DESC NULLS LAST",
				tenantOnly: true,
			}
		default:
			return pageQuerySpec{
				table:      CcTable,
				sql:        "SELECT s.id, s.l1.rank, s.w FROM " + CcTable + " AS s WHERE s.l1.rank >= $p1 ORDER BY s.l1.rank ASC NULLS LAST",
				altSQL:     "SELECT s.id, s.l1.rank, s.w FROM " + CcTable + " AS s WHERE s.l1.rank >= $p1 ORDER BY s.l1.rank DESC NULLS FIRST",
				params:     []history.Value{history.Int64Value(10)},
				tenantOnly: true,
			}
		}
	default:
		tbl := p.TenantTables[0]
		if SetupTenantTables > 1 && rng.IntN(2) == 0 {
			tbl = p.TenantTables[1+rng.IntN(SetupTenantTables-1)]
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
				params:     []history.Value{history.Int64Value(StartAmount - 5)},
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
	read := "SELECT s.id, s.l1.rank, s.w FROM " + CcTable + " AS s WHERE OPTIONAL (s.l1.rank >= $p2) AND OPTIONAL (s.l1.rank IS NOT DISTINCT FROM $p3)"
	def := labels[rng.IntN(len(labels))]
	params := []history.Value{label, omitOr(rng, history.Int64Value(int64(10+5*rng.IntN(3)))), rank}
	return pageQuerySpec{
		table:      CcTable,
		sql:        read + fmt.Sprintf(linkSwitch, def),
		altSQL:     read + fmt.Sprintf(linkSwitch, labels[1-slices.Index(labels, def)]),
		params:     params,
		tenantOnly: true,
		labelProbe: append([]history.Value{history.StringValue(SwitchLabelMarker)}, params[1:]...),
	}
}

// pageTrailingWrite returns a small write on the target table (or a permanent
// table in the same tenant scope) executed after a paginated read inside an
// ExecuteTx or Transaction.
func (p *Planner) pageTrailingWrite(rng *rand.Rand, tn, table string) []history.Step {
	if table == NpTable || table == ApTable || table == EmTable || table == BmTable || table == TbmTable || table == CcTable {
		// Keep trailing writes on the primary data tables of the scope so they
		// never fail with CHECK/UNIQUE/REF errors unnecessarily, while still
		// exercising OCC commit conflict checks on the paginated read range.
		table = p.TableFor(rng, tn)
	}
	s, _ := p.Insert(rng, table, 0, tn)
	return []history.Step{s}
}
