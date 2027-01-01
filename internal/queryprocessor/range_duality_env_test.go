package queryprocessor

import (
	"bytes"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type rdNodeEnv struct {
	env     *env
	p       *Processor
	clk     *monoStepClock
	cluster *rdCluster
}

func openRDNodeEnv(t *testing.T, c *rdCluster) *rdNodeEnv {
	t.Helper()
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	ne := &rdNodeEnv{env: e, p: p, cluster: c}
	ne.execDDL(t, "CREATE TENANT TYPE IF NOT EXISTS "+rdTenantType+" AS STRING")
	ne.execDDL(t, c.createDDL()...)
	for _, ten := range c.allTenants() {
		if sqls := c.seedSQLs[ten]; len(sqls) > 0 {
			ne.execBatch(t, ten, sqls...)
		}
	}
	return ne
}

func (e *rdNodeEnv) tenant(t *testing.T, id string) tenant.Key {
	t.Helper()
	if id == "" {
		return tenant.Key{}
	}
	tk, err := e.p.ResolveTenant(t.Context(), rdTenantType, id, dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatalf("ResolveTenant(%q): %v", id, err)
	}
	return tk
}

func (e *rdNodeEnv) execDDL(t *testing.T, sqls ...string) {
	t.Helper()
	steps := make([]Step, len(sqls))
	for i, s := range sqls {
		steps[i] = Step{SQL: s}
	}
	if _, _, err := e.p.ExecuteCatalogTx(t.Context(), steps, nil, nil); err != nil {
		t.Fatalf("DDL %v: %v", sqls, err)
	}
}

func (e *rdNodeEnv) execBatch(t *testing.T, ten string, sqls ...string) {
	t.Helper()
	steps := make([]Step, len(sqls))
	for i, s := range sqls {
		steps[i] = Step{SQL: s}
	}
	if _, err := e.p.ExecuteTx(t.Context(), e.tenant(t, ten), steps, nil, nil); err != nil {
		t.Fatalf("ExecuteTx(%q, %v): %v", ten, sqls, err)
	}
}

func (e *rdNodeEnv) resetTenant(t *testing.T, ten string) {
	t.Helper()
	e.execBatch(t, ten, "TRUNCATE TABLE c_ref", "TRUNCATE TABLE c_lead", "TRUNCATE TABLE p", "TRUNCATE TABLE nb")
	if sqls := e.cluster.seedSQLs[ten]; len(sqls) > 0 {
		e.execBatch(t, ten, sqls...)
	}
}

func (e *rdNodeEnv) explain(t *testing.T, ten string, spec *rdStmtSpec, pageSize uint32) ([]plan.Read, error) {
	t.Helper()
	var sk rdSink
	tenID := e.tenant(t, ten)
	params := rdToParamMap(t, spec)
	if pageSize > 0 {
		if _, err := e.p.QueryPage(t.Context(), tenID, "EXPLAIN "+spec.sql, params, pageSize, "", &sk); err != nil {
			return nil, fmt.Errorf("EXPLAIN(pageSize=%d) %q: %w", pageSize, spec.sql, err)
		}
	} else if err := e.p.Query(t.Context(), tenID, "EXPLAIN "+spec.sql, params, &sk); err != nil {
		return nil, fmt.Errorf("EXPLAIN %q: %w", spec.sql, err)
	}
	out := make([]plan.Read, len(sk.rows))
	for i, row := range sk.rows {
		str := func(v types.Value) string {
			if v.IsNull() {
				return ""
			}
			return v.AsString()
		}
		rcols := make([]string, len(row[5].Elems()))
		for j, el := range row[5].Elems() {
			rcols[j] = el.AsString()
		}
		order := plan.NotPaged
		if !row[10].IsNull() {
			order = plan.HeapPage
			if row[10].AsBool() {
				order = plan.KeyOrderedPage
			}
		}
		var scope plan.ReadScope
		switch str(row[8]) {
		case "ADAPTIVE":
			scope = plan.ScopeAdaptive
		case "CANDIDATES":
			scope = plan.ScopeCandidates
		}
		out[i] = plan.Read{
			ReadName: catalog.ReadName{
				ObjectType:   row[0].AsString(),
				Schema:       row[1].AsString(),
				Object:       row[2].AsString(),
				KeyType:      str(row[3]),
				KeyName:      str(row[4]),
				RangeColumns: rcols,
				Path:         str(row[6]),
			},
			Optional:   row[7].AsBool(),
			Scope:      scope,
			SortBranch: str(row[9]),
			Order:      order,
		}
	}
	return out, nil
}

func (e *rdNodeEnv) openDirectTx(t *testing.T, ten string) *txn.Tx {
	t.Helper()
	view, err := e.env.machine.Views().View()
	if err != nil {
		t.Fatalf("open view: %v", err)
	}
	catVers := catalog.NewVersions()
	cv := catVers.Take(view.CatalogVersion())
	snap := &rdDirectSnapshot{View: view, cv: cv, cats: catVers, taken: t0}
	req := account.NewRequest(t.Context(), e.tenant(t, ten), account.User)
	return txn.New(snap, &rdDirectLeader{nextRowID: 10000}, req)
}

func (e *rdNodeEnv) runDirectTx(t *testing.T, ten string, steps []*rdStmtSpec, pageToken string, scanLimit access.PageScanLimit, query bool) (*txn.Tx, exec.Result, error) {
	t.Helper()
	tx := e.openDirectTx(t, ten)
	var lastRes exec.Result
	for i, st := range steps {
		acct, err := tx.BeginStatement(i)
		if err != nil {
			_ = tx.Close()
			return nil, exec.Result{}, fmt.Errorf("direct begin step %d: %w", i, err)
		}
		parsed, perr := syntax.ParseCanonical(st.sql)
		if perr != nil {
			_ = tx.Close()
			return nil, exec.Result{}, fmt.Errorf("direct parse %q: %w", st.sql, perr)
		}
		params := rdToParamMap(t, st)
		isLast := i == len(steps)-1
		paginated := isLast && st.pageSize > 0
		reads := catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) })
		cat := bind.Catalog{Uses: tx.Catalog(), Reads: reads, Snapshot: tx.SnapshotCatalog()}
		bound, err := bind.Bind(parsed, cat, bind.Request{Scope: bind.ScopeOf(tx.Tenant()), Paginated: paginated, Query: query, ReadOnly: query})
		if err != nil {
			_ = tx.Close()
			return nil, exec.Result{}, fmt.Errorf("direct bind %q: %w", st.sql, err)
		}
		values := make([]types.Value, len(bound.Params))
		for id, prm := range bound.Params {
			values[id] = types.Null()
			if slot := params[prm.Name]; slot.State != bind.ParamOmitted {
				values[id] = slot.Value
			}
		}
		omitted, err := bind.MaskOf(bound.Optionals, bound.Params, func(id int) bool { return params[bound.Params[id].Name].State == bind.ParamOmitted })
		if err != nil {
			_ = tx.Close()
			return nil, exec.Result{}, fmt.Errorf("direct params %q: %w", st.sql, err)
		}
		var pr exec.PageRequest
		if paginated {
			dh, ok := e.p.router.DatabaseHistory().Get()
			if !ok {
				_ = tx.Close()
				return nil, exec.Result{}, fmt.Errorf("database history is not initialized")
			}
			pr = exec.PageRequest{
				Size:        st.pageSize,
				Token:       pageToken,
				Fingerprint: exec.QueryFingerprint(dh, parsed, params, tx.Tenant()),
				ScanLimit:   scanLimit,
			}
		}
		res, err := exec.ExecutePage(tx, acct, plan.Build(bound.Statement), &bind.ParamValues{Values: values, Omitted: omitted}, rdDirectExecLeader{}, pr)
		if err != nil {
			_ = tx.Close()
			return nil, exec.Result{}, fmt.Errorf("direct exec %q: %w", st.sql, err)
		}
		lastRes = res
	}
	return tx, lastRes, nil
}

func (e *rdNodeEnv) collectWrites(t *testing.T, mut rdMutation) ([]commitrequest.Range, error) {
	t.Helper()
	txB := e.openDirectTx(t, mut.tenant)
	defer func() { _ = txB.Close() }()
	for i, sql := range mut.sqls {
		acct, err := txB.BeginStatement(i)
		if err != nil {
			return nil, fmt.Errorf("direct TxB begin %d: %w", i, err)
		}
		parsed, perr := syntax.ParseCanonical(sql)
		if perr != nil {
			return nil, fmt.Errorf("direct TxB parse %q: %w", sql, perr)
		}
		reads := catalog.Get(func(key []byte) ([]byte, bool, error) { return txB.Get(nil, key) })
		cat := bind.Catalog{Uses: txB.Catalog(), Reads: reads, Snapshot: txB.SnapshotCatalog()}
		bound, err := bind.Bind(parsed, cat, bind.Request{Scope: bind.ScopeOf(txB.Tenant())})
		if err != nil {
			return nil, fmt.Errorf("direct TxB bind %q: %w", sql, err)
		}
		if _, err := exec.Execute(txB, acct, plan.Build(bound.Statement), nil, rdDirectExecLeader{}); err != nil {
			return nil, fmt.Errorf("direct TxB exec %q: %w", sql, err)
		}
	}
	reqB, _, err := txB.Request()
	if err != nil {
		return nil, fmt.Errorf("txB.Request: %w", err)
	}
	allWrites := slices.Clone(reqB.Writes)
	for _, be := range reqB.BitmapEdits {
		allWrites = append(allWrites, commitrequest.Point(be.Key))
	}
	return allWrites, nil
}

func (e *rdNodeEnv) checkDirectConflict(t *testing.T, txA *txn.Tx, reqAReads []commitrequest.Range, mut rdMutation) (bool, int, map[string]string, error) {
	t.Helper()
	allWrites, err := e.collectWrites(t, mut)
	if err != nil {
		return false, -1, nil, err
	}
	return rdFirstOverlap(txA, reqAReads, allWrites)
}

func rdAnyOverlap(reads, writes []commitrequest.Range) bool {
	for _, rr := range reads {
		for _, wr := range writes {
			if rdReadOverlaps(rr, wr) {
				return true
			}
		}
	}
	return false
}

func rdFirstOverlap(txA *txn.Tx, reads, writes []commitrequest.Range) (bool, int, map[string]string, error) {
	for ri, rr := range reads {
		for _, wr := range writes {
			if rdReadOverlaps(rr, wr) {
				conf := txA.Conflicted(ri)
				return true, conf.Step, rdReadNameToMeta(conf.Name, conf.Step), nil
			}
		}
	}
	return false, -1, nil, nil
}

func rdReadOverlaps(rr, wr commitrequest.Range) bool {
	if rr.Upper != nil && bytes.Compare(wr.Lower, rr.Upper) >= 0 {
		return false
	}
	if wr.Upper != nil && bytes.Compare(rr.Lower, wr.Upper) >= 0 {
		return false
	}
	if rr.ReverseRows == nil {
		return true
	}
	if !rdIsPointRange(wr) {
		return true
	}
	if !bytes.HasPrefix(wr.Lower, rr.ReversePrefix) {
		return false
	}
	rowID, ok := tablekey.DecodeBitmapReverseSuffix(wr.Lower[len(rr.ReversePrefix):])
	return ok && rr.ReverseRows.Contains(uint64(rowID))
}

func rdIsPointRange(rr commitrequest.Range) bool {
	return len(rr.Upper) == len(rr.Lower)+1 && rr.Upper[len(rr.Lower)] == 0x00 && bytes.Equal(rr.Upper[:len(rr.Lower)], rr.Lower)
}

func rdReadNameToMeta(n catalog.ReadName, step int) map[string]string {
	m := map[string]string{
		"objectType":   "TABLE",
		"objectName":   n.Schema + "." + n.Object,
		"keyType":      n.KeyType,
		"rangeColumns": strings.Join(n.RangeColumns, ","),
		"stepIndex":    strconv.Itoa(step),
	}
	if n.KeyName != "" {
		m["keyName"] = n.KeyName
	}
	if n.Path != "" {
		m["path"] = n.Path
	}
	return m
}

type rdHarness struct {
	cluster    *rdCluster
	main       *rdNodeEnv
	serial     *rdNodeEnv
	modelCat   *sqlmodel.Catalog
	idToName   map[ids.ObjectID]string
	tablesByID map[ids.ObjectID]*catalog.Table
	logSeq     int64
}

func newRDHarness(t *testing.T, mode rdMode, seed uint64) *rdHarness {
	t.Helper()
	// Create the tenant type first so its assigned TenantTypeID drives bucket synthesis.
	eMain := newEnv(t, true)
	clkMain := &monoStepClock{wall: t0}
	pMain := eMain.start(t, clkMain)
	if _, _, err := pMain.ExecuteCatalogTx(t.Context(), []Step{{SQL: "CREATE TENANT TYPE IF NOT EXISTS " + rdTenantType + " AS STRING"}}, nil, nil); err != nil {
		t.Fatalf("create tenant type: %v", err)
	}
	txProbe, err := pMain.ResolveTenant(t.Context(), rdTenantType, "x", dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatalf("resolve probe tenant: %v", err)
	}
	c := newRDCluster(seed, mode, txProbe.TypeID())
	main := &rdNodeEnv{env: eMain, p: pMain, clk: clkMain, cluster: c}
	main.execDDL(t, c.createDDL()...)
	for _, ten := range c.allTenants() {
		if sqls := c.seedSQLs[ten]; len(sqls) > 0 {
			main.execBatch(t, ten, sqls...)
		}
	}
	serial := openRDNodeEnv(t, c)
	// Share main's DatabaseHistory on serial so page_token values issued by main validate on serial.
	mainHist, ok := main.p.router.DatabaseHistory().Get()
	if !ok {
		t.Fatal("main router has no database history")
	}
	serialIdent, err := randomStampIdentity(mainHist)
	if err != nil {
		t.Fatalf("randomStampIdentity: %v", err)
	}
	serial.p.router = rdSharedHistoryRouter{ShardRouter: serial.p.router, identity: opt.Some(serialIdent)}
	h := &rdHarness{cluster: c, main: main, serial: serial, idToName: map[ids.ObjectID]string{}, tablesByID: map[ids.ObjectID]*catalog.Table{}}
	h.buildModelState(t)
	return h
}

func (h *rdHarness) lookupTable(name string) (*catalog.Table, bool, error) {
	view, err := h.main.env.machine.Views().View()
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = view.Close() }()
	r := catalog.Get(view.Get)
	nt, found, err := r.Name(catalog.PublicID, name)
	if err != nil || !found {
		return nil, found, err
	}
	d, found, err := r.Descriptor(nt.ID)
	if err != nil || !found {
		return nil, found, err
	}
	tbl, ok := d.(*catalog.Table)
	return tbl, ok, nil
}

func (h *rdHarness) buildModelState(t *testing.T) {
	t.Helper()
	cat := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	view, err := h.main.env.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = view.Close() }()
	r := catalog.Get(view.Get)
	for _, tnName := range []string{"p_id", rdTenantType} {
		nt, found, err := r.Name(catalog.PublicID, tnName)
		if err != nil || !found {
			t.Fatalf("lookup type %s: found=%v err=%v", tnName, found, err)
		}
		d, found, err := r.Descriptor(nt.ID)
		if err != nil || !found {
			t.Fatalf("descriptor %s: found=%v err=%v", tnName, found, err)
		}
		cat.PutType(tnName, d.(*catalog.NominalType))
	}
	for _, name := range h.cluster.tableOrder {
		nt, found, err := r.Name(catalog.PublicID, name)
		if err != nil || !found {
			t.Fatalf("lookup table %s: found=%v err=%v", name, found, err)
		}
		d, found, err := r.Descriptor(nt.ID)
		if err != nil || !found {
			t.Fatalf("descriptor %s: found=%v err=%v", name, found, err)
		}
		tbl := d.(*catalog.Table)
		if err := cat.PutTable(name, tbl); err != nil {
			t.Fatal(err)
		}
		h.idToName[tbl.ID] = name
		h.tablesByID[tbl.ID] = tbl
	}
	h.modelCat = cat
}

func (h *rdHarness) preparePageToken(t *testing.T, sc *rdScenario) (string, error) {
	t.Helper()
	if sc.pageMode == rdPageNone || sc.primePages == 0 {
		return "", nil
	}
	tenID := h.main.tenant(t, sc.tenant)
	params := rdToParamMap(t, sc.target)
	var tok, prevTok string
	for pIdx := range sc.primePages {
		var sk rdSink
		tokens, err := h.main.p.QueryPage(t.Context(), tenID, sc.target.sql, params, sc.pageSize, tok, &sk)
		if err != nil {
			return "", fmt.Errorf("prime page %d: %w", pIdx, err)
		}
		prevTok = tokens.Prev
		tok = tokens.Next
	}
	if sc.pageMode == rdPageReversePrev {
		if prevTok == "" {
			return "", fmt.Errorf("prime pages (%d) for %s produced empty prev token", sc.primePages, sc.name)
		}
		return prevTok, nil
	}
	return tok, nil
}

func (h *rdHarness) buildPageWindow(t *testing.T, sc *rdScenario, res exec.Result) *rdPageWindow {
	t.Helper()
	if sc.pageMode == rdPageNone {
		return nil
	}
	stmt := sc.target
	tbl := h.cluster.tables[stmt.table]
	// Drain full ordered result on main snapshot via QueryPage using the unpaginated order.
	allRows := h.drainAllRows(t, h.main, sc.tenant, stmt, "")
	if len(allRows) == 0 || len(res.Rows) == 0 {
		return nil
	}
	pageRows := rdTypesToRDValues(t, rdColTypes(res.Columns), res.Rows)
	// Match pageRows inside allRows by row equality (IDs are unique in every generated table).
	findRow := func(target []rdValue) int {
		for i, r := range allRows {
			if len(r) == len(target) {
				eq := true
				for j := range r {
					if !r[j].equal(target[j]) {
						eq = false
						break
					}
				}
				if eq {
					return i
				}
			}
		}
		return -1
	}
	// Map projected row back to full table seed row using PK (always present in paginated queries).
	idPosInProj := -1
	for i, c := range stmt.projCols {
		if c == tbl.pk[0] {
			idPosInProj = i
			break
		}
	}
	fullRowOf := func(projRow []rdValue) []rdValue {
		if idPosInProj < 0 {
			return nil
		}
		pkVal := projRow[idPosInProj]
		for _, sr := range h.cluster.seedRows[sc.tenant][tbl.name] {
			if sr[tbl.pk[0]].equal(pkVal) {
				return sr
			}
		}
		return nil
	}
	firstIdx := findRow(pageRows[0])
	lastIdx := findRow(pageRows[len(pageRows)-1])
	pw := &rdPageWindow{orderCol: -1}
	if len(stmt.orderBy) > 0 {
		pw.orderCol = stmt.orderBy[0].col
		pw.orderIsPK = tbl.isPKCol(pw.orderCol)
		for _, u := range tbl.uniques {
			if len(u.columns) > 0 && u.columns[0] == pw.orderCol {
				pw.orderIsUniq = true
				pw.uniqName = u.name
			}
		}
	}
	if firstIdx >= 0 && lastIdx >= firstIdx {
		for i := firstIdx; i <= lastIdx; i++ {
			if fr := fullRowOf(allRows[i]); fr != nil {
				pw.windowRows = append(pw.windowRows, fr)
			}
		}
		switch sc.pageMode {
		case rdPageReversePrev:
			if lastIdx+1 < len(allRows) {
				pw.beforeStart = fullRowOf(allRows[lastIdx+1])
			}
			if firstIdx > 0 {
				pw.lookaheadRow = fullRowOf(allRows[firstIdx-1])
				pw.hasMoreAfter = firstIdx >= 2
			}
			if firstIdx >= 2 {
				pw.pastStopRow = fullRowOf(allRows[firstIdx-2])
			}
		case rdPageByteCutoff:
			if firstIdx > 0 {
				pw.beforeStart = fullRowOf(allRows[firstIdx-1])
			}
			if lastIdx+1 < len(allRows) {
				pw.cutoffRow = fullRowOf(allRows[lastIdx+1])
			}
		case rdPageNone, rdPageForwardFirst, rdPageForwardFollow, rdPageNonKeyOrderHeap:
			if firstIdx > 0 {
				pw.beforeStart = fullRowOf(allRows[firstIdx-1])
			}
			if lastIdx+1 < len(allRows) {
				pw.lookaheadRow = fullRowOf(allRows[lastIdx+1])
				pw.hasMoreAfter = lastIdx+2 < len(allRows)
			}
			if lastIdx+2 < len(allRows) {
				pw.pastStopRow = fullRowOf(allRows[lastIdx+2])
			}
		}
	}
	return pw
}

func (h *rdHarness) drainAllRows(t *testing.T, ne *rdNodeEnv, ten string, stmt *rdStmtSpec, startTok string) [][]rdValue {
	t.Helper()
	tenID := ne.tenant(t, ten)
	params := rdToParamMap(t, stmt)
	tok := startTok
	var all [][]rdValue
	for range 200 {
		var sk rdSink
		tokens, err := ne.p.QueryPage(t.Context(), tenID, stmt.sql, params, max(stmt.pageSize, 100), tok, &sk)
		if err != nil {
			t.Fatalf("drainAllRows(%q): %v", stmt.sql, err)
		}
		if len(sk.cols) > 0 {
			all = append(all, rdTypesToRDValues(t, rdColTypes(sk.cols), sk.rows)...)
		}
		if tokens.Next == "" {
			break
		}
		tok = tokens.Next
	}
	return all
}

func (h *rdHarness) drainAllRowsDirect(t *testing.T, ne *rdNodeEnv, ten string, steps []*rdStmtSpec, startTok string, isReverse bool) [][]rdValue {
	t.Helper()
	tok := startTok
	var all [][]rdValue
	for range 200 {
		tx, res, err := ne.runDirectTx(t, ten, steps, tok, access.UnlimitedPageScan(), true)
		if err != nil {
			if tx != nil {
				_ = tx.Close()
			}
			t.Fatalf("drainAllRowsDirect(%q): %v", steps[len(steps)-1].sql, err)
		}
		_ = tx.Close()
		page := rdTypesToRDValues(t, rdColTypes(res.Columns), res.Rows)
		if isReverse {
			all = append(page, all...)
			if res.PrevPageToken == "" {
				break
			}
			tok = res.PrevPageToken
		} else {
			all = append(all, page...)
			if res.NextPageToken == "" {
				break
			}
			tok = res.NextPageToken
		}
	}
	return all
}

func (h *rdHarness) verifyCutSoundness(t *testing.T, sc *rdScenario, inputTok string, scanLimit access.PageScanLimit, txBMut rdMutation, gotRes exec.Result, isReverse bool) error {
	t.Helper()
	h.serial.execBatch(t, txBMut.tenant, txBMut.sqls...)
	serialTx, serialRes, err := h.serial.runDirectTx(t, sc.tenant, sc.allSteps(), inputTok, scanLimit, false)
	if serialTx != nil {
		_ = serialTx.Close()
	}
	if err != nil {
		return fmt.Errorf("serial cut TxA failed: %w", err)
	}
	full := h.drainAllRowsDirect(t, h.serial, sc.tenant, sc.allSteps(), inputTok, isReverse)
	gotRows := rdTypesToRDValues(t, rdColTypes(gotRes.Columns), gotRes.Rows)
	// 1. Prefix (or suffix for reverse/prev page) of commit-time full drain.
	if len(gotRows) > len(full) {
		return fmt.Errorf("cut rows (%d) longer than full drain (%d)", len(gotRows), len(full))
	}
	if isReverse {
		off := len(full) - len(gotRows)
		if !rdRowsEqual(gotRows, full[off:]) {
			return fmt.Errorf("reverse cut rows %v are not a suffix of full drain %v", gotRows, full)
		}
		if gotRes.PrevPageToken == "" && !rdRowsEqual(gotRows, full) {
			return fmt.Errorf("empty prev_page_token but rows %v != full %v", gotRows, full)
		}
		if gotRes.PrevPageToken != "" {
			rest := h.drainAllRowsDirect(t, h.serial, sc.tenant, sc.allSteps(), gotRes.PrevPageToken, true)
			joined := append(slices.Clone(rest), gotRows...)
			if !rdRowsEqual(joined, full) {
				return fmt.Errorf("drain(prev_page_token) + rows != full drain")
			}
		}
		if (gotRes.NextPageToken != "") != (serialRes.NextPageToken != "") {
			return fmt.Errorf("opposite next_page_token presence mismatch: got=%t serial=%t", gotRes.NextPageToken != "", serialRes.NextPageToken != "")
		}
		return nil
	}
	if !rdRowsEqual(gotRows, full[:len(gotRows)]) {
		return fmt.Errorf("cut rows %v are not a prefix of full drain %v", gotRows, full)
	}
	if gotRes.NextPageToken == "" && !rdRowsEqual(gotRows, full) {
		return fmt.Errorf("empty next_page_token but rows %v != full %v", gotRows, full)
	}
	if gotRes.NextPageToken != "" {
		rest := h.drainAllRowsDirect(t, h.serial, sc.tenant, sc.allSteps(), gotRes.NextPageToken, false)
		joined := append(slices.Clone(gotRows), rest...)
		if !rdRowsEqual(joined, full) {
			return fmt.Errorf("rows + drain(next_page_token) != full drain")
		}
	}
	if (gotRes.PrevPageToken != "") != (serialRes.PrevPageToken != "") {
		return fmt.Errorf("opposite prev_page_token presence mismatch: got=%t serial=%t", gotRes.PrevPageToken != "", serialRes.PrevPageToken != "")
	}
	return nil
}

func (h *rdHarness) newModelState() (*sqlmodel.State, error) {
	st := sqlmodel.NewState(h.modelCat)
	for _, ten := range h.cluster.allTenants() {
		for _, name := range h.cluster.tableOrder {
			if name == "log" {
				continue
			}
			tbl, ok := h.modelCat.Table(name)
			if !ok {
				return nil, fmt.Errorf("model missing table %s", name)
			}
			def := h.cluster.tables[name]
			for _, row := range h.cluster.seedRows[ten][name] {
				vals := make([]sqlmodel.Value, len(tbl.Columns))
				for ci, col := range tbl.Columns {
					pos := def.colPos(col.Name)
					if pos < 0 {
						return nil, fmt.Errorf("table %s missing column %s", name, col.Name)
					}
					vals[ci] = row[pos].toHistory()
				}
				if err := st.Put(tbl.ID, vals); err != nil {
					return nil, fmt.Errorf("model Put(%s): %w", name, err)
				}
			}
		}
	}
	return st, nil
}

var (
	rdCastEmptyArrRe = regexp.MustCompile(`CAST\(ARRAY\[\] AS Array\((?:DECIMAL\(\d+,\s*\d+\)|[^)]+)\)\)`)
	rdCastArrRe      = regexp.MustCompile(`CAST\((ARRAY\[[^\]]+\]) AS Array\((?:DECIMAL\(\d+,\s*\d+\)|[^)]+)\)\)`)
	rdCastNullArrRe  = regexp.MustCompile(`CAST\(NULL AS Array\((?:DECIMAL\(\d+,\s*\d+\)|[^)]+)\)\)`)
	rdHasEmptyArrRe  = regexp.MustCompile(`has\(CAST\(ARRAY\[\] AS Array\((?:DECIMAL\(\d+,\s*\d+\)|[^)]+)\)\),\s*([a-zA-Z0-9_.]+)\)`)
	rdParamRe        = regexp.MustCompile(`\$p([0-9]+)`)
)

// rdInlineOutsideOptional replaces $pN with its SQL literal only outside
// OPTIONAL (...) clauses so sqlmodel retains every OPTIONAL control parameter.
func rdInlineOutsideOptional(sql string, spec *rdStmtSpec, decimalOnly bool) string {
	var b strings.Builder
	optDepth := 0
	for i := 0; i < len(sql); {
		if optDepth == 0 && strings.HasPrefix(sql[i:], "OPTIONAL (") {
			b.WriteString("OPTIONAL (")
			i += len("OPTIONAL (")
			optDepth = 1
			continue
		}
		if optDepth > 0 {
			switch sql[i] {
			case '(':
				optDepth++
			case ')':
				optDepth--
			}
			b.WriteByte(sql[i])
			i++
			continue
		}
		if loc := rdParamRe.FindStringSubmatchIndex(sql[i:]); loc != nil && loc[0] == 0 {
			tok := sql[i : i+loc[1]]
			idx, err := strconv.Atoi(sql[i+loc[2] : i+loc[3]])
			if err == nil && idx >= 1 && idx <= len(spec.params) && !spec.absent[idx-1] {
				v := spec.params[idx-1]
				if !decimalOnly || (v.kind == sqltypes.Decimal && !v.null) {
					b.WriteString(v.sql())
					i += loc[1]
					continue
				}
			}
			b.WriteString(tok)
			i += loc[1]
			continue
		}
		b.WriteByte(sql[i])
		i++
	}
	return b.String()
}

// rdPrepareModelSQL adapts Array CAST forms and parameter-typed literals
// unsupported by sqlmodel without modifying the SQL executed against the engine.
func rdPrepareModelSQL(sql string, spec *rdStmtSpec) (*syntax.Parsed, []history.Value, error) {
	extra := map[string]history.Value{}
	n := 0
	if !strings.HasPrefix(sql, "INSERT ") && spec.sw == nil {
		sql = rdInlineOutsideOptional(sql, spec, strings.Contains(sql, "OPTIONAL "))
	}
	if strings.HasPrefix(sql, "INSERT ") {
		sql = rdCastEmptyArrRe.ReplaceAllStringFunc(sql, func(string) string {
			n++
			name := fmt.Sprintf("rde%d", n)
			extra[name] = history.ArrayValue()
			return "$" + name
		})
	} else {
		// Match SQL semantics of has(empty_array, col): NULL when col is NULL, else FALSE.
		sql = rdHasEmptyArrRe.ReplaceAllString(sql, "(CASE WHEN $1 IS NULL THEN NULL ELSE FALSE END)")
		sql = rdCastEmptyArrRe.ReplaceAllString(sql, "ARRAY[]")
	}
	sql = rdCastArrRe.ReplaceAllString(sql, "$1")
	sql = rdCastNullArrRe.ReplaceAllString(sql, "NULL")
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		return nil, nil, perr
	}
	params := rdToHistoryParams(parsed, spec)
	for i, name := range parsed.ParamNames {
		if v, ok := extra[name]; ok {
			params[i] = v
		}
	}
	return parsed, params, nil
}

func (h *rdHarness) verifySingleTxParity(t *testing.T, sc *rdScenario, gotRows [][]rdValue, extra ...rdMutation) error {
	t.Helper()
	stmt := sc.target
	if !stmt.isSelect() {
		return nil
	}
	st, err := h.newModelState()
	if err != nil {
		return err
	}
	for _, mut := range extra {
		for _, sql := range mut.sqls {
			parsed, params, err := rdPrepareModelSQL(sql, &rdStmtSpec{})
			if err != nil {
				return fmt.Errorf("sqlmodel parse mutation %q: %w", sql, err)
			}
			b, err := sqlmodel.BindNamed(h.modelCat, parsed, params)
			if err != nil {
				return fmt.Errorf("sqlmodel bind mutation %q: %w", sql, err)
			}
			tx := sqlmodel.NewTx(st, mut.tenant, sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
			if _, err := tx.Run(b); err != nil {
				return fmt.Errorf("sqlmodel run mutation %q: %w", sql, err)
			}
			if err := st.Apply(tx.Changes()); err != nil {
				return fmt.Errorf("sqlmodel apply mutation %q: %w", sql, err)
			}
		}
	}
	ten := sc.tenant
	if stmt.crossTenant {
		ten = ""
	}
	for _, ov := range sc.overlaySteps {
		parsed, params, err := rdPrepareModelSQL(ov.sql, ov)
		if err != nil {
			return fmt.Errorf("sqlmodel parse overlay %q: %w", ov.sql, err)
		}
		b, err := sqlmodel.BindNamed(h.modelCat, parsed, params)
		if err != nil {
			return fmt.Errorf("sqlmodel bind overlay %q: %w", ov.sql, err)
		}
		tx := sqlmodel.NewTx(st, ten, sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
		if _, err := tx.Run(b); err != nil {
			return fmt.Errorf("sqlmodel run overlay %q: %w", ov.sql, err)
		}
		if err := st.Apply(tx.Changes()); err != nil {
			return fmt.Errorf("sqlmodel apply overlay %q: %w", ov.sql, err)
		}
	}
	parsed, params, err := rdPrepareModelSQL(stmt.sql, stmt)
	if err != nil {
		return fmt.Errorf("sqlmodel parse %q: %w", stmt.sql, err)
	}
	b, err := sqlmodel.BindNamed(h.modelCat, parsed, params)
	if err != nil {
		return fmt.Errorf("sqlmodel bind %q: %w", stmt.sql, err)
	}
	tx := sqlmodel.NewTx(st, ten, sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	mRes, err := tx.Run(b)
	if err != nil {
		return fmt.Errorf("sqlmodel run %q: %w", stmt.sql, err)
	}
	gotH := rdRowsToHistory(gotRows)
	ordered := len(stmt.orderBy) > 0 || stmt.proj == rdProjCount
	if ordered && (stmt.pageMode == rdPageNone || len(stmt.orderBy) == 0) {
		if len(gotH) != len(mRes.Rows) {
			return fmt.Errorf("sqlmodel row count mismatch for %q: got=%d want=%d", stmt.sql, len(gotH), len(mRes.Rows))
		}
		for i := range mRes.Rows {
			if len(gotH[i]) != len(mRes.Rows[i]) {
				return fmt.Errorf("sqlmodel row %d width mismatch for %q", i, stmt.sql)
			}
			for j := range mRes.Rows[i] {
				if !sqlmodel.SameStoredValue(gotH[i][j], mRes.Rows[i][j]) {
					return fmt.Errorf("sqlmodel row %d col %d mismatch for %q: got=%v want=%v", i, j, stmt.sql, gotH[i][j], mRes.Rows[i][j])
				}
			}
		}
		return nil
	}
	if len(stmt.orderBy) > 0 {
		return h.verifyPaginatedOrder(st, ten, stmt, gotH, mRes.Rows)
	}
	gs := sqlmodel.ResultSet(gotH)
	ws := sqlmodel.ResultSet(mRes.Rows)
	if mRes.Limit > 0 {
		// LIMIT without ORDER BY lets the engine return any mRes.Limit rows from ws (with multiplicity).
		if len(gs) != mRes.Limit {
			return fmt.Errorf("sqlmodel LIMIT count mismatch for %q: got=%d want=%d (candidates=%v)", stmt.sql, len(gs), mRes.Limit, ws)
		}
		avail := slices.Clone(ws)
		for _, r := range gs {
			idx := slices.Index(avail, r)
			if idx < 0 {
				return fmt.Errorf("sqlmodel LIMIT row %s not in candidates %v for %q", r, ws, stmt.sql)
			}
			avail = slices.Delete(avail, idx, idx+1)
		}
		return nil
	}
	if !slices.Equal(gs, ws) {
		return fmt.Errorf("sqlmodel multiset mismatch for %q: got=%v want=%v", stmt.sql, gs, ws)
	}
	return nil
}

// verifyPaginatedOrder checks that drained rows of a paginated ORDER BY query
// follow sqlmodel's ORDER BY sort keys (including ASC/DESC and NULLS
// FIRST/LAST), comparing rows within equal sort-key tie groups as a multiset.
func (h *rdHarness) verifyPaginatedOrder(st *sqlmodel.State, ten string, stmt *rdStmtSpec, gotH, wantRows [][]history.Value) error {
	if len(gotH) != len(wantRows) {
		return fmt.Errorf("sqlmodel row count mismatch for %q: got=%d want=%d", stmt.sql, len(gotH), len(wantRows))
	}
	parsed, params, err := rdPrepareModelSQL(stmt.sql, stmt)
	if err != nil {
		return fmt.Errorf("sqlmodel parse %q (order): %w", stmt.sql, err)
	}
	q, ok := parsed.Statement.(*syntax.Query)
	if !ok {
		return fmt.Errorf("sqlmodel paginated statement %q is %T, want *syntax.Query", stmt.sql, parsed.Statement)
	}
	if q.OrderSwitch != nil {
		sw := q.OrderSwitch
		label := ""
		pIdx := slices.Index(parsed.ParamNames, sw.Param.Name)
		if pIdx >= 0 && !params[pIdx].IsOmitted() && params[pIdx].String != nil {
			label = *params[pIdx].String
		} else if sw.Default != nil {
			label = sw.Default.Text.Raw()
		} else {
			return fmt.Errorf("ORDER BY SWITCH parameter $%s missing with no DEFAULT in %q", sw.Param.Name, stmt.sql)
		}
		idx := slices.IndexFunc(sw.Branches, func(br *syntax.OrderWhen) bool {
			return br.Label.Text.Raw() == label
		})
		if idx < 0 {
			return fmt.Errorf("ORDER BY SWITCH label %q not found in %q", label, stmt.sql)
		}
		q.OrderBy = sw.Branches[idx].OrderBy
		q.OrderSwitch = nil
	}
	bPage, err := sqlmodel.BindNamed(h.modelCat, parsed, params)
	if err != nil {
		return fmt.Errorf("sqlmodel bind %q (order): %w", stmt.sql, err)
	}
	txPage := sqlmodel.NewTx(st, ten, sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	paged, err := txPage.Page(bPage)
	if err != nil {
		return fmt.Errorf("sqlmodel page %q (order): %w", stmt.sql, err)
	}
	if len(gotH) != len(paged.Rows) {
		return fmt.Errorf("sqlmodel paged row count mismatch for %q: got=%d want=%d", stmt.sql, len(gotH), len(paged.Rows))
	}
	k := len(q.OrderBy)
	equalKeys := func(a, b []sqlmodel.Value) (bool, error) {
		for j := range k {
			o := q.OrderBy[j]
			nf := o.Desc
			switch o.Nulls {
			case syntax.NullsFirst:
				nf = true
			case syntax.NullsLast:
				nf = false
			}
			c, err := sqlmodel.SortOrder(a[j], b[j], o.Desc, nf)
			if err != nil {
				return false, err
			}
			if c != 0 {
				return false, nil
			}
		}
		return true, nil
	}
	for start := 0; start < len(paged.Rows); {
		end := start + 1
		for end < len(paged.Rows) {
			eq, err := equalKeys(paged.Rows[start].Key, paged.Rows[end].Key)
			if err != nil {
				return fmt.Errorf("sqlmodel SortOrder %q: %w", stmt.sql, err)
			}
			if !eq {
				break
			}
			end++
		}
		wantGroup := make([][]history.Value, end-start)
		for i := range wantGroup {
			wantGroup[i] = paged.Rows[start+i].Values
		}
		gs := sqlmodel.ResultSet(gotH[start:end])
		ws := sqlmodel.ResultSet(wantGroup)
		if !slices.Equal(gs, ws) {
			return fmt.Errorf("sqlmodel paginated order mismatch for %q group [%d:%d] (key=%v): got=%v want=%v", stmt.sql, start, end, paged.Rows[start].Key[:k], gs, ws)
		}
		start = end
	}
	return nil
}

func (h *rdHarness) checkAttribution(txA *txn.Tx, reqAReads []commitrequest.Range, expRows []plan.Read, sc *rdScenario) []string {
	var errs []string
	omittedOnly := rdOmittedOnlyCols(h.cluster.tables[sc.target.table], sc.target)
	for ri, rr := range reqAReads {
		kind, kindOK := keys.KindOf(rr.Lower)
		if !kindOK {
			errs = append(errs, fmt.Sprintf("read %d lower key %x has unknown keyspace kind", ri, rr.Lower))
			continue
		}
		isTableKeyspace := kind == keys.TableRow || kind == keys.RowIdMap || kind == keys.IndexEntry || kind == keys.UniqueEntry
		conf := txA.Conflicted(ri)
		if !conf.Named {
			if isTableKeyspace {
				if tblName, isLog := h.tableNameOfKey(rr.Lower, kind); isLog && tblName == "log" {
					continue
				}
				errs = append(errs, fmt.Sprintf("read %d on table keyspace %v (%x) is unnamed", ri, kind, rr.Lower))
			}
			continue
		}
		if conf.Name.Definition || conf.Name.ObjectType != catalog.ObjectTable || conf.Name.Object == "log" {
			continue
		}
		if conf.Step != len(sc.overlaySteps) {
			continue
		}
		// (a) Physical keyspace and decoded table/index/constraint/direction byte match conf.Name.
		if msg := h.verifyReadSpan(rr, kind, conf.Name, sc); msg != "" {
			errs = append(errs, fmt.Sprintf("read %d: %s", ri, msg))
		}
		// (b) Every read source name matches a non-omitted EXPLAIN row.
		// DML writes also record their own row/constraint check key with empty Path,
		// which EXPLAIN intentionally omits.
		isDMLOwnKey := !sc.target.isSelect() && conf.Name.Path == "" && conf.Name.Object == sc.target.table &&
			(conf.Name.KeyType == "PRIMARY_KEY" || conf.Name.KeyType == "UNIQUE")
		matched := isDMLOwnKey
		for _, er := range expRows {
			if rdSameReadName(er.ReadName, conf.Name) {
				matched = true
				break
			}
		}
		if !matched {
			errs = append(errs, fmt.Sprintf("read %d source %+v matches no EXPLAIN row in %+v", ri, conf.Name, expRows))
		}
		// Verify omitted-only OPTIONAL column was not read.
		for _, col := range omittedOnly {
			colName := h.cluster.tables[sc.target.table].columns[col].name
			if conf.Name.KeyType == "INDEX" && conf.Name.KeyName == colName {
				errs = append(errs, fmt.Sprintf("read %d unexpectedly scanned index of omitted OPTIONAL column %s", ri, colName))
			}
		}
	}
	return errs
}

func (h *rdHarness) catalogTableByName(name string) (*catalog.Table, bool) {
	for id, n := range h.idToName {
		if n == name {
			tbl, ok := h.tablesByID[id]
			return tbl, ok
		}
	}
	return nil, false
}

func (h *rdHarness) checkPinnedExplain(sc *rdScenario, expRows []plan.Read, cov *rdCoverage) []string {
	want, pinned := rdPinnedExplainTable(sc.name)
	if !pinned {
		return nil
	}
	if cov != nil {
		cov.totals["explain_pinned"]++
	}
	if len(expRows) != len(want) {
		return []string{fmt.Sprintf("pinned EXPLAIN len=%d want=%d: got=%+v want=%+v", len(expRows), len(want), expRows, want)}
	}
	var errs []string
	for i := range want {
		g, w := expRows[i], want[i]
		if g.ObjectType != w.ObjectType || g.Schema != w.Schema || g.Object != w.Object ||
			g.KeyType != w.KeyType || g.KeyName != w.KeyName || g.Path != w.Path ||
			g.Optional != w.Optional || g.SortBranch != w.SortBranch || g.Order != w.Order ||
			!slices.Equal(g.RangeColumns, w.RangeColumns) {
			errs = append(errs, fmt.Sprintf("pinned EXPLAIN row %d mismatch: got=%+v want=%+v", i, g, w))
		}
	}
	return errs
}
