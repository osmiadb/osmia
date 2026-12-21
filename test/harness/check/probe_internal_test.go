package check

import (
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestProbeOutcomeCommitOnlyOnWinner(t *testing.T) {
	baseViolation := history.Violation{Check: history.CheckNameHistory, Invariant: "TX-2", Message: "existing"}
	baseRead := entryReadCheck{LSN: 1, Op: 0, Step: 0, What: "read"}
	basePage := entryPageCheck{LSN: 1, Op: 0, Step: 1}
	baseOrigin := history.TimestampValue(10, 0)
	c := &TxChecker{
		findings: *checkcore.NewFindings([]history.Violation{baseViolation}, Scenes{SceneManagerAndReports: 2}),
		probes:   probecheck.NewChecker(0),
	}
	var seedProbe ProbeOutcome
	seedProbe.AddRead(baseRead)
	seedProbe.AddPage(basePage)
	seedProbe.AddNowOrigin(baseOrigin)
	var throwaway checkcore.Findings
	c.probes.CommitProbe(&throwaway, 1, seedProbe)

	var failed ProbeOutcome
	failed.AddViolation("TX-3", "mismatch on candidate")
	failed.AddRead(entryReadCheck{LSN: 2, Op: 1, Step: 0, What: "read"})
	failed.AddPage(entryPageCheck{LSN: 2, Op: 1, Step: 1})
	failed.AddScene(SceneManagerAndReports, 5)
	failed.AddNowOrigin(history.TimestampValue(99, 0))
	if failed.Clean() {
		t.Fatalf("failed probe reported clean")
	}

	// Discarding the failed probe leaves TxChecker unchanged.
	if len(c.Violations()) != 1 || c.Violations()[0] != baseViolation {
		t.Fatalf("violations mutated by failed probe: %+v", c.Violations())
	}
	if len(c.probes.EntryReads()) != 1 || !reflect.DeepEqual(c.probes.EntryReads()[0], baseRead) {
		t.Fatalf("entryReads mutated by failed probe: %+v", c.probes.EntryReads())
	}
	if len(c.probes.EntryPages()) != 1 || !reflect.DeepEqual(c.probes.EntryPages()[0], basePage) {
		t.Fatalf("entryPages mutated by failed probe: %+v", c.probes.EntryPages())
	}
	if got := c.Scenes()[SceneManagerAndReports]; got != 2 {
		t.Fatalf("scenes mutated by failed probe: got %d, want 2", got)
	}
	if len(c.probes.NowOrigins()) != 1 || !reflect.DeepEqual(c.probes.NowOrigins()[1], []history.Value{baseOrigin}) {
		t.Fatalf("nowOrigins mutated by failed probe: %+v", c.probes.NowOrigins())
	}

	// Committing the winning probe applies its exact deltas.
	var winner ProbeOutcome
	winRead := entryReadCheck{LSN: 2, Op: 1, Step: 0, What: "read"}
	winPage := entryPageCheck{LSN: 2, Op: 1, Step: 2}
	winOrigin := history.TimestampValue(20, 0)
	winner.AddRead(winRead)
	winner.AddPage(winPage)
	winner.AddScene(SceneManagerAndReports, 3)
	winner.AddScene(SceneEqualNumbers, 1)
	winner.AddScene(SceneEqualNumbers, 0)
	winner.AddNowOrigin(winOrigin)
	if !winner.Clean() {
		t.Fatalf("winning probe reported dirty: %+v", winner.Violations())
	}
	c.probes.CommitProbe(&c.findings, 2, winner)

	if len(c.Violations()) != 1 || c.Violations()[0] != baseViolation {
		t.Fatalf("violations after winner = %+v, want unchanged", c.Violations())
	}
	if len(c.probes.EntryReads()) != 2 || !reflect.DeepEqual(c.probes.EntryReads()[1], winRead) {
		t.Fatalf("entryReads after winner = %+v, want %+v appended", c.probes.EntryReads(), winRead)
	}
	if len(c.probes.EntryPages()) != 2 || !reflect.DeepEqual(c.probes.EntryPages()[1], winPage) {
		t.Fatalf("entryPages after winner = %+v, want %+v appended", c.probes.EntryPages(), winPage)
	}
	if got := c.Scenes()[SceneManagerAndReports]; got != 5 {
		t.Fatalf("SceneManagerAndReports = %d, want 5", got)
	}
	if got := c.Scenes()[SceneEqualNumbers]; got != 1 {
		t.Fatalf("SceneEqualNumbers = %d, want 1", got)
	}
	if !reflect.DeepEqual(c.probes.NowOrigins()[2], []history.Value{winOrigin}) {
		t.Fatalf("nowOrigins[2] = %+v, want %+v", c.probes.NowOrigins()[2], []history.Value{winOrigin})
	}
}

func TestCheckEntryDiscardsFailedPrimaryProbeAndKeepsWinner(t *testing.T) {
	nullInt64, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	sh := catalog.NewTable(1)
	sh.Shared = true
	sh.KeyVersion = catalog.NewTableKeyVersion
	sh.Columns = []catalog.Column{
		{ID: 1, Name: "id", Type: types.Of(types.Int64)},
		{ID: 2, Name: "v", Type: types.Of(types.Int64)},
	}
	sh.MaxColumnID = 2
	sh.PrimaryKey = catalog.PrimaryKey{Columns: []catalog.ColumnID{1}}

	ap := catalog.NewTable(2)
	ap.KeyVersion = catalog.NewTableKeyVersion
	ap.Columns = []catalog.Column{
		{ID: 1, Name: "id", Type: types.Of(types.Int64), AutoIncrement: true},
	}
	ap.MaxColumnID = 1
	ap.PrimaryKey = catalog.PrimaryKey{Columns: []catalog.ColumnID{1}}

	em := catalog.NewTable(3)
	em.KeyVersion = catalog.NewTableKeyVersion
	em.Columns = []catalog.Column{
		{ID: 1, Name: "id", Type: types.Of(types.Int64)},
		{ID: 2, Name: "m", Type: nullInt64},
	}
	em.MaxColumnID = 2
	em.PrimaryKey = catalog.PrimaryKey{Columns: []catalog.ColumnID{1}}
	em.Links = []catalog.Link{{
		ID:           1,
		Name:         "em_m",
		Columns:      []catalog.ColumnID{2},
		TargetSchema: "public",
		TargetTable:  em.ID,
		TargetName:   "em",
		Enforced:     true,
	}}
	em.IncomingTableLinks = []catalog.IncomingTableLink{{Table: em.ID, Link: 1}}

	al := catalog.NewTable(4)
	al.KeyVersion = catalog.NewTableKeyVersion
	al.Columns = []catalog.Column{
		{ID: 1, Name: "id", Type: types.Of(types.Int64)},
	}
	al.MaxColumnID = 1
	al.PrimaryKey = catalog.PrimaryKey{Columns: []catalog.ColumnID{1}}

	dst := catalog.NewTable(5)
	dst.KeyVersion = catalog.NewTableKeyVersion
	dst.Columns = []catalog.Column{
		{ID: 1, Name: "id", Type: types.Of(types.Int64)},
		{ID: 2, Name: "v", Type: types.Of(types.Int64)},
	}
	dst.MaxColumnID = 2
	dst.PrimaryKey = catalog.PrimaryKey{Columns: []catalog.ColumnID{1}}

	m := txmodel.NewModel()
	for name, tbl := range map[string]*catalog.Table{"sh": sh, "ap": ap, "em": em, "al": al, "dst": dst} {
		m.SetTable(name, tbl)
	}
	const (
		s0Old logentry.LSN = 1
		s0New logentry.LSN = 2
		lsn   logentry.LSN = 3
	)
	mustRowKey := func(tbl *catalog.Table, row []history.Value) string {
		t.Helper()
		rk, rerr := sqlmodel.RowKey(tbl, row)
		if rerr != nil {
			t.Fatal(rerr)
		}
		return rk
	}
	oldShRow := []history.Value{history.Int64Value(1), history.Int64Value(10)}
	newShRow := []history.Value{history.Int64Value(1), history.Int64Value(99)}
	m.SetVersionHistory("sh", []*txmodel.TableVersion{
		{LSN: s0Old, Table: sh, Rows: [][]history.Value{oldShRow}},
		{LSN: s0New, Table: sh, Rows: [][]history.Value{newShRow}},
	})
	newShRK := mustRowKey(sh, newShRow)
	m.PutRow(sh.ID, "sh1", txmodel.StoredRow{Key: newShRK, Values: newShRow})

	emRow1 := []history.Value{history.Int64Value(1), history.NullValue()}
	emRow2 := []history.Value{history.Int64Value(2), history.Int64Value(1)}
	emRK1 := mustRowKey(em, emRow1)
	emRK2 := mustRowKey(em, emRow2)
	for _, item := range []struct {
		raw, rk string
		row     []history.Value
	}{
		{"em1", emRK1, emRow1},
		{"em2", emRK2, emRow2},
	} {
		m.PutRow(em.ID, item.raw, txmodel.StoredRow{Key: item.rk, Values: item.row})
	}
	if err := m.BuildCatalog(); err != nil {
		t.Fatal(err)
	}

	counterKey, err := CounterKey(ap, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	rowIDCounterKey, err := tablekey.RowIdCounterKey(dst.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	at := workload.ClockStart.Add(time.Minute)
	originTV := timestampAt(workload.ClockStart)
	wantOrigin := history.TimestampValue(workload.ClockStart.Unix(), int32(workload.ClockStart.Nanosecond()))
	alAfter := al.Clone()
	alAfter.MaxColumnID++
	addedCol := catalog.Column{
		ID:      alAfter.MaxColumnID,
		Name:    "created",
		Type:    types.Of(types.Timestamp),
		Default: &catalog.Expression{SQL: "NOW()"},
	}
	nsID, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	objID, err := types.ParseName("object", "al")
	if err != nil {
		t.Fatal(err)
	}
	originBytes, err := codec.OriginDefaultIdent(catalog.KindTable, "public.al", dberr.Qualified(dberr.IdentOf(nsID), dberr.IdentOf(objID)), addedCol, originTV)
	if err != nil {
		t.Fatal(err)
	}
	addedCol.HasOriginDefault, addedCol.OriginDefault = true, originBytes
	alAfter.Columns = append(alAfter.Columns, addedCol)

	dstRow := []history.Value{history.Int64Value(1), history.Int64Value(10)}
	ch := &txmodel.EntryChanges{
		Names:       map[string]catalog.ObjectID{},
		Tables:      map[catalog.ObjectID]*catalog.Table{al.ID: alAfter},
		Stored:      map[string]txmodel.StoredRow{"dst1": {Key: mustRowKey(dst, dstRow), Values: dstRow}},
		RowTables:   map[string]*catalog.Table{"dst1": dst},
		Deletes:     [][]byte{[]byte("em1"), []byte("em2")},
		DeletedRows: map[string]txmodel.RowRef{"em1": {Table: em.ID, Key: emRK1}, "em2": {Table: em.ID, Key: emRK2}},
		Entries:     map[string]bool{},
		Counters:    map[string][]byte{},
	}

	steps := []history.Step{
		{SQL: "SELECT v FROM sh WHERE id = 1"},
		{SQL: "SELECT id FROM em ORDER BY id", PageSize: 1},
		{SQL: "SET AUTO_INCREMENT ON ap (id) = 10"},
		{SQL: "DELETE FROM em WHERE id IN (1, 2)"},
		{SQL: "ALTER TABLE al ADD COLUMN created TIMESTAMP DEFAULT NOW()"},
		{SQL: "INSERT INTO dst (id, v) SELECT id, v FROM sh WHERE id = 1"},
	}
	stmts := make([]syntax.Statement, len(steps))
	for j, st := range steps {
		p, perr := syntax.Parse(st.SQL)
		if perr != nil {
			t.Fatal(perr)
		}
		stmt, rerr := sqlmodel.Resolve(p.Statement, st.Params)
		if rerr != nil {
			t.Fatal(rerr)
		}
		stmts[j] = stmt
	}
	results := make([]history.StepResult, len(steps))
	results[0] = history.StepResult{Rows: [][]history.Value{{history.Int64Value(10)}}, MatchedCount: 1}
	op := history.Op{
		ID:       1,
		Outcome:  history.OK,
		Request:  &history.Request{Body: history.ExecuteTxRequest{Steps: steps}},
		Response: &history.Response{Results: results},
	}

	s1 := shardmap.Default().ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), "tenant-1")
	c := &TxChecker{
		ops:        []history.Op{op},
		model:      m,
		ddl:        ddlcheck.NewChecker(),
		probes:     probecheck.NewChecker(1),
		idem:       idempotency.NewTracker(1),
		tables:     tablecheck.NewTracker(),
		multiShard: true,
		shardOf:    map[logentry.LSN]ids.ShardID{lsn: s1},
		shared: sharedcheck.NewTrackerFrom(sharedcheck.Seed{
			Shard0LSNs:   []logentry.LSN{s0Old, s0New},
			MaxSharedLSN: map[ids.ShardID]logentry.LSN{s1: s0Old},
			CommitScope:  map[logentry.LSN]*objectScope{lsn: {Tables: map[string]bool{"sh": true, "ap": true, "em": true, "al": true, "dst": true}}},
		}),
	}
	if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, func(*history.Request, []syntax.Statement) (string, string) { return "", "" }); err != nil {
		t.Fatal(err)
	}
	c.idem.SetCommitted(0, []logentry.LSN{lsn})
	c.idem.RecordCommit(lsn, opt.Some(at))
	c.tables.RecordNumbers(lsn, map[string][]history.Value{counterKey: {history.Int64Value(11)}})
	c.tables.SetNumberState(tablecheck.NumberState{
		AutoCounters: map[string]uint64{counterKey: 10},
		CounterLog:   map[string][]counterAt{counterKey: {{LSN: s0New, Value: 10}, {LSN: lsn, Value: 10}}},
	})
	c.tables.SetRowIDState(tablecheck.RowIDState{Counters: map[string]uint64{string(rowIDCounterKey): 1}})

	if err := c.checkEntry(lsn, 0, ch); err != nil {
		t.Fatal(err)
	}

	if len(c.Violations()) != 0 {
		t.Fatalf("violations after winning candidate = %+v, want none", c.Violations())
	}
	if len(c.probes.EntryReads()) != 1 || !reflect.DeepEqual(c.probes.EntryReads()[0].Res.Rows, [][]history.Value{{history.Int64Value(10)}}) {
		t.Fatalf("entryReads = %+v, want 1 read returning [[10]]", c.probes.EntryReads())
	}
	if len(c.probes.EntryPages()) != 1 {
		t.Fatalf("len(entryPages) = %d, want 1", len(c.probes.EntryPages()))
	}
	wantScenes := Scenes{
		SceneSetAutoIncrementRaised: 1,
		SceneSetAutoIncrementKept:   1,
		SceneNumberAfterRaise:       1,
		SceneManagerAndReports:      1,
	}
	if !maps.Equal(c.Scenes(), wantScenes) {
		t.Fatalf("scenes = %v, want %v", c.Scenes(), wantScenes)
	}
	if !reflect.DeepEqual(c.probes.NowOrigins()[lsn], []history.Value{wantOrigin}) {
		t.Fatalf("nowOrigins[%d] = %+v, want [%+v]", lsn, c.probes.NowOrigins()[lsn], wantOrigin)
	}

	// Confirm the primary probe actually fails and exercises every outcome
	// field while leaving TxChecker unchanged, and confirm sameResultsAt
	// leaves TxChecker unchanged on both matching and non-matching states.
	primary, err := c.checkEntryAs(lsn, 0, ch, stmts, steps, 0)
	if err != nil {
		t.Fatal(err)
	}
	if primary.Clean() || len(primary.Reads()) != 1 || len(primary.Pages()) != 1 || len(primary.NowOrigins()) != 1 || primary.Scenes()[SceneManagerAndReports] != 1 {
		t.Fatalf("primary probe = %+v, want dirty with 1 read, 1 page, 1 nowOrigin, and SceneManagerAndReports=1", primary)
	}
	var wantWin ProbeOutcome
	for _, r := range c.probes.EntryReads() {
		wantWin.AddRead(r)
	}
	for _, p := range c.probes.EntryPages() {
		wantWin.AddPage(p)
	}
	same := c.sameResultsAt(lsn, 0, ch, stmts, steps, wantWin)
	if ok, err := same(s0Old); err != nil || !ok {
		t.Fatalf("sameResultsAt(s0Old) = %v, %v, want true, nil", ok, err)
	}
	if ok, err := same(s0New); err != nil || ok {
		t.Fatalf("sameResultsAt(s0New) = %v, %v, want false, nil", ok, err)
	}
	if len(c.Violations()) != 0 {
		t.Fatalf("violations after probes = %+v, want none", c.Violations())
	}
	if len(c.probes.EntryReads()) != 1 || len(c.probes.EntryPages()) != 1 {
		t.Fatalf("entryReads/entryPages mutated by probes: %d/%d", len(c.probes.EntryReads()), len(c.probes.EntryPages()))
	}
	if !maps.Equal(c.Scenes(), wantScenes) {
		t.Fatalf("scenes mutated by probes = %v, want %v", c.Scenes(), wantScenes)
	}
	if !reflect.DeepEqual(c.probes.NowOrigins()[lsn], []history.Value{wantOrigin}) {
		t.Fatalf("nowOrigins[%d] mutated by probes = %+v, want [%+v]", lsn, c.probes.NowOrigins()[lsn], wantOrigin)
	}
}
