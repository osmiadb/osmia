package queryprocessor

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/querygen"
)

func mustParseTenant(t testing.TB, tnStr string) tenant.ID {
	t.Helper()
	if tnStr == "" {
		return tenant.ID{}
	}
	tn, err := tenant.Parse(tnStr, "oracle tenant")
	if err != nil {
		t.Fatalf("parse tenant %q: %v", tnStr, err)
	}
	return tn
}

func twinStepsQP(tws ...querygen.Twin) []Step {
	var out []Step
	for _, tw := range tws {
		if tw.Indexed != "" {
			out = append(out, step(tw.Indexed))
		}
		if tw.Plain != "" {
			out = append(out, step(tw.Plain))
		}
	}
	return out
}

func execMultiAndRefQuery(t *testing.T, e *multiEnv, tnStr, sql string) (exec.Result, error) {
	t.Helper()
	tn := mustParseTenant(t, tnStr)
	got, gErr := runQueryResult(t.Context(), e.query, tn, sql)
	want, wErr := runQueryResult(t.Context(), e.ref, tn, sql)
	switch {
	case gErr != nil || wErr != nil:
		if gErr == nil || wErr == nil {
			t.Fatalf("query %q (tenant=%q): multi err=%v, ref err=%v", sql, tnStr, gErr, wErr)
		}
		gr, wr := errorReason(gErr), errorReason(wErr)
		if gr != wr {
			t.Fatalf("query %q (tenant=%q): multi reason=%s (%v) != ref reason=%s (%v)", sql, tnStr, gr.Reason(), gErr, wr.Reason(), wErr)
		}
		if gr == reasons.Internal {
			t.Fatalf("query %q (tenant=%q) returned INTERNAL: %v", sql, tnStr, gErr)
		}
		return exec.Result{}, gErr
	}
	if !columnsEqual(got.Columns, want.Columns) {
		t.Fatalf("query %q (tenant=%q): multi columns %+v != ref columns %+v", sql, tnStr, got.Columns, want.Columns)
	}
	if !rowsEqual(got.Rows, want.Rows) {
		t.Fatalf("query %q (tenant=%q): multi rows (%d) != ref rows (%d)\nmulti: %v\nref:   %v",
			sql, tnStr, len(got.Rows), len(want.Rows), got.Rows, want.Rows)
	}
	return got, nil
}

func walkMultiAndRefPages(t *testing.T, e *multiEnv, tnStr, sql string, pageSize uint32) [][]types.Value {
	t.Helper()
	tn := mustParseTenant(t, tnStr)
	walk := func(p *Processor, label string) ([][]types.Value, [][]types.Value) {
		var (
			fwd      [][]types.Value
			lastPage [][]types.Value
			tok      string
			lastPrev string
		)
		for page := 0; ; page++ {
			sink := &queryRows{Result: exec.Result{Rows: [][]types.Value{}}}
			toks, err := p.QueryPage(t.Context(), tn, sql, nil, pageSize, tok, sink)
			if err != nil {
				t.Fatalf("%s forward page %d of %q (tenant=%q): %v", label, page, sql, tnStr, err)
			}
			if uint32(len(sink.Rows)) > pageSize {
				t.Fatalf("%s forward page %d of %q returned %d rows > %d", label, page, sql, len(sink.Rows), pageSize)
			}
			if page == 0 && toks.Prev != "" {
				t.Fatalf("%s first page of %q returned non-empty prev token", label, sql)
			}
			if page > 0 && toks.Prev == "" {
				t.Fatalf("%s forward page %d of %q returned empty prev token", label, page, sql)
			}
			fwd = append(fwd, sink.Rows...)
			lastPage = sink.Rows
			lastPrev = toks.Prev
			if toks.Next == "" {
				break
			}
			if toks.Next == tok || page > 256 {
				t.Fatalf("%s forward pagination did not terminate on %q", label, sql)
			}
			tok = toks.Next
		}
		if lastPrev == "" {
			return fwd, fwd
		}
		revPages := [][][]types.Value{lastPage}
		for bPage, prev := 0, lastPrev; prev != ""; bPage++ {
			sink := &queryRows{Result: exec.Result{Rows: [][]types.Value{}}}
			toks, err := p.QueryPage(t.Context(), tn, sql, nil, pageSize, prev, sink)
			if err != nil {
				t.Fatalf("%s backward page %d of %q (tenant=%q): %v", label, bPage, sql, tnStr, err)
			}
			if toks.Next == "" {
				t.Fatalf("%s backward page %d of %q returned empty next token", label, bPage, sql)
			}
			revPages = append(revPages, sink.Rows)
			if toks.Prev == prev || bPage > 256 {
				t.Fatalf("%s backward pagination did not terminate on %q", label, sql)
			}
			prev = toks.Prev
		}
		var bwd [][]types.Value
		for i := len(revPages) - 1; i >= 0; i-- {
			bwd = append(bwd, revPages[i]...)
		}
		if !rowsEqual(fwd, bwd) {
			t.Fatalf("%s backward walk (%d rows) != forward walk (%d rows) on %q", label, len(bwd), len(fwd), sql)
		}
		return fwd, bwd
	}

	mFwd, _ := walk(e.query, "multi")
	rFwd, _ := walk(e.ref, "ref")
	if !rowsEqual(mFwd, rFwd) {
		t.Fatalf("paginated %q (tenant=%q): multi (%d rows) != ref (%d rows)", sql, tnStr, len(mFwd), len(rFwd))
	}
	return mFwd
}

func checkCrossStoreQueryAST(t *testing.T, e *multiEnv, q querygen.QueryAST) {
	t.Helper()
	idxSQL := q.Render(querygen.RepIndexed)
	plnSQL := q.Render(querygen.RepPlain)
	if q.Paginated {
		idxRows := walkMultiAndRefPages(t, e, q.Tenant, idxSQL, q.PageSize)
		plnRows := walkMultiAndRefPages(t, e, q.Tenant, plnSQL, q.PageSize)
		if !rowsEqual(idxRows, plnRows) {
			t.Fatalf("%s paginated Indexed (%d rows) != Plain (%d rows)\nidx: %s\npln: %s",
				q.Name, len(idxRows), len(plnRows), idxSQL, plnSQL)
		}
		return
	}
	idxRes, err := execMultiAndRefQuery(t, e, q.Tenant, idxSQL)
	if err != nil {
		t.Fatalf("%s Indexed failed unexpectedly: %v", q.Name, err)
	}
	plnRes, err := execMultiAndRefQuery(t, e, q.Tenant, plnSQL)
	if err != nil {
		t.Fatalf("%s Plain failed unexpectedly: %v", q.Name, err)
	}
	if q.Ordered {
		if !rowsEqual(idxRes.Rows, plnRes.Rows) {
			t.Fatalf("%s Indexed != Plain (ordered)\nidx (%s): %v\npln (%s): %v",
				q.Name, idxSQL, idxRes.Rows, plnSQL, plnRes.Rows)
		}
	} else if !rowsMultisetEqual(idxRes.Rows, plnRes.Rows) {
		t.Fatalf("%s Indexed != Plain (multiset)\nidx (%s): %v\npln (%s): %v",
			q.Name, idxSQL, idxRes.Rows, plnSQL, plnRes.Rows)
	}
}

func checkTLPQuad(t *testing.T, e *multiEnv, quad querygen.TLPQuad) {
	t.Helper()
	runPair := func(label string, tw querygen.Twin) exec.Result {
		idxRes, err := execMultiAndRefQuery(t, e, quad.Tenant, tw.Indexed)
		if err != nil {
			t.Fatalf("TLP %s/%s Indexed failed: %v", quad.Name, label, err)
		}
		plnRes, err := execMultiAndRefQuery(t, e, quad.Tenant, tw.Plain)
		if err != nil {
			t.Fatalf("TLP %s/%s Plain failed: %v", quad.Name, label, err)
		}
		if !rowsMultisetEqual(idxRes.Rows, plnRes.Rows) {
			t.Fatalf("TLP %s/%s Indexed != Plain:\nidx: %v\npln: %v", quad.Name, label, idxRes.Rows, plnRes.Rows)
		}
		return idxRes
	}

	orig := runPair("orig", quad.Original)
	tRes := runPair("true", quad.TrueBranch)
	fRes := runPair("false", quad.FalseBranch)
	nRes := runPair("null", quad.NullBranch)

	if !quad.IsAggregate {
		combined := make([][]types.Value, 0, len(tRes.Rows)+len(fRes.Rows)+len(nRes.Rows))
		combined = append(combined, tRes.Rows...)
		combined = append(combined, fRes.Rows...)
		combined = append(combined, nRes.Rows...)
		if !rowsMultisetEqual(orig.Rows, combined) {
			t.Fatalf("TLP %s: orig (%d rows) != T(%d) U F(%d) U N(%d)",
				quad.Name, len(orig.Rows), len(tRes.Rows), len(fRes.Rows), len(nRes.Rows))
		}
		return
	}

	// Aggregate TLP: sum per group key (k, count(*), sum(n)) across T/F/N == orig.
	type aggSum struct{ cnt, sum int64 }
	collect := func(rows [][]types.Value) map[int64]aggSum {
		m := map[int64]aggSum{}
		for _, r := range rows {
			k := r[0].AsInt64()
			cur := m[k]
			cur.cnt += r[1].AsInt64()
			if !r[2].IsNull() {
				cur.sum += r[2].AsInt64()
			}
			m[k] = cur
		}
		return m
	}
	want := collect(orig.Rows)
	got := map[int64]aggSum{}
	for _, part := range [][][]types.Value{tRes.Rows, fRes.Rows, nRes.Rows} {
		for k, v := range collect(part) {
			cur := got[k]
			cur.cnt += v.cnt
			cur.sum += v.sum
			got[k] = cur
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("TLP aggregate %s: T+F+N %v != orig %v", quad.Name, got, want)
	}
	if quad.RowFallback != "" {
		fbRes, err := execMultiAndRefQuery(t, e, quad.Tenant, quad.RowFallback)
		if err != nil {
			t.Fatalf("TLP %s RowFallback failed: %v", quad.Name, err)
		}
		if !rowsMultisetEqual(orig.Rows, fbRes.Rows) {
			t.Fatalf("TLP %s vectorized groupColumns (%v) != row-by-row group (%v)", quad.Name, orig.Rows, fbRes.Rows)
		}
	}
}

// Oracle 1: Topology Oracle (10-node MultiCluster vs 1-shard Ref across 16
// tenants + empty-shard edge, cross-store WITH/UNION/EXISTS/IN/GROUP BY,
// forward/backward QueryPage, error Reason parity, and scan-count routing).
func TestWorldTopologyAndRoutingOracle(t *testing.T) {
	e := newMultiEnv(t)
	byShard := tenantsAcrossAllDataShards(e.router.placement, 2)
	sids := shardmap.DefaultDataShardIDs()
	var tenants []string
	for _, sid := range sids {
		tenants = append(tenants, byShard[sid]...)
	}
	r := rand.New(rand.NewPCG(2026, 301))
	w := querygen.NewWorld(r, querygen.WorldConfig{Tenants: tenants})

	e.ddl(twinStepsQP(w.CreateDDL()...)...)
	e.execShared(twinStepsQP(w.SeedShared()...)...)
	e.seedDLQEvents(w.StreamName(), w.ConsumerName(), "", 3)

	// Phase 1: Empty-shard edge — populate 14 tenants across shard_1..7, leaving shard_8 empty.
	for _, sid := range sids[:len(sids)-1] {
		for _, tn := range byShard[sid] {
			e.execTenant(tn, twinStepsQP(w.SeedTenant(tn)...)...)
		}
	}
	e.seedDLQEvents(w.StreamName(), w.ConsumerName(), tenants[0], 3)

	for _, q := range w.GenerateCrossStoreQueries() {
		checkCrossStoreQueryAST(t, e, q)
	}

	// Phase 2: Populate remaining 2 tenants on shard_8 (16 tenants across all 8 shards).
	for _, tn := range byShard[sids[len(sids)-1]] {
		e.execTenant(tn, twinStepsQP(w.SeedTenant(tn)...)...)
	}
	for _, q := range w.GenerateCrossStoreQueries() {
		checkCrossStoreQueryAST(t, e, q)
	}

	// Error Reason() parity across MultiCluster vs Ref.
	errorCases := []struct {
		tn   string
		sql  string
		want reasons.Error
	}{
		{"", "SELECT 1 / 0", reasons.DivisionByZero},
		{"", "SELECT * FROM no_such_table", reasons.ObjectNotFound},
		{tenants[0], fmt.Sprintf("SELECT id FROM %s WHERE 1 / (id - id) = 0", w.TableName("t_items", querygen.RepIndexed)), reasons.DivisionByZero},
	}
	for _, ec := range errorCases {
		_, err := execMultiAndRefQuery(t, e, ec.tn, ec.sql)
		if err == nil || errorReason(err) != ec.want {
			t.Fatalf("error parity %q: got %v, want %s", ec.sql, err, ec.want.Reason())
		}
	}
	// Cross-tenant paginated query fails with INVALID_REQUEST on both MultiCluster and Ref.
	crossPageSQL := fmt.Sprintf("SELECT tn, id FROM %s ORDER BY id", w.TableName("t_items", querygen.RepIndexed))
	_, mErr := e.query.QueryPage(t.Context(), tenant.ID{}, crossPageSQL, nil, 2, "", &queryRows{})
	_, rErr := e.ref.QueryPage(t.Context(), tenant.ID{}, crossPageSQL, nil, 2, "", &queryRows{})
	if errorReason(mErr) != reasons.InvalidRequest || errorReason(rErr) != reasons.InvalidRequest {
		t.Fatalf("cross-tenant QueryPage reasons: multi=%v ref=%v, want INVALID_REQUEST", mErr, rErr)
	}

	// Routing invariants via instrumentedShard counters.
	// 1. Single-tenant KV query touches ONLY that tenant's owning Data Shard.
	targetTn := tenants[3]
	ownSh, err := e.router.ShardForTenant(targetTn)
	if err != nil {
		t.Fatal(err)
	}
	e.resetCounters()
	if _, err := execMultiAndRefQuery(t, e, targetTn, fmt.Sprintf("SELECT id, score FROM %s WHERE city = 'Tokyo' ORDER BY id", w.TableName("t_items", querygen.RepIndexed))); err != nil {
		t.Fatal(err)
	}
	if e.router.global.scansCalled.Load() != 0 {
		t.Fatalf("single-tenant KV query scanned shard_0 %d times, want 0", e.router.global.scansCalled.Load())
	}
	for _, sh := range e.router.dataShards {
		if n := sh.scansCalled.Load(); (sh.ID() == ownSh.ID()) != (n > 0) {
			t.Fatalf("single-tenant KV query on %s: shard %s scansCalled=%d", targetTn, sh.ID(), n)
		}
	}

	// 2. Shared-table KV query touches ONLY shard_0.
	e.resetCounters()
	if _, err := execMultiAndRefQuery(t, e, "", fmt.Sprintf("SELECT id, score FROM %s ORDER BY id", w.TableName("items", querygen.RepIndexed))); err != nil {
		t.Fatal(err)
	}
	if e.router.global.scansCalled.Load() == 0 {
		t.Fatal("shared KV query did not scan shard_0")
	}
	for _, sh := range e.router.dataShards {
		if n := sh.scansCalled.Load(); n != 0 {
			t.Fatalf("shared KV query scanned data shard %s %d times, want 0", sh.ID(), n)
		}
	}

	// 3. NoTenant dead_letters() touches ONLY shard_0 (B1 routing invariant).
	e.resetCounters()
	if _, err := execMultiAndRefQuery(t, e, "", fmt.Sprintf("SELECT type FROM dead_letters(%s) WHERE tenant IS NULL ORDER BY dead_lettered_at", w.ConsumerName())); err != nil {
		t.Fatal(err)
	}
	if e.router.global.scansCalled.Load() == 0 {
		t.Fatal("NoTenant dead_letters query did not scan shard_0")
	}
	for _, sh := range e.router.dataShards {
		if n := sh.scansCalled.Load(); n != 0 {
			t.Fatalf("NoTenant dead_letters query scanned data shard %s %d times, want 0", sh.ID(), n)
		}
	}
}

// Oracle 2: Dual-Representation & TLP Oracle (3-valued logic splits, vectorized
// groupColumns vs row-by-row group, .cpart 63/64/65/96B ZoneMap boundaries, and
// Roaring bitmap 65535->65536 and 131071->131072 container boundaries).
func TestWorldRepresentationTLPAndBoundaryOracle(t *testing.T) {
	e := newMultiEnv(t)
	byShard := tenantsAcrossAllDataShards(e.router.placement, 1)
	sids := shardmap.DefaultDataShardIDs()
	tenants := make([]string, len(sids))
	for i, sid := range sids {
		tenants[i] = byShard[sid][0]
	}
	r := rand.New(rand.NewPCG(2026, 302))
	w := querygen.NewWorld(r, querygen.WorldConfig{Tenants: tenants})

	e.ddl(twinStepsQP(w.CreateDDL()...)...)
	e.execShared(twinStepsQP(w.SeedShared()...)...)
	for _, tn := range tenants {
		e.execTenant(tn, twinStepsQP(w.SeedTenant(tn)...)...)
	}

	// Run all TLP quads (row-level + vectorized groupColumns vs row-by-row group).
	for _, quad := range w.GenerateTLPQuads() {
		checkTLPQuad(t, e, quad)
	}

	// Roaring container boundaries (65535->65536 and 131071->131072) on a
	// dual-representation table across MultiCluster and Ref.
	e.ddl(
		step("CREATE TABLE roar_i (id INT64, grp INT64, tag STRING, PRIMARY KEY (id), INDEX (grp), INDEX (tag))"),
		step("CREATE TABLE roar_p (id INT64, grp INT64, tag STRING, PRIMARY KEY (id))"),
	)
	setRowIDCounter := func(log *recordingLog, m *statemachine.Machine, tableName string, val uint64) {
		t.Helper()
		<-m.Views().Wait(log.CommittedLSN())
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		cat := catalog.NewVersions().Take(v.CatalogVersion())
		target, found, err := cat.Reader(v.Get).Name(catalog.PublicID, tableName)
		_ = v.Close()
		if err != nil || !found {
			t.Fatalf("lookup %s: found=%v err=%v", tableName, found, err)
		}
		ctrKey, err := keyspace.RowIdCounterKey(uint64(target.ID), keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		rawVal := binary.BigEndian.AppendUint64(nil, val)
		encoded, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: t0,
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: ctrKey, Value: rawVal}},
		})
		if err != nil {
			t.Fatal(err)
		}
		lsn, err := log.Append(t.Context(), encoded)
		if err != nil {
			t.Fatal(err)
		}
		<-m.Views().Wait(lsn)
	}

	// Insert rows crossing 0, 65535->65536 (chunk 0 -> chunk 1), and 131071->131072 (chunk 1 -> chunk 2).
	e.execShared(
		step("INSERT INTO roar_i (id, grp, tag) VALUES (1, 1, 'a'), (2, 2, 'b')"),
		step("INSERT INTO roar_p (id, grp, tag) VALUES (1, 1, 'a'), (2, 2, 'b')"),
	)
	for _, boundary := range []struct {
		ctr uint64
		id0 int64
	}{
		{65534, 100},
		{131070, 200},
	} {
		setRowIDCounter(e.router.global.log, e.router.global.machine, "roar_i", boundary.ctr)
		setRowIDCounter(e.refEnv.log, e.refEnv.machine, "roar_i", boundary.ctr)
		e.execShared(
			step(fmt.Sprintf("INSERT INTO roar_i (id, grp, tag) VALUES (%d, 1, 'a'), (%d, 2, 'a'), (%d, 1, 'b')", boundary.id0, boundary.id0+1, boundary.id0+2)),
			step(fmt.Sprintf("INSERT INTO roar_p (id, grp, tag) VALUES (%d, 1, 'a'), (%d, 2, 'a'), (%d, 1, 'b')", boundary.id0, boundary.id0+1, boundary.id0+2)),
		)
	}

	roarQueries := []struct {
		name string
		iSQL string
		pSQL string
	}{
		{"eq_across_3_chunks", "SELECT id, grp, tag FROM roar_i WHERE grp = 1 ORDER BY id", "SELECT id, grp, tag FROM roar_p WHERE grp = 1 ORDER BY id"},
		{"and_across_3_chunks", "SELECT id, grp, tag FROM roar_i WHERE grp = 1 AND tag = 'a' ORDER BY id", "SELECT id, grp, tag FROM roar_p WHERE grp = 1 AND tag = 'a' ORDER BY id"},
		{"or_not_across_3_chunks", "SELECT id, grp, tag FROM roar_i WHERE grp = 2 OR NOT (tag = 'b') ORDER BY id DESC", "SELECT id, grp, tag FROM roar_p WHERE grp = 2 OR NOT (tag = 'b') ORDER BY id DESC"},
		{"order_by_index_across_3_chunks", "SELECT id, grp, tag FROM roar_i ORDER BY tag DESC, id ASC", "SELECT id, grp, tag FROM roar_p ORDER BY tag DESC, id ASC"},
	}
	for _, rq := range roarQueries {
		iRes, err := execMultiAndRefQuery(t, e, "", rq.iSQL)
		if err != nil {
			t.Fatalf("roaring %s indexed: %v", rq.name, err)
		}
		pRes, err := execMultiAndRefQuery(t, e, "", rq.pSQL)
		if err != nil {
			t.Fatalf("roaring %s plain: %v", rq.name, err)
		}
		if !rowsEqual(iRes.Rows, pRes.Rows) {
			t.Fatalf("roaring %s: indexed %v != plain %v", rq.name, iRes.Rows, pRes.Rows)
		}
		iPg := walkMultiAndRefPages(t, e, "", rq.iSQL, 2)
		pPg := walkMultiAndRefPages(t, e, "", rq.pSQL, 2)
		if !rowsEqual(iPg, pPg) {
			t.Fatalf("roaring %s paginated: indexed != plain", rq.name)
		}
	}
}

// Oracle 3: Multi-Epoch Online Schema Evolution + Deterministic Race-Free
// Batch.Fit 4-Branch BuildAgain Oracle (alter_rows_built_again,
// alter_appends_built_again, OBJECT_NOT_FOUND, DefinitionChanged / ErrNewRule).
func TestWorldSchemaEvolutionAndBuildAgainOracle(t *testing.T) {
	// Part A: Multi-epoch evolution across all 8 ALTER TABLE steps on MultiCluster vs Ref.
	t.Run("MultiEpochEvolution", func(t *testing.T) {
		e := newMultiEnv(t)
		byShard := tenantsAcrossAllDataShards(e.router.placement, 1)
		sids := shardmap.DefaultDataShardIDs()
		tenants := []string{byShard[sids[0]][0], byShard[sids[1]][0], byShard[sids[2]][0]}

		r := rand.New(rand.NewPCG(2026, 303))
		w := querygen.NewWorld(r, querygen.WorldConfig{Tenants: tenants})

		e.ddl(twinStepsQP(w.CreateDDL()...)...)
		e.execShared(twinStepsQP(w.SeedShared()...)...)
		e.seedDLQEvents(w.StreamName(), w.ConsumerName(), "", 2)
		for _, tn := range tenants {
			e.execTenant(tn, twinStepsQP(w.SeedTenant(tn)...)...)
		}
		e.seedDLQEvents(w.StreamName(), w.ConsumerName(), tenants[0], 2)

		for {
			ev, ok := w.NextEvolution()
			if !ok {
				break
			}
			e.ddl(twinStepsQP(ev.Statements...)...)
			e.execShared(twinStepsQP(w.EpochInsert("")...)...)
			for _, tn := range tenants {
				e.execTenant(tn, twinStepsQP(w.EpochInsert(tn)...)...)
			}

			// Verify OriginDefault preservation right after ADD COLUMN ... DEFAULT,
			// and confirm a nullable default-bearing Append-Only column preserves
			// OriginDefault on pre-ADD COLUMN rows while keeping post-ADD COLUMN
			// explicit NULL rows as NULL across both MultiCluster and Ref.
			if ev.Name == "ADD_COLUMN_DEFAULT_OriginDefault" {
				// Pre-existing row id=1 must carry OriginDefault 42; explicitly inserted rows have >= 100.
				res, err := execMultiAndRefQuery(t, e, "", fmt.Sprintf("SELECT id, extra_gen FROM %s WHERE id = 1", w.TableName("items", querygen.RepIndexed)))
				if err != nil {
					t.Fatal(err)
				}
				if len(res.Rows) != 1 || res.Rows[0][1].AsInt64() != 42 {
					t.Fatalf("OriginDefault on pre-existing KV row id=1 = %v, want 42", res.Rows)
				}
				aoRes, err := execMultiAndRefQuery(t, e, "", fmt.Sprintf("SELECT min(extra_gen) FROM %s", w.TableName("ao_shared", querygen.RepIndexed)))
				if err != nil {
					t.Fatal(err)
				}
				if len(aoRes.Rows) != 1 || aoRes.Rows[0][0].AsInt64() != 99 {
					t.Fatalf("OriginDefault on pre-existing Append-Only rows = %v, want 99", aoRes.Rows)
				}

				aoI := w.TableName("ao_shared", querygen.RepIndexed)
				aoP := w.TableName("ao_shared", querygen.RepPlain)
				e.ddl(
					step(fmt.Sprintf("ALTER TABLE %s ADD COLUMN opt_gen Nullable(INT64) DEFAULT 55", aoI)),
					step(fmt.Sprintf("ALTER TABLE %s ADD COLUMN opt_gen Nullable(INT64) DEFAULT 55", aoP)),
				)
				// Append both a row taking the default (55) and a row passing explicit NULL.
				e.execShared(
					step(fmt.Sprintf("INSERT INTO %s (at, k, s) VALUES (TIMESTAMP '2026-03-08T00:00:00Z', 1, 'ao_def_row')", aoI)),
					step(fmt.Sprintf("INSERT INTO %s (at, k, s) VALUES (TIMESTAMP '2026-03-08T00:00:00Z', 1, 'ao_def_row')", aoP)),
					step(fmt.Sprintf("INSERT INTO %s (at, k, s, opt_gen) VALUES (TIMESTAMP '2026-03-08T00:01:00Z', 2, 'ao_null_row', NULL)", aoI)),
					step(fmt.Sprintf("INSERT INTO %s (at, k, s, opt_gen) VALUES (TIMESTAMP '2026-03-08T00:01:00Z', 2, 'ao_null_row', NULL)", aoP)),
				)
				for _, tbl := range []string{aoI, aoP} {
					preRes, err := execMultiAndRefQuery(t, e, "", fmt.Sprintf("SELECT count(*), min(opt_gen), max(opt_gen) FROM %s WHERE at < TIMESTAMP '2026-03-08T00:00:00Z'", tbl))
					if err != nil {
						t.Fatal(err)
					}
					if len(preRes.Rows) != 1 || preRes.Rows[0][0].AsInt64() == 0 || preRes.Rows[0][1].AsInt64() != 55 || preRes.Rows[0][2].AsInt64() != 55 {
						t.Fatalf("%s pre-ADD COLUMN opt_gen = %v, want OriginDefault 55", tbl, preRes.Rows)
					}
					defRes, err := execMultiAndRefQuery(t, e, "", fmt.Sprintf("SELECT opt_gen FROM %s WHERE s = 'ao_def_row'", tbl))
					if err != nil {
						t.Fatal(err)
					}
					if len(defRes.Rows) != 1 || defRes.Rows[0][0].IsNull() || defRes.Rows[0][0].AsInt64() != 55 {
						t.Fatalf("%s post-ADD COLUMN default row opt_gen = %v, want 55", tbl, defRes.Rows)
					}
					nullRes, err := execMultiAndRefQuery(t, e, "", fmt.Sprintf("SELECT opt_gen FROM %s WHERE s = 'ao_null_row'", tbl))
					if err != nil {
						t.Fatal(err)
					}
					if len(nullRes.Rows) != 1 || !nullRes.Rows[0][0].IsNull() {
						t.Fatalf("%s post-ADD COLUMN explicit NULL row opt_gen = %v, want NULL", tbl, nullRes.Rows)
					}
				}
			}

			// Verify dropping the last INDEX clears RowIdMap keys on shard_0.
			if ev.Name == "DROP_LAST_INDEX_CLEAR_ROWIDMAP" {
				v, err := e.router.global.machine.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				cat := catalog.NewVersions().Take(v.CatalogVersion())
				target, found, err := cat.Reader(v.Get).Name(catalog.PublicID, w.TableName("orgs", querygen.RepIndexed))
				if err != nil || !found {
					_ = v.Close()
					t.Fatalf("lookup wi_orgs: found=%v err=%v", found, err)
				}
				span := keyspace.RowIdMapGroupSpan(uint64(target.ID))
				var leftover int
				err = v.Scan(span.Start, span.End, func(_, _ []byte) error {
					leftover++
					return nil
				})
				_ = v.Close()
				if err != nil {
					t.Fatal(err)
				}
				if leftover != 0 {
					t.Fatalf("after dropping last INDEX on wi_orgs, found %d leftover RowIdMap keys, want 0", leftover)
				}
			}

			// Verify cross-store queries and TLP quads hold after every evolution epoch.
			for _, q := range w.GenerateCrossStoreQueries() {
				checkCrossStoreQueryAST(t, e, q)
			}
			for _, quad := range w.GenerateTLPQuads() {
				checkTLPQuad(t, e, quad)
			}
		}
	})

	// Part B: Deterministic race-free Batch.Fit / Begin.Fit 4-branch BuildAgain coverage.
	t.Run("DeterministicFitBuildAgain4Branches", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		p.adj = &columnarAlterAdjudicator{Adjudicator: p.adj, views: e.machine.Views()}
		batch(t, p,
			step("CREATE TABLE kv_ba (id INT64, v INT64, drop_me Nullable(INT64), def_col INT64 DEFAULT 10, PRIMARY KEY (id), INDEX (v))"),
			step("CREATE APPEND ONLY TABLE ao_ba (at TIMESTAMP, k INT64, TIME INDEX (at), INDEX (k))"),
		)
		batch(t, p, step("INSERT INTO kv_ba (id, v, drop_me) VALUES (1, 100, 1)"))

		osmiatestActive := testport.Threshold(0, 1) == 1

		// Branch 1: alter_rows_built_again (concurrent ADD COLUMN ... DEFAULT via Batch.Fit).
		rowsBefore := testport.SceneCount("alter_rows_built_again")
		injected := false
		_, _, err := p.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{
				step("UPDATE kv_ba SET v = 200 WHERE id = 1"),
				step("INSERT INTO kv_ba (id, v) VALUES (2, 300)"),
			},
			Fit: func(BatchResult) error {
				if !injected {
					injected = true
					batch(t, p, step("ALTER TABLE kv_ba ADD COLUMN added_kv INT64 DEFAULT 77"))
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("Branch 1 (alter_rows_built_again) failed: %v", err)
		}
		if osmiatestActive && testport.SceneCount("alter_rows_built_again") <= rowsBefore {
			t.Fatalf("Branch 1: alter_rows_built_again scene count did not increment (%d -> %d)", rowsBefore, testport.SceneCount("alter_rows_built_again"))
		}
		got := query(t, p, "SELECT id, v, added_kv FROM kv_ba ORDER BY id")
		if len(got.Rows) != 2 || got.Rows[0][2].AsInt64() != 77 || got.Rows[1][2].AsInt64() != 77 {
			t.Fatalf("Branch 1 rows after BuildAgain = %v, want added_kv=77 on both rows", got.Rows)
		}

		// Branch 2: alter_appends_built_again (concurrent ADD COLUMN ... DEFAULT on Append-Only via Batch.Fit).
		appendsBefore := testport.SceneCount("alter_appends_built_again")
		injected = false
		_, _, err = p.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{
				step("INSERT INTO ao_ba (at, k) VALUES (TIMESTAMP '2026-03-01T00:00:00Z', 5)"),
			},
			Fit: func(BatchResult) error {
				if !injected {
					injected = true
					batch(t, p, step("ALTER TABLE ao_ba ADD COLUMN added_ao INT64 DEFAULT 88"))
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("Branch 2 (alter_appends_built_again) failed: %v", err)
		}
		if osmiatestActive && testport.SceneCount("alter_appends_built_again") <= appendsBefore {
			t.Fatalf("Branch 2: alter_appends_built_again scene count did not increment (%d -> %d)", appendsBefore, testport.SceneCount("alter_appends_built_again"))
		}
		gotAO := query(t, p, "SELECT k, added_ao FROM ao_ba ORDER BY at")
		if len(gotAO.Rows) != 1 || gotAO.Rows[0][1].AsInt64() != 88 {
			t.Fatalf("Branch 2 rows after BuildAgain = %v, want added_ao=88", gotAO.Rows)
		}

		// Branch 3: OBJECT_NOT_FOUND (Batch.Fit drops a column written by the batch).
		injected = false
		_, _, err = p.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{
				step("UPDATE kv_ba SET drop_me = 99 WHERE id = 1"),
			},
			Fit: func(BatchResult) error {
				if !injected {
					injected = true
					batch(t, p, step("ALTER TABLE kv_ba DROP COLUMN drop_me"))
				}
				return nil
			},
		})
		if errorReason(err) != reasons.ObjectNotFound {
			t.Fatalf("Branch 3 (OBJECT_NOT_FOUND): err = %v, want OBJECT_NOT_FOUND", err)
		}

		// Branch 4a: DefinitionChanged (interactive tx omits def_col whose DEFAULT
		// changes concurrently before commit -> TX_CONFLICT; batch retries via Batch.Fit
		// and observes the updated DEFAULT 555).
		err = p.Transaction(t.Context(), Begin{}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(step("INSERT INTO kv_ba (id, v) VALUES (3, 10)")); err != nil {
				return Rollback, err
			}
			batch(t, p, step("ALTER TABLE kv_ba ALTER COLUMN def_col SET DEFAULT 999"))
			return Commit, nil
		})
		if errorReason(err) != reasons.TxConflict {
			t.Fatalf("Branch 4a (DefinitionChanged interactive): err = %v, want TX_CONFLICT", err)
		}

		// Same conflict in a batch transaction retries automatically via Batch.Fit
		// and commits with new DEFAULT 555.
		injected = false
		_, _, err = p.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{
				step("INSERT INTO kv_ba (id, v) VALUES (4, 11)"),
			},
			Fit: func(BatchResult) error {
				if !injected {
					injected = true
					batch(t, p, step("ALTER TABLE kv_ba ALTER COLUMN def_col SET DEFAULT 555"))
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("Branch 4a (DefinitionChanged batch retry) failed: %v", err)
		}
		got4a := query(t, p, "SELECT def_col FROM kv_ba WHERE id = 4")
		if len(got4a.Rows) != 1 || got4a.Rows[0][0].AsInt64() != 555 {
			t.Fatalf("Branch 4a batch retry def_col = %v, want 555", got4a.Rows)
		}

		// Branch 4b: ErrNewRule (concurrent CREATE TABLE with LINK to kv_ba adds a new
		// link rule onto kv_ba while interactive tx deletes a row from kv_ba ->
		// BuildAgain returns ErrNewRule -> DefinitionChanged -> TX_CONFLICT).
		err = p.Transaction(t.Context(), Begin{}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(step("DELETE FROM kv_ba WHERE id = 1")); err != nil {
				return Rollback, err
			}
			batch(t, p, step("CREATE TABLE kv_ba_child (id INT64, parent_id INT64, PRIMARY KEY (id), LINK parent (parent_id) TO kv_ba)"))
			return Commit, nil
		})
		if errorReason(err) != reasons.TxConflict {
			t.Fatalf("Branch 4b (ErrNewRule interactive): err = %v, want TX_CONFLICT", err)
		}
	})
}

// Oracle 4: 3-Store Uncommitted Tx Overlay Oracle + Layer 1 tx.Recount() &
// ScopeAudit across PK-moving UPDATE chains, ON CONFLICT (<uniqueCols>),
// uncommitted REF add/remove checkNoLink, TRUNCATE/PURGE + re-insert,
// same-timestamp Columnar ownMerge pagination, and Stream NAMED/CANCEL dedup.
func TestWorld3StoreTxOverlayAndRecountOracle(t *testing.T) {
	t.Run("3StoreTxOverlaysMultiAndRef", func(t *testing.T) {
		e := newMultiEnv(t)
		byShard := tenantsAcrossAllDataShards(e.router.placement, 1)
		sids := shardmap.DefaultDataShardIDs()
		t0 := byShard[sids[0]][0]
		t1 := byShard[sids[1]][0]

		r := rand.New(rand.NewPCG(2026, 304))
		w := querygen.NewWorld(r, querygen.WorldConfig{Tenants: []string{t0, t1}})

		e.ddl(twinStepsQP(w.CreateDDL()...)...)
		e.execShared(twinStepsQP(w.SeedShared()...)...)
		e.execTenant(t0, twinStepsQP(w.SeedTenant(t0)...)...)
		e.execTenant(t1, twinStepsQP(w.SeedTenant(t1)...)...)

		runScriptOn := func(p *Processor, sc querygen.TxOverlayScript) {
			t.Helper()
			tn := mustParseTenant(t, sc.Tenant)
			var (
				steps  []Step
				checks []struct {
					iPos, pPos int
					ordered    bool
					iSQL, pSQL string
				}
			)
			for _, st := range sc.Steps {
				iPos := len(steps)
				steps = append(steps, step(st.Indexed))
				pPos := -1
				if st.Plain != "" {
					pPos = len(steps)
					steps = append(steps, step(st.Plain))
				}
				if st.VerifyResult && pPos >= 0 {
					checks = append(checks, struct {
						iPos, pPos int
						ordered    bool
						iSQL, pSQL string
					}{iPos, pPos, st.Ordered, st.Indexed, st.Plain})
				}
			}

			if sc.ExpectErrorReason != "" {
				// Run Indexed steps alone to assert the expected error reason.
				var idxSteps []Step
				for _, st := range sc.Steps {
					idxSteps = append(idxSteps, step(st.Indexed))
				}
				_, err := p.ExecuteTx(t.Context(), tn, idxSteps, nil, nil)
				if err == nil || errorReason(err).Reason() != sc.ExpectErrorReason {
					t.Fatalf("overlay %s (tenant=%q): Indexed err=%v, want %s", sc.Name, sc.Tenant, err, sc.ExpectErrorReason)
				}
				return
			}

			// Interactive transaction when PaginatedCheck is requested, so forward
			// and backward QueryPage walk directly over uncommitted Columnar ownMerge.
			if sc.PaginatedCheck != nil {
				pc := sc.PaginatedCheck
				err := p.Transaction(t.Context(), Begin{Tenant: tn}, func(it *Interactive) (End, error) {
					var results []exec.Result
					for _, st := range steps {
						res, err := it.Execute(st)
						if err != nil {
							return Rollback, err
						}
						results = append(results, res)
					}
					for _, ch := range checks {
						ri, rp := results[ch.iPos], results[ch.pPos]
						if ri.Count != rp.Count || !rowsEqual(ri.Rows, rp.Rows) {
							return Rollback, fmt.Errorf("overlay %s step mismatch: %s (%v) vs %s (%v)", sc.Name, ch.iSQL, ri.Rows, ch.pSQL, rp.Rows)
						}
					}
					walkInteractive := func(sql string) [][]types.Value {
						var fwd, lastPage [][]types.Value
						var tok, lastPrev string
						for page := 0; ; page++ {
							res, err := it.Execute(Step{SQL: sql, PageSize: pc.PageSize, PageToken: tok})
							if err != nil {
								t.Fatalf("interactive %s forward page %d of %q: %v", sc.Name, page, sql, err)
							}
							fwd = append(fwd, res.Rows...)
							lastPage = res.Rows
							lastPrev = res.PrevPageToken
							if res.NextPageToken == "" {
								break
							}
							tok = res.NextPageToken
						}
						if lastPrev == "" {
							return fwd
						}
						revPages := [][][]types.Value{lastPage}
						for prev := lastPrev; prev != ""; {
							res, err := it.Execute(Step{SQL: sql, PageSize: pc.PageSize, PageToken: prev})
							if err != nil {
								t.Fatalf("interactive %s backward page of %q: %v", sc.Name, sql, err)
							}
							revPages = append(revPages, res.Rows)
							prev = res.PrevPageToken
						}
						var bwd [][]types.Value
						for i := len(revPages) - 1; i >= 0; i-- {
							bwd = append(bwd, revPages[i]...)
						}
						if !rowsEqual(fwd, bwd) {
							t.Fatalf("interactive %s backward (%d) != forward (%d) on %q", sc.Name, len(bwd), len(fwd), sql)
						}
						return fwd
					}
					iRows := walkInteractive(pc.IndexedSQL)
					pRows := walkInteractive(pc.PlainSQL)
					if !rowsEqual(iRows, pRows) {
						return Rollback, fmt.Errorf("interactive %s paginated Indexed != Plain", sc.Name)
					}
					return Commit, nil
				})
				if err != nil {
					t.Fatalf("interactive overlay %s (tenant=%q): %v", sc.Name, sc.Tenant, err)
				}
				return
			}

			results, err := p.ExecuteTx(t.Context(), tn, steps, nil, nil)
			if err != nil {
				t.Fatalf("overlay %s (tenant=%q) failed: %v", sc.Name, sc.Tenant, err)
			}
			for _, ch := range checks {
				ri, rp := results[ch.iPos], results[ch.pPos]
				if ri.Count != rp.Count {
					t.Fatalf("overlay %s (tenant=%q): counts %d != %d for %s vs %s", sc.Name, sc.Tenant, ri.Count, rp.Count, ch.iSQL, ch.pSQL)
				}
				if ch.ordered {
					if !rowsEqual(ri.Rows, rp.Rows) {
						t.Fatalf("overlay %s (tenant=%q): ordered rows differ for %s vs %s", sc.Name, sc.Tenant, ch.iSQL, ch.pSQL)
					}
				} else if !rowsMultisetEqual(ri.Rows, rp.Rows) {
					t.Fatalf("overlay %s (tenant=%q): rows differ for %s vs %s", sc.Name, sc.Tenant, ch.iSQL, ch.pSQL)
				}
			}
		}

		for _, tn := range []string{"", t0} {
			var multiTarget *Processor
			if tn == "" {
				multiTarget = e.router.global.proc
			} else {
				sh, err := e.router.ShardForTenant(tn)
				if err != nil {
					t.Fatal(err)
				}
				multiTarget = sh.(*instrumentedShard).proc
			}
			for _, sc := range w.TxOverlayScripts(tn) {
				runScriptOn(multiTarget, sc)
				runScriptOn(e.ref, sc)
			}
		}

		// PURGE TENANT + re-insert within one transaction on t1 across MultiCluster and Ref.
		purgeSteps := []Step{
			step(fmt.Sprintf("PURGE TENANT '%s'", t1)),
			step(fmt.Sprintf("INSERT INTO %s (tn, id, name, tier) VALUES ('%s', 901, 'reborn', 1)", w.TableName("t_orgs", querygen.RepIndexed), t1)),
			step(fmt.Sprintf("INSERT INTO %s (tn, id, name, tier) VALUES ('%s', 901, 'reborn', 1)", w.TableName("t_orgs", querygen.RepPlain), t1)),
			step(fmt.Sprintf("INSERT INTO %s (tn, at, k, b, s) VALUES ('%s', TIMESTAMP '2026-03-02T00:00:00Z', 2, 5, 'reborn_ao')", w.TableName("ao_tenanted", querygen.RepIndexed), t1)),
			step(fmt.Sprintf("INSERT INTO %s (tn, at, k, b, s) VALUES ('%s', TIMESTAMP '2026-03-02T00:00:00Z', 2, 5, 'reborn_ao')", w.TableName("ao_tenanted", querygen.RepPlain), t1)),
		}
		e.execTenant(t1, purgeSteps...)

		// Confirm full MultiCluster == Ref and Indexed == Plain parity after all overlays + PURGE.
		for _, q := range w.GenerateCrossStoreQueries() {
			checkCrossStoreQueryAST(t, e, q)
		}
	})

	// Layer 1 ScopeAudit & tx.Recount() after every generated 3-Store DML step and BuildAgain.
	t.Run("Layer1TxRecountAndScopeAudit", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p,
			step("CREATE TABLE rc_t (id INT64, code STRING, v INT64, PRIMARY KEY (id), UNIQUE (code), INDEX (v))"),
			step("CREATE APPEND ONLY TABLE rc_ao (at TIMESTAMP, k INT64, s STRING, TIME INDEX (at), INDEX (k))"),
			step("CREATE STREAM rc_s"),
		)
		batch(t, p, step("INSERT INTO rc_t (id, code, v) VALUES (1, 'a', 10), (2, 'b', 20)"))

		s, err := p.snapshot(t.Context(), p.journal.CommittedLSN(), false)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		tx := p.newTx(s, newRequest(t.Context(), tenant.ID{}))

		dmlSteps := []string{
			"INSERT INTO rc_t (id, code, v) VALUES (3, 'c', 30)",
			"UPDATE rc_t SET id = 30, v = 300 WHERE id = 3",
			"INSERT INTO rc_t (id, code, v) VALUES (4, 'c', 40) ON CONFLICT (code) DO UPDATE SET v = excluded.v",
			"DELETE FROM rc_t WHERE id = 2",
			"INSERT INTO rc_ao (at, k, s) VALUES (TIMESTAMP '2026-03-01T00:00:00Z', 1, 'x'), (TIMESTAMP '2026-03-01T00:00:00Z', 2, 'y')",
			"EMIT INTO rc_s TYPE 'e1' PAYLOAD X'01' VISIBLE AFTER INTERVAL '1 hour' NAMED 'rc_n1'",
			"CANCEL FROM rc_s NAMED 'rc_n1'",
		}
		for i, sql := range dmlSteps {
			acct := tx.Statement(i)
			parsed, err := parse(sql, 0, statements.RpcExecuteTx, tenant.ID{})
			if err != nil {
				t.Fatalf("parse %q: %v", sql, err)
			}
			pl, err := prepare(tx, parsed, nil, false)
			if err != nil {
				t.Fatalf("prepare %q: %v", sql, err)
			}
			if _, err := exec.Execute(tx, acct, pl, nil, p.lead); err != nil {
				t.Fatalf("execute %q: %v", sql, err)
			}
			if acct.ActiveScopes() != 0 {
				t.Fatalf("after %q: ActiveScopes() = %d, want 0", sql, acct.ActiveScopes())
			}
			if err := tx.Recount(); err != nil {
				t.Fatalf("tx.Recount() after step %d (%q): %v", i, sql, err)
			}
		}

		// Trigger BuildAgain on tx after an online ALTER TABLE and verify tx.Recount() still holds.
		req, _, err := tx.Request()
		if err != nil {
			t.Fatalf("tx.Request: %v", err)
		}
		batch(t, p,
			step("ALTER TABLE rc_t ADD COLUMN extra INT64 DEFAULT 5"),
			step("ALTER TABLE rc_ao ADD COLUMN extra_ao INT64 DEFAULT 6"),
		)
		lsn := p.journal.CommittedLSN()
		if _, err := p.buildAgain(t.Context(), tx, req, lsn); err != nil {
			t.Fatalf("p.buildAgain: %v", err)
		}
		if err := tx.Recount(); err != nil {
			t.Fatalf("tx.Recount() after BuildAgain: %v", err)
		}
	})
}
