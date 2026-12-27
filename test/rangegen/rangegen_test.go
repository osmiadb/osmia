package rangegen_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/test/rangegen"
)

func TestMain(m *testing.M) {
	os.Exit(leakcheck.Run(m))
}

// TestTenantClusterInvariants verifies that SynthesizeTenantCluster matches
// keyspace.BucketOf and produces the exact 6-tenant KV key order:
// PrevBucket < SameBucketPrev < Target < SameBucketPrefixExt < SameBucketNext < NextBucket.
func TestTenantClusterInvariants(t *testing.T) {
	for seed := range uint64(16) {
		const typeID = 7
		tc := rangegen.SynthesizeTenantCluster(seed, typeID)
		b := keyspace.BucketOf(typeID, tc.Target)
		if b != tc.Bucket || b < 1 || b > keyspace.BucketCount-2 {
			t.Fatalf("seed %d: Target %q bucket=%d (want %d in [1..1022])", seed, tc.Target, b, tc.Bucket)
		}
		if got := keyspace.BucketOf(typeID, tc.PrevBucket); got != b-1 {
			t.Fatalf("seed %d: PrevBucket %q bucket=%d, want %d", seed, tc.PrevBucket, got, b-1)
		}
		if got := keyspace.BucketOf(typeID, tc.SameBucketPrev); got != b || tc.SameBucketPrev >= tc.Target {
			t.Fatalf("seed %d: SameBucketPrev %q bucket=%d vs Target %q", seed, tc.SameBucketPrev, got, tc.Target)
		}
		if got := keyspace.BucketOf(typeID, tc.SameBucketPrefixExt); got != b || !strings.HasPrefix(tc.SameBucketPrefixExt, tc.Target) || len(tc.SameBucketPrefixExt) <= len(tc.Target) {
			t.Fatalf("seed %d: SameBucketPrefixExt %q invalid for Target %q", seed, tc.SameBucketPrefixExt, tc.Target)
		}
		if got := keyspace.BucketOf(typeID, tc.SameBucketNext); got != b || tc.SameBucketNext <= tc.SameBucketPrefixExt {
			t.Fatalf("seed %d: SameBucketNext %q not > PrefixExt %q", seed, tc.SameBucketNext, tc.SameBucketPrefixExt)
		}
		if got := keyspace.BucketOf(typeID, tc.NextBucket); got != b+1 {
			t.Fatalf("seed %d: NextBucket %q bucket=%d, want %d", seed, tc.NextBucket, got, b+1)
		}
		ordered := []string{tc.PrevBucket, tc.SameBucketPrev, tc.Target, tc.SameBucketPrefixExt, tc.SameBucketNext, tc.NextBucket}
		var prev []byte
		for i, id := range ordered {
			pref, err := tablekey.TableRowPrefix(10, keyspace.ForTenant(typeID, id))
			if err != nil {
				t.Fatalf("TableRowPrefix(%q): %v", id, err)
			}
			if i > 0 && bytes.Compare(prev, pref) >= 0 {
				t.Fatalf("seed %d: KV prefix order violated between %q (%x) and %q (%x)", seed, ordered[i-1], prev, id, pref)
			}
			prev = pref
		}
	}
}

// The table log has no index and is not SHARED, so its rows take row IDs of
// their tenant: an INSERT writes the row ID map entry of a new row ID, an
// UPDATE keeps the row ID and writes no row ID map entry, a DELETE removes
// the entry of the row, a row inserted again takes the next row ID, and
// TRUNCATE TABLE keeps the counter.
func TestATableWithoutAnIndexWritesItsRowIDs(t *testing.T) {
	for _, mode := range []rangegen.Mode{rangegen.ModeShared, rangegen.ModeTenanted} {
		c := rangegen.NewCluster(0, mode, 7)
		log := c.Tables["log"]
		if len(log.Indexes) != 0 {
			t.Fatalf("%s: the table log has the indexes %+v", mode, log.Indexes)
		}
		db := rangegen.NewShadowDB(c)
		ten := c.TargetTenant()
		row := func(id int64) []rangegen.Value {
			vals := make([]rangegen.Value, len(log.Columns))
			vals[log.PK[0]] = rangegen.IntVal(id)
			if log.HasTenant {
				vals[log.TenantCol] = rangegen.StrVal(ten)
			}
			return vals
		}
		apply := func(m rangegen.Mutation, wantMap []uint64) {
			t.Helper()
			m.Tenant, m.Table = ten, "log"
			fp, err := db.ApplyMutation(m)
			if err != nil {
				t.Fatalf("%s: %s: %v", mode, m.Kind, err)
			}
			var gotMap []uint64
			for _, k := range fp.Keys {
				if k.Kind == rangegen.KSRowIDMap {
					gotMap = append(gotMap, k.RowID)
				}
			}
			if !slices.Equal(gotMap, wantMap) {
				t.Errorf("%s: %s writes the row ID map entries %v, want %v", mode, m.Kind, gotMap, wantMap)
			}
		}
		rowID := func(id int64) uint64 {
			t.Helper()
			_, r := db.FindByPK(ten, "log", []rangegen.Value{rangegen.IntVal(id)})
			if r == nil {
				t.Fatalf("%s: no row %d", mode, id)
			}
			return r.RowID
		}
		apply(rangegen.Mutation{Kind: rangegen.MutInsert, NewValues: row(1)}, []uint64{1})
		apply(rangegen.Mutation{Kind: rangegen.MutInsert, NewValues: row(2)}, []uint64{2})
		apply(rangegen.Mutation{Kind: rangegen.MutUpdateUnindexed, OldPK: []rangegen.Value{rangegen.IntVal(2)}, NewValues: row(2)}, nil)
		apply(rangegen.Mutation{Kind: rangegen.MutDelete, OldPK: []rangegen.Value{rangegen.IntVal(1)}}, []uint64{1})
		apply(rangegen.Mutation{Kind: rangegen.MutInsert, NewValues: row(1)}, []uint64{3})
		if got := rowID(1); got != 3 {
			t.Errorf("%s: the row inserted again has the row ID %d, want 3", mode, got)
		}
		apply(rangegen.Mutation{Kind: rangegen.MutTruncateTable}, nil)
		apply(rangegen.Mutation{Kind: rangegen.MutInsert, NewValues: row(1)}, []uint64{4})
		if got := rowID(1); got != 4 {
			t.Errorf("%s: the row inserted after TRUNCATE TABLE has the row ID %d, want 4", mode, got)
		}
	}
}

// --- Test Harness Plumbing (in-process Node + direct txn.Tx inspection) ---

type testNodeEnv struct {
	n *node.Node
	p *queryprocessor.Processor
}

func openTestNode(t *testing.T) *testNodeEnv {
	t.Helper()
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, err := node.Open(node.Options{
		InMemory: true,
		Clock:    clock.Real{},
		Metrics:  reg,
		Stop:     func(_ context.Context, err error) error { return err },
		Executor: backgroundtest.New(t, clock.Real{}),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := n.Close(context.Background(), false); cerr != nil {
			t.Errorf("close node: %v", cerr)
		}
	})
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return &testNodeEnv{n: n, p: p}
}

func (e *testNodeEnv) execDDL(t *testing.T, sqls ...string) {
	t.Helper()
	steps := make([]queryprocessor.Step, len(sqls))
	for i, s := range sqls {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	if _, err := executeTx(e.p, t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
		t.Fatalf("DDL %v: %v", sqls, err)
	}
}

func (e *testNodeEnv) execBatch(t *testing.T, ten string, sqls ...string) {
	t.Helper()
	steps := make([]queryprocessor.Step, len(sqls))
	for i, s := range sqls {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	if _, err := executeTx(e.p, t.Context(), e.tenant(t, ten), steps, nil, nil); err != nil {
		t.Fatalf("ExecuteTx(%q, %v): %v", ten, sqls, err)
	}
}

// explain returns the rows of EXPLAIN of the statement spec in the tenant
// ten, run with the page size pageSize.
func (e *testNodeEnv) explain(t *testing.T, ten string, spec *rangegen.StmtSpec, pageSize uint32) ([]rangegen.ExplainRow, error) {
	t.Helper()
	var sk sink
	tenID := e.tenant(t, ten)
	tvs := toParamMap(t, spec)
	if pageSize > 0 {
		if _, err := e.p.QueryPage(t.Context(), tenID, "EXPLAIN "+spec.SQL, tvs, pageSize, "", &sk); err != nil {
			return nil, fmt.Errorf("EXPLAIN(pageSize=%d) %q: %w", pageSize, spec.SQL, err)
		}
	} else if err := e.p.Query(t.Context(), tenID, "EXPLAIN "+spec.SQL, tvs, &sk); err != nil {
		return nil, fmt.Errorf("EXPLAIN %q: %w", spec.SQL, err)
	}
	out := make([]rangegen.ExplainRow, len(sk.rows))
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
		keyOrdered := rangegen.KeyOrderedNull
		if !row[9].IsNull() {
			keyOrdered = rangegen.KeyOrderedFalse
			if row[9].AsBool() {
				keyOrdered = rangegen.KeyOrderedTrue
			}
		}
		out[i] = rangegen.ExplainRow{
			ObjectType:   row[0].AsString(),
			SchemaName:   row[1].AsString(),
			ObjectName:   row[2].AsString(),
			KeyType:      row[3].AsString(),
			KeyName:      str(row[4]),
			RangeColumns: rcols,
			Path:         str(row[6]),
			Optional:     row[7].AsBool(),
			SortBranch:   str(row[8]),
			KeyOrdered:   keyOrdered,
		}
	}
	return out, nil
}

// preparePage returns the page request of the shadow for the page of sc,
// and the page token of the node for it: it reads the pages before it on
// both.
func (e *testNodeEnv) preparePage(t *testing.T, s0 *rangegen.ShadowDB, sc *rangegen.Scenario) (*rangegen.ShadowPageReq, string, error) {
	t.Helper()
	if sc.PageMode == rangegen.PageNone {
		return nil, "", nil
	}
	stmt := sc.Target.Spec
	if sc.PageMode == rangegen.PageByteCutoff {
		return &rangegen.ShadowPageReq{PageSize: sc.PageSize, CutoffAfter: 1}, "", nil
	}
	if sc.PageMode == rangegen.PageForwardFirst || sc.PageMode == rangegen.PageNonKeyOrderHeap {
		return &rangegen.ShadowPageReq{PageSize: sc.PageSize}, "", nil
	}
	// Advance PrimePages forward on both ShadowDB and real Processor to obtain
	// synchronized logical boundary and real opaque page_token.
	tenID := e.tenant(t, sc.Tenant)
	tvs := toParamMap(t, stmt)
	var tok string
	var bound *rangegen.ShadowPageBoundary
	var prevBound *rangegen.ShadowPageBoundary
	var prevTok string
	for pIdx := 0; pIdx < sc.PrimePages; pIdx++ {
		var sk sink
		tokens, err := e.p.QueryPage(t.Context(), tenID, stmt.SQL, tvs, sc.PageSize, tok, &sk)
		if err != nil {
			return nil, "", fmt.Errorf("prime page %d QueryPage: %w", pIdx, err)
		}
		shRes, err := rangegen.ShadowExecuteTx(s0, sc.Tenant, sc.AllSteps(), &rangegen.ShadowPageReq{PageSize: sc.PageSize, Boundary: bound})
		if err != nil {
			return nil, "", fmt.Errorf("prime page %d shadow: %w", pIdx, err)
		}
		pt := shRes.Steps[len(shRes.Steps)-1].Page
		prevTok = tokens.Prev
		prevBound = pt.PrevBoundary
		tok = tokens.Next
		bound = pt.NextBoundary
	}
	if sc.PageMode == rangegen.PageReversePrev {
		return &rangegen.ShadowPageReq{PageSize: sc.PageSize, Reverse: true, Boundary: prevBound}, prevTok, nil
	}
	return &rangegen.ShadowPageReq{PageSize: sc.PageSize, Boundary: bound}, tok, nil
}

// shardMachine returns the State Machine of the shard of the tenant ten,
// or of Shard 0 for an empty ten.
func (e *testNodeEnv) shardMachine(t *testing.T, ten string) *statemachine.Machine {
	if ten == "" {
		return e.n.Machine()
	}
	shardID := shardmap.Default().ShardForTenant(e.tenant(t, ten).TypeID(), ten)
	return e.n.ShardMachine(shardID)
}

// openDirectTx opens a transaction of the tenant ten on the shard of the
// tenant shardOf: for a CROSS TENANT query, ten is empty and shardOf names
// the tenant whose shard it reads.
func (e *testNodeEnv) openDirectTx(t *testing.T, ten, shardOf string) *txn.Tx {
	t.Helper()
	m := e.shardMachine(t, shardOf)
	view, err := m.Views().View()
	if err != nil {
		t.Fatalf("open shard view for %q: %v", shardOf, err)
	}
	catVers := catalog.NewVersions()
	cv := catVers.Take(view.CatalogVersion())
	snap := &directSnapshot{View: view, cv: cv, cats: catVers, taken: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	req := account.NewRequest(t.Context(), e.tenant(t, ten), account.User)
	return txn.New(snap, &directLeader{nextRowID: 10000}, req)
}

// runDirectTx runs steps in a transaction of its own of the tenant ten, on
// the shard of the tenant shardOf, with the page of pageReq for the last
// step. query is true for a statement of the Query RPC.
func (e *testNodeEnv) runDirectTx(t *testing.T, ten, shardOf string, steps []rangegen.PlannedStmt, pageReq *rangegen.ShadowPageReq, pageToken string, query bool) (*txn.Tx, exec.Result, error) {
	t.Helper()
	tx := e.openDirectTx(t, ten, shardOf)
	var lastRes exec.Result
	for i, st := range steps {
		acct, err := tx.BeginStatement(i)
		if err != nil {
			_ = tx.Close()
			return nil, exec.Result{}, fmt.Errorf("direct begin statement %d: %w", i, err)
		}
		parsed, parseErr := syntax.ParseCanonical(st.Spec.SQL)
		if parseErr != nil {
			_ = tx.Close()
			return nil, exec.Result{}, fmt.Errorf("direct parse %q: %w", st.Spec.SQL, parseErr)
		}
		params := toParamMap(t, st.Spec)
		isLast := i == len(steps)-1
		paginated := isLast && pageReq != nil && pageReq.PageSize > 0
		reads := catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) })
		cat := bind.Catalog{Uses: tx.Catalog(), Reads: reads, Snapshot: tx.SnapshotCatalog()}
		bound, err := bind.Bind(parsed, cat, bind.Request{Scope: bind.ScopeOf(tx.Tenant()), Paginated: paginated, Query: query, ReadOnly: query})
		if err != nil {
			_ = tx.Close()
			return nil, exec.Result{}, fmt.Errorf("direct bind %q: %w", st.Spec.SQL, err)
		}
		p := plan.Build(bound.Statement)
		values := make([]types.Value, len(bound.Params))
		for id, e := range bound.Params {
			values[id] = types.Null()
			if slot := params[e.Name]; slot.State != bind.ParamOmitted {
				values[id] = slot.Value
			}
		}
		omitted, err := bind.MaskOf(bound.Optionals, bound.Params, func(id int) bool { return params[bound.Params[id].Name].State == bind.ParamOmitted })
		if err != nil {
			_ = tx.Close()
			return nil, exec.Result{}, fmt.Errorf("direct params %q: %w", st.Spec.SQL, err)
		}
		var pr exec.PageRequest
		if paginated {
			dh, ok := e.n.DatabaseHistory().Get()
			if !ok {
				_ = tx.Close()
				return nil, exec.Result{}, fmt.Errorf("direct database history is not initialized")
			}
			pr = exec.PageRequest{
				Size:        pageReq.PageSize,
				Token:       pageToken,
				Fingerprint: exec.QueryFingerprint(dh, parsed, params, tx.Tenant()),
			}
			if pageReq.CutoffAfter > 0 {
				limit, err := access.BytesPageScanLimit(1)
				if err != nil {
					_ = tx.Close()
					return nil, exec.Result{}, fmt.Errorf("direct page scan limit: %w", err)
				}
				pr.ScanLimit = limit
			}
		}
		res, err := exec.ExecutePage(tx, acct, p, &bind.ParamValues{Values: values, Omitted: omitted}, directExecLeader{}, pr)
		if err != nil {
			_ = tx.Close()
			return nil, exec.Result{}, fmt.Errorf("direct exec %q: %w", st.Spec.SQL, err)
		}
		lastRes = res
	}
	return tx, lastRes, nil
}

// checkDirectConflict runs the mutation mut in a transaction of its tenant,
// and reports whether a read of txA overlaps one of its writes, with the
// step and the metadata of the first such read.
func (e *testNodeEnv) checkDirectConflict(t *testing.T, txA *txn.Tx, mut rangegen.Mutation) (conflict bool, step int, meta map[string]string, err error) {
	t.Helper()
	txB := e.openDirectTx(t, mut.Tenant, mut.Tenant)
	defer func() { _ = txB.Close() }()
	for i, sql := range mut.SQLs {
		acct, err := txB.BeginStatement(i)
		if err != nil {
			return false, -1, nil, fmt.Errorf("direct TxB begin statement %d: %w", i, err)
		}
		parsed, parseErr := syntax.ParseCanonical(sql)
		if parseErr != nil {
			return false, -1, nil, fmt.Errorf("direct TxB parse %q: %w", sql, parseErr)
		}
		reads := catalog.Get(func(key []byte) ([]byte, bool, error) { return txB.Get(nil, key) })
		cat := bind.Catalog{Uses: txB.Catalog(), Reads: reads, Snapshot: txB.SnapshotCatalog()}
		bound, err := bind.Bind(parsed, cat, bind.Request{Scope: bind.ScopeOf(txB.Tenant())})
		if err != nil {
			return false, -1, nil, fmt.Errorf("direct TxB bind %q: %w", sql, err)
		}
		if _, err := exec.Execute(txB, acct, plan.Build(bound.Statement), nil, directExecLeader{}); err != nil {
			return false, -1, nil, fmt.Errorf("direct TxB exec %q: %w", sql, err)
		}
	}
	reqB, _, err := txB.Request()
	if err != nil {
		return false, -1, nil, fmt.Errorf("txB.Request: %w", err)
	}
	// Adjudicator checks both reqB.Writes and reqB.BitmapEdits (each ChunkKey is a point write).
	allWrites := slices.Clone(reqB.Writes)
	for _, be := range reqB.BitmapEdits {
		allWrites = append(allWrites, commitrequest.Point(be.Key))
	}
	reqA, _, err := txA.Request()
	if err != nil {
		return false, -1, nil, fmt.Errorf("txA.Request: %w", err)
	}
	for ri, rr := range reqA.Reads {
		for _, wr := range allWrites {
			if readOverlaps(rr, wr) {
				conf := txA.Conflicted(ri)
				return true, conf.Step, readNameToMeta(conf.Name, conf.Step), nil
			}
		}
	}
	return false, -1, nil, nil
}

// readOverlaps reports whether the write wr conflicts with the read rr: it
// writes into the range of rr, and, for a reverse bitmap read, writes the
// reverse key of one of its rows or deletes a range.
func readOverlaps(rr, wr commitrequest.Range) bool {
	if !rangesOverlap(rr.Lower, rr.Upper, wr.Lower, wr.Upper) {
		return false
	}
	if rr.ReverseRows == nil {
		return true
	}
	point := len(wr.Upper) == len(wr.Lower)+1 && wr.Upper[len(wr.Lower)] == 0 && bytes.HasPrefix(wr.Upper, wr.Lower)
	if !point {
		return true
	}
	if !bytes.HasPrefix(wr.Lower, rr.ReversePrefix) {
		return false
	}
	rowID, ok := tablekey.DecodeBitmapReverseSuffix(wr.Lower[len(rr.ReversePrefix):])
	return ok && rr.ReverseRows.Contains(uint64(rowID))
}

func rangesOverlap(aLo, aHi, bLo, bHi []byte) bool {
	if aHi != nil && bytes.Compare(bLo, aHi) >= 0 {
		return false
	}
	if bHi != nil && bytes.Compare(aLo, bHi) >= 0 {
		return false
	}
	return true
}

func readNameToMeta(n catalog.ReadName, step int) map[string]string {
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

type readKeySpaceKind uint8

const (
	readKSNone readKeySpaceKind = iota
	readKSRow
	readKSUnique
	readKSRowIDMap
	readKSIndex
)

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var readKeySpaceKinds = keys.NewTable(keys.Cases[readKeySpaceKind]{
	TableRow:          readKSRow,
	UniqueEntry:       readKSUnique,
	RowIdMap:          readKSRowIDMap,
	IndexEntry:        readKSIndex,
	AutoIncrement:     readKSNone,
	IdempotencyKey:    readKSNone,
	Job:               readKSNone,
	StatementStats:    readKSNone,
	Descriptor:        readKSNone,
	Name:              readKSNone,
	IdCounter:         readKSNone,
	ConsumerState:     readKSNone,
	Role:              readKSNone,
	Grant:             readKSNone,
	Token:             readKSNone,
	Issuer:            readKSNone,
	TokenHash:         readKSNone,
	ClusterState:      readKSNone,
	StreamEnd:         readKSNone,
	ColumnarPart:      readKSNone,
	ColumnarWatermark: readKSNone,
	ShardMap:          readKSNone,
	RowIdCounter:      readKSNone,
	ColumnarMark:      readKSNone,
	StreamEvent:       readKSNone,
	StreamMeta:        readKSNone,
	ScheduleState:     readKSNone,
	TenantFence:       readKSNone,
	OutboxMeta:        readKSNone,
	OutboxPayload:     readKSNone,
	InboxDedup:        readKSNone,
	RetiredDedup:      readKSNone,
	ControlState:      readKSNone,
	DatabaseId:        readKSNone,
	TenantStats:       readKSNone,
	CompletedEvent:    readKSNone,
	JobProgress:       readKSNone,
	TenantJob:         readKSNone,
	TableJobLease:     readKSNone,
	ActiveDmlJob:      readKSNone,
	JobData:           readKSNone,
	RowCell:           readKSNone,
})

// directKeyspaceMismatches returns a finding for each physical keyspace
// that tx.Reads() of txA records (TableRow, UniqueEntry, IndexEntry,
// RowIdMap) and ShadowExecution does not predict, per table, and for each
// that it predicts and txA does not record.
func directKeyspaceMismatches(t *testing.T, cluster *rangegen.Cluster, txARes *rangegen.TxShadowResult, txA *txn.Tx) []string {
	t.Helper()
	// Resolve table ObjectID -> table name from txA's catalog.
	idToName := map[ids.ObjectID]string{}
	for _, name := range cluster.TableOrder {
		target, found, err := txA.Catalog().Name(catalog.PublicID, name)
		if err != nil || !found {
			t.Fatalf("lookup table %s: found=%v err=%v", name, found, err)
		}
		idToName[target.ID] = name
	}

	type tblKS struct {
		table string
		kind  rangegen.KeySpaceKind
	}
	gotKS := map[tblKS]bool{}
	for _, rd := range txA.Reads() {
		name, ok := idToName[rd.Object]
		if !ok || name == "log" {
			continue
		}
		switch readKeySpaceKinds.Get(rd.Kind) {
		case readKSNone:
		case readKSRow:
			gotKS[tblKS{name, rangegen.KSRow}] = true
		case readKSUnique:
			gotKS[tblKS{name, rangegen.KSUnique}] = true
		case readKSRowIDMap:
			gotKS[tblKS{name, rangegen.KSRowIDMap}] = true
		case readKSIndex:
			// A 0x01 read is a point read or a reverse bitmap read, and a
			// 0x00 read a range.
			if rd.ReverseRows() != nil || len(rd.Upper) == len(rd.Lower)+1 && rd.Upper[len(rd.Lower)] == 0 {
				gotKS[tblKS{name, rangegen.KSBitmapRev}] = true
			} else {
				gotKS[tblKS{name, rangegen.KSBitmapFwd}] = true
			}
		}
	}

	wantKS := map[tblKS]bool{}
	for _, rs := range txARes.Reads {
		wantKS[tblKS{rs.Table, rs.KeySpace()}] = true
	}

	var out []string
	for k := range wantKS {
		if !gotKS[k] {
			out = append(out, fmt.Sprintf("tx.Reads() misses the predicted keyspace (%s, %s); got=%v want=%v", k.table, k.kind, gotKS, wantKS))
		}
	}
	for k := range gotKS {
		if !wantKS[k] {
			out = append(out, fmt.Sprintf("tx.Reads() records the unexpected keyspace (%s, %s); got=%v want=%v", k.table, k.kind, gotKS, wantKS))
		}
	}
	slices.Sort(out)
	return out
}

func (e *testNodeEnv) loadShadowDB(t *testing.T, cluster *rangegen.Cluster) *rangegen.ShadowDB {
	t.Helper()
	db := rangegen.NewShadowDB(cluster)
	for _, ten := range cluster.AllTenants() {
		tenID := e.tenant(t, ten)
		for _, name := range cluster.TableOrder {
			if name == "log" {
				continue
			}
			tbl := cluster.Tables[name]
			var sk sink
			if err := e.p.Query(t.Context(), tenID, tbl.SelectAllSQL(), nil, &sk); err != nil {
				t.Fatalf("loadShadowDB(%q, %s): %v", ten, name, err)
			}
			ts := db.Table(ten, name)
			for i, raw := range sk.rows {
				vals := make([]rangegen.Value, len(tbl.Columns))
				for c, col := range tbl.Columns {
					vals[c] = fromTypesValue(t, col.Kind, raw[c])
				}
				ts.Rows = append(ts.Rows, rangegen.ShadowRow{RowID: uint64(i + 1), Values: vals})
			}
			slices.SortFunc(ts.Rows, func(a, b rangegen.ShadowRow) int {
				return rangegen.CompareTuple(rangegen.ExtractPK(tbl, a.Values), rangegen.ExtractPK(tbl, b.Values))
			})
		}
	}
	return db
}

// --- Direct Snapshot / Leader Adapters ---

type directSnapshot struct {
	*statemachine.View
	cv    *catalog.Version
	cats  *catalog.Versions
	taken time.Time
}

func (s *directSnapshot) Taken() time.Time          { return s.taken }
func (s *directSnapshot) Catalog() *catalog.Version { return s.cv }
func (s *directSnapshot) Check() error              { return nil }
func (s *directSnapshot) Columnar() (txn.ColumnarReader, bool) {
	return txn.StateReader(s.View), true
}
func (s *directSnapshot) Close() error {
	s.cats.Release(s.cv)
	return s.View.Close()
}

type directLeader struct {
	nextRowID uint64
}

func (l *directLeader) NewObjectID() (uint64, error) {
	l.nextRowID++
	return l.nextRowID, nil
}
func (l *directLeader) TakeNumber(_ context.Context, _ commitrequest.Mark, _, _ uint64, _ logentry.LSN) (uint64, error) {
	l.nextRowID++
	return l.nextRowID, nil
}
func (l *directLeader) TakeNumbersIfMatch(_ context.Context, takes []commitrequest.CounterTake, _ logentry.LSN) (commitrequest.CounterTakeOutcome, error) {
	cur := l.nextRowID
	for _, tk := range takes {
		from := max(cur, tk.Floor)
		next := from + 1
		if next != tk.Want {
			obs := make([]uint64, len(takes))
			for j := range obs {
				obs[j] = l.nextRowID
			}
			return commitrequest.CounterTakesMismatch{Observed: obs}, nil
		}
		cur = next
	}
	l.nextRowID = cur
	return commitrequest.CounterTakesMatched{}, nil
}

type directExecLeader struct{}

func (directExecLeader) NewV7() uuid.UUID       { return uuid.NewV4() }
func (directExecLeader) NewV4() uuid.UUID       { return uuid.NewV4() }
func (directExecLeader) Server() sysview.Server { return sysview.Server{} }

func (directExecLeader) SystemLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.LookupFunc {
	return nil
}

func (directExecLeader) SystemShardLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.ShardLookupFunc {
	return nil
}

func (directExecLeader) SystemJobsLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.JobsLookupFunc {
	return nil
}

// --- Value & Metadata Conversion Helpers ---

type sink struct {
	cols []bind.Column
	rows [][]types.Value
}

func (s *sink) Columns(cols []bind.Column) error {
	s.cols = slices.Clone(cols)
	return nil
}
func (s *sink) Row(v []types.Value) error {
	s.rows = append(s.rows, slices.Clone(v))
	return nil
}

// tenant returns the tenant of the tenant ID id of the tenant type of the
// Cluster in the catalog of e, or the zero Key for an empty id.
func (e *testNodeEnv) tenant(t *testing.T, id string) tenant.Key {
	t.Helper()
	if id == "" {
		return tenant.Key{}
	}
	tid, err := e.p.ResolveTenant(t.Context(), rangegen.TenantType, id, dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatalf("resolve the tenant %q: %v", id, err)
	}
	return tid
}

// toParamMap returns the named parameters of a request that sends the
// parameters of spec as $p1, $p2, and so on: NULL for a NULL value, and none
// for a parameter of spec.Absent.
func toParamMap(t *testing.T, spec *rangegen.StmtSpec) queryprocessor.ParamMap {
	t.Helper()
	if len(spec.Params) == 0 {
		return nil
	}
	out := make(queryprocessor.ParamMap, len(spec.Params))
	for i, v := range spec.Params {
		if spec.Absent[i] {
			continue
		}
		tv := toTypesValue(t, v)
		slot := bind.ParamSlot{State: bind.ParamValue, Value: tv}
		if tv.IsNull() {
			slot = bind.ParamSlot{State: bind.ParamNull, Value: types.Null()}
		}
		out["p"+strconv.Itoa(i+1)] = slot
	}
	return out
}

func toTypesValue(t *testing.T, v rangegen.Value) types.Value {
	t.Helper()
	if v.Null {
		return types.Null()
	}
	none := func() types.Value {
		t.Fatalf("no generated column has the type %s", v.Kind.Name())
		return types.Null()
	}
	return v.Kind.Match(sqltypes.Cases[func() types.Value]{
		Bool:   none,
		Int64:  func() types.Value { return types.Int64Value(v.Int) },
		Uint64: none,
		Decimal: func() types.Value {
			d, err := decimal.Parse(v.Text())
			if err != nil {
				t.Fatal(err)
			}
			return types.DecimalValue(d)
		},
		Float64:   none,
		String:    func() types.Value { return types.StringValue(v.Str) },
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array: func() types.Value {
			elems := make([]types.Value, len(v.Elems))
			for i, s := range v.Elems {
				elems[i] = types.StringValue(s)
			}
			return types.ArrayValue(elems)
		},
		Struct: none,
		Map:    none,
	})()
}

func fromResultRows(t *testing.T, res exec.Result) [][]rangegen.Value {
	t.Helper()
	out := make([][]rangegen.Value, len(res.Rows))
	for i, r := range res.Rows {
		row := make([]rangegen.Value, len(r))
		for j, v := range r {
			row[j] = fromTypesValue(t, kindOfType(t, res.Columns[j].Type), v)
		}
		out[i] = row
	}
	return out
}

func kindOfType(t *testing.T, ty types.Type) sqltypes.Type {
	t.Helper()
	k, ok := ty.ValueType().Kind().SQLType()
	if !ok {
		t.Fatalf("unsupported column type %s", ty)
	}
	return k
}

func fromTypesValue(t *testing.T, k sqltypes.Type, v types.Value) rangegen.Value {
	t.Helper()
	if v.IsNull() {
		return rangegen.NullVal(k)
	}
	none := func() rangegen.Value {
		t.Fatalf("no generated column has the type %s", k.Name())
		return rangegen.Value{}
	}
	return k.Match(sqltypes.Cases[func() rangegen.Value]{
		Bool:   none,
		Int64:  func() rangegen.Value { return rangegen.IntVal(v.AsInt64()) },
		Uint64: none,
		Decimal: func() rangegen.Value {
			d := v.AsDecimal()
			s := d.Format(2)
			neg := strings.HasPrefix(s, "-")
			whole, frac, _ := strings.Cut(strings.TrimPrefix(s, "-"), ".")
			frac = (frac + "00")[:2]
			var n int64
			for i := range len(whole) {
				n = n*10 + int64(whole[i]-'0')
			}
			n = n*100 + int64(frac[0]-'0')*10 + int64(frac[1]-'0')
			if neg {
				n = -n
			}
			return rangegen.DecVal(n)
		},
		Float64:   none,
		String:    func() rangegen.Value { return rangegen.StrVal(v.AsString()) },
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array: func() rangegen.Value {
			src := v.Elems()
			elems := make([]string, len(src))
			for i, e := range src {
				elems[i] = e.AsString()
			}
			return rangegen.ArrVal(elems...)
		},
		Struct: none,
		Map:    none,
	})()
}

func errorMetadata(t *testing.T, e *dberr.Error) map[string]string {
	t.Helper()
	ce := e.Wire("")
	for _, d := range ce.Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Fatal(err)
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			return info.GetMetadata()
		}
	}
	return nil
}

// executeTx runs steps in l as ExecuteTx does, and as ExecuteCatalogTx does
// when tn is the zero ID and the first step is a statement that
// ExecuteCatalogTx sends, such as DDL.
func executeTx(l *queryprocessor.Processor, ctx context.Context, tn tenant.Key, steps []queryprocessor.Step, fit func([]exec.Result) error, key *queryprocessor.Idempotency) ([]exec.Result, error) {
	if _, ok := tn.Get(); !ok && len(steps) > 0 {
		if p, err := syntax.ParseCanonical(steps[0].SQL); err == nil && p.Statement.Kind().Class().Sends(statements.RpcExecuteCatalogTx) {
			res, _, err := l.ExecuteCatalogTx(ctx, steps, fit, key)
			return res, err
		}
	}
	return l.ExecuteTx(ctx, tn, steps, fit, key)
}

// TenantBucket gives the bucket of keyspace.BucketOf on both sides of the
// length that its stack buffer holds, and allocates nothing up to that length.
func TestTenantBucketAgreesWithTheKeyspaceAndDoesNotAllocate(t *testing.T) {
	for _, n := range []int{1, 64, 1015, 1016, 1017, 4096} {
		id := strings.Repeat("a", n)
		for _, typeID := range []uint64{1, 2, uint64(keyspace.MaxTenantTypeID - 1)} {
			if got, want := rangegen.TenantBucket(typeID, id), keyspace.BucketOf(ids.TenantTypeID(typeID), id); got != want {
				t.Errorf("TenantBucket(%d, %d bytes) = %d, want %d", typeID, n, got, want)
			}
		}
	}
	id := strings.Repeat("a", 1016)
	if allocs := testing.AllocsPerRun(100, func() { rangegen.TenantBucket(1, id) }); allocs != 0 {
		t.Errorf("TenantBucket of a 1016-byte tenant ID allocates %v times, want 0", allocs)
	}
}
