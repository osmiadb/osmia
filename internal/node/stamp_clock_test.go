package node

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/dbid"
	"github.com/osmiadb/osmia/internal/node/internal/termclock"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type fakeDBIDView struct {
	idRaw  [ids.DatabaseHistorySize]byte
	keyRaw [stamp.SigningKeySize]byte
}

func (v fakeDBIDView) Get(key []byte) ([]byte, bool, error) {
	switch {
	case bytes.Equal(key, keyspace.DatabaseIdKey()):
		return bytes.Clone(v.idRaw[:]), true, nil
	case bytes.Equal(key, keyspace.StampSigningKeyKey()):
		return bytes.Clone(v.keyRaw[:]), true, nil
	default:
		return nil, false, nil
	}
}
func (fakeDBIDView) CatalogVersion() logentry.LSN { return 0 }
func (fakeDBIDView) LSN() logentry.LSN            { return 0 }
func (fakeDBIDView) Close() error                 { return nil }

func openSkewedNode(t *testing.T, base time.Time, shardOffsets map[ids.ShardID]time.Duration) (*Node, *queryprocessor.Processor, ids.DatabaseHistory) {
	t.Helper()
	h, _, codes := testHalter()
	baseClk := fixedNodeClock{now: base}
	n, err := Open(withExecutor(t, Options{InMemory: true, Clock: baseClk, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(t.Context(), true); err != nil {
			t.Errorf("close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	shardClocks := make(map[ids.ShardID]clock.Clock, len(shardOffsets))
	for id, off := range shardOffsets {
		shardClocks[id] = fixedNodeClock{now: base.Add(off)}
	}
	tc, err := termclock.OpenWithShardClocks(nil, "", baseClk, true, shardClocks)
	if err != nil {
		t.Fatalf("OpenWithShardClocks: %v", err)
	}
	n.termClock = tc
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead: %v", err)
	}
	// Replace cached database identity with history number 2 so tests can
	// construct both server_newer (history 1) and server_older (history 3)
	// tokens cleanly.
	cur, ok := n.dbID.Get().Get()
	if !ok {
		t.Fatal("missing database identity after Lead")
	}
	hist2, err := ids.NewDatabaseHistory(cur.DatabaseID(), 2, cur.HistoryID())
	if err != nil {
		t.Fatal(err)
	}
	sk, err := stamp.GenerateSigningKey(bytes.NewReader(bytes.Repeat([]byte{0x5a}, stamp.SigningKeySize)), opt.None[stamp.SigningKey]())
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := n.dbID.LoadOrInit(t.Context(), fakeDBIDView{idRaw: hist2.Bytes(), keyRaw: sk.Bytes()}, dbid.Committer{})
	if err != nil || loaded != hist2 {
		t.Fatalf("LoadOrInit(hist2) = (%v, %v), want %v", loaded, err, hist2)
	}
	return n, lead, hist2
}

func distinctTenantShards(t *testing.T, lead *queryprocessor.Processor, count int) ([]tenant.Key, []ids.ShardID) {
	t.Helper()
	sm := shardmap.Default()
	seen := make(map[ids.ShardID]bool, count)
	tenants := make([]tenant.Key, 0, count)
	shards := make([]ids.ShardID, 0, count)
	for i := 0; len(tenants) < count; i++ {
		name := fmt.Sprintf("skew-t-%d", i)
		tk, err := lead.ResolveTenant(t.Context(), "tk_skew", name, dberr.Sprintf("the tenant of the test"))
		if err != nil {
			t.Fatalf("resolve tenant %s: %v", name, err)
		}
		tid, _ := tk.Get()
		sid := sm.ShardForTenant(tk.TypeID(), tid)
		if sid == shardmap.GlobalID || sid == shardmap.MetaID || seen[sid] {
			continue
		}
		seen[sid] = true
		tenants = append(tenants, tk)
		shards = append(shards, sid)
	}
	return tenants, shards
}

func verifyNodeStamp(t *testing.T, r queryprocessor.ShardRouter, tok string) ids.Stamp {
	t.Helper()
	p, err := stamp.Parse(tok)
	if err != nil {
		t.Fatalf("stamp.Parse(%q): %v", tok, err)
	}
	st, err := r.VerifyStamp(p)
	if err != nil {
		t.Fatalf("VerifyStamp(%q): %v", tok, err)
	}
	return st
}

func flipNodeHexAt(s string, idx int) string {
	b := []byte(s)
	if b[idx] == '0' {
		b[idx] = '1'
	} else {
		b[idx] = '0'
	}
	return string(b)
}

func checkNodeReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != want {
		t.Fatalf("%s: err = %v, want %s", what, err, want.Reason())
	}
}

func checkNodeWatermarkCause(t *testing.T, what string, err error, wantCause string) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.WatermarkInvalid {
		t.Fatalf("%s: err = %v, want WATERMARK_INVALID", what, err)
	}
	got, has := de.Value(reasons.MetadataWatermarkCause)
	if !has || got != wantCause {
		t.Fatalf("%s: watermarkCause = (%q, %t), want %q", what, got, has, wantCause)
	}
}

func dummyStampForHistory(t *testing.T, dh ids.DatabaseHistory, st ids.Stamp) string {
	t.Helper()
	key, err := stamp.GenerateSigningKey(bytes.NewReader(bytes.Repeat([]byte{0x42}, stamp.SigningKeySize)), opt.None[stamp.SigningKey]())
	if err != nil {
		t.Fatal(err)
	}
	tok, err := stamp.Encode(dh, key, st)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func TestIndependentShardLeaderClocksEnforceAfterStampCausality(t *testing.T) {
	t0 := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	s0 := ids.StampOf(t0)
	s10 := ids.StampOf(t0.Add(10 * time.Second))
	s20 := ids.StampOf(t0.Add(20 * time.Second))

	// Use a temporary lookup on the default shard map to assign 5 distinct data
	// shards: A (+10s), B/C/D/E (+0s), and Global (+20s).
	offsets := map[ids.ShardID]time.Duration{
		shardmap.GlobalID: 20 * time.Second,
	}
	for _, sid := range AllShardIDs() {
		if sid != shardmap.MetaID && sid != shardmap.GlobalID {
			offsets[sid] = 0
		}
	}
	// Resolve shard assignments first by opening with default offsets, then
	// picking shard A and shifting it to +10s using a second skewed node.
	var shardAID ids.ShardID
	{
		nProbe, leadProbe, _ := openSkewedNode(t, t0, offsets)
		if _, _, err := leadProbe.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_skew AS STRING"},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		_, shards := distinctTenantShards(t, leadProbe, 5)
		shardAID = shards[0]
		_ = nProbe
	}
	offsets[shardAID] = 10 * time.Second

	n, lead, hist2 := openSkewedNode(t, t0, offsets)
	if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_skew AS STRING"},
		{SQL: "CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED"},
		{SQL: "CREATE TABLE t_items (tenant_id tk_skew, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tenant_id)"},
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
		t.Fatal(err)
	}

	tenants, shards := distinctTenantShards(t, lead, 5)
	tnA, tnB, tnC, tnD, tnE := tenants[0], tenants[1], tenants[2], tenants[3], tenants[4]
	if shards[0] != shardAID {
		t.Fatalf("shardA = %s, want %s", shards[0], shardAID)
	}
	shA, shB, shC, shD, shE := n.byID[shards[0]], n.byID[shards[1]], n.byID[shards[2]], n.byID[shards[3]], n.byID[shards[4]]
	for i, s := range []*shardUnit{shA, shB, shC, shD, shE} {
		for j, o := range []*shardUnit{shA, shB, shC, shD, shE} {
			if i != j && s.id == o.id {
				t.Fatalf("tenants %d and %d mapped to same shard %s", i, j, s.id)
			}
		}
	}

	// Global commits a SHARED table write at globalWriteStamp >= t0 + 20s.
	_, gMeta, err := lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Steps: []queryprocessor.Step{{SQL: "INSERT INTO plans (id, lim) VALUES (1, 100)"}},
		Auth:  queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	globalWriteStamp := verifyNodeStamp(t, n.router, gMeta.Stamp)
	if globalWriteStamp < s20 {
		t.Fatalf("globalWriteStamp = %v, want >= %v", globalWriteStamp, s20)
	}
	<-n.ref.Wait(n.global.log.CommittedLSN())

	// Tenant Shard A commits a write at shardAStamp >= t0 + 10s and reads it back.
	_, aMeta, err := lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tnA,
		Steps:  []queryprocessor.Step{{SQL: "INSERT INTO t_items (id, v) VALUES (1, 'a')"}},
		Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	shardATok := aMeta.Stamp
	shardAStamp := verifyNodeStamp(t, n.router, shardATok)
	if shardAStamp < s10 || shardAStamp >= s20 {
		t.Fatalf("shardAStamp = %v, want in [%v, %v)", shardAStamp, s10, s20)
	}
	var shardAReadTok string
	var rows queryRowsNode
	qCtx := queryprocessor.WithStampReport(t.Context(), func(s string) { shardAReadTok = s })
	if _, err := lead.FencedQueryPage(qCtx, tnA, fencetoken.Digest{}, "SELECT v FROM t_items WHERE id = 1", nil, 0, "", &rows, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatal(err)
	}
	if got := verifyNodeStamp(t, n.router, shardAReadTok); got != shardAStamp {
		t.Fatalf("shardAReadStamp = %v, want %v", got, shardAStamp)
	}

	// Build rejected after_stamp tokens.
	otherDBID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-00000000d004")
	if err != nil {
		t.Fatal(err)
	}
	otherHistID, err := ids.ParseHistoryID("44444444444444444444444444444444")
	if err != nil {
		t.Fatal(err)
	}
	wrongDBHist, err := ids.NewDatabaseHistory(otherDBID, 2, otherHistID)
	if err != nil {
		t.Fatal(err)
	}
	oldHist, err := ids.NewDatabaseHistory(hist2.DatabaseID(), 1, otherHistID)
	if err != nil {
		t.Fatal(err)
	}
	newHist, err := ids.NewDatabaseHistory(hist2.DatabaseID(), 3, otherHistID)
	if err != nil {
		t.Fatal(err)
	}
	futureValidTok, err := n.router.SignStamp(s20.Add(ids.DurationMicrosOf(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	maxStampTok, err := n.router.SignStamp(stamp.MaxStamp)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Baseline independence & zero clock advance on Shard B BEFORE any accepted causal advance.
	_, b0Meta, err := lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tnB,
		Steps:  []queryprocessor.Step{{SQL: "INSERT INTO t_items (id, v) VALUES (1, 'b0')"}},
		Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if stampB0 := verifyNodeStamp(t, n.router, b0Meta.Stamp); stampB0 >= shardAStamp || stampB0 < s0 {
		t.Fatalf("baseline stampB0 = %v, want in [%v, %v)", stampB0, s0, shardAStamp)
	}

	for _, tc := range []struct {
		name      string
		raw       string
		want      reasons.Error
		wantCause string
	}{
		{"malformed", "not-a-stamp", reasons.InvalidValue, ""},
		{"wrong_db", dummyStampForHistory(t, wrongDBHist, s20), reasons.WatermarkInvalid, "different_database"},
		{"old_history", dummyStampForHistory(t, oldHist, s20), reasons.WatermarkInvalid, "server_newer"},
		{"new_history", dummyStampForHistory(t, newHist, s20), reasons.WatermarkInvalid, "server_older"},
		{"tampered_hmac", flipNodeHexAt(futureValidTok, stamp.EncodedLen-1), reasons.InvalidValue, ""},
		{"max_stamp", maxStampTok, reasons.InvalidValue, ""},
	} {
		_, _, err := lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
			Tenant:     tnB,
			Steps:      []queryprocessor.Step{{SQL: "INSERT INTO t_items (id, v) VALUES (2, 'bad')"}},
			AfterStamp: tc.raw,
			Auth:       queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if tc.wantCause != "" {
			checkNodeWatermarkCause(t, tc.name, err, tc.wantCause)
		} else {
			checkNodeReason(t, tc.name, err, tc.want)
		}
	}

	// Non-Stream assertion abort carrying shardATok must not advance Shard B.
	_, _, err = lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tnB,
		Steps: []queryprocessor.Step{{
			SQL:    "UPDATE t_items SET v = 'assert-fail' WHERE id = 999",
			Assert: queryprocessor.Assertion{Matched: opt.Some(queryprocessor.CountBound{Op: queryprocessor.BoundEq, Target: queryprocessor.FixedCount(1)})},
		}},
		AfterStamp: shardATok,
		Auth:       queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	})
	checkNodeReason(t, "assertion abort", err, reasons.AssertionFailed)

	// Non-Stream OCC conflict abort carrying shardATok must not advance Shard B.
	err = lead.Transaction(t.Context(), queryprocessor.Begin{
		Tenant: tnB,
		Cap:    internalcap.MintLoopbackDataTx(),
	}, func(tx *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, serr := tx.Execute(queryprocessor.Step{SQL: "SELECT v FROM t_items WHERE id = 1"}); serr != nil {
			return queryprocessor.Rollback, serr
		}
		if _, _, serr := lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
			Tenant: tnB,
			Steps:  []queryprocessor.Step{{SQL: "UPDATE t_items SET v = 'winner' WHERE id = 1"}},
			Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
		}); serr != nil {
			return queryprocessor.Rollback, serr
		}
		if serr := tx.SetAfterStamp(shardATok); serr != nil {
			return queryprocessor.Rollback, serr
		}
		if _, serr := tx.Execute(queryprocessor.Step{SQL: "UPDATE t_items SET v = 'loser' WHERE id = 1"}); serr != nil {
			return queryprocessor.Rollback, serr
		}
		return queryprocessor.Commit, nil
	})
	checkNodeReason(t, "non-Stream conflict abort", err, reasons.TxConflict)

	// Plain write on Shard B must still commit < t0 + 10s.
	_, b1Meta, err := lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tnB,
		Steps:  []queryprocessor.Step{{SQL: "INSERT INTO t_items (id, v) VALUES (3, 'b1')"}},
		Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if stampB1 := verifyNodeStamp(t, n.router, b1Meta.Stamp); stampB1 >= s10 {
		t.Fatalf("Shard B clock leaked after rejected validation / abort: %v >= %v", stampB1, s10)
	}
	if got := n.termClock.ForShard(shB.id, opt.None[ids.Stamp]()).StampNow(); got >= s10 {
		t.Fatalf("Shard B LeaderClock = %v, want < %v", got, s10)
	}

	// Read SHARED table via Tenant Shard B to obtain a stamp >= t0 + 20s.
	var sharedReadTok string
	sCtx := queryprocessor.WithStampReport(t.Context(), func(s string) { sharedReadTok = s })
	if _, err := lead.FencedQueryPage(sCtx, tnB, fencetoken.Digest{}, "SELECT lim FROM plans WHERE id = 1", nil, 0, "", &rows, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatal(err)
	}
	sharedReadStamp := verifyNodeStamp(t, n.router, sharedReadTok)
	if sharedReadStamp < s20 {
		t.Fatalf("sharedReadStamp = %v, want >= %v", sharedReadStamp, s20)
	}

	// 2. Path 1 — after_stamp x ExecuteTx on Shard B (first causal advance == shardAStamp + 1µs).
	_, b2Meta, err := lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant:     tnB,
		Steps:      []queryprocessor.Step{{SQL: "INSERT INTO t_items (id, v) VALUES (4, 'b2')"}},
		AfterStamp: shardATok,
		Auth:       queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if stampB2 := verifyNodeStamp(t, n.router, b2Meta.Stamp); stampB2 != shardAStamp.Next() {
		t.Fatalf("Path 1 ExecuteTx first causal stampB2 = %v, want exact %v", stampB2, shardAStamp.Next())
	}
	_, b3Meta, err := lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant:     tnB,
		Steps:      []queryprocessor.Step{{SQL: "INSERT INTO t_items (id, v) VALUES (5, 'b3')"}},
		AfterStamp: sharedReadTok,
		Auth:       queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if stampB3 := verifyNodeStamp(t, n.router, b3Meta.Stamp); stampB3 <= sharedReadStamp {
		t.Fatalf("Path 1 ExecuteTx SHARED read after_stamp = %v, want > %v", stampB3, sharedReadStamp)
	}

	// 3. Path 2 — after_stamp x interactive CommitTx on fresh unadvanced Shard C.
	var c1Tok string
	if err := lead.Transaction(t.Context(), queryprocessor.Begin{
		Tenant:   tnC,
		SetStamp: func(s string) { c1Tok = s },
		Cap:      internalcap.MintLoopbackDataTx(),
	}, func(tx *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, serr := tx.Execute(queryprocessor.Step{SQL: "INSERT INTO t_items (id, v) VALUES (1, 'c1')"}); serr != nil {
			return queryprocessor.Rollback, serr
		}
		return queryprocessor.Commit, tx.SetAfterStamp(shardAReadTok)
	}); err != nil {
		t.Fatal(err)
	}
	if stampC1 := verifyNodeStamp(t, n.router, c1Tok); stampC1 != shardAStamp.Next() {
		t.Fatalf("Path 2 interactive first causal stampC1 = %v, want exact %v", stampC1, shardAStamp.Next())
	}
	var c2Tok string
	if err := lead.Transaction(t.Context(), queryprocessor.Begin{
		Tenant:   tnC,
		SetStamp: func(s string) { c2Tok = s },
		Cap:      internalcap.MintLoopbackDataTx(),
	}, func(tx *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, serr := tx.Execute(queryprocessor.Step{SQL: "INSERT INTO t_items (id, v) VALUES (2, 'c2')"}); serr != nil {
			return queryprocessor.Rollback, serr
		}
		return queryprocessor.Commit, tx.SetAfterStamp(sharedReadTok)
	}); err != nil {
		t.Fatal(err)
	}
	if stampC2 := verifyNodeStamp(t, n.router, c2Tok); stampC2 <= sharedReadStamp {
		t.Fatalf("Path 2 interactive SHARED read after_stamp = %v, want > %v", stampC2, sharedReadStamp)
	}

	// 4. Path 3 — 0-row SHARED-reading idempotency_key write x ExecuteTx on fresh unadvanced Shard D.
	dKey := &queryprocessor.Idempotency{
		Key:      "k-path3-shard-d",
		TTL:      time.Hour,
		Hash:     sha256.Sum256([]byte("d")),
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	_, dMeta, err := lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tnD,
		Steps:  []queryprocessor.Step{{SQL: "UPDATE t_items SET v = 'd' WHERE id = 999 AND EXISTS (SELECT 1 FROM plans WHERE id = 1)"}},
		Key:    dKey,
		Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if stampD := verifyNodeStamp(t, n.router, dMeta.Stamp); stampD != globalWriteStamp.Next() {
		t.Fatalf("Path 3 ExecuteTx 0-row SHARED idempotency stampD = %v, want exact %v", stampD, globalWriteStamp.Next())
	}

	// 5. Path 4 — 0-row SHARED-reading idempotency_key write x interactive CommitTx on fresh unadvanced Shard E.
	eKey := &queryprocessor.InteractiveKey{
		Key:      "k-path4-shard-e",
		TTL:      time.Hour,
		Hash:     sha256.Sum256([]byte("e")),
		Response: func() ([]byte, error) { return nil, nil },
		Replay:   func([]byte, logentry.LSN) error { return nil },
	}
	var eTok string
	if err := lead.Transaction(t.Context(), queryprocessor.Begin{
		Tenant:   tnE,
		Key:      eKey,
		SetStamp: func(s string) { eTok = s },
		Cap:      internalcap.MintLoopbackDataTx(),
	}, func(tx *queryprocessor.Interactive) (queryprocessor.End, error) {
		_, serr := tx.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"})
		return queryprocessor.Commit, serr
	}); err != nil {
		t.Fatal(err)
	}
	if stampE := verifyNodeStamp(t, n.router, eTok); stampE != globalWriteStamp.Next() {
		t.Fatalf("Path 4 interactive 0-row SHARED idempotency stampE = %v, want exact %v", stampE, globalWriteStamp.Next())
	}
	_ = shA
	_ = shC
	_ = shD
	_ = shE
}

type queryRowsNode struct {
	cols []queryprocessor.Column
	rows int
}

func (q *queryRowsNode) Columns(c []queryprocessor.Column) error { q.cols = c; return nil }
func (q *queryRowsNode) Row([]types.Value) error                 { q.rows++; return nil }

func TestAfterStampRejectedProbeClockAdvanceScaling(t *testing.T) {
	sizes := workmeter.Sizes{Small: 16, Large: 256}
	t0 := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	s20 := ids.StampOf(t0.Add(20 * time.Second))

	type envCase struct {
		n        *Node
		lead     *queryprocessor.Processor
		tnB      tenant.Key
		shB      *shardUnit
		probes   []string
		validTok string
		seq      int
	}
	setup := func(t *testing.T, rowCount int) *envCase {
		t.Helper()
		offsets := map[ids.ShardID]time.Duration{
			shardmap.GlobalID: 20 * time.Second,
		}
		for _, sid := range AllShardIDs() {
			if sid != shardmap.MetaID && sid != shardmap.GlobalID {
				offsets[sid] = 0
			}
		}
		n, lead, hist2 := openSkewedNode(t, t0, offsets)
		if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_skew AS STRING"},
			{SQL: "CREATE TABLE t_items (tenant_id tk_skew, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tenant_id)"},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
			t.Fatal(err)
		}
		tenants, shards := distinctTenantShards(t, lead, 1)
		tnB, shB := tenants[0], n.byID[shards[0]]
		for i := range rowCount {
			if _, _, err := lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
				Tenant: tnB,
				Steps:  []queryprocessor.Step{{SQL: fmt.Sprintf("INSERT INTO t_items (id, v) VALUES (%d, 'r-%d')", i, i)}},
				Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
			}); err != nil {
				t.Fatal(err)
			}
		}
		otherDBID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-00000000e005")
		if err != nil {
			t.Fatal(err)
		}
		otherHistID, err := ids.ParseHistoryID("55555555555555555555555555555555")
		if err != nil {
			t.Fatal(err)
		}
		wrongDB, _ := ids.NewDatabaseHistory(otherDBID, 2, otherHistID)
		oldHist, _ := ids.NewDatabaseHistory(hist2.DatabaseID(), 1, otherHistID)
		newHist, _ := ids.NewDatabaseHistory(hist2.DatabaseID(), 3, otherHistID)
		validTok, err := n.router.SignStamp(s20)
		if err != nil {
			t.Fatal(err)
		}
		maxTok, err := n.router.SignStamp(stamp.MaxStamp)
		if err != nil {
			t.Fatal(err)
		}
		probes := []string{
			"bad-" + strings.Repeat("x", 10),
			dummyStampForHistory(t, wrongDB, s20),
			dummyStampForHistory(t, oldHist, s20),
			dummyStampForHistory(t, newHist, s20),
			flipNodeHexAt(validTok, stamp.EncodedLen-1),
			maxTok,
		}
		return &envCase{n: n, lead: lead, tnB: tnB, shB: shB, probes: probes, validTok: validTok}
	}
	measureRejected := func(t *testing.T, ec *envCase) uint64 {
		t.Helper()
		lc := ec.n.termClock.ForShard(ec.shB.id, opt.None[ids.Stamp]())
		before := lc.StampNow()
		for _, tok := range ec.probes {
			if _, _, err := ec.lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
				Tenant:     ec.tnB,
				Steps:      []queryprocessor.Step{{SQL: "UPDATE t_items SET v = 'bad' WHERE id = 0"}},
				AfterStamp: tok,
				Auth:       queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
			}); err == nil {
				t.Fatalf("probe %q unexpectedly succeeded", tok)
			}
		}
		if after := lc.StampNow(); after > before {
			return 1
		}
		return 0
	}
	measureAccepted := func(t *testing.T, ec *envCase) uint64 {
		t.Helper()
		ec.seq++
		lc := ec.n.termClock.ForShard(ec.shB.id, opt.None[ids.Stamp]())
		before := lc.StampNow()
		_, meta, err := ec.lead.ExecuteBatch(t.Context(), queryprocessor.Batch{
			Tenant:     ec.tnB,
			Steps:      []queryprocessor.Step{{SQL: fmt.Sprintf("UPDATE t_items SET v = 'ok-%d' WHERE id = 0", ec.seq)}},
			AfterStamp: ec.validTok,
			Auth:       queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := verifyNodeStamp(t, ec.n.router, meta.Stamp); got <= s20 {
			t.Fatalf("accepted after_stamp committed at %v, want > %v", got, s20)
		}
		if after := lc.StampNow(); after > before {
			return 1
		}
		return 0
	}

	t.Run("cold", func(t *testing.T) {
		workmeter.Check(t, "rejected after_stamp cold clock advances", sizes, workmeter.Flat{Slack: 0}, func(rowCount int) uint64 {
			ec := setup(t, rowCount)
			adv := measureRejected(t, ec)
			if adv != 0 {
				t.Fatalf("cold rejected probes advanced LeaderClock (%d)", adv)
			}
			if acc := measureAccepted(t, ec); acc != 1 {
				t.Fatalf("cold accepted commit advances = %d, want 1", acc)
			}
			return adv
		})
	})
	t.Run("warm", func(t *testing.T) {
		warm := map[int]*envCase{
			sizes.Small: setup(t, sizes.Small),
			sizes.Large: setup(t, sizes.Large),
		}
		for _, rowCount := range []int{sizes.Small, sizes.Large} {
			if adv := measureRejected(t, warm[rowCount]); adv != 0 {
				t.Fatalf("warmup rejected probes advanced LeaderClock (%d)", adv)
			}
		}
		workmeter.Check(t, "rejected after_stamp warm clock advances", sizes, workmeter.Flat{Slack: 0}, func(rowCount int) uint64 {
			adv := measureRejected(t, warm[rowCount])
			if adv != 0 {
				t.Fatalf("warm rejected probes advanced LeaderClock (%d)", adv)
			}
			return adv
		})
		for _, rowCount := range []int{sizes.Small, sizes.Large} {
			if acc := measureAccepted(t, warm[rowCount]); acc != 1 {
				t.Fatalf("warm accepted commit advances = %d, want 1", acc)
			}
		}
	})
}
