package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestCanceledDDLAuditEmitsWhenApplied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var auditBuf lockedBuffer
		gateFS := newWALSyncGateFS()
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:     gateFS,
			Dir:    "/data",
			Clock:  clock.Real{},
			Stop:   h.Stop,
			Logger: logging.New(&auditBuf, slog.LevelError),
		}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		t.Cleanup(func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close node: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}
		v0 := n.meta.machine.AppliedLSN()

		// Pause WAL sync for CREATE ROLE so canceling ctx1 returns Unknown
		// before the entry commits or applies.
		hit, release := gateFS.arm()
		defer release()

		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		w1 := testworkers.Start(1, func(int) error {
			_, err := executeTx(lead, ctx1, tenant.Key{}, []queryprocessor.Step{
				{SQL: "CREATE ROLE r_canceled_wal"},
			}, nil, nil)
			return err
		})
		<-hit
		cancel1()
		if err := w1.Wait(); !errors.Is(err, context.Canceled) {
			t.Fatalf("CREATE ROLE err = %v, want context.Canceled", err)
		}
		if got := auditBuf.String(); strings.Contains(got, "r_canceled_wal") {
			t.Fatalf("audit emitted before apply confirmation: %s", got)
		}

		// Releasing WAL sync lets the appended entry commit and apply; Meta's
		// shardApplier flushes the pending audit exactly once.
		release()
		waitTestShardApplied(t, n.meta, v0+1)
		synctest.Wait()

		var matched int
		for line := range strings.SplitSeq(strings.TrimSpace(auditBuf.String()), "\n") {
			if line == "" {
				continue
			}
			var rec map[string]any
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("decode audit line %q: %v", line, err)
			}
			if rec["event"] == "audit" && rec["statement"] == "CREATE ROLE r_canceled_wal" {
				matched++
			}
		}
		if matched != 1 {
			t.Fatalf("matched %d audit lines for CREATE ROLE r_canceled_wal, want 1; log:\n%s", matched, auditBuf.String())
		}
	})
}

func countAuditLines(t *testing.T, logText string, match func(map[string]any) bool) int {
	t.Helper()
	var matched int
	for line := range strings.SplitSeq(strings.TrimSpace(logText), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("decode audit line %q: %v", line, err)
		}
		if rec["event"] == "audit" && match(rec) {
			matched++
		}
	}
	return matched
}

func TestCanceledDropOutboxAuditEmitsWhenApplied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var auditBuf lockedBuffer
		gateFS := newWALSyncGateFS()
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:     gateFS,
			Dir:    "/data",
			Clock:  clock.NewVirtual(clock.Real{}),
			Stop:   h.Stop,
			Logger: logging.New(&auditBuf, slog.LevelError),
		}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		t.Cleanup(func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close node: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}
		e := newOutboxDropEnv(t, n)
		e.emit(t, "", "EMIT ASYNC INTO g (n) VALUES (1)")
		if got := outboxPendingCount(t, n.global); got != 1 {
			t.Fatalf("global outbox has %d events, want 1", got)
		}
		v0 := n.global.machine.AppliedLSN()

		hit, release := gateFS.arm()
		defer release()

		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		w1 := testworkers.Start(1, func(int) error {
			_, err := lead.Control(ctx1, "DROP OUTBOX FROM GLOBAL", nil, internalcap.MintLoopbackControl())
			return err
		})
		<-hit
		cancel1()
		err = w1.Wait()
		if !errors.Is(err, context.Canceled) {
			if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.CommitResultUnknown {
				t.Fatalf("DROP OUTBOX err = %v, want context.Canceled or COMMIT_RESULT_UNKNOWN", err)
			}
		}
		if got := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
			return rec["statement"] == "DROP OUTBOX FROM GLOBAL"
		}); got != 0 {
			t.Fatalf("got %d DROP OUTBOX audit lines before apply confirmation:\n%s", got, auditBuf.String())
		}

		release()
		waitTestShardApplied(t, n.global, v0+1)
		synctest.Wait()

		res, err := lead.Control(t.Context(), "DROP OUTBOX FROM GLOBAL", nil, internalcap.MintLoopbackControl())
		if err != nil || res.Count != 0 {
			t.Fatalf("follow-up DROP OUTBOX = (%+v, %v), want Count=0", res, err)
		}
		got := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
			cnt, _ := rec["count"].(float64)
			return rec["statement"] == "DROP OUTBOX FROM GLOBAL" &&
				rec["shard_id"] == string(n.global.id) &&
				cnt == 1
		})
		if got != 1 {
			t.Fatalf("matched %d DROP OUTBOX audit lines (shard=%s count=1), want 1; log:\n%s", got, n.global.id, auditBuf.String())
		}
	})
}

func TestCanceledFenceTenantOnDataShardAuditEmitsWhenApplied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var auditBuf lockedBuffer
		gateFS := newWALSyncGateFS()
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:     gateFS,
			Dir:    "/data",
			Clock:  clock.NewVirtual(clock.Real{}),
			Stop:   h.Stop,
			Logger: logging.New(&auditBuf, slog.LevelError),
		}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		t.Cleanup(func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close node: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}
		tn := tkTenant(t, lead, "fence-data-shard-tenant")
		id, _ := tn.Get()
		ns, err := n.router.ShardForTenant(tn.TypeID(), id)
		if err != nil {
			t.Fatalf("ShardForTenant: %v", err)
		}
		if ns.ID() == shardmap.MetaID {
			t.Fatalf("tenant routed to meta shard %q, want a Data Shard", ns.ID())
		}
		sh := n.router.byID[ns.ID()].unit
		if err := n.syncer.SyncShardsTo(t.Context(), n.meta.machine.Views().CatalogVersion(), sh.id); err != nil {
			t.Fatalf("SyncShardsTo %s: %v", sh.id, err)
		}
		v0 := sh.machine.AppliedLSN()

		rawFence, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{7}, 32)))
		if err != nil {
			t.Fatalf("GenerateFenceToken: %v", err)
		}
		fenceDigest, err := fencetoken.Parse(rawFence)
		if err != nil {
			t.Fatalf("Parse fence token: %v", err)
		}
		hit, release := gateFS.arm()
		defer release()

		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		w1 := testworkers.Start(1, func(int) error {
			_, _, err := lead.ExecuteBatch(ctx1, queryprocessor.Batch{
				Tenant: tn,
				Steps:  []queryprocessor.Step{{SQL: "FENCE TENANT"}},
				Fence:  fenceDigest,
				Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
			})
			return err
		})
		<-hit
		cancel1()
		if err := w1.Wait(); !errors.Is(err, context.Canceled) {
			t.Fatalf("FENCE TENANT err = %v, want context.Canceled", err)
		}
		if got := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
			return rec["statement"] == "FENCE TENANT"
		}); got != 0 {
			t.Fatalf("FENCE TENANT audit emitted before apply confirmation:\n%s", auditBuf.String())
		}

		release()
		waitTestShardApplied(t, sh, v0+1)
		synctest.Wait()

		got := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
			return rec["statement"] == "FENCE TENANT" && rec["tenant"] == id
		})
		if got != 1 {
			t.Fatalf("matched %d FENCE TENANT audit lines on Data Shard %s (v0=%d applied=%d committed=%d), want 1; log:\n%s", got, sh.id, v0, sh.machine.AppliedLSN(), sh.log.CommittedLSN(), auditBuf.String())
		}
	})
}

func TestTermAdjudicatorStoppedForRejectsRotatedTerm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := leadNode(t, Options{InMemory: true, Clock: clk})
		sh := n.meta
		cur1 := sh.state.Load()
		if cur1 == nil {
			t.Fatal("meta shard has no active term")
		}
		term1 := cur1.term
		ta := termAdjudicator{n: n, sh: sh}
		if isClosed(ta.StoppedFor(term1)) {
			t.Fatalf("StoppedFor(term %d) closed while term is active", term1)
		}
		n.endTerm(sh)
		term2 := term1 + 1
		if err := n.startTerm(sh, journal.LeaderState{
			Term:     term2,
			Leading:  true,
			Ready:    true,
			ReadyLSN: sh.machine.AppliedLSN(),
		}); err != nil {
			t.Fatalf("startTerm(term %d): %v", term2, err)
		}
		if !isClosed(ta.StoppedFor(term1)) {
			t.Fatalf("StoppedFor(term %d) stayed open after term rotated to %d", term1, term2)
		}
		if isClosed(ta.StoppedFor(term2)) {
			t.Fatalf("StoppedFor(term %d) closed while term %d is active", term2, term2)
		}
		if isClosed(ta.Stopped()) {
			t.Fatal("Stopped() closed while term 2 is active")
		}
		// Registering a pending audit for term 1 with StoppedFor(term1) must
		// drop it without emitting even after term 2 flushes a higher LSN.
		emitted := false
		sh.pendingAudits.Add(logentry.LSN(42), ta.StoppedFor(term1), func(applied bool) {
			if applied {
				emitted = true
			}
		})
		sh.pendingAudits.Flush(logentry.LSN(42))
		if emitted {
			t.Fatal("term 1 pending audit emitted after term 2 rotated and flushed LSN 42")
		}
	})
}

func outboxPendingCount(t *testing.T, sh *shardUnit) uint64 {
	t.Helper()
	waitTestShardApplied(t, sh, sh.log.CommittedLSN())
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	value, found, err := v.Get(outboxkey.OutboxShardStatsKey())
	if err != nil || !found {
		return 0
	}
	s, err := outboxkey.DecodeOutboxStats(value)
	if err != nil {
		t.Fatal(err)
	}
	return s.Count
}
