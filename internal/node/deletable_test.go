package node

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

type wallShiftClock struct {
	base   clock.Clock
	mu     sync.Mutex
	offset time.Duration
}

func (c *wallShiftClock) WallNow() clock.Wall {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return c.base.WallNow().Add(off)
}

func (c *wallShiftClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func (c *wallShiftClock) setOffset(d time.Duration) {
	c.mu.Lock()
	c.offset = d
	c.mu.Unlock()
}

func TestNodeUptimeDeletablePersistsAndMissingStartsAtW(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sc := &wallShiftClock{base: v}
		t0 := ids.EpochMicrosOf(sc.WallNow().Time()).Time()
		mem := vfs.NewMem()
		h, _, _ := testHalter()

		// New DB starts right with D = W = t0.
		n, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: sc, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		// Step W ahead by 10 days: D must not follow immediately.
		sc.setOffset(10 * 24 * time.Hour)
		if got := n.uptime.DeletableUpTo(); got != ids.EpochMicrosOf(t0) {
			t.Fatalf("after +10d step on new DB: DeletableUpTo = %v, want %v", got.Time(), t0)
		}
		// Clean close persists D = t0 (10 days behind W).
		if err := n.Close(t.Context(), true); err != nil {
			t.Fatalf("clean close: %v", err)
		}

		// Reopen with the uptime file intact: D stays 10 days behind W.
		n2, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: sc, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("reopen node: %v", err)
		}
		if got := n2.uptime.DeletableUpTo(); got != ids.EpochMicrosOf(t0) {
			t.Fatalf("reopened with uptime file: DeletableUpTo = %v, want persisted D=%v", got.Time(), t0)
		}
		if err := n2.Close(t.Context(), false); err != nil {
			t.Fatalf("close n2: %v", err)
		}

		// Remove uptime file (restore/clone): D starts at W (t0 + 10d).
		if err := mem.Remove(filepath.Join("data", uptime.FileName)); err != nil {
			t.Fatal(err)
		}
		n3, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: sc, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("reopen without uptime file: %v", err)
		}
		wantW := t0.Add(10 * 24 * time.Hour)
		if got := n3.uptime.DeletableUpTo(); got != ids.EpochMicrosOf(wantW) {
			t.Fatalf("reopened without uptime file: DeletableUpTo = %v, want W=%v", got.Time(), wantW)
		}
		if err := n3.Close(t.Context(), false); err != nil {
			t.Fatalf("close n3: %v", err)
		}
	})
}

func cloneVFSDirSkipUptime(t *testing.T, fsys vfs.FS, src, dst string) {
	t.Helper()
	var walk func(s, d string)
	walk = func(s, d string) {
		if err := fsys.Mkdir(d); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
		names, err := fsys.List(s)
		if err != nil {
			t.Fatalf("list %s: %v", s, err)
		}
		for _, name := range names {
			if s == src && name == uptime.FileName {
				continue
			}
			sp := filepath.Join(s, name)
			dp := filepath.Join(d, name)
			info, err := fsys.Stat(sp)
			if err != nil {
				t.Fatalf("stat %s: %v", sp, err)
			}
			if info.IsDir() {
				walk(sp, dp)
				continue
			}
			data, err := vfs.ReadFile(fsys, sp)
			if err != nil {
				t.Fatalf("read %s: %v", sp, err)
			}
			f, err := fsys.Create(dp)
			if err != nil {
				t.Fatalf("create %s: %v", dp, err)
			}
			if _, err := f.Write(data); err != nil {
				_ = f.Close()
				t.Fatalf("write %s: %v", dp, err)
			}
			if err := f.Sync(); err != nil {
				_ = f.Close()
				t.Fatalf("sync %s: %v", dp, err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("close %s: %v", dp, err)
			}
		}
		dir, err := fsys.OpenDir(d)
		if err != nil {
			t.Fatalf("opendir %s: %v", d, err)
		}
		if err := dir.Sync(); err != nil {
			_ = dir.Close()
			t.Fatalf("syncdir %s: %v", d, err)
		}
		if err := dir.Close(); err != nil {
			t.Fatalf("closedir %s: %v", d, err)
		}
	}
	walk(src, dst)
}

func hasStatsPeriod(t *testing.T, n *Node, want ids.StatsPeriodStart) bool {
	t.Helper()
	streams, err := n.stats.OpenStreams()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	if err := sysview.MergeStatementStatsStreams(streams, func(e sysview.StatementStatsEntry) error {
		if e.Key.PeriodStart == want {
			found = true
		}
		return nil
	}); err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	return found
}

func streamVisibleCount(t *testing.T, sh *shardUnit, streamID catalog.ObjectID) uint64 {
	t.Helper()
	waitTestShardApplied(t, sh, sh.log.CommittedLSN())
	st := readState(t, sh, func(v *statemachine.View) (streamkey.StreamShardStats, error) {
		raw, found, err := v.Get(streamkey.StreamShardStatsKey(streamID))
		if err != nil || !found {
			return streamkey.StreamShardStats{}, err
		}
		return streamkey.DecodeStreamShardStats(raw)
	})
	return st.VisibleCount
}

func TestNodeDeletableEndToEndClockAheadAndCorrection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sc := &wallShiftClock{base: v}
		t0 := ids.EpochMicrosOf(sc.WallNow().Time()).Time()
		mem := vfs.NewMem()
		h, _, codes := testHalter()

		n, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: sc, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		defer func() {
			if cerr := n.Close(t.Context(), false); cerr != nil {
				t.Errorf("close: %v", cerr)
			}
			if len(*codes) != 0 {
				t.Errorf("halt codes: %v", *codes)
			}
		}()
		metaProc, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}
		ex := n.o.Executor
		ex.RunUntilQuiet()

		// 1. Row TTL (7d), job table, stream (max_age 7d), consumer (DLQ 7d, completed 7d).
		if _, _, err := metaProc.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TABLE ttl_items (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"},
			{SQL: "CREATE TABLE j_tbl (id INT64, v INT64, PRIMARY KEY (id))"},
			{SQL: "CREATE STREAM s_age (type Nullable(STRING), payload Nullable(BYTES)) SET max_age = 7d"},
			{SQL: "CREATE CONSUMER c_age ON s_age SET max_deliver = 1, dead_letter_max_age = 7d, completed_max_age = 7d"},
		}, nil, nil); err != nil {
			t.Fatalf("create schema: %v", err)
		}
		if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
			t.Fatalf("sync catalog: %v", err)
		}
		globalProc := n.global.proc

		due7d := t0.Add(7 * 24 * time.Hour)
		if _, err := globalProc.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: fmt.Sprintf("INSERT INTO ttl_items (id, exp) VALUES (1, TIMESTAMP '%s')", due7d.UTC().Format(time.RFC3339Nano))},
		}, nil, nil); err != nil {
			t.Fatalf("insert ttl row 1: %v", err)
		}

		// 2. Idempotency key (24h).
		var k24Replayed []byte
		k24 := &queryprocessor.Idempotency{
			Key:      "k24",
			TTL:      24 * time.Hour,
			Hash:     [32]byte{24},
			Response: func() ([]byte, error) { return []byte("k24-ok"), nil },
			Replay:   func(b []byte) error { k24Replayed = append([]byte(nil), b...); return nil },
		}
		if _, err := globalProc.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "INSERT INTO ttl_items (id, exp) VALUES (2, TIMESTAMP '2100-01-01T00:00:00Z')"},
		}, nil, k24); err != nil {
			t.Fatalf("insert k24: %v", err)
		}

		// 3. Stream event + dead letter + completed event.
		sDef := testStream()
		sDef.MaxAge = opt.Some(ids.DurationMicrosOf(7 * 24 * time.Hour))
		streamID, consumerID := lookupObjectID(t, n.global, catalog.KindStream, "s_age"), lookupObjectID(t, n.global, catalog.KindConsumer, "c_age")
		emitEvents(t, n, streamID, *sDef, "", 1)
		ds := deliverOn(t, n, n.global, streamID, uint64(consumerID), 1)
		settleOn(t, n, n.global, streamID, uint64(consumerID), ds[0].Receipt, commitrequest.SettleTerm, 0)
		if deadLetters(t, n, uint64(consumerID)) != 1 {
			t.Fatal("setup: expected 1 dead letter")
		}
		completed := keyNamesOf(t, n, consumerkey.CompletedEventGroupSpan(consumerID))
		if len(completed) == 0 {
			t.Fatal("setup: expected completed event")
		}

		// 4. Finished job.
		sj, _, err := metaProc.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE j_tbl ADD INDEX (v)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatalf("start job: %v", err)
		}
		jid, err := ids.ParseJobID(sj.JobID)
		if err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		jc := queryprocessor.NewJobCoordinator(metaProc)
		snap0, err := jc.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(snap0.Finished, func(fi queryprocessor.FinishedJobInfo) bool { return fi.ID == jid }) {
			t.Fatalf("setup: finished job %s not found in %+v", jid, snap0.Finished)
		}

		// 5. Statistics period at t0 (flush after 1 minute so it is persisted).
		p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(t0))
		if _, err := queryInts(t.Context(), globalProc, tenant.Key{}, "SELECT id FROM ttl_items ORDER BY id"); err != nil {
			t.Fatal(err)
		}
		if _, err := v.Advance(time.Minute); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if !hasStatsPeriod(t, n, p0) {
			t.Fatalf("setup: missing persisted stats period %d", p0)
		}

		// (a) W jumps +20 days for 30 minutes (set, advance), then back.
		sc.setOffset(20 * 24 * time.Hour)
		for minute := range 30 {
			if _, err := v.Advance(time.Minute); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if minute == 10 {
				// Writes and wakes make each age decision run while W is ahead:
				// the delivery of the second event, which ends in the DLQ when
				// its ack_wait ends, and the retention of the finished jobs.
				n.jobs.WakeRetention(shardmap.MetaID)
				emitCanaryEvent(t, n.global, streamID, *sDef, "", 1, []byte("ahead"))
				deliverOn(t, n, n.global, streamID, uint64(consumerID), 1)
			}
		}
		sc.setOffset(0)
		n.tableTTL.WakeAll()
		n.streamUpkeep.WakeTransitions()
		ex.RunUntilQuiet()

		// Verify all 7 items remain and k24 resend replays.
		rows, err := queryInts(t.Context(), globalProc, tenant.Key{}, "SELECT id FROM ttl_items ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(rows, []int64{1, 2}) {
			t.Fatalf("after +20d/30m and correction: ttl_items = %v, want [1 2]", rows)
		}
		if got := streamVisibleCount(t, n.global, streamID); got != 2 {
			t.Fatalf("after +20d/30m and correction: stream visible count = %d, want 2", got)
		}
		if got := deadLetters(t, n, uint64(consumerID)); got != 2 {
			t.Fatalf("after +20d/30m and correction: DLQ count = %d, want 2", got)
		}
		kept := keyNamesOf(t, n, consumerkey.CompletedEventGroupSpan(consumerID))
		for _, key := range completed {
			if !slices.Contains(kept, key) {
				t.Fatalf("after +20d/30m and correction: completed event key %q disappeared", key)
			}
		}
		if len(kept) <= len(completed) {
			t.Fatalf("after +20d/30m and correction: completed event keys = %d, want those of the second event beside the %d of the first", len(kept), len(completed))
		}
		snap1, err := jc.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(snap1.Finished, func(fi queryprocessor.FinishedJobInfo) bool { return fi.ID == jid }) {
			t.Fatalf("after +20d/30m and correction: finished job %s disappeared", jid)
		}
		if !hasStatsPeriod(t, n, p0) {
			t.Fatalf("after +20d/30m and correction: stats period %d disappeared", p0)
		}
		if _, err := globalProc.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "INSERT INTO ttl_items (id, exp) VALUES (99, TIMESTAMP '2100-01-01T00:00:00Z')"},
		}, nil, k24); err != nil {
			t.Fatalf("k24 resend failed after correction: %v", err)
		}
		if string(k24Replayed) != "k24-ok" {
			t.Fatalf("k24 replayed = %q, want %q", k24Replayed, "k24-ok")
		}

		// (b) Right after correction (D still ahead of W), write a 1h TTL row and 1h idempotency key.
		correctedNow := sc.WallNow().Time()
		due1h := correctedNow.Add(time.Hour)
		if _, err := globalProc.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: fmt.Sprintf("INSERT INTO ttl_items (id, exp) VALUES (3, TIMESTAMP '%s')", due1h.UTC().Format(time.RFC3339Nano))},
		}, nil, nil); err != nil {
			t.Fatalf("insert 1h ttl row: %v", err)
		}
		var k1hReplayed []byte
		k1h := &queryprocessor.Idempotency{
			Key:      "k1h",
			TTL:      time.Hour,
			Hash:     [32]byte{1},
			Response: func() ([]byte, error) { return []byte("k1h-ok"), nil },
			Replay:   func(b []byte) error { k1hReplayed = append([]byte(nil), b...); return nil },
		}
		if _, err := globalProc.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "INSERT INTO ttl_items (id, exp) VALUES (4, TIMESTAMP '2100-01-01T00:00:00Z')"},
		}, nil, k1h); err != nil {
			t.Fatalf("insert k1h: %v", err)
		}

		for range 59 {
			if _, err := v.Advance(time.Minute); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
		}
		n.tableTTL.WakeAll()
		ex.RunUntilQuiet()
		rows, err = queryInts(t.Context(), globalProc, tenant.Key{}, "SELECT id FROM ttl_items ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(rows, 3) {
			t.Fatalf("at 59m after correction: 1h TTL row 3 disappeared (rows=%v)", rows)
		}
		if _, err := globalProc.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "INSERT INTO ttl_items (id, exp) VALUES (98, TIMESTAMP '2100-01-01T00:00:00Z')"},
		}, nil, k1h); err != nil {
			t.Fatalf("k1h resend failed at 59m: %v", err)
		}
		if string(k1hReplayed) != "k1h-ok" {
			t.Fatalf("k1h replayed at 59m = %q, want %q", k1hReplayed, "k1h-ok")
		}
	})
}

func TestNodeNewDatabaseAt1970AndClone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sc := &wallShiftClock{base: v}
		t1970 := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
		sc.setOffset(t1970.Sub(v.WallNow().Time()))

		mem := vfs.NewMem()
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: sc, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node at 1970: %v", err)
		}
		nClosed := false
		defer func() {
			if !nClosed {
				_ = n.Close(t.Context(), false)
			}
		}()
		metaProc, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}
		if _, _, err := metaProc.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TABLE ttl_1970 (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"},
		}, nil, nil); err != nil {
			t.Fatalf("create table: %v", err)
		}
		if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
			t.Fatalf("sync catalog: %v", err)
		}

		// Run 30s at 1970, then correct W to present and write a 1h TTL row right after.
		if _, err := v.Advance(30 * time.Second); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		sc.setOffset(0)
		due1h := sc.WallNow().Time().Add(time.Hour)
		if _, err := n.global.proc.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: fmt.Sprintf("INSERT INTO ttl_1970 (id, exp) VALUES (1, TIMESTAMP '%s')", due1h.UTC().Format(time.RFC3339Nano))},
		}, nil, nil); err != nil {
			t.Fatalf("insert 1h ttl row: %v", err)
		}

		// After 2 hours of running, D is still in 1970 (gained ~50h), so the 1h TTL row stays.
		for range 120 {
			if _, err := v.Advance(time.Minute); err != nil {
				t.Fatal(err)
			}
			n.o.Executor.RunUntilQuiet()
		}
		n.tableTTL.WakeAll()
		n.o.Executor.RunUntilQuiet()
		rows, err := queryInts(t.Context(), n.global.proc, tenant.Key{}, "SELECT id FROM ttl_1970 ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(rows, []int64{1}) {
			t.Fatalf("after 2h following 1970->present correction: rows = %v, want [1]", rows)
		}
		if err := n.Close(t.Context(), true); err != nil {
			t.Fatalf("close node: %v", err)
		}
		nClosed = true

		// Clone data dir without uptime file: D starts at W (present), so row 1 goes in the first sweep.
		cloneVFSDirSkipUptime(t, mem, "data", "clone")
		n2, err := Open(withExecutor(t, Options{FS: mem, Dir: "clone", Clock: sc, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open cloned node: %v", err)
		}
		defer func() {
			if cerr := n2.Close(t.Context(), false); cerr != nil {
				t.Errorf("close cloned node: %v", cerr)
			}
			if len(*codes) != 0 {
				t.Errorf("halt codes: %v", *codes)
			}
		}()
		if _, err := n2.Lead(t.Context()); err != nil {
			t.Fatalf("lead cloned node: %v", err)
		}
		n2.tableTTL.WakeAll()
		n2.o.Executor.RunUntilQuiet()
		rows, err = queryInts(t.Context(), n2.global.proc, tenant.Key{}, "SELECT id FROM ttl_1970 ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 0 {
			t.Fatalf("after clone first sweep: rows = %v, want empty", rows)
		}
	})
}

func lookupObjectID(t *testing.T, sh *shardUnit, kind catalog.ObjectKind, name string) ids.ObjectID {
	t.Helper()
	waitTestShardApplied(t, sh, sh.log.CommittedLSN())
	return readState(t, sh, func(v *statemachine.View) (ids.ObjectID, error) {
		target, found, err := catalog.Get(v.Get).Name(catalog.PublicID, name)
		if err != nil {
			return 0, err
		}
		if !found || target.Kind != kind {
			return 0, fmt.Errorf("object %s (kind %v) not found", name, kind)
		}
		return target.ID, nil
	})
}

// keyNamesOf returns the keys of the Global Shard in span.
func keyNamesOf(t *testing.T, n *Node, span keyspace.Span) []string {
	t.Helper()
	waitTestShardApplied(t, n.global, n.global.log.CommittedLSN())
	return readState(t, n.global, func(v *statemachine.View) ([]string, error) {
		var keys []string
		err := v.Scan(span.Start, span.End, func(key, _ []byte) error {
			keys = append(keys, string(key))
			return nil
		})
		return keys, err
	})
}
