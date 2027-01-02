package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/node/internal/statstore"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

type staticTestClock time.Time

func (c staticTestClock) WallNow() clock.Wall { return clock.WallOf(time.Time(c)) }
func (c staticTestClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(0) }

func newVirtualAt(t0 time.Time) *clock.Virtual {
	return clock.NewVirtual(staticTestClock(t0.UTC()))
}

func seedRestoredBackupNode(t *testing.T, clk *clock.Virtual, seedFn func(t *testing.T, n *Node, p *queryprocessor.Processor)) (store objstore.Store, restoredDir string) {
	t.Helper()
	store = objstore.NewMem()
	prodDir := filepath.Join(t.TempDir(), "prod")
	h, _, codes := testHalter()
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	n, err := Open(Options{
		FS:       vfs.OS{},
		Dir:      prodDir,
		Clock:    clk,
		Stop:     h.Stop,
		Executor: ex,
		Backup: &backup.Options{
			Store:     store,
			URL:       "mem://prod",
			DataDir:   prodDir,
			Retention: time.Hour,
		},
	})
	if err != nil {
		_ = ex.Close()
		t.Fatalf("Open prod: %v", err)
	}
	p, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		_ = ex.Close()
		t.Fatalf("Lead prod: %v", err)
	}
	prodClosed := false
	t.Cleanup(func() {
		if !prodClosed {
			_ = n.Close(context.Background(), false)
			_ = ex.Close()
		}
	})
	if seedFn != nil {
		seedFn(t, n, p)
	}
	// Ship commits and base checkpoint until restorable.
	for range 100 {
		for {
			next, err := n.shipper.Step(t.Context())
			if err != nil {
				t.Fatalf("shipper.Step: %v", err)
			}
			if next != background.Now() {
				break
			}
		}
		if n.shipper.Stats().RestorableTo.IsSome() {
			break
		}
		if _, err := clk.Advance(time.Second); err != nil {
			t.Fatalf("advance clock: %v", err)
		}
	}
	if !n.shipper.Stats().RestorableTo.IsSome() || len(*codes) != 0 {
		t.Fatalf("prod backup did not become restorable (codes=%v)", *codes)
	}
	prodClosed = true
	if err := errors.Join(n.Close(context.Background(), true), ex.Close()); err != nil {
		t.Fatalf("close prod: %v", err)
	}
	restoredDir = filepath.Join(t.TempDir(), "restored")
	if _, err := backup.Restore(t.Context(), backup.RestoreOptions{
		FS:      vfs.OS{},
		Store:   store,
		DataDir: restoredDir,
	}); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	return store, restoredDir
}

func openLocalChangeNode(t *testing.T, dir string, clk clock.Clock, mutateOpts func(*Options)) (*Node, *queryprocessor.Processor, *halt.Halter, *bytes.Buffer, *[]int, func() error) {
	t.Helper()
	h, logBuf, codes := testHalter()
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	o := Options{
		FS:       vfs.OS{},
		Dir:      dir,
		Clock:    clk,
		Stop:     h.Stop,
		Executor: ex,
	}
	if mutateOpts != nil {
		mutateOpts(&o)
	}
	n, err := Open(o)
	if err != nil {
		_ = ex.Close()
		t.Fatalf("Open %s: %v", dir, err)
	}
	p, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		_ = ex.Close()
		t.Fatalf("Lead %s: %v", dir, err)
	}
	cleanup := func() error {
		return errors.Join(n.Close(context.Background(), true), ex.Close())
	}
	return n, p, h, logBuf, codes, cleanup
}

func loadDirLocalChange(t *testing.T, dir string) (hasSource bool, mark opt.Val[backupfmt.UnixNanos]) {
	t.Helper()
	rec, err := backup.NewRecordStore(backup.NewFileRecord(vfs.OS{}, dir)).Get()
	if err != nil {
		t.Fatalf("load backup record: %v", err)
	}
	src, ok := rec.Source.Get()
	if !ok {
		return false, opt.None[backupfmt.UnixNanos]()
	}
	return true, src.FirstLocalChange
}

// clearLocalChange removes the mark of the record of n, so that the next
// request is the one that sets it.
func clearLocalChange(t *testing.T, n *Node) {
	t.Helper()
	if err := n.records.Update(func(rec *backupfmt.BackupRecord) error {
		src, _ := rec.Source.Get()
		src.FirstLocalChange = opt.None[backupfmt.UnixNanos]()
		rec.Source = opt.Some(src)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func writeRestoredSourceFile(t *testing.T, dir string, dbID ids.DatabaseID, histID ids.HistoryID) {
	t.Helper()
	rs := backup.NewRecordStore(backup.NewFileRecord(vfs.OS{}, dir))
	itemID, err := backupfmt.NewItemID(bytes.NewReader(bytes.Repeat([]byte{0x11}, 16)))
	if err != nil {
		t.Fatal(err)
	}
	var cidRaw [backupfmt.CommitIDSize]byte
	cidRaw[0] = 0x22
	cid, err := backupfmt.CommitIDFromBytes(cidRaw[:])
	if err != nil {
		t.Fatal(err)
	}
	href := backupfmt.HistoryRef{Index: 1, ID: histID}
	if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Source = opt.Some(backupfmt.BackupSource{
			DestinationID: backupfmt.DestinationIDOf(itemID),
			DatabaseID:    dbID,
			Current:       href,
			Cut: backupfmt.Cut{
				History:  href,
				Seq:      1,
				CommitID: cid,
				ToTime:   1,
			},
		})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func seedLocalRestoredNode(t *testing.T, clk clock.Clock, seedFn func(t *testing.T, n *Node, p *queryprocessor.Processor)) (dir string, n *Node, p *queryprocessor.Processor, cleanup func() error) {
	t.Helper()
	dir = filepath.Join(t.TempDir(), "data")
	n1, p1, _, _, _, close1 := openLocalChangeNode(t, dir, clk, nil)
	if seedFn != nil {
		seedFn(t, n1, p1)
	}
	dh, ok := n1.DatabaseHistory().Get()
	if !ok {
		_ = close1()
		t.Fatal("missing DatabaseHistory")
	}
	if err := close1(); err != nil {
		t.Fatalf("close seed: %v", err)
	}
	writeRestoredSourceFile(t, dir, dh.DatabaseID(), dh.HistoryID())
	n, p, _, _, _, cleanup = openLocalChangeNode(t, dir, clk, nil)
	return dir, n, p, cleanup
}

func shardAppliedSum(n *Node) uint64 {
	var total uint64
	for _, sh := range n.shards {
		total += uint64(sh.machine.AppliedLSN())
	}
	return total
}

// committedSum is the sum of the last committed LSN of the WAL of each shard.
func committedSum(n *Node) logentry.LSN {
	var total logentry.LSN
	for _, sh := range n.shards {
		total += sh.log.CommittedLSN()
	}
	return total
}

// upkeepEffects is what the state holds of the work that the upkeep of a
// restored directory does. Each field changes only when its own kind of work
// commits.
type upkeepEffects struct {
	dueQueueVisible uint64
	ttlRowKeys      int
	maxAgeEvents    uint64
	outboxQueued    int
	outboxDelivered uint64
	truncatePending bool
	delivering      uint64
	statsKeys       int
}

type valueRows [][]types.Value

func (r *valueRows) Columns([]exec.Column) error { return nil }
func (r *valueRows) Row(vals []types.Value) error {
	*r = append(*r, slices.Clone(vals))
	return nil
}

func queryOne(t *testing.T, p *queryprocessor.Processor, sql string) types.Value {
	t.Helper()
	var rows valueRows
	if err := p.Query(t.Context(), tenant.Key{}, sql, nil, &rows); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	if len(rows) != 1 || len(rows[0]) != 1 {
		t.Fatalf("%s returned %v, want one value", sql, rows)
	}
	return rows[0][0]
}

func publicObjectID(t *testing.T, n *Node, name string) catalog.ObjectID {
	t.Helper()
	return readState(t, n.meta, func(v *statemachine.View) (catalog.ObjectID, error) {
		target, found, err := catalog.Get(v.Get).Name(catalog.PublicID, name)
		if err == nil && !found {
			err = errors.New("no object " + name)
		}
		return target.ID, err
	})
}

func readUpkeepEffects(t *testing.T, n *Node, p *queryprocessor.Processor) upkeepEffects {
	t.Helper()
	trS := publicObjectID(t, n, "tr_s")
	e := upkeepEffects{
		dueQueueVisible: readStream(t, n.global, publicObjectID(t, n, "due_q")).stats.VisibleCount,
		ttlRowKeys:      countKeys(t, n.global, tablekey.TableRowGroupSpan(publicObjectID(t, n, "ttl_t"))),
		maxAgeEvents:    readStream(t, n.global, publicObjectID(t, n, "ma_s")).stats.VisibleCount,
		outboxQueued:    countKeys(t, n.global, outboxkey.OutboxDestIndexAllSpan()),
		outboxDelivered: readStream(t, n.global, publicObjectID(t, n, "ob_dst")).stats.VisibleCount,
		truncatePending: readState(t, n.global, func(v *statemachine.View) (bool, error) {
			_, found, err := v.Get(streamkey.StreamDiffPendingKey(trS))
			return found, err
		}),
		delivering: queryOne(t, p, "SELECT delivering_count FROM system.consumer_stats WHERE consumer_name = 'dl_c'").AsUint64(),
	}
	for _, sh := range n.shards {
		e.statsKeys += countKeys(t, sh, keyspace.StatementStatsSpan())
	}
	return e
}

// runUpkeep passes the time of a statistics flush and runs the due work.
func runUpkeep(t *testing.T, n *Node, clk *clock.Virtual) {
	t.Helper()
	for range 2 {
		if _, err := clk.Advance(2 * statstore.FlushInterval); err != nil {
			t.Fatalf("advance clock: %v", err)
		}
		if err := n.AdvanceTransitions(t.Context(), clk.WallNow().Time()); err != nil {
			t.Fatalf("AdvanceTransitions: %v", err)
		}
	}
}

func seedUpkeepWork(t *testing.T, n *Node, p *queryprocessor.Processor) {
	t.Helper()
	mustRun(t, p, tenant.Key{},
		"CREATE TABLE ttl_t (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SHARED SET ttl = exp",
		"INSERT INTO ttl_t (id, exp) VALUES (1, TIMESTAMP '2026-12-28T14:00:05Z')",
		"CREATE STREAM ma_s (id INT64) SET max_age = 10s",
		"EMIT INTO ma_s (id) VALUES (1)",
		"CREATE QUEUE due_q (id INT64)",
		"EMIT INTO due_q (id) VALUES (1) VISIBLE AFTER 1m",
		"CREATE STREAM ob_dst (id INT64)",
		"CREATE STREAM tr_s (id INT64)",
		"EMIT INTO tr_s (id) VALUES (1)",
		"CREATE TABLE jb_t (id INT64, k INT64, PRIMARY KEY (id))",
		"INSERT INTO jb_t (id, k) VALUES (1, 0)",
		"CREATE STREAM dl_s (id INT64)",
		"CREATE CONSUMER dl_c ON dl_s SET ack_wait = 10s, retry_delay_min = 10s, retry_delay_max = 10s",
		"EMIT INTO dl_s (id) VALUES (1)",
	)
	// Pause outbox so an outbox record stays queued.
	if _, err := p.Control(t.Context(), "PAUSE OUTBOX", nil, internalcap.MintLoopbackControl()); err != nil {
		t.Fatal(err)
	}
	mustRun(t, p, tenant.Key{}, "EMIT ASYNC INTO ob_dst (id) VALUES (1)")
	// Deliver one event and leave it unsettled so expiry runs on restore.
	w, err := n.Delivery().Subscribe(t.Context(), "dl_c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.AddCredits(1); err != nil {
		t.Fatal(err)
	}
	n.o.Executor.RunUntilQuiet()
	if _, err := w.Next(t.Context()); err != nil {
		t.Fatalf("receive unsettled seed event: %v", err)
	}
	w.Close()
	// Stop background work, so the retirement of the truncated events and the
	// job stay pending in the backup.
	pauseBackgroundTasks(n.o.Executor)
	mustRun(t, p, tenant.Key{}, "TRUNCATE STREAM tr_s")
	if _, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
		SQL: "START JOB ALTER TABLE jb_t ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatalf("StartJob: %v", err)
	}
	// Make sure outbox is unpaused in the restored state so outbox delivery runs.
	if _, err := p.Control(t.Context(), "RESUME OUTBOX", nil, internalcap.MintLoopbackControl()); err != nil {
		t.Fatal(err)
	}
}

func restoreCopy(t *testing.T, store objstore.Store) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "restored-copy")
	if _, err := backup.Restore(t.Context(), backup.RestoreOptions{
		FS:      vfs.OS{},
		Store:   store,
		DataDir: dir,
	}); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	return dir
}

// clearBackgroundPausedInternal clears background_paused via an internal Meta
// shard commit and syncs data shards without invoking p.onClientWrite, so
// FirstLocalChange stays unset.
func clearBackgroundPausedInternal(t *testing.T, n *Node) {
	t.Helper()
	key := keyspace.ControlStateKey()
	for {
		view, err := n.meta.machine.Views().View()
		if err != nil {
			t.Fatalf("open meta view: %v", err)
		}
		state, serr := catalog.Get(view.Get).ControlState()
		catVer := view.CatalogVersion()
		lsn := view.LSN()
		cerr := view.Close()
		if err := errors.Join(serr, cerr); err != nil {
			t.Fatalf("read control_state: %v", err)
		}
		if !state.BackgroundPaused {
			return
		}
		state.BackgroundPaused = false
		state.BackgroundPausedAtMicros = opt.None[ids.EpochMicros]()
		enc, err := catalog.EncodeControlState(state)
		if err != nil {
			t.Fatalf("encode control_state: %v", err)
		}
		req := commitrequest.Request{
			Snapshot:           lsn,
			Reads:              []commitrequest.Range{commitrequest.Point(key)},
			Writes:             []commitrequest.Range{commitrequest.Point(key)},
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: enc}},
			BaseCatalogVersion: ids.CatalogVersion(catVer),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
			DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
		}
		var retry bool
		ans, err := (shardcommit.Committer{
			Leading: func() (shardcommit.Leader, error) { return n.meta.leading() },
			Build:   func(context.Context) (commitrequest.Request, error) { return req, nil },
			Committed: func(_ context.Context, ans commitrequest.Answer) error {
				<-n.meta.run.waitPassed(ans.LSN)
				return nil
			},
			Unknown:      shardcommit.UnknownErr,
			BeforeCommit: nil,
		}).CommitOnce(t.Context(), shardcommit.SingleShot{
			OnAborted: func(commitrequest.Answer) error {
				retry = true
				return nil
			},
			OnBuildAgain: func(ctx context.Context, _ commitrequest.Answer) error {
				retry = true
				return n.waitShardCatalogApplied(ctx, n.meta)
			},
		})
		if err != nil {
			t.Fatalf("clear background_paused on meta: %v", err)
		}
		if !retry {
			if err := n.syncer.SyncAllTo(t.Context(), ans.LSN); err != nil {
				t.Fatalf("sync cleared control_state to data shards: %v", err)
			}
			return
		}
	}
}

// requireUnmarkedTakeover checks that dir has a source and no mark, and that
// a takeover without --allow-local-changes succeeds.
func requireUnmarkedTakeover(t *testing.T, store objstore.Store, dir string, clk clock.Clock) {
	t.Helper()
	hasSrc, mark := loadDirLocalChange(t, dir)
	if !hasSrc {
		t.Fatal("Source missing after look + upkeep")
	}
	if mark.IsSome() {
		t.Fatalf("upkeep/SELECT set FirstLocalChange = %v, want none", mark)
	}
	if _, err := RunTakeover(t.Context(), TakeoverOptions{
		FS:            vfs.OS{},
		Dir:           dir,
		Clock:         clk,
		RevertSending: true,
		Run: func(ctx context.Context, host backup.TakeoverHost, records *backup.RecordStore) (backup.TakeoverResult, error) {
			return backup.Takeover(ctx, backup.TakeoverOptions{
				Store:           store,
				DestinationName: "mem://prod",
				DestinationURL:  "mem://prod",
				DataDir:         dir,
				Records:         records,
				Host:            host,
				Clock:           clk,
				Yes:             true,
			})
		},
	}); err != nil {
		t.Fatalf("takeover without --allow-local-changes after upkeep failed: %v", err)
	}
}

// TestLocalChangeUpkeepAndReadsStayUnmarked verifies that starting a restored
// directory with a due scheduled queue event, table TTL, stream max_age,
// outbox records, a pending TRUNCATE STREAM, an unfinished job, and an
// unsettled delivery, running SELECT and upkeep, writes each kind of upkeep
// yet leaves FirstLocalChange unset so takeover succeeds without
// --allow-local-changes. Default-paused restores and starts with --quiesce set
// no mark either.
func TestLocalChangeUpkeepAndReadsStayUnmarked(t *testing.T) {
	seeded := func(t *testing.T) (*clock.Virtual, objstore.Store, string) {
		t.Helper()
		clk := newVirtualAt(time.Date(2026, 12, 28, 14, 0, 0, 0, time.UTC))
		store, restoredDir := seedRestoredBackupNode(t, clk, seedUpkeepWork)
		// Advance past scheduled queue visibility, TTL, max_age, and ack_wait.
		if _, err := clk.Advance(2 * time.Minute); err != nil {
			t.Fatalf("advance clock: %v", err)
		}
		return clk, store, restoredDir
	}
	// run opens dir, runs a SELECT and the upkeep, calls check, and closes.
	run := func(t *testing.T, dir string, clk *clock.Virtual, quiesce bool, check func(n *Node, p *queryprocessor.Processor, upkeep func())) {
		t.Helper()
		n, p, _, _, codes, closeN := openLocalChangeNode(t, dir, clk, func(o *Options) {
			o.Quiesce = quiesce
		})
		check(n, p, func() {
			// Read-only SELECT without idempotency key.
			if err := p.Query(t.Context(), tenant.Key{}, "SELECT id FROM ttl_t", nil, &discardRows{}); err != nil {
				t.Fatalf("SELECT: %v", err)
			}
			runUpkeep(t, n, clk)
		})
		if err := closeN(); err != nil {
			t.Fatalf("close restored: %v", err)
		}
		if len(*codes) != 0 {
			t.Fatalf("unexpected halt codes: %v", *codes)
		}
	}

	t.Run("no_quiesce", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk, store, dir := seeded(t)
			run(t, dir, clk, false, func(n *Node, p *queryprocessor.Processor, upkeep func()) {
				// Restore pauses background work by default; clear it via an
				// internal Meta commit so upkeep runs without setting FirstLocalChange.
				clearBackgroundPausedInternal(t, n)
				before := readUpkeepEffects(t, n, p)
				upkeep()
				after := readUpkeepEffects(t, n, p)
				for _, c := range []struct {
					kind string
					ran  bool
				}{
					{"scheduled queue promotion", before.dueQueueVisible == 0 && after.dueQueueVisible == 1},
					{"TTL row deletion", before.ttlRowKeys > 0 && after.ttlRowKeys == 0},
					{"max_age trim", before.maxAgeEvents == 1 && after.maxAgeEvents == 0},
					{"outbox delivery", before.outboxQueued == 1 && after.outboxQueued == 0 && before.outboxDelivered == 0 && after.outboxDelivered == 1},
					{"TRUNCATE STREAM retirement", before.truncatePending && !after.truncatePending},
					{"ack_wait expiry", before.delivering == 1 && after.delivering == 0},
					{"statistics flush", after.statsKeys > before.statsKeys},
				} {
					if !c.ran {
						t.Errorf("the restored node did not write the %s: before=%+v after=%+v", c.kind, before, after)
					}
				}
			})
			requireUnmarkedTakeover(t, store, dir, clk)
		})
	})

	t.Run("quiesce_restore", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk, store, dir := seeded(t)
			run(t, dir, clk, false, func(n *Node, _ *queryprocessor.Processor, upkeep func()) {
				paused := readState(t, n.meta, func(v *statemachine.View) (bool, error) {
					state, err := catalog.Get(v.Get).ControlState()
					return state.BackgroundPaused, err
				})
				if !paused {
					t.Fatal("default restore did not boot with background_paused = true")
				}
				upkeep()
			})
			requireUnmarkedTakeover(t, store, dir, clk)
		})
	})

	// A start with --quiesce of an unpaused directory commits the pause itself.
	t.Run("quiesce_start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk, store, plainDir := seeded(t)
			dir := restoreCopy(t, store)
			for _, d := range []string{plainDir, dir} {
				n, _, _, _, _, closeN := openLocalChangeNode(t, d, clk, nil)
				clearBackgroundPausedInternal(t, n)
				if err := closeN(); err != nil {
					t.Fatalf("close cleared %s: %v", d, err)
				}
			}
			paused := func(n *Node) bool {
				return readState(t, n.meta, func(v *statemachine.View) (bool, error) {
					state, err := catalog.Get(v.Get).ControlState()
					return state.BackgroundPaused, err
				})
			}
			var plainLSN, quiescedLSN logentry.LSN
			run(t, plainDir, clk, false, func(n *Node, _ *queryprocessor.Processor, _ func()) {
				if paused(n) {
					t.Fatal("background is paused without --quiesce")
				}
				plainLSN = n.meta.machine.AppliedLSN()
			})
			run(t, dir, clk, true, func(n *Node, _ *queryprocessor.Processor, upkeep func()) {
				if !paused(n) {
					t.Fatal("background is not paused after a start with --quiesce")
				}
				quiescedLSN = n.meta.machine.AppliedLSN()
				upkeep()
			})
			if quiescedLSN <= plainLSN {
				t.Fatalf("the start with --quiesce wrote no entry on Meta: applied LSN %d, and %d without it", quiescedLSN, plainLSN)
			}
			requireUnmarkedTakeover(t, store, dir, clk)
		})
	})
}

// TestLocalChangeBootstrapAndCreateAdminTokenUnmarked verifies initial admin
// token bootstrap and offline osmia create-admin-token set no mark.
func TestLocalChangeBootstrapAndCreateAdminTokenUnmarked(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 14, 0, 0, 0, time.UTC)
	clk := newVirtualAt(t0)
	dir := filepath.Join(t.TempDir(), "data")
	n, _, _, _, _, closeN := openLocalChangeNode(t, dir, clk, func(o *Options) {
		o.AuthEnabled = true
	})
	dh, _ := n.DatabaseHistory().Get()
	if err := closeN(); err != nil {
		t.Fatal(err)
	}
	writeRestoredSourceFile(t, dir, dh.DatabaseID(), dh.HistoryID())
	// A start of a directory with no admin token commits the first one.
	n2, _, _, _, codes, close2 := openLocalChangeNode(t, dir, clk, func(o *Options) {
		o.AuthEnabled = true
	})
	before := n2.meta.machine.AppliedLSN()
	if err := n2.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
		t.Fatalf("BootstrapAdmin: %v", err)
	}
	if after := n2.meta.machine.AppliedLSN(); after <= before {
		t.Fatalf("BootstrapAdmin committed nothing: applied LSN %d, before it %d", after, before)
	}
	if _, err := os.Stat(filepath.Join(dir, AdminTokenFileName)); err != nil {
		t.Fatalf("admin token file: %v", err)
	}
	if err := close2(); err != nil {
		t.Fatal(err)
	}
	if len(*codes) != 0 {
		t.Fatalf("unexpected halt codes: %v", *codes)
	}
	if hasSrc, mark := loadDirLocalChange(t, dir); !hasSrc || mark.IsSome() {
		t.Fatalf("BootstrapAdmin left (hasSrc=%t mark=%v), want (true, none)", hasSrc, mark)
	}
	if _, err := CreateAdminToken(t.Context(), vfs.OS{}, dir, clk); err != nil {
		t.Fatalf("CreateAdminToken: %v", err)
	}
	if hasSrc, mark := loadDirLocalChange(t, dir); !hasSrc || mark.IsSome() {
		t.Fatalf("CreateAdminToken left (hasSrc=%t mark=%v), want (true, none)", hasSrc, mark)
	}
}

// TestLocalChangeMarkedByEveryClientWriteKind exercises every client request
// kind that commits and verifies each sets FirstLocalChange.
func TestLocalChangeMarkedByEveryClientWriteKind(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 15, 2, 11, 480_000_000, time.UTC)
	seedBase := func(t *testing.T, n *Node, p *queryprocessor.Processor) {
		mustRun(t, p, tenant.Key{},
			"CREATE TABLE lc_t (id INT64, v STRING, k INT64, PRIMARY KEY (id))",
			"INSERT INTO lc_t (id, v, k) VALUES (1, 'seed', 0)",
			"CREATE STREAM lc_s (id INT64)",
			"CREATE STREAM lc_empty (id INT64)",
			"CREATE CONSUMER lc_c ON lc_s SET ack_wait = 1m",
			"CREATE CONSUMER lc_empty_c ON lc_empty SET ack_wait = 1m",
			"EMIT INTO lc_s (id) VALUES (10)",
			"EMIT INTO lc_s (id) VALUES (20) VISIBLE AFTER 1m",
		)
	}

	cases := []struct {
		name   string
		seed   func(t *testing.T, n *Node, p *queryprocessor.Processor)
		mutate func(t *testing.T, n *Node, p *queryprocessor.Processor)
	}{
		{
			name: "tx_write",
			seed: seedBase,
			mutate: func(t *testing.T, _ *Node, p *queryprocessor.Processor) {
				mustRun(t, p, tenant.Key{}, "INSERT INTO lc_t (id, v, k) VALUES (2, 'w', 0)")
			},
		},
		{
			name: "idempotency_key_read",
			seed: seedBase,
			mutate: func(t *testing.T, _ *Node, p *queryprocessor.Processor) {
				key := &queryprocessor.Idempotency{
					Key:      "ro-idem",
					TTL:      time.Hour,
					Hash:     [sha256.Size]byte{1},
					Response: func() ([]byte, error) { return []byte("ok"), nil },
					Replay:   func([]byte) error { return nil },
				}
				if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "UPDATE lc_t SET v = 'x' WHERE id = 999"}}, nil, key); err != nil {
					t.Fatalf("idempotency-record-only tx: %v", err)
				}
			},
		},
		{
			name: "interactive_tx",
			seed: seedBase,
			mutate: func(t *testing.T, _ *Node, p *queryprocessor.Processor) {
				if err := p.Transaction(t.Context(), queryprocessor.Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
					if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO lc_t (id, v, k) VALUES (3, 'itx', 0)"}); err != nil {
						return queryprocessor.Rollback, err
					}
					return queryprocessor.Commit, nil
				}); err != nil {
					t.Fatalf("interactive tx: %v", err)
				}
			},
		},
		{
			name: "ddl",
			seed: seedBase,
			mutate: func(t *testing.T, _ *Node, p *queryprocessor.Processor) {
				mustRun(t, p, tenant.Key{}, "CREATE TABLE lc_new (id INT64, PRIMARY KEY (id))")
			},
		},
		{
			name: "token_change",
			seed: seedBase,
			mutate: func(t *testing.T, _ *Node, p *queryprocessor.Processor) {
				sum := sha256.Sum256([]byte("tok-secret"))
				mustRun(t, p, tenant.Key{}, "CREATE TOKEN tok_lc SET role = 'admin', sha256 = '"+hex.EncodeToString(sum[:])+"'")
			},
		},
		{
			name: "job_start",
			seed: seedBase,
			mutate: func(t *testing.T, n *Node, p *queryprocessor.Processor) {
				pauseBackgroundTasks(n.o.Executor)
				if _, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
					SQL: "START JOB ALTER TABLE lc_t ADD INDEX (k)",
					Cap: internalcap.MintLoopbackJob(),
				}, nil); err != nil {
					t.Fatalf("StartJob: %v", err)
				}
			},
		},
		{
			name: "job_pause",
			seed: func(t *testing.T, n *Node, p *queryprocessor.Processor) {
				seedBase(t, n, p)
				pauseBackgroundTasks(n.o.Executor)
				if _, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
					SQL: "START JOB ALTER TABLE lc_t ADD INDEX (k)",
					Cap: internalcap.MintLoopbackJob(),
				}, nil); err != nil {
					t.Fatal(err)
				}
			},
			mutate: func(t *testing.T, n *Node, p *queryprocessor.Processor) {
				pauseBackgroundTasks(n.o.Executor)
				jobs, err := queryprocessor.NewJobCoordinator(p).ListActiveMetaDDLJobs(t.Context())
				if err != nil || len(jobs) != 1 {
					t.Fatalf("jobs = (%+v, %v)", jobs, err)
				}
				if _, err := p.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+jobs[0].Record.ID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
					t.Fatalf("PAUSE JOB: %v", err)
				}
			},
		},
		{
			name: "job_resume",
			seed: func(t *testing.T, n *Node, p *queryprocessor.Processor) {
				seedBase(t, n, p)
				pauseBackgroundTasks(n.o.Executor)
				sj, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
					SQL: "START JOB ALTER TABLE lc_t ADD INDEX (k)",
					Cap: internalcap.MintLoopbackJob(),
				}, nil)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := p.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+sj.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
					t.Fatal(err)
				}
			},
			mutate: func(t *testing.T, n *Node, p *queryprocessor.Processor) {
				pauseBackgroundTasks(n.o.Executor)
				jobs, err := queryprocessor.NewJobCoordinator(p).ListActiveMetaDDLJobs(t.Context())
				if err != nil || len(jobs) != 1 {
					t.Fatalf("jobs = (%+v, %v)", jobs, err)
				}
				if _, err := p.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+jobs[0].Record.ID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
					t.Fatalf("RESUME JOB: %v", err)
				}
			},
		},
		{
			name: "job_kill",
			seed: func(t *testing.T, n *Node, p *queryprocessor.Processor) {
				seedBase(t, n, p)
				pauseBackgroundTasks(n.o.Executor)
				if _, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
					SQL: "START JOB ALTER TABLE lc_t ADD INDEX (k)",
					Cap: internalcap.MintLoopbackJob(),
				}, nil); err != nil {
					t.Fatal(err)
				}
			},
			mutate: func(t *testing.T, n *Node, p *queryprocessor.Processor) {
				pauseBackgroundTasks(n.o.Executor)
				jobs, err := queryprocessor.NewJobCoordinator(p).ListActiveMetaDDLJobs(t.Context())
				if err != nil || len(jobs) != 1 {
					t.Fatalf("jobs = (%+v, %v)", jobs, err)
				}
				if _, err := p.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jobs[0].Record.ID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
					t.Fatalf("KILL JOB: %v", err)
				}
			},
		},
		{
			name: "control_pause_background",
			seed: seedBase,
			mutate: func(t *testing.T, _ *Node, p *queryprocessor.Processor) {
				if _, err := p.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
					t.Fatalf("PAUSE BACKGROUND: %v", err)
				}
			},
		},
		{
			name: "delivery_with_event",
			seed: seedBase,
			mutate: func(t *testing.T, n *Node, _ *queryprocessor.Processor) {
				w, err := n.Delivery().Subscribe(t.Context(), "lc_c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				if err := w.AddCredits(1); err != nil {
					t.Fatal(err)
				}
				n.o.Executor.RunUntilQuiet()
				if _, err := w.Next(t.Context()); err != nil {
					t.Fatalf("Next: %v", err)
				}
			},
		},
		{
			name: "delivery_no_event",
			seed: seedBase,
			mutate: func(t *testing.T, n *Node, _ *queryprocessor.Processor) {
				w, err := n.Delivery().Subscribe(t.Context(), "lc_empty_c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				if err := w.AddCredits(1); err != nil {
					t.Fatal(err)
				}
				n.o.Executor.RunUntilQuiet()
			},
		},
		{
			name: "ack",
			seed: seedBase,
			mutate: func(t *testing.T, n *Node, _ *queryprocessor.Processor) {
				w, err := n.Delivery().Subscribe(t.Context(), "lc_c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				if err := w.AddCredits(1); err != nil {
					t.Fatal(err)
				}
				n.o.Executor.RunUntilQuiet()
				d, err := w.Next(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				// Reset the mark written by delivery so ACK itself is what sets it.
				clearLocalChange(t, n)
				if err := settleSQL(t, n, "ACK ON lc_c $p1", d.Receipt, tenant.Key{}); err != nil {
					t.Fatalf("ACK: %v", err)
				}
			},
		},
		{
			name: "extend",
			seed: seedBase,
			mutate: func(t *testing.T, n *Node, _ *queryprocessor.Processor) {
				w, err := n.Delivery().Subscribe(t.Context(), "lc_c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				if err := w.AddCredits(1); err != nil {
					t.Fatal(err)
				}
				n.o.Executor.RunUntilQuiet()
				d, err := w.Next(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				clearLocalChange(t, n)
				if err := n.Delivery().Extend(t.Context(), delivery.Extension{
					Kind:    delivery.DeliveryExtension,
					Target:  "lc_c",
					Receipt: d.Receipt,
				}, 0, internalcap.MintLoopbackExtend()); err != nil {
					t.Fatalf("Extend: %v", err)
				}
			},
		},
		{
			name: "drop_outbox",
			seed: func(t *testing.T, n *Node, p *queryprocessor.Processor) {
				seedBase(t, n, p)
				if _, err := p.Control(t.Context(), "PAUSE OUTBOX", nil, internalcap.MintLoopbackControl()); err != nil {
					t.Fatal(err)
				}
				mustRun(t, p, tenant.Key{}, "EMIT ASYNC INTO lc_s (id) VALUES (99)")
			},
			mutate: func(t *testing.T, _ *Node, p *queryprocessor.Processor) {
				if _, err := p.Control(t.Context(), "DROP OUTBOX TO GLOBAL", nil, internalcap.MintLoopbackControl()); err != nil {
					t.Fatalf("DROP OUTBOX: %v", err)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := newVirtualAt(t0)
				dir, n, p, closeN := seedLocalRestoredNode(t, clk, tc.seed)
				defer func() {
					if err := closeN(); err != nil {
						t.Errorf("close: %v", err)
					}
				}()
				tc.mutate(t, n, p)
				hasSrc, mark := loadDirLocalChange(t, dir)
				if !hasSrc {
					t.Fatal("Source missing")
				}
				got, ok := mark.Get()
				if !ok || got != backupfmt.UnixNanos(t0.UnixNano()) {
					t.Fatalf("FirstLocalChange = (%d, %t), want (%d, true)", got, ok, t0.UnixNano())
				}
			})
		})
	}
}

// TestLocalChangeNotMarkedOnNoopPreconditionFailureOrAuthDenied verifies that
// read-only queries, write-nothing transactions, failed preconditions
// (including after AUTO_INCREMENT allocation), and verifyCommitAuth
// PERMISSION_DENIED leave FirstLocalChange unset.
func TestLocalChangeNotMarkedOnNoopPreconditionFailureOrAuthDenied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t0 := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
		raw := "osmia_tok_" + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
		sum := sha256.Sum256([]byte(raw))
		dir, n, p, closeN := seedLocalRestoredNode(t, newVirtualAt(t0), func(t *testing.T, _ *Node, p *queryprocessor.Processor) {
			mustRun(t, p, tenant.Key{},
				"CREATE TABLE pre_t (id INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (id), CHECK (v > 0))",
				"INSERT INTO pre_t (v) VALUES (10)",
				"CREATE ROLE writer",
				"GRANT INSERT ON TABLE public.pre_t TO writer",
				"CREATE TOKEN writer_tok SET role = 'writer', sha256 = '"+hex.EncodeToString(sum[:])+"'",
			)
		})
		defer func() {
			if err := closeN(); err != nil {
				t.Errorf("close: %v", err)
			}
		}()

		// 1. Plain SELECT without idempotency key.
		if err := p.Query(t.Context(), tenant.Key{}, "SELECT id, v FROM pre_t", nil, &discardRows{}); err != nil {
			t.Fatalf("SELECT: %v", err)
		}
		// 2. Write-nothing transaction without idempotency key.
		if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "SELECT 1"}}, nil, nil); err != nil {
			t.Fatalf("noop tx: %v", err)
		}
		// 3. Precondition failure with duplicate primary key.
		if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "INSERT INTO pre_t (id, v) VALUES (1, 20)"}}, nil, nil); err == nil {
			t.Fatal("expected duplicate PK failure")
		}
		// 4. Precondition failure after AUTO_INCREMENT allocation (CHECK fails).
		if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "INSERT INTO pre_t (v) VALUES (-5)"}}, nil, nil); err == nil {
			t.Fatal("expected CHECK failure")
		}
		if hasSrc, mark := loadDirLocalChange(t, dir); !hasSrc || mark.IsSome() {
			t.Fatalf("after noop/precondition failures: hasSrc=%t mark=%v, want (true, none)", hasSrc, mark)
		}

		// 5. verifyCommitAuth denies a commit whose privilege was revoked
		// after the statement ran.
		snap := readState(t, n.meta, func(v *statemachine.View) (catalog.AuthSnapshot, error) {
			return n.loadMetaAuthSnapshot(v.CatalogVersion(), v.Scan)
		}).WithAuthEnabled(true)
		principal, af := auth.AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), clock.WallOf(t0), snap, nil)
		if af != nil {
			t.Fatal(af)
		}
		live, af := auth.VerifyLiveCredential(principal, clock.WallOf(t0), snap)
		if af != nil {
			t.Fatal(af)
		}
		writer, err := auth.AuthorizeDataTx(live, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}
		// Fit runs after the last statement and before the commit.
		_, _, err = p.ExecuteBatch(t.Context(), queryprocessor.Batch{
			Steps: []queryprocessor.Step{{SQL: "INSERT INTO pre_t (v) VALUES (30)"}},
			Auth:  queryprocessor.DataBatch(writer),
			Fit: func([]exec.Result) error {
				mustRun(t, p, tenant.Key{}, "REVOKE INSERT ON TABLE public.pre_t FROM writer")
				// The REVOKE is a client write. Clear its mark, so that
				// only the commit of this batch can set one.
				clearLocalChange(t, n)
				return nil
			},
		})
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.PermissionDenied {
			t.Fatalf("commit after REVOKE = %v, want the reason %v", err, reasons.PermissionDenied)
		}
		if hasSrc, mark := loadDirLocalChange(t, dir); !hasSrc || mark.IsSome() {
			t.Fatalf("after a denied commit: hasSrc=%t mark=%v, want (true, none)", hasSrc, mark)
		}
	})
}

// TestLocalChangeWriteFailureHaltsWithoutCommitting verifies that when writing
// backup-state fails at any place that commits a client write, the server
// stops with write_failed and commits zero entries to the WAL.
func TestLocalChangeWriteFailureHaltsWithoutCommitting(t *testing.T) {
	for _, kind := range []string{"transaction", "delivery", "extend", "drop_outbox", "kill_cross_tenant_job"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t0 := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
				clk := newVirtualAt(t0)
				dir := filepath.Join(t.TempDir(), "data")
				n1, p1, _, _, _, close1 := openLocalChangeNode(t, dir, clk, nil)
				mustRun(t, p1, tenant.Key{},
					"CREATE TABLE wf_t (id INT64, PRIMARY KEY (id))",
					"CREATE STREAM wf_s (id INT64)",
					"CREATE CONSUMER wf_c ON wf_s SET ack_wait = 1m",
					"EMIT INTO wf_s (id) VALUES (1)",
				)
				var jobID string
				switch kind {
				case "drop_outbox":
					if _, err := p1.Control(t.Context(), "PAUSE OUTBOX", nil, internalcap.MintLoopbackControl()); err != nil {
						t.Fatal(err)
					}
					mustRun(t, p1, tenant.Key{}, "EMIT ASYNC INTO wf_s (id) VALUES (2)")
				case "kill_cross_tenant_job":
					mustRun(t, p1, tenant.Key{},
						"CREATE TENANT TYPE wf_tk AS STRING",
						"CREATE TABLE wf_ct (tn wf_tk, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
					)
					pauseBackgroundTasks(n1.o.Executor)
					started, _, err := p1.StartJob(t.Context(), queryprocessor.StartJobRequest{
						SQL: "START JOB CROSS TENANT UPDATE wf_ct SET v = v + 1",
						Cap: internalcap.MintLoopbackJob(),
					}, nil)
					if err != nil {
						t.Fatal(err)
					}
					jobID = started.JobID
				}
				dh, _ := n1.DatabaseHistory().Get()
				if err := close1(); err != nil {
					t.Fatal(err)
				}
				writeRestoredSourceFile(t, dir, dh.DatabaseID(), dh.HistoryID())

				var failWrites atomic.Bool
				ffs := &faultBackupSaveFS{FS: vfs.OS{}, fail: &failWrites}
				n, p, _, logBuf, codes, closeN := openLocalChangeNode(t, dir, clk, func(o *Options) {
					o.FS = ffs
				})
				defer func() { _ = closeN() }()
				if kind == "kill_cross_tenant_job" {
					// Keep the job from running a chunk before the KILL.
					pauseBackgroundTasks(n.o.Executor)
				}
				var w *delivery.Worker
				var received delivery.Delivered
				subscribe := func() {
					var err error
					w, err = n.Delivery().Subscribe(t.Context(), "wf_c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
					if err != nil {
						t.Fatal(err)
					}
					if err := w.AddCredits(1); err != nil {
						t.Fatal(err)
					}
				}
				if kind == "extend" {
					// The delivery sets the mark itself. Clear it, so that
					// Extend is the write that fails.
					subscribe()
					n.o.Executor.RunUntilQuiet()
					d, err := w.Next(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					received = d
					clearLocalChange(t, n)
				}
				beforeLSN := committedSum(n)
				failWrites.Store(true)

				var err error
				switch kind {
				case "transaction":
					_, err = p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "INSERT INTO wf_t (id) VALUES (1)"}}, nil, nil)
				case "delivery":
					subscribe()
					n.o.Executor.RunUntilQuiet()
				case "extend":
					err = n.Delivery().Extend(t.Context(), delivery.Extension{
						Kind:    delivery.DeliveryExtension,
						Target:  "wf_c",
						Receipt: received.Receipt,
					}, 0, internalcap.MintLoopbackExtend())
				case "drop_outbox":
					_, err = p.Control(t.Context(), "DROP OUTBOX TO GLOBAL", nil, internalcap.MintLoopbackControl())
				case "kill_cross_tenant_job":
					_, err = p.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jobID+"'", nil, internalcap.MintLoopbackJob())
				}
				if w != nil {
					defer w.Close()
				}
				// The delivery runs in the background and returns no error.
				if kind != "delivery" && err == nil {
					t.Fatal("expected a write failure error")
				}
				if len(*codes) == 0 || (*codes)[0] != 1 {
					t.Fatalf("halt exit codes = %v, want [1]", *codes)
				}
				if !strings.Contains(logBuf.String(), "write_failed") {
					t.Fatalf("halt log = %q, want write_failed", logBuf.String())
				}
				if after := committedSum(n); after != beforeLSN {
					t.Fatalf("WAL advanced despite mark write failure: before=%d after=%d", beforeLSN, after)
				}
				if hasSrc, mark := loadDirLocalChange(t, dir); !hasSrc || mark.IsSome() {
					t.Fatalf("record after failed mark = (hasSrc=%t mark=%v), want (true, none)", hasSrc, mark)
				}
			})
		})
	}
}

// TestLocalChangeConcurrentShardsWaitForDurableSave holds the sync of
// backup-state while two shards issue their first client write concurrently,
// asserting neither commits until the file write finishes.
func TestLocalChangeConcurrentShardsWaitForDurableSave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t0 := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
		clk := newVirtualAt(t0)
		dir := filepath.Join(t.TempDir(), "data")
		n1, p1, _, _, _, close1 := openLocalChangeNode(t, dir, clk, nil)
		mustRun(t, p1, tenant.Key{},
			"CREATE TABLE cs_g (id INT64, PRIMARY KEY (id)) SHARED",
			"CREATE TABLE cs_m (id INT64, PRIMARY KEY (id))",
		)
		dh, _ := n1.DatabaseHistory().Get()
		if err := close1(); err != nil {
			t.Fatal(err)
		}
		writeRestoredSourceFile(t, dir, dh.DatabaseID(), dh.HistoryID())

		bfs := &blockBackupSaveFS{
			FS:      vfs.OS{},
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		n, p, _, _, codes, closeN := openLocalChangeNode(t, dir, clk, func(o *Options) {
			o.FS = bfs
		})
		defer func() { _ = closeN() }()
		before := shardAppliedSum(n)
		bfs.mu.Lock()
		bfs.armed = true
		bfs.mu.Unlock()

		done1 := make(chan error, 1)
		done2 := make(chan error, 1)
		go func() {
			_, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "INSERT INTO cs_g (id) VALUES (1)"}}, nil, nil)
			done1 <- err
		}()
		<-bfs.entered
		go func() {
			_, _, err := p.ExecuteBatch(t.Context(), queryprocessor.Batch{
				Steps: []queryprocessor.Step{{SQL: "CREATE TABLE cs_m2 (id INT64, PRIMARY KEY (id))"}},
				Auth:  queryprocessor.CatalogBatch(internalcap.MintLoopbackCatalogTx()),
			})
			done2 <- err
		}()
		synctest.Wait()

		select {
		case err := <-done1:
			t.Fatalf("first shard committed while save held: %v", err)
		default:
		}
		select {
		case err := <-done2:
			t.Fatalf("second shard committed while save held: %v", err)
		default:
		}
		if after := shardAppliedSum(n); after != before {
			t.Fatalf("WAL advanced while backup-state save held: before=%d after=%d", before, after)
		}

		close(bfs.release)
		if err := <-done1; err != nil {
			t.Fatalf("first shard: %v", err)
		}
		if err := <-done2; err != nil {
			t.Fatalf("second shard: %v", err)
		}
		if len(*codes) != 0 {
			t.Fatalf("unexpected halt codes: %v", *codes)
		}
		if hasSrc, mark := loadDirLocalChange(t, dir); !hasSrc || !mark.IsSome() {
			t.Fatalf("expected durable mark after concurrent writes (hasSrc=%t mark=%v)", hasSrc, mark)
		}
	})
}

// TestLocalChangeClearedOnFirstStartAndNewEmptyDest verifies both Design 5
// clearing places remove Source and FirstLocalChange together in one write.
func TestLocalChangeClearedOnFirstStartAndNewEmptyDest(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	clk := newVirtualAt(t0)

	t.Run("first_start_after_won_takeover", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		n, dh := seedTakeoverTestDir(t, dir, nil, "")
		if err := n.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		_, recEnv := makeWonRecordFile(t, nil, dh, `file dir="/tmp/b"`, true)
		if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
			t.Fatal(err)
		}
		rs := backup.NewRecordStore(backup.NewFileRecord(vfs.OS{}, dir))
		if err := rs.MarkLocalChange(t0); err != nil {
			t.Fatal(err)
		}
		n2, _ := seedTakeoverTestDir(t, dir, nil, "")
		defer func() { _ = n2.Close(context.Background(), true) }()
		if hasSrc, mark := loadDirLocalChange(t, dir); hasSrc || mark.IsSome() {
			t.Fatalf("after first start: hasSrc=%t mark=%v, want (false, none)", hasSrc, mark)
		}
	})

	t.Run("new_empty_destination", func(t *testing.T) {
		dir, _, p, closeN := seedLocalRestoredNode(t, clk, nil)
		mustRun(t, p, tenant.Key{}, "CREATE TABLE ned_t (id INT64, PRIMARY KEY (id))")
		if hasSrc, mark := loadDirLocalChange(t, dir); !hasSrc || !mark.IsSome() {
			_ = closeN()
			t.Fatalf("expected mark before new empty dest (hasSrc=%t mark=%v)", hasSrc, mark)
		}
		if err := closeN(); err != nil {
			t.Fatal(err)
		}
		emptyStore := objstore.NewMem()
		n2, _ := seedTakeoverTestDir(t, dir, emptyStore, "mem://new-empty")
		defer func() { _ = n2.Close(context.Background(), true) }()
		if hasSrc, mark := loadDirLocalChange(t, dir); hasSrc || mark.IsSome() {
			t.Fatalf("after new empty dest: hasSrc=%t mark=%v, want (false, none)", hasSrc, mark)
		}
	})
}

type faultBackupSaveFS struct {
	vfs.FS
	fail *atomic.Bool
}

func (f *faultBackupSaveFS) Create(name string) (vfs.File, error) {
	if f.fail.Load() && strings.Contains(filepath.Base(name), backup.RecordFile) {
		return nil, errors.New("simulated backup-state write failure")
	}
	return f.FS.Create(name)
}

type blockBackupSaveFS struct {
	vfs.FS
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	release chan struct{}
}

func (f *blockBackupSaveFS) Create(name string) (vfs.File, error) {
	if strings.Contains(filepath.Base(name), backup.RecordFile) {
		f.mu.Lock()
		block := f.armed
		if block {
			f.armed = false
		}
		f.mu.Unlock()
		if block {
			close(f.entered)
			<-f.release
		}
	}
	return f.FS.Create(name)
}
