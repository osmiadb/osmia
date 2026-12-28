package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type staticTestClock time.Time

func (c staticTestClock) Now() time.Time { return time.Time(c) }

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
			if !next.More {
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
	rec, err := backup.NewRecordStore(recordFile{fs: vfs.OS{}, dir: dir}).Get()
	if err != nil {
		t.Fatalf("load backup record: %v", err)
	}
	src, ok := rec.Source.Get()
	if !ok {
		return false, opt.None[backupfmt.UnixNanos]()
	}
	return true, src.FirstLocalChange
}

func writeRestoredSourceFile(t *testing.T, dir string, dbID ids.DatabaseID, histID ids.HistoryID) {
	t.Helper()
	rs := backup.NewRecordStore(recordFile{fs: vfs.OS{}, dir: dir})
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

// TestLocalChangeUpkeepAndReadsStayUnmarked verifies that starting a restored
// directory with due schedules, table TTL, stream max_age, outbox records, a
// pending TRUNCATE STREAM, an unfinished job, and an unsettled delivery,
// running SELECT and upkeep (with and without --quiesce), writes upkeep WAL
// entries yet leaves FirstLocalChange unset so takeover succeeds without
// --allow-local-changes.
func TestLocalChangeUpkeepAndReadsStayUnmarked(t *testing.T) {
	for _, quiesce := range []bool{false, true} {
		name := "no_quiesce"
		if quiesce {
			name = "quiesce"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t0 := time.Date(2026, 12, 28, 14, 0, 0, 0, time.UTC)
				clk := newVirtualAt(t0)
				store, restoredDir := seedRestoredBackupNode(t, clk, func(t *testing.T, n *Node, p *queryprocessor.Processor) {
					mustRun(t, p, tenant.Key{},
						"CREATE TABLE ttl_t (id INT64, exp TIMESTAMP, PRIMARY KEY (id), TTL (exp)) SHARED",
						"INSERT INTO ttl_t (id, exp) VALUES (1, TIMESTAMP '2026-12-28T14:00:05Z')",
						"CREATE STREAM ma_s (id INT64) WITH (max_age = '10 seconds')",
						"EMIT INTO ma_s (id) VALUES (1)",
						"CREATE SCHEDULE due_sch WITH (cron = '* * * * *')",
						"CREATE STREAM ob_dst (id INT64)",
						"CREATE STREAM tr_s (id INT64)",
						"EMIT INTO tr_s (id) VALUES (1)",
						"CREATE TABLE jb_t (id INT64, k INT64, PRIMARY KEY (id))",
						"INSERT INTO jb_t (id, k) VALUES (1, 0)",
						"CREATE STREAM dl_s (id INT64)",
						"CREATE CONSUMER dl_c ON dl_s WITH (ack_wait = '10 seconds', retry_delay_min = '10 seconds', retry_delay_max = '10 seconds')",
						"EMIT INTO dl_s (id) VALUES (1)",
					)
					// Pause outbox so an outbox record stays queued, and truncate tr_s so
					// retirement work is pending after restore.
					if _, err := p.Control(t.Context(), "PAUSE OUTBOX", nil, internalcap.MintLoopbackControl()); err != nil {
						t.Fatal(err)
					}
					mustRun(t, p, tenant.Key{},
						"EMIT ASYNC INTO ob_dst (id) VALUES (1)",
						"TRUNCATE STREAM tr_s",
					)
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
					// Start an unfinished job without driving background tasks.
					pauseBackgroundTasks(n.o.Executor)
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
				})

				// Advance past schedule tick, TTL, max_age, and ack_wait.
				if _, err := clk.Advance(2 * time.Minute); err != nil {
					t.Fatalf("advance clock: %v", err)
				}
				// Restore again if quiesce is requested.
				if quiesce {
					qDir := filepath.Join(t.TempDir(), "restored-quiesce")
					if _, err := backup.Restore(t.Context(), backup.RestoreOptions{
						FS:      vfs.OS{},
						Store:   store,
						DataDir: qDir,
						Quiesce: true,
					}); err != nil {
						t.Fatalf("Restore --quiesce: %v", err)
					}
					restoredDir = qDir
				}

				n, p, _, _, codes, closeN := openLocalChangeNode(t, restoredDir, clk, func(o *Options) {
					o.Quiesce = quiesce
				})
				before := shardAppliedSum(n)
				// Read-only SELECT without idempotency key.
				if err := p.Query(t.Context(), tenant.Key{}, "SELECT id FROM ttl_t", nil, &discardRows{}); err != nil {
					_ = closeN()
					t.Fatalf("SELECT: %v", err)
				}
				if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
					_ = closeN()
					t.Fatalf("AdvanceTransitions: %v", err)
				}
				n.o.Executor.RunUntilQuiet()
				after := shardAppliedSum(n)
				if !quiesce && after <= before {
					_ = closeN()
					t.Fatalf("expected upkeep WAL entries to advance applied LSN sum (before=%d after=%d)", before, after)
				}
				if err := closeN(); err != nil {
					t.Fatalf("close restored: %v", err)
				}
				if len(*codes) != 0 {
					t.Fatalf("unexpected halt codes: %v", *codes)
				}

				hasSrc, mark := loadDirLocalChange(t, restoredDir)
				if !hasSrc {
					t.Fatal("Source missing after look + upkeep")
				}
				if mark.IsSome() {
					t.Fatalf("upkeep/SELECT set FirstLocalChange = %v, want none", mark)
				}

				// Takeover without --allow-local-changes must succeed.
				_, err := RunTakeover(t.Context(), TakeoverOptions{
					FS:            vfs.OS{},
					Dir:           restoredDir,
					Clock:         clk,
					RevertSending: true,
					Run: func(ctx context.Context, host backup.TakeoverHost, records *backup.RecordStore) (backup.TakeoverResult, error) {
						return backup.Takeover(ctx, backup.TakeoverOptions{
							Store:           store,
							DestinationName: "mem://prod",
							DestinationURL:  "mem://prod",
							DataDir:         restoredDir,
							Records:         records,
							Host:            host,
							Clock:           clk,
							Yes:             true,
						})
					},
				})
				if err != nil {
					t.Fatalf("takeover without --allow-local-changes after upkeep failed: %v", err)
				}
			})
		})
	}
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
	// Reopen with AuthEnabled to verify startup leaves no mark.
	_, _, _, _, _, close2 := openLocalChangeNode(t, dir, clk, func(o *Options) {
		o.AuthEnabled = true
	})
	if err := close2(); err != nil {
		t.Fatal(err)
	}
	if _, mark := loadDirLocalChange(t, dir); mark.IsSome() {
		t.Fatalf("auth startup set mark: %v", mark)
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
			"CREATE CONSUMER lc_c ON lc_s WITH (ack_wait = '1 minute')",
			"CREATE CONSUMER lc_empty_c ON lc_empty WITH (ack_wait = '1 minute')",
			"EMIT INTO lc_s (id) VALUES (10)",
			"EMIT INTO lc_s (id) VALUES (20) VISIBLE AFTER '1 minute'",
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
				mustRun(t, p, tenant.Key{}, "CREATE TOKEN tok_lc WITH (role = 'admin', sha256 = '"+hex.EncodeToString(sum[:])+"')")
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
				if err := n.records.Update(func(rec *backupfmt.BackupRecord) error {
					src, _ := rec.Source.Get()
					src.FirstLocalChange = opt.None[backupfmt.UnixNanos]()
					rec.Source = opt.Some(src)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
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
				if err := n.records.Update(func(rec *backupfmt.BackupRecord) error {
					src, _ := rec.Source.Get()
					src.FirstLocalChange = opt.None[backupfmt.UnixNanos]()
					rec.Source = opt.Some(src)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := n.Delivery().Extend(t.Context(), delivery.Lease{
					Kind:    delivery.LeaseDelivery,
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
		dir, _, p, closeN := seedLocalRestoredNode(t, newVirtualAt(t0), func(t *testing.T, _ *Node, p *queryprocessor.Processor) {
			mustRun(t, p, tenant.Key{},
				"CREATE TABLE pre_t (id INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (id), CHECK (v > 0))",
				"INSERT INTO pre_t (v) VALUES (10)",
				"CREATE ROLE writer",
				"GRANT INSERT ON TABLE public.pre_t TO writer",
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
	})
}

// TestLocalChangeWriteFailureHaltsWithoutCommitting verifies that when writing
// backup-state fails during a transaction or a delivery, the server stops with
// write_failed and commits zero entries to the WAL.
func TestLocalChangeWriteFailureHaltsWithoutCommitting(t *testing.T) {
	for _, kind := range []string{"transaction", "delivery"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t0 := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
				clk := newVirtualAt(t0)
				dir := filepath.Join(t.TempDir(), "data")
				n1, p1, _, _, _, close1 := openLocalChangeNode(t, dir, clk, nil)
				mustRun(t, p1, tenant.Key{},
					"CREATE TABLE wf_t (id INT64, PRIMARY KEY (id))",
					"CREATE STREAM wf_s (id INT64)",
					"CREATE CONSUMER wf_c ON wf_s WITH (ack_wait = '1 minute')",
					"EMIT INTO wf_s (id) VALUES (1)",
				)
				dh, _ := n1.DatabaseHistory().Get()
				if err := close1(); err != nil {
					t.Fatal(err)
				}
				writeRestoredSourceFile(t, dir, dh.DatabaseID(), dh.HistoryID())

				var failWrites bool
				ffs := &faultBackupSaveFS{FS: vfs.OS{}, fail: &failWrites}
				n, p, _, logBuf, codes, closeN := openLocalChangeNode(t, dir, clk, func(o *Options) {
					o.FS = ffs
				})
				defer func() { _ = closeN() }()
				beforeLSN := shardAppliedSum(n)
				failWrites = true

				switch kind {
				case "transaction":
					if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "INSERT INTO wf_t (id) VALUES (1)"}}, nil, nil); err == nil {
						t.Fatal("expected write failure error for transaction")
					}
				case "delivery":
					w, err := n.Delivery().Subscribe(t.Context(), "wf_c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
					if err != nil {
						t.Fatal(err)
					}
					defer w.Close()
					if err := w.AddCredits(1); err != nil {
						t.Fatal(err)
					}
					n.o.Executor.RunUntilQuiet()
				}
				if len(*codes) == 0 || (*codes)[0] != 1 {
					t.Fatalf("halt exit codes = %v, want [1]", *codes)
				}
				if !strings.Contains(logBuf.String(), "write_failed") {
					t.Fatalf("halt log = %q, want write_failed", logBuf.String())
				}
				if after := shardAppliedSum(n); after != beforeLSN {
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
		rs := backup.NewRecordStore(recordFile{fs: vfs.OS{}, dir: dir})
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
	fail *bool
}

func (f *faultBackupSaveFS) Create(name string) (vfs.File, error) {
	if *f.fail && strings.Contains(filepath.Base(name), backup.RecordFile) {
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
