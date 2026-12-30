package node

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func listWALSegments(t *testing.T, fsys vfs.FS, dir string) []string {
	t.Helper()
	entries, err := fsys.List(filepath.Join(dir, WALDir))
	if err != nil {
		t.Fatalf("list WAL dir: %v", err)
	}
	var segs []string
	for _, name := range entries {
		if strings.HasSuffix(name, ".wal") {
			segs = append(segs, name)
		}
	}
	slices.Sort(segs)
	return segs
}

// outageStore is a destination that refuses every new object while down.
type outageStore struct {
	objstore.Store
	down atomic.Bool
}

var errDestinationDown = errors.New("destination is down")

func (s *outageStore) Put(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if s.down.Load() {
		return errDestinationDown
	}
	return s.Store.Put(ctx, key, data)
}

func (s *outageStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if s.down.Load() {
		return errDestinationDown
	}
	return s.Store.PutExclusive(ctx, key, data)
}

func (s *outageStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if s.down.Load() {
		return errDestinationDown
	}
	return s.Store.PutExclusiveOnce(ctx, key, data)
}

func (s *outageStore) StartMultipart(ctx context.Context, key backupfmt.ObjectKey, totalSize int64) (objstore.MultipartUpload, error) {
	if s.down.Load() {
		return objstore.MultipartUpload{}, errDestinationDown
	}
	return s.Store.StartMultipart(ctx, key, totalSize)
}

// closeWithDestinationDown stops the node while the destination is down, so the
// stop leaves the unsent WAL in the data directory.
func closeWithDestinationDown(t *testing.T, n *Node, store *outageStore, logBuf *bytes.Buffer) {
	t.Helper()
	store.down.Store(true)
	defer store.down.Store(false)
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logBuf.String(), "backup_behind_at_stop") {
		t.Fatalf("expected the stop to leave unsent WAL:\n%s", logBuf.String())
	}
}

func openBackedUpAuthNode(t *testing.T, fsys vfs.FS, dir string, store objstore.Store, clk *clock.Virtual, logBuf *bytes.Buffer) (*Node, *background.Executor, *queryprocessor.Processor) {
	t.Helper()
	h, _, codes := testHalter()
	t.Cleanup(func() {
		if len(*codes) != 0 {
			t.Errorf("node halted with exit codes %v", *codes)
		}
	})
	ex := backgroundtest.New(t, clk)
	var bo *backup.Options
	if store != nil {
		bo = &backup.Options{Store: store, URL: "mem://backup", Retention: time.Hour}
	}
	n, err := Open(Options{
		FS:          fsys,
		Dir:         dir,
		Clock:       clk,
		Stop:        h.Stop,
		Executor:    ex,
		SegmentSize: 1,
		AuthEnabled: true,
		Logger:      logging.New(logBuf, slog.LevelInfo),
		Backup:      bo,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	lead, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(t.Context(), false)
		t.Fatalf("Lead: %v", err)
	}
	return n, ex, lead
}

func waitShippedAndBackedUp(t *testing.T, n *Node, ex *background.Executor, clk *clock.Virtual, store objstore.Store, needBases bool, minRestorableTo opt.Val[time.Time]) {
	t.Helper()
	for range 60 {
		backgroundtest.RunFor(t, ex, clk, 5*time.Second)
		st := n.shipper.Stats()
		if st.PendingWALBytes != 0 || !st.Lag.IsSome() {
			continue
		}
		if minTime, ok := minRestorableTo.Get(); ok {
			gotTo, hasTo := st.RestorableTo.Get()
			if !hasTo || gotTo.Before(minTime) {
				continue
			}
		}
		if needBases {
			if len(allBaseManifests(t, store, n)) != len(n.shards) {
				continue
			}
		}
		return
	}
	st := n.shipper.Stats()
	t.Fatalf("backup did not settle: pendingWAL=%d lag=%v restorableTo=%v bases=%d/%d",
		st.PendingWALBytes, st.Lag, st.RestorableTo, len(allBaseManifests(t, store, n)), len(n.shards))
}

func allBaseManifests(t *testing.T, store objstore.Store, n *Node) []ids.ShardID {
	t.Helper()
	r, err := backup.OpenSnapshotReader(t.Context(), store)
	if err != nil {
		return nil
	}
	defer func() { _ = r.Close() }()
	var out []ids.ShardID
	for _, sh := range n.shards {
		if len(r.BaseManifests(sh.id)) != 0 {
			out = append(out, sh.id)
		}
	}
	return out
}

func backupSafeTime(t *testing.T, store objstore.Store) backupfmt.UnixNanos {
	t.Helper()
	r, err := backup.OpenSnapshotReader(t.Context(), store)
	if err != nil {
		t.Fatalf("OpenSnapshotReader: %v", err)
	}
	defer func() { _ = r.Close() }()
	return r.Window().TSafe
}

func tokenPresentInSnapshot(t *testing.T, n *Node, rawToken []byte) bool {
	t.Helper()
	digest, err := fencetoken.ParseStaticToken(string(rawToken))
	if err != nil {
		t.Fatalf("parse static token: %v", err)
	}
	if err := n.notifyMetaCatalog(n.meta); err != nil {
		t.Fatalf("notifyMetaCatalog: %v", err)
	}
	snap, ok := n.AuthSnapshot()
	if !ok {
		t.Fatal("missing auth snapshot")
	}
	_, found := snap.LookupTokenByDigest(authz.NewTokenDigest(digest.Sum()))
	return found
}

func restoreAndCheck(t *testing.T, store objstore.Reader, clk *clock.Virtual, toTime opt.Val[time.Time], restoreDir string, check func(*Node, *queryprocessor.Processor)) {
	t.Helper()
	disk := vfs.NewMem()
	if _, err := backup.Restore(t.Context(), backup.RestoreOptions{
		FS:      disk,
		Store:   store,
		DataDir: restoreDir,
		ToTime:  toTime,
		Clock:   clk,
	}); err != nil {
		t.Fatalf("backup.Restore(%s, toTime=%v): %v", restoreDir, toTime, err)
	}
	var logBuf bytes.Buffer
	n, _, lead := openBackedUpAuthNode(t, disk, restoreDir, nil, clk, &logBuf)
	defer func() {
		if err := n.Close(t.Context(), false); err != nil {
			t.Errorf("close restored node %s: %v", restoreDir, err)
		}
	}()
	check(n, lead)
}

func TestCreateAdminTokenPreservesUnsentBackupWAL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		dir := "/data"
		store := &outageStore{Store: objstore.NewMem()}
		clk := clock.NewVirtual(clock.Real{})
		var logs1 bytes.Buffer

		n1, ex1, lead1 := openBackedUpAuthNode(t, fsys, dir, store, clk, &logs1)
		if err := n1.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
			t.Fatal(err)
		}
		mustRun(t, lead1, tenant.Key{},
			"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
			"INSERT INTO t (id) VALUES (1)",
		)
		waitShippedAndBackedUp(t, n1, ex1, clk, store, true, opt.None[time.Time]())
		if _, err := fsys.Stat(filepath.Join(dir, backup.RecordFile)); err != nil {
			t.Fatalf("expected backup-state to exist: %v", err)
		}
		tokenPath := filepath.Join(dir, AdminTokenFileName)
		oldToken, err := vfs.ReadFile(fsys, tokenPath)
		if err != nil {
			t.Fatal(err)
		}

		// Commit row 2 after the last shipped backup pass and stop while the
		// destination is down.
		if _, err := clk.Advance(2 * time.Second); err != nil {
			t.Fatal(err)
		}
		mustRun(t, lead1, tenant.Key{}, "INSERT INTO t (id) VALUES (2)")
		if _, err := clk.Advance(time.Second); err != nil {
			t.Fatal(err)
		}
		unsentTime := clk.WallNow().Time().UTC()
		if _, err := clk.Advance(time.Second); err != nil {
			t.Fatal(err)
		}
		if got := n1.shipper.Stats().PendingWALBytes; got == 0 {
			t.Fatal("expected unsent WAL bytes before stop")
		}
		closeWithDestinationDown(t, n1, store, &logs1)

		// Rotate admin token offline without contacting the backup store.
		if _, err := CreateAdminToken(t.Context(), fsys, dir, clk); err != nil {
			t.Fatalf("CreateAdminToken: %v", err)
		}
		newToken, err := vfs.ReadFile(fsys, tokenPath)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Equal(newToken, oldToken) {
			t.Fatal("CreateAdminToken kept the old admin token")
		}
		afterCreate := clk.WallNow().Time().UTC()
		if _, err := clk.Advance(time.Second); err != nil {
			t.Fatal(err)
		}

		var logs2 bytes.Buffer
		n2, ex2, _ := openBackedUpAuthNode(t, fsys, dir, store, clk, &logs2)
		waitShippedAndBackedUp(t, n2, ex2, clk, store, false, opt.Some(afterCreate))
		if err := n2.Close(t.Context(), true); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(logs2.String(), "backup_unrestorable_started") {
			t.Fatalf("unexpected backup_unrestorable_started after restart:\n%s", logs2.String())
		}

		restoreAndCheck(t, store, clk, opt.Some(unsentTime), "/restored-unsent", func(rn *Node, rlead *queryprocessor.Processor) {
			got, err := queryInts(t.Context(), rlead, tenant.Key{}, "SELECT id FROM t ORDER BY id")
			if err != nil {
				t.Fatalf("query restored unsent time: %v", err)
			}
			if !slices.Equal(got, []int64{1, 2}) {
				t.Fatalf("restored rows at unsent time = %v, want [1 2]", got)
			}
			if !tokenPresentInSnapshot(t, rn, oldToken) {
				t.Fatal("expected old admin token at unsent time before rotation")
			}
			if tokenPresentInSnapshot(t, rn, newToken) {
				t.Fatal("unexpected new admin token at unsent time before rotation")
			}
		})

		restoreAndCheck(t, store, clk, opt.None[time.Time](), "/restored-latest", func(rn *Node, rlead *queryprocessor.Processor) {
			got, err := queryInts(t.Context(), rlead, tenant.Key{}, "SELECT id FROM t ORDER BY id")
			if err != nil {
				t.Fatalf("query restored latest: %v", err)
			}
			if !slices.Equal(got, []int64{1, 2}) {
				t.Fatalf("restored rows at latest = %v, want [1 2]", got)
			}
			if !tokenPresentInSnapshot(t, rn, newToken) {
				t.Fatal("expected new admin token in latest restore")
			}
			if tokenPresentInSnapshot(t, rn, oldToken) {
				t.Fatal("expected old admin token to be replaced in latest restore")
			}
		})
	})
}

func TestCreateAdminTokenAfterCleanBackupStopShipsRotationEntries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		dir := "/data"
		store := objstore.NewMem()
		clk := clock.NewVirtual(clock.Real{})
		var logs1 bytes.Buffer

		n1, ex1, lead1 := openBackedUpAuthNode(t, fsys, dir, store, clk, &logs1)
		if err := n1.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
			t.Fatal(err)
		}
		mustRun(t, lead1, tenant.Key{},
			"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
			"INSERT INTO t (id) VALUES (1)",
		)
		waitShippedAndBackedUp(t, n1, ex1, clk, store, true, opt.None[time.Time]())
		safeBefore := backupSafeTime(t, store)
		tokenPath := filepath.Join(dir, AdminTokenFileName)
		oldToken, err := vfs.ReadFile(fsys, tokenPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := n1.Close(t.Context(), true); err != nil {
			t.Fatal(err)
		}

		if _, err := clk.Advance(2 * time.Second); err != nil {
			t.Fatal(err)
		}
		if _, err := CreateAdminToken(t.Context(), fsys, dir, clk); err != nil {
			t.Fatalf("CreateAdminToken: %v", err)
		}
		newToken, err := vfs.ReadFile(fsys, tokenPath)
		if err != nil {
			t.Fatal(err)
		}
		afterCreate := clk.WallNow().Time().UTC()
		if _, err := clk.Advance(time.Second); err != nil {
			t.Fatal(err)
		}

		var logs2 bytes.Buffer
		n2, ex2, _ := openBackedUpAuthNode(t, fsys, dir, store, clk, &logs2)
		waitShippedAndBackedUp(t, n2, ex2, clk, store, false, opt.Some(afterCreate))
		if err := n2.Close(t.Context(), true); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(logs2.String(), "backup_unrestorable_started") {
			t.Fatalf("unexpected backup_unrestorable_started after restart:\n%s", logs2.String())
		}
		if safeAfter := backupSafeTime(t, store); safeAfter <= safeBefore {
			t.Fatalf("backup TSafe after restart = %d, want > %d", safeAfter, safeBefore)
		}

		restoreAndCheck(t, store, clk, opt.None[time.Time](), "/restored-latest", func(rn *Node, _ *queryprocessor.Processor) {
			if !tokenPresentInSnapshot(t, rn, newToken) {
				t.Fatal("expected new admin token in latest restore")
			}
			if tokenPresentInSnapshot(t, rn, oldToken) {
				t.Fatal("expected old admin token to be replaced in latest restore")
			}
		})
	})
}

func initMultiSegmentAuthNode(t *testing.T, fsys vfs.FS, dir string, clk *clock.Virtual) ids.DatabaseHistory {
	t.Helper()
	var logs bytes.Buffer
	n, _, lead := openBackedUpAuthNode(t, fsys, dir, nil, clk, &logs)
	if err := n.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
		_ = n.Close(t.Context(), false)
		t.Fatal(err)
	}
	mustRun(t, lead, tenant.Key{},
		"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
		"INSERT INTO t (id) VALUES (1)",
		"INSERT INTO t (id) VALUES (2)",
		"INSERT INTO t (id) VALUES (3)",
	)
	dh, ok := n.DatabaseHistory().Get()
	if !ok {
		t.Fatal("missing DatabaseHistory after Lead")
	}
	if err := n.Close(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	return dh
}

// A won takeover owns a destination before the first start names it in a
// history, so rotating the admin token in between keeps the closed segments.
func TestCreateAdminTokenRetainsClosedSegmentsAfterWonTakeover(t *testing.T) {
	fsys, dir := vfs.NewMem(), "/data"
	clk := clock.NewVirtual(clock.Real{})
	oldDH := initMultiSegmentAuthNode(t, fsys, dir, clk)

	_, env := makeWonRecordFile(t, objstore.NewMem(), oldDH, `file dir="/b"`, true)
	_, payload, err := backupfmt.DecodeEnvelope(env)
	if err != nil {
		t.Fatal(err)
	}
	won, err := backupfmt.DecodeBackupRecord(payload)
	if err != nil {
		t.Fatal(err)
	}
	won.Histories = nil
	rs := backup.NewRecordStore(backup.NewFileRecord(fsys, dir))
	if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
		*rec = won
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	beforeSegs := listWALSegments(t, fsys, dir)
	if len(beforeSegs) < 3 {
		t.Fatalf("expected at least 3 WAL segments before CreateAdminToken, got %v", beforeSegs)
	}
	if _, err := CreateAdminToken(t.Context(), fsys, dir, clk); err != nil {
		t.Fatalf("CreateAdminToken: %v", err)
	}
	afterSegs := listWALSegments(t, fsys, dir)
	for _, seg := range beforeSegs {
		if !slices.Contains(afterSegs, seg) {
			t.Fatalf("closed WAL segment %s was reclaimed: before=%v after=%v", seg, beforeSegs, afterSegs)
		}
	}
	rec, err := backup.NewRecordStore(backup.NewFileRecord(fsys, dir)).Get()
	if err != nil {
		t.Fatal(err)
	}
	if _, isNone := rec.Takeover.(backupfmt.TakeoverNone); !isNone || len(rec.Histories) != 1 {
		t.Fatalf("record after the first start = (%T, %d histories), want the takeover promoted", rec.Takeover, len(rec.Histories))
	}
}

func TestCreateAdminTokenWithoutBackupReclaimsClosedSegments(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sourceOnly bool
	}{
		{name: "no backup record"},
		{name: "source-only backup record without destinations", sourceOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fsys := vfs.NewMem()
			dir := "/data"
			clk := clock.NewVirtual(clock.Real{})
			initMultiSegmentAuthNode(t, fsys, dir, clk)
			if tc.sourceOnly {
				dbID, err := ids.NewDatabaseID(strings.NewReader("0123456789abcdef"))
				if err != nil {
					t.Fatal(err)
				}
				histID, err := ids.NewHistoryID(strings.NewReader("fedcba9876543210"))
				if err != nil {
					t.Fatal(err)
				}
				rawCID := make([]byte, backupfmt.CommitIDSize)
				rawCID[0] = 1
				cid, err := backupfmt.CommitIDFromBytes(rawCID)
				if err != nil {
					t.Fatal(err)
				}
				destID, err := backupfmt.ParseDestinationID(strings.Repeat("ab", backupfmt.DestinationIDSize))
				if err != nil {
					t.Fatal(err)
				}
				rs := backup.NewRecordStore(backup.NewFileRecord(fsys, dir))
				if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
					rec.Source = opt.Some(backupfmt.BackupSource{
						DestinationID: destID,
						DatabaseID:    dbID,
						Current:       backupfmt.HistoryRef{Index: 1, ID: histID},
						Cut: backupfmt.Cut{
							History:  backupfmt.HistoryRef{Index: 1, ID: histID},
							Seq:      1,
							CommitID: cid,
							ToTime:   backupfmt.UnixNanos(clk.WallNow().Time().UTC().UnixNano()),
						},
					})
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			beforeSegs := listWALSegments(t, fsys, dir)
			if len(beforeSegs) < 3 {
				t.Fatalf("expected at least 3 WAL segments before CreateAdminToken, got %v", beforeSegs)
			}
			if _, err := CreateAdminToken(t.Context(), fsys, dir, clk); err != nil {
				t.Fatalf("CreateAdminToken: %v", err)
			}
			afterSegs := listWALSegments(t, fsys, dir)
			if len(afterSegs) >= len(beforeSegs) || slices.Contains(afterSegs, beforeSegs[0]) {
				t.Fatalf("closed WAL segments were not reclaimed: before=%v after=%v", beforeSegs, afterSegs)
			}
		})
	}
}

// A server without a backup destination does not retain WAL for the
// destinations that the record of its data directory names.
func TestServerWithoutBackupReclaimsClosedSegmentsOfABackedUpDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys, dir, store := vfs.NewMem(), "/data", &outageStore{Store: objstore.NewMem()}
		clk := clock.NewVirtual(clock.Real{})
		var logs bytes.Buffer
		n1, ex1, lead1 := openBackedUpAuthNode(t, fsys, dir, store, clk, &logs)
		mustRun(t, lead1, tenant.Key{},
			"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
			"INSERT INTO t (id) VALUES (1)",
		)
		waitShippedAndBackedUp(t, n1, ex1, clk, store, true, opt.None[time.Time]())
		mustRun(t, lead1, tenant.Key{},
			"INSERT INTO t (id) VALUES (2)",
			"INSERT INTO t (id) VALUES (3)",
		)
		closeWithDestinationDown(t, n1, store, &logs)
		has, err := backup.NewRecordStore(backup.NewFileRecord(fsys, dir)).HasDestination()
		if err != nil || !has {
			t.Fatalf("HasDestination() = (%t, %v), want (true, nil)", has, err)
		}
		beforeSegs := listWALSegments(t, fsys, dir)
		if len(beforeSegs) < 2 {
			t.Fatalf("expected closed WAL segments that the backup retained, got %v", beforeSegs)
		}

		n2, _, _ := openBackedUpAuthNode(t, fsys, dir, nil, clk, &logs)
		if err := n2.Close(t.Context(), true); err != nil {
			t.Fatal(err)
		}
		afterSegs := listWALSegments(t, fsys, dir)
		if slices.Contains(afterSegs, beforeSegs[0]) {
			t.Fatalf("closed WAL segments were not reclaimed: before=%v after=%v", beforeSegs, afterSegs)
		}
	})
}

func TestCreateAdminTokenFailsOnCorruptOrUnreadableBackupRecord(t *testing.T) {
	injected := errors.New("injected backup-state read failure")
	for _, tc := range []struct {
		name      string
		prepare   func(t *testing.T, fsys vfs.FS, recordPath string) vfs.FS
		wantErrIs error
	}{
		{
			name: "corrupt bytes",
			prepare: func(t *testing.T, fsys vfs.FS, recordPath string) vfs.FS {
				if err := vfsWriteFile(fsys, recordPath, []byte("not-a-backup-record")); err != nil {
					t.Fatal(err)
				}
				return fsys
			},
		},
		{
			name: "empty file",
			prepare: func(t *testing.T, fsys vfs.FS, recordPath string) vfs.FS {
				if err := vfsWriteFile(fsys, recordPath, nil); err != nil {
					t.Fatal(err)
				}
				return fsys
			},
		},
		{
			name: "directory instead of file",
			prepare: func(t *testing.T, fsys vfs.FS, recordPath string) vfs.FS {
				if err := fsys.Mkdir(recordPath); err != nil {
					t.Fatal(err)
				}
				return fsys
			},
		},
		{
			name: "unreadable file",
			prepare: func(t *testing.T, fsys vfs.FS, recordPath string) vfs.FS {
				if err := vfsWriteFile(fsys, recordPath, []byte("placeholder")); err != nil {
					t.Fatal(err)
				}
				var hit atomic.Bool
				t.Cleanup(func() {
					if !hit.Load() {
						t.Error("read failure hook was never triggered")
					}
				})
				return &vfstest.HookFS{
					Base: fsys,
					OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
						if name == recordPath {
							hit.Store(true)
							return nil, injected
						}
						return base.Open(name)
					},
				}
			},
			wantErrIs: injected,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fsys := vfs.NewMem()
			dir := "/data"
			clk := clock.NewVirtual(clock.Real{})
			initMultiSegmentAuthNode(t, fsys, dir, clk)
			tokenPath := filepath.Join(dir, AdminTokenFileName)
			origToken, err := vfs.ReadFile(fsys, tokenPath)
			if err != nil {
				t.Fatal(err)
			}
			beforeSegs := listWALSegments(t, fsys, dir)
			if len(beforeSegs) < 3 {
				t.Fatalf("expected at least 3 WAL segments, got %v", beforeSegs)
			}
			recordPath := filepath.Join(dir, backup.RecordFile)
			callFS := tc.prepare(t, fsys, recordPath)
			_, err = CreateAdminToken(t.Context(), callFS, dir, clk)
			if !errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(err.Error(), recordPath) {
				t.Fatalf("CreateAdminToken error = %v, want corrupted data that names %s", err, recordPath)
			}
			if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
				t.Fatalf("CreateAdminToken error = %v, want %v", err, tc.wantErrIs)
			}
			afterToken, err := vfs.ReadFile(fsys, tokenPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(afterToken, origToken) {
				t.Fatal("admin-token changed after backup-state error")
			}
			if _, serr := fsys.Stat(tokenPath + ".tmp"); !errors.Is(serr, fs.ErrNotExist) {
				t.Fatalf("temp file existed after backup-state error: %v", serr)
			}
			afterSegs := listWALSegments(t, fsys, dir)
			if !slices.Equal(afterSegs, beforeSegs) {
				t.Fatalf("WAL segments changed after backup-state error: before=%v after=%v", beforeSegs, afterSegs)
			}
		})
	}
}
