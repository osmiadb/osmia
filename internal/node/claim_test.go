package node

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type claimStopStore struct {
	objstore.Store
	onPutOnce func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error)
	onGet     func(ctx context.Context, key backupfmt.ObjectKey) ([]byte, bool, error)
}

func (s *claimStopStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if s.onPutOnce != nil {
		if handled, err := s.onPutOnce(ctx, key, data); handled {
			return err
		}
	}
	return s.Store.PutExclusiveOnce(ctx, key, data)
}

func (s *claimStopStore) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if s.onGet != nil {
		if data, handled, err := s.onGet(ctx, key); handled {
			return data, err
		}
	}
	return s.Store.Get(ctx, key)
}

func openNodeForClaimTest(t *testing.T, fsys vfs.FS, dir string, bo *backup.Options) *Node {
	t.Helper()
	h, _, _ := testHalter()
	ex := backgroundtest.New(t, clock.Real{})
	n, err := Open(Options{
		FS:       fsys,
		Dir:      dir,
		Clock:    clock.Real{},
		Stop:     h.Stop,
		Executor: ex,
		Backup:   bo,
	})
	if err != nil {
		t.Fatalf("node.Open: %v", err)
	}
	return n
}

func TestStopAtEachClaimStepAfterNodeOpenAndBeforeMetaIdentity(t *testing.T) {
	for _, stage := range []string{"after_probe", "after_record_saved", "after_log1_lost_answer", "after_log1_confirmed"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mem := objstore.NewMem()
				dir := t.TempDir()
				fsys := vfs.OS{}
				clk := clock.Real{}
				bo := &backup.Options{Store: mem, URL: "mem://dest", Retention: time.Hour}

				// Simulate node.Open having already created wal/ and shards/.
				n0 := openNodeForClaimTest(t, fsys, dir, bo)
				if err := n0.Close(t.Context(), false); err != nil {
					t.Fatalf("close n0: %v", err)
				}

				var wantID opt.Val[ids.DatabaseHistory]
				switch stage {
				case "after_probe":
					// Probe ran, nothing saved locally yet.
					if err := mem.PutExclusive(t.Context(), backupfmt.CreateCheckKey(), []byte("probe")); err != nil {
						t.Fatal(err)
					}
				case "after_record_saved":
					// Step 3 persisted backup-state, step 4 never reached destination.
					stopped := &claimStopStore{
						Store: mem,
						onPutOnce: func(_ context.Context, key backupfmt.ObjectKey, _ []byte) (bool, error) {
							if key == backupfmt.FirstItemKey() {
								return true, errors.New("killed before sending log/1")
							}
							return false, nil
						},
					}
					_, err := backup.Claim(t.Context(), backup.ClaimConfig{
						Store: stopped, URL: "mem://dest", Records: backup.NewRecordStore(backup.NewFileRecord(fsys, dir)),
						FS: fsys, Dir: dir, Clock: clk,
					})
					if err == nil {
						t.Fatal("Claim unexpectedly succeeded")
					}
					rec, rerr := backup.NewRecordStore(backup.NewFileRecord(fsys, dir)).Get()
					if rerr != nil || len(rec.Histories) != 1 {
						t.Fatalf("backup-state = %+v, %v; want 1 OpenStart", rec, rerr)
					}
					wantID = opt.Some(rec.Histories[0].State.(backupfmt.OpenStart).Identity)
				case "after_log1_lost_answer":
					var dropRead atomic.Bool
					stopped := &claimStopStore{
						Store: mem,
						onPutOnce: func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error) {
							if key == backupfmt.FirstItemKey() {
								if err := mem.PutExclusiveOnce(ctx, key, data); err != nil {
									return true, err
								}
								dropRead.Store(true)
								return true, errors.New("killed before response")
							}
							return false, nil
						},
						onGet: func(_ context.Context, key backupfmt.ObjectKey) ([]byte, bool, error) {
							if dropRead.Load() && key == backupfmt.FirstItemKey() {
								return nil, true, objstore.ErrUnreachable
							}
							return nil, false, nil
						},
					}
					_, err := backup.Claim(t.Context(), backup.ClaimConfig{
						Store: stopped, URL: "mem://dest", Records: backup.NewRecordStore(backup.NewFileRecord(fsys, dir)),
						FS: fsys, Dir: dir, Clock: clk,
					})
					if err == nil {
						t.Fatal("Claim unexpectedly succeeded")
					}
					rec, rerr := backup.NewRecordStore(backup.NewFileRecord(fsys, dir)).Get()
					if rerr != nil || len(rec.Histories) != 1 {
						t.Fatalf("backup-state = %+v, %v; want 1 OpenStart", rec, rerr)
					}
					wantID = opt.Some(rec.Histories[0].State.(backupfmt.OpenStart).Identity)
				case "after_log1_confirmed":
					id, err := backup.Claim(t.Context(), backup.ClaimConfig{
						Store: mem, URL: "mem://dest", Records: backup.NewRecordStore(backup.NewFileRecord(fsys, dir)),
						FS: fsys, Dir: dir, Clock: clk,
					})
					if err != nil {
						t.Fatalf("Claim: %v", err)
					}
					wantID = opt.Some(id)
				}

				if wantID.IsSome() {
					beforeState, err := vfs.ReadFile(fsys, filepath.Join(dir, backup.RecordFile))
					if err != nil {
						t.Fatalf("read backup-state before refusals: %v", err)
					}
					// Offline create-admin-token must refuse and change neither backup-state, admin-token, nor Meta WAL.
					if _, err := CreateAdminToken(t.Context(), fsys, dir, clk); err == nil || !strings.Contains(err.Error(), "start the server with its backup destination first") {
						t.Fatalf("CreateAdminToken = %v, want open-start refusal", err)
					}
					if _, err := fsys.Stat(filepath.Join(dir, AdminTokenFileName)); err == nil {
						t.Fatal("admin-token file was created despite refusal")
					}
					nCheckAdmin := openNodeForClaimTest(t, fsys, dir, nil)
					adminLSN := nCheckAdmin.meta.log.CommittedLSN()
					if cerr := nCheckAdmin.Close(t.Context(), false); cerr != nil {
						t.Fatalf("close nCheckAdmin: %v", cerr)
					}
					if adminLSN != 0 {
						t.Fatalf("refused CreateAdminToken mutated Meta WAL: CommittedLSN = %d, want 0", adminLSN)
					}
					// Opening without --backup-url must refuse and leave Meta WAL at LSN 0.
					noBackup := openNodeForClaimTest(t, fsys, dir, nil)
					_, err = noBackup.Lead(t.Context())
					noBackupLSN := noBackup.meta.log.CommittedLSN()
					if cerr := noBackup.Close(t.Context(), false); cerr != nil {
						t.Fatalf("close noBackup: %v", cerr)
					}
					if _, ok := errors.AsType[*backup.DestinationError](err); !ok || !strings.Contains(err.Error(), "start the server with its backup destination first") {
						t.Fatalf("Lead without --backup-url = %v, want open-start *DestinationError", err)
					}
					if noBackupLSN != 0 {
						t.Fatalf("refused Lead without --backup-url mutated Meta WAL: CommittedLSN = %d, want 0", noBackupLSN)
					}
					afterState, err := vfs.ReadFile(fsys, filepath.Join(dir, backup.RecordFile))
					if err != nil || string(afterState) != string(beforeState) {
						t.Fatalf("backup-state mutated by refused start/create-admin-token")
					}
				}

				// Restarting with the destination unreachable must fail and leave Meta WAL at LSN 0.
				down := &claimStopStore{
					Store: mem,
					onGet: func(context.Context, backupfmt.ObjectKey) ([]byte, bool, error) {
						return nil, true, objstore.ErrUnreachable
					},
				}
				nDown := openNodeForClaimTest(t, fsys, dir, &backup.Options{Store: down, URL: "mem://dest", Retention: time.Hour})
				_, err := nDown.Lead(t.Context())
				downLSN := nDown.meta.log.CommittedLSN()
				if cerr := nDown.Close(t.Context(), false); cerr != nil {
					t.Fatalf("close nDown: %v", cerr)
				}
				if _, ok := errors.AsType[*backup.DestinationError](err); !ok || !errors.Is(err, objstore.ErrUnreachable) {
					t.Fatalf("Lead with unreachable destination and no Meta identity = %v, want *DestinationError(ErrUnreachable)", err)
				}
				if downLSN != 0 {
					t.Fatalf("refused Lead with unreachable destination mutated Meta WAL: CommittedLSN = %d, want 0", downLSN)
				}

				// Restarting with the destination succeeds and preserves the claimed identity.
				nOK := openNodeForClaimTest(t, fsys, dir, bo)
				if _, err := nOK.Lead(t.Context()); err != nil {
					_ = nOK.Close(t.Context(), false)
					t.Fatalf("Lead with destination: %v", err)
				}
				if lsn := nOK.meta.log.CommittedLSN(); lsn < 2 {
					_ = nOK.Close(t.Context(), false)
					t.Fatalf("Meta CommittedLSN after successful Lead = %d, want >= 2 (identity + catalog bootstrap)", lsn)
				}
				got, ok := nOK.DatabaseHistory().Get()
				if !ok {
					_ = nOK.Close(t.Context(), false)
					t.Fatal("DatabaseHistory unset after Lead")
				}
				if w, hasWant := wantID.Get(); hasWant && got != w {
					_ = nOK.Close(t.Context(), false)
					t.Fatalf("DatabaseHistory = %s, want %s", got, w)
				}
				if err := nOK.Close(t.Context(), true); err != nil {
					t.Fatalf("close nOK: %v", err)
				}
			})
		})
	}
}

type claimProbeStore struct {
	objstore.Store
	onProbe func()
}

func (s *claimProbeStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	s.onProbe()
	return s.Store.PutExclusive(ctx, key, data)
}

// A start with a destination holds the claim lock and has written nothing. A
// start without one makes no identity then.
func TestNewDatabaseIdentityIsRefusedWhileAClaimHoldsTheDirectory(t *testing.T) {
	dir := t.TempDir()
	fsys := vfs.OS{}
	inProbe, release := make(chan struct{}), make(chan struct{})
	entered := sync.OnceFunc(func() { close(inProbe) })
	var hold sync.Once
	store := &claimProbeStore{Store: objstore.NewMem(), onProbe: func() {
		hold.Do(func() { entered(); <-release })
	}}
	var claimErr error
	claim := testworkers.Start(1, func(int) error {
		defer entered()
		_, claimErr = backup.Claim(t.Context(), backup.ClaimConfig{
			Store: store, URL: "mem://dest", Records: backup.NewRecordStore(backup.NewFileRecord(fsys, dir)),
			FS: fsys, Dir: dir, Clock: clock.Real{}, RequireNoDatabase: true,
		})
		return nil
	})
	<-inProbe
	n := openNodeForClaimTest(t, fsys, dir, nil)
	_, leadErr := n.Lead(t.Context())
	_, hasID := n.DatabaseHistory().Get()
	lsn := n.meta.log.CommittedLSN()
	closeErr := n.Close(t.Context(), false)
	close(release)
	if err := claim.Wait(); err != nil {
		t.Fatal(err)
	}
	if _, ok := errors.AsType[*backup.DirInUseError](leadErr); !ok {
		t.Fatalf("Lead = %v, want *backup.DirInUseError", leadErr)
	}
	if hasID || lsn != 0 {
		t.Fatalf("identity = %v and Meta LSN = %d after the refusal, want none", hasID, lsn)
	}
	if claimErr != nil || closeErr != nil {
		t.Fatalf("claim = %v, close = %v", claimErr, closeErr)
	}
}
