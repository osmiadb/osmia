package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/node/internal/atomicfile"
	"github.com/osmiadb/osmia/internal/node/internal/tokenuse"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func TestCreateAdminTokenMissingDirOrWALCreatesNothing(t *testing.T) {
	clk := clock.Real{}
	t.Run("missing data dir", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "missing")
		if _, err := CreateAdminToken(t.Context(), vfs.OS{}, dir, clk); err == nil {
			t.Fatal("CreateAdminToken succeeded on missing data dir")
		}
		if _, err := (vfs.OS{}).Stat(dir); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("expected missing data dir not to be created, stat err = %v", err)
		}
	})
	t.Run("data dir is a file", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "notadir")
		if err := vfsWriteFile(vfs.OS{}, file, []byte("x")); err != nil {
			t.Fatal(err)
		}
		if _, err := CreateAdminToken(t.Context(), vfs.OS{}, file, clk); err == nil {
			t.Fatal("CreateAdminToken succeeded when data dir is a file")
		}
	})
	t.Run("missing wal dir", func(t *testing.T) {
		dir := t.TempDir()
		if _, err := CreateAdminToken(t.Context(), vfs.OS{}, dir, clk); err == nil {
			t.Fatal("CreateAdminToken succeeded on missing wal dir")
		}
		entries, err := (vfs.OS{}).List(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("expected no files or dirs created, got %v", entries)
		}
	})
	t.Run("wal path is a file", func(t *testing.T) {
		dir := t.TempDir()
		if err := vfsWriteFile(vfs.OS{}, filepath.Join(dir, WALDir), []byte("x")); err != nil {
			t.Fatal(err)
		}
		if _, err := CreateAdminToken(t.Context(), vfs.OS{}, dir, clk); err == nil {
			t.Fatal("CreateAdminToken succeeded when wal is a file")
		}
	})
}

func vfsWriteFile(fsys vfs.FS, path string, data []byte) error {
	f, err := fsys.Create(path)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	return errors.Join(werr, f.Sync(), f.Close())
}

func readAdminTokenRecord(t *testing.T, fsys vfs.FS, dir string, clk clock.Clock) (ids.ObjectID, catalog.TokenRecord, bool) {
	t.Helper()
	h, _, _ := testHalter()
	ex := backgroundtest.New(t, clk)
	n, err := Open(Options{FS: fsys, Dir: dir, Clock: clk, Stop: h.Stop, Executor: ex, AuthEnabled: true})
	if err != nil {
		t.Fatalf("open node: %v", err)
	}
	mv, err := n.meta.machine.Views().View()
	if err != nil {
		_ = n.Close(t.Context(), false)
		t.Fatalf("meta view: %v", err)
	}
	var (
		foundID  ids.ObjectID
		foundRec catalog.TokenRecord
		found    bool
	)
	tspan := catalog.TokenSpan()
	serr := mv.Scan(tspan.Start, tspan.End, func(key, value []byte) error {
		id, err := catalog.DecodeTokenKey(key)
		if err != nil {
			return err
		}
		rec, err := catalog.DecodeTokenRecord(value)
		if err != nil {
			return err
		}
		if rec.Name.IsReservedAdmin() {
			foundID, foundRec, found = id, rec, true
		}
		return nil
	})
	cerr := errors.Join(mv.Close(), n.Close(t.Context(), false))
	if err := errors.Join(serr, cerr); err != nil {
		t.Fatal(err)
	}
	return foundID, foundRec, found
}

func TestCreateAdminTokenFailsWhenServerHoldsLock(t *testing.T) {
	h, _, _ := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	clk := clock.Real{}
	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clk, Stop: h.Stop, AuthEnabled: true}))
	if err != nil {
		t.Fatalf("open node: %v", err)
	}
	defer func() {
		if err := n.Close(t.Context(), true); err != nil {
			t.Errorf("close node: %v", err)
		}
	}()
	if _, err := CreateAdminToken(t.Context(), vfs.OS{}, dir, clk); err == nil {
		t.Fatal("CreateAdminToken succeeded while server held LOCK")
	}
	tmpPath := filepath.Join(dir, AdminTokenFileName+".tmp")
	if _, err := (vfs.OS{}).Stat(tmpPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected no temp file when locked, stat err = %v", err)
	}
}

func TestCreateAdminTokenFaultedTempFileLeavesCatalogUntouched(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failStage string
	}{
		{name: "create fails", failStage: "create"},
		{name: "write fails", failStage: "write"},
		{name: "sync fails", failStage: "sync"},
		{name: "close fails", failStage: "close"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := vfs.NewMem()
			dir := "data"
			clk := clock.NewVirtual(clock.Real{})
			h, _, _ := testHalter()
			ex := backgroundtest.New(t, clk)
			n, err := Open(Options{FS: mem, Dir: dir, Clock: clk, Stop: h.Stop, Executor: ex, AuthEnabled: true})
			if err != nil {
				t.Fatalf("open initial node: %v", err)
			}
			if _, err := n.Lead(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := n.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
				t.Fatal(err)
			}
			if err := n.Close(t.Context(), true); err != nil {
				t.Fatal(err)
			}
			tokenPath := filepath.Join(dir, AdminTokenFileName)
			tmpPath := tokenPath + ".tmp"
			origRaw, err := vfs.ReadFile(mem, tokenPath)
			if err != nil {
				t.Fatal(err)
			}
			origID, origRec, ok := readAdminTokenRecord(t, mem, dir, clk)
			if !ok {
				t.Fatal("expected initial admin record")
			}

			injected := errors.New("injected " + tc.failStage + " failure")
			var hit atomic.Bool
			hooked := &vfstest.HookFS{
				Base: mem,
				OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
					if name != tmpPath {
						return base.Create(name)
					}
					if tc.failStage == "create" {
						hit.Store(true)
						return nil, injected
					}
					f, err := base.Create(name)
					if err != nil {
						return nil, err
					}
					return &vfstest.HookFile{
						Base: f,
						OnWrite: func(bf vfs.File, p []byte) (int, error) {
							if tc.failStage == "write" {
								hit.Store(true)
								return 0, injected
							}
							return bf.Write(p)
						},
						OnSync: func(bf vfs.File) error {
							if tc.failStage == "sync" {
								hit.Store(true)
								return injected
							}
							return bf.Sync()
						},
						OnClose: func(bf vfs.File) error {
							if tc.failStage == "close" {
								hit.Store(true)
								_ = bf.Close()
								return injected
							}
							return bf.Close()
						},
					}, nil
				},
			}
			_, err = CreateAdminToken(t.Context(), hooked, dir, clk)
			if !errors.Is(err, injected) {
				t.Fatalf("CreateAdminToken error = %v, want %v", err, injected)
			}
			if !hit.Load() {
				t.Fatalf("fault hook %s was never triggered", tc.failStage)
			}
			if _, serr := mem.Stat(tmpPath); !errors.Is(serr, fs.ErrNotExist) {
				t.Fatalf("stale temp file %s remained: %v", tmpPath, serr)
			}
			afterRaw, err := vfs.ReadFile(mem, tokenPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(afterRaw, origRaw) {
				t.Fatal("existing admin-token file changed after temp failure")
			}
			afterID, afterRec, ok := readAdminTokenRecord(t, mem, dir, clk)
			if !ok {
				t.Fatal("admin record vanished after temp failure")
			}
			if afterID != origID || afterRec.Digest != origRec.Digest || afterRec.Generation != origRec.Generation {
				t.Fatalf("admin record mutated after temp failure: got (id=%d, gen=%d, sameDigest=%t), want (id=%d, gen=%d, true)",
					afterID, afterRec.Generation, afterRec.Digest == origRec.Digest, origID, origRec.Generation)
			}
		})
	}
}

func TestCreateAdminTokenRotatesIDPrunesUsageAndPreservesOtherTokens(t *testing.T) {
	mem := vfs.NewMem()
	dir := "data"
	clk := clock.NewVirtual(clock.Real{})
	h, _, _ := testHalter()
	ex := backgroundtest.New(t, clk)
	n, err := Open(Options{FS: mem, Dir: dir, Clock: clk, Stop: h.Stop, Executor: ex, AuthEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := n.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
		t.Fatal(err)
	}
	_, otherHex, err := fencetoken.GenerateStaticToken(strings.NewReader("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	if err := runSQL(t, lead, "CREATE TOKEN other WITH (role = 'read_all', sha256 = '"+otherHex+"')"); err != nil {
		t.Fatal(err)
	}
	oldAdminID := findTokenIDByName(t, n, "admin")
	otherID := findTokenIDByName(t, n, "other")
	usedAt := clk.Now().UTC().Truncate(time.Microsecond)
	if err := n.notifyMetaCatalog(n.meta); err != nil {
		t.Fatal(err)
	}
	n.RecordTokenUse(oldAdminID, usedAt)
	n.RecordTokenUse(otherID, usedAt)
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatal(err)
	}

	tokenPath := filepath.Join(dir, AdminTokenFileName)
	oldRaw, err := vfs.ReadFile(mem, tokenPath)
	if err != nil {
		t.Fatal(err)
	}

	var renamedTmpBeforeClose atomic.Bool
	var committedTmp bool
	lockPath := filepath.Join(dir, WALDir, "LOCK")
	hooked := &vfstest.HookFS{
		Base: mem,
		OnRename: func(base vfs.FS, oldname, newname string) error {
			if oldname == tokenPath+".tmp" && newname == tokenPath {
				lock, err := base.Lock(lockPath)
				if err != nil {
					renamedTmpBeforeClose.Store(true)
				} else if cerr := lock.Close(); cerr != nil {
					return cerr
				}
				committedTmp = true
			}
			return base.Rename(oldname, newname)
		},
	}

	gotPath, err := CreateAdminToken(t.Context(), hooked, dir, clk)
	if err != nil {
		t.Fatalf("CreateAdminToken: %v", err)
	}
	if gotPath != tokenPath {
		t.Fatalf("CreateAdminToken path = %q, want %q", gotPath, tokenPath)
	}
	if !committedTmp || renamedTmpBeforeClose.Load() {
		t.Fatalf("unexpected temp/rename order: committed=%t earlyRename=%t", committedTmp, renamedTmpBeforeClose.Load())
	}
	if _, err := mem.Stat(tokenPath + ".tmp"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected temp file removed after rename, err = %v", err)
	}
	newRaw, err := vfs.ReadFile(mem, tokenPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(newRaw, oldRaw) {
		t.Fatal("CreateAdminToken kept the old admin token")
	}
	newDigest, err := fencetoken.ParseStaticToken(string(newRaw))
	if err != nil {
		t.Fatalf("new admin token is not canonical: %v", err)
	}
	newID, newRec, ok := readAdminTokenRecord(t, mem, dir, clk)
	if !ok {
		t.Fatal("missing rotated admin record")
	}
	if newID == oldAdminID {
		t.Fatalf("rotated admin reused old token_id %d", oldAdminID)
	}
	if newRec.Generation != authz.TokenGeneration(1) {
		t.Fatalf("rotated admin generation = %d, want 1", newRec.Generation)
	}
	if newRec.Digest != authz.NewTokenDigest(newDigest.Sum()) {
		t.Fatal("rotated admin digest does not match written token file")
	}
	if newRec.ExpiresAt.IsSome() {
		t.Fatalf("rotated admin unexpectedly has expires_at %v", newRec.ExpiresAt)
	}

	// Verify retired admin token_id was pruned from token-usage while other stayed.
	tu, err := tokenuse.Open(mem, dir, clk, false)
	if err != nil {
		t.Fatalf("open tokenuse: %v", err)
	}
	if _, found := tu.LastUsed(oldAdminID); found {
		t.Fatalf("retired admin token_id %d still present in token-usage", oldAdminID)
	}
	if gotAt, found := tu.LastUsed(otherID); !found || !gotAt.Equal(usedAt) {
		t.Fatalf("other token_id %d last_used_at = (%v, %t), want (%v, true)", otherID, gotAt, found, usedAt)
	}
	if err := tu.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify old digest was deleted from 0x11 and new token works after reopen.
	oldSum := sha256.Sum256(oldRaw)
	h2, _, _ := testHalter()
	ex2 := backgroundtest.New(t, clk)
	n2, err := Open(Options{FS: mem, Dir: dir, Clock: clk, Stop: h2.Stop, Executor: ex2, AuthEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	n2Closed := false
	defer func() {
		if !n2Closed {
			if err := n2.Close(t.Context(), false); err != nil {
				t.Errorf("close reopened node: %v", err)
			}
		}
	}()
	if _, err := n2.Lead(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := n2.notifyMetaCatalog(n2.meta); err != nil {
		t.Fatal(err)
	}
	snap, ok := n2.AuthSnapshot()
	if !ok {
		t.Fatal("missing auth snapshot after reopen")
	}
	if _, found := snap.LookupTokenByDigest(authz.NewTokenDigest(oldSum)); found {
		t.Fatal("old admin digest remained in catalog after rotation")
	}
	if tok, found := snap.LookupTokenByDigest(authz.NewTokenDigest(newDigest.Sum())); !found || tok.ID != newID {
		t.Fatalf("new admin digest lookup = (%+v, %t), want ID %d", tok, found, newID)
	}
	mv, err := n2.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	_, hasOldHash, herr := mv.Get(catalog.TokenHashKey(authz.NewTokenDigest(oldSum)))
	cerr := mv.Close()
	if herr != nil || cerr != nil {
		t.Fatalf("check old hash key: (%v, %v)", herr, cerr)
	}
	if hasOldHash {
		t.Fatal("old 0x11 hash record was not deleted")
	}

	// Dropping admin and running CreateAdminToken recreates it cleanly.
	n2Closed = true
	if err := n2.Close(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	// Replace old node close defer by reopening directly with a drop.
	h3, _, _ := testHalter()
	ex3 := backgroundtest.New(t, clk)
	n3, err := Open(Options{FS: mem, Dir: dir, Clock: clk, Stop: h3.Stop, Executor: ex3, AuthEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	lead3, err := n3.Lead(t.Context())
	if err != nil {
		_ = n3.Close(t.Context(), false)
		t.Fatal(err)
	}
	if err := runSQL(t, lead3, "DROP TOKEN admin"); err == nil {
		// Expected INVALID_STATE because admin is the last unscoped admin; grant admin to other first.
		_ = n3.Close(t.Context(), false)
		t.Fatal("DROP last admin unexpectedly succeeded")
	}
	if err := runSQL(t, lead3, "CREATE ROLE backup_admin", "GRANT admin TO backup_admin", "ALTER TOKEN other SET (role = 'backup_admin')", "DROP TOKEN admin"); err != nil {
		_ = n3.Close(t.Context(), false)
		t.Fatal(err)
	}
	if err := n3.Close(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateAdminToken(t.Context(), mem, dir, clk); err != nil {
		t.Fatalf("CreateAdminToken after DROP TOKEN admin: %v", err)
	}
	recreatedID, recreatedRec, ok := readAdminTokenRecord(t, mem, dir, clk)
	if !ok || recreatedID <= newID || recreatedRec.Generation != authz.TokenGeneration(1) {
		t.Fatalf("recreated admin = (id=%d, gen=%d, ok=%t), want id>%d gen=1 ok=true", recreatedID, recreatedRec.Generation, ok, newID)
	}

	const replacedMsg = "the admin token was replaced, and the old token no longer works; run osmia create-admin-token again"
	for _, tc := range []struct {
		name      string
		failStage string
		wantNoTmp bool
	}{
		{name: "rename fails", failStage: "rename", wantNoTmp: true},
		{name: "open dir fails", failStage: "opendir"},
		{name: "dir sync fails", failStage: "dirsync"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subMem := vfs.NewMem()
			subDir := "data"
			subTok := filepath.Join(subDir, AdminTokenFileName)
			initAdminNode(t, subMem, subDir, clk)
			injected := errors.New("injected " + tc.failStage + " failure")
			var hit atomic.Bool
			var renamed atomic.Bool
			hook := &vfstest.HookFS{
				Base: subMem,
				OnRename: func(base vfs.FS, oldname, newname string) error {
					if oldname == subTok+".tmp" && newname == subTok {
						if tc.failStage == "rename" {
							hit.Store(true)
							return injected
						}
						renamed.Store(true)
					}
					return base.Rename(oldname, newname)
				},
				OnOpenDir: func(base vfs.FS, name string) (vfs.Dir, error) {
					if name == subDir && renamed.Load() {
						if tc.failStage == "opendir" {
							hit.Store(true)
							return nil, injected
						}
						d, err := base.OpenDir(name)
						if err != nil {
							return nil, err
						}
						if tc.failStage == "dirsync" {
							return &vfstest.HookDir{
								Base: d,
								OnSync: func(vfs.Dir) error {
									hit.Store(true)
									return injected
								},
							}, nil
						}
						return d, nil
					}
					return base.OpenDir(name)
				},
			}
			_, err := CreateAdminToken(t.Context(), hook, subDir, clk)
			if !errors.Is(err, injected) {
				t.Fatalf("CreateAdminToken %s error = %v, want %v", tc.failStage, err, injected)
			}
			if !strings.Contains(err.Error(), replacedMsg) {
				t.Fatalf("CreateAdminToken %s error = %q, want post-commit guidance %q", tc.failStage, err.Error(), replacedMsg)
			}
			if !hit.Load() {
				t.Fatalf("fault hook %s was never triggered", tc.failStage)
			}
			if tc.wantNoTmp {
				if _, serr := subMem.Stat(subTok + ".tmp"); !errors.Is(serr, fs.ErrNotExist) {
					t.Fatalf("temp file remained after %s failure: %v", tc.failStage, serr)
				}
			}
		})
	}
}

func initAdminNode(t *testing.T, fsys vfs.FS, dir string, clk clock.Clock) {
	t.Helper()
	h, _, _ := testHalter()
	ex := backgroundtest.New(t, clk)
	n, err := Open(Options{FS: fsys, Dir: dir, Clock: clk, Stop: h.Stop, Executor: ex, AuthEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.Lead(t.Context()); err != nil {
		_ = n.Close(t.Context(), false)
		t.Fatal(err)
	}
	if err := n.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
		_ = n.Close(t.Context(), false)
		t.Fatal(err)
	}
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatal(err)
	}
}

func TestCreateAdminTokenUsesSteppedExecutor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		dir := "data"
		clk := clock.NewVirtual(clock.Real{})
		h, _, _ := testHalter()
		ex := backgroundtest.New(t, clk)
		n, err := Open(Options{FS: mem, Dir: dir, Clock: clk, Stop: h.Stop, Executor: ex, AuthEnabled: true})
		if err != nil {
			t.Fatal(err)
		}
		lead, err := n.Lead(t.Context())
		if err != nil {
			_ = n.Close(t.Context(), false)
			t.Fatal(err)
		}
		if err := n.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
			_ = n.Close(t.Context(), false)
			t.Fatal(err)
		}
		if err := runSQL(t, lead, "CREATE STREAM ev (kind STRING) WITH (max_age = '10 seconds')"); err != nil {
			_ = n.Close(t.Context(), false)
			t.Fatal(err)
		}
		execSQLTenant(t, lead, "", "EMIT INTO ev (kind) VALUES ('expiring')")
		streamID := findStreamIDByName(t, n, "ev")
		if err := n.Close(t.Context(), true); err != nil {
			t.Fatal(err)
		}
		if _, err := clk.Advance(11 * time.Second); err != nil {
			t.Fatal(err)
		}

		tmpPath := filepath.Join(dir, AdminTokenFileName+".tmp")
		var waited atomic.Bool
		hooked := &vfstest.HookFS{
			Base: mem,
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Create(name)
				if err != nil || name != tmpPath {
					return f, err
				}
				return &vfstest.HookFile{
					Base: f,
					OnSync: func(bf vfs.File) error {
						if err := bf.Sync(); err != nil {
							return err
						}
						waited.Store(true)
						synctest.Wait()
						return nil
					},
				}, nil
			},
		}
		if _, err := CreateAdminToken(t.Context(), hooked, dir, clk); err != nil {
			t.Fatalf("CreateAdminToken: %v", err)
		}
		if !waited.Load() {
			t.Fatal("temp sync hook never ran")
		}

		h2, _, _ := testHalter()
		ex2 := backgroundtest.New(t, clk)
		n2, err := Open(Options{FS: mem, Dir: dir, Clock: clk, Stop: h2.Stop, Executor: ex2, AuthEnabled: true})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := n2.Close(t.Context(), false); err != nil {
				t.Errorf("close node: %v", err)
			}
		}()
		got := readStream(t, n2.global, streamID)
		if got.stats.VisibleCount != 1 {
			t.Fatalf("due expired event VisibleCount = %d after CreateAdminToken, want 1 (background work ran)", got.stats.VisibleCount)
		}
	})
}

func findStreamIDByName(t *testing.T, n *Node, name string) catalog.ObjectID {
	t.Helper()
	mv, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := mv.Close(); err != nil {
			t.Error(err)
		}
	}()
	raw, ok, err := mv.Get(catalog.NameKey(catalog.PublicID, name))
	if err != nil || !ok {
		t.Fatalf("lookup stream %q: (%t, %v)", name, ok, err)
	}
	target, err := catalog.DecodeNameTarget(raw)
	if err != nil {
		t.Fatal(err)
	}
	return target.ID
}

func TestCreateAdminTokenCloseErrorWrapsAndSkipsRename(t *testing.T) {
	mem := vfs.NewMem()
	dir := "data"
	clk := clock.NewVirtual(clock.Real{})
	initAdminNode(t, mem, dir, clk)
	tokenPath := filepath.Join(dir, AdminTokenFileName)
	origRaw, err := vfs.ReadFile(mem, tokenPath)
	if err != nil {
		t.Fatal(err)
	}

	const replacedMsg = "the admin token was replaced, and the old token no longer works; run osmia create-admin-token again"
	injected := errors.New("injected token-usage close write failure")
	tokenUseTmp := filepath.Join(dir, tokenuse.FileName+".tmp")
	var hit atomic.Bool
	var renamed atomic.Bool
	hooked := &vfstest.HookFS{
		Base: mem,
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			if name == tokenUseTmp {
				hit.Store(true)
				return nil, injected
			}
			return base.Create(name)
		},
		OnRename: func(base vfs.FS, oldname, newname string) error {
			if oldname == tokenPath+".tmp" && newname == tokenPath {
				renamed.Store(true)
			}
			return base.Rename(oldname, newname)
		},
	}

	_, err = CreateAdminToken(t.Context(), hooked, dir, clk)
	if !errors.Is(err, injected) {
		t.Fatalf("CreateAdminToken error = %v, want %v", err, injected)
	}
	if !strings.Contains(err.Error(), replacedMsg) {
		t.Fatalf("CreateAdminToken error = %q, want post-commit guidance %q", err.Error(), replacedMsg)
	}
	if !hit.Load() {
		t.Fatal("close write failure hook was never triggered")
	}
	if renamed.Load() {
		t.Fatal("admin-token.tmp was renamed despite closeAll(true) error")
	}
	if _, serr := mem.Stat(tokenPath + ".tmp"); !errors.Is(serr, fs.ErrNotExist) {
		t.Fatalf("temp file remained after close error: %v", serr)
	}
	afterRaw, err := vfs.ReadFile(mem, tokenPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(afterRaw, origRaw) {
		t.Fatal("admin-token changed despite closeAll(true) error")
	}
}

func TestCreateAdminTokenCommitFaultRemovesTemp(t *testing.T) {
	mem := vfs.NewMem()
	dir := "data"
	clk := clock.NewVirtual(clock.Real{})
	initAdminNode(t, mem, dir, clk)
	tokenPath := filepath.Join(dir, AdminTokenFileName)
	tmpPath := tokenPath + ".tmp"
	origRaw, err := vfs.ReadFile(mem, tokenPath)
	if err != nil {
		t.Fatal(err)
	}

	const replacedMsg = "the admin token was replaced, and the old token no longer works; run osmia create-admin-token again"
	walPrefix := filepath.ToSlash(filepath.Join(dir, WALDir)) + "/"
	injected := errors.New("injected WAL sync failure")
	var (
		tmpSynced atomic.Bool
		hit       atomic.Bool
	)
	hooked := &vfstest.HookFS{
		Base: mem,
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Create(name)
			if err != nil || name != tmpPath {
				return f, err
			}
			return &vfstest.HookFile{
				Base: f,
				OnSync: func(bf vfs.File) error {
					if err := bf.Sync(); err != nil {
						return err
					}
					tmpSynced.Store(true)
					return nil
				},
			}, nil
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.OpenReadWrite(name)
			if err != nil || !strings.HasPrefix(filepath.ToSlash(name), walPrefix) {
				return f, err
			}
			return &vfstest.HookFile{
				Base: f,
				OnSync: func(bf vfs.File) error {
					if tmpSynced.Load() {
						hit.Store(true)
						return injected
					}
					return bf.Sync()
				},
			}, nil
		},
	}

	_, err = CreateAdminToken(t.Context(), hooked, dir, clk)
	if err == nil {
		t.Fatal("CreateAdminToken succeeded despite WAL sync failure")
	}
	if !hit.Load() {
		t.Fatal("WAL sync fault hook was never triggered")
	}
	if !errors.Is(err, injected) {
		t.Fatalf("CreateAdminToken error = %v, want %v", err, injected)
	}
	if strings.Contains(err.Error(), replacedMsg) {
		t.Fatalf("pre-commit WAL sync error falsely reported replacement: %q", err.Error())
	}
	if _, serr := mem.Stat(tmpPath); !errors.Is(serr, fs.ErrNotExist) {
		t.Fatalf("temp file %s remained after commit error: %v", tmpPath, serr)
	}
	afterRaw, err := vfs.ReadFile(mem, tokenPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(afterRaw, origRaw) {
		t.Fatal("admin-token changed after commit error")
	}
}

type pauseMetaApplyLog struct {
	journal.Log
	armed       atomic.Bool
	enteredOnce sync.Once
	entered     chan struct{}
	releaseOnce sync.Once
	release     chan struct{}
}

func newPauseMetaApplyLog(base journal.Log) *pauseMetaApplyLog {
	return &pauseMetaApplyLog{
		Log:     base,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (l *pauseMetaApplyLog) open() {
	l.releaseOnce.Do(func() { close(l.release) })
}

func (l *pauseMetaApplyLog) Run(ctx context.Context, sm journal.StateMachine) error {
	return l.Log.Run(ctx, pauseMetaApplySM{StateMachine: sm, log: l})
}

type pauseMetaApplySM struct {
	journal.StateMachine
	log *pauseMetaApplyLog
}

func (m pauseMetaApplySM) Apply(ticket logentry.Ticket, data []byte) error {
	if m.log.armed.Load() {
		m.log.enteredOnce.Do(func() { close(m.log.entered) })
		<-m.log.release
	}
	return m.StateMachine.Apply(ticket, data)
}

func TestFinishAdminTokenRotationWrapsPostCommitErrors(t *testing.T) {
	const replacedMsg = "the admin token was replaced, and the old token no longer works; run osmia create-admin-token again"
	injected := errors.New("injected fatal node failure")
	for _, tc := range []struct {
		name    string
		wantErr error
		trigger func(cancel context.CancelFunc, n *Node)
	}{
		{
			name:    "canceled_ctx_during_apply_wait",
			wantErr: context.Canceled,
			trigger: func(cancel context.CancelFunc, _ *Node) { cancel() },
		},
		{
			name:    "node_failure_during_apply_wait",
			wantErr: injected,
			trigger: func(_ context.CancelFunc, n *Node) { n.recordFailure(injected) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := vfs.NewMem()
			dir := "data"
			clk := clock.NewVirtual(clock.Real{})
			initAdminNode(t, mem, dir, clk)
			tokenPath := filepath.Join(dir, AdminTokenFileName)
			tmpPath := tokenPath + ".tmp"
			origRaw, err := vfs.ReadFile(mem, tokenPath)
			if err != nil {
				t.Fatal(err)
			}

			h, _, _ := testHalter()
			ex := background.New(background.Options{Clock: clk, Stepped: true})
			cl, err := commitlog.Open(mem, filepath.Join(dir, WALDir), commitlog.Options{
				Clock:    clk,
				Executor: ex,
				Gate:     gate.New(gate.Config{}),
			})
			if err != nil {
				_ = ex.Close()
				t.Fatalf("commitlog.Open: %v", err)
			}
			logs := make(map[ids.ShardID]journal.Log, len(AllShardIDs()))
			var pause *pauseMetaApplyLog
			for _, id := range AllShardIDs() {
				l, err := cl.Shard(id)
				if err != nil {
					_ = cl.Close()
					_ = ex.Close()
					t.Fatalf("cl.Shard(%q): %v", id, err)
				}
				if id == shardmap.MetaID {
					pause = newPauseMetaApplyLog(l)
					logs[id] = pause
					continue
				}
				logs[id] = l
			}
			n, err := Open(Options{
				FS:          mem,
				Dir:         dir,
				Clock:       clk,
				Stop:        h.Stop,
				Executor:    ex,
				Journals:    logs,
				AuthEnabled: true,
			})
			if err != nil {
				_ = cl.Close()
				_ = ex.Close()
				t.Fatalf("Open: %v", err)
			}
			defer pause.open()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			closeAll := func(checkpoint bool) error {
				pause.open()
				return errors.Join(n.Close(context.WithoutCancel(ctx), checkpoint), cl.Close(), ex.Close())
			}
			removeTemp := func(cause error) error {
				if rerr := mem.Remove(tmpPath); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
					return errors.Join(cause, fmt.Errorf("remove temp file %s: %w", tmpPath, rerr))
				}
				return cause
			}

			if _, err := n.Lead(t.Context()); err != nil {
				_ = closeAll(false)
				t.Fatal(err)
			}
			raw, _, err := fencetoken.GenerateStaticToken(rand.Reader)
			if err != nil {
				_ = closeAll(false)
				t.Fatal(err)
			}
			if err := atomicfile.WriteTemp(mem, tokenPath, []byte(raw)); err != nil {
				_ = closeAll(false)
				t.Fatal(err)
			}
			digest := authz.NewTokenDigest(sha256.Sum256([]byte(raw)))
			pause.armed.Store(true)
			lsn, err := n.commitAdminToken(t.Context(), digest, clk.Now(), adminForceRotate, nil)
			if err != nil {
				_ = closeAll(false)
				t.Fatalf("commitAdminToken: %v", err)
			}
			<-pause.entered

			tc.trigger(cancel, n)
			err = n.finishAdminTokenRotation(ctx, mem, dir, tokenPath, lsn, closeAll, removeTemp)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("finishAdminTokenRotation error = %v, want %v", err, tc.wantErr)
			}
			if !strings.Contains(err.Error(), replacedMsg) {
				t.Fatalf("finishAdminTokenRotation error = %q, want post-commit guidance %q", err.Error(), replacedMsg)
			}
			if _, serr := mem.Stat(tmpPath); !errors.Is(serr, fs.ErrNotExist) {
				t.Fatalf("temp file %s remained after post-commit error: %v", tmpPath, serr)
			}
			afterRaw, err := vfs.ReadFile(mem, tokenPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(afterRaw, origRaw) {
				t.Fatal("admin-token changed after post-commit error")
			}
		})
	}
}
