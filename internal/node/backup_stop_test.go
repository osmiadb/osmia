package node

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/node/internal/tokenuse"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
)

// requestStore runs onRequest before each request of the Store.
type requestStore struct {
	objstore.Store
	onRequest func()
}

func (s *requestStore) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	s.onRequest()
	return s.Store.Get(ctx, key)
}

func (s *requestStore) GetRange(ctx context.Context, key backupfmt.ObjectKey, offset, n int64) ([]byte, error) {
	s.onRequest()
	return s.Store.GetRange(ctx, key, offset, n)
}

func (s *requestStore) ListPage(ctx context.Context, prefix string, cursor opt.Val[objstore.PageCursor], maxKeys int) (objstore.ListPageResult, error) {
	s.onRequest()
	return s.Store.ListPage(ctx, prefix, cursor, maxKeys)
}

func (s *requestStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	s.onRequest()
	return s.Store.List(ctx, prefix)
}

func (s *requestStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	s.onRequest()
	return s.Store.PutExclusive(ctx, key, data)
}

func (s *requestStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	s.onRequest()
	return s.Store.PutExclusiveOnce(ctx, key, data)
}

func (s *requestStore) Put(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	s.onRequest()
	return s.Store.Put(ctx, key, data)
}

func (s *requestStore) Delete(ctx context.Context, key backupfmt.ObjectKey) error {
	s.onRequest()
	return s.Store.Delete(ctx, key)
}

func (s *requestStore) StartMultipart(ctx context.Context, key backupfmt.ObjectKey, totalSize int64) (objstore.MultipartUpload, error) {
	s.onRequest()
	return s.Store.StartMultipart(ctx, key, totalSize)
}

// openLedBackupNode opens a node on fsys that backs up to store, leads it,
// and commits entries that the node did not send.
func openLedBackupNode(t *testing.T, fsys vfs.FS, store objstore.Store) (*Node, *clock.Virtual) {
	t.Helper()
	vc := clock.NewVirtual(clock.Real{})
	h, _, _ := testHalter()
	n, err := Open(withExecutor(t, Options{
		FS:     fsys,
		Dir:    "/data",
		Clock:  vc,
		Stop:   h.Stop,
		Backup: &backup.Options{Store: store, URL: "mem://stop", Retention: time.Hour},
	}))
	if err != nil {
		t.Fatal(err)
	}
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	// The uptime advances past the last save.
	if _, err := vc.Advance(500 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	execSQLTenant(t, p, "", "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE kv (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
	synctest.Wait()
	return n, vc
}

// The checkpoint and the files of the node are on the disk before the node
// asks the destination for the last send.
func TestCloseSavesTheNodeBeforeTheLastSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		store := &requestStore{Store: objstore.NewMem(), onRequest: func() {}}
		n, vc := openLedBackupNode(t, fsys, store)

		const token ids.ObjectID = 7
		n.tokenUsage.RecordTokenUse(token, vc.WallNow().Time())
		meta := n.meta
		if cp, err := meta.machine.CheckpointLSN(); err != nil || cp >= meta.log.CommittedLSN() {
			t.Fatalf("checkpoint LSN = %d, %v before Close, want less than %d", cp, err, meta.log.CommittedLSN())
		}
		committed := meta.log.CommittedLSN()
		up := n.uptime.Now()

		requests := 0
		store.onRequest = func() {
			if requests++; requests > 1 {
				return
			}
			if cp, err := meta.machine.CheckpointLSN(); err != nil || cp < committed {
				t.Errorf("checkpoint LSN = %d, %v at the last send, want %d", cp, err, committed)
			}
			data, err := vfs.ReadFile(fsys, filepath.Join("/data", uptime.FileName))
			if err != nil {
				t.Errorf("read the uptime file: %v", err)
			} else if st, err := uptime.Decode(data); err != nil || st.Uptime != up {
				t.Errorf("saved uptime = %s, %v at the last send, want %s", st.Uptime, err, up)
			}
			data, err = vfs.ReadFile(fsys, filepath.Join("/data", tokenuse.FileName))
			if err != nil {
				t.Errorf("read the token usage file: %v", err)
			} else if _, entries, err := tokenuse.Decode(data); err != nil || !slices.ContainsFunc(entries, func(e tokenuse.Entry) bool { return e.TokenID == token }) {
				t.Errorf("saved token usage = %v, %v at the last send, want the token %d", entries, err, token)
			}
		}
		if err := n.Close(t.Context(), true); err != nil {
			t.Fatal(err)
		}
		if requests == 0 {
			t.Fatal("Close made no request to the destination")
		}
	})
}

// A node that makes no checkpoint, as after a stop that the server decides
// itself, sends nothing.
func TestCloseWithoutACheckpointSendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &requestStore{Store: objstore.NewMem(), onRequest: func() {}}
		n, _ := openLedBackupNode(t, vfs.NewMem(), store)
		requests := 0
		store.onRequest = func() { requests++ }
		if err := n.Close(t.Context(), false); err != nil {
			t.Fatal(err)
		}
		if requests != 0 {
			t.Errorf("Close made %d requests to the destination, want 0", requests)
		}
	})
}
