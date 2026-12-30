package backup

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/internal/newdir"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

type claimHookStore struct {
	objstore.Store
	onGet      func(ctx context.Context, key backupfmt.ObjectKey) ([]byte, bool, error)
	onListPage func(ctx context.Context, prefix string, cursor opt.Val[objstore.PageCursor], maxKeys int) (objstore.ListPageResult, bool, error)
	onPutOnce  func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error)
	onPutExcl  func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error)

	mu           sync.Mutex
	putOnceCalls int
	putOnceItems []backupfmt.ItemID
	listPrefixes []string
	createdKeys  []backupfmt.ObjectKey
}

func (s *claimHookStore) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if s.onGet != nil {
		if data, handled, err := s.onGet(ctx, key); handled {
			return data, err
		}
	}
	return s.Store.Get(ctx, key)
}

func (s *claimHookStore) ListPage(ctx context.Context, prefix string, cursor opt.Val[objstore.PageCursor], maxKeys int) (objstore.ListPageResult, error) {
	s.mu.Lock()
	s.listPrefixes = append(s.listPrefixes, prefix)
	s.mu.Unlock()
	if s.onListPage != nil {
		if res, handled, err := s.onListPage(ctx, prefix, cursor, maxKeys); handled {
			return res, err
		}
	}
	return s.Store.ListPage(ctx, prefix, cursor, maxKeys)
}

func (s *claimHookStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	s.mu.Lock()
	s.putOnceCalls++
	if key == backupfmt.FirstItemKey() {
		if _, payload, err := backupfmt.DecodeEnvelope(data); err == nil {
			if it, derr := backupfmt.DecodeLogItem(payload); derr == nil {
				s.putOnceItems = append(s.putOnceItems, it.ItemID())
			}
		}
	}
	s.mu.Unlock()
	if s.onPutOnce != nil {
		if handled, err := s.onPutOnce(ctx, key, data); handled {
			return err
		}
	}
	err := s.Store.PutExclusiveOnce(ctx, key, data)
	if err == nil {
		s.mu.Lock()
		s.createdKeys = append(s.createdKeys, key)
		s.mu.Unlock()
	}
	return err
}

func (s *claimHookStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if s.onPutExcl != nil {
		if handled, err := s.onPutExcl(ctx, key, data); handled {
			return err
		}
	}
	return s.Store.PutExclusive(ctx, key, data)
}

type overwriteStore struct {
	objstore.Store
}

func (s *overwriteStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return s.Put(ctx, key, data)
}

func (s *overwriteStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return s.Put(ctx, key, data)
}

func newClaimRecords(fsys vfs.FS, dir string) *RecordStore {
	return NewRecordStore(NewFileRecord(fsys, dir))
}

func assertDirNames(t *testing.T, fsys vfs.FS, dir string, want ...string) {
	t.Helper()
	got, err := fsys.List(dir)
	if err != nil {
		t.Fatalf("List(%s): %v", dir, err)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("entries in %s = %v, want %v", dir, got, want)
	}
}

func decodeFirstItem(t *testing.T, store objstore.Reader) backupfmt.StartItem {
	t.Helper()
	raw, err := store.Get(t.Context(), backupfmt.FirstItemKey())
	if err != nil {
		t.Fatalf("Get log/1: %v", err)
	}
	_, payload, err := backupfmt.DecodeEnvelope(raw)
	if err != nil {
		t.Fatalf("DecodeEnvelope log/1: %v", err)
	}
	it, err := backupfmt.DecodeLogItem(payload)
	if err != nil {
		t.Fatalf("DecodeLogItem log/1: %v", err)
	}
	st, ok := it.(backupfmt.StartItem)
	if !ok {
		t.Fatalf("log/1 = %T, want StartItem", it)
	}
	return st
}

func TestVerifyUnused(t *testing.T) {
	t.Run("unreachable_refuses_and_leaves_dir_empty", func(t *testing.T) {
		mem := objstore.NewMem()
		down := &claimHookStore{
			Store: mem,
			onGet: func(_ context.Context, key backupfmt.ObjectKey) ([]byte, bool, error) {
				if key == backupfmt.FirstItemKey() {
					return nil, true, objstore.ErrUnreachable
				}
				return nil, false, nil
			},
		}
		dir := t.TempDir()
		_, err := Claim(t.Context(), ClaimConfig{
			Store: down, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if !errors.Is(err, objstore.ErrUnreachable) {
			t.Fatalf("Claim on unreachable destination = %v, want ErrUnreachable", err)
		}
		assertDirNames(t, vfs.OS{}, dir)
		if _, err := mem.Get(t.Context(), backupfmt.CreateCheckKey()); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("create-check written on unreachable step 1: %v", err)
		}
	})

	t.Run("foreign_log_refuses_with_id_and_restore_hint_keeping_lost_found", func(t *testing.T) {
		mem := objstore.NewMem()
		const name = `file dir="/srv/osmia backup"`
		ownerDir := t.TempDir()
		ownerID, err := Claim(t.Context(), ClaimConfig{
			Store: mem, URL: name, Records: newClaimRecords(vfs.OS{}, ownerDir),
			FS: vfs.OS{}, Dir: ownerDir, Clock: clock.Real{},
		})
		if err != nil {
			t.Fatalf("owner Claim: %v", err)
		}
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "lost+found"), 0o700); err != nil {
			t.Fatal(err)
		}
		_, err = Claim(t.Context(), ClaimConfig{
			Store: mem, URL: name, Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		destErr, ok := errors.AsType[*DestinationError](err)
		if !ok || !strings.Contains(destErr.Error(), ownerID.DatabaseID().String()) || !strings.Contains(destErr.Error(), "osmia restore --from 'file:///srv/osmia%20backup' --data-dir ") || !strings.Contains(destErr.Error(), "osmia takeover --to 'file:///srv/osmia%20backup' --data-dir ") || !strings.Contains(destErr.Error(), "--data-dir '"+dir+"'") || !strings.Contains(destErr.Error(), "--backup-url") {
			t.Fatalf("foreign Claim = %v, want *DestinationError with DB ID %s, osmia restore, and --backup-url", err, ownerID.DatabaseID())
		}
		assertDirNames(t, vfs.OS{}, dir, "lost+found")
	})

	t.Run("old_format_marker_refuses_with_id_and_backup_url_without_restore_hint", func(t *testing.T) {
		mem := objstore.NewMem()
		ownerDir := t.TempDir()
		ownerID, err := Claim(t.Context(), ClaimConfig{
			Store: objstore.NewMem(), URL: "mem://other", Records: newClaimRecords(vfs.OS{}, ownerDir),
			FS: vfs.OS{}, Dir: ownerDir, Clock: clock.Real{},
		})
		if err != nil {
			t.Fatal(err)
		}
		env, err := backupfmt.EncodeEnvelope(ownerID.DatabaseID(), []byte("marker"))
		if err != nil {
			t.Fatal(err)
		}
		if err := mem.Put(t.Context(), backupfmt.MarkerKey(), env); err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(t.TempDir(), "nonexistent")
		_, err = Claim(t.Context(), ClaimConfig{
			Store: mem, URL: "mem://old", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		destErr, ok := errors.AsType[*DestinationError](err)
		if !ok || !strings.Contains(destErr.Error(), ownerID.DatabaseID().String()) || !strings.Contains(destErr.Error(), "old format") || !strings.Contains(destErr.Error(), "--backup-url") || strings.Contains(destErr.Error(), "osmia restore") {
			t.Fatalf("old format Claim = %v, want *DestinationError with DB ID, old format, --backup-url, and no osmia restore", err)
		}
		if _, statErr := os.Stat(dir); !errors.Is(statErr, fs.ErrNotExist) {
			t.Fatalf("non-existent dir was created on old-format refusal: %v", statErr)
		}
	})

	t.Run("missing_log1_with_later_item_refuses_and_leaves_nothing", func(t *testing.T) {
		mem := objstore.NewMem()
		ownerDir := t.TempDir()
		ownerID, err := Claim(t.Context(), ClaimConfig{
			Store: mem, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, ownerDir),
			FS: vfs.OS{}, Dir: ownerDir, Clock: clock.Real{},
		})
		if err != nil {
			t.Fatal(err)
		}
		first := decodeFirstItem(t, mem)
		destID := backupfmt.DestinationIDOf(first.ID)
		p := backupfmt.Place{History: 1, Seq: 1}
		item2ID, err := backupfmt.NewItemID(bytes.NewReader(bytes.Repeat([]byte{2}, backupfmt.ItemIDSize)))
		if err != nil {
			t.Fatal(err)
		}
		payload, err := backupfmt.EncodeLogItem(backupfmt.CloseItem{
			Version:   backupfmt.LogItemVersion,
			ID:        item2ID,
			WrittenAt: 100,
			Identity:  ownerID,
			Current:   backupfmt.HistoryRef{Index: 1, ID: ownerID.HistoryID()},
			Floor:     backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 100},
			Retention: 100,
		})
		if err != nil {
			t.Fatal(err)
		}
		env, err := backupfmt.EncodeEnvelope(ownerID.DatabaseID(), payload)
		if err != nil {
			t.Fatal(err)
		}
		k2, err := backupfmt.ItemKey(2, destID)
		if err != nil {
			t.Fatal(err)
		}
		if err := mem.Put(t.Context(), k2, env); err != nil {
			t.Fatal(err)
		}
		if err := mem.Delete(t.Context(), backupfmt.FirstItemKey()); err != nil {
			t.Fatal(err)
		}
		if err := mem.Delete(t.Context(), backupfmt.CreateCheckKey()); err != nil {
			t.Fatal(err)
		}

		hooked := &claimHookStore{Store: mem}
		dir := t.TempDir()
		_, err = Claim(t.Context(), ClaimConfig{
			Store: hooked, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		destErr, ok := errors.AsType[*DestinationError](err)
		if !ok || !strings.Contains(destErr.Error(), "log item 1") || !strings.Contains(destErr.Error(), k2.String()) || !strings.Contains(destErr.Error(), "--backup-url") || strings.Contains(destErr.Error(), "osmia restore") {
			t.Fatalf("Claim with missing log/1 = %v, want *DestinationError naming log item 1, %s, --backup-url, and no osmia restore", err, k2)
		}
		assertDirNames(t, vfs.OS{}, dir)
		if !slices.Equal(hooked.listPrefixes, []string{"log/0000000000"}) {
			t.Fatalf("list prefixes = %v, want [log/0000000000]", hooked.listPrefixes)
		}
		if _, err := mem.Get(t.Context(), backupfmt.CreateCheckKey()); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("create-check written when log/1 was missing: %v", err)
		}
	})

	t.Run("bucket_with_unrelated_files_succeeds", func(t *testing.T) {
		bdir := t.TempDir()
		for _, rel := range []string{"unrelated/readme.txt", "log/notes.txt", "top.bin"} {
			full := filepath.Join(bdir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, []byte("other"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		store, err := objstore.Open(t.Context(), "file://"+bdir, objstore.Options{FS: vfs.OS{}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		dir := t.TempDir()
		dh, err := Claim(t.Context(), ClaimConfig{
			Store: store, URL: "file://" + bdir, Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if err != nil {
			t.Fatalf("Claim with unrelated files failed: %v", err)
		}
		if err := dh.Validate(); err != nil {
			t.Fatalf("invalid identity: %v", err)
		}
		assertDirNames(t, vfs.OS{}, dir, RecordFile)
	})
}

func TestClaimLostAnswerResumesSameIdentityWithoutSettling(t *testing.T) {
	mem := objstore.NewMem()
	dir := t.TempDir()
	var failRead atomic.Bool
	hooked := &claimHookStore{
		Store: mem,
		onPutOnce: func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error) {
			if key == backupfmt.FirstItemKey() {
				if err := mem.PutExclusiveOnce(ctx, key, data); err != nil {
					return true, err
				}
				failRead.Store(true)
				return true, errors.New("connection dropped")
			}
			return false, nil
		},
		onGet: func(_ context.Context, key backupfmt.ObjectKey) ([]byte, bool, error) {
			if failRead.Load() && key == backupfmt.FirstItemKey() {
				return nil, true, objstore.ErrUnreachable
			}
			return nil, false, nil
		},
	}

	_, err := Claim(t.Context(), ClaimConfig{
		Store: hooked, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
		FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
	})
	if err == nil {
		t.Fatal("first Claim succeeded despite lost put answer and failed read")
	}
	assertDirNames(t, vfs.OS{}, dir, RecordFile)
	hasOpen, err := newClaimRecords(vfs.OS{}, dir).OpenStartName()
	if err != nil || !hasOpen.IsSome() {
		t.Fatalf("OpenStartName after lost answer = (%v, %v), want (true, nil)", hasOpen, err)
	}
	first := decodeFirstItem(t, mem)

	// Next start reads log/1 matching the saved open start and returns the same identity
	// without settling the open start.
	failRead.Store(false)
	dh, err := Claim(t.Context(), ClaimConfig{
		Store: mem, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
		FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
	})
	if err != nil {
		t.Fatalf("second Claim: %v", err)
	}
	if dh != first.Identity {
		t.Fatalf("resumed identity = %s, want %s", dh, first.Identity)
	}
	hasOpen, err = newClaimRecords(vfs.OS{}, dir).OpenStartName()
	if err != nil || !hasOpen.IsSome() {
		t.Fatalf("Claim settled open start before Meta committed: (%v, %v)", hasOpen, err)
	}
}

func TestClaimRetry503UsesDistinctIDsAndAcceptsEarlierLateArrival(t *testing.T) {
	t.Run("first_503_second_succeeds_two_distinct_ids", func(t *testing.T) {
		mem := objstore.NewMem()
		dir := t.TempDir()
		var puts atomic.Int32
		hooked := &claimHookStore{
			Store: mem,
			onPutOnce: func(_ context.Context, key backupfmt.ObjectKey, _ []byte) (bool, error) {
				if key == backupfmt.FirstItemKey() && puts.Add(1) == 1 {
					return true, errors.New("HTTP 503")
				}
				return false, nil
			},
		}
		dh, err := Claim(t.Context(), ClaimConfig{
			Store: hooked, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if len(hooked.putOnceItems) != 2 {
			t.Fatalf("putOnce attempts = %d, want 2", len(hooked.putOnceItems))
		}
		if hooked.putOnceItems[0] == hooked.putOnceItems[1] {
			t.Fatalf("retry reused item ID %s", hooked.putOnceItems[0])
		}
		rec, err := newClaimRecords(vfs.OS{}, dir).Get()
		if err != nil {
			t.Fatal(err)
		}
		open := rec.Histories[0].State.(backupfmt.OpenStart)
		if open.Identity != dh || !slices.Equal(open.SentItemIDs, hooked.putOnceItems) {
			t.Fatalf("open start = %+v, want identity %s and sent IDs %v", open, dh, hooked.putOnceItems)
		}
	})

	t.Run("late_arrival_of_earlier_id_after_new_id_saved_succeeds", func(t *testing.T) {
		mem := objstore.NewMem()
		dir := t.TempDir()
		var firstData []byte
		var puts atomic.Int32
		hooked := &claimHookStore{
			Store: mem,
			onPutOnce: func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error) {
				if key != backupfmt.FirstItemKey() {
					return false, nil
				}
				n := puts.Add(1)
				if n == 1 {
					firstData = bytes.Clone(data)
					return true, errors.New("HTTP 503")
				}
				// The first create arrives only after the second ID is durable.
				if err := mem.PutExclusiveOnce(ctx, key, firstData); err != nil {
					t.Errorf("deliver late first log/1: %v", err)
				}
				return false, nil
			},
		}
		dh, err := Claim(t.Context(), ClaimConfig{
			Store: hooked, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if err != nil {
			t.Fatalf("Claim with late earlier ID: %v", err)
		}
		if len(hooked.putOnceItems) != 2 || hooked.putOnceItems[0] == hooked.putOnceItems[1] {
			t.Fatalf("sent IDs = %v, want 2 distinct IDs", hooked.putOnceItems)
		}
		first := decodeFirstItem(t, mem)
		if first.ID != hooked.putOnceItems[0] || first.Identity != dh {
			t.Fatalf("log/1 = (%s, %s), want earlier ID %s and identity %s", first.ID, first.Identity, hooked.putOnceItems[0], dh)
		}
	})

	t.Run("three_503s_keep_record_with_three_distinct_ids", func(t *testing.T) {
		mem := objstore.NewMem()
		dir := t.TempDir()
		hooked := &claimHookStore{
			Store: mem,
			onPutOnce: func(_ context.Context, key backupfmt.ObjectKey, _ []byte) (bool, error) {
				if key == backupfmt.FirstItemKey() {
					return true, errors.New("HTTP 503")
				}
				return false, nil
			},
		}
		_, err := Claim(t.Context(), ClaimConfig{
			Store: hooked, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if err == nil {
			t.Fatal("Claim succeeded when all 3 creates returned 503")
		}
		if len(hooked.putOnceItems) != 3 {
			t.Fatalf("attempts = %d, want 3", len(hooked.putOnceItems))
		}
		rec, err := newClaimRecords(vfs.OS{}, dir).Get()
		if err != nil {
			t.Fatal(err)
		}
		open := rec.Histories[0].State.(backupfmt.OpenStart)
		if len(open.SentItemIDs) != 3 {
			t.Fatalf("saved sent IDs = %v, want 3", open.SentItemIDs)
		}
	})
}

func TestClaimMultiURLOpenStarts(t *testing.T) {
	url1 := objstore.NewMem()
	dir := t.TempDir()
	var dropRead atomic.Bool
	h1 := &claimHookStore{
		Store: url1,
		onPutOnce: func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error) {
			if key == backupfmt.FirstItemKey() {
				if err := url1.PutExclusiveOnce(ctx, key, data); err != nil {
					return true, err
				}
				dropRead.Store(true)
				return true, errors.New("lost answer")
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
	if _, err := Claim(t.Context(), ClaimConfig{
		Store: h1, URL: "mem://url1", Records: newClaimRecords(vfs.OS{}, dir),
		FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
	}); err == nil {
		t.Fatal("initial url1 Claim succeeded")
	}
	first1 := decodeFirstItem(t, url1)

	// Start with URL 2 holding another database: refused, URL 1 open start stays.
	url2Foreign := objstore.NewMem()
	otherDir := t.TempDir()
	if _, err := Claim(t.Context(), ClaimConfig{
		Store: url2Foreign, URL: "mem://other", Records: newClaimRecords(vfs.OS{}, otherDir),
		FS: vfs.OS{}, Dir: otherDir, Clock: clock.Real{},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := Claim(t.Context(), ClaimConfig{
		Store: url2Foreign, URL: "mem://url2-foreign", Records: newClaimRecords(vfs.OS{}, dir),
		FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
	}); err == nil {
		t.Fatal("Claim on occupied url2 succeeded")
	}

	// Start with URL 2 that is free at step 1, then another server wins before step 4:
	// only URL 2's open start is removed, URL 1's stays.
	url2Race := objstore.NewMem()
	racerDir := t.TempDir()
	h2Race := &claimHookStore{
		Store: url2Race,
		onPutOnce: func(_ context.Context, key backupfmt.ObjectKey, _ []byte) (bool, error) {
			if key == backupfmt.FirstItemKey() {
				if _, err := Claim(t.Context(), ClaimConfig{
					Store: url2Race, URL: "mem://racer", Records: newClaimRecords(vfs.OS{}, racerDir),
					FS: vfs.OS{}, Dir: racerDir, Clock: clock.Real{},
				}); err != nil {
					t.Errorf("racer Claim: %v", err)
				}
			}
			return false, nil
		},
	}
	if _, err := Claim(t.Context(), ClaimConfig{
		Store: h2Race, URL: "mem://url2-race", Records: newClaimRecords(vfs.OS{}, dir),
		FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
	}); err == nil {
		t.Fatal("Claim on raced url2 succeeded")
	}
	rec, err := newClaimRecords(vfs.OS{}, dir).Get()
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Histories) != 1 || rec.Histories[0].URL != "mem://url1" {
		t.Fatalf("record after url2 race = %+v, want only mem://url1", rec.Histories)
	}

	// Start with URL 2 that is free and wins: keeps URL 1's open start and reuses its identity.
	url2Free := objstore.NewMem()
	dh2, err := Claim(t.Context(), ClaimConfig{
		Store: url2Free, URL: "mem://url2-free", Records: newClaimRecords(vfs.OS{}, dir),
		FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
	})
	if err != nil {
		t.Fatalf("Claim on free url2: %v", err)
	}
	if dh2 != first1.Identity {
		t.Fatalf("url2 identity = %s, want url1 identity %s", dh2, first1.Identity)
	}
	rec, err = newClaimRecords(vfs.OS{}, dir).Get()
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Histories) != 2 {
		t.Fatalf("record histories = %+v, want both url2-free and url1", rec.Histories)
	}

	// Later start with URL 1 continues with its own log/1 and same identity.
	dropRead.Store(false)
	dh1, err := Claim(t.Context(), ClaimConfig{
		Store: url1, URL: "mem://url1", Records: newClaimRecords(vfs.OS{}, dir),
		FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
	})
	if err != nil {
		t.Fatalf("resume url1 Claim: %v", err)
	}
	if dh1 != first1.Identity {
		t.Fatalf("resumed url1 identity = %s, want %s", dh1, first1.Identity)
	}
}

func TestClaimConditionalCreateUnsupportedLeavesDirAndPriorOpenStartUntouched(t *testing.T) {
	t.Run("empty_dir", func(t *testing.T) {
		mem := objstore.NewMem()
		dir := t.TempDir()
		_, err := Claim(t.Context(), ClaimConfig{
			Store: &overwriteStore{Store: mem}, URL: "mem://ow", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if !errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
			t.Fatalf("Claim = %v, want ErrConditionalCreateUnsupported", err)
		}
		assertDirNames(t, vfs.OS{}, dir)
		if _, err := mem.Get(t.Context(), backupfmt.FirstItemKey()); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("log/1 created on unsupported destination: %v", err)
		}
	})

	t.Run("preserves_open_start_at_other_url", func(t *testing.T) {
		url1 := objstore.NewMem()
		dir := t.TempDir()
		var dropRead atomic.Bool
		h1 := &claimHookStore{
			Store: url1,
			onPutOnce: func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error) {
				if key == backupfmt.FirstItemKey() {
					if err := url1.PutExclusiveOnce(ctx, key, data); err != nil {
						return true, err
					}
					dropRead.Store(true)
					return true, errors.New("lost")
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
		if _, err := Claim(t.Context(), ClaimConfig{
			Store: h1, URL: "mem://url1", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		}); err == nil {
			t.Fatal("initial url1 Claim succeeded")
		}
		first1 := decodeFirstItem(t, url1)

		url2 := objstore.NewMem()
		_, err := Claim(t.Context(), ClaimConfig{
			Store: &overwriteStore{Store: url2}, URL: "mem://url2", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if !errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
			t.Fatalf("url2 Claim = %v, want ErrConditionalCreateUnsupported", err)
		}
		if _, err := url2.Get(t.Context(), backupfmt.FirstItemKey()); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("log/1 created on unsupported url2: %v", err)
		}
		dropRead.Store(false)
		dh1, err := Claim(t.Context(), ClaimConfig{
			Store: url1, URL: "mem://url1", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if err != nil || dh1 != first1.Identity {
			t.Fatalf("resume url1 after url2 conditional failure = (%s, %v), want %s", dh1, err, first1.Identity)
		}
	})
}

func TestClaimConcurrentSameDirectoryRefused(t *testing.T) {
	mem := objstore.NewMem()
	dir := t.TempDir()
	entered := make(chan struct{})
	release := make(chan struct{})
	h := &claimHookStore{
		Store: mem,
		onPutOnce: func(_ context.Context, key backupfmt.ObjectKey, _ []byte) (bool, error) {
			if key == backupfmt.FirstItemKey() {
				close(entered)
				<-release
			}
			return false, nil
		},
	}

	var dh1 ids.DatabaseHistory
	var err1, err2 error
	var beforeRec []byte
	w1 := testworkers.Start(1, func(int) error {
		dh1, err1 = Claim(t.Context(), ClaimConfig{
			Store: h, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		return nil
	})
	<-entered
	beforeRec, err := os.ReadFile(filepath.Join(dir, RecordFile))
	if err != nil {
		close(release)
		_ = w1.Wait()
		t.Fatalf("read backup-state while first claim held lock: %v", err)
	}
	w2 := testworkers.Start(1, func(int) error {
		_, err2 = Claim(t.Context(), ClaimConfig{
			Store: mem, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		return nil
	})
	if err := w2.Wait(); err != nil {
		close(release)
		_ = w1.Wait()
		t.Fatal(err)
	}
	afterRec, err := os.ReadFile(filepath.Join(dir, RecordFile))
	if err != nil {
		close(release)
		_ = w1.Wait()
		t.Fatal(err)
	}
	close(release)
	if err := w1.Wait(); err != nil {
		t.Fatal(err)
	}
	if err1 != nil {
		t.Fatalf("first Claim failed: %v", err1)
	}
	if _, ok := errors.AsType[*DirInUseError](err2); !ok {
		t.Fatalf("second Claim = %v, want *DirInUseError", err2)
	}
	if !bytes.Equal(beforeRec, afterRec) {
		t.Fatalf("second Claim mutated backup-state while first held directory lock")
	}
	if err := dh1.Validate(); err != nil {
		t.Fatalf("invalid winning identity: %v", err)
	}
}

func TestClaimTwoEmptyServersOneDestinationForcedOrder(t *testing.T) {
	mem := objstore.NewMem()
	dir1 := filepath.Join(t.TempDir(), "s1")
	dir2 := filepath.Join(t.TempDir(), "s2")

	var ready atomic.Int32
	bothReady := make(chan struct{})
	s1Won := make(chan struct{})
	makeHook := func(winner bool) *claimHookStore {
		return &claimHookStore{
			Store: mem,
			onPutOnce: func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error) {
				if key != backupfmt.FirstItemKey() {
					return false, nil
				}
				if ready.Add(1) == 2 {
					close(bothReady)
				}
				<-bothReady
				if winner {
					err := mem.PutExclusiveOnce(ctx, key, data)
					close(s1Won)
					return true, err
				}
				<-s1Won
				return false, nil
			},
		}
	}

	var dh1 ids.DatabaseHistory
	var err1, err2 error
	workers := testworkers.Start(2, func(i int) error {
		if i == 0 {
			dh1, err1 = Claim(t.Context(), ClaimConfig{
				Store: makeHook(true), URL: "mem://shared", Records: newClaimRecords(vfs.OS{}, dir1),
				FS: vfs.OS{}, Dir: dir1, Clock: clock.Real{},
			})
		} else {
			_, err2 = Claim(t.Context(), ClaimConfig{
				Store: makeHook(false), URL: "mem://shared", Records: newClaimRecords(vfs.OS{}, dir2),
				FS: vfs.OS{}, Dir: dir2, Clock: clock.Real{},
			})
		}
		return nil
	})
	if err := workers.Wait(); err != nil {
		t.Fatal(err)
	}
	if err1 != nil {
		t.Fatalf("winner Claim failed: %v", err1)
	}
	if _, ok := errors.AsType[*DestinationError](err2); !ok {
		t.Fatalf("loser Claim = %v, want *DestinationError", err2)
	}
	assertDirNames(t, vfs.OS{}, dir1, RecordFile)
	if _, err := os.Stat(dir2); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("loser directory %s left behind: %v", dir2, err)
	}
	if first := decodeFirstItem(t, mem); first.Identity != dh1 {
		t.Fatalf("log/1 identity = %s, want winner %s", first.Identity, dh1)
	}
}

func TestClaimMissingDirConcurrentCreateAndBootRefusesWithoutMutatingLiveState(t *testing.T) {
	mem := objstore.NewMem()
	dir := filepath.Join(t.TempDir(), "newdir")
	fsys := vfs.OS{}
	url := "mem://shared"

	var (
		ledA        *ledger.Ledger
		idA         ids.DatabaseHistory
		beforeBytes []byte
	)
	hooked := &claimHookStore{
		Store: mem,
		onPutExcl: func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error) {
			err := mem.PutExclusive(ctx, key, data)
			if key == backupfmt.CreateCheckKey() && err != nil {
				// Server A creates dir, claims log/1, and boots while Server B
				// is paused between Step 2 and acquiring LockDir.
				recA := newClaimRecords(fsys, dir)
				var cerr error
				idA, cerr = Claim(ctx, ClaimConfig{
					Store: mem, URL: url, Records: recA, FS: fsys, Dir: dir, Clock: clock.Real{},
				})
				if cerr != nil {
					t.Errorf("Server A Claim: %v", cerr)
					return true, err
				}
				ledA = ledger.New(mem, recA, url)
				if berr := ledA.Boot(ctx, idA, clock.Real{}.WallNow().Time().UTC()); berr != nil {
					t.Errorf("Server A Boot: %v", berr)
					return true, err
				}
				var rerr error
				beforeBytes, rerr = os.ReadFile(filepath.Join(dir, RecordFile))
				if rerr != nil {
					t.Errorf("read Server A backup-state: %v", rerr)
				}
			}
			return true, err
		},
	}

	_, err := Claim(t.Context(), ClaimConfig{
		Store: hooked, URL: url, Records: newClaimRecords(fsys, dir),
		FS: fsys, Dir: dir, Clock: clock.Real{},
	})
	if _, ok := errors.AsType[*DestinationError](err); !ok {
		t.Fatalf("Server B Claim = %v, want *DestinationError refusing KnownLog", err)
	}
	if hooked.putOnceCalls != 0 {
		t.Fatalf("Server B sent %d PutExclusiveOnce calls, want 0", hooked.putOnceCalls)
	}
	afterBytes, rerr := os.ReadFile(filepath.Join(dir, RecordFile))
	if rerr != nil || !bytes.Equal(beforeBytes, afterBytes) {
		t.Fatalf("Server B mutated Server A backup-state (err=%v)", rerr)
	}
	if cerr := ledA.Commit(t.Context(), ledger.CommitInput{CutTime: 2}); cerr != nil {
		t.Fatalf("Server A Commit after Server B refusal: %v", cerr)
	}
	restarted := ledger.New(mem, newClaimRecords(fsys, dir), url)
	if berr := restarted.Boot(t.Context(), idA, clock.Real{}.WallNow().Time().UTC()); berr != nil {
		t.Fatalf("Server A restart Boot after Server B refusal: %v", berr)
	}
}

func TestClaimOnDirectoryWithKnownLogAndDifferentURLRefused(t *testing.T) {
	for _, requireNoDB := range []bool{false, true} {
		name := "known_log_only"
		if requireNoDB {
			name = "require_no_database"
		}
		t.Run(name, func(t *testing.T) {
			store1 := objstore.NewMem()
			store2 := objstore.NewMem()
			dir := t.TempDir()
			fsys := vfs.OS{}
			rec1 := newClaimRecords(fsys, dir)
			id1, err := Claim(t.Context(), ClaimConfig{
				Store: store1, URL: "mem://url1", Records: rec1, FS: fsys, Dir: dir, Clock: clock.Real{},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := ledger.New(store1, rec1, "mem://url1").Boot(t.Context(), id1, clock.Real{}.WallNow().Time().UTC()); err != nil {
				t.Fatal(err)
			}
			beforeBytes, err := os.ReadFile(filepath.Join(dir, RecordFile))
			if err != nil {
				t.Fatal(err)
			}
			hook2 := &claimHookStore{Store: store2}
			_, err = Claim(t.Context(), ClaimConfig{
				Store: hook2, URL: "mem://url2", Records: newClaimRecords(fsys, dir),
				FS: fsys, Dir: dir, Clock: clock.Real{}, RequireNoDatabase: requireNoDB,
			})
			if _, ok := errors.AsType[*DestinationError](err); !ok {
				t.Fatalf("Claim on directory with KnownLog = %v, want *DestinationError", err)
			}
			if hook2.putOnceCalls != 0 {
				t.Fatalf("Claim sent %d PutExclusiveOnce calls to url2, want 0", hook2.putOnceCalls)
			}
			afterBytes, err := os.ReadFile(filepath.Join(dir, RecordFile))
			if err != nil || !bytes.Equal(beforeBytes, afterBytes) {
				t.Fatalf("Claim mutated existing KnownLog backup-state (err=%v)", err)
			}
		})
	}
}

func TestClaimRequireNoDatabaseRefusesConcurrentWAL(t *testing.T) {
	mem := objstore.NewMem()
	dir := filepath.Join(t.TempDir(), "newdir")
	fsys := vfs.OS{}
	hooked := &claimHookStore{
		Store: mem,
		onPutExcl: func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error) {
			err := mem.PutExclusive(ctx, key, data)
			if key == backupfmt.CreateCheckKey() && err != nil {
				if merr := os.MkdirAll(filepath.Join(dir, walDirName), 0o700); merr != nil {
					t.Errorf("create concurrent wal/: %v", merr)
				}
			}
			return true, err
		},
	}
	_, err := Claim(t.Context(), ClaimConfig{
		Store: hooked, URL: "mem://dest", Records: newClaimRecords(fsys, dir),
		FS: fsys, Dir: dir, Clock: clock.Real{}, RequireNoDatabase: true,
	})
	if _, ok := errors.AsType[*DirInUseError](err); !ok {
		t.Fatalf("Claim with concurrent wal/ = %v, want *DirInUseError", err)
	}
	if hooked.putOnceCalls != 0 {
		t.Fatalf("Claim sent %d PutExclusiveOnce calls after wal/ appeared, want 0", hooked.putOnceCalls)
	}
	assertDirNames(t, fsys, dir, walDirName)
}

func TestClaimRemovesStaleTempFileOnRefusal(t *testing.T) {
	mem := objstore.NewMem()
	ownerDir := t.TempDir()
	if _, err := Claim(t.Context(), ClaimConfig{
		Store: mem, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, ownerDir),
		FS: vfs.OS{}, Dir: ownerDir, Clock: clock.Real{},
	}); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	tmpPath := filepath.Join(dir, RecordFile+".tmp")
	if err := os.WriteFile(tmpPath, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := Claim(t.Context(), ClaimConfig{
		Store: mem, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
		FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
	})
	if _, ok := errors.AsType[*DestinationError](err); !ok {
		t.Fatalf("refused Claim = %v, want *DestinationError", err)
	}
	assertDirNames(t, vfs.OS{}, dir)

	// fileRecord.Remove also removes a stale .tmp even when backup-state is absent.
	if err := os.WriteFile(tmpPath, []byte("partial-2"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := NewFileRecord(vfs.OS{}, dir).Remove(); err != nil {
		t.Fatalf("Remove with stale .tmp: %v", err)
	}
	assertDirNames(t, vfs.OS{}, dir)
}

func TestClaimDirectoryOfMountedVolume(t *testing.T) {
	claim := func(mem objstore.Store, dir string) error {
		_, err := Claim(t.Context(), ClaimConfig{
			Store: mem, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		return err
	}
	mounted := func() string {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "lost+found"), 0o700); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	t.Run("lost_found_is_claimed_and_kept", func(t *testing.T) {
		dir := mounted()
		if err := claim(objstore.NewMem(), dir); err != nil {
			t.Fatalf("Claim: %v", err)
		}
		assertDirNames(t, vfs.OS{}, dir, "lost+found", RecordFile)
	})

	t.Run("unfinished_restore_is_refused_before_any_write", func(t *testing.T) {
		mem := objstore.NewMem()
		dir := mounted()
		if err := os.WriteFile(filepath.Join(dir, newdir.MarkFileName), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		err := claim(mem, dir)
		if _, ok := errors.AsType[*newdir.IncompleteError](err); !ok {
			t.Fatalf("Claim = %v, want *newdir.IncompleteError", err)
		}
		assertDirNames(t, vfs.OS{}, dir, "lost+found", newdir.MarkFileName)
		if _, err := mem.Get(t.Context(), backupfmt.FirstItemKey()); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("Get of the first item after the refusal = %v, want ErrNotFound", err)
		}
	})
}

func TestOpenStartRefusalNamesTheNewestDestinationURL(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{`file dir="/srv/older"`, `file dir="/srv/newer"`} {
		lost := &claimHookStore{
			Store: objstore.NewMem(),
			onPutOnce: func(_ context.Context, key backupfmt.ObjectKey, _ []byte) (bool, error) {
				if key == backupfmt.FirstItemKey() {
					return true, errors.New("lost before reaching destination")
				}
				return false, nil
			},
		}
		if _, err := Claim(t.Context(), ClaimConfig{
			Store: lost, URL: name, Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		}); err == nil {
			t.Fatalf("Claim with a lost write to %s succeeded", name)
		}
	}

	_, err := NewIdentityWithoutDestination(vfs.OS{}, dir, func() (ids.DatabaseHistory, error) {
		t.Error("made an identity over an open start")
		return ids.DatabaseHistory{}, nil
	})
	destErr, ok := errors.AsType[*DestinationError](err)
	if !ok || !strings.Contains(destErr.Error(), "--backup-url 'file:///srv/newer' first") {
		t.Fatalf("NewIdentityWithoutDestination = %v, want *DestinationError naming --backup-url 'file:///srv/newer'", err)
	}
}

func TestClaimStep1RemovesStaleOpenStartOnForeignLog1(t *testing.T) {
	writeLostOpenStart := func(t *testing.T, dir, url string) {
		t.Helper()
		mem := objstore.NewMem()
		h := &claimHookStore{
			Store: mem,
			onPutOnce: func(_ context.Context, key backupfmt.ObjectKey, _ []byte) (bool, error) {
				if key == backupfmt.FirstItemKey() {
					return true, errors.New("lost before reaching destination")
				}
				return false, nil
			},
		}
		if _, err := Claim(t.Context(), ClaimConfig{
			Store: h, URL: url, Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		}); err == nil {
			t.Fatalf("expected initial %s Claim to fail", url)
		}
	}

	t.Run("sole_open_start_deletes_record", func(t *testing.T) {
		dir := t.TempDir()
		writeLostOpenStart(t, dir, "mem://url1")
		assertDirNames(t, vfs.OS{}, dir, RecordFile)

		foreign := objstore.NewMem()
		otherDir := t.TempDir()
		if _, err := Claim(t.Context(), ClaimConfig{
			Store: foreign, URL: "mem://foreign", Records: newClaimRecords(vfs.OS{}, otherDir),
			FS: vfs.OS{}, Dir: otherDir, Clock: clock.Real{},
		}); err != nil {
			t.Fatal(err)
		}
		_, err := Claim(t.Context(), ClaimConfig{
			Store: foreign, URL: "mem://url1", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if _, ok := errors.AsType[*DestinationError](err); !ok {
			t.Fatalf("Claim against foreign log/1 = %v, want *DestinationError", err)
		}
		assertDirNames(t, vfs.OS{}, dir)
	})

	t.Run("multi_url_preserves_other_open_start", func(t *testing.T) {
		dir := t.TempDir()
		writeLostOpenStart(t, dir, "mem://url1")
		writeLostOpenStart(t, dir, "mem://url2")

		foreign := objstore.NewMem()
		otherDir := t.TempDir()
		if _, err := Claim(t.Context(), ClaimConfig{
			Store: foreign, URL: "mem://foreign", Records: newClaimRecords(vfs.OS{}, otherDir),
			FS: vfs.OS{}, Dir: otherDir, Clock: clock.Real{},
		}); err != nil {
			t.Fatal(err)
		}
		_, err := Claim(t.Context(), ClaimConfig{
			Store: foreign, URL: "mem://url1", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if _, ok := errors.AsType[*DestinationError](err); !ok {
			t.Fatalf("Claim against foreign log/1 = %v, want *DestinationError", err)
		}
		rec, rerr := newClaimRecords(vfs.OS{}, dir).Get()
		if rerr != nil {
			t.Fatal(rerr)
		}
		if len(rec.Histories) != 1 || rec.Histories[0].URL != "mem://url2" {
			t.Fatalf("histories after Step 1 cleanup = %+v, want only mem://url2", rec.Histories)
		}
	})
}

func TestClaimCrossURLAliasResumesOpenStart(t *testing.T) {
	shared := objstore.NewMem()
	dir := t.TempDir()
	var dropRead atomic.Bool
	h := &claimHookStore{
		Store: shared,
		onPutOnce: func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error) {
			if key == backupfmt.FirstItemKey() {
				if err := shared.PutExclusiveOnce(ctx, key, data); err != nil {
					return true, err
				}
				dropRead.Store(true)
				return true, errors.New("lost answer")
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
	if _, err := Claim(t.Context(), ClaimConfig{
		Store: h, URL: "mem://url1", Records: newClaimRecords(vfs.OS{}, dir),
		FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
	}); err == nil {
		t.Fatal("initial url1 Claim unexpectedly succeeded")
	}
	first := decodeFirstItem(t, shared)
	dropRead.Store(false)

	got, err := Claim(t.Context(), ClaimConfig{
		Store: shared, URL: "mem://url2-alias", Records: newClaimRecords(vfs.OS{}, dir),
		FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
	})
	if err != nil {
		t.Fatalf("alias Claim failed: %v", err)
	}
	if got != first.Identity {
		t.Fatalf("alias Claim identity = %s, want %s", got, first.Identity)
	}
}

func TestClaimCorruptLog1IdentityMismatchWithOpenStart(t *testing.T) {
	spoiledLog1 := func(t *testing.T, itemID backupfmt.ItemID) (ids.DatabaseHistory, []byte) {
		t.Helper()
		otherID, err := ids.NewInitialDatabaseHistory(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := backupfmt.EncodeLogItem(backupfmt.StartItem{
			Version:   backupfmt.LogItemVersion,
			ID:        itemID,
			WrittenAt: backupfmt.UnixNanos(clock.Real{}.WallNow().Time().UnixNano()),
			Identity:  otherID,
			Current:   backupfmt.HistoryRef{Index: 1, ID: otherID.HistoryID()},
		})
		if err != nil {
			t.Fatal(err)
		}
		env, err := backupfmt.EncodeEnvelope(otherID.DatabaseID(), payload)
		if err != nil {
			t.Fatal(err)
		}
		return otherID, env
	}

	t.Run("step1", func(t *testing.T) {
		mem := objstore.NewMem()
		dir := t.TempDir()
		var savedItemID backupfmt.ItemID
		h := &claimHookStore{
			Store: mem,
			onPutOnce: func(_ context.Context, key backupfmt.ObjectKey, _ []byte) (bool, error) {
				if key == backupfmt.FirstItemKey() {
					return true, errors.New("not delivered")
				}
				return false, nil
			},
		}
		if _, err := Claim(t.Context(), ClaimConfig{
			Store: h, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		}); err == nil {
			t.Fatal("initial Claim unexpectedly succeeded")
		}
		rec, err := newClaimRecords(vfs.OS{}, dir).Get()
		if err != nil {
			t.Fatal(err)
		}
		open := rec.Histories[0].State.(backupfmt.OpenStart)
		savedItemID = open.SentItemIDs[0]
		otherID, env := spoiledLog1(t, savedItemID)
		if err := mem.PutExclusiveOnce(t.Context(), backupfmt.FirstItemKey(), env); err != nil {
			t.Fatal(err)
		}
		_, err = Claim(t.Context(), ClaimConfig{
			Store: mem, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if err == nil || !strings.Contains(err.Error(), otherID.String()) || !strings.Contains(err.Error(), open.Identity.String()) {
			t.Fatalf("Step 1 mismatch Claim = %v, want error naming %s and %s", err, otherID, open.Identity)
		}
	})

	t.Run("step4", func(t *testing.T) {
		mem := objstore.NewMem()
		dir := t.TempDir()
		var wantOpen, wantOther ids.DatabaseHistory
		h := &claimHookStore{
			Store: mem,
			onPutOnce: func(ctx context.Context, key backupfmt.ObjectKey, data []byte) (bool, error) {
				if key != backupfmt.FirstItemKey() {
					return false, nil
				}
				_, payload, err := backupfmt.DecodeEnvelope(data)
				if err != nil {
					t.Errorf("decode envelope: %v", err)
					return true, err
				}
				it, err := backupfmt.DecodeLogItem(payload)
				if err != nil {
					t.Errorf("decode item: %v", err)
					return true, err
				}
				wantOpen = it.ItemIdentity()
				var env []byte
				wantOther, env = spoiledLog1(t, it.ItemID())
				return true, mem.PutExclusiveOnce(ctx, key, env)
			},
		}
		_, err := Claim(t.Context(), ClaimConfig{
			Store: h, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if err == nil || !strings.Contains(err.Error(), wantOther.String()) || !strings.Contains(err.Error(), wantOpen.String()) {
			t.Fatalf("Step 4 mismatch Claim = %v, want error naming %s and %s", err, wantOther, wantOpen)
		}
	})
}

func TestClaimLocalFailureIsNotWrappedAsDestinationError(t *testing.T) {
	t.Run("corrupt_backup_state", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, RecordFile), []byte("corrupt-record"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := Claim(t.Context(), ClaimConfig{
			Store: objstore.NewMem(), URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		if !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("Claim on corrupt record = %v, want ErrDataCorrupted", err)
		}
		if _, isDest := errors.AsType[*DestinationError](err); isDest {
			t.Fatalf("corrupt record error wrapped as *DestinationError: %v", err)
		}
	})

	t.Run("write_failed_saving_record", func(t *testing.T) {
		dir := t.TempDir()
		faultFS := &vfstest.HookFS{
			Base: vfs.OS{},
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				if strings.HasSuffix(name, RecordFile+".tmp") {
					return nil, errors.New("disk full")
				}
				return base.Create(name)
			},
		}
		_, err := Claim(t.Context(), ClaimConfig{
			Store: objstore.NewMem(), URL: "mem://dest", Records: newClaimRecords(faultFS, dir),
			FS: faultFS, Dir: dir, Clock: clock.Real{},
		})
		if !errors.Is(err, diskerr.ErrWriteFailed) {
			t.Fatalf("Claim with write failure = %v, want ErrWriteFailed", err)
		}
		if _, isDest := errors.AsType[*DestinationError](err); isDest {
			t.Fatalf("write failure wrapped as *DestinationError: %v", err)
		}
	})

	t.Run("write_failed_removing_stale_temp", func(t *testing.T) {
		dir := t.TempDir()
		faultFS := &vfstest.HookFS{
			Base: vfs.OS{},
			OnRemove: func(base vfs.FS, name string) error {
				if strings.HasSuffix(name, RecordFile+".tmp") {
					return errors.New("read-only filesystem")
				}
				return base.Remove(name)
			},
		}
		_, err := Claim(t.Context(), ClaimConfig{
			Store: objstore.NewMem(), URL: "mem://dest", Records: newClaimRecords(faultFS, dir),
			FS: faultFS, Dir: dir, Clock: clock.Real{},
		})
		if !errors.Is(err, diskerr.ErrWriteFailed) {
			t.Fatalf("Claim with stale-tmp remove failure = %v, want ErrWriteFailed", err)
		}
		if _, isDest := errors.AsType[*DestinationError](err); isDest {
			t.Fatalf("stale-tmp remove failure wrapped as *DestinationError: %v", err)
		}
	})
}
