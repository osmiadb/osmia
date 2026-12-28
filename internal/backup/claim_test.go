package backup

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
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
		ownerDir := t.TempDir()
		ownerID, err := Claim(t.Context(), ClaimConfig{
			Store: mem, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, ownerDir),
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
			Store: mem, URL: "mem://dest", Records: newClaimRecords(vfs.OS{}, dir),
			FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
		})
		destErr, ok := errors.AsType[*DestinationError](err)
		if !ok || !strings.Contains(destErr.Error(), ownerID.DatabaseID().String()) || !strings.Contains(destErr.Error(), "osmia restore") || !strings.Contains(destErr.Error(), "--backup-url") {
			t.Fatalf("foreign Claim = %v, want *DestinationError with DB ID %s, osmia restore, and --backup-url", err, ownerID.DatabaseID())
		}
		assertDirNames(t, vfs.OS{}, dir, "lost+found")
	})

	t.Run("old_format_marker_refuses_with_id_and_restore_hint", func(t *testing.T) {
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
		if !ok || !strings.Contains(destErr.Error(), ownerID.DatabaseID().String()) || !strings.Contains(destErr.Error(), "old format") || !strings.Contains(destErr.Error(), "osmia restore") {
			t.Fatalf("old format Claim = %v, want *DestinationError with DB ID, old format, and osmia restore", err)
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
		if !ok || !strings.Contains(destErr.Error(), "log item 1") || !strings.Contains(destErr.Error(), k2.String()) {
			t.Fatalf("Claim with missing log/1 = %v, want *DestinationError naming log item 1 and %s", err, k2)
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
	hasOpen, err := newClaimRecords(vfs.OS{}, dir).HasOpenStart()
	if err != nil || !hasOpen {
		t.Fatalf("HasOpenStart after lost answer = (%v, %v), want (true, nil)", hasOpen, err)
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
	hasOpen, err = newClaimRecords(vfs.OS{}, dir).HasOpenStart()
	if err != nil || !hasOpen {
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
