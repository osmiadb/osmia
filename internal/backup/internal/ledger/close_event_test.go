package ledger

import (
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
)

type failCommitPutOnce struct {
	objstore.Store
	armed bool
}

func (s *failCommitPutOnce) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if s.armed {
		if obj, ok := backupfmt.ParseHistoryObject(key); ok {
			if _, isCommit := obj.(backupfmt.CommitObject); isCommit {
				s.armed = false
				return objstore.ErrUnreachable
			}
		}
	}
	return s.Store.PutExclusive(ctx, key, data)
}

func writeDifferentRetentionClose(t *testing.T, store objstore.Store, own backupfmt.KnownItem, closed, oldest backupfmt.Place, oldestTime backupfmt.UnixNanos, retention backupfmt.DurationNanos) {
	t.Helper()
	writeItem(t, store, own.Index+1, backupfmt.CloseItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID(t, byte(50+own.Index)),
		WrittenAt: oldestTime + 100,
		Identity:  own.Item.ItemIdentity(),
		Current:   own.Item.ItemCurrent(),
		Floor:     backupfmt.Floor{Closed: closed, Oldest: oldest, OldestTime: oldestTime},
		Retention: retention,
	})
}

func TestOnCloseDeferredUntilBootOrLookSucceeds(t *testing.T) {
	own := identity(t, 1, 1, 1)

	t.Run("refused_boot_by_probe_then_succeeding_boot", func(t *testing.T) {
		store, d := serverAtX(t, own)
		last, ok := mustLastItem(t, store)
		if !ok {
			t.Fatal("missing log item")
		}
		p := backupfmt.Place{History: 1, Seq: 1}
		writeDifferentRetentionClose(t, store, last, p, p, 9, 7200)

		var got []backupfmt.CloseItem
		l := newLedger(t, &overwriteStore{Store: store}, d, "test://x")
		l.SetOnClose(func(c backupfmt.CloseItem) { got = append(got, c) })
		if err := l.Boot(t.Context(), own, now); !errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
			t.Fatalf("Boot = %v, want ErrConditionalCreateUnsupported", err)
		}
		if len(got) != 0 {
			t.Fatalf("refused Boot emitted %d CloseItems, want 0", len(got))
		}

		l2 := newLedger(t, store, d, "test://x")
		l2.SetOnClose(func(c backupfmt.CloseItem) { got = append(got, c) })
		if err := l2.Boot(t.Context(), own, now); err != nil {
			t.Fatalf("succeeding Boot = %v", err)
		}
		if len(got) != 1 || got[0].Retention != 7200 {
			t.Fatalf("succeeding Boot emitted %+v, want 1 CloseItem with retention 7200", got)
		}
	})

	t.Run("refused_boot_by_closed_last_commit", func(t *testing.T) {
		store, d := serverAtX(t, own)
		last, ok := mustLastItem(t, store)
		if !ok {
			t.Fatal("missing log item")
		}
		// Commit 2 and 3 exist in serverAtX; close through seq 4 (after last commit).
		p := backupfmt.Place{History: 1, Seq: 4}
		writeDifferentRetentionClose(t, store, last, p, p, 9, 7200)

		var got []backupfmt.CloseItem
		l := newLedger(t, store, d, "test://x")
		l.SetOnClose(func(c backupfmt.CloseItem) { got = append(got, c) })
		if _, ok := errors.AsType[*OtherWriterError](l.Boot(t.Context(), own, now)); !ok {
			t.Fatal("Boot did not return *OtherWriterError")
		}
		if len(got) != 0 {
			t.Fatalf("refused Boot emitted %d CloseItems, want 0", len(got))
		}
	})

	t.Run("boot_fails_in_commit_settle_after_save_then_retries", func(t *testing.T) {
		store, d := serverAtX(t, own)
		last, ok := mustLastItem(t, store)
		if !ok {
			t.Fatal("missing log item")
		}
		p := backupfmt.Place{History: 1, Seq: 1}
		writeDifferentRetentionClose(t, store, last, p, p, 9, 7200)

		flaky := &failCommitPutOnce{Store: store, armed: true}
		var got []backupfmt.CloseItem
		l := newLedger(t, flaky, d, "test://x")
		l.SetOnClose(func(c backupfmt.CloseItem) { got = append(got, c) })
		if err := l.Boot(t.Context(), own, now); !errors.Is(err, objstore.ErrUnreachable) {
			t.Fatalf("first Boot = %v, want ErrUnreachable", err)
		}
		if len(got) != 0 {
			t.Fatalf("failing Boot emitted %d CloseItems, want 0", len(got))
		}
		if err := l.Boot(t.Context(), own, now); err != nil {
			t.Fatalf("retry Boot = %v", err)
		}
		if len(got) != 1 || got[0].Retention != 7200 {
			t.Fatalf("retry Boot emitted %+v, want 1 CloseItem with retention 7200", got)
		}
	})

	t.Run("look_refused_when_own_commit_closed_emits_nothing", func(t *testing.T) {
		store, d := objstore.NewMem(), &dir{}
		l := mustOpen(t, store, d, own)
		commitWithBase(t, l, 10, 1)
		last, ok := mustLastItem(t, store)
		if !ok {
			t.Fatal("missing log item")
		}
		made, hasMade := l.Made()
		if !hasMade {
			t.Fatal("missing made commit")
		}
		p := backupfmt.Place{History: 1, Seq: made + 1}
		writeDifferentRetentionClose(t, store, last, p, p, 10, 7200)

		var got []backupfmt.CloseItem
		l.SetOnClose(func(c backupfmt.CloseItem) { got = append(got, c) })
		if _, ok := errors.AsType[*OtherWriterError](l.Look(t.Context())); !ok {
			t.Fatal("Look did not return *OtherWriterError")
		}
		if len(got) != 0 {
			t.Fatalf("refused Look emitted %d CloseItems, want 0", len(got))
		}
	})
}

func mustLastItem(t *testing.T, store objstore.Store) (backupfmt.KnownItem, bool) {
	t.Helper()
	lastOpt, err := LastItem(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	return lastOpt.Get()
}
