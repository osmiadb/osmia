package ledger

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

type failKeyStore struct {
	objstore.Reader
	triggerKey string
	tripped    bool
	err        error
}

func (s *failKeyStore) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if s.tripped {
		return nil, s.err
	}
	if key.String() == s.triggerKey {
		s.tripped = true
		return nil, s.err
	}
	return s.Reader.Get(ctx, key)
}

func TestSettleAskedReadFailureAfterOtherStartReturnsLost(t *testing.T) {
	db := dbID(t, 1)
	h1 := historyID(t, 1)
	h2Own := historyID(t, 2)
	h2Other := historyID(t, 3)
	dh1, err := ids.NewDatabaseHistory(db, 1, h1)
	if err != nil {
		t.Fatal(err)
	}
	dh2Own, err := ids.NewDatabaseHistory(db, 2, h2Own)
	if err != nil {
		t.Fatal(err)
	}
	dh2Other, err := ids.NewDatabaseHistory(db, 2, h2Other)
	if err != nil {
		t.Fatal(err)
	}
	at := backupfmt.UnixNanos(time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC).UnixNano())
	st1 := backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID(t, 1),
		WrittenAt: at,
		Identity:  dh1,
		Current:   backupfmt.HistoryRef{Index: 1, ID: h1},
	}
	dest := backupfmt.DestinationIDOf(st1.ID)

	t.Run("other_start_at_switch_index_then_next_read_fails", func(t *testing.T) {
		store := objstore.NewMem()
		writeItem(t, store, 1, st1)
		otherStart := backupfmt.StartItem{
			Version:   backupfmt.LogItemVersion,
			ID:        itemID(t, 20),
			WrittenAt: at,
			Identity:  dh2Other,
			Current:   backupfmt.HistoryRef{Index: 2, ID: h2Other},
			Floor: opt.Some(backupfmt.Floor{
				Closed:     backupfmt.Place{History: 2, Seq: 1},
				Oldest:     backupfmt.Place{History: 2, Seq: 1},
				OldestTime: at,
			}),
		}
		writeItem(t, store, 2, otherStart)
		ownStart := backupfmt.StartItem{
			Version:   backupfmt.LogItemVersion,
			ID:        itemID(t, 10),
			WrittenAt: at,
			Identity:  dh2Own,
			Current:   backupfmt.HistoryRef{Index: 2, ID: h2Own},
		}
		draft := backupfmt.TakeoverDraft{
			URL:           `file dir="/b"`,
			DestinationID: dest,
			LastItemIndex: 1,
			LastItemID:    st1.ID,
			HistoryID:     h2Own,
			Summary: backupfmt.TakeoverSummary{
				DatabaseID:            db,
				PreviousHistoryNumber: 1,
				HistoryNumber:         2,
				HistoryID:             h2Own,
				SourceKind:            backupfmt.TakeoverSourceExisting,
				Parent:                backupfmt.TakeoverNoParent{Reason: backupfmt.TakeoverNoCutNoCommit},
			},
		}
		k3, err := backupfmt.ItemKey(3, dest)
		if err != nil {
			t.Fatal(err)
		}
		failing := &failKeyStore{Reader: store, triggerKey: k3.String(), err: objstore.ErrUnreachable}
		out := SettleAsked(t.Context(), failing, draft, ownStart)
		lost, ok := out.(OutcomeLost)
		if !ok {
			t.Fatalf("SettleAsked = %T (%+v), want OutcomeLost", out, out)
		}
		if by, has := lost.ByHistory.Get(); !has || by != 2 {
			t.Fatalf("OutcomeLost.ByHistory = (%d, %t), want (2, true)", by, has)
		}
	})

	t.Run("close_at_switch_index_then_other_start_then_next_read_fails", func(t *testing.T) {
		store := objstore.NewMem()
		writeItem(t, store, 1, st1)
		cl2 := backupfmt.CloseItem{
			Version:   backupfmt.LogItemVersion,
			ID:        itemID(t, 19),
			WrittenAt: at,
			Identity:  dh1,
			Current:   backupfmt.HistoryRef{Index: 1, ID: h1},
			Floor: backupfmt.Floor{
				Closed:     backupfmt.Place{History: 1, Seq: 1},
				Oldest:     backupfmt.Place{History: 1, Seq: 1},
				OldestTime: at,
			},
			Retention: backupfmt.DurationNanos(time.Hour),
		}
		writeItem(t, store, 2, cl2)
		otherStart := backupfmt.StartItem{
			Version:   backupfmt.LogItemVersion,
			ID:        itemID(t, 21),
			WrittenAt: at,
			Identity:  dh2Other,
			Current:   backupfmt.HistoryRef{Index: 3, ID: h2Other},
			Floor: opt.Some(backupfmt.Floor{
				Closed:     backupfmt.Place{History: 3, Seq: 1},
				Oldest:     backupfmt.Place{History: 3, Seq: 1},
				OldestTime: at,
			}),
		}
		writeItem(t, store, 3, otherStart)
		ownStart := backupfmt.StartItem{
			Version:   backupfmt.LogItemVersion,
			ID:        itemID(t, 11),
			WrittenAt: at,
			Identity:  dh2Own,
			Current:   backupfmt.HistoryRef{Index: 2, ID: h2Own},
		}
		draft := backupfmt.TakeoverDraft{
			URL:           `file dir="/b"`,
			DestinationID: dest,
			LastItemIndex: 1,
			LastItemID:    st1.ID,
			HistoryID:     h2Own,
			Summary: backupfmt.TakeoverSummary{
				DatabaseID:            db,
				PreviousHistoryNumber: 1,
				HistoryNumber:         2,
				HistoryID:             h2Own,
				SourceKind:            backupfmt.TakeoverSourceExisting,
				Parent:                backupfmt.TakeoverNoParent{Reason: backupfmt.TakeoverNoCutNoCommit},
			},
		}
		k4, err := backupfmt.ItemKey(4, dest)
		if err != nil {
			t.Fatal(err)
		}
		failing := &failKeyStore{Reader: store, triggerKey: k4.String(), err: objstore.ErrUnreachable}
		out := SettleAsked(t.Context(), failing, draft, ownStart)
		lost, ok := out.(OutcomeLost)
		if !ok {
			t.Fatalf("SettleAsked = %T (%+v), want OutcomeLost", out, out)
		}
		if by, has := lost.ByHistory.Get(); !has || by != 2 {
			t.Fatalf("OutcomeLost.ByHistory = (%d, %t), want (2, true)", by, has)
		}
	})
}

func TestChoosePropagatesLastItemFromErrorForRestoredSource(t *testing.T) {
	store := objstore.NewMem()
	db := dbID(t, 1)
	h1 := historyID(t, 1)
	dh1, err := ids.NewDatabaseHistory(db, 1, h1)
	if err != nil {
		t.Fatal(err)
	}
	at := backupfmt.UnixNanos(time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC).UnixNano())
	st1 := backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID(t, 1),
		WrittenAt: at,
		Identity:  dh1,
		Current:   backupfmt.HistoryRef{Index: 1, ID: h1},
	}
	writeItem(t, store, 1, st1)
	dest := backupfmt.DestinationIDOf(st1.ID)

	rDB := dbID(t, 9)
	rHist := historyID(t, 9)
	rOwn, err := ids.NewDatabaseHistory(rDB, 1, rHist)
	if err != nil {
		t.Fatal(err)
	}
	var c1 [backupfmt.CommitIDSize]byte
	c1[0] = 0x55
	c1ID, err := backupfmt.CommitIDFromBytes(c1[:])
	if err != nil {
		t.Fatal(err)
	}
	recBytes, err := encodeRecord(backupfmt.BackupRecord{
		Version:  backupfmt.BackupRecordVersion,
		Takeover: backupfmt.TakeoverNone{},
		Source: opt.Some(backupfmt.BackupSource{
			DestinationID: dest,
			DatabaseID:    db,
			Current:       backupfmt.HistoryRef{Index: 1, ID: h1},
			Cut: backupfmt.Cut{
				History:  backupfmt.HistoryRef{Index: 1, ID: h1},
				Seq:      1,
				CommitID: c1ID,
				ToTime:   at,
			},
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	k2, err := backupfmt.ItemKey(2, dest)
	if err != nil {
		t.Fatal(err)
	}
	sentinelErr := errors.New("transient read failure on log item 2")
	failing := &failKeyStore{Reader: store, triggerKey: k2.String(), err: sentinelErr}
	err = New(failStore{Store: store, r: failing}, NewRecordStore(&dir{data: recBytes}), "test://x").Boot(t.Context(), rOwn, time.Unix(0, int64(at)).UTC())
	if !errors.Is(err, sentinelErr) {
		t.Fatalf("Boot err = %v, want wrapped %v (must not silently fall through to classifyDestination)", err, sentinelErr)
	}
}

type failStore struct {
	objstore.Store
	r objstore.Reader
}

func (s *failKeyStore) GetRange(ctx context.Context, key backupfmt.ObjectKey, off, length int64) ([]byte, error) {
	if s.tripped {
		return nil, s.err
	}
	if key.String() == s.triggerKey {
		s.tripped = true
		return nil, s.err
	}
	return s.Reader.GetRange(ctx, key, off, length)
}

func (s failStore) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	return s.r.Get(ctx, key)
}

func (s failStore) GetRange(ctx context.Context, key backupfmt.ObjectKey, off, length int64) ([]byte, error) {
	return s.r.GetRange(ctx, key, off, length)
}

func TestIdentityConflictErrorsNameDatabaseAndHistoryNumbers(t *testing.T) {
	db := dbID(t, 1)
	dh1, err := ids.NewDatabaseHistory(db, 1, historyID(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	dh2, err := ids.NewDatabaseHistory(db, 2, historyID(t, 2))
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range []string{
		(&SupersededError{Found: dh2, Own: dh1}).Error(),
		(&OtherBranchError{Found: dh2, Own: dh1}).Error(),
	} {
		for _, want := range []string{db.String(), "history 2 (own history 1)"} {
			if !strings.Contains(msg, want) {
				t.Errorf("message %q missing %q", msg, want)
			}
		}
	}
}
