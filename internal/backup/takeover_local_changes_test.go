package backup

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

func seedRestoredWithLocalChange(t *testing.T, changeAt time.Time) (store objstore.Store, destName string, host *fakeHost, rs *RecordStore) {
	t.Helper()
	store, _, _, tCut := seedProdWithOneWrite(t)
	destName = urlOf(store)
	host, _ = restoreIntoFakeHost(t, store, opt.Some(tCut), newFakeClock(changeAt))
	rs = NewRecordStore(host)
	if err := rs.MarkLocalChange(changeAt); err != nil {
		t.Fatalf("MarkLocalChange: %v", err)
	}
	return store, destName, host, rs
}

func TestTakeoverLocalChangesRefusalAndFlagLifecycle(t *testing.T) {
	changeAt := time.Date(2026, 12, 28, 15, 2, 11, 480_000_000, time.UTC)

	t.Run("none_refuses_normal_and_dry_run_before_confirm", func(t *testing.T) {
		store, destName, host, rs := seedRestoredWithLocalChange(t, changeAt)
		for _, dryRun := range []bool{false, true} {
			confirmCalled := false
			_, err := Takeover(t.Context(), TakeoverOptions{
				Store:           store,
				DestinationName: destName,
				DestinationURL:  "s3://my-bucket/prod",
				DataDir:         "./osmia-rollback",
				Records:         rs,
				Host:            fakeTakeoverHost{t: t, h: host},
				Clock:           host.clk,
				DryRun:          dryRun,
				Confirm: func(TakeoverPlan) (bool, error) {
					confirmCalled = true
					return true, nil
				},
			})
			lce, ok := errors.AsType[*LocalChangesError](err)
			if !ok {
				t.Fatalf("dryRun=%t err = %T (%v), want *LocalChangesError", dryRun, err, err)
			}
			if confirmCalled {
				t.Fatalf("dryRun=%t called Confirm before refusing", dryRun)
			}
			want := "data directory \"./osmia-rollback\" was changed by a client after the restore (first change at 2026-12-28T15:02:11.480Z)\n  To take over with these changes:\n    osmia takeover --to 's3://my-bucket/prod' --data-dir './osmia-rollback' --allow-local-changes\n  To take over without them, restore again into a new directory."
			if lce.Error() != want {
				t.Fatalf("error =\n%s\nwant:\n%s", lce.Error(), want)
			}
		}
	})

	t.Run("cancel_in_sending_requires_flag_again", func(t *testing.T) {
		store, destName, host, rs := seedRestoredWithLocalChange(t, changeAt)
		ctx, cancel := context.WithCancel(t.Context())
		_, err := Takeover(ctx, TakeoverOptions{
			Store:             store,
			DestinationName:   destName,
			DestinationURL:    "s3://my-bucket/prod",
			DataDir:           "./osmia-rollback",
			Records:           rs,
			Host:              fakeTakeoverHost{t: t, h: host},
			Clock:             host.clk,
			AllowLocalChanges: true,
			Yes:               true,
			Hook: func(st TakeoverHookStage) {
				if st == TakeoverHookAfterSendingSaved {
					cancel()
				}
			},
		})
		if err == nil {
			t.Fatal("expected cancel while sending")
		}
		_, err = Takeover(t.Context(), TakeoverOptions{
			Store:           store,
			DestinationName: destName,
			DestinationURL:  "s3://my-bucket/prod",
			DataDir:         "./osmia-rollback",
			Records:         rs,
			Host:            fakeTakeoverHost{t: t, h: host},
			Clock:           host.clk,
			Yes:             true,
		})
		if _, ok := errors.AsType[*LocalChangesError](err); !ok {
			t.Fatalf("retry without flag after sending cancel = %T (%v), want *LocalChangesError", err, err)
		}

		// Sending state in dry-run is preserved and still refuses without flag.
		if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
			rec.Takeover = backupfmt.TakeoverSending{Draft: backupfmt.TakeoverDraft{
				URL:           destName,
				DestinationID: backupfmt.DestinationIDOf(makeItemID(t, 1)),
				LastItemIndex: 1,
				LastItemID:    makeItemID(t, 1),
				HistoryID:     makeHistoryID(t, 9),
				Summary: backupfmt.TakeoverSummary{
					DatabaseID:            host.history.DatabaseID(),
					PreviousHistoryNumber: 1,
					HistoryNumber:         2,
					HistoryID:             makeHistoryID(t, 9),
					Parent:                backupfmt.TakeoverNoParent{Reason: backupfmt.TakeoverNoCutNoCommit},
					SourceKind:            backupfmt.TakeoverSourceRestored,
					ShardCount:            1,
				},
			}}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		_, err = Takeover(t.Context(), TakeoverOptions{
			Store:           store,
			DestinationName: destName,
			DestinationURL:  "s3://my-bucket/prod",
			DataDir:         "./osmia-rollback",
			Records:         rs,
			Host:            fakeTakeoverHost{t: t, h: host},
			Clock:           host.clk,
			DryRun:          true,
		})
		if _, ok := errors.AsType[*LocalChangesError](err); !ok {
			t.Fatalf("dry-run in sending without flag = %T (%v), want *LocalChangesError", err, err)
		}
		rec, _ := rs.Get()
		if _, stillSending := rec.Takeover.(backupfmt.TakeoverSending); !stillSending {
			t.Fatalf("dry-run cleared TakeoverSending: %T", rec.Takeover)
		}
	})

	t.Run("asked_and_won_need_no_flag", func(t *testing.T) {
		store, destName, host, rs := seedRestoredWithLocalChange(t, changeAt)
		ctx, cancel := context.WithCancel(t.Context())
		_, err := Takeover(ctx, TakeoverOptions{
			Store:             store,
			DestinationName:   destName,
			DestinationURL:    "s3://my-bucket/prod",
			DataDir:           "./osmia-rollback",
			Records:           rs,
			Host:              fakeTakeoverHost{t: t, h: host},
			Clock:             host.clk,
			AllowLocalChanges: true,
			Yes:               true,
			Hook: func(st TakeoverHookStage) {
				if st == TakeoverHookAfterAskedSaved {
					cancel()
				}
			},
		})
		if err == nil {
			t.Fatal("expected cancel after asked saved")
		}
		res, err := Takeover(t.Context(), TakeoverOptions{
			Store:           store,
			DestinationName: destName,
			DestinationURL:  "s3://my-bucket/prod",
			DataDir:         "./osmia-rollback",
			Records:         rs,
			Host:            fakeTakeoverHost{t: t, h: host},
			Clock:           host.clk,
			Yes:             true,
		})
		if err != nil {
			t.Fatalf("resume asked without flag: %v", err)
		}
		if got, ok := res.Plan.FirstLocalChange.Get(); !ok || !got.Equal(changeAt) {
			t.Fatalf("asked FirstLocalChange = (%v, %t), want %v", got, ok, changeAt)
		}
		// Won state also needs no flag.
		wonRes, err := Takeover(t.Context(), TakeoverOptions{
			Store:           store,
			DestinationName: destName,
			DestinationURL:  "s3://my-bucket/prod",
			DataDir:         "./osmia-rollback",
			Records:         rs,
			Host:            fakeTakeoverHost{t: t, h: host},
			Clock:           host.clk,
			Yes:             true,
		})
		if err != nil {
			t.Fatalf("check won without flag: %v", err)
		}
		if got, ok := wonRes.Plan.FirstLocalChange.Get(); !ok || !got.Equal(changeAt) {
			t.Fatalf("won FirstLocalChange = (%v, %t), want %v", got, ok, changeAt)
		}
	})

	t.Run("lost_takeover_keeps_source_and_mark", func(t *testing.T) {
		store, destName, host, rs := seedRestoredWithLocalChange(t, changeAt)
		firstOpt, err := ledger.ReadFirstItem(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		first, ok := firstOpt.Get()
		if !ok {
			t.Fatal("missing log/1")
		}
		destID := backupfmt.DestinationIDOf(first.Item.ItemID())
		_, err = Takeover(t.Context(), TakeoverOptions{
			Store:             store,
			DestinationName:   destName,
			DestinationURL:    "s3://my-bucket/prod",
			DataDir:           "./osmia-rollback",
			Records:           rs,
			Host:              fakeTakeoverHost{t: t, h: host},
			Clock:             host.clk,
			AllowLocalChanges: true,
			Yes:               true,
			Hook: func(st TakeoverHookStage) {
				if st == TakeoverHookBeforeSwitchCreate {
					otherHist, _ := ids.NewHistoryID(strings.NewReader("0123456789abcdef"))
					otherID, _ := ids.NewDatabaseHistory(host.history.DatabaseID(), 2, otherHist)
					p := backupfmt.Place{History: 2, Seq: 1}
					writeLogItem(t, store, destID, 2, backupfmt.StartItem{
						Version:   backupfmt.LogItemVersion,
						ID:        makeItemID(t, 77),
						WrittenAt: backupfmt.UnixNanos(host.clk.WallNow().Time().UnixNano()),
						Identity:  otherID,
						Current:   backupfmt.HistoryRef{Index: 2, ID: otherHist},
						Floor:     opt.Some(backupfmt.Floor{Closed: p, Oldest: p, OldestTime: backupfmt.UnixNanos(host.clk.WallNow().Time().UnixNano())}),
					})
				}
			},
		})
		if err == nil || !strings.Contains(err.Error(), "takeover lost") {
			t.Fatalf("lost takeover err = %v, want takeover lost", err)
		}
		rec, err := rs.Get()
		if err != nil {
			t.Fatal(err)
		}
		src, hasSrc := rec.Source.Get()
		if !hasSrc {
			t.Fatal("lost takeover cleared Source")
		}
		if mark, hasMark := src.FirstLocalChange.Get(); !hasMark || mark != backupfmt.UnixNanos(changeAt.UnixNano()) {
			t.Fatalf("lost takeover mark = (%d, %t), want %d", mark, hasMark, changeAt.UnixNano())
		}
	})

	t.Run("close_retries_same_run_without_reask_but_stop_after_close_requires_flag", func(t *testing.T) {
		store, destName, host, rs := seedRestoredWithLocalChange(t, changeAt)
		firstOpt, err := ledger.ReadFirstItem(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		first, _ := firstOpt.Get()
		destID := backupfmt.DestinationIDOf(first.Item.ItemID())
		p := backupfmt.Place{History: 1, Seq: 1}
		fl := backupfmt.Floor{Closed: p, Oldest: p, OldestTime: backupfmt.UnixNanos(host.clk.WallNow().Time().UnixNano())}
		injected := false
		confirms := 0
		res, err := Takeover(t.Context(), TakeoverOptions{
			Store:             store,
			DestinationName:   destName,
			DestinationURL:    "s3://my-bucket/prod",
			DataDir:           "./osmia-rollback",
			Records:           rs,
			Host:              fakeTakeoverHost{t: t, h: host},
			Clock:             host.clk,
			AllowLocalChanges: true,
			Confirm: func(plan TakeoverPlan) (bool, error) {
				confirms++
				if got, ok := plan.FirstLocalChange.Get(); !ok || !got.Equal(changeAt) {
					t.Fatalf("plan FirstLocalChange = (%v, %t), want %v", got, ok, changeAt)
				}
				return true, nil
			},
			Hook: func(st TakeoverHookStage) {
				if st == TakeoverHookBeforeSwitchCreate && !injected {
					injected = true
					writeLogItem(t, store, destID, 2, backupfmt.CloseItem{
						Version:   backupfmt.LogItemVersion,
						ID:        makeItemID(t, 88),
						WrittenAt: backupfmt.UnixNanos(host.clk.WallNow().Time().UnixNano()),
						Identity:  first.Item.ItemIdentity(),
						Current:   first.Item.ItemCurrent(),
						Floor:     fl,
						Retention: backupfmt.DurationNanos(time.Hour),
					})
				}
			},
		})
		if err != nil {
			t.Fatalf("takeover across Close: %v", err)
		}
		if confirms != 1 {
			t.Fatalf("Confirm called %d times across Close retry, want 1", confirms)
		}
		if got, ok := res.Plan.FirstLocalChange.Get(); !ok || !got.Equal(changeAt) {
			t.Fatalf("result FirstLocalChange = (%v, %t), want %v", got, ok, changeAt)
		}

		// Now stop right after Close is saved, before the new draft is saved.
		store2, destName2, host2, rs2 := seedRestoredWithLocalChange(t, changeAt)
		firstOpt2, err := ledger.ReadFirstItem(t.Context(), store2)
		if err != nil {
			t.Fatal(err)
		}
		first2, _ := firstOpt2.Get()
		destID2 := backupfmt.DestinationIDOf(first2.Item.ItemID())
		ctx2, cancel2 := context.WithCancel(t.Context())
		injected2 := false
		_, err = Takeover(ctx2, TakeoverOptions{
			Store:             store2,
			DestinationName:   destName2,
			DestinationURL:    "s3://my-bucket/prod",
			DataDir:           "./osmia-rollback",
			Records:           rs2,
			Host:              fakeTakeoverHost{t: t, h: host2},
			Clock:             host2.clk,
			AllowLocalChanges: true,
			Yes:               true,
			Hook: func(st TakeoverHookStage) {
				if st == TakeoverHookBeforeSwitchCreate && !injected2 {
					injected2 = true
					writeLogItem(t, store2, destID2, 2, backupfmt.CloseItem{
						Version:   backupfmt.LogItemVersion,
						ID:        makeItemID(t, 89),
						WrittenAt: backupfmt.UnixNanos(host2.clk.WallNow().Time().UnixNano()),
						Identity:  first2.Item.ItemIdentity(),
						Current:   first2.Item.ItemCurrent(),
						Floor:     fl,
						Retention: backupfmt.DurationNanos(time.Hour),
					})
				}
				if st == TakeoverHookAfterClosedSaved {
					cancel2()
				}
			},
		})
		if err == nil {
			t.Fatal("expected cancel after Close saved")
		}
		// Next run without --allow-local-changes MUST be refused.
		_, err = Takeover(t.Context(), TakeoverOptions{
			Store:           store2,
			DestinationName: destName2,
			DestinationURL:  "s3://my-bucket/prod",
			DataDir:         "./osmia-rollback",
			Records:         rs2,
			Host:            fakeTakeoverHost{t: t, h: host2},
			Clock:           host2.clk,
			Yes:             true,
		})
		if _, ok := errors.AsType[*LocalChangesError](err); !ok {
			t.Fatalf("next run without flag after stop post-Close = %T (%v), want *LocalChangesError", err, err)
		}
	})

	t.Run("production_directory_never_needs_flag", func(t *testing.T) {
		store, host, _, _ := seedProdWithOneWrite(t)
		res, err := Takeover(t.Context(), TakeoverOptions{
			Store:           store,
			DestinationName: urlOf(store),
			DestinationURL:  "s3://my-bucket/prod",
			DataDir:         "/prod",
			Records:         NewRecordStore(host),
			Host:            fakeTakeoverHost{t: t, h: host},
			Clock:           host.clk,
			Yes:             true,
		})
		if err != nil {
			t.Fatalf("production takeover without flag: %v", err)
		}
		if res.Plan.FirstLocalChange.IsSome() {
			t.Fatalf("production FirstLocalChange = %v, want none", res.Plan.FirstLocalChange)
		}
	})
}
