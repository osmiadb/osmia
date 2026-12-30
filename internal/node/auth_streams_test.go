//go:build osmiatest

package node

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type recordingCatalogObserver struct {
	onApplied func(snap authz.Snapshot, ver ids.CatalogVersion)
}

func (o recordingCatalogObserver) OnCatalogApplied(snap authz.Snapshot, ver ids.CatalogVersion, _ clock.Wall) {
	if o.onApplied != nil {
		o.onApplied(snap, ver)
	}
}

func newTokenHex(t *testing.T) (raw, hexSum string) {
	t.Helper()
	raw, _, err := fencetoken.GenerateStaticToken(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(raw))
	return raw, hex.EncodeToString(sum[:])
}

// TestExecuteCatalogTxWaitsForNotifyMetaCatalogAndEviction proves that
// ExecuteCatalogTx does not return until Meta's journalRun completes
// detachInvalidSubscriptions and notifyMetaCatalog (even after the State
// Machine already published the entry).
func TestExecuteCatalogTxWaitsForNotifyMetaCatalogAndEviction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, lead, codes, _ := openMemNode(t, vfs.NewMem())
		defer func() {
			if err := n.Close(context.Background(), false); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()

		var observerVer ids.CatalogVersion
		var observerSawGen2 bool
		n.RegisterCatalogObserver(recordingCatalogObserver{
			onApplied: func(snap authz.Snapshot, ver ids.CatalogVersion) {
				observerVer = ver
				if tokID := findTokenIDByNameIfExists(t, n, "lin_tok"); tokID != 0 {
					if ent, ok := snap.TokenByID(tokID); ok && ent.Generation == 2 {
						observerSawGen2 = true
					}
				}
			},
		})

		_, hex1 := newTokenHex(t)
		_, hex2 := newTokenHex(t)

		// Pause Meta journalRun strictly after State Machine Apply and before notifyMetaCatalog.
		runLinearCase := func(sql string, checkBefore func(lsn logentry.LSN), checkAfter func()) {
			t.Helper()
			entered := make(chan logentry.LSN, 1)
			release := make(chan struct{})
			once := false
			hook := func(sh *shardUnit, lsn logentry.LSN) {
				if sh == n.meta && !once {
					once = true
					entered <- lsn
					<-release
				}
			}
			n.hooks.beforeDetachInvalid.Store(&hook)
			defer n.hooks.beforeDetachInvalid.Store(nil)

			done := make(chan error, 1)
			w := testworkers.Start(1, func(int) error {
				_, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{{SQL: sql}}, nil, nil)
				done <- err
				return nil
			})
			lsn := <-entered
			if !isClosed(n.meta.machine.Views().Wait(lsn)) {
				t.Fatalf("Meta State Machine did not publish LSN %d before hook", lsn)
			}
			synctest.Wait()
			select {
			case err := <-done:
				close(release)
				t.Fatalf("ExecuteCatalogTx(%q) returned early with %v before notifyMetaCatalog completed", sql, err)
			default:
			}
			checkBefore(lsn)
			close(release)
			if err := <-done; err != nil {
				t.Fatalf("ExecuteCatalogTx(%q): %v", sql, err)
			}
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			checkAfter()
		}

		// Case 1: CREATE TOKEN must not return until AuthSnapshot contains the new token.
		runLinearCase(
			"CREATE TOKEN lin_tok SET role = 'admin', sha256 = '"+hex1+"'",
			func(logentry.LSN) {
				if tokID := findTokenIDByNameIfExists(t, n, "lin_tok"); tokID != 0 {
					if snap, ok := n.AuthSnapshot(); ok {
						if _, found := snap.TokenByID(tokID); found {
							t.Fatal("AuthSnapshot exposed lin_tok before notifyMetaCatalog ran")
						}
					}
				}
			},
			func() {
				tokID := findTokenIDByName(t, n, "lin_tok")
				snap, ok := n.AuthSnapshot()
				if !ok {
					t.Fatal("AuthSnapshot missing after CREATE TOKEN returned")
				}
				if ent, found := snap.TokenByID(tokID); !found || ent.Generation != 1 {
					t.Fatalf("AuthSnapshot after CREATE TOKEN = (%+v, %t), want generation 1", ent, found)
				}
			},
		)

		// Case 2: ALTER TOKEN must not return until catalog observer (eviction path) ran for generation 2.
		prevVer := observerVer
		runLinearCase(
			"ALTER TOKEN lin_tok SET sha256 = '"+hex2+"'",
			func(logentry.LSN) {
				if observerSawGen2 || observerVer != prevVer {
					t.Fatalf("observer ran early before release: ver=%d prev=%d gen2=%t", observerVer, prevVer, observerSawGen2)
				}
			},
			func() {
				if !observerSawGen2 {
					t.Fatalf("observer did not observe generation 2 before ALTER TOKEN returned (ver=%d)", observerVer)
				}
			},
		)
	})
}

func findTokenIDByNameIfExists(t *testing.T, n *Node, name string) ids.ObjectID {
	t.Helper()
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	var found ids.ObjectID
	span := catalog.TokenSpan()
	if err := v.Scan(span.Start, span.End, func(key, value []byte) error {
		id, err := catalog.DecodeTokenKey(key)
		if err != nil {
			return err
		}
		rec, err := catalog.DecodeTokenRecord(value)
		if err != nil {
			return err
		}
		if rec.Name.String() == name {
			found = id
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

// TestMetaWaitAppliedClosesOnStopAndRunExit verifies that metaStorageViews.Wait
// closes waiters taken before exit, returns an already-closed channel after
// exit, and reports stopped from Applied even if the State Machine stays open.
func TestMetaWaitAppliedClosesOnStopAndRunExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Case 1: full Node.Close closes pre-Close waiters and subsequent waits.
		n1, _, codes1, _ := openMemNode(t, vfs.NewMem())
		views1 := metaStorageViews{stateViews: stateViews{n1.meta.machine.Views()}, n: n1}
		target1 := n1.meta.machine.AppliedLSN() + 100
		preClose := views1.Wait(target1)
		if isClosed(preClose) {
			t.Fatalf("Wait(%d) closed before Node.Close", target1)
		}
		if err := n1.Close(context.Background(), false); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if len(*codes1) != 0 {
			t.Fatalf("unexpected halt codes: %v", *codes1)
		}
		if !isClosed(preClose) {
			t.Fatalf("pre-Close Wait(%d) remained open after Node.Close", target1)
		}
		if !isClosed(views1.Wait(target1)) {
			t.Fatalf("post-Close Wait(%d) did not return a closed channel", target1)
		}
		if _, err := views1.Applied(); err == nil {
			t.Fatal("metaStorageViews.Applied() succeeded after Node.Close")
		}

		// Case 2: journalRun exit while State Machine remains open closes waiters
		// and makes metaStorageViews.Applied() report stopped.
		n2, _, codes2, _ := openMemNode(t, vfs.NewMem())
		defer func() {
			if err := n2.Close(context.Background(), false); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes2) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes2)
			}
		}()
		views2 := metaStorageViews{stateViews: stateViews{n2.meta.machine.Views()}, n: n2}
		target2 := n2.meta.machine.AppliedLSN() + 100
		preExit := views2.Wait(target2)
		if isClosed(preExit) {
			t.Fatalf("Wait(%d) closed before journalRun exit", target2)
		}
		n2.meta.run.closeWaits()
		if !isClosed(preExit) {
			t.Fatalf("pre-exit Wait(%d) remained open after closeWaits", target2)
		}
		if !isClosed(views2.Wait(target2)) {
			t.Fatalf("post-exit Wait(%d) did not return a closed channel", target2)
		}
		if _, err := n2.meta.machine.Views().Applied(); err != nil {
			t.Fatalf("State Machine should still be open: %v", err)
		}
		if _, err := views2.Applied(); err == nil {
			t.Fatal("metaStorageViews.Applied() succeeded after journalRun closeWaits")
		}
	})
}
