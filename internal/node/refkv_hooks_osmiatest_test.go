//go:build osmiatest

package node

import (
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/node/internal/refkv"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// refPublish is what a publish of the projection saw: the LSN that it
// published, the floor of the history, and the LSN that the State Machine
// of the Global Shard had published.
type refPublish struct {
	lsn, floor, applied logentry.LSN
}

// recordRefPublishes records each publish of the projection of n, until
// the test ends. The record returns the publishes up to then.
func recordRefPublishes(t *testing.T, n *Node) func() []refPublish {
	var mu sync.Mutex
	var seen []refPublish
	hook := func(root refkv.Root) {
		applied, _ := n.global.machine.Views().Applied()
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, refPublish{lsn: root.Published, floor: n.ref.HistoryFloor(), applied: applied})
	}
	n.ref.SetBeforePublishHook(hook)
	t.Cleanup(func() { n.ref.SetBeforePublishHook(nil) })
	return func() []refPublish {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}
}

// The projection publishes an entry of the Global Shard before the State
// Machine of the Global Shard does. So once a write of a SHARED table
// returns, the projection holds it and its bytes, and a read-only
// transaction of a tenant that begins then reads the SHARED table without
// a conflict.
func TestTheProjectionPublishesAnEntryBeforeTheStateMachine(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	ta, _, _, _ := distinctShardTenants(t, p)
	mustRun(t, p, tenant.Key{}, "CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED")
	publishes := recordRefPublishes(t, n)
	_, before := n.ref.SharedData()
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 10)")
	lsn := n.global.currentAdj().AppendedLSN()
	if published, bytes := n.ref.SharedData(); published < lsn || bytes <= before {
		t.Fatalf("after the INSERT at LSN %d, the projection is at LSN %d with %d bytes, want the LSN and more than %d bytes", lsn, published, bytes, before)
	}
	for _, seen := range publishes() {
		if seen.applied >= seen.lsn {
			t.Fatalf("the projection published LSN %d after the State Machine of the Global Shard published LSN %d", seen.lsn, seen.applied)
		}
	}
	err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: ta, ReadOnly: true, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		_, err := it.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"})
		return queryprocessor.Rollback, err
	})
	if err != nil {
		t.Fatalf("a read-only transaction of a tenant after the INSERT: %v", err)
	}
}

// An install of a snapshot of the Global Shard sets the floor of the
// history of the projection before the projection publishes the installed
// state, so a wait for that state ends on the floor.
func TestAnInstallOnTheGlobalShardSetsTheFloorBeforeItPublishes(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	mustRun(t, p, tenant.Key{}, "CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED", "INSERT INTO plans (id, lim) VALUES (1, 10)")
	publishes := recordRefPublishes(t, n)
	n.global.applyMu.Lock()
	v, err := n.global.machine.Views().View()
	if err != nil {
		n.global.applyMu.Unlock()
		t.Fatal(err)
	}
	_, err = n.installed(n.global, v)
	n.global.applyMu.Unlock()
	if err = errors.Join(err, v.Close()); err != nil {
		t.Fatal(err)
	}
	seen := publishes()
	if len(seen) != 1 || seen[0].lsn != v.LSN() || seen[0].floor < v.LSN() {
		t.Fatalf("the install at LSN %d published %+v, want one publish of the LSN with the floor at it", v.LSN(), seen)
	}
	if err := refMatchesGlobal(n); err != nil {
		t.Fatal(err)
	}
}

// TestRefKVApplyEntryPublishesBeforeRecordingHistoryAndTracksCatalogKeys verifies
// that Store.ApplyEntry writes and publishes the projection view before adding
// the entry's write ranges to the history, and records 0x08/0x09 catalog keys
// so Watch sees SHARED table schema changes and renames.
func TestRefKVApplyEntryPublishesBeforeRecordingHistoryAndTracksCatalogKeys(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	mustRun(t, p, tenant.Key{}, "CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED")
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 10)")

	var mu sync.Mutex
	var seenSizeBefore int64
	var seenRoot refkv.Root
	var captured bool
	sizeBefore := n.ref.HistorySize()
	hook := func(root refkv.Root) {
		mu.Lock()
		defer mu.Unlock()
		if !captured && root.LastRef == root.Published {
			seenRoot = root
			seenSizeBefore = n.ref.HistorySize()
			captured = true
		}
	}
	n.ref.SetBeforePublishHook(hook)
	t.Cleanup(func() { n.ref.SetBeforePublishHook(nil) })

	// Drive an INSERT directly through RefKV with a SHARED row and a catalog
	// Descriptor key (0x08) to verify publish-before-history ordering.
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (2, 20)")
	mu.Lock()
	gotCaptured, gotSizeBefore, gotRoot := captured, seenSizeBefore, seenRoot
	mu.Unlock()
	if !gotCaptured {
		t.Fatal("expected publish hook to observe SHARED write entry")
	}
	if gotSizeBefore != sizeBefore {
		t.Fatalf("history grew before publish: at publish=%d before=%d (root=%+v)", gotSizeBefore, sizeBefore, gotRoot)
	}
	if n.ref.HistorySize() <= sizeBefore {
		t.Fatalf("history did not grow after ApplyEntry: after=%d before=%d", n.ref.HistorySize(), sizeBefore)
	}

	// Verify 0x08 Descriptor and 0x09 Name writes are recorded in RefKV history
	// via ApplyEntry on a standalone test entry.
	snap := n.ref.PublishedLSN()
	descKey := append(keys.Descriptor.Tag(), 0, 0, 0, 0, 0, 0, 0x77, 0x88)
	nameKey := append(keys.Name.Tag(), "public\x00plans_renamed"...)
	raw, err := logentry.EncodeEntry(logentry.Entry{
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: descKey, Value: []byte{}},
			logentry.TableDelete{Key: nameKey},
		},
	})
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	beforeCat := n.ref.HistorySize()
	n.global.applyMu.Lock()
	_, err = n.ref.ApplyEntry(snap+1, raw, func(logentry.LSN, []byte) error { return nil })
	n.global.applyMu.Unlock()
	if err != nil {
		t.Fatalf("ApplyEntry catalog keys: %v", err)
	}
	if n.ref.HistorySize() <= beforeCat {
		t.Fatalf("RefKV history did not record 0x08/0x09 catalog writes: before=%d after=%d", beforeCat, n.ref.HistorySize())
	}
	if r, _, ok := n.refSrc.Check(snap, []commitrequest.Range{commitrequest.Point(descKey)}); !ok || r != commitrequest.Conflict {
		t.Fatalf("RefKV Check(0x08) = (%v, %v), want Conflict", r, ok)
	}
	if r, _, ok := n.refSrc.Check(snap, []commitrequest.Range{commitrequest.Point(nameKey)}); !ok || r != commitrequest.Conflict {
		t.Fatalf("RefKV Check(0x09) = (%v, %v), want Conflict", r, ok)
	}
}
