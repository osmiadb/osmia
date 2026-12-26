package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// holdLog is a Journal that can hold the commit of its entries. After hold,
// the next entry that Append takes and each entry after it stay uncommitted
// until release: CommittedLSN and ReadLSN stay before them, WaitCommitted waits for
// release, and Run passes none of them to the State Machine. So the entry is
// appended, and no reader reads it, as an entry that waits for the sync of
// the Journal. Its methods are safe for concurrent use.
type holdLog struct {
	journal.Log
	// appended gets the LSN of the first held entry when Append takes it,
	// and 0 from gaveUp.
	appended chan logentry.LSN

	mu sync.Mutex
	// from is the LSN of the first held entry, or 0 before hold.
	from logentry.LSN
	// released is closed at release.
	released chan struct{}
}

func newHoldLog() *holdLog {
	return &holdLog{appended: make(chan logentry.LSN, 2), released: make(chan struct{})}
}

// hold holds the commit of the next entry that Append takes, and of each
// entry after it.
func (h *holdLog) hold() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.from = h.Log.CommittedLSN() + 1
}

// release commits the held entries. A call after the first does nothing.
func (h *holdLog) release() {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.released:
	default:
		close(h.released)
	}
}

// gaveUp tells the reader of appended that no held entry comes.
func (h *holdLog) gaveUp() { h.appended <- 0 }

// held reports whether the entry at lsn waits for release.
func (h *holdLog) held(lsn logentry.LSN) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.released:
		return false
	default:
		return h.from != 0 && lsn >= h.from
	}
}

func (h *holdLog) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	res, err := h.Log.Append(ctx, data)
	if err != nil {
		return nil, err
	}
	var ticket logentry.Ticket
	switch v := res.(type) {
	case logentry.Accepted:
		ticket = v.Ticket
	case logentry.Full:
		return res, nil
	default:
		panic(fmt.Sprintf("holdLog.Append: unexpected result %T", res))
	}
	h.mu.Lock()
	first := ticket.LSN() == h.from
	h.mu.Unlock()
	if first {
		h.appended <- ticket.LSN()
	}
	return res, nil
}

func (h *holdLog) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	if h.held(ticket.LSN()) {
		<-h.released
	}
	return h.Log.WaitCommitted(ctx, ticket)
}

func (h *holdLog) CommittedLSN() logentry.LSN {
	lsn := h.Log.CommittedLSN()
	if h.held(lsn) {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.from - 1
	}
	return lsn
}

func (h *holdLog) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	lsn, err := h.Log.ReadLSN(ctx)
	if err != nil || !h.held(lsn) {
		return lsn, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.from - 1, nil
}

func (h *holdLog) Run(ctx context.Context, sm journal.StateMachine) error {
	return h.Log.Run(ctx, heldMachine{StateMachine: sm, h: h})
}

// heldMachine is the State Machine that a holdLog passes its entries to: it
// applies a held entry after release.
type heldMachine struct {
	journal.StateMachine
	h *holdLog
}

func (m heldMachine) Apply(ticket logentry.Ticket, data []byte) error {
	if m.h.held(ticket.LSN()) {
		<-m.h.released
	}
	return m.StateMachine.Apply(ticket, data)
}

// waitHook is the Storage of a shard that calls before with the LSN of each
// wait for its State Machine.
type waitHook struct {
	Storage
	before func(logentry.LSN)
}

func (s waitHook) Wait(lsn logentry.LSN) <-chan struct{} {
	s.before(lsn)
	return s.Storage.Wait(lsn)
}

// A tenant request that reads a SHARED table reads the write of the Global
// Shard that set lim to 43, so it reads each tenant write that read lim
// before that write too. The router of the harness runs the two writes when
// the request caught up the catalog of the Global Shard: after it pinned its
// snapshot of the Tenant Shard, and before it pins the snapshot of the
// SHARED tables. The tenant write is committed in one case, and appended
// without its commit in the other, as an entry that waits for the sync of
// the Journal; the commit comes while the request waits for the ticket of
// the tenant write.
func TestASharedReadSeesEachTenantWriteBeforeTheShard0WriteThatItSees(t *testing.T) {
	// tn is the tenant acme in the catalog of the shards of each run, which
	// the run sets.
	var tn tenant.Key
	// Each read returns the lim of the SHARED row and the number of the
	// tenant rows.
	reads := []struct {
		name string
		read func(ctx context.Context, gProc, tProc *Processor) (int64, int64, error)
	}{
		{"ExecuteTx", func(ctx context.Context, _, tProc *Processor) (int64, int64, error) {
			res, err := executeTx(tProc, ctx, tn, []Step{
				{SQL: "SELECT lim FROM plans WHERE id = 1"},
				{SQL: "SELECT COUNT(*) FROM items"},
			}, nil, nil)
			if err != nil {
				return 0, 0, err
			}
			return res[0].Rows[0][0].AsInt64(), res[1].Rows[0][0].AsInt64(), nil
		}},
		{"Query", func(ctx context.Context, gProc, _ *Processor) (int64, int64, error) {
			rows := &queryRows{}
			if err := gProc.Query(ctx, tn, "SELECT lim, (SELECT COUNT(*) FROM items) FROM plans WHERE id = 1", nil, rows); err != nil {
				return 0, 0, err
			}
			return rows.Rows[0][0].AsInt64(), rows.Rows[0][1].AsInt64(), nil
		}},
		{"QueryOnTheTenantShard", func(ctx context.Context, _, tProc *Processor) (int64, int64, error) {
			rows := &queryRows{}
			if err := tProc.Query(ctx, tn, "SELECT lim, (SELECT COUNT(*) FROM items) FROM plans WHERE id = 1", nil, rows); err != nil {
				return 0, 0, err
			}
			return rows.Rows[0][0].AsInt64(), rows.Rows[0][1].AsInt64(), nil
		}},
	}
	for _, appendedOnly := range []bool{false, true} {
		for _, r := range reads {
			name := r.name + "/committed"
			if appendedOnly {
				name = r.name + "/appended"
			}
			t.Run(name, func(t *testing.T) {
				log := newHoldLog()
				// heldEntry is true after the tenant write appended its
				// entry, which waits for release.
				var heldEntry atomic.Bool
				gProc, tProc, router := startTwoShards(t, twoShards{
					tenantLog: log,
					tenantWait: func(lsn logentry.LSN) {
						if log.held(lsn) {
							log.release()
						}
					},
					ticketWait: func() {
						if heldEntry.Load() {
							log.release()
						}
					},
				})
				t.Cleanup(log.release)
				var err error
				if tn, err = tkString(tProc, "acme"); err != nil {
					t.Fatal(err)
				}
				tenantWrite := func(ctx context.Context) error {
					_, err := executeTx(tProc, ctx, tn, []Step{
						{SQL: "SELECT lim FROM plans WHERE id = 1"},
						{SQL: "INSERT INTO items (id, v) VALUES (7, 42)"},
					}, nil, nil)
					return err
				}
				var writer *testworkers.Calls
				var fired atomic.Bool
				router.catchUp = func(ctx context.Context, _ logentry.LSN, shardIDs ...ids.ShardID) error {
					if !slices.Equal(shardIDs, []ids.ShardID{shardmap.GlobalID}) || !fired.CompareAndSwap(false, true) {
						return nil
					}
					if appendedOnly {
						log.hold()
						writer = testworkers.Start(1, func(int) error {
							err := tenantWrite(t.Context())
							log.gaveUp()
							return err
						})
						if <-log.appended == 0 {
							return errors.New("the tenant write ended before it appended its entry")
						}
						heldEntry.Store(true)
					} else if err := tenantWrite(ctx); err != nil {
						return fmt.Errorf("the tenant write: %w", err)
					}
					if _, err := executeTx(gProc, ctx, tenant.Key{}, []Step{{SQL: "UPDATE plans SET lim = 43 WHERE id = 1"}}, nil, nil); err != nil {
						return fmt.Errorf("the write of Shard 0: %w", err)
					}
					return nil
				}
				lim, n, err := r.read(t.Context(), gProc, tProc)
				log.release()
				if writer != nil {
					if werr := writer.Wait(); werr != nil {
						t.Errorf("the tenant write: %v", werr)
					}
				}
				if err != nil {
					t.Fatalf("the read: %v", err)
				}
				if !fired.Load() {
					t.Fatal("the read did not catch up the catalog of Shard 0")
				}
				if lim != 43 || n != 1 {
					t.Fatalf("the read got lim %d and %d tenant rows, want lim 43 and the 1 row of the tenant write that read lim before the write of Shard 0", lim, n)
				}
			})
		}
	}
}

// When the snapshot of the Data Shard that alignSharedSnapshot pins after the
// snapshot of Shard 0 has a newer catalog than the snapshot that need decided
// on, alignSharedSnapshot catches Shard 0 up to that catalog, and returns two
// snapshots of it. The router of the harness commits an ALTER TABLE on the
// Data Shard after the first snapshot, and on Shard 0 at its catch-up, at the
// same LSN, so both have the same catalog version.
func TestAlignSharedSnapshotPinsBothAgainWhenTheDataShardMovesToANewCatalog(t *testing.T) {
	gProc, tProc, router := startTwoShardHarness(t, nil)
	tn, err := tkString(tProc, "acme")
	if err != nil {
		t.Fatalf("tenant.Parse: %v", err)
	}
	alter := Step{SQL: "ALTER TABLE plans ADD COLUMN extra INT64 DEFAULT 7"}
	var newVer logentry.LSN
	var caughtUp bool
	router.catchUp = func(ctx context.Context, minVer logentry.LSN, shardIDs ...ids.ShardID) error {
		switch {
		case newVer == 0 && slices.Equal(shardIDs, []ids.ShardID{shardmap.GlobalID}):
			for id := int64(100); mustReadLSN(t, tProc.journal) < mustReadLSN(t, gProc.journal); id++ {
				if _, err := executeTx(tProc, ctx, tn, []Step{{SQL: "INSERT INTO items (id, v) VALUES ($p1, 1)", Params: paramsOf(types.Int64Value(id))}}, nil, nil); err != nil {
					return err
				}
			}
			execLocalDDL(t, tProc, alter)
			newVer = mustReadLSN(t, tProc.journal)
		case newVer != 0 && !caughtUp && minVer >= newVer && slices.Contains(shardIDs, shardmap.GlobalID):
			if got := mustReadLSN(t, gProc.journal); got != newVer-1 {
				return fmt.Errorf("Shard 0 is at LSN %d, and its ALTER TABLE must get the LSN %d of the one of the Data Shard", got, newVer)
			}
			execLocalDDL(t, gProc, alter)
			caughtUp = true
		}
		return nil
	}
	s, err := tProc.snapshot(t.Context(), mustReadLSN(t, tProc.journal), false)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	oldVer := s.CatalogVersion()
	data, shared, err := tProc.sharedRefs.Align(t.Context(), tn, s, 0, func(*snapshots.Handle) (bool, error) { return true, nil })
	if err != nil {
		t.Fatalf("alignSharedSnapshot: %v", err)
	}
	dVer, gVer := data.CatalogVersion(), shared.CatalogVersion()
	if err := errors.Join(data.Close(), shared.Close()); err != nil {
		t.Fatalf("close the snapshots: %v", err)
	}
	if !caughtUp || newVer <= oldVer || dVer != newVer || gVer != newVer {
		t.Fatalf("the snapshots have the catalog versions %d on the Data Shard and %d on Shard 0, want both at %d, the version after %d", dVer, gVer, newVer, oldVer)
	}
}
