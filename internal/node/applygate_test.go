package node

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestApplyGateHoldsWriteAndCausalRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target := shardmap.GlobalID
		gate := journaltest.NewApplyGate()
		journals := make(map[ids.ShardID]journal.Log)
		for _, id := range AllShardIDs() {
			l := mem.New()
			if id == target {
				journals[id] = gate.Log(l)
				continue
			}
			journals[id] = l
		}
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:       vfs.NewMem(),
			Dir:      "data",
			Clock:    clock.NewVirtual(clock.Real{}),
			Stop:     h.Stop,
			Journals: journals,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			// Durable nodes drain committed entries via context.Background in Close.
			gate.Release()
			if err := n.Close(context.Background(), false); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()

		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("Lead: %v", err)
		}
		if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
			SQL: "CREATE TABLE gated_items (id INT64, v INT64, PRIMARY KEY (id))",
		}}, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		sh := n.byID[target]
		metaVer, err := n.router.MetaCatalogVersion(t.Context())
		if err != nil {
			t.Fatalf("MetaCatalogVersion: %v", err)
		}
		if err := n.syncer.SyncShardsTo(t.Context(), metaVer, target); err != nil {
			t.Fatalf("SyncShardsTo: %v", err)
		}
		waitTestShardApplied(t, sh, sh.log.CommittedLSN())
		committedBefore := sh.log.CommittedLSN()

		gate.HoldAfter(committedBefore)

		var writeDone atomic.Bool
		writeCh := make(chan error, 1)
		go func() {
			_, werr := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
				SQL: "INSERT INTO gated_items (id, v) VALUES (1, 42)",
			}}, nil, nil)
			writeDone.Store(true)
			writeCh <- werr
		}()
		synctest.Wait()

		if committed, applied := sh.log.CommittedLSN(), sh.machine.AppliedLSN(); committed <= committedBefore || committed <= applied {
			t.Fatalf("after held write: committed=%d applied=%d committedBefore=%d, want committed > committedBefore and committed > applied", committed, applied, committedBefore)
		}
		if writeDone.Load() {
			t.Fatal("write completed while ApplyGate held its LSN")
		}

		var readDone atomic.Bool
		type readOutcome struct {
			vals []int64
			err  error
		}
		readCh := make(chan readOutcome, 1)
		go func() {
			vals, rerr := queryInts(t.Context(), lead, tenant.Key{}, "SELECT v FROM gated_items WHERE id = 1")
			readDone.Store(true)
			readCh <- readOutcome{vals: vals, err: rerr}
		}()
		synctest.Wait()

		if committed, applied := sh.log.CommittedLSN(), sh.machine.AppliedLSN(); committed <= applied || applied != committedBefore {
			t.Fatalf("while held: committed=%d applied=%d committedBefore=%d, want committed > applied == committedBefore", committed, applied, committedBefore)
		}
		if writeDone.Load() {
			t.Fatal("write completed while ApplyGate held its LSN")
		}
		if readDone.Load() {
			t.Fatal("causal read completed while ApplyGate held committed write")
		}

		gate.Release()
		if werr := <-writeCh; werr != nil {
			t.Fatalf("INSERT after Release: %v", werr)
		}
		res := <-readCh
		if res.err != nil {
			t.Fatalf("SELECT after Release: %v", res.err)
		}
		if len(res.vals) != 1 || res.vals[0] != 42 {
			t.Fatalf("SELECT values = %v, want [42]", res.vals)
		}
		if got, want := sh.machine.AppliedLSN(), sh.log.CommittedLSN(); got < want {
			t.Fatalf("after Release: applied=%d < committed=%d", got, want)
		}
	})
}
