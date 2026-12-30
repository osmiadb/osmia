package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// sleepBubble advances virtual time inside a testing/synctest bubble by d.
func sleepBubble(d time.Duration) {
	tm := clock.NewTimer(clock.Real{}, d)
	defer tm.Stop()
	<-tm.C()
}

func openMemNode(t *testing.T, mem vfs.FS) (*Node, *queryprocessor.Processor, *[]int, *bytes.Buffer) {
	t.Helper()
	return openMemNodeOn(t, mem, withExecutor)
}

// manualExecutor returns o with an executor in the stepped mode also with
// the flag -background-free: the background tasks of the node run only
// when the test asks for quiet, such as with AdvanceTransitions, so the test
// sees the state of the node before its first pass.
func manualExecutor(t testing.TB, o Options) Options {
	t.Helper()
	o.Executor = background.New(background.Options{Clock: o.Clock, Stepped: true})
	t.Cleanup(func() {
		if err := o.Executor.Close(); err != nil {
			t.Error(err)
		}
	})
	return o
}

// openMemNodeOn opens and leads a node on mem with the executor that
// executor gives it.
func openMemNodeOn(t *testing.T, mem vfs.FS, executor func(testing.TB, Options) Options) (*Node, *queryprocessor.Processor, *[]int, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	var codes []int
	h := halt.New(logging.New(&buf, slog.LevelInfo), func(code int) { codes = append(codes, code) })
	n, err := Open(executor(t, Options{
		FS:    mem,
		Dir:   "data",
		Clock: clock.Real{},
		Stop:  h.Stop,
	}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	lead, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("Lead: %v", err)
	}
	return n, lead, &codes, &buf
}

func execSQLTenant(t *testing.T, lead *queryprocessor.Processor, tn string, sql ...string) {
	t.Helper()
	var tid tenant.Key
	if tn != "" {
		tid = tkTenant(t, lead, tn)
	}
	steps := make([]queryprocessor.Step, len(sql))
	for i, s := range sql {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	if _, err := executeTx(lead, t.Context(), tid, steps, nil, nil); err != nil {
		t.Fatalf("ExecuteTx(%q, %v): %v", tn, sql, err)
	}
}

func wantObjectNotFound(t *testing.T, what string, err error, wantType, wantName string) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.ObjectNotFound {
		t.Fatalf("%s: got %v, want OBJECT_NOT_FOUND", what, err)
	}
	ce := e.Wire("test")
	if len(ce.Details()) != 1 {
		t.Fatalf("%s: error %v has %d details, want 1", what, e, len(ce.Details()))
	}
	m, uerr := connectproto.UnmarshalErrorDetail(ce.Details()[0])
	if uerr != nil {
		t.Fatalf("%s: unmarshal detail: %v", what, uerr)
	}
	meta := m.(*errdetails.ErrorInfo).GetMetadata()
	if meta[reasons.MetadataObjectType.Name()] != wantType || meta[reasons.MetadataObjectName.Name()] != wantName {
		t.Fatalf("%s: metadata = %v, want objectType=%q objectName=%q", what, meta, wantType, wantName)
	}
}

// typeOf returns the value of the column type of the delivered event d, or
// "" when d has no such column or NULL in it.
func consumerID(t *testing.T, n *Node, name string) catalog.ObjectID {
	t.Helper()
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	entry, found, err := catalog.Get(v.Get).Name(catalog.PublicID, name)
	if err != nil || !found || entry.Kind != catalog.KindConsumer {
		t.Fatalf("consumer %q: entry=%+v found=%v err=%v", name, entry, found, err)
	}
	return entry.ID
}

func typeOf(d delivery.Delivered) string {
	for i, c := range d.Columns {
		if c.Name == "type" && !d.Values[i].IsNull() {
			return d.Values[i].AsString()
		}
	}
	return ""
}

// typedStream is the definition of the Stream s of the tests: its events
// have a type and a payload, and no tenant.
const typedStream = "CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"

// pickDistinctShardTenants returns n tenant names that map to distinct
// Data Shards (excluding the Global Shard).
func pickDistinctShardTenants(n *Node, count int) []string {
	seen := map[string]bool{}
	var out []string
	for i := 0; len(out) < count; i++ {
		name := fmt.Sprintf("tenant-%d", i)
		sh := shardOf(n, name)
		if !seen[string(sh.id)] {
			seen[string(sh.id)] = true
			out = append(out, name)
		}
	}
	return out
}

// C1: Multi-worker x multi-Data-Shard credit round-robin, followed by
// DROP CONSUMER and DROP STREAM CASCADE waking idle waiting workers
// immediately with OBJECT_NOT_FOUND, followed by recreating a Consumer of the
// same name and delivering under its new ObjectID.
func TestConsumerLifecycleDropRecreateAndMultiShardRoundRobin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, lead, codes, _ := openMemNode(t, vfs.NewMem())
		defer func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt exit codes: %v", *codes)
			}
		}()

		execSQLTenant(t, lead, "",
			"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE STREAM s (tn tk_string, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (tn)",
			"CREATE CONSUMER c ON s",
		)

		// Emit 2 events on each of 4 distinct tenant shards = 8 events.
		tenants := pickDistinctShardTenants(n, 4)
		for _, tn := range tenants {
			execSQLTenant(t, lead, tn,
				"EMIT INTO s (type, payload) VALUES ('v1.a', X'01')",
				"EMIT INTO s (type, payload) VALUES ('v1.b', X'02')",
			)
		}

		w1, err := n.Delivery().Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatalf("Subscribe w1: %v", err)
		}
		defer w1.Close()
		w2, err := n.Delivery().Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatalf("Subscribe w2: %v", err)
		}
		defer w2.Close()

		if err := w1.AddCredits(4); err != nil {
			t.Fatal(err)
		}
		if err := w2.AddCredits(4); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		gotByWorker := [2]int{}
		seenEvents := map[[16]byte]bool{}
		seenTenants := map[string]int{}
		for idx, w := range []*delivery.Worker{w1, w2} {
			for range 4 {
				d, err := w.Next(t.Context())
				if err != nil {
					t.Fatalf("worker %d Next: %v", idx, err)
				}
				if seenEvents[d.EventID] {
					t.Fatalf("duplicate delivery of event %x", d.EventID)
				}
				seenEvents[d.EventID] = true
				dt, _ := d.Tenant.Get()
				seenTenants[dt.ID]++
				gotByWorker[idx]++
			}
		}
		if gotByWorker[0] != 4 || gotByWorker[1] != 4 || len(seenEvents) != 8 {
			t.Fatalf("gotByWorker=%v seenEvents=%d, want [4 4] and 8", gotByWorker, len(seenEvents))
		}
		for _, tn := range tenants {
			if seenTenants[tn] != 2 {
				t.Fatalf("tenant %q delivered %d events, want 2", tn, seenTenants[tn])
			}
		}

		// Both workers now wait idly for more events.
		if err := w1.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		if err := w2.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		err1Ch, err2Ch := make(chan error, 1), make(chan error, 1)
		go func() {
			_, err := w1.Next(t.Context())
			err1Ch <- err
		}()
		go func() {
			_, err := w2.Next(t.Context())
			err2Ch <- err
		}()
		synctest.Wait()
		if len(err1Ch) != 0 || len(err2Ch) != 0 {
			t.Fatal("idle workers woke before DROP CONSUMER")
		}

		// DROP CONSUMER must wake both idle workers immediately with OBJECT_NOT_FOUND
		// and remove the subscription cleanly.
		clk := clock.Real{}
		beforeDrop := clk.WallNow().Time()
		execSQLTenant(t, lead, "", "DROP CONSUMER c")
		wantObjectNotFound(t, "w1 after DROP CONSUMER", <-err1Ch, "CONSUMER", "public.c")
		wantObjectNotFound(t, "w2 after DROP CONSUMER", <-err2Ch, "CONSUMER", "public.c")
		if elapsed := clk.WallNow().Time().Sub(beforeDrop); elapsed != 0 {
			t.Fatalf("DROP CONSUMER took %v virtual time to wake workers, want 0", elapsed)
		}
		n.o.Executor.RunUntilQuiet()
		remainingSubs := n.Delivery().SubscriptionCount()
		if remainingSubs != 0 {
			t.Fatalf("consumerEngine still holds %d subscriptions after DROP CONSUMER", remainingSubs)
		}

		// Recreate Consumer of the same name (new ObjectID), which starts at
		// the latest event.
		execSQLTenant(t, lead, "", "CREATE CONSUMER c ON s")
		w3, err := n.Delivery().Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatalf("Subscribe recreated consumer: %v", err)
		}
		defer w3.Close()
		if err := w3.AddCredits(2); err != nil {
			t.Fatal(err)
		}
		execSQLTenant(t, lead, tenants[0],
			"EMIT INTO s (type, payload) VALUES ('v2.hit', X'22')",
		)
		n.o.Executor.RunUntilQuiet()
		d, err := w3.Next(t.Context())
		if err != nil {
			t.Fatalf("recreated consumer Next: %v", err)
		}
		if dt, ok := d.Tenant.Get(); typeOf(d) != "v2.hit" || !ok || dt.ID != tenants[0] {
			t.Fatalf("recreated consumer delivered %+v, want v2.hit", d)
		}

		// Put w3 into idle wait and verify DROP STREAM CASCADE wakes it immediately.
		err3Ch := make(chan error, 1)
		go func() {
			_, err := w3.Next(t.Context())
			err3Ch <- err
		}()
		synctest.Wait()
		if len(err3Ch) != 0 {
			t.Fatal("w3 woke before DROP STREAM CASCADE")
		}
		execSQLTenant(t, lead, "", "DROP STREAM s CASCADE")
		wantObjectNotFound(t, "w3 after DROP STREAM CASCADE", <-err3Ch, "CONSUMER", "public.c")
		n.o.Executor.RunUntilQuiet()
		remainingSubs = n.Delivery().SubscriptionCount()
		if remainingSubs != 0 {
			t.Fatalf("consumerEngine still holds %d subscriptions after DROP STREAM CASCADE", remainingSubs)
		}
	})
}

// C4: Metadata corruption during delivery/transition fires Halter.Stop once
// and detaches all waiting workers immediately with LEADER_UNAVAILABLE.
func TestConsumerLifecycleCorruptionHaltsOnceAndDetachesWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, lead, codes, _ := openMemNode(t, vfs.NewMem())
		defer func() {
			_ = n.Close(context.Background(), false)
		}()

		execSQLTenant(t, lead, "",
			typedStream,
			"CREATE CONSUMER c ON s",
		)
		cid := consumerID(t, n, "c")

		// Attach 2 workers before injecting corruption so both are subscribed.
		w1, err := n.Delivery().Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w1.Close()
		w2, err := n.Delivery().Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w2.Close()

		err1Ch, err2Ch := make(chan error, 1), make(chan error, 1)
		go func() {
			_, err := w1.Next(t.Context())
			err1Ch <- err
		}()
		go func() {
			_, err := w2.Next(t.Context())
			err2Ch <- err
		}()
		synctest.Wait()

		// Corrupt ConsumerShardMetaKey in the Global Shard KV so delivery and transitions fail to decode metadata.
		corruptKey := consumerkey.ConsumerShardMetaKey(cid)
		ans, err := n.global.currentAdj().Commit(t.Context(), commitrequest.Request{
			Snapshot:           n.global.log.CommittedLSN(),
			Writes:             []commitrequest.Range{commitrequest.Point(corruptKey)},
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: corruptKey, Value: []byte{0xff}}},
			BaseCatalogVersion: ids.CatalogVersion(n.global.catalogVersion()),
			DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("inject corrupt consumer meta: ans=%+v err=%v", ans, err)
		}
		n.global.currentAdj().Release(ans.Ticket)
		if err := n.waitShardAppliedLSN(t.Context(), n.global, ans.LSN); err != nil {
			t.Fatal(err)
		}

		// Trigger both delivery (by giving credits + signaling ready) and transitions.
		n.Delivery().Ready(n.global.id, []ids.ObjectID{cid})
		if err := w1.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		// Also trigger transitions pass to verify Halter.Stop still fires exit code 1 exactly once.
		_ = n.AdvanceTransitions(t.Context(), clock.Real{}.WallNow().Time())

		if got := reasonOf(<-err1Ch); got != reasons.LeaderUnavailable {
			t.Fatalf("w1 after corruption = %v, want LEADER_UNAVAILABLE", got)
		}
		if got := reasonOf(<-err2Ch); got != reasons.LeaderUnavailable {
			t.Fatalf("w2 after corruption = %v, want LEADER_UNAVAILABLE", got)
		}
		if len(*codes) != 1 || (*codes)[0] != 1 {
			t.Fatalf("Halter exit codes = %v, want [1] (exactly once)", *codes)
		}
	})
}
