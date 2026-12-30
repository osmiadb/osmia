package node

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func readShardStreamFiles(t *testing.T, fsys vfs.FS, dataDir string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	var walk func(dir string)
	walk = func(dir string) {
		names, err := fsys.List(dir)
		if err != nil {
			return
		}
		for _, name := range names {
			p := filepath.Join(dir, name)
			info, err := fsys.Stat(p)
			if err != nil {
				t.Fatalf("stat %s: %v", p, err)
			}
			if info.IsDir() {
				walk(p)
				continue
			}
			if filepath.Base(filepath.Dir(dir)) != "streams" {
				continue
			}
			f, err := fsys.Open(p)
			if err != nil {
				t.Fatalf("open %s: %v", p, err)
			}
			data, rerr := io.ReadAll(f)
			cerr := f.Close()
			if rerr != nil || cerr != nil {
				t.Fatalf("read %s: %v %v", p, rerr, cerr)
			}
			out[p] = data
		}
	}
	walk(filepath.Join(dataDir, "shards"))
	return out
}

func emitCanaryEvent(t *testing.T, sh *shardUnit, id catalog.ObjectID, def catalog.Stream, tenant string, tag byte, body []byte) {
	t.Helper()
	var eid [16]byte
	eid[0], eid[15] = 0x55, tag
	commitOn(t, sh, commitrequest.Request{
		Snapshot:           sh.log.CommittedLSN(),
		BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
			Stream: logentry.StreamID(id),
			Limits: consumerupkeep.AdjudicatorLimits(def.Limits()),
			Event: logentry.StreamEvent{
				EventID:      eid,
				HasTenant:    tenant != "",
				TenantTypeID: testTenantType,
				Tenant:       tenant,
				Payload:      logentry.NewEventBytes(eventPayload(t, def.Schema, tenant, body)),
			},
		}},
	})
}

func TestStreamErasePersistsUptimeBeforeCheckpointAndFallsBackWhenMissing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		mem := vfs.NewMem()
		h, _, codes := testHalter()
		open := func() *Node {
			t.Helper()
			n, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: clk, Stop: h.Stop}))
			if err != nil {
				t.Fatalf("open node: %v", err)
			}
			if _, err := n.Lead(t.Context()); err != nil {
				t.Fatalf("lead: %v", err)
			}
			n.o.Executor.RunUntilQuiet()
			return n
		}

		n := open()
		closed := false
		defer func() {
			if !closed {
				_ = n.Close(context.Background(), false)
			}
		}()
		def := tenantStream()
		sid := createStream(t, n, "events", *def)
		def.ID = sid
		a, b := sameShardTenants(t)
		sh := shardOf(n, a)
		purged := []byte("CANARY_PURGED_SEGMENT_BYTES_0123456789")
		kept := []byte("CANARY_KEPT_LIVE_SEGMENT_BYTES_9876543210")

		emitCanaryEvent(t, sh, sid, *def, a, 1, purged)
		emitCanaryEvent(t, sh, sid, *def, b, 2, kept)
		commitOn(t, sh, commitrequest.Request{
			Snapshot:           sh.log.CommittedLSN(),
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			StreamOps: []commitrequest.StreamOp{
				commitrequest.StreamTruncate{Stream: logentry.StreamID(sid), Tenant: keyspace.ForTenant(testTenantType, a)},
			},
		})
		if err := n.AdvanceTransitions(t.Context(), clk.WallNow().Time()); err != nil {
			t.Fatalf("AdvanceTransitions: %v", err)
		}

		// Checkpoint persists <data-dir>/uptime with the .seg stamp before
		// truncating the WAL.
		if err := n.checkpointer.Checkpoint(); err != nil {
			t.Fatalf("checkpoint: %v", err)
		}
		tr, err := uptime.Open(mem, "data", clk, false)
		if err != nil {
			t.Fatalf("read persisted uptime: %v", err)
		}
		if _, ok := tr.Seg(sh.id, logentry.StreamID(sid), 0); !ok {
			t.Fatalf("persisted uptime missing stamp for shard %q stream %d pos 0", sh.id, sid)
		}

		// Simulate crash and loss of <data-dir>/uptime.
		closed = true
		if err := n.Close(t.Context(), false); err != nil {
			t.Fatalf("unclean close: %v", err)
		}
		if err := mem.Remove(filepath.Join("data", uptime.FileName)); err != nil {
			t.Fatalf("remove uptime file: %v", err)
		}
		if _, err := mem.Stat(filepath.Join("data", uptime.FileName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("uptime file still exists after remove: %v", err)
		}

		// Reopen falls back to fresh uptimeNow for the segment with live < records.
		n2 := open()
		defer func() {
			if err := n2.Close(context.Background(), true); err != nil {
				t.Errorf("close reopened node: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected process stops: %v", *codes)
			}
		}()
		if got, ok := n2.uptime.Seg(sh.id, logentry.StreamID(sid), 0); !ok || got != 0 {
			t.Fatalf("fallback stamp on reopen = (%s, %t), want (0s, true)", got, ok)
		}

		// Advance uptime past EraseRewriteAge so the tail rotates at 12h and
		// rewrites the mixed segment at 20h.
		backgroundtest.RunFor(t, n2.o.Executor, clk, stream.EraseRewriteAge+time.Second)

		files := readShardStreamFiles(t, mem, "data")
		if len(files) == 0 {
			t.Fatal("no stream segment files found")
		}
		sawKept := false
		for path, data := range files {
			if bytes.Contains(data, purged) {
				t.Errorf("segment file %s still holds purged canary bytes after 20h rewrite", path)
			}
			if bytes.Contains(data, kept) {
				sawKept = true
			}
		}
		if !sawKept {
			t.Error("kept canary bytes missing from all stream segment files")
		}
	})
}

func TestInstallSnapshotReplacesShardUptimeStamps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		src := streamNode(t, clk, nil)
		dst := streamNode(t, clk, nil)

		def := tenantStream()
		sid := createStream(t, src, "events", *def)
		def.ID = sid
		a, b := sameShardTenants(t)
		srcSh := shardOf(src, a)
		dstSh := shardOf(dst, a)

		emitCanaryEvent(t, srcSh, sid, *def, a, 1, []byte("old0"))
		emitCanaryEvent(t, srcSh, sid, *def, b, 2, []byte("keep1"))
		commitOn(t, srcSh, commitrequest.Request{
			Snapshot:           srcSh.log.CommittedLSN(),
			BaseCatalogVersion: ids.CatalogVersion(srcSh.catalogVersion()),
			StreamOps: []commitrequest.StreamOp{
				commitrequest.StreamTruncate{Stream: logentry.StreamID(sid), Tenant: keyspace.ForTenant(testTenantType, a)},
			},
		})
		if err := src.AdvanceTransitions(t.Context(), clk.WallNow().Time()); err != nil {
			t.Fatalf("AdvanceTransitions: %v", err)
		}

		// Seed dst with a stale stamp at uptime 0 for the same (shard, stream, pos).
		dst.uptime.SetSeg(dstSh.id, logentry.StreamID(sid), 0, 0)
		dst.uptime.SetSeg(dstSh.id, logentry.StreamID(sid+99), 0, 0)

		snap, err := shardApplier{n: src, sh: srcSh}.TakeSnapshot()
		if err != nil {
			t.Fatalf("TakeSnapshot: %v", err)
		}
		defer func() {
			if err := snap.Close(); err != nil {
				t.Error(err)
			}
		}()

		const elapsed = 5 * time.Hour
		if _, err := clk.Advance(elapsed); err != nil {
			t.Fatal(err)
		}
		if err := (shardApplier{n: dst, sh: dstSh}).InstallSnapshot(snap); err != nil {
			t.Fatalf("InstallSnapshot: %v", err)
		}

		got, ok := dst.uptime.Seg(dstSh.id, logentry.StreamID(sid), 0)
		if !ok || got != elapsed {
			t.Fatalf("post-install stamp for stream %d pos 0 = (%s, %t), want (%s, true)", sid, got, ok, elapsed)
		}
		if _, stale := dst.uptime.Seg(dstSh.id, logentry.StreamID(sid+99), 0); stale {
			t.Fatal("stale pre-install segment stamp survived InstallSnapshot")
		}
	})
}

func TestDLQDropMaxAgeErasesSegmentBy20h(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		mem := vfs.NewMem()
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: clk, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("codes: %v", *codes)
			}
		}()
		if _, err := n.Lead(t.Context()); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		def := tenantStream()
		def.MaxAge = opt.Some(ids.DurationMicrosOf(5 * time.Second))
		def.ID = createStream(t, n, "s_dlq", *def)
		c := consumerDef()
		c.Start = catalog.StartLatest{}
		cid := createConsumer(t, n, "c_dlq", def, "s_dlq", c)
		sh := shardOf(n, "dlq_t")

		purged := []byte("CANARY_DLQ_DROP_PURGED_BYTES_0123456789")
		emitCanaryEvent(t, sh, def.ID, *def, "dlq_t", 1, purged)
		d := deliverOn(t, n, sh, def.ID, uint64(cid), 1)
		if len(d) != 1 {
			t.Fatalf("delivered %d events, want 1", len(d))
		}
		settleOn(t, n, sh, def.ID, uint64(cid), d[0].Receipt, commitrequest.SettleTerm, 0)
		if _, err := clk.Advance(6 * time.Second); err != nil {
			t.Fatal(err)
		}
		for i := range 6 {
			emitCanaryEvent(t, sh, def.ID, *def, "dlq_t", byte(10+i), []byte("keep"))
		}

		updated := def.Clone()
		updated.Consumers = nil
		sdesc, err := catalog.EncodeDescriptor(updated)
		if err != nil {
			t.Fatal(err)
		}
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "c_dlq")},
			logentry.TableDelete{Key: catalog.DescriptorKey(cid)},
			logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: sdesc},
		}, nil)
		// Also verify whether StreamRoot deleted pos 0 and uptime stamped seg 0.
		afterDrop := readStream(t, sh, def.ID)
		stamp, hasStamp := n.uptime.Seg(sh.id, logentry.StreamID(def.ID), 0)
		t.Logf("after drop: live=%v runs=%d end=%d stamp=(%s, %t)", afterDrop.live, afterDrop.runs, afterDrop.end, stamp, hasStamp)

		backgroundtest.RunFor(t, n.o.Executor, clk, 20*time.Hour+time.Second)
		after20h := readStream(t, sh, def.ID)
		files := readShardStreamFiles(t, mem, "data")
		t.Logf("after 20h: live=%v runs=%d files=%d", after20h.live, after20h.runs, len(files))
		for path, data := range files {
			if bytes.Contains(data, purged) {
				t.Errorf("segment %s still holds purged DLQ canary bytes after 20h", path)
			}
		}
	})
}

func dropCatalogOnMetaOnly(t *testing.T, n *Node, muts []logentry.Mutation) {
	t.Helper()
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	lsn, catalogVersion := v.LSN(), v.CatalogVersion()
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	ans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
		Snapshot:           lsn,
		Mutations:          muts,
		BaseCatalogVersion: ids.CatalogVersion(catalogVersion),
		CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit drop on Meta = (%+v, %v)", ans, err)
	}
	n.metaAdj.Release(ans.Ticket)
	if err := n.waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
		t.Fatal(err)
	}
}

func TestZeroWriteDropSyncsAndErasesWithoutPostDropRequest(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T, n *Node, clk *clock.Virtual) []byte
	}{
		{
			name: "drop_stream",
			run: func(t *testing.T, n *Node, _ *clock.Virtual) []byte {
				def := testStream()
				sid := createStream(t, n, "s_zero", *def)
				def.ID = sid
				purged := []byte("CANARY_ZERO_WRITE_DROP_STREAM_0123456789")
				emitCanaryEvent(t, n.global, sid, *def, "", 1, purged)
				dropCatalogOnMetaOnly(t, n, []logentry.Mutation{
					logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "s_zero")},
					logentry.TableDelete{Key: catalog.DescriptorKey(sid)},
				})
				return purged
			},
		},
		{
			name: "drop_queue",
			run: func(t *testing.T, n *Node, _ *clock.Virtual) []byte {
				q := testQueueDef()
				q.ID = createQueue(t, n, "q_zero", q)
				purged := []byte("CANARY_ZERO_WRITE_DROP_QUEUE_01234567890")
				commitOn(t, n.global, commitrequest.Request{
					Snapshot:           n.global.log.CommittedLSN(),
					BaseCatalogVersion: ids.CatalogVersion(n.global.catalogVersion()),
					StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
						Stream: logentry.StreamID(q.ID),
						Limits: consumerupkeep.AdjudicatorLimits(q.Limits()),
						Event: logentry.StreamEvent{
							EventID: [16]byte{0x55, 15: 2},
							Payload: logentry.NewEventBytes(eventPayload(t, q.Schema, "", purged)),
						},
					}},
				})
				dropCatalogOnMetaOnly(t, n, []logentry.Mutation{
					logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "q_zero")},
					logentry.TableDelete{Key: catalog.DescriptorKey(q.ID)},
				})
				return purged
			},
		},
		{
			name: "drop_consumer",
			run: func(t *testing.T, n *Node, clk *clock.Virtual) []byte {
				def := tenantStream()
				def.MaxAge = opt.Some(ids.DurationMicrosOf(5 * time.Second))
				def.ID = createStream(t, n, "s_zero_dlq", *def)
				c := consumerDef()
				c.Start = catalog.StartLatest{}
				cid := createConsumer(t, n, "c_zero_dlq", def, "s_zero_dlq", c)
				sh := shardOf(n, "dlq_zero_t")
				purged := []byte("CANARY_ZERO_WRITE_DROP_CONSUMER_012345678")
				emitCanaryEvent(t, sh, def.ID, *def, "dlq_zero_t", 3, purged)
				d := deliverOn(t, n, sh, def.ID, uint64(cid), 1)
				if len(d) != 1 {
					t.Fatalf("delivered %d events, want 1", len(d))
				}
				settleOn(t, n, sh, def.ID, uint64(cid), d[0].Receipt, commitrequest.SettleTerm, 0)
				if _, err := clk.Advance(6 * time.Second); err != nil {
					t.Fatal(err)
				}
				emitCanaryEvent(t, sh, def.ID, *def, "dlq_zero_t", 4, []byte("keep"))
				if err := n.AdvanceTransitions(t.Context(), clk.WallNow().Time()); err != nil {
					t.Fatal(err)
				}
				updated := def.Clone()
				updated.Consumers = nil
				sdesc, err := catalog.EncodeDescriptor(updated)
				if err != nil {
					t.Fatal(err)
				}
				dropCatalogOnMetaOnly(t, n, []logentry.Mutation{
					logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "c_zero_dlq")},
					logentry.TableDelete{Key: catalog.DescriptorKey(cid)},
					logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: sdesc},
				})
				return purged
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				mem := vfs.NewMem()
				h, _, codes := testHalter()
				n, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: clk, Stop: h.Stop}))
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := n.Close(context.Background(), true); err != nil {
						t.Errorf("close: %v", err)
					}
					if len(*codes) != 0 {
						t.Errorf("unexpected process stops: %v", *codes)
					}
				}()
				if _, err := n.Lead(t.Context()); err != nil {
					t.Fatal(err)
				}
				n.o.Executor.RunUntilQuiet()

				purged := tc.run(t, n, clk)
				metaCat := n.meta.catalogVersion()

				// Advance 24h with zero post-DROP writes or DDL.
				backgroundtest.RunFor(t, n.o.Executor, clk, 24*time.Hour)

				for _, sh := range n.shards {
					if sh.id == shardmap.MetaID {
						continue
					}
					if got := sh.catalogVersion(); got < metaCat {
						t.Errorf("shard %q catalogVersion = %d, want >= Meta %d after background sync", sh.id, got, metaCat)
					}
				}
				for path, data := range readShardStreamFiles(t, mem, "data") {
					if bytes.Contains(data, purged) {
						t.Errorf("segment file %s still holds purged canary bytes after 24h with zero post-DROP writes", path)
					}
				}
			})
		})
	}
}
