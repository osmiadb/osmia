//go:build osmiatest

package harness

import (
	"bytes"
	"context"
	binenc "encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// probeClock is a deterministic manual clock implementing clock.Timers for
// in-process post-crash node probes. Its timers stay inert so background loops
// never race with explicit AdvanceTransitions calls, and Stop cancels cleanly
// on node.Close without allocating OS timers.
type probeClock struct {
	mu  sync.Mutex
	now time.Time
}

var _ clock.Timers = (*probeClock)(nil)

func newProbeClock(start time.Time) *probeClock {
	return &probeClock{now: start.UTC()}
}

func (c *probeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *probeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

func (c *probeClock) NewTimer(time.Duration) clock.Timer {
	return inertProbeTimer{ch: make(chan time.Time)}
}

type inertProbeTimer struct{ ch chan time.Time }

func (t inertProbeTimer) C() <-chan time.Time { return t.ch }
func (t inertProbeTimer) Stop() bool          { return true }

// probeRows collects rows from Processor.Query.
type probeRows struct {
	rows [][]types.Value
}

func (r *probeRows) Columns([]exec.Column) error { return nil }

func (r *probeRows) Row(values []types.Value) error {
	cp := make([]types.Value, len(values))
	copy(cp, values)
	r.rows = append(r.rows, cp)
	return nil
}

var errProbeStopScan = errors.New("probe stop scan")

// probeStats tracks which post-crash continuation probes ran across a run.
type probeStats struct {
	runs               int
	metaAheadRuns      int
	scheduledPromoted  int
	consumerRedeliver  int
	threeStoreRechkpts int
}

// runNodeResumptionProbes clones baseDisk via CoW, opens a full in-process Node
// with a rewound clock (-5s behind maxLeaderTime), calls Lead, runs all five
// post-recovery continuation probes, closes with a clean re-checkpoint, and
// verifies StateLSN <= CommittedLSN across all shards.
func runNodeResumptionProbes(ctx context.Context, sc *serverScenario, baseDisk *vfs.Mem, lsns crashLSNs, liveLayers map[string]Model) ([]Violation, probeStats) {
	var stats probeStats
	stats.runs = 1
	probeDisk := baseDisk.Clone()

	maxLT := sc.maxLeaderTime(lsns)
	clockStart := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if !maxLT.IsZero() {
		clockStart = maxLT.Add(-5 * time.Second)
	}
	clk := newProbeClock(clockStart)

	var stopMu sync.Mutex
	var stopErr error
	stopFn := func(_ context.Context, err error) error {
		stopMu.Lock()
		if stopErr == nil {
			stopErr = err
		}
		stopMu.Unlock()
		return err
	}

	n, err := node.Open(node.Options{
		FS:    probeDisk,
		Dir:   crashDataDir,
		Clock: clk,
		Stop:  stopFn,
	})
	if err != nil {
		return CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("node.Open failed after crash: %v", err)}), stats
	}
	closed := false
	defer func() {
		if !closed {
			_ = n.Close(context.WithoutCancel(ctx), false)
		}
	}()

	// Record whether any Data Shard starts behind Meta's checkpointed catalog
	// version before Lead triggers CatalogSyncer.syncFromDiff.
	metaBootVer := n.ShardMachine(shardmap.MetaID).Views().CatalogVersion()
	if metaBootVer > 0 {
		for _, sid := range sc.shardIDs {
			if sid == shardmap.MetaID {
				continue
			}
			if n.ShardMachine(sid).Views().CatalogVersion() < metaBootVer {
				stats.metaAheadRuns = 1
				break
			}
		}
	}

	lead, err := n.Lead(ctx)
	if err != nil {
		return CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("node.Lead failed after crash: %v", err)}), stats
	}

	var vs []Violation

	// Probe 1: Meta-ahead checkpoint -> CatalogSyncer.syncFromDiff convergence,
	// dropped table/column/index/stream/consumer span absence, and post-restart
	// query/insert health.
	metaVer, metaDescs, metaNames, p1Vs := probeCatalogConvergence(ctx, n, lead, sc, liveLayers)
	vs = append(vs, p1Vs...)

	// Probe 2: Skewed multi-shard partial checkpoint recovery — cross-shard
	// query and multi-shard read/write transactions.
	vs = append(vs, probeMultiShardRecovery(ctx, lead, sc, metaNames)...)

	// Probe 3: Monotonicity & counter non-reuse under -5s rewound OS clock.
	vs = append(vs, probeMonotonicityAndCounters(ctx, n, lead, sc, maxLT, liveLayers, metaDescs, metaNames)...)

	// Probe 4: Scheduled event promotion & Consumer cold-start redelivery.
	p4Vs, promoted, redelivered := probeScheduledAndConsumer(ctx, n, clk, maxLT, metaNames)
	vs = append(vs, p4Vs...)
	if promoted {
		stats.scheduledPromoted = 1
	}
	if redelivered {
		stats.consumerRedeliver = 1
	}

	// Probe 5: Fresh 3-store atomic transaction + clean re-checkpoint on Close
	// + reopen verification that StateLSN <= CommittedLSN on every shard.
	p5Vs, didThreeStore := probeThreeStoreAndRecheckpoint(ctx, n, lead, probeDisk, sc, metaVer, metaNames, &closed, &stopMu, &stopErr)
	vs = append(vs, p5Vs...)
	if didThreeStore {
		stats.threeStoreRechkpts = 1
	}

	return vs, stats
}

// probeCatalogConvergence verifies Probe 1: every Data Shard converged to
// Meta's catalog version, dropped objects and altered-away spans are absent on
// every Data Shard, and post-restart queries/inserts succeed on t0.
func probeCatalogConvergence(
	ctx context.Context,
	n *node.Node,
	lead *queryprocessor.Processor,
	sc *serverScenario,
	liveLayers map[string]Model,
) (logentry.LSN, map[catalog.ObjectID]catalog.Descriptor, map[string]catalog.ObjectID, []Violation) {
	var vs []Violation
	metaV, err := n.ShardMachine(shardmap.MetaID).Views().View()
	if err != nil {
		return 0, nil, nil, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("open meta view after node.Lead: %v", err)})
	}
	metaVer := metaV.CatalogVersion()
	metaDescs, metaNames, err := readCatalogFromView(metaV)
	err = errors.Join(err, metaV.Close())
	if err != nil {
		return metaVer, nil, nil, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("read meta catalog after node.Lead: %v", err)})
	}

	for _, sid := range sc.shardIDs {
		if sid == shardmap.MetaID {
			continue
		}
		v, verr := n.ShardMachine(sid).Views().View()
		if verr != nil {
			vs = append(vs, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("open shard %q view after node.Lead: %v", sid, verr)})...)
			continue
		}
		if gotVer := v.CatalogVersion(); gotVer != metaVer {
			vs = append(vs, shardViolation("SH-3", "after node.Lead shard %q catalog version is %d, want meta version %d", sid, gotVer, metaVer))
		}

		// Compare every pre-crash descriptor present on sid against Meta's
		// post-Lead catalog to verify syncFromDiff deleted dropped objects and
		// altered-away column/index spans.
		preDescs := decodeModelDescriptors(liveLayers[sid])
		for id, oldDesc := range preDescs {
			newDesc, exists := metaDescs[id]
			if !exists {
				vs = append(vs, checkDroppedObjectAbsent(v, sid, oldDesc)...)
				continue
			}
			oldTbl, okOld := oldDesc.(*catalog.Table)
			newTbl, okNew := newDesc.(*catalog.Table)
			if okOld && okNew {
				dropped, derr := access.DroppedSpans(oldTbl, newTbl)
				if derr != nil {
					vs = append(vs, shardViolation("SH-3", "compute dropped spans for altered table %d on shard %q: %v", newTbl.ID, sid, derr))
					continue
				}
				for _, sp := range dropped {
					has, herr := viewHasKeyInSpan(v, sp)
					if herr != nil {
						vs = append(vs, shardViolation("SH-3", "scan dropped span of table %d on shard %q: %v", newTbl.ID, sid, herr))
					} else if has {
						vs = append(vs, shardViolation("SH-3", "shard %q still holds key in dropped column/index span of altered table %d after node.Lead", sid, newTbl.ID))
					}
				}
			}
		}

		if cerr := v.Close(); cerr != nil {
			vs = append(vs, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("close shard %q view after Probe 1: %v", sid, cerr)})...)
		}
	}

	if _, ok := metaNames["t0"]; ok {
		var rows probeRows
		if err := lead.Query(ctx, tenant.ID{}, "SELECT count(*) FROM t0", nil, &rows); err != nil {
			vs = append(vs, shardViolation("SH-3", "post-restart SELECT on t0 failed: %v", err))
		}
		if _, err := lead.ExecuteTx(ctx, tenant.ID{}, []queryprocessor.Step{
			{SQL: "INSERT INTO t0 (k, w, b, n) VALUES (900001, 'probe1', true, 1)"},
		}, nil, nil); err != nil {
			vs = append(vs, shardViolation("SH-3", "post-restart INSERT on t0 failed: %v", err))
		}
	}

	return metaVer, metaDescs, metaNames, vs
}

func checkDroppedObjectAbsent(v *statemachine.View, sid string, d catalog.Descriptor) []Violation {
	var vs []Violation
	switch obj := d.(type) {
	case *catalog.Table:
		spans := access.TableSpans(obj.ID)
		if obj.AppendOnly {
			spans = append(spans,
				keyspace.ColumnarPartGroupSpan(uint64(obj.ID)),
				keyspace.ColumnarTombstoneGroupSpan(uint64(obj.ID)),
				keyspace.ColumnarSeqGroupSpan(uint64(obj.ID)),
			)
		}
		for _, sp := range spans {
			has, err := viewHasKeyInSpan(v, sp)
			if err != nil {
				vs = append(vs, shardViolation("SH-3", "scan dropped table %d span on shard %q: %v", obj.ID, sid, err))
			} else if has {
				vs = append(vs, shardViolation("SH-3", "shard %q still holds data for dropped table %d after node.Lead", sid, obj.ID))
				break
			}
		}
	case *catalog.Stream:
		spans := []keyspace.Span{
			keyspace.StreamEventGroupSpan(uint64(obj.ID)),
			keyspace.StreamMetaGroupSpan(uint64(obj.ID)),
		}
		for _, sp := range spans {
			has, err := viewHasKeyInSpan(v, sp)
			if err != nil {
				vs = append(vs, shardViolation("SH-3", "scan dropped stream %d span on shard %q: %v", obj.ID, sid, err))
			} else if has {
				vs = append(vs, shardViolation("SH-3", "shard %q still holds KV keys for dropped stream %d after node.Lead", sid, obj.ID))
				break
			}
		}
		if _, ok, err := v.StreamRoot(logentry.StreamID(obj.ID)); err != nil {
			vs = append(vs, shardViolation("SH-3", "read StreamRoot for dropped stream %d on shard %q: %v", obj.ID, sid, err))
		} else if ok {
			vs = append(vs, shardViolation("SH-3", "shard %q still holds Stream Store root for dropped stream %d after node.Lead", sid, obj.ID))
		}
	case *catalog.Consumer:
		sp := keyspace.ConsumerStateGroupSpan(uint64(obj.ID))
		if has, err := viewHasKeyInSpan(v, sp); err != nil {
			vs = append(vs, shardViolation("SH-3", "scan dropped consumer %d span on shard %q: %v", obj.ID, sid, err))
		} else if has {
			vs = append(vs, shardViolation("SH-3", "shard %q still holds state for dropped consumer %d after node.Lead", sid, obj.ID))
		}
	}
	return vs
}

func viewHasKeyInSpan(v *statemachine.View, sp keyspace.Span) (bool, error) {
	found := false
	err := v.Scan(sp.Start, sp.End, func(_, _ []byte) error {
		found = true
		return errProbeStopScan
	})
	if errors.Is(err, errProbeStopScan) {
		return true, nil
	}
	return found, err
}

func readCatalogFromView(v *statemachine.View) (map[catalog.ObjectID]catalog.Descriptor, map[string]catalog.ObjectID, error) {
	descs := map[catalog.ObjectID]catalog.Descriptor{}
	sp := keyspace.DescriptorSpan()
	if err := v.Scan(sp.Start, sp.End, func(k, val []byte) error {
		id, err := catalog.DecodeDescriptorKey(k)
		if err != nil {
			return err
		}
		d, err := catalog.DecodeDescriptor(id, val)
		if err != nil {
			return err
		}
		descs[id] = d
		return nil
	}); err != nil {
		return nil, nil, err
	}
	names := map[string]catalog.ObjectID{}
	sc := catalog.Scan(v.Scan)
	if err := sc.Names(catalog.PublicID, func(name string, target catalog.NameTarget) error {
		names[name] = target.ID
		return nil
	}); err != nil {
		return nil, nil, err
	}
	return descs, names, nil
}

func decodeModelDescriptors(m Model) map[catalog.ObjectID]catalog.Descriptor {
	tag := keys.Descriptor.Tag()
	out := map[catalog.ObjectID]catalog.Descriptor{}
	for k, val := range m.Tables {
		if !bytes.HasPrefix([]byte(k), tag) {
			continue
		}
		id, err := catalog.DecodeDescriptorKey([]byte(k))
		if err != nil {
			continue
		}
		d, err := catalog.DecodeDescriptor(id, []byte(val))
		if err != nil {
			continue
		}
		out[id] = d
	}
	return out
}

// probeMultiShardRecovery verifies Probe 2: cross-shard Query and multi-shard
// transactions succeed cleanly after a skewed partial checkpoint.
func probeMultiShardRecovery(
	ctx context.Context,
	lead *queryprocessor.Processor,
	sc *serverScenario,
	metaNames map[string]catalog.ObjectID,
) []Violation {
	var vs []Violation
	if _, hasT0 := metaNames["t0"]; !hasT0 {
		return nil
	}
	if _, hasTN0 := metaNames["tn0"]; !hasTN0 || len(sc.tenants) == 0 {
		return nil
	}
	var cross probeRows
	if err := lead.Query(ctx, tenant.ID{}, "SELECT count(*) FROM tn0", nil, &cross); err != nil {
		vs = append(vs, shardViolation("SH-3", "cross-shard Query on tn0 failed after restart: %v", err))
	}
	if _, err := lead.ExecuteTx(ctx, tenant.ID{}, []queryprocessor.Step{
		{SQL: "SELECT count(*) FROM t0"},
		{SQL: "INSERT INTO t0 (k, w, b, n) VALUES (900002, 'probe2', false, 2)"},
	}, nil, nil); err != nil {
		vs = append(vs, shardViolation("SH-3", "shard_0 read/write ExecuteTx failed after restart: %v", err))
	}
	tn, err := tenant.Parse(sc.tenants[0], "probe tenant")
	if err != nil {
		return append(vs, shardViolation("SH-3", "parse probe tenant %q: %v", sc.tenants[0], err))
	}
	if _, err := lead.ExecuteTx(ctx, tn, []queryprocessor.Step{
		{SQL: "SELECT count(*) FROM tn0"},
		{SQL: "INSERT INTO tn0 (k, w, b, n) VALUES (900002, 'probe2', true, 2)"},
	}, nil, nil); err != nil {
		vs = append(vs, shardViolation("SH-3", "tenant-shard read/write ExecuteTx on tn0 failed after restart: %v", err))
	}
	return vs
}

// probeMonotonicityAndCounters verifies Probe 3: under a -5s rewound OS clock,
// NOW() >= maxLeaderTime, uuidv7() > maxUUIDv7 & monotonic, and fresh
// AUTO_INCREMENT, row_id, Columnar _seq, and Stream seq allocations exceed all
// pre-crash values without collision.
func probeMonotonicityAndCounters(
	ctx context.Context,
	n *node.Node,
	lead *queryprocessor.Processor,
	sc *serverScenario,
	maxLT time.Time,
	liveLayers map[string]Model,
	metaDescs map[catalog.ObjectID]catalog.Descriptor,
	metaNames map[string]catalog.ObjectID,
) []Violation {
	var vs []Violation

	// 1. NOW() and uuidv7() under rewound clock.
	res, err := lead.ExecuteTx(ctx, tenant.ID{}, []queryprocessor.Step{
		{SQL: "SELECT NOW(), uuidv7(), uuidv7()"},
	}, nil, nil)
	if err != nil {
		return append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-7", Message: fmt.Sprintf("probe SELECT NOW(), uuidv7(), uuidv7() failed: %v", err)})
	}
	if len(res) != 1 || len(res[0].Rows) != 1 || len(res[0].Rows[0]) != 3 {
		return append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-7", Message: "probe SELECT NOW(), uuidv7(), uuidv7() returned unexpected row shape"})
	}
	row := res[0].Rows[0]
	gotNowMicros := row[0].AsTimestamp().Micros()
	u1 := row[1].AsUUID()
	u2 := row[2].AsUUID()
	if !maxLT.IsZero() && gotNowMicros < maxLT.UnixMicro() {
		vs = append(vs, Violation{
			Check:     CheckNameHistory,
			Invariant: "TX-7",
			Message:   fmt.Sprintf("post-restart NOW() went backwards under rewound clock: got %d us, want >= %d us", gotNowMicros, maxLT.UnixMicro()),
		})
	}
	if !maxLT.IsZero() {
		u1Millis := uuidV7Millis(u1)
		wantMillis := uint64(maxLT.UnixMilli())
		if u1Millis <= wantMillis {
			vs = append(vs, Violation{
				Check:     CheckNameHistory,
				Invariant: "TX-7",
				Message:   fmt.Sprintf("post-restart uuidv7() millisecond %d did not advance past maxLeaderTime millisecond %d", u1Millis, wantMillis),
			})
		}
	}
	if bytes.Compare(u2[:], u1[:]) <= 0 {
		vs = append(vs, Violation{
			Check:     CheckNameHistory,
			Invariant: "TX-7",
			Message:   fmt.Sprintf("consecutive post-restart uuidv7() values not strictly increasing: %s <= %s", u2, u1),
		})
	}
	if maxPreUUID, hasPreUUID := maxPreCrashUUIDv7(liveLayers); hasPreUUID && bytes.Compare(u1[:], maxPreUUID[:]) <= 0 {
		vs = append(vs, Violation{
			Check:     CheckNameHistory,
			Invariant: "TX-7",
			Message:   fmt.Sprintf("post-restart uuidv7() %s did not exceed pre-crash max UUIDv7 %s", u1, maxPreUUID),
		})
	}

	// 2. AUTO_INCREMENT counter non-reuse on apTable (tenanted).
	if apID, ok := metaNames[apTable]; ok && len(sc.tenants) > 0 {
		if apDef, ok := metaDescs[apID].(*catalog.Table); ok {
			var autoColID catalog.ColumnID
			for _, col := range apDef.Columns {
				if col.AutoIncrement {
					autoColID = col.ID
					break
				}
			}
			if autoColID != 0 {
				tnStr := sc.tenants[0]
				tnShard := shardmap.Default().ShardForTenant(tnStr)
				preMax := preCrashAutoInc(liveLayers[tnShard], uint64(apID), uint64(autoColID), keyspace.ForTenant(tnStr))
				tn, terr := tenant.Parse(tnStr, "probe ap tenant")
				if terr == nil {
					apRes, aerr := lead.ExecuteTx(ctx, tn, []queryprocessor.Step{
						{SQL: "INSERT INTO " + apTable + " (n, w) VALUES (1, 'probe3') RETURNING id"},
					}, nil, nil)
					if aerr != nil {
						vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-7", Message: fmt.Sprintf("post-restart AUTO_INCREMENT insert into %s failed: %v", apTable, aerr)})
					} else if len(apRes) == 1 && len(apRes[0].Rows) == 1 && len(apRes[0].Rows[0]) == 1 {
						gotID := uint64(apRes[0].Rows[0][0].AsInt64())
						if gotID <= preMax {
							vs = append(vs, Violation{
								Check:     CheckNameHistory,
								Invariant: "TX-7",
								Message:   fmt.Sprintf("post-restart AUTO_INCREMENT on %s reused id %d <= pre-crash max %d", apTable, gotID, preMax),
							})
						}
					}
				}
			}
		}
	}

	// 3. Internal row_id counter non-reuse on bmTable (shared, shard_0).
	if bmID, ok := metaNames[bmTable]; ok {
		preMaxRowID := preCrashRowID(liveLayers[shardmap.GlobalID], uint64(bmID), keyspace.NoTenant())
		if _, berr := lead.ExecuteTx(ctx, tenant.ID{}, []queryprocessor.Step{
			{SQL: "INSERT INTO " + bmTable + " (id, cat, flag, tags, p, w) VALUES (9000001, 1, true, ARRAY['probe3'], NULL, 'probe3')"},
		}, nil, nil); berr != nil {
			vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-7", Message: fmt.Sprintf("post-restart bitmap insert into %s failed: %v", bmTable, berr)})
		} else {
			postMaxRowID, rerr := readViewRowIDCounter(n.ShardMachine(shardmap.GlobalID), uint64(bmID), keyspace.NoTenant())
			if rerr != nil {
				vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-7", Message: fmt.Sprintf("read post-restart row_id counter of %s: %v", bmTable, rerr)})
			} else if postMaxRowID <= preMaxRowID {
				vs = append(vs, Violation{
					Check:     CheckNameHistory,
					Invariant: "TX-7",
					Message:   fmt.Sprintf("post-restart row_id counter on %s did not advance: got %d <= pre-crash %d", bmTable, postMaxRowID, preMaxRowID),
				})
			}
		}
	}

	// 4. Columnar _seq counter non-reuse on aoTable (shared, shard_0).
	if aoID, ok := metaNames[aoTable]; ok {
		preMaxSeq := preCrashColumnarSeq(liveLayers[shardmap.GlobalID], uint64(aoID), keyspace.NoTenant())
		if _, aerr := lead.ExecuteTx(ctx, tenant.ID{}, []queryprocessor.Step{
			{SQL: "INSERT INTO " + aoTable + " (at, k, x, w, note) VALUES (TIMESTAMP '2100-01-05 12:00:00Z', 1, 1.5, 'probe3', NULL)"},
		}, nil, nil); aerr != nil {
			vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-7", Message: fmt.Sprintf("post-restart columnar insert into %s failed: %v", aoTable, aerr)})
		} else {
			postMaxSeq, serr := readViewColumnarSeq(n.ShardMachine(shardmap.GlobalID), uint64(aoID), keyspace.NoTenant())
			if serr != nil {
				vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-7", Message: fmt.Sprintf("read post-restart columnar _seq counter of %s: %v", aoTable, serr)})
			} else if postMaxSeq <= preMaxSeq {
				vs = append(vs, Violation{
					Check:     CheckNameHistory,
					Invariant: "TX-7",
					Message:   fmt.Sprintf("post-restart columnar _seq on %s did not advance: got %d <= pre-crash %d", aoTable, postMaxSeq, preMaxSeq),
				})
			}
		}
	}

	// 5. Stream seq counter non-reuse on ev_keep (shared, shard_0).
	if evID, ok := metaNames["ev_keep"]; ok {
		preMaxSeq := preCrashStreamSeq(liveLayers[shardmap.GlobalID], uint64(evID))
		evRes, eerr := lead.ExecuteTx(ctx, tenant.ID{}, []queryprocessor.Step{
			{
				SQL:    "EMIT INTO ev_keep TYPE 'probe.check' PAYLOAD ? RETURNING seq",
				Params: []types.Value{types.BytesValue("probe3")},
			},
		}, nil, nil)
		if eerr != nil {
			vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "EV-1", Message: fmt.Sprintf("post-restart EMIT into ev_keep failed: %v", eerr)})
		} else if len(evRes) == 1 && len(evRes[0].Rows) == 1 && len(evRes[0].Rows[0]) == 1 {
			gotSeq := evRes[0].Rows[0][0].AsUint64()
			if gotSeq <= preMaxSeq {
				vs = append(vs, Violation{
					Check:     CheckNameHistory,
					Invariant: "EV-1",
					Message:   fmt.Sprintf("post-restart Stream seq on ev_keep reused %d <= pre-crash max %d", gotSeq, preMaxSeq),
				})
			}
		}
	}

	return vs
}

func uuidV7Millis(u uuid.UUID) uint64 {
	return binenc.BigEndian.Uint64(u[:8]) >> 16
}

func maxPreCrashUUIDv7(liveLayers map[string]Model) (uuid.UUID, bool) {
	var maxID uuid.UUID
	found := false
	for _, m := range liveLayers {
		for _, events := range m.Streams {
			for _, ev := range events {
				decoded, err := logentry.DecodeStreamEvent([]byte(ev.Data))
				if err != nil {
					continue
				}
				if (decoded.EventID[6] >> 4) != 7 {
					continue
				}
				if !found || bytes.Compare(decoded.EventID[:], maxID[:]) > 0 {
					maxID = decoded.EventID
					found = true
				}
			}
		}
	}
	return maxID, found
}

func preCrashAutoInc(m Model, tableID, colID uint64, kt keyspace.Tenant) uint64 {
	k, err := keyspace.AutoIncrementKey(tableID, colID, kt)
	if err != nil {
		return 0
	}
	raw, ok := m.Tables[string(k)]
	if !ok {
		return 0
	}
	n, err := access.DecodeCounter([]byte(raw))
	if err != nil {
		return 0
	}
	return n
}

func preCrashRowID(m Model, tableID uint64, kt keyspace.Tenant) uint64 {
	var best uint64
	if k, err := keyspace.RowIdCounterKey(tableID, kt); err == nil {
		if raw, ok := m.Tables[string(k)]; ok {
			if n, derr := access.DecodeRowIDCounter([]byte(raw)); derr == nil && n > best {
				best = n
			}
		}
	}
	if sp, err := keyspace.RowIdMapSpan(tableID, kt.Scope()); err == nil {
		for k := range m.Tables {
			kb := []byte(k)
			if !sp.Contains(kb) {
				continue
			}
			if _, _, rowID, derr := keyspace.DecodeRowIdMapKey(kb, kt.HasTenant()); derr == nil && rowID > best {
				best = rowID
			}
		}
	}
	return best
}

func readViewRowIDCounter(m *statemachine.Machine, tableID uint64, kt keyspace.Tenant) (uint64, error) {
	v, err := m.Views().View()
	if err != nil {
		return 0, err
	}
	k, err := keyspace.RowIdCounterKey(tableID, kt)
	if err != nil {
		return 0, errors.Join(err, v.Close())
	}
	raw, found, err := v.Get(k)
	err = errors.Join(err, v.Close())
	if err != nil || !found {
		return 0, err
	}
	return access.DecodeRowIDCounter(raw)
}

func preCrashColumnarSeq(m Model, tableID uint64, kt keyspace.Tenant) uint64 {
	var best uint64
	if k, err := keyspace.ColumnarSeqKey(tableID, kt); err == nil {
		if raw, ok := m.Tables[string(k)]; ok {
			var msg internalv1.ColumnarSeqCounter
			if proto.Unmarshal([]byte(raw), &msg) == nil && msg.GetHighestSeq() > best {
				best = msg.GetHighestSeq()
			}
		}
	}
	for _, row := range m.Columnar[tableID] {
		if !kt.HasTenant() && row.Tenant == "" && row.Seq > best {
			best = row.Seq
		}
	}
	return best
}

func readViewColumnarSeq(m *statemachine.Machine, tableID uint64, kt keyspace.Tenant) (uint64, error) {
	v, err := m.Views().View()
	if err != nil {
		return 0, err
	}
	k, err := keyspace.ColumnarSeqKey(tableID, kt)
	if err != nil {
		return 0, errors.Join(err, v.Close())
	}
	raw, found, err := v.Get(k)
	err = errors.Join(err, v.Close())
	if err != nil || !found {
		return 0, err
	}
	var msg internalv1.ColumnarSeqCounter
	if err := proto.Unmarshal(raw, &msg); err != nil {
		return 0, err
	}
	return msg.GetHighestSeq(), nil
}

func preCrashStreamSeq(m Model, streamID uint64) uint64 {
	var best uint64
	if raw, ok := m.Tables[string(keyspace.StreamShardStatsKey(streamID))]; ok {
		if st, err := keyspace.DecodeStreamShardStats([]byte(raw)); err == nil && st.NextSeq > 1 {
			best = st.NextSeq - 1
		}
	}
	if sp, err := keyspace.StreamBySeqSpan(streamID, keyspace.NoTenant()); err == nil {
		for k := range m.Tables {
			kb := []byte(k)
			if !sp.Contains(kb) {
				continue
			}
			if _, _, seq, derr := keyspace.DecodeStreamBySeqKey(kb); derr == nil && seq > best {
				best = seq
			}
		}
	}
	return best
}

// probeScheduledAndConsumer verifies Probe 4: advancing probeClock promotes
// surviving scheduled events on ev_sched and expires/redelivers pre-crash
// unacked in-flight deliveries on c_work (cold-start !st.Loaded &&
// ShardInflightCount > 0) with DeliverCount >= 2.
func probeScheduledAndConsumer(
	ctx context.Context,
	n *node.Node,
	clk *probeClock,
	maxLT time.Time,
	metaNames map[string]catalog.ObjectID,
) (vs []Violation, promoted bool, redelivered bool) {
	schedID, hasSchedStream := metaNames[schedStream]
	cWorkID, hasCWork := metaNames[cwWorkName]
	if !hasSchedStream && !hasCWork {
		return nil, false, false
	}

	targetNow := clk.Now().Add(15 * time.Second)
	if !maxLT.IsZero() && targetNow.Before(maxLT.Add(10*time.Second)) {
		targetNow = maxLT.Add(10 * time.Second)
	}
	advanceBy := targetNow.Sub(clk.Now())

	var hasDueSched bool
	var activeInflightBefore int
	v, err := n.ShardMachine(shardmap.GlobalID).Views().View()
	if err != nil {
		return CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("open shard_0 view before Probe 4: %v", err)}), false, false
	}
	if hasSchedStream {
		sp := keyspace.StreamShardSchedSpan(uint64(schedID))
		err = v.Scan(sp.Start, sp.End, func(k, _ []byte) error {
			_, visAt, _, derr := keyspace.DecodeStreamShardSchedKey(k)
			if derr != nil {
				return derr
			}
			if visAt <= targetNow.UnixMicro() {
				hasDueSched = true
				return errProbeStopScan
			}
			return nil
		})
		if errors.Is(err, errProbeStopScan) {
			err = nil
		}
	}
	if err == nil && hasCWork {
		activeInflightBefore, err = countActiveConsumerInflight(v, uint64(cWorkID))
	}
	err = errors.Join(err, v.Close())
	if err != nil {
		return CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("inspect shard_0 before Probe 4: %v", err)}), false, false
	}
	if !hasDueSched && activeInflightBefore == 0 {
		return nil, false, false
	}

	clk.Advance(advanceBy)
	if err := n.AdvanceTransitions(ctx, clk.Now()); err != nil {
		return append(vs, Violation{Check: CheckNameHistory, Invariant: "EV-5", Message: fmt.Sprintf("AdvanceTransitions after clock advance failed: %v", err)}), false, false
	}

	v2, err := n.ShardMachine(shardmap.GlobalID).Views().View()
	if err != nil {
		return append(vs, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("open shard_0 view after AdvanceTransitions: %v", err)})...), false, false
	}
	if hasDueSched {
		remainingDue := false
		sp := keyspace.StreamShardSchedSpan(uint64(schedID))
		serr := v2.Scan(sp.Start, sp.End, func(k, _ []byte) error {
			_, visAt, _, derr := keyspace.DecodeStreamShardSchedKey(k)
			if derr != nil {
				return derr
			}
			if visAt <= clk.Now().UnixMicro() {
				remainingDue = true
				return errProbeStopScan
			}
			return nil
		})
		if errors.Is(serr, errProbeStopScan) {
			serr = nil
		}
		if serr != nil {
			vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "EV-5", Message: fmt.Sprintf("scan scheduled events after promotion: %v", serr)})
		} else if remainingDue {
			vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "EV-5", Message: fmt.Sprintf("due scheduled event on %s was not promoted after AdvanceTransitions", schedStream)})
		} else {
			promoted = true
		}
	}

	var activeInflightAfter int
	if activeInflightBefore > 0 {
		var ierr error
		activeInflightAfter, ierr = countActiveConsumerInflight(v2, uint64(cWorkID))
		if ierr != nil {
			vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "EV-2", Message: fmt.Sprintf("scan consumer %s inflight after AdvanceTransitions: %v", cwWorkName, ierr)})
		}
	}
	if cerr := v2.Close(); cerr != nil {
		vs = append(vs, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("close shard_0 view after Probe 4: %v", cerr)})...)
	}

	if activeInflightBefore > 0 {
		if activeInflightAfter >= activeInflightBefore {
			vs = append(vs, Violation{
				Check:     CheckNameHistory,
				Invariant: "EV-2",
				Message:   fmt.Sprintf("consumer %s cold-start did not expire in-flight deliveries after ack_wait: active inflight remained %d (before %d)", cwWorkName, activeInflightAfter, activeInflightBefore),
			})
			return vs, promoted, false
		}

		// Advance past retry_delay_max (20ms) and verify redelivery with DeliverCount >= 2.
		clk.Advance(100 * time.Millisecond)
		if err := n.AdvanceTransitions(ctx, clk.Now()); err != nil {
			vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "EV-2", Message: fmt.Sprintf("second AdvanceTransitions for consumer redelivery failed: %v", err)})
			return vs, promoted, false
		}
		w, serr := n.Subscribe(ctx, cwWorkName, 0)
		if serr != nil {
			vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "EV-2", Message: fmt.Sprintf("Subscribe(%s) after restart failed: %v", cwWorkName, serr)})
			return vs, promoted, false
		}
		defer w.Close()
		if cerr := w.AddCredits(4); cerr != nil {
			vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "EV-2", Message: fmt.Sprintf("AddCredits(%s) after restart failed: %v", cwWorkName, cerr)})
			return vs, promoted, false
		}
		//testcheck:allow bounded wait for consumer redelivery after AdvanceTransitions
		waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		for range 4 {
			d, nerr := w.Next(waitCtx)
			if nerr != nil {
				break
			}
			if d.DeliverCount >= 2 {
				redelivered = true
				break
			}
		}
		if !redelivered {
			vs = append(vs, Violation{
				Check:     CheckNameHistory,
				Invariant: "EV-2",
				Message:   fmt.Sprintf("consumer %s did not redeliver pre-crash unacked event with DeliverCount >= 2", cwWorkName),
			})
		}
	}

	return vs, promoted, redelivered
}

func countActiveConsumerInflight(v *statemachine.View, consumerID uint64) (int, error) {
	sp, err := keyspace.ConsumerInflightSpan(consumerID, keyspace.NoTenant())
	if err != nil {
		return 0, err
	}
	count := 0
	err = v.Scan(sp.Start, sp.End, func(_, val []byte) error {
		f, derr := keyspace.DecodeConsumerInflight(val)
		if derr != nil {
			return derr
		}
		if !f.RetryWaiting {
			count++
		}
		return nil
	})
	return count, err
}

// probeThreeStoreAndRecheckpoint verifies Probe 5: a fresh atomic 3-store Tx
// (KV + Columnar + Stream), clean re-checkpoint via Node.Close(ctx, true), and
// post-checkpoint reopen invariant StateLSN <= CommittedLSN on all 10 shards.
func probeThreeStoreAndRecheckpoint(
	ctx context.Context,
	n *node.Node,
	lead *queryprocessor.Processor,
	probeDisk *vfs.Mem,
	sc *serverScenario,
	_ logentry.LSN,
	metaNames map[string]catalog.ObjectID,
	closed *bool,
	stopMu *sync.Mutex,
	stopErr *error,
) ([]Violation, bool) {
	var vs []Violation
	didThreeStore := false
	_, hasT0 := metaNames["t0"]
	_, hasAO := metaNames[aoTable]
	_, hasKeep := metaNames["ev_keep"]
	if hasT0 && hasAO && hasKeep {
		if _, err := lead.ExecuteTx(ctx, tenant.ID{}, []queryprocessor.Step{
			{SQL: "INSERT INTO t0 (k, w, b, n) VALUES (900005, 'probe5', false, 5)"},
			{SQL: "INSERT INTO " + aoTable + " (at, k, x, w, note) VALUES (TIMESTAMP '2100-01-05 13:00:00Z', 5, 2.5, 'probe5', NULL)"},
			{SQL: "EMIT INTO ev_keep TYPE 'probe.tx5' PAYLOAD ?", Params: []types.Value{types.BytesValue("probe5")}},
		}, nil, nil); err != nil {
			vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-1", Message: fmt.Sprintf("post-restart 3-store atomic ExecuteTx failed: %v", err)})
		} else {
			didThreeStore = true
		}
	}

	*closed = true
	if err := n.Close(ctx, true); err != nil {
		vs = append(vs, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("node.Close(checkpoint=true) failed after probes: %v", err)})...)
		return vs, didThreeStore
	}
	stopMu.Lock()
	se := *stopErr
	stopMu.Unlock()
	if se != nil {
		vs = append(vs, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("node triggered stop callback during probes: %v", se)})...)
		return vs, didThreeStore
	}

	// Reopen CommitLog and every shard's State Machine to verify StateLSN <= CommittedLSN.
	cl, err := commitlog.Open(probeDisk, filepath.Join(crashDataDir, serverWALDir), commitlog.Options{})
	if err != nil {
		return append(vs, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("reopen CommitLog after re-checkpoint: %v", err)})...), didThreeStore
	}
	defer func() { _ = cl.Close() }()

	for _, sid := range sc.shardIDs {
		sl, serr := cl.Shard(sid)
		if serr != nil {
			vs = append(vs, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("reopen shard %q log after re-checkpoint: %v", sid, serr)})...)
			continue
		}
		committed := sl.CommittedLSN()
		_ = sl.Close()

		m, merr := openMachine(probeDisk, node.ShardDir(crashDataDir, sid), nil)
		if merr != nil {
			vs = append(vs, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("reopen shard %q state machine after re-checkpoint: %v", sid, merr)})...)
			continue
		}
		stateLSN := m.StateLSN()
		if cerr := m.Close(); cerr != nil {
			vs = append(vs, CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf("close shard %q state machine after re-checkpoint: %v", sid, cerr)})...)
		}
		if stateLSN > committed {
			vs = append(vs, CheckStop(Stop{
				Stopped: true,
				Cause:   fmt.Sprintf("after re-checkpoint shard %q StateLSN %d > CommittedLSN %d", sid, stateLSN, committed),
			})...)
		}
	}

	return vs, didThreeStore
}
