//go:build osmiatest

package harness

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/completedcheck"
	"github.com/osmiadb/osmia/test/harness/check/statscheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestCrashProbeAnsweredUnknownFailsOP3(t *testing.T) {
	req := history.Request{
		EntryPoint: history.EntryGRPC,
		Tag:        opt.Some(postDrainProbeTag),
		Body:       history.QueryRequest{Step: history.Step{SQL: "SELECT id, tag, statement FROM system.queries"}},
	}
	for _, tc := range []struct {
		name    string
		events  []history.Event
		wantOP3 bool
	}{
		{
			name: "answered fail",
			events: []history.Event{
				{Index: 0, Op: 0, Kind: history.InvokeRequestEvent{Request: req}},
				{Index: 1, Op: 0, Kind: history.EndRequestEvent{Outcome: history.Fail, Error: opt.Some("connection reset")}},
			},
			wantOP3: true,
		},
		{
			name: "answered unknown",
			events: []history.Event{
				{Index: 0, Op: 0, Kind: history.InvokeRequestEvent{Request: req}},
				{Index: 1, Op: 0, Kind: history.EndRequestEvent{Outcome: history.Unknown, Error: opt.Some("connection reset")}},
			},
			wantOP3: true,
		},
		{
			name: "crash truncated",
			events: []history.Event{
				{Index: 0, Op: 0, Kind: history.InvokeRequestEvent{Request: req}},
			},
			wantOP3: false,
		},
	} {
		sc := &serverScenario{
			disk:        &vfs.Recording{},
			shardIDs:    node.AllShardIDs(),
			histCache:   map[histMemoKey]*histMemoEntry{},
			rec:         &recorder{events: tc.events, marks: make([]int, len(tc.events))},
			drainProbes: []drainedProbeRef{{opID: 0, selfTag: postDrainProbeTag}},
		}
		vs, _, err := sc.evalHist(len(tc.events), crashLSNs{})
		if err != nil {
			t.Fatalf("%s: evalHist error: %v", tc.name, err)
		}
		gotOP3 := slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "OP-3" })
		if gotOP3 != tc.wantOP3 {
			t.Errorf("%s: gotOP3=%t, want %t (violations=%+v)", tc.name, gotOP3, tc.wantOP3, vs)
		}
	}
}

func TestEvalHistAndEvalShardStatePropagateM33Violations(t *testing.T) {
	const (
		objID    ids.ObjectID = 970
		streamID ids.ObjectID = 971
	)
	var evID [16]byte
	evID[0] = 0x11
	c := catalog.NewConsumer(streamID, catalog.PublicName, "s")
	c.ID = objID
	c.Start = catalog.StartEarliest{}
	c.MaxInflight = opt.Some[uint64](4)
	c.AckWait = 30_000_000
	c.MaxDeliver = 3
	c.RetryDelayMin = 1_000_000
	c.RetryDelayMax = 2_000_000
	c.CompletedMaxAge = opt.Some[ids.DurationMicros](60_000_000)
	c.CompletedMaxSize = opt.Some[uint64](1 << 20)
	descBytes, err := catalog.EncodeDescriptor(c)
	if err != nil {
		t.Fatal(err)
	}
	actKey, err := consumerkey.ConsumerActiveKey(objID, keyspace.NoTenant(), 0, evID)
	if err != nil {
		t.Fatal(err)
	}
	actVal := consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{
		State:        consumerkey.StateDelivering,
		Token:        1,
		DeliverCount: 1,
		Event:        consumerkey.ConsumerEvent{Seq: 1},
	})
	enc := func(lsn logentry.LSN, muts ...logentry.Mutation) history.Commit {
		t.Helper()
		b, eerr := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(time.Unix(1_700_000_000+int64(lsn), 0).UTC()), Mutations: muts})
		if eerr != nil {
			t.Fatal(eerr)
		}
		return history.Commit{LSN: lsn, Data: b}
	}
	commitsByShard := map[ids.ShardID][]history.Commit{
		shardmap.GlobalID: {
			enc(1, logentry.TablePut{Key: catalog.DescriptorKey(objID), Value: descBytes}),
			enc(2, logentry.TablePut{Key: actKey, Value: actVal}),
			enc(3, logentry.TableDelete{Key: actKey}),
		},
	}
	shardIDs := node.AllShardIDs()
	var lsns crashLSNs
	for i, sid := range shardIDs {
		lsns[i] = logentry.LSN(len(commitsByShard[sid]))
	}
	probeReq := history.Request{
		EntryPoint: history.EntryGRPC,
		Tag:        opt.Some(postDrainProbeTag),
		Body:       history.QueryRequest{Step: history.Step{SQL: "SELECT id, tag, statement FROM system.queries"}},
	}
	probeEvs := []history.Event{
		{Index: 0, Op: 0, Kind: history.InvokeRequestEvent{Request: probeReq}},
		{Index: 1, Op: 0, Kind: history.EndRequestEvent{Outcome: history.Fail, Error: opt.Some("probe failed")}},
	}
	sc := &serverScenario{
		disk:           &vfs.Recording{},
		shardIDs:       shardIDs,
		commitsByShard: commitsByShard,
		histCache:      map[histMemoKey]*histMemoEntry{},
		rec:            &recorder{events: probeEvs, marks: make([]int, len(probeEvs))},
		drainProbes:    []drainedProbeRef{{opID: 0, selfTag: postDrainProbeTag}},
	}
	vs, _, err := sc.evalHist(len(probeEvs), lsns)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "EV-12" }) {
		t.Fatalf("evalHist dropped EV-12 violation: %+v", vs)
	}
	if !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "OP-3" && strings.Contains(v.Message, "probe") }) {
		t.Fatalf("evalHist dropped OP-3 violation: %+v", vs)
	}

	// Place a tenantless tenant_stats row on Meta shard so evalShardState must
	// propagate statscheck's SH-1 violation.
	badKey, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantlessRow{
		PeriodStart: ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000)),
	})
	if err != nil {
		t.Fatal(err)
	}
	badLayers := map[ids.ShardID]history.Model{
		shardmap.MetaID: {Tables: map[string]string{string(badKey): string(keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{QueryCount: 1}))}},
	}
	stateVs := evalShardState(shardIDs, nil, map[ids.ShardID]check.State{}, badLayers)
	if !slices.ContainsFunc(stateVs, func(v history.Violation) bool {
		return v.Invariant == "SH-1" && strings.Contains(v.Message, "tenant_stats")
	}) {
		t.Fatalf("evalShardState dropped SH-1 violation: %+v", stateVs)
	}
}

func TestCleanLifeAndDiskFullRunM33LightOpsAndProbe(t *testing.T) {
	NeedProcesses(t)
	ctx := Context(t)

	t.Run("clean_load_life", func(t *testing.T) {
		res := &Result{Seed: 1, LogLayer: ServerLogLayer}
		run := serverRun{
			seed: 1,
			lives: []serverLife{{
				load:  true,
				small: true,
			}},
			script: func(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
				return []workload.TxOp{workload.QueryStepOp("", history.Step{SQL: "SELECT 1"})}
			},
		}
		if _, err := runServerRun(ctx, run, t.TempDir(), res); err != nil {
			t.Fatal(err)
		}
		if len(res.Violations) != 0 {
			t.Fatalf("unexpected violations: %+v", res.Violations)
		}
		ops, err := history.Ops(res.History)
		if err != nil {
			t.Fatal(err)
		}
		hasTag := func(prefix string) bool {
			return slices.ContainsFunc(ops, func(op history.Op) bool {
				if op.Request == nil {
					return false
				}
				tg, ok := op.Request.Tag.Get()
				return ok && strings.HasPrefix(tg, prefix) && op.Outcome == history.OK
			})
		}
		for _, pfx := range []string{postDrainProbeTag, "m33.completed.alter.", "m33.completed.settle_emit.", "m33.completed.read."} {
			if !hasTag(pfx) {
				t.Errorf("clean load life did not execute OK op with tag prefix %q", pfx)
			}
		}
		if res.Scenes[statscheck.SceneStatsReadOK] == 0 {
			t.Errorf("stats_read_ok = 0 on clean load life")
		}
		if res.Scenes[completedcheck.SceneCompletedEventsReadOK] == 0 {
			t.Errorf("completed_events_read_ok = 0 on clean load life")
		}
	})

	t.Run("diskfull_mid_load_pre_kill_probe", func(t *testing.T) {
		res, _, err := runServerFault(context.WithoutCancel(ctx), t.TempDir(), planDiskFullMidLoad(1, nil, false))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Violations) != 0 {
			t.Fatalf("diskfull mid load violations: %+v", res.Violations)
		}
		ops, err := history.Ops(res.History)
		if err != nil {
			t.Fatal(err)
		}
		sawPreKillProbe := slices.ContainsFunc(ops, func(op history.Op) bool {
			if op.Request == nil || op.Request.Life != 0 {
				return false
			}
			tg, ok := op.Request.Tag.Get()
			return ok && tg == postDrainProbeTag && op.Outcome == history.OK
		})
		if !sawPreKillProbe {
			t.Fatal("planDiskFullMidLoad missed pre-kill post-drain system.queries probe on life 0")
		}
		if res.Scenes[statscheck.SceneStatsReadOK] == 0 || res.Scenes[completedcheck.SceneCompletedEventsReadOK] == 0 {
			t.Fatalf("diskfull mid load read checks missing: stats_read_ok=%d completed_events_read_ok=%d",
				res.Scenes[statscheck.SceneStatsReadOK], res.Scenes[completedcheck.SceneCompletedEventsReadOK])
		}
	})
}
