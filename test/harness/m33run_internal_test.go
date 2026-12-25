package harness

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestCheckM33ServerRunRunsCompletedCheckAndStripsChildScenes(t *testing.T) {
	const (
		objID    ids.ObjectID = 900
		streamID ids.ObjectID = 901
		sid                   = shardmap.GlobalID
	)
	var evID [16]byte
	evID[0] = 0x01
	evID[15] = 0xaa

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
		b, eerr := logentry.EncodeEntry(logentry.Entry{
			LSN:        lsn,
			LeaderTime: time.Unix(1_700_000_000, 0).UTC(),
			Mutations:  muts,
		})
		if eerr != nil {
			t.Fatal(eerr)
		}
		return history.Commit{LSN: lsn, Data: b}
	}
	// Commit 1 writes the consumer descriptor, commit 2 marks event in-flight,
	// commit 3 deletes the in-flight key (terminal ACK) without writing 0x02.
	commitsMissing := map[ids.ShardID][]history.Commit{
		sid: {
			enc(1, logentry.TablePut{Key: catalog.DescriptorKey(objID), Value: descBytes}),
			enc(2, logentry.TablePut{Key: actKey, Value: actVal}),
			enc(3, logentry.TableDelete{Key: actKey}),
		},
	}
	vs, _, err := checkM33ServerRun(nil, map[ids.ShardID]history.Model{}, commitsMissing, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout())
	if err != nil {
		t.Fatal(err)
	}
	foundEV12 := slices.ContainsFunc(vs, func(v history.Violation) bool {
		return v.Invariant == "EV-12"
	})
	if !foundEV12 {
		t.Fatalf("checkM33ServerRun missed seeded EV-12 violation: %+v", vs)
	}

	// Verify child-exported M33 scene names are stripped even when
	// completedcheck records CompletedEventRecorded internally.
	recKey, err := consumerkey.CompletedRecordKey(objID, keyspace.NoTenant(), evID)
	if err != nil {
		t.Fatal(err)
	}
	recVal, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{
		Seq:          1,
		CompletedAt:  ids.EpochMicros(1_700_000_000_000_000),
		Outcome:      consumerkey.CompletedOutcomeAck,
		DeliverCount: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	commitsValid := map[ids.ShardID][]history.Commit{
		sid: {
			enc(1, logentry.TablePut{Key: catalog.DescriptorKey(objID), Value: descBytes}),
			enc(2, logentry.TablePut{Key: actKey, Value: actVal}),
			enc(3,
				logentry.TableDelete{Key: actKey},
				logentry.TablePut{Key: recKey, Value: recVal},
			),
		},
	}
	_, scenes, err := checkM33ServerRun(nil, map[ids.ShardID]history.Model{}, commitsValid, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout())
	if err != nil {
		t.Fatal(err)
	}
	for _, sc := range check.M33SceneNames() {
		if _, leaked := scenes[sc]; leaked {
			t.Errorf("checkM33ServerRun leaked child-owned scene %q into parent scenes", sc)
		}
	}
}

func TestCheckM33ServerRunRunsStatsCheck(t *testing.T) {
	const qid = "019512ef-0000-7000-8000-000000000042"
	ops, err := history.Ops([]history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{
			EntryPoint: history.EntryGRPC,
			Tag:        opt.Some("target.tag"),
			Body:       history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t (id) VALUES (1)"}}},
		}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
		{Index: 2, Op: 1, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{
			EntryPoint: history.EntryGRPC,
			Body:       history.QueryRequest{Step: history.Step{SQL: "SELECT id, tag FROM system.queries"}},
		}}},
		{Index: 3, Op: 1, Worker: 1, Kind: history.EndRequestEvent{
			Outcome: history.OK,
			Response: opt.Some(history.Response{Results: []history.StepResult{{
				Columns: []history.Column{{Name: "id"}, {Name: "tag"}},
				Rows:    [][]history.Value{{history.UUIDValue(qid), history.StringValue("target.tag")}},
			}}}),
		}},
		{Index: 4, Op: 2, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{
			EntryPoint: history.EntryGRPC,
			Body: history.ControlRequest{
				SQL:            "KILL QUERY '" + qid + "'",
				KillTargetUUID: opt.Some(qid),
			},
		}}},
		{Index: 5, Op: 2, Worker: 1, Kind: history.EndRequestEvent{
			Outcome: history.OK,
			Control: opt.Some(history.ControlResult{Changed: opt.Some(true)}),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	commitOpIdx := map[checkcore.CommitRef]int{
		{Shard: shardmap.GlobalID, LSN: 1}: 0,
	}
	commitOpID := map[checkcore.CommitRef]int{
		{Shard: shardmap.GlobalID, LSN: 1}: ops[0].ID,
	}
	vs, _, err := checkM33ServerRun(ops, map[ids.ShardID]history.Model{}, map[ids.ShardID][]history.Commit{}, commitOpIdx, commitOpID, nil, nil, sqlmodel.DefaultTenantLayout())
	if err != nil {
		t.Fatal(err)
	}
	foundTX2 := slices.ContainsFunc(vs, func(v history.Violation) bool {
		return v.Invariant == "TX-2" && strings.Contains(v.Message, "Changed=true")
	})
	if !foundTX2 {
		t.Fatalf("checkM33ServerRun missed seeded TX-2 KILL QUERY violation: %+v", vs)
	}
}

func TestCheckM33ServerRunPostDrainProbe(t *testing.T) {
	probeCols := []history.Column{{Name: "id"}, {Name: "tag"}, {Name: "statement"}}
	selfRow := []history.Value{history.UUIDValue("019512ef-0000-7000-8000-000000000001"), history.StringValue(postDrainProbeTag), history.StringValue("SELECT id, tag, statement FROM system.queries")}
	leakRow := []history.Value{history.UUIDValue("019512ef-0000-7000-8000-000000000002"), history.StringValue("workload.leaked"), history.StringValue("SELECT 1")}

	makeOps := func(end history.EndRequestEvent) []history.Op {
		t.Helper()
		ops, err := history.Ops([]history.Event{
			{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{
				EntryPoint: history.EntryGRPC,
				Tag:        opt.Some(postDrainProbeTag),
				Body:       history.QueryRequest{Step: history.Step{SQL: "SELECT id, tag, statement FROM system.queries"}},
			}}},
			{Index: 1, Op: 0, Worker: 0, Kind: end},
		})
		if err != nil {
			t.Fatal(err)
		}
		return ops
	}

	t.Run("self_row_only_passes", func(t *testing.T) {
		ops := makeOps(history.EndRequestEvent{
			Outcome:  history.OK,
			Response: opt.Some(history.Response{Results: []history.StepResult{{Columns: probeCols, Rows: [][]history.Value{selfRow}}}}),
		})
		vs, _, err := checkM33ServerRun(ops, map[ids.ShardID]history.Model{}, map[ids.ShardID][]history.Commit{}, nil, nil, nil, []drainedProbeRef{{opID: 0, selfTag: postDrainProbeTag}}, sqlmodel.DefaultTenantLayout())
		if err != nil || len(vs) != 0 {
			t.Fatalf("self-row-only probe got vs=%+v err=%v, want none", vs, err)
		}
	})

	t.Run("leaked_row_fails_op3", func(t *testing.T) {
		ops := makeOps(history.EndRequestEvent{
			Outcome:  history.OK,
			Response: opt.Some(history.Response{Results: []history.StepResult{{Columns: probeCols, Rows: [][]history.Value{selfRow, leakRow}}}}),
		})
		vs, _, err := checkM33ServerRun(ops, map[ids.ShardID]history.Model{}, map[ids.ShardID][]history.Commit{}, nil, nil, nil, []drainedProbeRef{{opID: 0, selfTag: postDrainProbeTag}}, sqlmodel.DefaultTenantLayout())
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "OP-3" && strings.Contains(v.Message, "workload.leaked")
		}) {
			t.Fatalf("leaked system.queries row missed OP-3 violation: %+v", vs)
		}
	})

	t.Run("failed_probe_fails_op3", func(t *testing.T) {
		ops := makeOps(history.EndRequestEvent{
			Outcome: history.Fail,
			Reason:  opt.Some("UNAVAILABLE"),
			Error:   opt.Some("probe failed"),
		})
		vs, _, err := checkM33ServerRun(ops, map[ids.ShardID]history.Model{}, map[ids.ShardID][]history.Commit{}, nil, nil, nil, []drainedProbeRef{{opID: 0, selfTag: postDrainProbeTag}}, sqlmodel.DefaultTenantLayout())
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "OP-3" && strings.Contains(v.Message, "probe") }) {
			t.Fatalf("failed probe missed OP-3 violation: %+v", vs)
		}
	})

	t.Run("missing_probe_op_fails_op3", func(t *testing.T) {
		vs, _, err := checkM33ServerRun(nil, map[ids.ShardID]history.Model{}, map[ids.ShardID][]history.Commit{}, nil, nil, nil, []drainedProbeRef{{opID: 99, selfTag: postDrainProbeTag}}, sqlmodel.DefaultTenantLayout())
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "OP-3" && strings.Contains(v.Message, "99") }) {
			t.Fatalf("missing probe op missed OP-3 violation: %+v", vs)
		}
	})
}
