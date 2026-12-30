package harness

import (
	"os"
	"path/filepath"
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
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/completedcheck"
	"github.com/osmiadb/osmia/test/harness/check/statscheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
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
			LeaderTime: ids.StampOf(time.Unix(1_700_000_000, 0).UTC()),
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
	vs, _, err := checkM33ServerRun(nil, map[ids.ShardID]history.Model{}, commitsMissing, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), nil)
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
	_, scenes, err := checkM33ServerRun(nil, map[ids.ShardID]history.Model{}, commitsValid, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), nil)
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
	vs, _, err := checkM33ServerRun(ops, map[ids.ShardID]history.Model{}, map[ids.ShardID][]history.Commit{}, commitOpIdx, commitOpID, nil, nil, sqlmodel.DefaultTenantLayout(), nil)
	if err != nil {
		t.Fatal(err)
	}
	foundTX2 := slices.ContainsFunc(vs, func(v history.Violation) bool {
		return v.Invariant == "TX-2" && strings.Contains(v.Message, "Changed=true")
	})
	if !foundTX2 {
		t.Fatalf("checkM33ServerRun missed seeded TX-2 KILL QUERY violation: %+v", vs)
	}

	// Real uncommitted kill sequence with recorded system.queries lookup and
	// QUERY_KILLED target reason matches cleanly with zero unmatched kills.
	realKillOps, err := history.Ops([]history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{
			EntryPoint: history.EntryGRPC,
			Tag:        opt.Some("m33.kill.target"),
			Body:       history.TransactionRequest{},
		}}},
		{Index: 1, Op: 1, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{
			EntryPoint: history.EntryGRPC,
			Tag:        opt.Some("m33.kill.find"),
			Body:       history.QueryRequest{Step: history.Step{SQL: "SELECT id, tag FROM system.queries"}},
		}}},
		{Index: 2, Op: 1, Worker: 1, Kind: history.EndRequestEvent{
			Outcome: history.OK,
			Response: opt.Some(history.Response{Results: []history.StepResult{{
				Columns: []history.Column{{Name: "id"}, {Name: "tag"}},
				Rows:    [][]history.Value{{history.UUIDValue(qid), history.StringValue("m33.kill.target")}},
			}}}),
		}},
		{Index: 3, Op: 2, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{
			EntryPoint: history.EntryGRPC,
			Tag:        opt.Some("m33.kill.ctrl"),
			Body: history.ControlRequest{
				SQL:            "KILL QUERY '" + qid + "'",
				KillTargetUUID: opt.Some(qid),
			},
		}}},
		{Index: 4, Op: 2, Worker: 1, Kind: history.EndRequestEvent{
			Outcome: history.OK,
			Control: opt.Some(history.ControlResult{Changed: opt.Some(true)}),
		}},
		{Index: 5, Op: 0, Worker: 0, Kind: history.EndRequestEvent{
			Outcome: history.Fail,
			Reason:  opt.Some(reasons.QueryKilled.Reason()),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cleanVs, cleanScenes, err := checkM33ServerRun(realKillOps, map[ids.ShardID]history.Model{}, map[ids.ShardID][]history.Commit{}, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(cleanVs) != 0 {
		t.Fatalf("clean real kill got unexpected violations: %+v", cleanVs)
	}
	if got := cleanScenes[statscheck.SceneKillTargetUnmatched]; got != 0 {
		t.Fatalf("clean real kill kill_target_unmatched = %d, want 0", got)
	}

	// Same recorded QUERY_KILLED target WITH a commit must report TX-2.
	badKillVs, _, err := checkM33ServerRun(
		realKillOps,
		map[ids.ShardID]history.Model{},
		map[ids.ShardID][]history.Commit{},
		map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0},
		map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: realKillOps[0].ID},
		nil, nil, sqlmodel.DefaultTenantLayout(), nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(badKillVs, func(v history.Violation) bool {
		return v.Invariant == "TX-2" && strings.Contains(v.Message, "QUERY_KILLED")
	}) {
		t.Fatalf("committed QUERY_KILLED target missed TX-2 violation: %+v", badKillVs)
	}
}

func TestCheckM33ServerRunWiresReadsAndPurgedTenants(t *testing.T) {
	const (
		qID   ids.ObjectID = 950
		evStr              = "019512ef-0000-7000-8000-000000000099"
	)
	evID := [16]byte{0x01, 0x95, 0x12, 0xef, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, 0x99}
	layout := sqlmodel.DefaultTenantLayout()
	ref := layout.Ref(layout.Base(), "t0")
	tn := layout.Keyspace(ref)
	tid, _ := tn.ID()
	sid := shardmap.Default().ShardForTenant(tn.TypeID(), tid)
	sp, err := keyspace.TenantStatsSpan(tn.Scope())
	if err != nil {
		t.Fatal(err)
	}
	nameVal, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindQueue, ID: catalog.ObjectID(qID)})
	if err != nil {
		t.Fatal(err)
	}
	recKey, err := consumerkey.CompletedRecordKey(qID, tn, evID)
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
	enc := func(lsn logentry.LSN, muts ...logentry.Mutation) history.Commit {
		t.Helper()
		b, eerr := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(time.Unix(1_700_000_000, 0).UTC()), Mutations: muts})
		if eerr != nil {
			t.Fatal(eerr)
		}
		return history.Commit{LSN: lsn, Data: b}
	}
	commits := map[ids.ShardID][]history.Commit{
		shardmap.MetaID: {enc(1, logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "alt_ev_m33_lq"), Value: nameVal})},
		sid: {
			enc(1, logentry.TablePut{Key: recKey, Value: recVal}),
			enc(2, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}),
		},
	}
	prePurgeTS := time.Unix(1_700_000_000-3600, 0).UTC().Format(time.RFC3339Nano)
	mkOps := func(tnRows [][]history.Value, evRows [][]history.Value) []history.Op {
		t.Helper()
		ops, oerr := history.Ops([]history.Event{
			{Index: 0, Op: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tenant: opt.Some(ref), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "PURGE TENANT FORCE"}}}}}},
			{Index: 1, Op: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
			{Index: 2, Op: 1, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT * FROM system.statement_stats"}}}}},
			{Index: 3, Op: 1, Kind: history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "period_start"}}}}})}},
			{Index: 4, Op: 2, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.QueryRequest{Step: history.Step{SQL: "CROSS TENANT SELECT * FROM system.tenant_stats"}}}}},
			{Index: 5, Op: 2, Kind: history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "period_start"}, {Name: "tenant_type"}, {Name: "tenant"}}, Rows: tnRows}}})}},
			{Index: 6, Op: 3, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tenant: opt.Some(ref), Body: history.QueryRequest{Step: history.Step{SQL: "SELECT _event_id, _outcome FROM completed_events(alt_ev_m33_lq)"}}}}},
			{Index: 7, Op: 3, Kind: history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "_event_id"}, {Name: "_outcome"}}, Rows: evRows}}})}},
		})
		if oerr != nil {
			t.Fatal(oerr)
		}
		return ops
	}
	purgeRef := checkcore.CommitRef{Shard: sid, LSN: 2}
	validVs, validScenes, err := checkM33ServerRun(mkOps(nil, nil), map[ids.ShardID]history.Model{}, commits, map[checkcore.CommitRef]int{purgeRef: 0}, map[checkcore.CommitRef]int{purgeRef: 0}, nil, nil, layout, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(validVs) != 0 {
		t.Fatalf("clean reads got unexpected violations: %+v", validVs)
	}
	if validScenes[statscheck.SceneStatsReadOK] < 2 {
		t.Fatalf("stats_read_ok = %d, want >= 2", validScenes[statscheck.SceneStatsReadOK])
	}
	if validScenes[completedcheck.SceneCompletedEventsReadOK] < 1 {
		t.Fatalf("completed_events_read_ok = %d, want >= 1", validScenes[completedcheck.SceneCompletedEventsReadOK])
	}

	badVs, _, err := checkM33ServerRun(
		mkOps(
			[][]history.Value{{{Timestamp: &prePurgeTS}, history.StringValue("public.h_tenant"), history.StringValue("t0")}},
			[][]history.Value{{history.UUIDValue(evStr), history.StringValue("ACK")}},
		),
		map[ids.ShardID]history.Model{}, commits,
		map[checkcore.CommitRef]int{purgeRef: 0},
		map[checkcore.CommitRef]int{purgeRef: 0},
		nil, nil, layout, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(badVs, func(v history.Violation) bool {
		return v.Invariant == "TN-2" && strings.Contains(v.Message, "purged tenant")
	}) {
		t.Fatalf("purged tenant returned by system.tenant_stats missed TN-2: %+v", badVs)
	}
	if !slices.ContainsFunc(badVs, func(v history.Violation) bool {
		return v.Invariant == "SE-8" && strings.Contains(v.Message, "purged tenant event")
	}) {
		t.Fatalf("purged event returned by completed_events missed SE-8: %+v", badVs)
	}

	// The purge of commits leaves the completed event record in the layer.
	liveLayers := map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(recKey): string(recVal)}}}
	liveVs, _, err := checkM33ServerRun(mkOps(nil, nil), liveLayers, commits, map[checkcore.CommitRef]int{purgeRef: 0}, map[checkcore.CommitRef]int{purgeRef: 0}, nil, nil, layout, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(liveVs, func(v history.Violation) bool {
		return v.Invariant == "SE-8" && strings.Contains(v.Message, "still has live completed_event key")
	}) {
		t.Fatalf("live completed event of a purged tenant missed SE-8: %+v", liveVs)
	}
}

func TestCheckServerRunWithProbesPropagatesM33Violations(t *testing.T) {
	const (
		objID    ids.ObjectID = 960
		streamID ids.ObjectID = 961
	)
	var evID [16]byte
	evID[0] = 0x09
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
	dir := t.TempDir()
	walDir := filepath.Join(dir, "data", serverWALDir)
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cl, err := commitlog.Open(vfs.OS{}, walDir, commitlog.Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatal(err)
	}
	sh, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		_ = cl.Close()
		t.Fatal(err)
	}
	for i, muts := range [][]logentry.Mutation{
		{logentry.TablePut{Key: catalog.DescriptorKey(objID), Value: descBytes}},
		{logentry.TablePut{Key: actKey, Value: actVal}},
		{logentry.TableDelete{Key: actKey}},
	} {
		data, eerr := logentry.EncodeEntry(logentry.Entry{
			LSN:        logentry.LSN(i + 1),
			LeaderTime: ids.StampOf(time.Unix(1_700_000_000+int64(i), 0).UTC()),
			Mutations:  muts,
		})
		if eerr != nil {
			_ = cl.Close()
			t.Fatal(eerr)
		}
		res, aerr := sh.Append(t.Context(), data)
		if aerr != nil {
			_ = cl.Close()
			t.Fatal(aerr)
		}
		var tk logentry.Ticket
		switch v := res.(type) {
		case logentry.Accepted:
			tk = v.Ticket
		case logentry.Full:
			_ = cl.Close()
			t.Fatalf("Append returned Full; expected Accepted")
		default:
			_ = cl.Close()
			t.Fatalf("Append returned unexpected result %T", res)
		}
		if werr := sh.WaitCommitted(t.Context(), tk); werr != nil {
			_ = cl.Close()
			t.Fatal(werr)
		}
	}
	if err := cl.Close(); err != nil {
		t.Fatal(err)
	}
	res := &Result{Seed: 1, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	probes := []drainedProbeRef{{opID: 77, selfTag: postDrainProbeTag}}
	if err := checkServerRunWithProbes(t.Context(), dir, filepath.Join(dir, "data"), res, false, false, workload.LifeEnds{}, nil, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout(), check.SecretWatch{}, probes); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(res.Violations, func(v history.Violation) bool { return v.Invariant == "EV-12" }) {
		t.Fatalf("checkServerRunWithProbes dropped EV-12 violation: %+v", res.Violations)
	}
	if !slices.ContainsFunc(res.Violations, func(v history.Violation) bool { return v.Invariant == "OP-3" && strings.Contains(v.Message, "77") }) {
		t.Fatalf("checkServerRunWithProbes dropped OP-3 probe violation: %+v", res.Violations)
	}
}

func TestBuildPostPurgeActivity(t *testing.T) {
	layout := sqlmodel.DefaultTenantLayout()
	ref := layout.Ref(layout.Base(), "t0")
	tn := layout.Keyspace(ref)
	id, _ := tn.ID()
	sid := shardmap.Default().ShardForTenant(tn.TypeID(), id)
	sp, err := keyspace.TenantStatsSpan(tn.Scope())
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1_700_000_000, 0).UTC()
	rowKey, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{PeriodStart: ids.StatsPeriodStartOf(ids.EpochMicros(at.UnixMicro())), Tenant: tn})
	if err != nil {
		t.Fatal(err)
	}
	enc := func(l logentry.LSN, m logentry.Mutation) history.Commit {
		b, e := logentry.EncodeEntry(logentry.Entry{LSN: l, LeaderTime: ids.StampOf(at), Mutations: []logentry.Mutation{m}})
		if e != nil {
			t.Fatal(e)
		}
		return history.Commit{LSN: l, Data: b}
	}
	commits := map[ids.ShardID][]history.Commit{sid: {
		enc(5, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}),
		enc(10, logentry.TablePut{Key: rowKey, Value: keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{QueryCount: 1})}),
	}}
	purge := history.Request{EntryPoint: history.EntryGRPC, Tenant: opt.Some(ref), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "PURGE TENANT FORCE"}}}}
	q := history.Request{EntryPoint: history.EntryGRPC, Tenant: opt.Some(ref), Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}
	ok := history.EndRequestEvent{Outcome: history.OK}
	endOf := func(o history.Outcome) history.EndRequestEvent {
		return history.EndRequestEvent{Outcome: o, Error: opt.Some("err")}
	}
	inv := func(i, op, w int, r history.Request) history.Event {
		return history.Event{Index: i, Op: op, Worker: w, Kind: history.InvokeRequestEvent{Request: r}}
	}
	end := func(i, op, w int, e history.EndRequestEvent) history.Event {
		return history.Event{Index: i, Op: op, Worker: w, Kind: e}
	}
	for _, tc := range []struct {
		name    string
		evs     []history.Event
		purgeOp int
		wantTN2 bool
	}{
		{"later OK", []history.Event{inv(0, 0, 0, purge), end(1, 0, 0, ok), inv(2, 1, 1, q), end(3, 1, 1, ok)}, 0, false},
		{"later aborted Fail", []history.Event{inv(0, 0, 0, purge), end(1, 0, 0, ok), inv(2, 1, 1, q), end(3, 1, 1, endOf(history.Fail))}, 0, false},
		{"concurrent before purge ack", []history.Event{inv(0, 0, 0, purge), inv(1, 1, 1, q), end(2, 0, 0, ok), end(3, 1, 1, ok)}, 0, false},
		{"purge Unknown same life", []history.Event{inv(0, 0, 0, purge), end(1, 0, 0, endOf(history.Unknown)), inv(2, 1, 1, q), end(3, 1, 1, ok)}, 0, false},
		{"strictly before purge", []history.Event{inv(0, 0, 1, q), end(1, 0, 1, ok), inv(2, 1, 0, purge), end(3, 1, 0, ok)}, 1, true},
	} {
		ops, oerr := history.Ops(tc.evs)
		if oerr != nil {
			t.Fatal(oerr)
		}
		idx := map[checkcore.CommitRef]int{{Shard: sid, LSN: 5}: tc.purgeOp}
		vs, _, cerr := checkM33ServerRun(ops, nil, commits, idx, idx, nil, nil, layout, nil)
		if cerr != nil {
			t.Fatal(cerr)
		}
		hasTN2 := slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "TN-2" })
		if hasTN2 != tc.wantTN2 {
			t.Errorf("%s: hasTN2=%t, want %t (violations=%+v)", tc.name, hasTN2, tc.wantTN2, vs)
		}
	}
}

func TestQueriesOnlySelfTagRejectsEmptyAndMissingTag(t *testing.T) {
	cols := []history.Column{{Name: "id"}, {Name: "tag"}, {Name: "statement"}}
	selfRow := []history.Value{history.UUIDValue("019512ef-0000-7000-8000-000000000001"), history.StringValue(postDrainProbeTag), history.StringValue("SELECT 1")}
	if !queriesOnlySelfTag(&history.Response{Results: []history.StepResult{{Columns: cols, Rows: [][]history.Value{selfRow}}}}, postDrainProbeTag) {
		t.Fatal("single self row rejected")
	}
	if queriesOnlySelfTag(&history.Response{Results: []history.StepResult{{Columns: cols}}}, postDrainProbeTag) {
		t.Fatal("empty system.queries response accepted")
	}
	if queriesOnlySelfTag(&history.Response{Results: []history.StepResult{{Columns: cols, Rows: [][]history.Value{selfRow, selfRow}}}}, postDrainProbeTag) {
		t.Fatal("duplicate self row accepted")
	}
	if queriesOnlySelfTag(&history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "id"}}}}}, postDrainProbeTag) {
		t.Fatal("missing tag column accepted")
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
		vs, _, err := checkM33ServerRun(ops, map[ids.ShardID]history.Model{}, map[ids.ShardID][]history.Commit{}, nil, nil, nil, []drainedProbeRef{{opID: 0, selfTag: postDrainProbeTag}}, sqlmodel.DefaultTenantLayout(), nil)
		if err != nil || len(vs) != 0 {
			t.Fatalf("self-row-only probe got vs=%+v err=%v, want none", vs, err)
		}
	})

	t.Run("leaked_row_fails_op3", func(t *testing.T) {
		ops := makeOps(history.EndRequestEvent{
			Outcome:  history.OK,
			Response: opt.Some(history.Response{Results: []history.StepResult{{Columns: probeCols, Rows: [][]history.Value{selfRow, leakRow}}}}),
		})
		vs, _, err := checkM33ServerRun(ops, map[ids.ShardID]history.Model{}, map[ids.ShardID][]history.Commit{}, nil, nil, nil, []drainedProbeRef{{opID: 0, selfTag: postDrainProbeTag}}, sqlmodel.DefaultTenantLayout(), nil)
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
		vs, _, err := checkM33ServerRun(ops, map[ids.ShardID]history.Model{}, map[ids.ShardID][]history.Commit{}, nil, nil, nil, []drainedProbeRef{{opID: 0, selfTag: postDrainProbeTag}}, sqlmodel.DefaultTenantLayout(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "OP-3" && strings.Contains(v.Message, "probe") }) {
			t.Fatalf("failed probe missed OP-3 violation: %+v", vs)
		}
	})

	t.Run("missing_probe_op_fails_op3", func(t *testing.T) {
		vs, _, err := checkM33ServerRun(nil, map[ids.ShardID]history.Model{}, map[ids.ShardID][]history.Commit{}, nil, nil, nil, []drainedProbeRef{{opID: 99, selfTag: postDrainProbeTag}}, sqlmodel.DefaultTenantLayout(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "OP-3" && strings.Contains(v.Message, "99") }) {
			t.Fatalf("missing probe op missed OP-3 violation: %+v", vs)
		}
	})
}

func TestPostPurgeMinPeriodsSkipsWallStartWhenPinned(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	ref := checkcore.CommitRef{Shard: shardmap.GlobalID, LSN: 5}
	purges := []tenantPurgeCommit{{shard: shardmap.GlobalID, lsn: 5}}
	commitOpIdx := map[checkcore.CommitRef]int{ref: 0}
	ops := []history.Op{{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Life: 0}}}

	pinnedLives := []workload.LifeClock{
		{Life: 0, WallStart: t0, WallEnd: t0.Add(time.Second)},
		{
			Life:      1,
			WallStart: t0.Add(-2 * time.Hour),
			WallEnd:   t0.Add(-2*time.Hour + time.Second),
			Moves: []workload.ClockMove{{
				Kind:         workload.ClockSet{Target: t0.Add(time.Hour)},
				BeforeEvents: 0,
				AfterEvents:  opt.Some(0),
				BeforeMono:   0,
				AfterMono:    0,
				WallAfter:    opt.Some(t0.Add(time.Hour)),
			}},
		},
	}
	gotPinned := postPurgeMinPeriods(purges, commitOpIdx, ops, pinnedLives)
	wantPinned := ids.StatsPeriodStartOf(ids.EpochMicrosOf(t0.Add(time.Hour)))
	if gotPinned[ref] != wantPinned {
		t.Fatalf("pinned life min period = %d, want %d (must skip WallStart)", gotPinned[ref], wantPinned)
	}

	unpinnedLives := []workload.LifeClock{
		{Life: 0, WallStart: t0, WallEnd: t0.Add(time.Second)},
		{Life: 1, WallStart: t0.Add(-2 * time.Hour), WallEnd: t0.Add(-2*time.Hour + time.Second)},
	}
	gotUnpinned := postPurgeMinPeriods(purges, commitOpIdx, ops, unpinnedLives)
	wantUnpinned := ids.StatsPeriodStartOf(ids.EpochMicrosOf(t0.Add(-2 * time.Hour)))
	if gotUnpinned[ref] != wantUnpinned {
		t.Fatalf("unpinned life min period = %d, want %d", gotUnpinned[ref], wantUnpinned)
	}
}
