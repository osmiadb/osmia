package check

import (
	"crypto/sha256"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/quiescecheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestCheckRunTransactionsChecksScheduleEnds(t *testing.T) {
	const schedID catalog.ObjectID = 900
	base := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	sched := &catalog.Schedule{
		ID:           schedID,
		Cron:         "* * * * *",
		TimeZone:     "UTC",
		Anchor:       catalog.StampAt(ids.EpochMicrosOf(base)),
		MaxSizeBytes: 64 << 20,
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight:   opt.Some[uint64](1),
			AckWait:       workload.Micros(5 * time.Minute),
			MaxDeliver:    5,
			MaxDefer:      100,
			RetryDelayMin: workload.Micros(5 * time.Second),
			RetryDelayMax: workload.Micros(5 * time.Minute),
		},
	}
	descBytes, err := catalog.EncodeDescriptor(sched)
	if err != nil {
		t.Fatal(err)
	}
	targetBytes, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindSchedule, ID: schedID})
	if err != nil {
		t.Fatal(err)
	}
	entryBytes, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: base,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(schedID), Value: descBytes},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "s"), Value: targetBytes},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	commits := []history.Commit{{LSN: 1, Data: entryBytes}}
	shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.MetaID}
	consumes := []history.ConsumeRecord{
		{
			Index:    0,
			At:       2,
			Kind:     history.ConsumeControl,
			Consumer: "s",
			Control: &history.ControlRecord{
				Action:  workload.ActionPause,
				Kind:    workload.KindSchedule,
				Invoked: 1,
				Before:  0,
				Outcome: history.OK,
				Count:   0,
				Changed: true,
			},
		},
		{
			Index:    1,
			At:       4,
			Kind:     history.ConsumeControl,
			Consumer: "s",
			Control: &history.ControlRecord{
				Action:  workload.ActionPause,
				Kind:    workload.KindSchedule,
				Invoked: 3,
				Before:  1,
				Outcome: history.OK,
				Count:   0,
				Changed: true,
			},
		},
	}
	c, err := CheckRunTransactions(nil, commits, shardOf, consumes, nil, sqlmodel.DefaultTenantLayout())
	if err != nil {
		t.Fatalf("CheckRunTransactions: %v", err)
	}
	vs := c.Violations()
	if !slices.ContainsFunc(vs, func(v history.Violation) bool {
		return v.Invariant == "CR-4" && strings.Contains(v.Message, "succeeded with changed true")
	}) {
		t.Fatalf("CheckRunTransactions violations = %v, want CR-4 from schedulecheck.CheckEnds", vs)
	}
}

func TestBuildEpochCommitsAndCheckRunTransactionsQuiescePipeline(t *testing.T) {
	base := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	mustControlBytes := func(paused bool) []byte {
		t.Helper()
		st := catalog.ControlState{BackgroundPaused: paused}
		if paused {
			st.BackgroundPausedAtMicros = opt.Some(ids.EpochMicrosOf(base))
		} else {
			st.ScheduleResumeMicros = opt.Some(ids.EpochMicrosOf(base.Add(time.Minute)))
		}
		raw, err := catalog.EncodeControlState(st)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	mustFrame := func(shard ids.ShardID, lsn logentry.LSN, e logentry.Entry) commitlog.FrameEntry {
		t.Helper()
		data, err := logentry.EncodeEntry(e)
		if err != nil {
			t.Fatal(err)
		}
		return commitlog.FrameEntry{ShardID: shard, LSN: lsn, Data: data}
	}
	mustDeliverPut := func(cid ids.ObjectID, evByte byte, token uint64) logentry.TablePut {
		t.Helper()
		evID := [16]byte{evByte}
		k, err := consumerkey.ConsumerActiveKey(cid, keyspace.NoTenant(), consumerkey.BandInStream, evID)
		if err != nil {
			t.Fatal(err)
		}
		v := consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{
			State:        consumerkey.StateDelivering,
			Token:        token,
			DeliverCount: 1,
		})
		return logentry.TablePut{Key: k, Value: v}
	}
	const (
		streamID catalog.ObjectID = 800
		consID   catalog.ObjectID = 801
		schedID  catalog.ObjectID = 802
	)
	metaCatalogMuts := func(paused bool) []logentry.Mutation {
		streamDesc, err := catalog.EncodeDescriptor(&catalog.Stream{ID: streamID, OnFull: catalog.OnFullReject})
		if err != nil {
			t.Fatal(err)
		}
		streamName, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindStream, ID: streamID})
		if err != nil {
			t.Fatal(err)
		}
		consDesc, err := catalog.EncodeDescriptor(&catalog.Consumer{
			ID:           consID,
			Stream:       streamID,
			StreamSchema: "public",
			StreamName:   "s_bg",
			Start:        catalog.StartEarliest{},
			DeliveryPolicy: catalog.DeliveryPolicy{
				MaxInflight:   opt.Some[uint64](1),
				AckWait:       catalog.ConsumerAckWaitMinMicros,
				MaxDeliver:    5,
				MaxDefer:      5,
				RetryDelayMin: catalog.ConsumerRetryDelayMinMicros,
				RetryDelayMax: catalog.ConsumerRetryDelayMinMicros,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		consName, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindConsumer, ID: consID})
		if err != nil {
			t.Fatal(err)
		}
		schedDesc, err := catalog.EncodeDescriptor(&catalog.Schedule{
			ID:           schedID,
			Cron:         "* * * * *",
			TimeZone:     "UTC",
			Anchor:       catalog.StampAt(ids.EpochMicrosOf(base)),
			MaxSizeBytes: 64 << 20,
			DeliveryPolicy: catalog.DeliveryPolicy{
				MaxInflight:   opt.Some[uint64](1),
				AckWait:       workload.Micros(5 * time.Minute),
				MaxDeliver:    5,
				MaxDefer:      100,
				RetryDelayMin: workload.Micros(5 * time.Second),
				RetryDelayMax: workload.Micros(5 * time.Minute),
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		schedName, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindSchedule, ID: schedID})
		if err != nil {
			t.Fatal(err)
		}
		return []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(streamID), Value: streamDesc},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "s_bg"), Value: streamName},
			logentry.TablePut{Key: catalog.DescriptorKey(consID), Value: consDesc},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "c_bg"), Value: consName},
			logentry.TablePut{Key: catalog.DescriptorKey(schedID), Value: schedDesc},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "sch_bg"), Value: schedName},
			logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(paused)},
		}
	}
	schedFirePut := logentry.TablePut{
		Key:   streamkey.ScheduleStateKey(ids.ObjectID(schedID)),
		Value: streamkey.EncodeScheduleState(streamkey.ScheduleState{}),
	}

	t.Run("paused Global reports OP-4 for ConsumerDeliver and ScheduleFire", func(t *testing.T) {
		frames := []commitlog.FrameEntry{
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: base, Mutations: metaCatalogMuts(true)}),
			mustFrame(shardmap.GlobalID, 1, logentry.Entry{
				LeaderTime:     base,
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(true)}},
			}),
			mustFrame(shardmap.GlobalID, 2, logentry.Entry{
				LeaderTime: base,
				Mutations:  []logentry.Mutation{mustDeliverPut(ids.ObjectID(consID), 1, 11)},
			}),
			mustFrame(shardmap.GlobalID, 3, logentry.Entry{
				LeaderTime: base,
				Mutations:  []logentry.Mutation{schedFirePut},
			}),
		}
		commits, shardOf, _, _, err := BuildEpochCommits(frames)
		if err != nil {
			t.Fatalf("BuildEpochCommits: %v", err)
		}
		consumes := []history.ConsumeRecord{{
			Kind: history.ConsumeControl,
			Control: &history.ControlRecord{
				Action:  "PAUSE",
				Kind:    workload.KindBackground,
				Outcome: history.OK,
				Changed: true,
			},
		}}
		c, err := CheckRunTransactions(nil, commits, shardOf, consumes, nil, sqlmodel.DefaultTenantLayout())
		if err != nil {
			t.Fatalf("CheckRunTransactions: %v", err)
		}
		vs := c.Violations()
		hasOP4 := func(sub string) bool {
			return slices.ContainsFunc(vs, func(v history.Violation) bool {
				return v.Invariant == "OP-4" && strings.Contains(v.Message, string(shardmap.GlobalID)) && strings.Contains(v.Message, sub)
			})
		}
		if !hasOP4("ConsumerDeliver") || !hasOP4("ScheduleFire") {
			t.Fatalf("violations = %+v, want OP-4 for ConsumerDeliver and ScheduleFire on %s", vs, shardmap.GlobalID)
		}
		scenes := c.Scenes()
		if scenes[quiescecheck.SceneBackgroundPaused] != 2 {
			t.Fatalf("%s = %d, want 2 (Meta + Global)", quiescecheck.SceneBackgroundPaused, scenes[quiescecheck.SceneBackgroundPaused])
		}
		if scenes[quiescecheck.SceneBackgroundQuiesceCLI] != 0 {
			t.Fatalf("%s = %d, want 0", quiescecheck.SceneBackgroundQuiesceCLI, scenes[quiescecheck.SceneBackgroundQuiesceCLI])
		}
	})

	t.Run("resumed Global reports no OP-4", func(t *testing.T) {
		frames := []commitlog.FrameEntry{
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: base, Mutations: metaCatalogMuts(true)}),
			mustFrame(shardmap.GlobalID, 1, logentry.Entry{
				LeaderTime:     base,
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(true)}},
			}),
			mustFrame(shardmap.MetaID, 2, logentry.Entry{
				LeaderTime: base.Add(time.Minute),
				Mutations:  []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(false)}},
			}),
			mustFrame(shardmap.GlobalID, 2, logentry.Entry{
				LeaderTime:     base.Add(time.Minute),
				CatalogVersion: 2,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(false)}},
			}),
			mustFrame(shardmap.GlobalID, 3, logentry.Entry{
				LeaderTime: base.Add(time.Minute),
				Mutations:  []logentry.Mutation{mustDeliverPut(ids.ObjectID(consID), 2, 12)},
			}),
			mustFrame(shardmap.GlobalID, 4, logentry.Entry{
				LeaderTime: base.Add(time.Minute),
				Mutations:  []logentry.Mutation{schedFirePut},
			}),
		}
		commits, shardOf, _, _, err := BuildEpochCommits(frames)
		if err != nil {
			t.Fatalf("BuildEpochCommits: %v", err)
		}
		c, err := CheckRunTransactions(nil, commits, shardOf, nil, nil, sqlmodel.DefaultTenantLayout())
		if err != nil {
			t.Fatalf("CheckRunTransactions: %v", err)
		}
		if vs := c.Violations(); slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "OP-4" }) {
			t.Fatalf("resumed Global reported unexpected OP-4 violations: %+v", vs)
		}
		scenes := c.Scenes()
		if scenes[quiescecheck.SceneBackgroundPaused] != 2 || scenes[quiescecheck.SceneBackgroundResumed] != 2 {
			t.Fatalf("scenes = %+v, want paused=2 resumed=2", scenes)
		}
	})

	t.Run("paused Global sync entry that liquidates a Schedule reports no OP-4", func(t *testing.T) {
		frames := []commitlog.FrameEntry{
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: base, Mutations: metaCatalogMuts(true)}),
			mustFrame(shardmap.GlobalID, 1, logentry.Entry{
				LeaderTime:     base,
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(true)}},
			}),
			mustFrame(shardmap.MetaID, 2, logentry.Entry{LeaderTime: base, Mutations: metaCatalogMuts(true)}),
			mustFrame(shardmap.GlobalID, 2, logentry.Entry{
				LeaderTime:     base,
				CatalogVersion: 2,
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(true)},
					schedFirePut,
				},
			}),
		}
		commits, shardOf, _, _, err := BuildEpochCommits(frames)
		if err != nil {
			t.Fatalf("BuildEpochCommits: %v", err)
		}
		c, err := CheckRunTransactions(nil, commits, shardOf, nil, nil, sqlmodel.DefaultTenantLayout())
		if err != nil {
			t.Fatalf("CheckRunTransactions: %v", err)
		}
		if vs := c.Violations(); slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "OP-4" }) {
			t.Fatalf("Global sync entry reported unexpected OP-4 violations: %+v", vs)
		}
	})

	t.Run("paused non-Global data shard reports OP-4", func(t *testing.T) {
		dataShard := shardmap.DefaultDataShardIDs()[0]
		frames := []commitlog.FrameEntry{
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: base, Mutations: metaCatalogMuts(true)}),
			mustFrame(dataShard, 1, logentry.Entry{
				LeaderTime:     base,
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(true)}},
			}),
			mustFrame(dataShard, 2, logentry.Entry{
				LeaderTime: base,
				Mutations:  []logentry.Mutation{mustDeliverPut(ids.ObjectID(consID), 3, 13)},
			}),
		}
		commits, shardOf, _, _, err := BuildEpochCommits(frames)
		if err != nil {
			t.Fatalf("BuildEpochCommits: %v", err)
		}
		c, err := CheckRunTransactions(nil, commits, shardOf, nil, nil, sqlmodel.DefaultTenantLayout())
		if err != nil {
			t.Fatalf("CheckRunTransactions: %v", err)
		}
		if vs := c.Violations(); !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "OP-4" && strings.Contains(v.Message, string(dataShard)) && strings.Contains(v.Message, "ConsumerDeliver")
		}) {
			t.Fatalf("violations = %+v, want OP-4 ConsumerDeliver on %s", vs, dataShard)
		}
	})

	t.Run("paused non-Global data shard with stamped CatalogVersion equal to prev reports OP-4", func(t *testing.T) {
		dataShard := shardmap.DefaultDataShardIDs()[0]
		frames := []commitlog.FrameEntry{
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: base, Mutations: metaCatalogMuts(true)}),
			mustFrame(dataShard, 1, logentry.Entry{
				LeaderTime:     base,
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(true)}},
			}),
			mustFrame(dataShard, 2, logentry.Entry{
				LeaderTime:     base,
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{mustDeliverPut(ids.ObjectID(consID), 4, 14)},
			}),
		}
		commits, shardOf, _, _, err := BuildEpochCommits(frames)
		if err != nil {
			t.Fatalf("BuildEpochCommits: %v", err)
		}
		c, err := CheckRunTransactions(nil, commits, shardOf, nil, nil, sqlmodel.DefaultTenantLayout())
		if err != nil {
			t.Fatalf("CheckRunTransactions: %v", err)
		}
		if vs := c.Violations(); !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "OP-4" && strings.Contains(v.Message, string(dataShard)) && strings.Contains(v.Message, "ConsumerDeliver")
		}) {
			t.Fatalf("violations = %+v, want OP-4 ConsumerDeliver on %s", vs, dataShard)
		}
	})
}

func TestCheckEntryAllowsEmptyDroppedChildTableDescriptorUpdate(t *testing.T) {
	parent := catalog.NewTable(10)
	parent.KeyVersion = catalog.NewTableKeyVersion
	pk, err := parent.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := parent.SetPrimaryKey("parent_pk", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	parent.IncomingTableLinks = []catalog.IncomingTableLink{{Table: 11, Link: 1}}

	child := catalog.NewTable(11)
	child.KeyVersion = catalog.NewTableKeyVersion
	cpk, err := child.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	fk, err := child.AddColumn("p", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := child.SetPrimaryKey("child_pk", []catalog.ColumnID{cpk}); err != nil {
		t.Fatal(err)
	}
	child.Links = []catalog.Link{{
		ID:           1,
		Name:         "child_p",
		Columns:      []catalog.ColumnID{fk},
		TargetSchema: "public",
		TargetTable:  parent.ID,
		TargetName:   "parent",
		Enforced:     true,
	}}

	// Both tables are intentionally empty (zero rows in m.rows).
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	applyTableFixture(t, m, 1, "parent", parent)
	applyTableFixture(t, m, 1, "child", child)

	parentAfter := parent.Clone()
	parentAfter.IncomingTableLinks = nil

	ch := txmodel.NewEntryChanges()
	ch.Tables[parent.ID] = parentAfter
	ch.Deletes = [][]byte{
		catalog.NameKey(catalog.PublicID, "child"),
		catalog.DescriptorKey(child.ID),
	}
	for _, span := range catalog.TableSpans(child.ID) {
		ch.Ranges = append(ch.Ranges, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	}

	step := history.Step{SQL: "DROP TABLE child"}
	p, perr := syntax.Parse(step.SQL)
	if perr != nil {
		t.Fatal(perr)
	}
	c := &TxChecker{
		ops:    []history.Op{{ID: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{step}}}}},
		model:  m,
		ddl:    ddlcheck.NewChecker(),
		probes: probecheck.NewChecker(1),
		idem:   idempotency.NewTracker(1),
		tables: tablecheck.NewTracker(),
	}
	if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, staticRefusalAll(c.probes.Statements)); err != nil {
		t.Fatal(err)
	}
	out, err := c.checkEntryAs(2, 0, ch, []syntax.Statement{p.Statement}, []history.Step{step}, 0)
	if err != nil {
		t.Fatalf("checkEntryAs: %v", err)
	}
	if !out.Clean() {
		t.Fatalf("checkEntryAs reported false violations for empty dropped child table: %v", out.Violations())
	}
}

func TestCheckRunTransactionsWiresAuthObs(t *testing.T) {
	t0 := time.Unix(5000, 0).UTC()
	tokName, err := authz.ParseTokenName("tok_admin")
	if err != nil {
		t.Fatal(err)
	}
	tokID := ids.ObjectID(2)
	d := authz.NewTokenDigest(sha256.Sum256([]byte("live")))
	tokVal, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
		Name:       tokName,
		Role:       authz.RoleAdmin(),
		Digest:     d,
		Generation: 1,
		CreatedAt:  t0,
		ExpiresAt:  opt.Some(t0.Add(time.Hour)),
	})
	if err != nil {
		t.Fatal(err)
	}
	hashVal, err := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: tokID})
	if err != nil {
		t.Fatal(err)
	}
	entryBytes, err := logentry.EncodeEntry(logentry.Entry{
		LSN:        1,
		LeaderTime: t0,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.TokenKey(tokID), Value: tokVal},
			logentry.TablePut{Key: catalog.TokenHashKey(d), Value: hashVal},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	commits := []history.Commit{{LSN: 1, Data: entryBytes}}
	shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.MetaID}
	ops := []history.Op{
		{
			ID:      1,
			Invoked: 2,
			Ended:   3,
			Request: &history.Request{
				Body:      history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
				TokenName: opt.Some("tok_admin"),
			},
			Outcome: history.Fail,
			Code:    "permission_denied",
		},
	}
	c, err := CheckRunTransactions(ops, commits, shardOf, nil, nil, sqlmodel.AuthTenantLayout())
	if err != nil {
		t.Fatalf("CheckRunTransactions: %v", err)
	}
	vs := c.Violations()
	if !slices.ContainsFunc(vs, func(v history.Violation) bool {
		return v.Invariant == "AU-1" && strings.Contains(v.Message, "holding role admin")
	}) {
		t.Fatalf("CheckRunTransactions violations = %v, want AU-1 for caller holding role admin (requires hi.AuthObs wiring)", vs)
	}
}
