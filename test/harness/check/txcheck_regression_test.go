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
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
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
		Anchor:       catalog.CommitTimeAt(ids.EpochMicrosOf(base)),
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
		LeaderTime: ids.StampOf(base),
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
	c, err := CheckRunTransactions(nil, commits, shardOf, nil, consumes, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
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
			Anchor:       catalog.CommitTimeAt(ids.EpochMicrosOf(base)),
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
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: ids.StampOf(base), Mutations: metaCatalogMuts(true)}),
			mustFrame(shardmap.GlobalID, 1, logentry.Entry{
				LeaderTime:     ids.StampOf(base),
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(true)}},
			}),
			mustFrame(shardmap.GlobalID, 2, logentry.Entry{
				LeaderTime: ids.StampOf(base),
				Mutations:  []logentry.Mutation{mustDeliverPut(ids.ObjectID(consID), 1, 11)},
			}),
			mustFrame(shardmap.GlobalID, 3, logentry.Entry{
				LeaderTime: ids.StampOf(base),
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
		c, err := CheckRunTransactions(nil, commits, shardOf, nil, consumes, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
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
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: ids.StampOf(base), Mutations: metaCatalogMuts(true)}),
			mustFrame(shardmap.GlobalID, 1, logentry.Entry{
				LeaderTime:     ids.StampOf(base),
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(true)}},
			}),
			mustFrame(shardmap.MetaID, 2, logentry.Entry{
				LeaderTime: ids.StampOf(base.Add(time.Minute)),
				Mutations:  []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(false)}},
			}),
			mustFrame(shardmap.GlobalID, 2, logentry.Entry{
				LeaderTime:     ids.StampOf(base.Add(time.Minute)),
				CatalogVersion: 2,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(false)}},
			}),
			mustFrame(shardmap.GlobalID, 3, logentry.Entry{
				LeaderTime: ids.StampOf(base.Add(time.Minute)),
				Mutations:  []logentry.Mutation{mustDeliverPut(ids.ObjectID(consID), 2, 12)},
			}),
			mustFrame(shardmap.GlobalID, 4, logentry.Entry{
				LeaderTime: ids.StampOf(base.Add(time.Minute)),
				Mutations:  []logentry.Mutation{schedFirePut},
			}),
		}
		commits, shardOf, _, _, err := BuildEpochCommits(frames)
		if err != nil {
			t.Fatalf("BuildEpochCommits: %v", err)
		}
		c, err := CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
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
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: ids.StampOf(base), Mutations: metaCatalogMuts(true)}),
			mustFrame(shardmap.GlobalID, 1, logentry.Entry{
				LeaderTime:     ids.StampOf(base),
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(true)}},
			}),
			mustFrame(shardmap.MetaID, 2, logentry.Entry{LeaderTime: ids.StampOf(base), Mutations: metaCatalogMuts(true)}),
			mustFrame(shardmap.GlobalID, 2, logentry.Entry{
				LeaderTime:     ids.StampOf(base),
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
		c, err := CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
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
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: ids.StampOf(base), Mutations: metaCatalogMuts(true)}),
			mustFrame(dataShard, 1, logentry.Entry{
				LeaderTime:     ids.StampOf(base),
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(true)}},
			}),
			mustFrame(dataShard, 2, logentry.Entry{
				LeaderTime: ids.StampOf(base),
				Mutations:  []logentry.Mutation{mustDeliverPut(ids.ObjectID(consID), 3, 13)},
			}),
		}
		commits, shardOf, _, _, err := BuildEpochCommits(frames)
		if err != nil {
			t.Fatalf("BuildEpochCommits: %v", err)
		}
		c, err := CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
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
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: ids.StampOf(base), Mutations: metaCatalogMuts(true)}),
			mustFrame(dataShard, 1, logentry.Entry{
				LeaderTime:     ids.StampOf(base),
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: mustControlBytes(true)}},
			}),
			mustFrame(dataShard, 2, logentry.Entry{
				LeaderTime:     ids.StampOf(base),
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{mustDeliverPut(ids.ObjectID(consID), 4, 14)},
			}),
		}
		commits, shardOf, _, _, err := BuildEpochCommits(frames)
		if err != nil {
			t.Fatalf("BuildEpochCommits: %v", err)
		}
		c, err := CheckRunTransactions(nil, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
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
		LeaderTime: ids.StampOf(t0),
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
	c, err := CheckRunTransactions(ops, commits, shardOf, nil, nil, nil, sqlmodel.AuthTenantLayout(), opt.None[int](), nil, nil, nil, nil)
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

func TestCheckRunTransactionsTableTTLRejectsMarkerAndUsesLocalGlobalLSN(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	mustDescPut := func(d catalog.Descriptor) logentry.TablePut {
		t.Helper()
		raw, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: catalog.DescriptorKey(d.Object().ID), Value: raw}
	}
	mustNamePut := func(name string, kind catalog.ObjectKind, id ids.ObjectID) logentry.TablePut {
		t.Helper()
		val, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: kind, ID: id})
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, name), Value: val}
	}
	mustFrame := func(shard ids.ShardID, lsn logentry.LSN, e logentry.Entry) commitlog.FrameEntry {
		t.Helper()
		e.LSN = lsn
		data, err := logentry.EncodeEntry(e)
		if err != nil {
			t.Fatal(err)
		}
		return commitlog.FrameEntry{ShardID: shard, LSN: lsn, Data: data}
	}

	t.Run("TableTTLChunk carrying transaction marker flags TX-2", func(t *testing.T) {
		tbl := catalog.NewTable(100)
		idCol, err := tbl.AddColumn("id", types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
			t.Fatal(err)
		}
		prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		recKey := append(prefix, workload.ReclaimMarkerKey(1)...)
		frames := []commitlog.FrameEntry{
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: ids.StampOf(base), Mutations: []logentry.Mutation{
				mustDescPut(tbl),
			}}),
			mustFrame(shardmap.GlobalID, 1, logentry.Entry{
				LeaderTime:     ids.StampOf(base),
				CatalogVersion: 1,
			}),
			mustFrame(shardmap.GlobalID, 2, logentry.Entry{
				LeaderTime:     ids.StampOf(base),
				CatalogVersion: 1,
				TTLOrigin:      true,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: recKey, Value: []byte("m")}},
			}),
		}
		commits, shardOf, localOf, _, err := BuildEpochCommits(frames)
		if err != nil {
			t.Fatal(err)
		}
		c, err := CheckRunTransactions(nil, commits, shardOf, localOf, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("CheckRunTransactions: %v", err)
		}
		if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool {
			return v.Invariant == "TX-2" && strings.Contains(v.Message, "TableTTLChunk") && strings.Contains(v.Message, "transaction marker 1")
		}) {
			t.Fatalf("violations = %+v, want TX-2 TableTTLChunk transaction marker 1", c.Violations())
		}
	})

	t.Run("SHARED RefLSN resolves via shard-local Global LSN after skipped CatalogSync", func(t *testing.T) {
		layout := sqlmodel.DefaultTenantLayout()
		nt := &catalog.NominalType{ID: ids.ObjectID(layout.Base()), Base: types.Of(types.String), IsTenant: true}
		gType := types.NominalOf(types.NominalTarget{ID: nt.ID, Schema: catalog.PublicName, Name: sqlmodel.TenantTypeName, IsTenant: true}, types.Of(types.String))
		nullableInt, err := types.NullableOf(types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		mustCol := func(tbl *catalog.Table, name string, typ types.Type) catalog.ColumnID {
			t.Helper()
			id, cerr := tbl.AddColumn(name, typ)
			if cerr != nil {
				t.Fatal(cerr)
			}
			return id
		}
		mustTS := func(ts time.Time) types.Value {
			t.Helper()
			tv, terr := timeval.ParseTimestamp(ts.UTC().Format(time.RFC3339Nano))
			if terr != nil {
				t.Fatal(terr)
			}
			return types.TimestampValue(tv)
		}
		plans := catalog.NewTable(110)
		plans.Shared = true
		pID := mustCol(plans, "id", types.Of(types.Int64))
		mustCol(plans, "exp", types.Of(types.Timestamp))
		if err := plans.SetPrimaryKey("pk", []catalog.ColumnID{pID}); err != nil {
			t.Fatal(err)
		}
		items := catalog.NewTable(111)
		gCol := mustCol(items, "g", gType)
		iID := mustCol(items, "id", types.Of(types.Int64))
		mustCol(items, "plan_id", nullableInt)
		items.TenantColumn = gCol
		items.TenantType = ids.TenantTypeID(nt.ID)
		if err := items.SetPrimaryKey("pk", []catalog.ColumnID{iID}); err != nil {
			t.Fatal(err)
		}
		items.Links = []catalog.Link{{
			ID:           1,
			Name:         "plan",
			Columns:      []catalog.ColumnID{3},
			TargetTable:  plans.ID,
			TargetSchema: catalog.PublicName,
			TargetName:   "plans",
			Enforced:     false,
		}}
		items.MaxLinkID = 1
		items.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "plan.exp"}})

		pPastRK, pPastRV, err := codec.Table{TableRef: catalog.TableRef{Def: plans}}.EncodeRow([]types.Value{types.Int64Value(1), mustTS(base.Add(-time.Hour))})
		if err != nil {
			t.Fatal(err)
		}
		pFutRK, pFutRV, err := codec.Table{TableRef: catalog.TableRef{Def: plans}}.EncodeRow([]types.Value{types.Int64Value(1), mustTS(base.Add(24 * time.Hour))})
		if err != nil {
			t.Fatal(err)
		}
		tn, err := tenant.Parse(ids.TenantTypeID(nt.ID), "t1", "test")
		if err != nil {
			t.Fatal(err)
		}
		itemRK, itemRV, err := codec.Table{TableRef: catalog.TableRef{Def: items}, Tenant: tn}.EncodeRow([]types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(1)})
		if err != nil {
			t.Fatal(err)
		}
		shard1 := shardmap.DefaultDataShardIDs()[0]
		frames := []commitlog.FrameEntry{
			mustFrame(shardmap.MetaID, 1, logentry.Entry{LeaderTime: ids.StampOf(base), Mutations: []logentry.Mutation{
				mustDescPut(nt),
				mustNamePut(sqlmodel.TenantTypeName, catalog.KindType, nt.ID),
				mustDescPut(plans),
				mustNamePut("plans", catalog.KindTable, plans.ID),
			}}),
			mustFrame(shardmap.MetaID, 2, logentry.Entry{LeaderTime: ids.StampOf(base), Mutations: []logentry.Mutation{
				mustDescPut(items),
				mustNamePut("items", catalog.KindTable, items.ID),
			}}),
			// Global CatalogSync at local LSN 1 is skipped by BuildEpochCommits,
			// and two Meta commits precede Global data so Global local LSN 2
			// (plan expired) maps to merged LSN 3 rather than 2.
			mustFrame(shardmap.GlobalID, 1, logentry.Entry{LeaderTime: ids.StampOf(base), CatalogVersion: 2}),
			mustFrame(shardmap.GlobalID, 2, logentry.Entry{LeaderTime: ids.StampOf(base), CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TablePut{Key: pPastRK, Value: pPastRV}}}),
			mustFrame(shardmap.GlobalID, 3, logentry.Entry{LeaderTime: ids.StampOf(base), CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TablePut{Key: pFutRK, Value: pFutRV}}}),
			mustFrame(shard1, 1, logentry.Entry{LeaderTime: ids.StampOf(base), CatalogVersion: 2}),
			mustFrame(shard1, 2, logentry.Entry{LeaderTime: ids.StampOf(base), CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TablePut{Key: itemRK, Value: itemRV}}}),
			mustFrame(shard1, 3, logentry.Entry{LeaderTime: ids.StampOf(base), CatalogVersion: 2, RefLSN: opt.Some[logentry.LSN](2), TTLOrigin: true, Mutations: []logentry.Mutation{logentry.TableDelete{Key: itemRK}}}),
		}
		commits, shardOf, localOf, _, err := BuildEpochCommits(frames)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(commits, func(cm history.Commit) bool {
			return shardOf[cm.LSN] == shardmap.GlobalID && localOf[cm.LSN] == 2 && cm.LSN != 2
		}) {
			t.Fatalf("expected Global local LSN 2 to map to a distinct merged LSN; localOf=%v", localOf)
		}
		c, err := CheckRunTransactions(nil, commits, shardOf, localOf, nil, nil, layout, opt.None[int](), nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("CheckRunTransactions: %v", err)
		}
		if slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "JB-5" }) {
			t.Fatalf("violations = %+v, want zero JB-5 when RefLSN=2 points to expired Global row", c.Violations())
		}
	})
}
