package check

import (
	"crypto/sha256"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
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
