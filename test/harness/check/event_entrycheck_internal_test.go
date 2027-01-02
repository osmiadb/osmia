package check

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/quiescecheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func runEventEntryCheck(t *testing.T, sql string, mut func(*txmodel.Model, *catalog.Event) *txmodel.EntryChanges) ProbeOutcome {
	t.Helper()
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	ev := catalog.NewEvent(77)
	ev.Columns = []catalog.Column{
		{ID: 1, Name: "type", Type: types.Of(types.String)},
		{ID: 2, Name: "payload", Type: types.Of(types.Bytes)},
	}
	ev.MaxColumnID = 2
	ev.MaxSize = opt.Some[uint64](1 << 20)
	seed := txmodel.NewEntryChanges()
	seed.EventLogs[77], seed.EventLogNames["el_tmp"] = ev, 77
	if err := m.Apply(1, seed, nil); err != nil {
		t.Fatal(err)
	}
	ch := mut(m, ev)
	var steps []history.Step
	var stmts []syntax.Statement
	if sql != "" {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		steps, stmts = []history.Step{{SQL: sql}}, []syntax.Statement{p.Statement}
	}
	c := &TxChecker{
		ops:     []history.Op{{ID: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: steps}}}},
		model:   m,
		ddl:     ddlcheck.NewChecker(),
		probes:  probecheck.NewChecker(1),
		idem:    idempotency.NewTracker(1),
		tables:  tablecheck.NewTracker(),
		streams: streamcheck.NewChecker(),
		quiesce: quiescecheck.NewChecker(nil),
	}
	if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, staticRefusalAll(c.probes.Statements)); err != nil {
		t.Fatal(err)
	}
	out, err := c.checkEntryAs(2, 0, ch, stmts, steps, 0)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func decodeEventDescChanges(t *testing.T, m *txmodel.Model, ev *catalog.Event) *txmodel.EntryChanges {
	t.Helper()
	raw, err := catalog.EncodeDescriptor(ev)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := m.Decode(logentry.Entry{LSN: 2, Mutations: []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(ev.ID), Value: raw}}})
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

func TestEventDescriptorChecks(t *testing.T) {
	t.Run("ALTER EVENT valid max_bytes passes", func(t *testing.T) {
		out := runEventEntryCheck(t, "ALTER EVENT el_tmp SET max_bytes = 2MiB", func(m *txmodel.Model, ev *catalog.Event) *txmodel.EntryChanges {
			okEv := ev.Clone()
			okEv.MaxSize = opt.Some[uint64](2 << 20)
			return decodeEventDescChanges(t, m, okEv)
		})
		if !out.Clean() {
			t.Fatalf("unexpected violations: %+v", out.Violations())
		}
	})

	for _, tc := range []struct {
		name  string
		sql   string
		size  uint64
		write bool
	}{
		{"ALTER EVENT commits another max_bytes", "ALTER EVENT el_tmp SET max_bytes = 2MiB", 9 << 20, true},
		{"ALTER EVENT commits no descriptor", "ALTER EVENT el_tmp SET max_bytes = 2MiB", 0, false},
		{"descriptor write with no EVENT statement", "SELECT 1", 9 << 20, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := runEventEntryCheck(t, tc.sql, func(m *txmodel.Model, ev *catalog.Event) *txmodel.EntryChanges {
				if !tc.write {
					return txmodel.NewEntryChanges()
				}
				bad := ev.Clone()
				bad.MaxSize = opt.Some(tc.size)
				return decodeEventDescChanges(t, m, bad)
			})
			if !slices.ContainsFunc(out.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-2" }) {
				t.Fatalf("violations = %+v, want TX-2", out.Violations())
			}
		})
	}

	t.Run("ALTER EVENT RENAME TO valid entry passes", func(t *testing.T) {
		out := runEventEntryCheck(t, "ALTER EVENT el_tmp RENAME TO el_new", func(m *txmodel.Model, ev *catalog.Event) *txmodel.EntryChanges {
			tv, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindEvent, ID: ev.ID})
			if err != nil {
				t.Fatal(err)
			}
			raw, err := catalog.EncodeDescriptor(ev)
			if err != nil {
				t.Fatal(err)
			}
			ch, err := m.Decode(logentry.Entry{LSN: 2, Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "el_tmp")},
				logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "el_new"), Value: tv},
				logentry.TablePut{Key: catalog.DescriptorKey(ev.ID), Value: raw},
			}})
			if err != nil {
				t.Fatal(err)
			}
			return ch
		})
		if !out.Clean() {
			t.Fatalf("unexpected violations: %+v", out.Violations())
		}
	})

	t.Run("ALTER EVENT RENAME TO missing descriptor fails", func(t *testing.T) {
		out := runEventEntryCheck(t, "ALTER EVENT el_tmp RENAME TO el_new", func(m *txmodel.Model, ev *catalog.Event) *txmodel.EntryChanges {
			tv, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindEvent, ID: ev.ID})
			if err != nil {
				t.Fatal(err)
			}
			ch, err := m.Decode(logentry.Entry{LSN: 2, Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "el_tmp")},
				logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "el_new"), Value: tv},
			}})
			if err != nil {
				t.Fatal(err)
			}
			return ch
		})
		if !slices.ContainsFunc(out.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-2" }) {
			t.Fatalf("violations = %+v, want TX-2", out.Violations())
		}
	})
}

func TestPurgeTenantPostPurgeEventKeyAbsence(t *testing.T) {
	layout := sqlmodel.DefaultTenantLayout()
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	tn := layout.Keyspace("tenant-a")
	const evID = ids.ObjectID(950)
	baseTypeID := layout.Base()
	tenantType := types.NominalOf(types.NominalTarget{
		ID: ids.ObjectID(baseTypeID), Schema: catalog.PublicName, Name: "h_tenant", IsTenant: true,
	}, types.Of(types.String))
	ev := catalog.NewEvent(evID)
	ev.Columns = []catalog.Column{
		{ID: 1, Name: "g", Type: tenantType},
		{ID: 2, Name: "type", Type: types.Of(types.String)},
		{ID: 3, Name: "payload", Type: types.Of(types.Bytes)},
	}
	ev.MaxColumnID = 3
	ev.TenantKey = opt.Some(catalog.TenantKeySpec{Column: 1, Type: baseTypeID})
	evDesc, err := catalog.EncodeDescriptor(ev)
	if err != nil {
		t.Fatal(err)
	}
	evName, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindEvent, ID: evID})
	if err != nil {
		t.Fatal(err)
	}
	strayKey, err := eventkey.EventBySeqKey(evID, tn, 1)
	if err != nil {
		t.Fatal(err)
	}
	strayVal := eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: 0, Size: 64, EmittedAt: ids.EpochMicrosOf(t0)})
	evSpan, err := eventkey.EventEntrySpan(evID, tn.Scope())
	if err != nil {
		t.Fatal(err)
	}
	encode := func(lsn logentry.LSN, muts ...logentry.Mutation) history.Commit {
		data, e := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(t0.Add(time.Duration(lsn) * time.Second)), Mutations: muts})
		if e != nil {
			t.Fatal(e)
		}
		return history.Commit{LSN: lsn, Data: data}
	}
	seedMuts := []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(evID), Value: evDesc},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "el_purge"), Value: evName},
	}
	purgeMuts := []logentry.Mutation{
		logentry.TableDeleteRange{Lower: evSpan.Start, Upper: evSpan.End},
		// Simulate a buggy purge commit that leaves a 0x2e key behind after the range delete.
		logentry.TablePut{Key: strayKey, Value: strayVal},
	}
	p := workload.Planner{Layout: layout, Markers: 10}
	steps := p.MarkedIn("tenant-a", []history.Step{{SQL: "PURGE TENANT FORCE"}})
	ops := []history.Op{{
		ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK,
		Request: &history.Request{Tenant: opt.Some("tenant-a"), Body: history.ExecuteTxRequest{Steps: steps}},
	}}
	// Use CheckRunTransactions directly with minimal marker table setup by applying entry 1 (catalog)
	// and entry 2 (purge leaving stray 0x2e key). Even without marker table, we assert TN-2 directly
	// via TxChecker.apply.
	c := &TxChecker{
		layout:  layout,
		ops:     ops,
		model:   txmodel.NewModel(layout),
		ddl:     ddlcheck.NewChecker(),
		probes:  probecheck.NewChecker(len(ops)),
		idem:    idempotency.NewTracker(len(ops)),
		tables:  tablecheck.NewTracker(),
		streams: streamcheck.NewChecker(),
		quiesce: quiescecheck.NewChecker(nil),
	}
	c.idem.Index().TenantLayout = layout
	if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, staticRefusalAll(c.probes.Statements)); err != nil {
		t.Fatal(err)
	}
	// Seed event descriptor + stray 0x2e key, then apply a PURGE TENANT commit that leaves strayKey.
	seedCh, err := c.model.Decode(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(t0), Mutations: seedMuts})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.model.Apply(1, seedCh, nil); err != nil {
		t.Fatal(err)
	}
	cm2 := encode(2, purgeMuts...)
	e2, err := logentry.DecodeEntry(2, cm2.Data)
	if err != nil {
		t.Fatal(err)
	}
	ch2, err := c.model.Decode(e2)
	if err != nil {
		t.Fatal(err)
	}
	d := txmodel.DecodedCommit{Commit: cm2, Entry: e2, Ch: ch2, Markers: []int64{11}, Sync: false}
	c.idem.Index().Marker[0] = 11
	if err := c.apply(d, nil); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool {
		return v.Invariant == "TN-2" && strings.Contains(v.Message, "0x2e EVENT keys remain")
	}) {
		t.Fatalf("violations = %+v, want TN-2 reporting surviving 0x2e EVENT keys", c.Violations())
	}
}
