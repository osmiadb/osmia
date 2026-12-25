package harness

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

type m33BindCatalog struct {
	names map[string]catalog.NameTarget
	descs map[catalog.ObjectID]catalog.Descriptor
}

func (c m33BindCatalog) Name(_ catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	t, ok := c.names[name]
	return t, ok, nil
}

func (c m33BindCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c.descs[id]
	return d, ok, nil
}

func newM33BindCatalog(t *testing.T) m33BindCatalog {
	t.Helper()
	str := types.Of(types.String)
	byt := types.Of(types.Bytes)
	tnCol := typestest.Tenant(str)

	st := catalog.NewStream(201)
	if _, err := st.Schema.AddColumn("g", tnCol); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Schema.AddColumn("type", str); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Schema.AddColumn("payload", byt); err != nil {
		t.Fatal(err)
	}
	st.Schema.TenantColumn = 1
	st.Schema.TenantType = typestest.TenantTypeID

	c := catalog.NewConsumer(st.ID, catalog.PublicName, workload.CwFanStream)
	c.ID = 202
	c.Start = catalog.StartEarliest{}
	c.MaxInflight = opt.Some[uint64](8)
	c.AckWait = 30_000_000
	c.MaxDeliver = 3
	c.RetryDelayMin = 1_000_000
	c.RetryDelayMax = 2_000_000

	q := &catalog.Queue{ID: 203}
	if _, err := q.Schema.AddColumn("g", tnCol); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Schema.AddColumn("payload", byt); err != nil {
		t.Fatal(err)
	}
	q.Schema.TenantColumn = 1
	q.Schema.TenantType = typestest.TenantTypeID

	sched := &catalog.Schedule{ID: 204}

	return m33BindCatalog{
		names: map[string]catalog.NameTarget{
			workload.CwFanStream: {Kind: catalog.KindStream, ID: st.ID},
			workload.CwFanName:   {Kind: catalog.KindConsumer, ID: c.ID},
			"m33_q":              {Kind: catalog.KindQueue, ID: q.ID},
			"m33_sched":          {Kind: catalog.KindSchedule, ID: sched.ID},
		},
		descs: map[catalog.ObjectID]catalog.Descriptor{
			st.ID:    st,
			c.ID:     c,
			q.ID:     q,
			sched.ID: sched,
		},
	}
}

func TestWorkloadM33BindValidation(t *testing.T) {
	cat := newM33BindCatalog(t)
	bc := bind.Catalog{Uses: cat, Reads: cat}
	scopeFor := func(tn string) bind.TenantScope {
		if tn == "" {
			return bind.TenantScope{}
		}
		k, err := tenant.Parse(typestest.TenantTypeID, tn, "tenant")
		if err != nil {
			t.Fatalf("tenant.Parse(%q): %v", tn, err)
		}
		return bind.ScopeOf(k)
	}

	// Validate every generated StatsLoad step against the real binder.
	statsSteps := workload.NewStatsLoad(workload.StatsLoadConfig{Seed: 77, Steps: 25, Tenants: []string{"t0", "t1"}})
	for i, step := range statsSteps {
		p, err := syntax.Parse(step.SQL)
		if err != nil {
			t.Fatalf("stats step %d parse %q: %v", i, step.SQL, err)
		}
		req := workload.StatsStepRequest(history.EntryGRPC, 0, step)
		if step.Kind == workload.StatsOpKillQuery {
			if req.Method() != history.MethodControl {
				t.Fatalf("stats kill step %d method = %q, want Control", i, req.Method())
			}
			// KILL QUERY must be rejected by Query Bind and accepted by BindKillUUID.
			if _, berr := bind.Bind(p, bc, bind.Request{Scope: scopeFor(step.Tenant), Query: true, ReadOnly: true}); berr == nil {
				t.Fatalf("stats kill step %d unexpectedly bound via Query Bind", i)
			}
			kq, ok := p.Statement.(*syntax.KillQuery)
			if !ok {
				t.Fatalf("stats kill step %d parsed as %T, want *syntax.KillQuery", i, p.Statement)
			}
			if _, _, err := bind.BindKillUUID(p, kq.ID, "KILL QUERY"); err != nil {
				t.Fatalf("stats kill step %d BindKillUUID(%q): %v", i, step.SQL, err)
			}
			continue
		}
		bReq := bind.Request{Scope: scopeFor(step.Tenant), Query: true, ReadOnly: true}
		_, berr := bind.Bind(p, bc, bReq)
		if wantReason, fails := step.FailsWith.Get(); fails {
			de, ok := errors.AsType[*dberr.Error](berr)
			if !ok || de.Reason().Reason() != wantReason {
				t.Fatalf("stats step %d expected failure %q, got %v", i, wantReason, berr)
			}
			continue
		}
		if berr != nil {
			t.Fatalf("stats step %d (%q, tenant=%q) failed bind: %v", i, step.SQL, step.Tenant, berr)
		}
	}

	// Validate every generated CompletedLoad step against the real binder.
	compSteps := workload.NewCompletedLoad(workload.CompletedLoadConfig{Seed: 42, Steps: 24, Tenants: []string{"t0", "t1"}})
	for i, step := range compSteps {
		if len(step.Steps) == 0 {
			t.Fatalf("completed step %d has no steps", i)
		}
		readOnly := step.Kind == workload.CompletedOpRead
		for j, s := range step.Steps {
			p, err := syntax.Parse(s.SQL)
			if err != nil {
				t.Fatalf("completed step %d.%d parse %q: %v", i, j, s.SQL, err)
			}
			bReq := bind.Request{
				Scope:    scopeFor(step.Tenant),
				Query:    readOnly,
				ReadOnly: readOnly,
			}
			if _, berr := bind.Bind(p, bc, bReq); berr != nil {
				t.Fatalf("completed step %d.%d (%q, tenant=%q) failed bind: %v", i, j, s.SQL, step.Tenant, berr)
			}
		}
	}
}
