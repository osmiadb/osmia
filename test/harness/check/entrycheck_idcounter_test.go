package check

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestEntryCheckIDCounterForCreateRole(t *testing.T) {
	roleName, err := authz.ParseRoleName("app_role")
	if err != nil {
		t.Fatal(err)
	}
	roleBytes, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: roleName, RoleID: opt.Some(ids.ObjectID(10))})
	if err != nil {
		t.Fatal(err)
	}
	rolePut := txmodel.AuthWrite{Key: catalog.RoleKey(roleName), Value: roleBytes, Deleted: false}
	roleDel := txmodel.AuthWrite{Key: catalog.RoleKey(roleName), Value: nil, Deleted: true}

	run := func(t *testing.T, seedRole bool, sql string, authWrites []txmodel.AuthWrite) ProbeOutcome {
		t.Helper()
		m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
		if seedRole {
			seed := txmodel.NewEntryChanges()
			seed.Auth = []txmodel.AuthWrite{rolePut}
			if err := m.Apply(1, seed, nil); err != nil {
				t.Fatal(err)
			}
		}
		step := history.Step{SQL: sql}
		p, perr := syntax.Parse(sql)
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
		ch := txmodel.NewEntryChanges()
		ch.Counter = true
		ch.Auth = authWrites
		out, err := c.checkEntryAs(2, 0, ch, []syntax.Statement{p.Statement}, []history.Step{step}, 0)
		if err != nil {
			t.Fatalf("checkEntryAs: %v", err)
		}
		return out
	}

	t.Run("create_role_with_id_counter_passes_tx2", func(t *testing.T) {
		out := run(t, false, "CREATE ROLE app_role", []txmodel.AuthWrite{rolePut})
		if !out.Clean() {
			t.Fatalf("unexpected TX-2 violations for CREATE ROLE writing id_counter: %v", out.Violations())
		}
	})

	t.Run("create_role_if_not_exists_noop_with_id_counter_fails_tx2", func(t *testing.T) {
		out := run(t, true, "CREATE ROLE IF NOT EXISTS app_role", nil)
		found := false
		for _, v := range out.Violations() {
			if v.Invariant == "TX-2" && strings.Contains(v.Message, "writes the id_counter") {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected TX-2 id_counter violation for CREATE ROLE IF NOT EXISTS no-op, got %v", out.Violations())
		}
	})

	t.Run("stray_id_counter_without_creation_fails_tx2", func(t *testing.T) {
		out := run(t, true, "DROP ROLE app_role", []txmodel.AuthWrite{roleDel})
		found := false
		for _, v := range out.Violations() {
			if v.Invariant == "TX-2" && strings.Contains(v.Message, "writes the id_counter") {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected TX-2 id_counter violation for DROP ROLE writing id_counter, got %v", out.Violations())
		}
	})
}
