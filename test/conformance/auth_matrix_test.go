package conformance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

type authMatrixEnv struct {
	s        *osmiaServer
	admin    *client
	adminTok string
	roleSeq  int
	objSeq   int
}

func newAuthMatrixEnv(t *testing.T, controlled bool) *authMatrixEnv {
	t.Helper()
	s, admin, adminTok, _ := startAuthMatrixServer(t, controlled)
	return &authMatrixEnv{s: s, admin: admin, adminTok: adminTok}
}

func (e *authMatrixEnv) newRoleClient(t *testing.T, prefix string, grants ...string) *client {
	t.Helper()
	e.roleSeq++
	role := fmt.Sprintf("r_%s_%d", prefix, e.roleSeq)
	tok := fmt.Sprintf("t_%s_%d", prefix, e.roleSeq)
	rendered := make([]string, len(grants))
	for i, g := range grants {
		if strings.Contains(g, "%s") {
			rendered[i] = fmt.Sprintf(g, role)
		} else {
			rendered[i] = g
		}
	}
	return createRoleWithToken(t, e.s, e.admin, role, tok, rendered...)
}

func (e *authMatrixEnv) nextName(prefix string) string {
	e.objSeq++
	return fmt.Sprintf("%s_%d", prefix, e.objSeq)
}

func renderGrants(role string, templates []string) []string {
	out := make([]string, len(templates))
	for i, tpl := range templates {
		out[i] = fmt.Sprintf(tpl, role)
	}
	return out
}

func dropGrant(grants []string, idx int) []string {
	out := make([]string, 0, len(grants)-1)
	for i, g := range grants {
		if i != idx {
			out = append(out, g)
		}
	}
	return out
}

func assertCode(t *testing.T, label string, err error, want connect.Code) {
	t.Helper()
	if want == 0 {
		if err != nil {
			t.Errorf("%s failed: %v", label, err)
		}
		return
	}
	if connect.CodeOf(err) != want {
		t.Errorf("%s = %v (code %s), want code %s", label, err, connect.CodeOf(err), want)
	}
}

func assertConsumeDeniedZeroFrames(t *testing.T, label string, c *client, target string, want connect.Code) {
	t.Helper()
	cs := c.consume(t, target)
	err := cs.end(t)
	if connect.CodeOf(err) != want {
		t.Errorf("%s Consume(%s) = %v (code %s), want %s", label, target, err, connect.CodeOf(err), want)
	}
	cs.mu.Lock()
	subCnt, msgCnt := cs.subscribedCnt, len(cs.got)
	cs.mu.Unlock()
	if subCnt != 0 || msgCnt != 0 {
		t.Errorf("%s Consume(%s) received subscribedCnt=%d messages=%d, want 0 and 0", label, target, subCnt, msgCnt)
	}
}

// authStmtSpec is the sealed contract describing how one statements.Kind is
// executed against a live server with its minimal grant set and with every
// single required privilege dropped one by one.
type authStmtSpec interface {
	run(t *testing.T, e *authMatrixEnv, kind statements.Kind)
}

type stmtCatalogSpec struct {
	adminOnly bool
	wantOK    connect.Code
	grants    []string
	runSQL    func(t *testing.T, e *authMatrixEnv) (sql string, cleanup func())
}

func (sp stmtCatalogSpec) run(t *testing.T, e *authMatrixEnv, kind statements.Kind) {
	t.Helper()
	if sp.adminOnly {
		sql, cleanup := sp.runSQL(t, e)
		if cleanup != nil {
			defer cleanup()
		}
		nonAdmin := e.newRoleClient(t, "na", "GRANT read_all TO %s")
		assertPermDenied(t, kind.Name()+" non-admin", execCatalogErr(t, nonAdmin, sql))
		assertCode(t, kind.Name()+" admin", execCatalogErr(t, e.admin, sql), sp.wantOK)
		return
	}
	sqlOK, cleanOK := sp.runSQL(t, e)
	okGrants := renderGrants(fmt.Sprintf("r_ok_%d", e.roleSeq+1), sp.grants)
	okClient := e.newRoleClient(t, "ok", okGrants...)
	assertCode(t, kind.Name()+" min-grant", execCatalogErr(t, okClient, sqlOK), sp.wantOK)
	if cleanOK != nil {
		cleanOK()
	}
	if len(sp.grants) == 0 {
		t.Fatalf("%s has neither adminOnly nor grants", kind.Name())
	}
	for i := range sp.grants {
		sqlDrop, cleanDrop := sp.runSQL(t, e)
		role := fmt.Sprintf("r_dr_%d", e.roleSeq+1)
		dropGrants := renderGrants(role, dropGrant(sp.grants, i))
		dropClient := e.newRoleClient(t, "dr", dropGrants...)
		assertPermDenied(t, fmt.Sprintf("%s drop[%d](%s)", kind.Name(), i, sp.grants[i]), execCatalogErr(t, dropClient, sqlDrop))
		if cleanDrop != nil {
			cleanDrop()
		}
	}
}

type stmtTxSpec struct {
	wantOK       connect.Code
	grants       []string
	extraDenials [][]string
	tenant       string
	fence        bool
	runSQL       func(t *testing.T, e *authMatrixEnv) string
}

func (sp stmtTxSpec) run(t *testing.T, e *authMatrixEnv, kind statements.Kind) {
	t.Helper()
	if len(sp.grants) == 0 {
		t.Fatalf("%s has no grants", kind.Name())
	}
	var tn *osmiav1.TenantKey
	if sp.tenant != "" {
		tn = tenantKey(sp.tenant)
	}
	call := func(c *client, sql string) error {
		ft := ""
		if sp.fence && sp.tenant != "" {
			ft = fenceToken(sp.tenant)
		}
		return execTxErrTenant(t, c, tn, ft, sql)
	}
	okRole := fmt.Sprintf("r_ok_%d", e.roleSeq+1)
	okClient := e.newRoleClient(t, "ok", renderGrants(okRole, sp.grants)...)
	sqlOK := sp.runSQL(t, e)
	assertCode(t, kind.Name()+" min-grant", call(okClient, sqlOK), sp.wantOK)
	for i := range sp.grants {
		dropRole := fmt.Sprintf("r_dr_%d", e.roleSeq+1)
		dropClient := e.newRoleClient(t, "dr", renderGrants(dropRole, dropGrant(sp.grants, i))...)
		sqlDrop := sp.runSQL(t, e)
		assertPermDenied(t, fmt.Sprintf("%s drop[%d](%s)", kind.Name(), i, sp.grants[i]), call(dropClient, sqlDrop))
	}
	for i, denied := range sp.extraDenials {
		role := fmt.Sprintf("r_xd_%d", e.roleSeq+1)
		client := e.newRoleClient(t, "xd", renderGrants(role, denied)...)
		sqlDrop := sp.runSQL(t, e)
		assertPermDenied(t, fmt.Sprintf("%s extraDenial[%d](%s)", kind.Name(), i, strings.Join(denied, "; ")), call(client, sqlDrop))
	}
}

type stmtQuerySpec struct {
	wantOK connect.Code
	grants []string
	runSQL func(t *testing.T, e *authMatrixEnv) string
}

func (sp stmtQuerySpec) run(t *testing.T, e *authMatrixEnv, kind statements.Kind) {
	t.Helper()
	if len(sp.grants) == 0 {
		t.Fatalf("%s has no grants", kind.Name())
	}
	okRole := fmt.Sprintf("r_ok_%d", e.roleSeq+1)
	okClient := e.newRoleClient(t, "ok", renderGrants(okRole, sp.grants)...)
	assertCode(t, kind.Name()+" min-grant", drainQueryErr(t, okClient, &osmiav1.QueryRequest{Sql: sp.runSQL(t, e)}), sp.wantOK)
	for i := range sp.grants {
		dropRole := fmt.Sprintf("r_dr_%d", e.roleSeq+1)
		dropClient := e.newRoleClient(t, "dr", renderGrants(dropRole, dropGrant(sp.grants, i))...)
		assertPermDenied(t, fmt.Sprintf("%s drop[%d](%s)", kind.Name(), i, sp.grants[i]), drainQueryErr(t, dropClient, &osmiav1.QueryRequest{Sql: sp.runSQL(t, e)}))
	}
}

type stmtControlSpec struct {
	adminOnly bool
	wantOK    connect.Code
	grants    []string
	runSQL    func(t *testing.T, e *authMatrixEnv) string
}

func (sp stmtControlSpec) run(t *testing.T, e *authMatrixEnv, kind statements.Kind) {
	t.Helper()
	if sp.adminOnly {
		nonAdmin := e.newRoleClient(t, "na", "GRANT read_all TO %s")
		_, derr := nonAdmin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: sp.runSQL(t, e)})
		assertPermDenied(t, kind.Name()+" non-admin", derr)
		_, aerr := e.admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: sp.runSQL(t, e)})
		assertCode(t, kind.Name()+" admin", aerr, sp.wantOK)
		return
	}
	if len(sp.grants) == 0 {
		t.Fatalf("%s has neither adminOnly nor grants", kind.Name())
	}
	okRole := fmt.Sprintf("r_ok_%d", e.roleSeq+1)
	okClient := e.newRoleClient(t, "ok", renderGrants(okRole, sp.grants)...)
	_, oerr := okClient.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: sp.runSQL(t, e)})
	assertCode(t, kind.Name()+" min-grant", oerr, sp.wantOK)
	for i := range sp.grants {
		dropRole := fmt.Sprintf("r_dr_%d", e.roleSeq+1)
		dropClient := e.newRoleClient(t, "dr", renderGrants(dropRole, dropGrant(sp.grants, i))...)
		_, derr := dropClient.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: sp.runSQL(t, e)})
		assertPermDenied(t, fmt.Sprintf("%s drop[%d](%s)", kind.Name(), i, sp.grants[i]), derr)
	}
}

type startJobCase struct {
	name   string
	wantOK connect.Code
	grants []string
	sql    string
}

type stmtStartJobSpec struct {
	cases []startJobCase
}

func (sp stmtStartJobSpec) run(t *testing.T, e *authMatrixEnv, kind statements.Kind) {
	t.Helper()
	for _, tc := range sp.cases {
		t.Run(tc.name, func(t *testing.T) {
			okRole := fmt.Sprintf("r_ok_%d", e.roleSeq+1)
			okClient := e.newRoleClient(t, "ok", renderGrants(okRole, tc.grants)...)
			res, oerr := okClient.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: tc.sql})
			assertCode(t, kind.Name()+" "+tc.name+" min-grant", oerr, tc.wantOK)
			if oerr == nil && res.GetJobId() != "" {
				_, kerr := e.admin.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("KILL JOB '%s'", res.GetJobId())})
				if kerr != nil && outcomeOf(t, "cleanup KILL JOB", nil, kerr).reason != "INVALID_STATE" {
					t.Fatalf("%s %s cleanup KILL JOB %s: %v", kind.Name(), tc.name, res.GetJobId(), kerr)
				}
			}
			for i := range tc.grants {
				dropRole := fmt.Sprintf("r_dr_%d", e.roleSeq+1)
				dropClient := e.newRoleClient(t, "dr", renderGrants(dropRole, dropGrant(tc.grants, i))...)
				_, derr := dropClient.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: tc.sql})
				assertPermDenied(t, fmt.Sprintf("%s %s drop[%d](%s)", kind.Name(), tc.name, i, tc.grants[i]), derr)
			}
		})
	}
}

type stmtControlJobSpec struct {
	grants []string
	sql    string
}

func (sp stmtControlJobSpec) run(t *testing.T, e *authMatrixEnv, kind statements.Kind) {
	t.Helper()
	if got := e.admin.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
		t.Fatalf("%s PAUSE BACKGROUND: %+v", kind.Name(), got)
	}
	t.Cleanup(func() {
		_, _ = e.admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"})
	})
	tbl := fmt.Sprintf("s1.cj_%d", e.roleSeq+1)
	if err := execCatalogErr(t, e.admin, fmt.Sprintf("CREATE TABLE %s (id INT64, k INT64, PRIMARY KEY (id))", tbl)); err != nil {
		t.Fatalf("%s create table: %v", kind.Name(), err)
	}
	sj, err := e.admin.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: fmt.Sprintf("START JOB ALTER TABLE %s ADD INDEX (k)", tbl)})
	if err != nil {
		t.Fatalf("%s StartJob: %v", kind.Name(), err)
	}
	if kind == statements.ResumeJob {
		if _, err := e.admin.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("PAUSE JOB '%s'", sj.GetJobId())}); err != nil {
			t.Fatalf("%s pre-pause: %v", kind.Name(), err)
		}
	}
	sql := fmt.Sprintf(sp.sql, sj.GetJobId())
	for i := range sp.grants {
		dropRole := fmt.Sprintf("r_dr_%d", e.roleSeq+1)
		dropClient := e.newRoleClient(t, "dr", renderGrants(dropRole, dropGrant(sp.grants, i))...)
		_, derr := dropClient.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: sql})
		assertCode(t, fmt.Sprintf("%s drop[%d](%s) existence-hiding", kind.Name(), i, sp.grants[i]), derr, connect.CodeNotFound)
	}
	visRole := fmt.Sprintf("r_vis_%d", e.roleSeq+1)
	visClient := e.newRoleClient(t, "vis", renderGrants(visRole, []string{"GRANT SELECT ON TABLE system.jobs TO %s"})...)
	_, verr := visClient.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: sql})
	assertPermDenied(t, kind.Name()+" system.jobs reader without ALTER", verr)
	okRole := fmt.Sprintf("r_ok_%d", e.roleSeq+1)
	okClient := e.newRoleClient(t, "ok", renderGrants(okRole, sp.grants)...)
	if _, oerr := okClient.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: sql}); oerr != nil {
		t.Errorf("%s min-grant: %v", kind.Name(), oerr)
	}
	_, _ = e.admin.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("KILL JOB '%s'", sj.GetJobId())})
	if got := e.admin.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
		t.Fatalf("%s RESUME BACKGROUND: %+v", kind.Name(), got)
	}
}

type stmtRPCOnlySpec struct {
	standaloneSQL string
	verifyRPC     func(t *testing.T, e *authMatrixEnv)
}

func (sp stmtRPCOnlySpec) run(t *testing.T, e *authMatrixEnv, kind statements.Kind) {
	t.Helper()
	if err := execTxErr(t, e.admin, sp.standaloneSQL); err == nil {
		t.Errorf("%s standalone SQL %q unexpectedly succeeded", kind.Name(), sp.standaloneSQL)
	}
	sp.verifyRPC(t, e)
}

func buildDeliveryReceipt(t *testing.T, e *authMatrixEnv, emitSQL, consumeTarget string) string {
	t.Helper()
	if emitSQL != "" {
		e.admin.batch(t, sqlStep(emitSQL))
	}
	cs := e.admin.consume(t, consumeTarget)
	cs.awaitSubscribed(t)
	cs.credit(t, 1)
	rec := cs.next(t).GetReceipt()
	cs.close(t)
	return rec
}

func buildScheduledReceipt(t *testing.T, e *authMatrixEnv, target string) string {
	t.Helper()
	res := e.admin.batch(t, sqlStep("EMIT INTO "+target+" (kind, payload) VALUES ('later', X'01') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"))
	return receiptOf(t, res[0]).GetStringValue()
}

// authStatementTable is a compile-time-exhaustive statements.Table covering all
// 71 statement kinds. Every test in TestAuthPrivilegeMatrixStatements executes
// directly from this table.
var authStatementTable = statements.NewTable(statements.Cases[authStmtSpec]{
	Select: stmtQuerySpec{
		grants: []string{"GRANT SELECT ON TABLE s1.pop TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "SELECT id FROM s1.pop" },
	},
	Explain: stmtQuerySpec{
		grants: []string{"GRANT SELECT ON TABLE s1.pop TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "EXPLAIN SELECT id FROM s1.pop" },
	},
	Insert: stmtTxSpec{
		grants: []string{"GRANT INSERT ON TABLE s1.tbl TO %s"},
		runSQL: func(_ *testing.T, e *authMatrixEnv) string {
			return fmt.Sprintf("INSERT INTO s1.tbl (id, val) VALUES (%d, 1)", e.nextID())
		},
	},
	Update: stmtTxSpec{
		grants: []string{"GRANT UPDATE ON TABLE s1.tbl TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "UPDATE s1.tbl SET val = 2" },
	},
	Delete: stmtTxSpec{
		grants: []string{"GRANT DELETE ON TABLE s1.empty_t TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "DELETE FROM s1.empty_t" },
	},
	TruncateTable: stmtTxSpec{
		grants: []string{"GRANT TRUNCATE ON TABLE s1.empty_t TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "TRUNCATE TABLE s1.empty_t" },
	},
	SetAutoIncrement: stmtTxSpec{
		grants: []string{"GRANT INSERT ON TABLE s1.tbl TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "SET AUTO_INCREMENT ON s1.tbl (seq) = 100" },
	},
	Emit: stmtTxSpec{
		grants: []string{"GRANT EMIT ON QUEUE s1.q1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "EMIT INTO s1.q1 (kind, payload) VALUES ('q', X'01')" },
	},
	Cancel: stmtTxSpec{
		grants: []string{"GRANT EMIT ON STREAM s1.ev TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) string {
			return "CANCEL ON s1.ev RECEIPT '" + buildScheduledReceipt(t, e, "s1.ev") + "'"
		},
	},
	Ack: stmtTxSpec{
		grants: []string{"GRANT CONSUME ON CONSUMER s1.c1 TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) string {
			rec := buildDeliveryReceipt(t, e, "EMIT INTO s1.ev (kind, payload) VALUES ('ack', X'01')", "s1.c1")
			return "ACK ON s1.c1 '" + rec + "'"
		},
	},
	Nak: stmtTxSpec{
		grants: []string{"GRANT CONSUME ON CONSUMER s1.c1 TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) string {
			rec := buildDeliveryReceipt(t, e, "EMIT INTO s1.ev (kind, payload) VALUES ('nak', X'01')", "s1.c1")
			return "NAK ON s1.c1 '" + rec + "'"
		},
	},
	Defer: stmtTxSpec{
		grants: []string{"GRANT CONSUME ON CONSUMER s1.c1 TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) string {
			rec := buildDeliveryReceipt(t, e, "EMIT INTO s1.ev (kind, payload) VALUES ('def', X'01')", "s1.c1")
			return "DEFER ON s1.c1 '" + rec + "' DELAY INTERVAL '1 second'"
		},
	},
	Term: stmtTxSpec{
		grants: []string{"GRANT CONSUME ON CONSUMER s1.c1 TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) string {
			rec := buildDeliveryReceipt(t, e, "EMIT INTO s1.ev (kind, payload) VALUES ('trm', X'01')", "s1.c1")
			return "TERM ON s1.c1 '" + rec + "'"
		},
	},
	InsertIntoDeadLetters: stmtTxSpec{
		grants: []string{"GRANT INSERT ON CONSUMER s1.c1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string {
			return "INSERT INTO dead_letters(s1.c1) (kind, payload) VALUES ('dl', X'01')"
		},
	},
	RedriveFromDeadLetters: stmtTxSpec{
		grants: []string{"GRANT REDRIVE ON CONSUMER s1.c1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "REDRIVE FROM dead_letters(s1.c1)" },
	},
	DeleteFromDeadLetters: stmtTxSpec{
		grants: []string{"GRANT DELETE ON CONSUMER s1.c1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "DELETE FROM dead_letters(s1.c1)" },
	},
	SeekConsumer: stmtTxSpec{
		grants: []string{"GRANT SEEK ON CONSUMER s1.c1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "SEEK CONSUMER s1.c1 TO EARLIEST" },
	},
	TruncateStream: stmtTxSpec{
		grants: []string{"GRANT TRUNCATE ON STREAM s1.ev TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "TRUNCATE STREAM s1.ev" },
	},
	TruncateQueue: stmtTxSpec{
		grants: []string{"GRANT TRUNCATE ON QUEUE s1.q1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "TRUNCATE QUEUE s1.q1" },
	},
	TriggerSchedule: stmtTxSpec{
		grants: []string{"GRANT TRIGGER ON SCHEDULE s1.sc1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "TRIGGER SCHEDULE s1.sc1" },
	},
	PurgeTenant: stmtTxSpec{
		grants: []string{"GRANT PURGE ON TENANT TYPE tk_string TO %s"},
		extraDenials: [][]string{
			{"GRANT ANY TENANT ON TENANT TYPE tk_string TO %s"},
			{"GRANT FENCE ON TENANT TYPE tk_string TO %s"},
			{"GRANT ANY TENANT ON TENANT TYPE tk_string TO %s", "GRANT FENCE ON TENANT TYPE tk_string TO %s"},
		},
		tenant: "stmt-t1",
		runSQL: func(*testing.T, *authMatrixEnv) string { return "PURGE TENANT" },
	},
	FenceTenant: stmtTxSpec{
		grants: []string{"GRANT FENCE ON TENANT TYPE tk_string TO %s"},
		extraDenials: [][]string{
			{"GRANT ANY TENANT ON TENANT TYPE tk_string TO %s"},
			{"GRANT PURGE ON TENANT TYPE tk_string TO %s"},
			{"GRANT ANY TENANT ON TENANT TYPE tk_string TO %s", "GRANT PURGE ON TENANT TYPE tk_string TO %s"},
		},
		tenant: "stmt-f1",
		fence:  true,
		runSQL: func(*testing.T, *authMatrixEnv) string { return "FENCE TENANT" },
	},
	UnfenceTenant: stmtTxSpec{
		grants: []string{"GRANT FENCE ON TENANT TYPE tk_string TO %s"},
		extraDenials: [][]string{
			{"GRANT ANY TENANT ON TENANT TYPE tk_string TO %s"},
			{"GRANT PURGE ON TENANT TYPE tk_string TO %s"},
			{"GRANT ANY TENANT ON TENANT TYPE tk_string TO %s", "GRANT PURGE ON TENANT TYPE tk_string TO %s"},
		},
		tenant: "stmt-f1",
		fence:  true,
		runSQL: func(*testing.T, *authMatrixEnv) string { return "UNFENCE TENANT" },
	},
	CreateSchema: stmtCatalogSpec{
		grants: []string{"GRANT CREATE SCHEMA TO %s"},
		runSQL: func(_ *testing.T, e *authMatrixEnv) (string, func()) {
			return "CREATE SCHEMA " + e.nextName("sc"), nil
		},
	},
	DropSchema: stmtCatalogSpec{
		grants: []string{"GRANT DROP ON SCHEMA s_drop TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			return "DROP SCHEMA s_drop", func() {
				assertOK(t, "recreate s_drop", execCatalogErr(t, e.admin, "CREATE SCHEMA IF NOT EXISTS s_drop"))
			}
		},
	},
	CreateType: stmtCatalogSpec{
		grants: []string{"GRANT CREATE ON SCHEMA s1 TO %s"},
		runSQL: func(_ *testing.T, e *authMatrixEnv) (string, func()) {
			return "CREATE TYPE s1." + e.nextName("ty") + " AS INT64", nil
		},
	},
	DropType: stmtCatalogSpec{
		grants: []string{"GRANT DROP ON SCHEMA s1 TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			n := "s1." + e.nextName("dty")
			assertOK(t, "setup "+n, execCatalogErr(t, e.admin, "CREATE TYPE "+n+" AS INT64"))
			return "DROP TYPE " + n, nil
		},
	},
	CreateTable: stmtCatalogSpec{
		grants: []string{"GRANT CREATE ON SCHEMA s1 TO %s"},
		runSQL: func(_ *testing.T, e *authMatrixEnv) (string, func()) {
			return "CREATE TABLE s1." + e.nextName("tb") + " (id INT64, PRIMARY KEY (id))", nil
		},
	},
	AlterTable: stmtCatalogSpec{
		grants: []string{"GRANT ALTER ON SCHEMA s1 TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			n := "s1." + e.nextName("atb")
			assertOK(t, "setup "+n, execCatalogErr(t, e.admin, "CREATE TABLE "+n+" (id INT64, PRIMARY KEY (id))"))
			return "ALTER TABLE " + n + " ADD COLUMN extra Nullable(INT64)", nil
		},
	},
	DropTable: stmtCatalogSpec{
		grants: []string{"GRANT DROP ON SCHEMA s1 TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			n := "s1." + e.nextName("dtb")
			assertOK(t, "setup "+n, execCatalogErr(t, e.admin, "CREATE TABLE "+n+" (id INT64, PRIMARY KEY (id))"))
			return "DROP TABLE " + n, nil
		},
	},
	CreateStream: stmtCatalogSpec{
		grants: []string{"GRANT CREATE ON SCHEMA s1 TO %s"},
		runSQL: func(_ *testing.T, e *authMatrixEnv) (string, func()) {
			return "CREATE STREAM s1." + e.nextName("st") + " (kind STRING)", nil
		},
	},
	AlterStream: stmtCatalogSpec{
		grants: []string{"GRANT ALTER ON SCHEMA s1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) (string, func()) {
			return "ALTER STREAM s1.ev SET (max_age = '1 hour')", nil
		},
	},
	DropStream: stmtCatalogSpec{
		grants: []string{"GRANT DROP ON SCHEMA s1 TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			n := "s1." + e.nextName("dst")
			assertOK(t, "setup "+n, execCatalogErr(t, e.admin, "CREATE STREAM "+n+" (kind STRING)"))
			return "DROP STREAM " + n, nil
		},
	},
	CreateQueue: stmtCatalogSpec{
		grants: []string{"GRANT CREATE ON SCHEMA s1 TO %s"},
		runSQL: func(_ *testing.T, e *authMatrixEnv) (string, func()) {
			return "CREATE QUEUE s1." + e.nextName("qu") + " (kind STRING)", nil
		},
	},
	AlterQueue: stmtCatalogSpec{
		grants: []string{"GRANT ALTER ON SCHEMA s1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) (string, func()) {
			return "ALTER QUEUE s1.q1 SET (max_deliver = 4)", nil
		},
	},
	DropQueue: stmtCatalogSpec{
		grants: []string{"GRANT DROP ON SCHEMA s1 TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			n := "s1." + e.nextName("dqu")
			assertOK(t, "setup "+n, execCatalogErr(t, e.admin, "CREATE QUEUE "+n+" (kind STRING)"))
			return "DROP QUEUE " + n, nil
		},
	},
	CreateConsumer: stmtCatalogSpec{
		grants: []string{
			"GRANT CREATE ON SCHEMA s1 TO %s",
			"GRANT SUBSCRIBE ON STREAM s2.ev2 TO %s",
		},
		runSQL: func(_ *testing.T, e *authMatrixEnv) (string, func()) {
			return "CREATE CONSUMER s1." + e.nextName("cn") + " ON s2.ev2", nil
		},
	},
	AlterConsumer: stmtCatalogSpec{
		grants: []string{"GRANT ALTER ON SCHEMA s1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) (string, func()) {
			return "ALTER CONSUMER s1.c1 SET (max_deliver = 4)", nil
		},
	},
	DropConsumer: stmtCatalogSpec{
		grants: []string{"GRANT DROP ON SCHEMA s1 TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			n := "s1." + e.nextName("dcn")
			assertOK(t, "setup "+n, execCatalogErr(t, e.admin, "CREATE CONSUMER "+n+" ON s1.ev"))
			return "DROP CONSUMER " + n, nil
		},
	},
	CreateSchedule: stmtCatalogSpec{
		grants: []string{"GRANT CREATE ON SCHEMA s1 TO %s"},
		runSQL: func(_ *testing.T, e *authMatrixEnv) (string, func()) {
			return "CREATE SCHEDULE s1." + e.nextName("sh") + " WITH (cron = '0 * * * *')", nil
		},
	},
	AlterSchedule: stmtCatalogSpec{
		grants: []string{"GRANT ALTER ON SCHEMA s1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) (string, func()) {
			return "ALTER SCHEDULE s1.sc1 SET (cron = '30 * * * *')", nil
		},
	},
	DropSchedule: stmtCatalogSpec{
		grants: []string{"GRANT DROP ON SCHEMA s1 TO %s"},
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			n := "s1." + e.nextName("dsh")
			assertOK(t, "setup "+n, execCatalogErr(t, e.admin, "CREATE SCHEDULE "+n+" WITH (cron = '0 * * * *')"))
			return "DROP SCHEDULE " + n, nil
		},
	},
	CreateRole: stmtCatalogSpec{
		adminOnly: true,
		runSQL: func(_ *testing.T, e *authMatrixEnv) (string, func()) {
			return "CREATE ROLE " + e.nextName("adm_role"), nil
		},
	},
	DropRole: stmtCatalogSpec{
		adminOnly: true,
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			r := e.nextName("dr_role")
			assertOK(t, "setup "+r, execCatalogErr(t, e.admin, "CREATE ROLE "+r))
			return "DROP ROLE " + r, nil
		},
	},
	Grant: stmtCatalogSpec{
		adminOnly: true,
		runSQL: func(*testing.T, *authMatrixEnv) (string, func()) {
			return "GRANT SELECT ON TABLE s1.pop TO r_admin_tgt", nil
		},
	},
	Revoke: stmtCatalogSpec{
		adminOnly: true,
		runSQL: func(*testing.T, *authMatrixEnv) (string, func()) {
			return "REVOKE SELECT ON TABLE s1.pop FROM r_admin_tgt", nil
		},
	},
	CreateToken: stmtCatalogSpec{
		adminOnly: true,
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			_, hexSum := makeBearerToken(t)
			return "CREATE TOKEN " + e.nextName("adm_tok") + " WITH (role = 'r_admin_tgt', sha256 = '" + hexSum + "')", nil
		},
	},
	AlterToken: stmtCatalogSpec{
		adminOnly: true,
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			_, hexSum := makeBearerToken(t)
			return "ALTER TOKEN t_admin_tgt SET (sha256 = '" + hexSum + "')", nil
		},
	},
	DropToken: stmtCatalogSpec{
		adminOnly: true,
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			_, hexSum := makeBearerToken(t)
			name := e.nextName("dt_tok")
			assertOK(t, "setup "+name, execCatalogErr(t, e.admin, "CREATE TOKEN "+name+" WITH (role = 'r_admin_tgt', sha256 = '"+hexSum+"')"))
			return "DROP TOKEN " + name, nil
		},
	},
	CreateTokenIssuer: stmtCatalogSpec{
		adminOnly: true,
		runSQL: func(_ *testing.T, e *authMatrixEnv) (string, func()) {
			name := e.nextName("cti_iss")
			return "CREATE TOKEN ISSUER " + name + " FOR 'https://issuer.example.invalid' WITH (jwks_url = 'https://issuer.example.invalid/jwks', audience = '" + name + "', roles = ARRAY['r_admin_tgt'])", nil
		},
	},
	AlterTokenIssuer: stmtCatalogSpec{
		adminOnly: true,
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			name := e.nextName("ati_iss")
			assertOK(t, "setup "+name, execCatalogErr(t, e.admin, "CREATE TOKEN ISSUER "+name+" FOR 'https://issuer.example.invalid' WITH (jwks_url = 'https://issuer.example.invalid/jwks', audience = '"+name+"', roles = ARRAY['r_admin_tgt'])"))
			return "ALTER TOKEN ISSUER " + name + " SET (jwks_url = 'https://issuer.example.invalid/jwks2')", nil
		},
	},
	DropTokenIssuer: stmtCatalogSpec{
		adminOnly: true,
		runSQL: func(t *testing.T, e *authMatrixEnv) (string, func()) {
			name := e.nextName("dti_iss")
			assertOK(t, "setup "+name, execCatalogErr(t, e.admin, "CREATE TOKEN ISSUER "+name+" FOR 'https://issuer.example.invalid' WITH (jwks_url = 'https://issuer.example.invalid/jwks', audience = '"+name+"', roles = ARRAY['r_admin_tgt'])"))
			return "DROP TOKEN ISSUER " + name, nil
		},
	},
	StartJob: stmtStartJobSpec{
		cases: []startJobCase{
			{
				name:   "insert_select",
				wantOK: connect.CodeUnimplemented,
				grants: []string{
					"GRANT INSERT ON TABLE s1.job_dst TO %s",
					"GRANT JOB ON TABLE s1.job_dst TO %s",
					"GRANT SELECT ON TABLE s1.job_src TO %s",
					"GRANT JOB ON TABLE s1.job_src TO %s",
				},
				sql: "START JOB INSERT INTO s1.job_dst (id, val) SELECT id, val FROM s1.job_src",
			},
			{
				name:   "update",
				wantOK: 0,
				grants: []string{
					"GRANT UPDATE ON TABLE s1.job_dst TO %s",
					"GRANT JOB ON TABLE s1.job_dst TO %s",
				},
				sql: "START JOB UPDATE s1.job_dst SET val = 1",
			},
			{
				name:   "delete",
				wantOK: 0,
				grants: []string{
					"GRANT DELETE ON TABLE s1.job_dst TO %s",
					"GRANT JOB ON TABLE s1.job_dst TO %s",
				},
				sql: "START JOB DELETE FROM s1.job_dst",
			},
			{
				name:   "alter_add_index",
				wantOK: 0,
				grants: []string{
					"GRANT ALTER ON SCHEMA s1 TO %s",
				},
				sql: "START JOB ALTER TABLE s1.job_dst ADD INDEX (val)",
			},
		},
	},
	PauseJob: stmtControlJobSpec{
		grants: []string{"GRANT ALTER ON SCHEMA s1 TO %s"},
		sql:    "PAUSE JOB '%s'",
	},
	ResumeJob: stmtControlJobSpec{
		grants: []string{"GRANT ALTER ON SCHEMA s1 TO %s"},
		sql:    "RESUME JOB '%s'",
	},
	KillJob: stmtControlJobSpec{
		grants: []string{"GRANT ALTER ON SCHEMA s1 TO %s"},
		sql:    "KILL JOB '%s'",
	},
	PauseConsumer: stmtControlSpec{
		grants: []string{"GRANT PAUSE ON CONSUMER s1.c1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "PAUSE CONSUMER s1.c1" },
	},
	ResumeConsumer: stmtControlSpec{
		grants: []string{"GRANT PAUSE ON CONSUMER s1.c1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "RESUME CONSUMER s1.c1" },
	},
	PauseQueue: stmtControlSpec{
		grants: []string{"GRANT PAUSE ON QUEUE s1.q1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "PAUSE QUEUE s1.q1" },
	},
	ResumeQueue: stmtControlSpec{
		grants: []string{"GRANT PAUSE ON QUEUE s1.q1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "RESUME QUEUE s1.q1" },
	},
	PauseSchedule: stmtControlSpec{
		grants: []string{"GRANT PAUSE ON SCHEDULE s1.sc1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "PAUSE SCHEDULE s1.sc1" },
	},
	ResumeSchedule: stmtControlSpec{
		grants: []string{"GRANT PAUSE ON SCHEDULE s1.sc1 TO %s"},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "RESUME SCHEDULE s1.sc1" },
	},
	PauseOutbox: stmtControlSpec{
		adminOnly: true,
		runSQL:    func(*testing.T, *authMatrixEnv) string { return "PAUSE OUTBOX" },
	},
	ResumeOutbox: stmtControlSpec{
		adminOnly: true,
		runSQL:    func(*testing.T, *authMatrixEnv) string { return "RESUME OUTBOX" },
	},
	PauseBackground: stmtControlSpec{
		adminOnly: true,
		runSQL:    func(*testing.T, *authMatrixEnv) string { return "PAUSE BACKGROUND" },
	},
	ResumeBackground: stmtControlSpec{
		adminOnly: true,
		runSQL:    func(*testing.T, *authMatrixEnv) string { return "RESUME BACKGROUND" },
	},
	DropOutbox: stmtControlSpec{
		grants: []string{
			"GRANT ANY TENANT ON TENANT TYPE tk_string TO %s",
			"GRANT PURGE ON TENANT TYPE tk_string TO %s",
		},
		runSQL: func(*testing.T, *authMatrixEnv) string { return "DROP OUTBOX TO TENANT tk_string 't2'" },
	},
	KillQuery: stmtControlSpec{
		adminOnly: true,
		runSQL:    func(*testing.T, *authMatrixEnv) string { return "KILL QUERY '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'" },
	},
	KillWatch: stmtControlSpec{
		adminOnly: true,
		runSQL:    func(*testing.T, *authMatrixEnv) string { return "KILL WATCH '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'" },
	},
	AlterCluster: stmtControlSpec{
		adminOnly: true,
		wantOK:    connect.CodeUnimplemented,
		runSQL:    func(*testing.T, *authMatrixEnv) string { return "ALTER CLUSTER SET (min_version = '0.1.0')" },
	},
	Begin: stmtRPCOnlySpec{
		standaloneSQL: "BEGIN",
		verifyRPC: func(t *testing.T, e *authMatrixEnv) {
			noTen := e.newRoleClient(t, "beg_no")
			stNo := noTen.transaction(t)
			if out, _ := stNo.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tenant: tenantKey("rpc-t1")})); out.code != connect.CodePermissionDenied {
				t.Errorf("BeginTx without ANY TENANT = %s, want PermissionDenied", out)
			}
			okTen := e.newRoleClient(t, "beg_ok", "GRANT ANY TENANT ON TENANT TYPE tk_string TO %s")
			stOK := okTen.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("rpc-t1")})
			if out, _ := stOK.call(t, "Rollback", rollbackMessage); out.code != 0 {
				t.Errorf("BeginTx+Rollback with ANY TENANT = %s", out)
			}
		},
	},
	Commit: stmtRPCOnlySpec{
		standaloneSQL: "COMMIT",
		verifyRPC: func(t *testing.T, e *authMatrixEnv) {
			noIns := e.newRoleClient(t, "cmt_no")
			stNo := noIns.begin(t, &osmiav1.BeginTx{})
			if out, _ := stNo.call(t, "Execute", executeMessage(sqlStep(fmt.Sprintf("INSERT INTO s1.tbl (id, val) VALUES (%d, 1)", e.nextID())))); out.code != connect.CodePermissionDenied {
				t.Errorf("Transaction Execute without INSERT = %s, want PermissionDenied", out)
			}
			okIns := e.newRoleClient(t, "cmt_ok", "GRANT INSERT ON TABLE s1.tbl TO %s")
			stOK := okIns.begin(t, &osmiav1.BeginTx{})
			if out, _ := stOK.call(t, "Execute", executeMessage(sqlStep(fmt.Sprintf("INSERT INTO s1.tbl (id, val) VALUES (%d, 1)", e.nextID())))); out.code != 0 {
				t.Errorf("Transaction Execute with INSERT = %s", out)
			}
			if out, _ := stOK.call(t, "Commit", commitMessage); out.code != 0 {
				t.Errorf("Transaction Commit = %s", out)
			}
		},
	},
	Rollback: stmtRPCOnlySpec{
		standaloneSQL: "ROLLBACK",
		verifyRPC: func(t *testing.T, e *authMatrixEnv) {
			okIns := e.newRoleClient(t, "rb_ok", "GRANT INSERT ON TABLE s1.tbl TO %s")
			stOK := okIns.begin(t, &osmiav1.BeginTx{})
			if out, _ := stOK.call(t, "Execute", executeMessage(sqlStep(fmt.Sprintf("INSERT INTO s1.tbl (id, val) VALUES (%d, 1)", e.nextID())))); out.code != 0 {
				t.Errorf("Transaction Execute with INSERT = %s", out)
			}
			if out, _ := stOK.call(t, "Rollback", rollbackMessage); out.code != 0 {
				t.Errorf("Transaction Rollback = %s", out)
			}
		},
	},
	ExtendOn: stmtRPCOnlySpec{
		standaloneSQL: "EXTEND ON s1.c1 DELIVERY 'bad'",
		verifyRPC: func(t *testing.T, e *authMatrixEnv) {
			delivRec := buildDeliveryReceipt(t, e, "EMIT INTO s1.ev (kind, payload) VALUES ('ext', X'01')", "s1.c1")
			schedRec := buildScheduledReceipt(t, e, "s1.ev")
			cons := e.newRoleClient(t, "ext_cons", "GRANT CONSUME ON CONSUMER s1.c1 TO %s")
			emit := e.newRoleClient(t, "ext_emit", "GRANT EMIT ON STREAM s1.ev TO %s")
			_, derr := emit.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: delivRec, Target: &osmiav1.ExtendRequest_Delivery{Delivery: "s1.c1"}})
			assertPermDenied(t, "Extend delivery without CONSUME", derr)
			_, oerr := cons.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: delivRec, Target: &osmiav1.ExtendRequest_Delivery{Delivery: "s1.c1"}})
			assertOK(t, "Extend delivery with CONSUME", oerr)
			_, sderr := cons.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: schedRec, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "s1.ev"}})
			assertPermDenied(t, "Extend scheduled without EMIT", sderr)
			_, soerr := emit.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: schedRec, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "s1.ev"}})
			assertOK(t, "Extend scheduled with EMIT", soerr)
		},
	},
})

func (e *authMatrixEnv) nextID() int {
	e.objSeq++
	return e.objSeq + 100
}

type authMatrixViewSpec struct {
	built    bool
	category string
	mode1    bool
	mode2    bool
	mode3    bool
}

var authMatrixViews = systemviews.NewTable(systemviews.Cases[authMatrixViewSpec]{
	Server:           authMatrixViewSpec{built: true, category: "2", mode2: true},
	Cluster:          authMatrixViewSpec{built: false, category: "2", mode2: true},
	Shards:           authMatrixViewSpec{built: false, category: "2", mode2: true},
	Settings:         authMatrixViewSpec{built: false, category: "2", mode2: true},
	Schemas:          authMatrixViewSpec{built: true, category: "1A", mode2: true},
	Types:            authMatrixViewSpec{built: true, category: "1A", mode2: true},
	Tables:           authMatrixViewSpec{built: true, category: "1A", mode2: true},
	TableStats:       authMatrixViewSpec{built: true, category: "2", mode2: true},
	TableTenants:     authMatrixViewSpec{built: true, category: "3A", mode1: true, mode3: true},
	TenantFences:     authMatrixViewSpec{built: true, category: "3B", mode3: true},
	Columns:          authMatrixViewSpec{built: true, category: "1A", mode2: true},
	AutoIncrements:   authMatrixViewSpec{built: true, category: "4", mode1: true, mode2: true, mode3: true},
	Indexes:          authMatrixViewSpec{built: true, category: "1A", mode2: true},
	Links:            authMatrixViewSpec{built: true, category: "1A", mode2: true},
	Constraints:      authMatrixViewSpec{built: true, category: "1A", mode2: true},
	OnDeleteEmits:    authMatrixViewSpec{built: true, category: "1A", mode2: true},
	Streams:          authMatrixViewSpec{built: true, category: "1A", mode2: true},
	StreamStats:      authMatrixViewSpec{built: true, category: "2", mode2: true},
	StreamTenants:    authMatrixViewSpec{built: true, category: "3A", mode1: true, mode3: true},
	Queues:           authMatrixViewSpec{built: true, category: "1A", mode2: true},
	QueueStats:       authMatrixViewSpec{built: true, category: "2", mode2: true},
	QueueTenants:     authMatrixViewSpec{built: true, category: "3A", mode1: true, mode3: true},
	Consumers:        authMatrixViewSpec{built: true, category: "1A", mode2: true},
	ConsumerStats:    authMatrixViewSpec{built: true, category: "2", mode2: true},
	ConsumerTenants:  authMatrixViewSpec{built: true, category: "3A", mode1: true, mode3: true},
	Outbox:           authMatrixViewSpec{built: true, category: "3B", mode3: true},
	Schedules:        authMatrixViewSpec{built: true, category: "1A", mode2: true},
	ScheduleStats:    authMatrixViewSpec{built: true, category: "2", mode2: true},
	Jobs:             authMatrixViewSpec{built: true, category: "4", mode1: true, mode2: true, mode3: true},
	Queries:          authMatrixViewSpec{built: true, category: "2", mode2: true},
	Watches:          authMatrixViewSpec{built: true, category: "2", mode2: true},
	StatementStats:   authMatrixViewSpec{built: true, category: "2", mode2: true},
	TenantStats:      authMatrixViewSpec{built: true, category: "3B", mode3: true},
	Tokens:           authMatrixViewSpec{built: true, category: "1B", mode2: true},
	TokenIssuers:     authMatrixViewSpec{built: true, category: "1B", mode2: true},
	TokenIssuerStats: authMatrixViewSpec{built: true, category: "2", mode2: true},
	Roles:            authMatrixViewSpec{built: true, category: "1B", mode2: true},
	Grants:           authMatrixViewSpec{built: true, category: "1B", mode2: true},
})

type authEndpointCase struct {
	name string
	run  func(t *testing.T, e *authMatrixEnv, app, other, monitor, unauth, adminMatrix authMatrixClient)
}

var authMatrixEndpointCases = []authEndpointCase{
	{"ExecuteCatalogTx", func(t *testing.T, e *authMatrixEnv, _, other, _, unauth, _ authMatrixClient) {
		_, uerr := unauth.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CREATE TABLE s1.ep_u (id INT64, PRIMARY KEY (id))")}})
		assertCode(t, "unauth ExecuteCatalogTx", uerr, connect.CodeUnauthenticated)
		assertPermDenied(t, "other ExecuteCatalogTx", execCatalogErr(t, other.client, "CREATE TABLE s1.ep_o (id INT64, PRIMARY KEY (id))"))
		assertOK(t, "admin ExecuteCatalogTx", execCatalogErr(t, e.admin, "CREATE TABLE s1.ep_a (id INT64, PRIMARY KEY (id))"))
	}},
	{"ExecuteTx", func(t *testing.T, _ *authMatrixEnv, app, other, _, unauth, _ authMatrixClient) {
		_, uerr := unauth.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey("ep1"), Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO s1.secret_tbl (id) VALUES (10)")}})
		assertCode(t, "unauth ExecuteTx", uerr, connect.CodeUnauthenticated)
		assertPermDenied(t, "other ExecuteTx", execTxErrTenant(t, other.client, tenantKey("ep1"), "", "INSERT INTO s1.secret_tbl (id) VALUES (10)"))
		assertOK(t, "app ExecuteTx", execTxErrTenant(t, app.client, tenantKey("ep1"), "", "INSERT INTO s1.secret_tbl (id) VALUES (10)"))
	}},
	{"Transaction", func(t *testing.T, _ *authMatrixEnv, app, other, _, unauth, _ authMatrixClient) {
		stU := unauth.transaction(t)
		if out, _ := stU.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tenant: tenantKey("ep2")})); out.code != connect.CodeUnauthenticated {
			t.Errorf("unauth Transaction = %s, want Unauthenticated", out)
		}
		stO := other.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("ep2")})
		if out, _ := stO.call(t, "Execute", executeMessage(sqlStep("INSERT INTO s1.secret_tbl (id) VALUES (11)"))); out.code != connect.CodePermissionDenied {
			t.Errorf("other Transaction Execute = %s, want PermissionDenied", out)
		}
		stA := app.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("ep2")})
		if out, _ := stA.call(t, "Execute", executeMessage(sqlStep("INSERT INTO s1.secret_tbl (id) VALUES (11)"))); out.code != 0 {
			t.Errorf("app Transaction Execute = %s", out)
		}
		if out, _ := stA.call(t, "Rollback", rollbackMessage); out.code != 0 {
			t.Errorf("app Transaction Rollback = %s", out)
		}
	}},
	{"Query", func(t *testing.T, _ *authMatrixEnv, app, other, _, unauth, _ authMatrixClient) {
		assertCode(t, "unauth Query", drainQueryErr(t, unauth.client, &osmiav1.QueryRequest{Tenant: tenantKey("ep1"), Sql: "SELECT id FROM s1.secret_tbl"}), connect.CodeUnauthenticated)
		assertPermDenied(t, "other Query", drainQueryErr(t, other.client, &osmiav1.QueryRequest{Tenant: tenantKey("ep1"), Sql: "SELECT id FROM s1.secret_tbl"}))
		assertOK(t, "app Query", drainQueryErr(t, app.client, &osmiav1.QueryRequest{Tenant: tenantKey("ep1"), Sql: "SELECT id FROM s1.secret_tbl"}))
	}},
	{"Watch", func(t *testing.T, _ *authMatrixEnv, app, other, _, unauth, _ authMatrixClient) {
		drain := func(c *client) error {
			st, err := c.db.Watch(t.Context(), &osmiav1.WatchRequest{Tenant: tenantKey("ep1"), Sql: "SELECT id FROM s1.secret_tbl"})
			if err != nil {
				return err
			}
			var rerr error
			for {
				_, err := st.Receive()
				if err != nil {
					if !errors.Is(err, io.EOF) {
						rerr = err
					}
					break
				}
			}
			return errors.Join(rerr, st.Close())
		}
		assertCode(t, "unauth Watch", drain(unauth.client), connect.CodeUnauthenticated)
		assertPermDenied(t, "other Watch", drain(other.client))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		st, err := app.db.Watch(ctx, &osmiav1.WatchRequest{Tenant: tenantKey("ep1"), Sql: "SELECT id FROM s1.secret_tbl"})
		if err != nil {
			t.Fatalf("app Watch open: %v", err)
		}
		msg, err := st.Receive()
		if err != nil {
			_ = st.Close()
			t.Fatalf("app Watch Receive: %v", err)
		}
		if msg.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING || msg.GetWatermark() == "" {
			_ = st.Close()
			t.Fatalf("app Watch first frame = %+v, want WATCH_STATE_WATCHING with watermark", msg)
		}
		cancel()
		_ = st.Close()
	}},
	{"StartJob", func(t *testing.T, _ *authMatrixEnv, app, other, _, unauth, _ authMatrixClient) {
		_, uerr := unauth.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tenantKey("ep1"), Sql: "START JOB INSERT INTO s1.secret_tbl (id) SELECT id FROM s1.secret_tbl"})
		assertCode(t, "unauth StartJob", uerr, connect.CodeUnauthenticated)
		_, oerr := other.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tenantKey("ep1"), Sql: "START JOB INSERT INTO s1.secret_tbl (id) SELECT id FROM s1.secret_tbl"})
		assertPermDenied(t, "other StartJob", oerr)
		_, aerr := app.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tenantKey("ep1"), Sql: "START JOB INSERT INTO s1.secret_tbl (id) SELECT id FROM s1.secret_tbl"})
		assertCode(t, "app StartJob", aerr, connect.CodeUnimplemented)
	}},
	{"ControlJob", func(t *testing.T, e *authMatrixEnv, _, other, _, unauth, _ authMatrixClient) {
		const missingID = "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"
		_, uerr := unauth.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB '" + missingID + "'"})
		assertCode(t, "unauth ControlJob", uerr, connect.CodeUnauthenticated)
		_, oerr := other.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB '" + missingID + "'"})
		assertCode(t, "other ControlJob", oerr, connect.CodeNotFound)
		_, aerr := e.admin.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB '" + missingID + "'"})
		assertCode(t, "admin ControlJob", aerr, connect.CodeNotFound)
	}},
	{"Clone", func(t *testing.T, e *authMatrixEnv, _, other, _, unauth, _ authMatrixClient) {
		drain := func(c *client) error {
			st, err := c.db.Clone(t.Context(), &osmiav1.CloneRequest{})
			if err != nil {
				return err
			}
			var rerr error
			for {
				_, err := st.Receive()
				if err != nil {
					if !errors.Is(err, io.EOF) {
						rerr = err
					}
					break
				}
			}
			return errors.Join(rerr, st.Close())
		}
		assertCode(t, "unauth Clone", drain(unauth.client), connect.CodeUnauthenticated)
		assertPermDenied(t, "other Clone", drain(other.client))
		assertOK(t, "admin Clone", drain(e.admin))
	}},
	{"Consume", func(t *testing.T, _ *authMatrixEnv, _, other, _, unauth, adminMatrix authMatrixClient) {
		assertConsumeDeniedZeroFrames(t, "unauth", unauth.client, "s1.ep_c", connect.CodeUnauthenticated)
		assertConsumeDeniedZeroFrames(t, "other", other.client, "s1.ep_c", connect.CodePermissionDenied)
		cs := adminMatrix.consume(t, "s1.ep_c")
		cs.awaitSubscribed(t)
		cs.close(t)
	}},
	{"Extend", func(t *testing.T, _ *authMatrixEnv, _, other, _, unauth, adminMatrix authMatrixClient) {
		_, uerr := unauth.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: "bad", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "s1.ep_c"}})
		assertCode(t, "unauth Extend", uerr, connect.CodeUnauthenticated)
		_, oerr := other.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: "bad", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "s1.ep_c"}})
		assertPermDenied(t, "other Extend", oerr)
		res := adminMatrix.batch(t, sqlStep("EMIT INTO s1.ep_s (kind) VALUES ('later') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"))
		_, aerr := adminMatrix.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: receiptOf(t, res[0]).GetStringValue(), Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "s1.ep_s"}})
		assertOK(t, "admin Extend", aerr)
	}},
	{"Control", func(t *testing.T, e *authMatrixEnv, _, other, _, unauth, _ authMatrixClient) {
		_, uerr := unauth.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER s1.ep_c"})
		assertCode(t, "unauth Control", uerr, connect.CodeUnauthenticated)
		_, oerr := other.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER s1.ep_c"})
		assertPermDenied(t, "other Control", oerr)
		_, aerr := e.admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER s1.ep_c"})
		assertOK(t, "admin Control", aerr)
	}},
	{"GetServerInfo", func(t *testing.T, _ *authMatrixEnv, app, _, _, unauth, _ authMatrixClient) {
		_, uerr := unauth.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "unauth GetServerInfo", uerr, connect.CodeUnauthenticated)
		_, aerr := app.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertOK(t, "app GetServerInfo", aerr)
	}},
	{"TestService", func(t *testing.T, _ *authMatrixEnv, app, _, _, unauth, adminMatrix authMatrixClient) {
		_, uerr := unauth.test.GetClock(t.Context(), &osmiav1.GetClockRequest{})
		assertCode(t, "unauth TestService.GetClock", uerr, connect.CodeUnauthenticated)
		_, perr := app.test.GetClock(t.Context(), &osmiav1.GetClockRequest{})
		assertPermDenied(t, "app TestService.GetClock", perr)
		_, aerr := adminMatrix.test.GetClock(t.Context(), &osmiav1.GetClockRequest{})
		assertOK(t, "admin TestService.GetClock", aerr)
	}},
	{"/metrics", func(t *testing.T, e *authMatrixEnv, app, _, monitor, _, _ authMatrixClient) {
		if got := httpStatusUnauth(t, e.s, "/metrics"); got != http.StatusUnauthorized {
			t.Errorf("unauth /metrics = %d, want 401", got)
		}
		if got := metricsStatusWithBearer(t, e.s, app.token); got != http.StatusForbidden {
			t.Errorf("app /metrics = %d, want 403", got)
		}
		if got := metricsStatusWithBearer(t, e.s, monitor.token); got != http.StatusOK {
			t.Errorf("monitor /metrics = %d, want 200", got)
		}
		if got := metricsStatusWithBearer(t, e.s, e.adminTok); got != http.StatusOK {
			t.Errorf("admin /metrics = %d, want 200", got)
		}
	}},
	{"/healthz", func(t *testing.T, e *authMatrixEnv, _, _, _, _, _ authMatrixClient) {
		if got := httpStatusUnauth(t, e.s, "/healthz"); got != http.StatusOK {
			t.Errorf("/healthz = %d, want 200", got)
		}
	}},
	{"/readyz", func(t *testing.T, e *authMatrixEnv, _, _, _, _, _ authMatrixClient) {
		if got := httpStatusUnauth(t, e.s, "/readyz"); got != http.StatusOK {
			t.Errorf("/readyz = %d, want 200", got)
		}
	}},
}

func startAuthMatrixServer(t *testing.T, controlled bool) (*osmiaServer, *client, string, func(string)) {
	t.Helper()
	dir := t.TempDir()
	var (
		s       *osmiaServer
		control func(string)
	)
	if controlled {
		recordServerConfig(t, configSingleNode)
		p, ctl := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--auth"})
		ctl(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
		ctl(`{"op":"resume"}`)
		s = awaitServer(t, p)
		control = ctl
	} else {
		dataDir := filepath.Join(dir, "data")
		dir = dataDir
		s = &osmiaServer{p: startOsmia(t, []string{"--in-memory", "--data-dir", dataDir, "--listen", listenAnyPort, "--auth"}, nil)}
		s.addr = s.p.awaitStarted(t)
		control = func(string) {}
	}
	t.Cleanup(func() {
		if code := s.stop(t); code != 0 {
			t.Errorf("auth matrix server exited with %d, want 0", code)
		}
	})
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	adminTok := string(rawAdmin)
	return s, newBearerClient(t, s, adminTok), adminTok, control
}

type authMatrixClient struct {
	*client
	token string
	test  osmiav1connect.TestServiceClient
}

func newAuthMatrixClient(t *testing.T, s *osmiaServer, token string) authMatrixClient {
	t.Helper()
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: headerTransport{
		base:   tr,
		header: http.Header{"Authorization": {"Bearer " + token}},
	}}
	cc := connect.NewClient(connecthttp.NewTransport(hc, s.baseURL(), connecthttp.WithGRPC(), connecthttp.WithReadMaxBytes(clientReadMaxBytes)))
	return authMatrixClient{
		client: &client{db: osmiav1connect.NewDatabaseServiceClient(cc), srv: s, mode: sendBatch},
		token:  token,
		test:   osmiav1connect.NewTestServiceClient(cc),
	}
}

func createRoleWithToken(t *testing.T, s *osmiaServer, admin *client, role, tokName string, grants ...string) *client {
	t.Helper()
	return createRoleMatrixClient(t, s, admin, role, tokName, grants...).client
}

func createRoleMatrixClient(t *testing.T, s *osmiaServer, admin *client, role, tokName string, grants ...string) authMatrixClient {
	t.Helper()
	rawTok, shaHex := makeBearerToken(t)
	stmts := []*osmiav1.SqlStep{sqlStep("CREATE ROLE " + role)}
	for _, g := range grants {
		stmts = append(stmts, sqlStep(g))
	}
	stmts = append(stmts, sqlStep("CREATE TOKEN "+tokName+" WITH (role = '"+role+"', sha256 = '"+shaHex+"')"))
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: stmts}); err != nil {
		t.Fatalf("createRoleWithToken(%s): %v", role, err)
	}
	return newAuthMatrixClient(t, s, rawTok)
}

func execCatalogErr(t *testing.T, c *client, stmts ...string) error {
	t.Helper()
	steps := make([]*osmiav1.SqlStep, len(stmts))
	for i, s := range stmts {
		steps[i] = sqlStep(s)
	}
	_, err := c.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: steps})
	return err
}

func execTxErr(t *testing.T, c *client, stmts ...string) error {
	t.Helper()
	return execTxErrTenant(t, c, nil, "", stmts...)
}

func execTxErrTenant(t *testing.T, c *client, tn *osmiav1.TenantKey, fence string, stmts ...string) error {
	t.Helper()
	steps := make([]*osmiav1.SqlStep, len(stmts))
	for i, s := range stmts {
		steps[i] = sqlStep(s)
	}
	_, err := c.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tn, FenceToken: fence, Steps: steps})
	return err
}

func drainQueryErr(t *testing.T, c *client, req *osmiav1.QueryRequest) error {
	t.Helper()
	st, err := c.db.Query(t.Context(), req)
	if err != nil {
		return err
	}
	for {
		_, rerr := st.Receive()
		if errors.Is(rerr, io.EOF) {
			return nil
		}
		if rerr != nil {
			return rerr
		}
	}
}

func httpStatusUnauth(t *testing.T, s *osmiaServer, path string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	_ = res.Body.Close()
	return res.StatusCode
}

func assertPermDenied(t *testing.T, label string, err error) {
	t.Helper()
	assertCode(t, label, err, connect.CodePermissionDenied)
}

func assertOK(t *testing.T, label string, err error) {
	t.Helper()
	assertCode(t, label, err, 0)
}

func assertEndpointCoverage(t *testing.T) {
	t.Helper()
	want := map[string]bool{
		"TestService": false,
		"/metrics":    false,
		"/healthz":    false,
		"/readyz":     false,
	}
	dbMethods := osmiav1.File_osmia_v1_database_service_proto.Services().ByName("DatabaseService").Methods()
	for i := range dbMethods.Len() {
		want[string(dbMethods.Get(i).Name())] = false
	}
	if tsMethods := osmiav1.File_osmia_v1_test_service_proto.Services().ByName("TestService").Methods(); tsMethods.Len() == 0 {
		t.Fatal("TestService descriptor has no methods")
	}
	for _, ep := range authMatrixEndpointCases {
		if seen, ok := want[ep.name]; !ok {
			t.Errorf("authMatrixEndpointCases has unexpected entry %q", ep.name)
		} else if seen {
			t.Errorf("authMatrixEndpointCases duplicates entry %q", ep.name)
		} else {
			want[ep.name] = true
		}
	}
	for name, seen := range want {
		if !seen {
			t.Errorf("endpoint %q is missing from authMatrixEndpointCases", name)
		}
	}
}

func TestAuthPrivilegeMatrixStatements(t *testing.T) {
	parallel(t)
	allStmts := statements.All()
	if len(allStmts) != 74 {
		t.Fatalf("statements.All() returned %d kinds, want 74", len(allStmts))
	}
	assertEndpointCoverage(t)
	e := newAuthMatrixEnv(t, false)
	_, tokHex := makeBearerToken(t)
	if err := execCatalogErr(t, e.admin,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE SCHEMA s1",
		"CREATE SCHEMA s2",
		"CREATE SCHEMA s_drop",
		"CREATE TABLE s1.pop (id INT64, PRIMARY KEY (id))",
		"CREATE TABLE s1.job_dst (id INT64, val INT64, PRIMARY KEY (id))",
		"CREATE TABLE s1.job_src (id INT64, val INT64, PRIMARY KEY (id))",
		"CREATE TABLE s1.tbl (id INT64, val INT64, seq INT64 AUTO_INCREMENT, PRIMARY KEY (id))",
		"CREATE TABLE s1.empty_t (id INT64, val INT64, PRIMARY KEY (id))",
		"CREATE STREAM s1.ev (kind STRING, payload BYTES)",
		"CREATE STREAM s2.ev2 (kind STRING)",
		"CREATE QUEUE s1.q1 (kind STRING, payload BYTES) WITH (ack_wait = '10 seconds', max_deliver = 3)",
		"CREATE CONSUMER s1.c1 ON s1.ev WITH (ack_wait = '10 seconds', max_deliver = 3)",
		"CREATE SCHEDULE s1.sc1 WITH (cron = '0 * * * *', ack_wait = '10 seconds', max_deliver = 3)",
		"CREATE ROLE r_admin_tgt",
		"CREATE TOKEN t_admin_tgt WITH (role = 'r_admin_tgt', sha256 = '"+tokHex+"')",
	); err != nil {
		t.Fatalf("setup statement matrix: %v", err)
	}
	e.admin.batch(t,
		sqlStep("INSERT INTO s1.pop (id) VALUES (1)"),
		sqlStep("INSERT INTO s1.tbl (id, val) VALUES (1, 10)"),
	)
	for _, kind := range allStmts {
		spec := authStatementTable.Get(kind)
		if spec == nil {
			t.Fatalf("statement kind %s has nil authStmtSpec", kind.Name())
		}
		t.Run(kind.Name(), func(t *testing.T) {
			spec.run(t, e, kind)
		})
	}
}

func TestAuthPrivilegeMatrixCatalogAndAuthDDL(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	if err := execCatalogErr(t, e.admin,
		"CREATE SCHEMA s1",
		"CREATE SCHEMA s2",
		"CREATE TABLE s2.parent (id INT64, ts TIMESTAMP, PRIMARY KEY (id))",
		"CREATE STREAM s2.ev2 (kind STRING)",
	); err != nil {
		t.Fatalf("setup catalog: %v", err)
	}
	noPriv := e.newRoleClient(t, "np")
	s1Create := e.newRoleClient(t, "cr", "GRANT CREATE ON SCHEMA s1 TO %s")
	s2Alter := e.newRoleClient(t, "al", "GRANT ALTER ON SCHEMA s2 TO %s")
	s1CreateAndS2Alter := e.newRoleClient(t, "ca",
		"GRANT CREATE ON SCHEMA s1 TO %s",
		"GRANT ALTER ON SCHEMA s2 TO %s",
	)
	s1CreateAndS2Select := e.newRoleClient(t, "cs",
		"GRANT CREATE ON SCHEMA s1 TO %s",
		"GRANT SELECT ON TABLE s2.parent TO %s",
	)
	s2AlterAndS2Select := e.newRoleClient(t, "as",
		"GRANT ALTER ON SCHEMA s2 TO %s",
		"GRANT SELECT ON TABLE s2.parent TO %s",
	)
	ttlAll := e.newRoleClient(t, "ttl_all",
		"GRANT CREATE ON SCHEMA s1 TO %s",
		"GRANT ALTER ON SCHEMA s2 TO %s",
		"GRANT SELECT ON TABLE s2.parent TO %s",
	)

	// Inline LINK requires CREATE on s1 + ALTER on target schema s2.
	linkDDL := "CREATE TABLE s1.child (id INT64, pid INT64, LINK p (pid) TO s2.parent, PRIMARY KEY (id))"
	assertPermDenied(t, "inline LINK drop ALTER on s2", execCatalogErr(t, s1Create, linkDDL))
	assertPermDenied(t, "inline LINK drop CREATE on s1", execCatalogErr(t, s2Alter, linkDDL))
	assertOK(t, "inline LINK CREATE+ALTER", execCatalogErr(t, s1CreateAndS2Alter, linkDDL))

	// TTL referencing LINK requires CREATE on s1 + ALTER on s2 + SELECT on s2.parent;
	// minimal grant set reaches UNIMPLEMENTED proving authorization passed.
	ttlLinkDDL := "CREATE TABLE s1.child_ttl (id INT64, pid INT64, LINK p (pid) TO s2.parent, PRIMARY KEY (id), TTL (p.ts))"
	assertPermDenied(t, "TTL LINK drop CREATE on s1", execCatalogErr(t, s2AlterAndS2Select, ttlLinkDDL))
	assertPermDenied(t, "TTL LINK drop ALTER on s2", execCatalogErr(t, s1CreateAndS2Select, ttlLinkDDL))
	assertPermDenied(t, "TTL LINK drop SELECT on s2.parent", execCatalogErr(t, s1CreateAndS2Alter, ttlLinkDDL))
	assertCode(t, "TTL LINK CREATE+ALTER+SELECT", execCatalogErr(t, ttlAll, ttlLinkDDL), connect.CodeUnimplemented)

	// Data-existence independence: DROP ... IF EXISTS missing fails PERMISSION_DENIED without DROP.
	for _, stmt := range []string{
		"DROP SCHEMA IF EXISTS s_missing",
		"DROP TYPE IF EXISTS s1.missing",
		"DROP TABLE IF EXISTS s1.missing",
		"DROP STREAM IF EXISTS s1.missing",
		"DROP QUEUE IF EXISTS s1.missing",
		"DROP CONSUMER IF EXISTS s1.missing",
		"DROP SCHEDULE IF EXISTS s1.missing",
	} {
		assertPermDenied(t, "noPriv "+stmt, execCatalogErr(t, noPriv, stmt))
	}
}

func TestAuthPrivilegeMatrixTableDMLAndLinks(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	if err := execCatalogErr(t, e.admin,
		"CREATE TABLE grand (id INT64, label STRING, PRIMARY KEY (id))",
		"CREATE TABLE parent (id INT64, gid INT64, INDEX (gid), LINK g (gid) TO grand ENFORCED, PRIMARY KEY (id))",
		"CREATE TABLE orders (id INT64, pid INT64, val INT64, seq INT64 AUTO_INCREMENT, INDEX (pid), LINK p (pid) TO parent ENFORCED, PRIMARY KEY (id))",
		"CREATE TABLE empty_t (id INT64, val INT64, PRIMARY KEY (id))",
	); err != nil {
		t.Fatalf("setup tables: %v", err)
	}
	e.admin.batch(t,
		sqlStep("INSERT INTO grand (id, label) VALUES (100, 'g100')"),
		sqlStep("INSERT INTO parent (id, gid) VALUES (10, 100)"),
		sqlStep("INSERT INTO orders (id, pid, val) VALUES (1, 10, 5)"),
	)

	insOnly := e.newRoleClient(t, "ins", "GRANT INSERT ON TABLE public.orders TO %s", "GRANT INSERT ON TABLE public.empty_t TO %s")
	insUpd := e.newRoleClient(t, "iu", "GRANT INSERT, UPDATE ON TABLE public.orders TO %s")
	insUpdSel := e.newRoleClient(t, "ius", "GRANT INSERT, UPDATE, SELECT ON TABLE public.orders TO %s")
	updOnly := e.newRoleClient(t, "upd", "GRANT UPDATE ON TABLE public.orders TO %s", "GRANT UPDATE ON TABLE public.empty_t TO %s")
	updSel := e.newRoleClient(t, "us", "GRANT UPDATE, SELECT ON TABLE public.orders TO %s", "GRANT UPDATE, SELECT ON TABLE public.empty_t TO %s")
	delOnly := e.newRoleClient(t, "del", "GRANT DELETE ON TABLE public.orders TO %s", "GRANT DELETE ON TABLE public.empty_t TO %s")
	delSel := e.newRoleClient(t, "ds", "GRANT DELETE, SELECT ON TABLE public.orders TO %s", "GRANT DELETE, SELECT ON TABLE public.empty_t TO %s")
	ordOnly := e.newRoleClient(t, "ord", "GRANT SELECT ON TABLE public.orders TO %s")
	ordParent := e.newRoleClient(t, "op", "GRANT SELECT ON TABLE public.orders TO %s", "GRANT SELECT ON TABLE public.parent TO %s")
	ordAll := e.newRoleClient(t, "oa", "GRANT SELECT ON TABLE public.orders TO %s", "GRANT SELECT ON TABLE public.parent TO %s", "GRANT SELECT ON TABLE public.grand TO %s")

	assertOK(t, "insOnly INSERT empty RETURNING", execTxErr(t, insOnly, "INSERT INTO empty_t (id, val) VALUES (1, 1) RETURNING id"))
	assertPermDenied(t, "insOnly upsert constant", execTxErr(t, insOnly, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 7) ON CONFLICT (id) DO UPDATE SET val = 7"))
	assertOK(t, "insUpd upsert constant", execTxErr(t, insUpd, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 7) ON CONFLICT (id) DO UPDATE SET val = 7"))
	assertOK(t, "insUpd upsert excluded", execTxErr(t, insUpd, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 8) ON CONFLICT (id) DO UPDATE SET val = excluded.val"))

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"upsert target SET", "INSERT INTO orders (id, pid, val) VALUES (2, 10, 8) ON CONFLICT (id) DO UPDATE SET val = orders.val + 1"},
		{"upsert target WHERE", "INSERT INTO orders (id, pid, val) VALUES (2, 10, 8) ON CONFLICT (id) DO UPDATE SET val = 9 WHERE orders.val > 0"},
		{"upsert RETURNING", "INSERT INTO orders (id, pid, val) VALUES (2, 10, 8) ON CONFLICT (id) DO UPDATE SET val = 9 RETURNING val"},
	} {
		assertPermDenied(t, "insUpd "+tc.name, execTxErr(t, insUpd, tc.sql))
		assertOK(t, "insUpdSel "+tc.name, execTxErr(t, insUpdSel, tc.sql))
	}

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"UPDATE WHERE empty", "UPDATE empty_t SET val = 2 WHERE id = 1"},
		{"UPDATE target expr", "UPDATE orders SET val = val + 1"},
		{"UPDATE RETURNING", "UPDATE orders SET val = 11 RETURNING val"},
	} {
		assertPermDenied(t, "updOnly "+tc.name, execTxErr(t, updOnly, tc.sql))
		assertOK(t, "updSel "+tc.name, execTxErr(t, updSel, tc.sql))
	}

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"DELETE WHERE empty", "DELETE FROM empty_t WHERE id = 1"},
		{"DELETE RETURNING", "DELETE FROM orders WHERE id = 999 RETURNING id"},
	} {
		assertPermDenied(t, "delOnly "+tc.name, execTxErr(t, delOnly, tc.sql))
		assertOK(t, "delSel "+tc.name, execTxErr(t, delSel, tc.sql))
	}

	// ENFORCED LINK PK-shortcut and multi-hop links require SELECT on every hop.
	assertPermDenied(t, "ordOnly PK-shortcut o.p.id", drainQueryErr(t, ordOnly, &osmiav1.QueryRequest{Sql: "SELECT o.p.id FROM orders AS o"}))
	assertOK(t, "ordParent PK-shortcut o.p.id", drainQueryErr(t, ordParent, &osmiav1.QueryRequest{Sql: "SELECT o.p.id FROM orders AS o"}))
	assertPermDenied(t, "ordParent multi-hop o.p.g.id", drainQueryErr(t, ordParent, &osmiav1.QueryRequest{Sql: "SELECT o.p.g.id FROM orders AS o"}))
	assertOK(t, "ordAll multi-hop o.p.g.id", drainQueryErr(t, ordAll, &osmiav1.QueryRequest{Sql: "SELECT o.p.g.id FROM orders AS o"}))
	assertOK(t, "ordAll projection o.p.(g.(id))", drainQueryErr(t, ordAll, &osmiav1.QueryRequest{Sql: "SELECT o.p.(g.(id)) FROM orders AS o"}))
}

func TestAuthPrivilegeMatrixStreamsConsumersSchedules(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	if err := execCatalogErr(t, e.admin,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE STREAM s (kind STRING, payload BYTES)",
		"CREATE QUEUE q (kind STRING, payload BYTES) WITH (ack_wait = '10 seconds', max_deliver = 3)",
		"CREATE CONSUMER c ON s WITH (ack_wait = '10 seconds', max_deliver = 3)",
		"CREATE SCHEDULE sc WITH (cron = '0 * * * *', ack_wait = '10 seconds', max_deliver = 3)",
		"CREATE STREAM ts (tn tk_string, kind STRING, payload BYTES) TENANT KEY (tn)",
	); err != nil {
		t.Fatalf("setup events: %v", err)
	}

	emitter := e.newRoleClient(t, "emit", "GRANT EMIT ON STREAM public.s TO %s", "GRANT EMIT ON QUEUE public.q TO %s")
	asyncEmit := e.newRoleClient(t, "async", "GRANT EMIT ASYNC ON STREAM public.ts TO %s", "GRANT ANY TENANT ON TENANT TYPE tk_string TO %s")
	consumer := e.newRoleClient(t, "cons", "GRANT CONSUME ON CONSUMER public.c TO %s", "GRANT CONSUME ON QUEUE public.q TO %s", "GRANT CONSUME ON SCHEDULE public.sc TO %s")
	dlqIns := e.newRoleClient(t, "dli", "GRANT INSERT ON CONSUMER public.c TO %s", "GRANT INSERT ON QUEUE public.q TO %s")
	dlqRed := e.newRoleClient(t, "dlr", "GRANT REDRIVE ON CONSUMER public.c TO %s", "GRANT REDRIVE ON QUEUE public.q TO %s", "GRANT REDRIVE ON SCHEDULE public.sc TO %s")
	dlqDel := e.newRoleClient(t, "dld", "GRANT DELETE ON CONSUMER public.c TO %s", "GRANT DELETE ON QUEUE public.q TO %s", "GRANT DELETE ON SCHEDULE public.sc TO %s")
	noPriv := e.newRoleClient(t, "np")

	// Queue EMIT denial and success.
	assertPermDenied(t, "consumer EMIT QUEUE", execTxErr(t, consumer, "EMIT INTO q (kind, payload) VALUES ('a', X'01')"))
	assertOK(t, "emitter EMIT QUEUE", execTxErr(t, emitter, "EMIT INTO q (kind, payload) VALUES ('a', X'01')"))

	// EMIT ASYNC.
	assertPermDenied(t, "emitter EMIT ASYNC", execTxErrTenant(t, emitter, tenantKey("t1"), "", "EMIT ASYNC INTO ts (tn, kind, payload) VALUES ('t2', 'x', X'01')"))
	assertOK(t, "asyncEmit EMIT ASYNC", execTxErrTenant(t, asyncEmit, tenantKey("t1"), "", "EMIT ASYNC INTO ts (tn, kind, payload) VALUES ('t2', 'x', X'01')"))

	// Unauthorized Consume sends zero frames.
	for _, target := range []string{"c", "q", "sc"} {
		assertConsumeDeniedZeroFrames(t, "emitter", emitter, target, connect.CodePermissionDenied)
	}

	// ACK, NAK, DEFER, TERM positive + denial on Consumer, Queue, and Schedule.
	for _, tgt := range []struct {
		name string
		seed func() string
	}{
		{"c", func() string {
			return buildDeliveryReceipt(t, e, "EMIT INTO s (kind, payload) VALUES ('k', X'01')", "c")
		}},
		{"q", func() string {
			return buildDeliveryReceipt(t, e, "EMIT INTO q (kind, payload) VALUES ('k', X'01')", "q")
		}},
		{"sc", func() string {
			return buildDeliveryReceipt(t, e, "TRIGGER SCHEDULE sc", "sc")
		}},
	} {
		for _, op := range []struct {
			label string
			fmt   string
		}{
			{"ACK", "ACK ON %s '%s'"},
			{"NAK", "NAK ON %s '%s'"},
			{"DEFER", "DEFER ON %s '%s' DELAY INTERVAL '1 second'"},
			{"TERM", "TERM ON %s '%s'"},
		} {
			rec := tgt.seed()
			sql := fmt.Sprintf(op.fmt, tgt.name, rec)
			assertPermDenied(t, "emitter "+op.label+" "+tgt.name, execTxErr(t, emitter, sql))
			assertOK(t, "consumer "+op.label+" "+tgt.name, execTxErr(t, consumer, sql))
		}
	}

	// DLQ INSERT (Consumer, Queue) and REDRIVE / DELETE (Consumer, Queue, Schedule).
	for _, target := range []string{"c", "q"} {
		assertPermDenied(t, "noPriv INSERT dead_letters("+target+")", execTxErr(t, noPriv, "INSERT INTO dead_letters("+target+") (kind, payload) VALUES ('d', X'01')"))
		assertOK(t, "dlqIns INSERT dead_letters("+target+")", execTxErr(t, dlqIns, "INSERT INTO dead_letters("+target+") (kind, payload) VALUES ('d', X'01')"))
	}
	for _, target := range []string{"c", "q", "sc"} {
		assertPermDenied(t, "dlqIns REDRIVE dead_letters("+target+")", execTxErr(t, dlqIns, "REDRIVE FROM dead_letters("+target+")"))
		assertOK(t, "dlqRed REDRIVE dead_letters("+target+")", execTxErr(t, dlqRed, "REDRIVE FROM dead_letters("+target+")"))
		assertPermDenied(t, "dlqRed DELETE dead_letters("+target+")", execTxErr(t, dlqRed, "DELETE FROM dead_letters("+target+")"))
		assertOK(t, "dlqDel DELETE dead_letters("+target+")", execTxErr(t, dlqDel, "DELETE FROM dead_letters("+target+")"))
	}
}

func TestAuthPrivilegeMatrixSystemViewsTN3(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	if err := execCatalogErr(t, e.admin, "CREATE TENANT TYPE tk_string AS STRING"); err != nil {
		t.Fatal(err)
	}
	emptyRole := e.newRoleClient(t, "empty")
	readAll := e.newRoleClient(t, "ra", "GRANT read_all TO %s")
	monitor := e.newRoleClient(t, "mon", "GRANT monitor TO %s")
	anyTenantOnly := e.newRoleClient(t, "at", "GRANT ANY TENANT ON TENANT TYPE tk_string TO %s")
	selectOnly := e.newRoleClient(t, "sel",
		"GRANT SELECT ON TABLE system.table_tenants TO %s",
		"GRANT SELECT ON TABLE system.stream_tenants TO %s",
		"GRANT SELECT ON TABLE system.queue_tenants TO %s",
		"GRANT SELECT ON TABLE system.consumer_tenants TO %s",
		"GRANT SELECT ON TABLE system.auto_increments TO %s",
		"GRANT SELECT ON TABLE system.jobs TO %s",
	)
	tenRole := e.newRoleClient(t, "ten",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO %s",
		"GRANT SELECT ON TABLE system.table_tenants TO %s",
		"GRANT SELECT ON TABLE system.stream_tenants TO %s",
		"GRANT SELECT ON TABLE system.queue_tenants TO %s",
		"GRANT SELECT ON TABLE system.consumer_tenants TO %s",
		"GRANT SELECT ON TABLE system.auto_increments TO %s",
		"GRANT SELECT ON TABLE system.jobs TO %s",
	)

	allViews := systemviews.All()
	builtCount := 0
	for _, v := range allViews {
		spec := authMatrixViews.Get(v)
		if spec.built {
			builtCount++
		}
		name := v.String()
		t.Run(v.Name(), func(t *testing.T) {
			if !spec.built {
				sql := "SELECT * FROM " + name
				if spec.mode3 && !spec.mode2 {
					sql = "CROSS TENANT " + sql
				}
				assertPermDenied(t, "empty "+sql, drainQueryErr(t, emptyRole, &osmiav1.QueryRequest{Sql: sql}))
				assertCode(t, "admin unbuilt "+sql, drainQueryErr(t, e.admin, &osmiav1.QueryRequest{Sql: sql}), connect.CodeUnimplemented)
				return
			}
			if spec.mode2 {
				req := &osmiav1.QueryRequest{Sql: "SELECT * FROM " + name}
				assertPermDenied(t, "empty mode2 "+name, drainQueryErr(t, emptyRole, req))
				assertOK(t, "admin mode2 "+name, drainQueryErr(t, e.admin, req))
				switch spec.category {
				case "1A":
					assertOK(t, "read_all mode2 "+name, drainQueryErr(t, readAll, req))
				case "1B", "2", "4":
					assertPermDenied(t, "read_all mode2 "+name, drainQueryErr(t, readAll, req))
					assertOK(t, "monitor mode2 "+name, drainQueryErr(t, monitor, req))
				}
			}
			if spec.mode1 {
				req := &osmiav1.QueryRequest{Tenant: tenantKey("sv-t1"), Sql: "SELECT * FROM " + name}
				assertPermDenied(t, "anyTenantOnly mode1 "+name, drainQueryErr(t, anyTenantOnly, req))
				assertPermDenied(t, "selectOnly mode1 "+name, drainQueryErr(t, selectOnly, req))
				assertOK(t, "tenRole mode1 "+name, drainQueryErr(t, tenRole, req))
			}
			if spec.mode3 {
				req := &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM " + name}
				assertPermDenied(t, "empty mode3 "+name, drainQueryErr(t, emptyRole, req))
				assertPermDenied(t, "read_all mode3 "+name, drainQueryErr(t, readAll, req))
				assertOK(t, "monitor mode3 "+name, drainQueryErr(t, monitor, req))
				assertOK(t, "admin mode3 "+name, drainQueryErr(t, e.admin, req))
			}
		})
	}
	if builtCount != 35 {
		t.Errorf("authMatrixViews reports %d built views, want 35", builtCount)
	}
}

func TestAuthPrivilegeMatrixRPCsJobsAndReplayConfidentiality(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	adminMatrix := newAuthMatrixClient(t, e.s, e.adminTok)
	if err := execCatalogErr(t, e.admin,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE SCHEMA s1",
		"CREATE TABLE s1.secret_tbl (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
		"CREATE SCHEMA s2",
		"CREATE TABLE s2.other_tbl (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
		"CREATE STREAM s1.ep_s (kind STRING)",
		"CREATE CONSUMER s1.ep_c ON s1.ep_s",
	); err != nil {
		t.Fatal(err)
	}
	app := createRoleMatrixClient(t, e.s, e.admin, "r_app", "t_app",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_app",
		"GRANT SELECT, INSERT, JOB ON TABLE s1.secret_tbl TO r_app",
	)
	other := createRoleMatrixClient(t, e.s, e.admin, "r_other", "t_other",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_other",
	)
	otherWithS2 := createRoleMatrixClient(t, e.s, e.admin, "r_other_s2", "t_other_s2",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_other_s2",
		"GRANT INSERT ON TABLE s2.other_tbl TO r_other_s2",
	)
	monitor := createRoleMatrixClient(t, e.s, e.admin, "r_mon", "t_mon", "GRANT monitor TO r_mon")
	unauth := newAuthMatrixClient(t, e.s, "")

	for _, ep := range authMatrixEndpointCases {
		t.Run("endpoint_"+ep.name, func(t *testing.T) {
			ep.run(t, e, app, other, monitor, unauth, adminMatrix)
		})
	}

	// Seed recorded keys for 2x2 confidentiality matrix.
	const (
		seedKey    = "k-conf-batch"
		seedSQL    = "INSERT INTO s1.secret_tbl (id) VALUES (1)"
		mutSeedSQL = "INSERT INTO s1.secret_tbl (id) VALUES (999)"
		catKey     = "k-conf-cat"
		catSeedSQL = "CREATE TABLE s1.cat_secret (id INT64, PRIMARY KEY (id))"
		catMutSQL  = "CREATE TABLE s1.cat_secret (id INT64, extra STRING, PRIMARY KEY (id))"
		txKey      = "k-conf-tx"
		txSeedSQL  = "INSERT INTO s1.secret_tbl (id) VALUES (2)"
		txMutSQL   = "INSERT INTO s1.secret_tbl (id) VALUES (888)"
	)
	if out := app.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: seedKey,
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep(seedSQL)},
	}); out.code != 0 {
		t.Fatalf("seed ExecuteTx: %s", out)
	}
	assertIdentical2x2 := func(label string, probe func(key, sql string) outcome, sameSQL, mutatedSQL, key string, forbidden []string) {
		t.Helper()
		cells := []struct {
			name string
			out  outcome
		}{
			{"key+same", probe(key, sameSQL)},
			{"key+mutated", probe(key, mutatedSQL)},
			{"nokey+same", probe("", sameSQL)},
			{"nokey+mutated", probe("", mutatedSQL)},
		}
		base := cells[0].out
		for _, cell := range cells {
			if cell.out.code != connect.CodePermissionDenied {
				t.Errorf("%s [%s] code = %s, want PermissionDenied (%s)", label, cell.name, cell.out.code, cell.out)
			}
			if cell.out.code != base.code || cell.out.reason != base.reason || cell.out.message != base.message || !maps.Equal(cell.out.metadata, base.metadata) {
				t.Errorf("%s [%s] = (code=%s reason=%q msg=%q meta=%v), want identical to [key+same] (code=%s reason=%q msg=%q meta=%v)",
					label, cell.name, cell.out.code, cell.out.reason, cell.out.message, cell.out.metadata, base.code, base.reason, base.message, base.metadata)
			}
			if cell.out.reason == "IDEMPOTENCY_KEY_REUSED" {
				t.Errorf("%s [%s] leaked IDEMPOTENCY_KEY_REUSED", label, cell.name)
			}
			for _, bad := range forbidden {
				if strings.Contains(cell.out.message, bad) || strings.Contains(cell.out.response, bad) {
					t.Errorf("%s [%s] leaked %q", label, cell.name, bad)
				}
			}
		}
	}
	assertIdentical2x2("ExecuteTx unauthorized", func(k, sql string) outcome {
		req := &osmiav1.ExecuteTxRequest{
			Tenant:         tenantKey("t1"),
			IdempotencyKey: k,
			Steps:          []*osmiav1.SqlStep{sqlStep(sql)},
		}
		if k != "" {
			req.IdempotencyTtl = durationpb.New(time.Hour)
		}
		return other.executeTx(t, req)
	}, seedSQL, mutSeedSQL, seedKey, []string{seedKey})
	if out := otherWithS2.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: seedKey,
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO s2.other_tbl (id) VALUES (5)")},
	}); out.code != connect.CodePermissionDenied || out.reason == "IDEMPOTENCY_KEY_REUSED" || strings.Contains(out.message, "secret_tbl") || strings.Contains(out.message, seedKey) {
		t.Errorf("authorized distinct-table probe = %s, want generic PermissionDenied without leakage", out)
	}

	// StartJob 2x2 idempotency confidentiality matrix.
	const (
		jobKey     = "k-conf-job"
		jobSeedSQL = "START JOB ALTER TABLE s1.job_conf_t ADD INDEX (k)"
		jobMutSQL  = "START JOB ALTER TABLE s1.job_conf_t ADD INDEX (v)"
	)
	if err := execCatalogErr(t, e.admin,
		"CREATE TABLE s1.job_conf_t (id INT64, k INT64, v INT64, PRIMARY KEY (id))",
		"CREATE TABLE s2.job_other_t (id INT64, k INT64, PRIMARY KEY (id))",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := e.admin.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		IdempotencyKey: jobKey,
		IdempotencyTtl: durationpb.New(time.Hour),
		Sql:            jobSeedSQL,
	}); err != nil {
		t.Fatalf("seed StartJob: %v", err)
	}
	assertIdentical2x2("StartJob unauthorized", func(k, sql string) outcome {
		req := &osmiav1.StartJobRequest{
			IdempotencyKey: k,
			Sql:            sql,
		}
		if k != "" {
			req.IdempotencyTtl = durationpb.New(time.Hour)
		}
		res, err := other.db.StartJob(t.Context(), req)
		return outcomeOf(t, "StartJob", res, err)
	}, jobSeedSQL, jobMutSQL, jobKey, []string{jobKey})
	jobOtherS2 := createRoleMatrixClient(t, e.s, e.admin, "r_job_s2", "t_job_s2",
		"GRANT ALTER ON SCHEMA s2 TO r_job_s2",
	)
	probeRes, probeErr := jobOtherS2.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		IdempotencyKey: jobKey,
		IdempotencyTtl: durationpb.New(time.Hour),
		Sql:            "START JOB ALTER TABLE s2.job_other_t ADD INDEX (k)",
	})
	if out := outcomeOf(t, "StartJob", probeRes, probeErr); out.code != connect.CodePermissionDenied || out.reason == "IDEMPOTENCY_KEY_REUSED" || strings.Contains(out.message, "job_conf_t") || strings.Contains(out.message, jobKey) {
		t.Errorf("StartJob authorized distinct-schema probe = %s, want PermissionDenied without leakage", out)
	}

	// ExecuteCatalogTx 2x2 using actual seeded SQL so v.sameRequest is true.
	if _, err := e.admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: catKey,
		IdempotencyTtl: durationpb.New(time.Hour),
		Statements:     []*osmiav1.SqlStep{sqlStep(catSeedSQL)},
	}); err != nil {
		t.Fatal(err)
	}
	assertIdentical2x2("ExecuteCatalogTx unauthorized", func(k, sql string) outcome {
		req := &osmiav1.ExecuteCatalogTxRequest{
			IdempotencyKey: k,
			Statements:     []*osmiav1.SqlStep{sqlStep(sql)},
		}
		if k != "" {
			req.IdempotencyTtl = durationpb.New(time.Hour)
		}
		res, err := other.db.ExecuteCatalogTx(t.Context(), req)
		return outcomeOf(t, "ExecuteCatalogTx", res, err)
	}, catSeedSQL, catMutSQL, catKey, []string{catKey})

	// Transaction 2x2 after REVOKE INSERT: compare BeginTx cells with mutated
	// BeginTx fields (ReadOnly and FenceToken) and Execute cells without key.
	txSeed := app.begin(t, &osmiav1.BeginTx{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: txKey,
		IdempotencyTtl: durationpb.New(time.Hour),
	})
	if out, _ := txSeed.call(t, "Execute", executeMessage(sqlStep(txSeedSQL))); out.code != 0 {
		t.Fatalf("seed interactive tx: %s", out)
	}
	if out, _ := txSeed.call(t, "Commit", commitMessage); out.code != 0 {
		t.Fatalf("commit interactive tx: %s", out)
	}
	if err := execCatalogErr(t, e.admin, "REVOKE INSERT ON TABLE s1.secret_tbl FROM r_app"); err != nil {
		t.Fatal(err)
	}
	txBeginCells := []struct {
		name string
		req  *osmiav1.BeginTx
	}{
		{"key+same", &osmiav1.BeginTx{Tenant: tenantKey("t1"), IdempotencyKey: txKey, IdempotencyTtl: durationpb.New(time.Hour)}},
		{"key+mutated_fp", &osmiav1.BeginTx{Tenant: tenantKey("t1"), IdempotencyKey: txKey, IdempotencyTtl: durationpb.New(time.Hour), IdempotencyFingerprint: []byte("mutated-fp")}},
		{"key+mutated_ttl", &osmiav1.BeginTx{Tenant: tenantKey("t1"), IdempotencyKey: txKey, IdempotencyTtl: durationpb.New(2 * time.Hour)}},
	}
	var baseBegin outcome
	for i, cell := range txBeginCells {
		st := app.transaction(t)
		out, _ := st.call(t, "BeginTx", beginMessage(cell.req))
		if i == 0 {
			baseBegin = out
		}
		if out.code != connect.CodePermissionDenied {
			t.Errorf("Transaction BeginTx [%s] code = %s, want PermissionDenied (%s)", cell.name, out.code, out)
		}
		if out.code != baseBegin.code || out.reason != baseBegin.reason || out.message != baseBegin.message || !maps.Equal(out.metadata, baseBegin.metadata) {
			t.Errorf("Transaction BeginTx [%s] = (code=%s reason=%q msg=%q meta=%v), want identical to [key+same] (code=%s reason=%q msg=%q meta=%v)",
				cell.name, out.code, out.reason, out.message, out.metadata, baseBegin.code, baseBegin.reason, baseBegin.message, baseBegin.metadata)
		}
		if out.reason == "IDEMPOTENCY_KEY_REUSED" || strings.Contains(out.message, txKey) || strings.Contains(out.response, txKey) {
			t.Errorf("Transaction BeginTx [%s] leaked key/reuse info: %s", cell.name, out)
		}
	}
	txNoKeySame, _ := app.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("t1")}).call(t, "Execute", executeMessage(sqlStep(txSeedSQL)))
	txNoKeyMut, _ := app.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("t1")}).call(t, "Execute", executeMessage(sqlStep(txMutSQL)))
	for _, cell := range []struct {
		name string
		out  outcome
	}{
		{"nokey+same", txNoKeySame},
		{"nokey+mutated", txNoKeyMut},
	} {
		if cell.out.code != connect.CodePermissionDenied || cell.out.reason != txNoKeySame.reason || cell.out.message != txNoKeySame.message || !maps.Equal(cell.out.metadata, txNoKeySame.metadata) {
			t.Errorf("Transaction Execute [%s] = (code=%s reason=%q msg=%q meta=%v), want identical PermissionDenied",
				cell.name, cell.out.code, cell.out.reason, cell.out.message, cell.out.metadata)
		}
		if cell.out.reason == "IDEMPOTENCY_KEY_REUSED" || strings.Contains(cell.out.message, txKey) {
			t.Errorf("Transaction Execute [%s] leaked key/reuse info: %s", cell.name, cell.out)
		}
	}
}

func TestAuthPrivilegeMatrixCombined9StagePrecedence(t *testing.T) {
	parallel(t)
	s, admin, adminTok, control := startAuthMatrixServer(t, true)
	if err := execCatalogErr(t, admin,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE TABLE t (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
		"CREATE STREAM st (tn tk_string, kind STRING) TENANT KEY (tn)",
		"CREATE CONSUMER c ON st",
		"CREATE TABLE drop_me (id INT64, PRIMARY KEY (id))",
	); err != nil {
		t.Fatal(err)
	}
	app := createRoleWithToken(t, s, admin, "r_prec_app", "t_prec_app",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_prec_app",
		"GRANT SELECT, INSERT ON TABLE public.t TO r_prec_app",
	)
	noPriv := createRoleWithToken(t, s, admin, "r_prec_none", "t_prec_none")
	unauth := newBearerClient(t, s, "")

	// Fence tenant f1 and activate DISK_FULL simultaneously.
	ft := fenceToken("f1")
	admin.fenceOf(t, "FENCE TENANT", "f1", ft, sqlStep("FENCE TENANT"))
	stopBytes := diskStopBytesWithBearer(t, s, adminTok)
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))
	defer control(`{"op":"space","name":"disk_space","mode":"clear"}`)

	// Stage 1-2: UNAUTHENTICATED beats PERMISSION_DENIED, TENANT_FENCED, and DISK_FULL across all 8 RPCs.
	if out := unauth.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("f1"), Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")}}); out.code != connect.CodeUnauthenticated {
		t.Errorf("unauth ExecuteTx = %s, want Unauthenticated", out)
	}
	_, err := unauth.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CREATE TABLE nope (id INT64, PRIMARY KEY (id))")}})
	assertCode(t, "unauth ExecuteCatalogTx", err, connect.CodeUnauthenticated)
	if out, _ := unauth.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tenant: tenantKey("f1")})); out.code != connect.CodeUnauthenticated {
		t.Errorf("unauth Transaction = %s, want Unauthenticated", out)
	}
	_, err = unauth.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER c"})
	assertCode(t, "unauth Control", err, connect.CodeUnauthenticated)
	assertConsumeDeniedZeroFrames(t, "unauth", unauth, "c", connect.CodeUnauthenticated)
	_, err = unauth.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: tenantKey("f1"), Receipt: "bad", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}})
	assertCode(t, "unauth Extend", err, connect.CodeUnauthenticated)
	_, err = unauth.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tenantKey("f1"), Sql: "START JOB INSERT INTO t (id) VALUES (1)"})
	assertCode(t, "unauth StartJob", err, connect.CodeUnauthenticated)
	_, err = unauth.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB 'j'"})
	assertCode(t, "unauth ControlJob", err, connect.CodeUnauthenticated)

	// Stage 3-5: PERMISSION_DENIED beats TENANT_FENCED and DISK_FULL across RPCs (including Transaction).
	if out := noPriv.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("f1"), Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")}}); out.code != connect.CodePermissionDenied {
		t.Errorf("noPriv ExecuteTx fenced+diskfull = %s, want PermissionDenied", out)
	}
	_, err = noPriv.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CREATE TABLE nope (id INT64, PRIMARY KEY (id))")}})
	assertCode(t, "noPriv ExecuteCatalogTx diskfull", err, connect.CodePermissionDenied)
	if out, _ := noPriv.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tenant: tenantKey("f1")})); out.code != connect.CodePermissionDenied {
		t.Errorf("noPriv Transaction fenced+diskfull = %s, want PermissionDenied", out)
	}
	_, err = noPriv.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME CONSUMER c"})
	assertCode(t, "noPriv Control diskfull", err, connect.CodePermissionDenied)
	assertConsumeDeniedZeroFrames(t, "noPriv", noPriv, "c", connect.CodePermissionDenied)
	_, err = noPriv.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: tenantKey("f1"), Receipt: "bad", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}})
	assertCode(t, "noPriv Extend diskfull", err, connect.CodePermissionDenied)
	_, err = noPriv.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tenantKey("f1"), Sql: "START JOB INSERT INTO t (id) VALUES (1)"})
	assertCode(t, "noPriv StartJob fenced+diskfull", err, connect.CodePermissionDenied)
	_, err = noPriv.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'"})
	assertCode(t, "noPriv ControlJob diskfull", err, connect.CodeNotFound)

	// Stage 6-7: Authorized caller on fenced tenant under DISK_FULL gets TENANT_FENCED before DISK_FULL.
	if out := app.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("f1"), Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")}}); out.reason != "TENANT_FENCED" {
		t.Errorf("app ExecuteTx fenced+diskfull = %s, want TENANT_FENCED", out)
	}
	txFenced := app.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("f1")})
	if out, _ := txFenced.call(t, "Execute", executeMessage(sqlStep("INSERT INTO t (id) VALUES (1)"))); out.reason != "TENANT_FENCED" {
		t.Errorf("app Transaction fenced+diskfull = %s, want TENANT_FENCED", out)
	}

	// Stage 8+: Authorized caller on unfenced tenant under DISK_FULL gets DISK_FULL ahead of StepParams / Assert CountBound.
	if out := app.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant: tenantKey("ok1"),
		Steps: []*osmiav1.SqlStep{
			sqlStep("SELECT id FROM t WHERE id = 1"),
			{
				Sql:        "INSERT INTO t (id) VALUES ($x)",
				StepParams: map[string]*osmiav1.StepRef{"x": refCol(0, "no_such_col")},
			},
		},
	}); out.reason != "DISK_FULL" {
		t.Errorf("app ExecuteTx bad StepParams under DISK_FULL = %s, want DISK_FULL", out)
	}
	badAssertStep := &osmiav1.SqlStep{
		Sql: "INSERT INTO t (id) VALUES (16)",
		Assert: &osmiav1.Assertion{
			Changed: &osmiav1.CountBound{
				Op:     osmiav1.BoundOp_BOUND_OP_EQ,
				Target: &osmiav1.CountBound_Param{Param: "missing_param"},
			},
		},
	}
	if out := app.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant: tenantKey("ok1"),
		Steps:  []*osmiav1.SqlStep{badAssertStep},
	}); out.reason != "DISK_FULL" {
		t.Errorf("app ExecuteTx bad Assert CountBound under DISK_FULL = %s, want DISK_FULL", out)
	}
	txAssert := app.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("ok1")})
	if out, _ := txAssert.call(t, "Execute", executeMessage(badAssertStep)); out.reason != "DISK_FULL" {
		t.Errorf("app Transaction bad Assert CountBound under DISK_FULL = %s, want DISK_FULL", out)
	}
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CREATE TABLE nope2 (id INT64, PRIMARY KEY (id))")}}); connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Errorf("admin ExecuteCatalogTx diskfull = %v, want ResourceExhausted", err)
	}
	// Exempt reclaim succeeds for authorized admin under DISK_FULL, while RESUME CONSUMER fails with DISK_FULL.
	assertOK(t, "admin DROP TABLE under DISK_FULL", execCatalogErr(t, admin, "DROP TABLE drop_me"))
	_, pErr := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER c"})
	assertOK(t, "admin PAUSE CONSUMER under DISK_FULL", pErr)
	_, rErr := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME CONSUMER c"})
	if out := outcomeOf(t, "Control RESUME CONSUMER", (*osmiav1.ControlResponse)(nil), rErr); out.reason != "DISK_FULL" {
		t.Errorf("admin Control RESUME CONSUMER under DISK_FULL = %s, want DISK_FULL", out)
	}
}
