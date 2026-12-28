package queryprocessor

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type matrixOutcome struct {
	ID        string
	Group     string
	Outcome   string
	Code      string
	Reason    string
	StepIndex string
	Metadata  map[string]string
	Message   string
}

func classifyMatrixCall(id, group string, replayed bool, err error) matrixOutcome {
	out := matrixOutcome{ID: id, Group: group}
	if err == nil {
		if replayed {
			out.Outcome = "REPLAY"
		} else {
			out.Outcome = "OK"
		}
		return out
	}
	out.Outcome = "ERR"
	if de, ok := errors.AsType[*dberr.Error](err); ok {
		r := de.Reason()
		out.Code = r.Code().String()
		out.Reason = r.Reason()
		out.Message = de.Error()
		if si, hasSI := de.Value(reasons.MetadataStepIndex); hasSI {
			out.StepIndex = si
		}
		meta := make(map[string]string)
		for _, f := range []reasons.MetadataField{
			reasons.MetadataStepIndex,
			reasons.MetadataJobId,
			reasons.MetadataFenceId,
			reasons.MetadataTenantType,
			reasons.MetadataTenant,
			reasons.MetadataObjectType,
			reasons.MetadataObjectName,
			reasons.MetadataLimit,
		} {
			if v, ok := de.Value(f); ok {
				meta[f.Name()] = v
			}
		}
		if len(meta) > 0 {
			out.Metadata = meta
		}
		return out
	}
	if _, ok := errors.AsType[*auth.AuthFailureError](err); ok {
		out.Code = reasons.Unauthenticated.Code().String()
		out.Reason = reasons.Unauthenticated.Reason()
		out.Message = err.Error()
		return out
	}
	out.Code = "NON_DBERR"
	out.Reason = err.Error()
	out.Message = err.Error()
	return out
}

func stableMatrixOutcome(o matrixOutcome) matrixOutcome {
	cp := o
	if len(o.Metadata) > 0 {
		cp.Metadata = maps.Clone(o.Metadata)
		// Normalize ephemeral generated IDs while preserving presence vs absence.
		for _, k := range []string{"fenceId", "jobId", "tenant"} {
			if v, ok := cp.Metadata[k]; ok && v != "" {
				if k == "fenceId" || k == "jobId" {
					cp.Metadata[k] = "<present>"
				} else {
					cp.Metadata[k] = "<tenant>"
				}
			}
		}
	}
	return cp
}

type matrixTenantFixture struct {
	l          *Processor
	clk        *clock.Virtual
	recorderLP auth.LivePrincipal
	otherLP    auth.LivePrincipal
	readerLP   auth.LivePrincipal
	ta         fencetoken.Digest
	tb         fencetoken.Digest
	seq        int
}

func newMatrixTenantFixture(t *testing.T) *matrixTenantFixture {
	t.Helper()
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE tk_string AS STRING"),
		step("CREATE TABLE r (tn tk_string, k INT64, v Nullable(INT64), PRIMARY KEY (k)) TENANT KEY (tn)"),
		step("CREATE TABLE other_tbl (tn tk_string, id INT64, v Nullable(INT64), PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE secret (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE ROLE recorder"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO recorder"),
		step("GRANT FENCE ON TENANT TYPE tk_string TO recorder"),
		step("GRANT PURGE ON TENANT TYPE tk_string TO recorder"),
		step("GRANT SELECT, INSERT, UPDATE, DELETE, JOB ON TABLE public.r TO recorder"),
		step("CREATE ROLE other"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO other"),
		step("GRANT FENCE ON TENANT TYPE tk_string TO other"),
		step("GRANT SELECT, INSERT, UPDATE, DELETE, JOB ON TABLE public.other_tbl TO other"),
		step("CREATE ROLE reader"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO reader"),
		step("GRANT SELECT ON TABLE public.r TO reader"),
	)
	_, recLP := mintNamedToken(t, l, "recorder", "tok_rec", 11)
	_, othLP := mintNamedToken(t, l, "other", "tok_oth", 12)
	_, rdrLP := mintNamedToken(t, l, "reader", "tok_rdr", 13)
	return &matrixTenantFixture{
		l:          l,
		clk:        clk,
		recorderLP: recLP,
		otherLP:    othLP,
		readerLP:   rdrLP,
		ta:         testFenceToken(t, 1),
		tb:         testFenceToken(t, 2),
	}
}

func (f *matrixTenantFixture) nextTenant(t *testing.T, prefix string) tenant.Key {
	t.Helper()
	f.seq++
	tn, err := tkString(f.l, fmt.Sprintf("%s-%04d", prefix, f.seq))
	if err != nil {
		t.Fatal(err)
	}
	return tn
}

func (f *matrixTenantFixture) dataCap(t *testing.T, caller string, tn tenant.Key) auth.DataTxCap {
	t.Helper()
	switch caller {
	case "recorder":
		c, err := auth.AuthorizeDataTx(f.recorderLP, tn)
		if err != nil {
			t.Fatal(err)
		}
		return c
	case "other":
		c, err := auth.AuthorizeDataTx(f.otherLP, tn)
		if err != nil {
			t.Fatal(err)
		}
		return c
	case "loopback":
		return internalcap.MintLoopbackDataTx()
	default:
		t.Fatalf("unknown caller %q", caller)
		return auth.DataTxCap{}
	}
}

func (f *matrixTenantFixture) jobCap(t *testing.T, caller string, tn tenant.Key) auth.JobCap {
	t.Helper()
	switch caller {
	case "recorder":
		c, err := auth.AuthorizeJob(f.recorderLP, tn)
		if err != nil {
			t.Fatal(err)
		}
		return c
	case "other":
		c, err := auth.AuthorizeJob(f.otherLP, tn)
		if err != nil {
			t.Fatal(err)
		}
		return c
	case "loopback":
		return internalcap.MintLoopbackJob()
	default:
		t.Fatalf("unknown caller %q", caller)
		return auth.JobCap{}
	}
}

func (f *matrixTenantFixture) tokenOf(t *testing.T, tok string) fencetoken.Digest {
	t.Helper()
	switch tok {
	case "none":
		return fencetoken.Digest{}
	case "ta":
		return f.ta
	case "tb":
		return f.tb
	default:
		t.Fatalf("unknown token %q", tok)
		return fencetoken.Digest{}
	}
}

func mustKillJob(t *testing.T, l *Processor, tn tenant.Key, fence fencetoken.Digest, jobID string) {
	t.Helper()
	if jobID == "" {
		return
	}
	idVal := types.UUIDValue(uuid.MustParse(jobID))
	if _, err := l.ControlJob(t.Context(), tn, fence, "KILL JOB $id", ParamMap{
		"id": {State: bind.ParamValue, Value: idVal},
	}, internalcap.MintLoopbackJob()); err != nil {
		t.Fatalf("kill seeded job %s: %v", jobID, err)
	}
}

func (f *matrixTenantFixture) killJob(t *testing.T, tn tenant.Key, fence fencetoken.Digest, jobID string) {
	t.Helper()
	mustKillJob(t, f.l, tn, fence, jobID)
}

func (f *matrixTenantFixture) setupFence(t *testing.T, tn tenant.Key, fenceState string) {
	t.Helper()
	if fenceState == "fenced_ta" {
		if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
			Tenant: tn,
			Steps:  []Step{step("FENCE TENANT")},
			Fence:  f.ta,
			Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
		}); err != nil {
			t.Fatalf("fence %v: %v", tn, err)
		}
	}
}

func (f *matrixTenantFixture) seedTenantRecord(t *testing.T, entry string, tn tenant.Key, keyName, recState string, ttl time.Duration, hash [sha256.Size]byte) {
	t.Helper()
	if recState == "keyless" || recState == "fresh" {
		return
	}
	var seedFence fencetoken.Digest
	needFenceSeed := strings.HasSuffix(recState, "_ta")
	if needFenceSeed {
		seedFence = f.ta
		f.setupFence(t, tn, "fenced_ta")
	}
	switch entry {
	case "execTx":
		steps := []Step{step("INSERT INTO r (k) VALUES (1)")}
		if needFenceSeed {
			steps = []Step{step("FENCE TENANT"), step("INSERT INTO r (k) VALUES (1)")}
		}
		var out string
		if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
			Tenant: tn,
			Steps:  steps,
			Fence:  seedFence,
			Key:    startJobKey(keyName, ttl, hash[0], &out),
			Auth:   DataBatch(f.dataCap(t, "recorder", tn)),
		}); err != nil {
			t.Fatalf("seed execTx %s: %v", recState, err)
		}
	case "startJobDML":
		var stored string
		res, _, err := f.l.StartJob(t.Context(), StartJobRequest{
			Tenant:    tn,
			Fence:     seedFence,
			SQL:       "START JOB UPDATE r SET v = 2 WHERE k = 999",
			Key:       startJobKey(keyName, ttl, hash[0], &stored),
			Cap:       f.jobCap(t, "recorder", tn),
			SetResult: func(jid string) { stored = jid },
		}, nil)
		if err != nil {
			t.Fatalf("seed startJobDML %s: %v", recState, err)
		}
		f.killJob(t, tn, seedFence, res.JobID)
	case "interactive":
		err := f.l.Transaction(t.Context(), Begin{
			Tenant: tn,
			Fence:  seedFence,
			Cap:    f.dataCap(t, "recorder", tn),
			Key: &InteractiveKey{
				Key:      keyName,
				TTL:      ttl,
				Hash:     hash,
				Response: func() ([]byte, error) { return []byte("itx-first"), nil },
				Replay:   func([]byte, logentry.LSN) error { return nil },
			},
		}, func(it *Interactive) (End, error) {
			if _, serr := it.Execute(step("INSERT INTO r (k) VALUES (1)")); serr != nil {
				return Rollback, serr
			}
			return Commit, nil
		})
		if err != nil {
			t.Fatalf("seed interactive %s: %v", recState, err)
		}
	}
	if needFenceSeed {
		if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
			Tenant: tn,
			Steps:  []Step{step("UNFENCE TENANT")},
			Fence:  f.ta,
			Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
		}); err != nil {
			t.Fatalf("unfence after seed %s: %v", recState, err)
		}
	}
}

func collectAdmissionMatrix(t *testing.T) []matrixOutcome {
	t.Helper()
	var rows []matrixOutcome
	rows = append(rows, collectTenantMatrix(t)...)
	rows = append(rows, collectCatalogMatrix(t)...)
	rows = append(rows, collectMetaCollisionMatrix(t)...)
	rows = append(rows, collectTargetedMatrix(t)...)
	rows = append(rows, collectQueryOnlyMatrix(t)...)
	rows = append(rows, collectOnlineDDLMatrix(t)...)
	rows = append(rows, collectAdmitDeniedMatrix(t)...)
	return rows
}

func collectTenantMatrix(t *testing.T) []matrixOutcome {
	t.Helper()
	live := newMatrixTenantFixture(t)
	exp := newMatrixTenantFixture(t)

	fenceTokens := []struct {
		name  string
		fence string
		tok   string
	}{
		{"unfenced/none", "unfenced", "none"},
		{"unfenced/ta", "unfenced", "ta"},
		{"fenced_ta/none", "fenced_ta", "none"},
		{"fenced_ta/ta", "fenced_ta", "ta"},
		{"fenced_ta/tb", "fenced_ta", "tb"},
	}
	recStates := []string{
		"keyless",
		"fresh",
		"expired",
		"same_unfenced",
		"same_ta",
		"diff_unfenced",
		"diff_ta",
	}
	callers := []string{"recorder", "other", "loopback"}

	execStmts := []struct {
		name  string
		steps []Step
	}{
		{"ok_r", []Step{step("INSERT INTO r (k) VALUES (1)")}},
		{"ok_other", []Step{step("INSERT INTO other_tbl (id) VALUES (1)")}},
		{"bind_missing", []Step{step("DELETE FROM missing WHERE id = 1")}},
		{"fence_replace_null", []Step{step("FENCE TENANT REPLACE NULL"), step("DELETE FROM missing WHERE id = 1")}},
		{"unfence_plain", []Step{step("UNFENCE TENANT")}},
		{"unfence_force", []Step{step("UNFENCE TENANT FORCE")}},
		{"missing_then_unfence", []Step{step("DELETE FROM missing WHERE id = 1"), step("UNFENCE TENANT")}},
		{"missing_then_unfence_force", []Step{step("DELETE FROM missing WHERE id = 1"), step("UNFENCE TENANT FORCE")}},
		{"fence_plain_then_r", []Step{step("FENCE TENANT"), step("INSERT INTO r (k) VALUES (1)")}},
		{"fence_force_then_r", []Step{step("FENCE TENANT FORCE"), step("INSERT INTO r (k) VALUES (1)")}},
	}
	jobStmts := []struct {
		name string
		sql  string
	}{
		{"ok_r", "START JOB UPDATE r SET v = 2 WHERE k = 999"},
		{"ok_other", "START JOB UPDATE other_tbl SET v = 2 WHERE id = 999"},
		{"bind_missing", "START JOB DELETE FROM missing WHERE id = 1"},
	}
	itxStmts := []struct {
		name  string
		steps []Step
		end   End
	}{
		{"zero_commit", nil, Commit},
		{"ok_r", []Step{step("INSERT INTO r (k) VALUES (1)")}, Commit},
		{"ok_other", []Step{step("INSERT INTO other_tbl (id) VALUES (1)")}, Commit},
		{"bind_missing", []Step{step("DELETE FROM missing WHERE id = 1")}, Rollback},
		{"fence_plain_then_r", []Step{step("FENCE TENANT"), step("INSERT INTO r (k) VALUES (1)")}, Commit},
		{"fence_force_then_r", []Step{step("FENCE TENANT FORCE"), step("INSERT INTO r (k) VALUES (1)")}, Commit},
		{"unfence_plain", []Step{step("UNFENCE TENANT")}, Commit},
		{"unfence_force", []Step{step("UNFENCE TENANT FORCE")}, Commit},
	}

	type pendingExp struct {
		entry, ftName, fenceState, tok, recState, caller, stmtName string
		tn                                                         tenant.Key
		keyName                                                    string
		seedHash                                                   [sha256.Size]byte
		probeHash                                                  [sha256.Size]byte
		steps                                                      []Step
		sql                                                        string
		end                                                        End
	}
	var expCells []pendingExp
	var rows []matrixOutcome

	runExec := func(f *matrixTenantFixture, tn tenant.Key, ftName, tok, recState, caller, stmtName, keyName string, probeHash [sha256.Size]byte, steps []Step) matrixOutcome {
		var ik *Idempotency
		replayed := false
		if recState != "keyless" {
			ik = &Idempotency{
				Key:      keyName,
				TTL:      time.Hour,
				Hash:     probeHash,
				Response: func() ([]byte, error) { return []byte("probe"), nil },
				Replay:   func([]byte) error { replayed = true; return nil },
			}
		}
		_, _, err := f.l.ExecuteBatch(t.Context(), Batch{
			Tenant: tn,
			Steps:  steps,
			Fence:  f.tokenOf(t, tok),
			Key:    ik,
			Auth:   DataBatch(f.dataCap(t, caller, tn)),
		})
		id := fmt.Sprintf("tenant/execTx/%s/%s/%s/%s", ftName, recState, caller, stmtName)
		return classifyMatrixCall(id, "tenant/execTx", replayed, err)
	}
	runJob := func(f *matrixTenantFixture, tn tenant.Key, ftName, tok, recState, caller, stmtName, keyName string, probeHash [sha256.Size]byte, sql string) matrixOutcome {
		var ik *Idempotency
		var stored string
		if recState != "keyless" {
			ik = startJobKey(keyName, time.Hour, probeHash[0], &stored)
		}
		res, _, err := f.l.StartJob(t.Context(), StartJobRequest{
			Tenant:    tn,
			Fence:     f.tokenOf(t, tok),
			SQL:       sql,
			Key:       ik,
			Cap:       f.jobCap(t, caller, tn),
			SetResult: func(jid string) { stored = jid },
		}, nil)
		if err == nil && !res.Replayed {
			f.killJob(t, tn, f.tokenOf(t, tok), res.JobID)
		}
		id := fmt.Sprintf("tenant/startJobDML/%s/%s/%s/%s", ftName, recState, caller, stmtName)
		return classifyMatrixCall(id, "tenant/startJobDML", res.Replayed, err)
	}
	runItx := func(f *matrixTenantFixture, tn tenant.Key, ftName, tok, recState, caller, stmtName, keyName string, probeHash [sha256.Size]byte, steps []Step, end End) matrixOutcome {
		var ik *InteractiveKey
		replayed := false
		if recState != "keyless" {
			ik = &InteractiveKey{
				Key:      keyName,
				TTL:      time.Hour,
				Hash:     probeHash,
				Response: func() ([]byte, error) { return []byte("probe"), nil },
				Replay:   func([]byte, logentry.LSN) error { replayed = true; return nil },
			}
		}
		err := f.l.Transaction(t.Context(), Begin{
			Tenant: tn,
			Fence:  f.tokenOf(t, tok),
			Cap:    f.dataCap(t, caller, tn),
			Key:    ik,
		}, func(it *Interactive) (End, error) {
			for _, st := range steps {
				if _, serr := it.Execute(st); serr != nil {
					return Rollback, serr
				}
			}
			return end, nil
		})
		id := fmt.Sprintf("tenant/interactive/%s/%s/%s/%s", ftName, recState, caller, stmtName)
		return classifyMatrixCall(id, "tenant/interactive", replayed, err)
	}

	seedHash := [sha256.Size]byte{0x11}
	diffHash := [sha256.Size]byte{0x22}

	for _, ft := range fenceTokens {
		for _, rs := range recStates {
			for _, caller := range callers {
				for _, st := range execStmts {
					probeHash := seedHash
					if strings.HasPrefix(rs, "diff_") {
						probeHash = diffHash
					}
					if rs == "expired" {
						tn := exp.nextTenant(t, "e")
						kn := "k-exp"
						exp.seedTenantRecord(t, "execTx", tn, kn, "same_unfenced", time.Second, seedHash)
						expCells = append(expCells, pendingExp{
							entry: "execTx", ftName: ft.name, fenceState: ft.fence, tok: ft.tok,
							recState: rs, caller: caller, stmtName: st.name, tn: tn, keyName: kn,
							seedHash: seedHash, probeHash: probeHash, steps: st.steps,
						})
						continue
					}
					tn := live.nextTenant(t, "e")
					kn := "k-live"
					live.seedTenantRecord(t, "execTx", tn, kn, rs, time.Hour, seedHash)
					live.setupFence(t, tn, ft.fence)
					rows = append(rows, runExec(live, tn, ft.name, ft.tok, rs, caller, st.name, kn, probeHash, st.steps))
				}
				for _, st := range jobStmts {
					probeHash := seedHash
					if strings.HasPrefix(rs, "diff_") {
						probeHash = diffHash
					}
					if rs == "expired" {
						tn := exp.nextTenant(t, "j")
						kn := "k-exp"
						exp.seedTenantRecord(t, "startJobDML", tn, kn, "same_unfenced", time.Second, seedHash)
						expCells = append(expCells, pendingExp{
							entry: "startJobDML", ftName: ft.name, fenceState: ft.fence, tok: ft.tok,
							recState: rs, caller: caller, stmtName: st.name, tn: tn, keyName: kn,
							seedHash: seedHash, probeHash: probeHash, sql: st.sql,
						})
						continue
					}
					tn := live.nextTenant(t, "j")
					kn := "k-live"
					live.seedTenantRecord(t, "startJobDML", tn, kn, rs, time.Hour, seedHash)
					live.setupFence(t, tn, ft.fence)
					rows = append(rows, runJob(live, tn, ft.name, ft.tok, rs, caller, st.name, kn, probeHash, st.sql))
				}
				for _, st := range itxStmts {
					probeHash := seedHash
					if strings.HasPrefix(rs, "diff_") {
						probeHash = diffHash
					}
					if rs == "expired" {
						tn := exp.nextTenant(t, "i")
						kn := "k-exp"
						exp.seedTenantRecord(t, "interactive", tn, kn, "same_unfenced", time.Second, seedHash)
						expCells = append(expCells, pendingExp{
							entry: "interactive", ftName: ft.name, fenceState: ft.fence, tok: ft.tok,
							recState: rs, caller: caller, stmtName: st.name, tn: tn, keyName: kn,
							seedHash: seedHash, probeHash: probeHash, steps: st.steps, end: st.end,
						})
						continue
					}
					tn := live.nextTenant(t, "i")
					kn := "k-live"
					live.seedTenantRecord(t, "interactive", tn, kn, rs, time.Hour, seedHash)
					live.setupFence(t, tn, ft.fence)
					rows = append(rows, runItx(live, tn, ft.name, ft.tok, rs, caller, st.name, kn, probeHash, st.steps, st.end))
				}
			}
		}
	}

	if _, err := exp.clk.Advance(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	for _, c := range expCells {
		exp.setupFence(t, c.tn, c.fenceState)
		switch c.entry {
		case "execTx":
			rows = append(rows, runExec(exp, c.tn, c.ftName, c.tok, c.recState, c.caller, c.stmtName, c.keyName, c.probeHash, c.steps))
		case "startJobDML":
			rows = append(rows, runJob(exp, c.tn, c.ftName, c.tok, c.recState, c.caller, c.stmtName, c.keyName, c.probeHash, c.sql))
		case "interactive":
			rows = append(rows, runItx(exp, c.tn, c.ftName, c.tok, c.recState, c.caller, c.stmtName, c.keyName, c.probeHash, c.steps, c.end))
		}
	}
	return rows
}

func collectCatalogMatrix(t *testing.T) []matrixOutcome {
	t.Helper()
	var rows []matrixOutcome
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE SCHEMA s1"),
		step("CREATE SCHEMA s2"),
		step("CREATE TABLE s1.t1 (id INT64, k INT64, v STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE s2.t2 (id INT64, k INT64, v STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE g (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE g_other (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE ROLE ddl_role"),
		step("GRANT CREATE, ALTER ON SCHEMA s1 TO ddl_role"),
		step("GRANT CREATE SCHEMA TO ddl_role"),
		step("CREATE ROLE other_role"),
		step("GRANT CREATE, ALTER ON SCHEMA s2 TO other_role"),
		step("GRANT SELECT, INSERT, UPDATE, DELETE, JOB ON TABLE public.g_other TO other_role"),
		step("CREATE ROLE g_writer"),
		step("GRANT SELECT, INSERT, UPDATE, DELETE, JOB ON TABLE public.g TO g_writer"),
		step("CREATE ROLE admin_role"),
		step("GRANT admin TO admin_role"),
	)
	_, ddlLP := mintNamedToken(t, l, "ddl_role", "tok_ddl", 21)
	_, othLP := mintNamedToken(t, l, "other_role", "tok_oth", 22)
	_, gWriterLP := mintNamedToken(t, l, "g_writer", "tok_gw", 23)
	_, admLP := mintNamedToken(t, l, "admin_role", "tok_adm", 24)

	catCapOf := func(caller string) auth.CatalogTxCap {
		switch caller {
		case "admin":
			c, err := auth.AuthorizeCatalogTx(admLP)
			if err != nil {
				t.Fatal(err)
			}
			return c
		case "ddl_role":
			c, err := auth.AuthorizeCatalogTx(ddlLP)
			if err != nil {
				t.Fatal(err)
			}
			return c
		case "other_role":
			c, err := auth.AuthorizeCatalogTx(othLP)
			if err != nil {
				t.Fatal(err)
			}
			return c
		case "loopback":
			return internalcap.MintLoopbackCatalogTx()
		default:
			t.Fatalf("unknown catalog caller %q", caller)
			return auth.CatalogTxCap{}
		}
	}

	seedKey := func(key string, ttl time.Duration, hash byte, steps []Step) {
		var out string
		if _, _, err := l.ExecuteBatch(t.Context(), Batch{
			Steps: steps,
			Key:   startJobKey(key, ttl, hash, &out),
			Auth:  CatalogBatch(catCapOf("ddl_role")),
		}); err != nil {
			t.Fatalf("seed catalog %s: %v", key, err)
		}
	}
	seq := 0
	nextName := func(prefix string) string {
		seq++
		return fmt.Sprintf("%s_%03d", prefix, seq)
	}
	recStates := []string{"keyless", "fresh", "expired", "same", "diff"}
	callers := []string{"admin", "ddl_role", "other_role", "loopback"}
	expKeys := make(map[string]string)
	for _, caller := range callers {
		for _, stName := range []string{"valid_ddl", "missing_table", "unauth_ddl", "multi_create_schema_table"} {
			kn := nextName("k_cat_exp")
			expKeys[caller+"/"+stName] = kn
			seedKey(kn, time.Second, 0x32, []Step{step("CREATE TABLE s1." + nextName("seed_exp") + " (id INT64, PRIMARY KEY (id))")})
		}
	}
	seedKey("k-cat-valid", time.Hour, 0x31, []Step{step("CREATE TABLE s1.seed_ok (id INT64, PRIMARY KEY (id))")})
	if _, err := clk.Advance(2 * time.Second); err != nil {
		t.Fatal(err)
	}

	stmts := []struct {
		name  string
		steps func() []Step
	}{
		{"valid_ddl", func() []Step {
			return []Step{step("CREATE TABLE s1." + nextName("c") + " (id INT64, PRIMARY KEY (id))")}
		}},
		{"missing_table", func() []Step { return []Step{step("DROP TABLE s1.missing")} }},
		{"unauth_ddl", func() []Step {
			return []Step{step("CREATE TABLE s2." + nextName("u") + " (id INT64, PRIMARY KEY (id))")}
		}},
		{"multi_create_schema_table", func() []Step {
			sn := nextName("ns")
			return []Step{step("CREATE SCHEMA " + sn), step("CREATE TABLE " + sn + ".tbl (id INT64, PRIMARY KEY (id))")}
		}},
	}
	for _, rs := range recStates {
		for _, caller := range callers {
			for _, st := range stmts {
				var ik *Idempotency
				replayed := false
				switch rs {
				case "fresh":
					ik = &Idempotency{
						Key:      nextName("k_fresh"),
						TTL:      time.Hour,
						Hash:     [sha256.Size]byte{0x41},
						Response: func() ([]byte, error) { return []byte("ok"), nil },
						Replay:   func([]byte) error { replayed = true; return nil },
					}
				case "expired":
					ik = &Idempotency{
						Key:      expKeys[caller+"/"+st.name],
						TTL:      time.Hour,
						Hash:     [sha256.Size]byte{0x42},
						Response: func() ([]byte, error) { return []byte("ok"), nil },
						Replay:   func([]byte) error { replayed = true; return nil },
					}
				case "same":
					ik = &Idempotency{
						Key:      "k-cat-valid",
						TTL:      time.Hour,
						Hash:     [sha256.Size]byte{0x31},
						Response: func() ([]byte, error) { return []byte("ok"), nil },
						Replay:   func([]byte) error { replayed = true; return nil },
					}
				case "diff":
					ik = &Idempotency{
						Key:      "k-cat-valid",
						TTL:      time.Hour,
						Hash:     [sha256.Size]byte{0x43},
						Response: func() ([]byte, error) { return []byte("ok"), nil },
						Replay:   func([]byte) error { replayed = true; return nil },
					}
				}
				_, _, err := l.ExecuteBatch(t.Context(), Batch{
					Steps: st.steps(),
					Key:   ik,
					Auth:  CatalogBatch(catCapOf(caller)),
				})
				id := fmt.Sprintf("catalog/ExecuteCatalogTx/%s/%s/%s", rs, caller, st.name)
				rows = append(rows, classifyMatrixCall(id, "catalog/ExecuteCatalogTx", replayed, err))
			}
		}
	}

	// Non-tenant ExecuteTx, Transaction, StartJob DML global, StartJob DDL.
	gCap, err := auth.AuthorizeDataTx(gWriterLP, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	gOtherCap, err := auth.AuthorizeDataTx(othLP, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	gJobCap, err := auth.AuthorizeJob(gWriterLP, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	gOtherJobCap, err := auth.AuthorizeJob(othLP, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	ddlJobCap, err := auth.AuthorizeJob(ddlLP, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	othJobCap, err := auth.AuthorizeJob(othLP, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}

	var out string
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("INSERT INTO g (id, k) VALUES (1, 1)")},
		Key:   startJobKey("k-g-tx", time.Hour, 0x51, &out),
		Auth:  DataBatch(gCap),
	}); err != nil {
		t.Fatalf("seed global ExecuteTx: %v", err)
	}
	for _, tc := range []struct {
		name  string
		cap   auth.DataTxCap
		hash  byte
		steps []Step
	}{
		{"same_owner", gCap, 0x51, []Step{step("INSERT INTO g (id, k) VALUES (1, 1)")}},
		{"diff_owner", gCap, 0x52, []Step{step("INSERT INTO g (id, k) VALUES (2, 2)")}},
		{"diff_owner_missing", gCap, 0x52, []Step{step("DELETE FROM missing WHERE id = 1")}},
		{"same_other_unauth_stmt", gOtherCap, 0x51, []Step{step("INSERT INTO g (id, k) VALUES (1, 1)")}},
		{"diff_other_auth_stmt", gOtherCap, 0x52, []Step{step("INSERT INTO g_other (id, k) VALUES (1, 1)")}},
	} {
		replayed := false
		_, _, err := l.ExecuteBatch(t.Context(), Batch{
			Steps: tc.steps,
			Key: &Idempotency{
				Key:      "k-g-tx",
				TTL:      time.Hour,
				Hash:     [sha256.Size]byte{tc.hash},
				Response: func() ([]byte, error) { return []byte("x"), nil },
				Replay:   func([]byte) error { replayed = true; return nil },
			},
			Auth: DataBatch(tc.cap),
		})
		rows = append(rows, classifyMatrixCall("catalog/globalExecuteTx/"+tc.name, "catalog/globalExecuteTx", replayed, err))
	}

	// Global StartJob DML.
	if res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL:       "START JOB UPDATE g SET k = 2 WHERE k = 999",
		Key:       startJobKey("k-g-job", time.Hour, 0x61, &out),
		Cap:       gJobCap,
		SetResult: func(jid string) { out = jid },
	}, nil); err != nil {
		t.Fatalf("seed global StartJob DML: %v", err)
	} else {
		mustKillJob(t, l, tenant.Key{}, fencetoken.Digest{}, res.JobID)
	}
	for _, tc := range []struct {
		name string
		cap  auth.JobCap
		hash byte
		sql  string
	}{
		{"same_owner", gJobCap, 0x61, "START JOB UPDATE g SET k = 2 WHERE k = 999"},
		{"diff_owner", gJobCap, 0x62, "START JOB UPDATE g SET k = 3 WHERE k = 999"},
		{"diff_owner_missing", gJobCap, 0x62, "START JOB DELETE FROM missing WHERE id = 1"},
		{"diff_other_auth_stmt", gOtherJobCap, 0x62, "START JOB UPDATE g_other SET k = 3 WHERE k = 999"},
		{"same_other_unauth_stmt", gOtherJobCap, 0x61, "START JOB UPDATE g SET k = 2 WHERE k = 999"},
	} {
		var s string
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: tc.sql,
			Key: startJobKey("k-g-job", time.Hour, tc.hash, &s),
			Cap: tc.cap,
		}, nil)
		rows = append(rows, classifyMatrixCall("catalog/globalStartJobDML/"+tc.name, "catalog/globalStartJobDML", res.Replayed, err))
	}

	// Global interactive Transaction.
	if err := l.Transaction(t.Context(), Begin{
		Cap: gCap,
		Key: &InteractiveKey{
			Key:      "k-g-itx",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{0x71},
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		},
	}, func(it *Interactive) (End, error) {
		_, serr := it.Execute(step("INSERT INTO g (id, k) VALUES (3, 3)"))
		return Commit, serr
	}); err != nil {
		t.Fatalf("seed global interactive: %v", err)
	}
	replayed := false
	err = l.Transaction(t.Context(), Begin{
		Cap: gCap,
		Key: &InteractiveKey{
			Key:      "k-g-itx",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{0x71},
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte, logentry.LSN) error { replayed = true; return nil },
		},
	}, func(*Interactive) (End, error) { return Commit, nil })
	rows = append(rows, classifyMatrixCall("catalog/globalInteractive/same_owner", "catalog/globalInteractive", replayed, err))

	// Global StartJob DDL.
	ddlRes, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL:       "START JOB ALTER TABLE s1.t1 ADD INDEX (k)",
		Key:       startJobKey("k-ddl-job", time.Hour, 0x81, &out),
		Cap:       ddlJobCap,
		SetResult: func(jid string) { out = jid },
	}, nil)
	if err != nil {
		t.Fatalf("seed DDL job: %v", err)
	}
	for _, tc := range []struct {
		name string
		cap  auth.JobCap
		hash byte
		sql  string
	}{
		{"same_owner", ddlJobCap, 0x81, "START JOB ALTER TABLE s1.t1 ADD INDEX (k)"},
		{"diff_owner_same_tbl", ddlJobCap, 0x82, "START JOB ALTER TABLE s1.t1 ADD INDEX (k)"},
		{"diff_owner_missing", ddlJobCap, 0x82, "START JOB ALTER TABLE s1.missing ADD INDEX (k)"},
		{"diff_other_auth_stmt", othJobCap, 0x82, "START JOB ALTER TABLE s2.t2 ADD INDEX (k)"},
		{"same_other_unauth_stmt", othJobCap, 0x81, "START JOB ALTER TABLE s1.t1 ADD INDEX (k)"},
	} {
		var s string
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: tc.sql,
			Key: startJobKey("k-ddl-job", time.Hour, tc.hash, &s),
			Cap: tc.cap,
		}, nil)
		rows = append(rows, classifyMatrixCall("catalog/startJobDDL/"+tc.name, "catalog/startJobDDL", res.Replayed, err))
	}
	mustKillJob(t, l, tenant.Key{}, fencetoken.Digest{}, ddlRes.JobID)
	return rows
}

func collectMetaCollisionMatrix(t *testing.T) []matrixOutcome {
	t.Helper()
	var rows []matrixOutcome
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TENANT TYPE tk_string AS STRING"),
		step("CREATE SCHEMA s1"),
		step("CREATE SCHEMA s2"),
		step("CREATE TABLE s1.t1 (tn tk_string, id INT64, k INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE s2.t2 (tn tk_string, id INT64, k INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE ROLE creator_any"),
		step("GRANT CREATE SCHEMA TO creator_any"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO creator_any"),
		step("GRANT CREATE, ALTER ON SCHEMA s2 TO creator_any"),
		step("GRANT SELECT, UPDATE, JOB ON TABLE s2.t2 TO creator_any"),
		step("CREATE ROLE creator_only"),
		step("GRANT CREATE SCHEMA TO creator_only"),
		step("GRANT CREATE, ALTER ON SCHEMA s2 TO creator_only"),
		step("GRANT SELECT, UPDATE, JOB ON TABLE s2.t2 TO creator_only"),
	)
	_, creatorAnyLP := mintNamedToken(t, l, "creator_any", "tok_ca", 31)
	_, creatorOnlyLP := mintNamedToken(t, l, "creator_only", "tok_co", 32)
	caCatCap, err := auth.AuthorizeCatalogTx(creatorAnyLP)
	if err != nil {
		t.Fatal(err)
	}
	caJobCap, err := auth.AuthorizeJob(creatorAnyLP, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	coCatCap, err := auth.AuthorizeCatalogTx(creatorOnlyLP)
	if err != nil {
		t.Fatal(err)
	}
	coJobCap, err := auth.AuthorizeJob(creatorOnlyLP, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}

	// Seed 3 distinct keys on s1 before DROP SCHEMA s1 CASCADE.
	var out string
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("CREATE TABLE s1.cat_seed (id INT64, PRIMARY KEY (id))")},
		Key:   startJobKey("meta-rec-cat", time.Hour, 0x11, &out),
		Auth:  CatalogBatch(internalcap.MintLoopbackCatalogTx()),
	}); err != nil {
		t.Fatalf("seed meta cat: %v", err)
	}
	ddlSeed, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL:       "START JOB ALTER TABLE s1.t1 ADD INDEX (k)",
		Key:       startJobKey("meta-rec-ddl", time.Hour, 0x12, &out),
		Cap:       internalcap.MintLoopbackJob(),
		SetResult: func(jid string) { out = jid },
	}, nil)
	if err != nil {
		t.Fatalf("seed meta ddl job: %v", err)
	}
	mustKillJob(t, l, tenant.Key{}, fencetoken.Digest{}, ddlSeed.JobID)
	crossSeed, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL:       "START JOB CROSS TENANT UPDATE s1.t1 SET k = 2 WHERE k = 999",
		Key:       startJobKey("meta-rec-cross", time.Hour, 0x13, &out),
		Cap:       internalcap.MintLoopbackJob(),
		SetResult: func(jid string) { out = jid },
	}, nil)
	if err != nil {
		t.Fatalf("seed meta cross job: %v", err)
	}
	mustKillJob(t, l, tenant.Key{}, fencetoken.Digest{}, crossSeed.JobID)

	batch(t, l, step("DROP SCHEMA s1 CASCADE"))

	recKeys := []struct {
		name string
		key  string
		hash byte
	}{
		{"ExecuteCatalogTx", "meta-rec-cat", 0x11},
		{"StartJobDDL", "meta-rec-ddl", 0x12},
		{"StartJobCross", "meta-rec-cross", 0x13},
	}
	seq := 0
	sendIncoming := func(incoming, key string, hash byte, catCap auth.CatalogTxCap, jobCap auth.JobCap) (bool, error) {
		seq++
		var s string
		switch incoming {
		case "ExecuteCatalogTx":
			replayed := false
			_, _, err := l.ExecuteBatch(t.Context(), Batch{
				Steps: []Step{step(fmt.Sprintf("CREATE TABLE s2.col_%03d (id INT64, PRIMARY KEY (id))", seq))},
				Key: &Idempotency{
					Key:      key,
					TTL:      time.Hour,
					Hash:     [sha256.Size]byte{hash},
					Response: func() ([]byte, error) { return []byte("x"), nil },
					Replay:   func([]byte) error { replayed = true; return nil },
				},
				Auth: CatalogBatch(catCap),
			})
			return replayed, err
		case "StartJobDDL":
			res, _, err := l.StartJob(t.Context(), StartJobRequest{
				SQL: "START JOB ALTER TABLE s2.t2 ADD INDEX (k)",
				Key: startJobKey(key, time.Hour, hash, &s),
				Cap: jobCap,
			}, nil)
			if err == nil && !res.Replayed {
				mustKillJob(t, l, tenant.Key{}, fencetoken.Digest{}, res.JobID)
			}
			return res.Replayed, err
		case "StartJobCross":
			res, _, err := l.StartJob(t.Context(), StartJobRequest{
				SQL: "START JOB CROSS TENANT UPDATE s2.t2 SET k = 3 WHERE k = 999",
				Key: startJobKey(key, time.Hour, hash, &s),
				Cap: jobCap,
			}, nil)
			if err == nil && !res.Replayed {
				mustKillJob(t, l, tenant.Key{}, fencetoken.Digest{}, res.JobID)
			}
			return res.Replayed, err
		default:
			t.Fatalf("unknown incoming %q", incoming)
			return false, nil
		}
	}

	incomingRPCs := []string{"ExecuteCatalogTx", "StartJobDDL", "StartJobCross"}
	for _, rec := range recKeys {
		for _, inc := range incomingRPCs {
			replayed, err := sendIncoming(inc, rec.key, 0x99, caCatCap, caJobCap)
			id := fmt.Sprintf("metaCollision/creatorAny/%s->%s", rec.name, inc)
			rows = append(rows, classifyMatrixCall(id, "metaCollision/creatorAny", replayed, err))

			replayed, err = sendIncoming(inc, rec.key, 0x99, coCatCap, coJobCap)
			id = fmt.Sprintf("metaCollision/creatorOnly/%s->%s", rec.name, inc)
			rows = append(rows, classifyMatrixCall(id, "metaCollision/creatorOnly", replayed, err))
		}
	}

	// Same-request replay of dropped-schema CROSS TENANT job for creator_any vs creator_only.
	var s string
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE s1.t1 SET k = 2 WHERE k = 999",
		Key: startJobKey("meta-rec-cross", time.Hour, 0x13, &s),
		Cap: caJobCap,
	}, nil)
	rows = append(rows, classifyMatrixCall("metaCollision/sameCross/creatorAny", "metaCollision/sameCross", res.Replayed, err))
	res, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE s1.t1 SET k = 2 WHERE k = 999",
		Key: startJobKey("meta-rec-cross", time.Hour, 0x13, &s),
		Cap: coJobCap,
	}, nil)
	rows = append(rows, classifyMatrixCall("metaCollision/sameCross/creatorOnly", "metaCollision/sameCross", res.Replayed, err))
	return rows
}

func collectTargetedMatrix(t *testing.T) []matrixOutcome {
	t.Helper()
	var rows []matrixOutcome
	f := newMatrixTenantFixture(t)

	// 1. Multi-step ExecuteTx mismatched-key: step 1 own auth failure beats step 0 bind error.
	tn1 := f.nextTenant(t, "ms")
	var out string
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: tn1,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (1)")},
		Key:    startJobKey("k-ms", time.Hour, 0x11, &out),
		Auth:   DataBatch(f.dataCap(t, "recorder", tn1)),
	}); err != nil {
		t.Fatal(err)
	}
	_, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: tn1,
		Steps:  []Step{step("DELETE FROM missing WHERE id = 1"), step("INSERT INTO secret (id) VALUES (1)")},
		Key:    startJobKey("k-ms", time.Hour, 0x22, &out),
		Auth:   DataBatch(f.dataCap(t, "recorder", tn1)),
	})
	rows = append(rows, classifyMatrixCall("targeted/execTx/step1AuthBeatsStep0Bind", "targeted", false, err))

	// 2. [FENCE TENANT REPLACE NULL, DELETE FROM missing] on mismatched live key where recorded auth succeeds.
	tn2 := f.nextTenant(t, "fn")
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: tn2,
		Steps:  []Step{step("FENCE TENANT"), step("INSERT INTO r (k) VALUES (1)")},
		Fence:  f.ta,
		Key:    startJobKey("k-fn", time.Hour, 0x11, &out),
		Auth:   DataBatch(f.dataCap(t, "recorder", tn2)),
	}); err != nil {
		t.Fatal(err)
	}
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: tn2,
		Steps:  []Step{step("FENCE TENANT REPLACE NULL"), step("DELETE FROM missing WHERE id = 1")},
		Fence:  f.tb,
		Key:    startJobKey("k-fn", time.Hour, 0x22, &out),
		Auth:   DataBatch(f.dataCap(t, "recorder", tn2)),
	})
	rows = append(rows, classifyMatrixCall("targeted/execTx/fenceReplaceNullBeatsStep1Bind", "targeted", false, err))

	// 3. Keyless interactive transaction: fence check beats bind error across steps.
	tn3 := f.nextTenant(t, "ik")
	f.setupFence(t, tn3, "fenced_ta")
	err = f.l.Transaction(t.Context(), Begin{
		Tenant: tn3,
		Fence:  fencetoken.Digest{},
		Cap:    f.dataCap(t, "recorder", tn3),
	}, func(it *Interactive) (End, error) {
		_, serr := it.Execute(step("DELETE FROM missing WHERE id = 1"))
		return Rollback, serr
	})
	rows = append(rows, classifyMatrixCall("targeted/interactive/keylessFenceBeatsBind", "targeted", false, err))

	// 4. Renamed table + new same-name table StartJob DML replay (separate processor).
	lRen := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, lRen,
		step("CREATE TENANT TYPE tk_string AS STRING"),
		step("CREATE TABLE r (tn tk_string, k INT64, v Nullable(INT64), PRIMARY KEY (k)) TENANT KEY (tn)"),
		step("CREATE ROLE writer"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO writer"),
		step("GRANT SELECT, UPDATE, JOB ON TABLE public.r TO writer"),
	)
	_, wrLP := mintNamedToken(t, lRen, "writer", "tok_wr", 41)
	tnRen, err := tkString(lRen, "ren-1")
	if err != nil {
		t.Fatal(err)
	}
	wrJobCap, err := auth.AuthorizeJob(wrLP, tnRen)
	if err != nil {
		t.Fatal(err)
	}
	var renStored string
	renSeed, _, err := lRen.StartJob(t.Context(), StartJobRequest{
		Tenant:    tnRen,
		SQL:       "START JOB UPDATE r SET v = 2 WHERE k = 999",
		Key:       startJobKey("k-ren", time.Hour, 0x11, &renStored),
		Cap:       wrJobCap,
		SetResult: func(jid string) { renStored = jid },
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, lRen,
		step("ALTER TABLE r RENAME TO r_old"),
		step("CREATE TABLE r (tn tk_string, k INT64, v Nullable(INT64), PRIMARY KEY (k)) TENANT KEY (tn)"),
	)
	var renRep string
	repRes, _, err := lRen.StartJob(t.Context(), StartJobRequest{
		Tenant: tnRen,
		SQL:    "START JOB UPDATE r SET v = 2 WHERE k = 999",
		Key:    startJobKey("k-ren", time.Hour, 0x11, &renRep),
		Cap:    wrJobCap,
	}, nil)
	if err == nil && repRes.Replayed && renRep != renSeed.JobID {
		t.Fatalf("renamed replay jobId = %q, want %q", renRep, renSeed.JobID)
	}
	rows = append(rows, classifyMatrixCall("targeted/startJobDML/renamedTableReplay", "targeted", repRes.Replayed, err))

	// 5. Cross-RPC collision (ExecuteTx record reused by Transaction & StartJob DML).
	tn4 := f.nextTenant(t, "xr")
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: tn4,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (1)")},
		Key:    startJobKey("k-xr", time.Hour, 0x11, &out),
		Auth:   DataBatch(f.dataCap(t, "recorder", tn4)),
	}); err != nil {
		t.Fatal(err)
	}
	err = f.l.Transaction(t.Context(), Begin{
		Tenant: tn4,
		Cap:    f.dataCap(t, "recorder", tn4),
		Key: &InteractiveKey{
			Key:      "k-xr",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{0x11},
			Response: func() ([]byte, error) { return []byte("x"), nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		},
	}, func(*Interactive) (End, error) { return Commit, nil })
	rows = append(rows, classifyMatrixCall("targeted/crossRPC/execTxToInteractive", "targeted", false, err))

	_, _, err = f.l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn4,
		SQL:    "START JOB UPDATE r SET v = 2 WHERE k = 999",
		Key:    startJobKey("k-xr", time.Hour, 0x11, &out),
		Cap:    f.jobCap(t, "recorder", tn4),
	}, nil)
	rows = append(rows, classifyMatrixCall("targeted/crossRPC/execTxToStartJobDML", "targeted", false, err))

	// 6. StartJob DML loopback mismatch returns IDEMPOTENCY_KEY_REUSED.
	tn5 := f.nextTenant(t, "lb")
	lbRes, _, err := f.l.StartJob(t.Context(), StartJobRequest{
		Tenant:    tn5,
		SQL:       "START JOB UPDATE r SET v = 2 WHERE k = 999",
		Key:       startJobKey("k-lb", time.Hour, 0x11, &out),
		Cap:       internalcap.MintLoopbackJob(),
		SetResult: func(jid string) { out = jid },
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	f.killJob(t, tn5, fencetoken.Digest{}, lbRes.JobID)
	_, _, err = f.l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn5,
		SQL:    "START JOB UPDATE r SET v = 2 WHERE k = 999",
		Key:    startJobKey("k-lb", time.Hour, 0x22, &out),
		Cap:    internalcap.MintLoopbackJob(),
	}, nil)
	rows = append(rows, classifyMatrixCall("targeted/startJobDML/loopbackKeyReused", "targeted", false, err))

	// 7. StartJob DML with active slot and valid same-key replays before slot check.
	tn6 := f.nextTenant(t, "sl")
	slRes, _, err := f.l.StartJob(t.Context(), StartJobRequest{
		Tenant:    tn6,
		SQL:       "START JOB UPDATE r SET v = 2 WHERE k = 999",
		Key:       startJobKey("k-sl", time.Hour, 0x11, &out),
		Cap:       f.jobCap(t, "recorder", tn6),
		SetResult: func(jid string) { out = jid },
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var slRep string
	slRepRes, _, err := f.l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn6,
		SQL:    "START JOB UPDATE r SET v = 2 WHERE k = 999",
		Key:    startJobKey("k-sl", time.Hour, 0x11, &slRep),
		Cap:    f.jobCap(t, "recorder", tn6),
	}, nil)
	if err == nil && slRepRes.Replayed && slRep != slRes.JobID {
		t.Fatalf("active slot replay jobId = %q, want %q", slRep, slRes.JobID)
	}
	rows = append(rows, classifyMatrixCall("targeted/startJobDML/activeSlotSameKeyReplay", "targeted", slRepRes.Replayed, err))
	f.killJob(t, tn6, fencetoken.Digest{}, slRes.JobID)

	return rows
}

func collectQueryOnlyMatrix(t *testing.T) []matrixOutcome {
	t.Helper()
	var rows []matrixOutcome
	f := newMatrixTenantFixture(t)
	stmts := []struct {
		name  string
		steps []Step
	}{
		{"select", []Step{step("SELECT 1")}},
		{"explain_select", []Step{step("EXPLAIN SELECT 1")}},
		{"explain_insert", []Step{step("EXPLAIN INSERT INTO r (k) VALUES (1)")}},
		{"select_and_zero_delete", []Step{step("SELECT 1"), step("DELETE FROM r WHERE k = 999")}},
	}
	states := []string{"no_record", "same", "diff", "fenced", "no_select_priv", "missing_table"}
	for _, st := range stmts {
		for _, state := range states {
			tn := f.nextTenant(t, "qo")
			keyName := "k-qo"
			var hash byte = 0x11
			caller := "recorder"
			steps := st.steps
			var out string
			switch state {
			case "same":
				if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
					Tenant: tn,
					Steps:  []Step{step("INSERT INTO r (k) VALUES (1)")},
					Key:    startJobKey(keyName, time.Hour, 0x11, &out),
					Auth:   DataBatch(f.dataCap(t, "recorder", tn)),
				}); err != nil {
					t.Fatal(err)
				}
			case "diff":
				if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
					Tenant: tn,
					Steps:  []Step{step("INSERT INTO r (k) VALUES (1)")},
					Key:    startJobKey(keyName, time.Hour, 0x11, &out),
					Auth:   DataBatch(f.dataCap(t, "recorder", tn)),
				}); err != nil {
					t.Fatal(err)
				}
				hash = 0x22
			case "fenced":
				f.setupFence(t, tn, "fenced_ta")
			case "no_select_priv":
				caller = "other"
			case "missing_table":
				switch st.name {
				case "select":
					steps = []Step{step("SELECT id FROM missing")}
				case "explain_select":
					steps = []Step{step("EXPLAIN SELECT id FROM missing")}
				case "explain_insert":
					steps = []Step{step("EXPLAIN INSERT INTO missing (id) VALUES (1)")}
				default:
					steps = []Step{step("SELECT 1"), step("DELETE FROM missing WHERE id = 1")}
				}
			}
			replayed := false
			_, _, err := f.l.ExecuteBatch(t.Context(), Batch{
				Tenant: tn,
				Steps:  steps,
				Key: &Idempotency{
					Key:      keyName,
					TTL:      time.Hour,
					Hash:     [sha256.Size]byte{hash},
					Response: func() ([]byte, error) { return []byte("qo"), nil },
					Replay:   func([]byte) error { replayed = true; return nil },
				},
				Auth: DataBatch(f.dataCap(t, caller, tn)),
			})
			id := fmt.Sprintf("queryOnly/%s/%s", st.name, state)
			rows = append(rows, classifyMatrixCall(id, "queryOnly", replayed, err))
		}
	}
	return rows
}

func collectOnlineDDLMatrix(t *testing.T) []matrixOutcome {
	t.Helper()
	var rows []matrixOutcome
	setup := func(t *testing.T) (*Processor, auth.JobCap, auth.CatalogTxCap, *JobCoordinator) {
		t.Helper()
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l,
			step("CREATE TABLE parent (id INT64, PRIMARY KEY (id))"),
			step("CREATE TABLE t (id INT64, pid INT64, k INT64, v INT64, existing_col INT64, PRIMARY KEY (id), INDEX (pid))"),
			step("CREATE ROLE ddl_role"),
			step("GRANT ALTER ON SCHEMA public TO ddl_role"),
		)
		_, lp := mintNamedToken(t, l, "ddl_role", "tok_ddl", 51)
		jCap, err := auth.AuthorizeJob(lp, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}
		cCap, err := auth.AuthorizeCatalogTx(lp)
		if err != nil {
			t.Fatal(err)
		}
		return l, jCap, cCap, NewJobCoordinator(l)
	}
	checkResends := func(name, sql string, dryRunVariant bool, changedSQL string) {
		l, jCap, _, _ := setup(t)
		var stored string
		first, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL:       sql,
			Key:       startJobKey("k-ddl", time.Hour, 0x11, &stored),
			Cap:       jCap,
			SetResult: func(jid string) { stored = jid },
		}, nil)
		if err != nil {
			t.Fatalf("start %s: %v", name, err)
		}
		// 1. Keyless resend
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: jCap}, nil)
		rows = append(rows, classifyMatrixCall("onlineDDL/"+name+"/keyless", "onlineDDL", false, err))
		// 2. Fresh-key resend
		var s2 string
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Key: startJobKey("k-fresh", time.Hour, 0x12, &s2), Cap: jCap}, nil)
		rows = append(rows, classifyMatrixCall("onlineDDL/"+name+"/freshKey", "onlineDDL", false, err))
		// 3. Mismatched-key resend (authorized)
		var s3 string
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Key: startJobKey("k-ddl", time.Hour, 0x22, &s3), Cap: jCap}, nil)
		rows = append(rows, classifyMatrixCall("onlineDDL/"+name+"/mismatchedKey", "onlineDDL", false, err))
		// 4. Same-key resend (authorized)
		var s4 string
		rep, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Key: startJobKey("k-ddl", time.Hour, 0x11, &s4), Cap: jCap}, nil)
		if err == nil && rep.Replayed && s4 != first.JobID {
			t.Fatalf("%s replay jobId = %q, want %q", name, s4, first.JobID)
		}
		rows = append(rows, classifyMatrixCall("onlineDDL/"+name+"/sameKey", "onlineDDL", rep.Replayed, err))
		if dryRunVariant {
			_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, DryRun: true, Cap: jCap}, nil)
			rows = append(rows, classifyMatrixCall("onlineDDL/"+name+"/dryRunKeyless", "onlineDDL", false, err))
		}
		if changedSQL != "" {
			_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: changedSQL, Cap: jCap}, nil)
			rows = append(rows, classifyMatrixCall("onlineDDL/"+name+"/changedDefKeyless", "onlineDDL", false, err))
		}
	}

	checkResends("addIndex", "START JOB ALTER TABLE t ADD INDEX (v)", false, "")
	checkResends("addUnique", "START JOB ALTER TABLE t ADD CONSTRAINT u_v UNIQUE (v)", false, "")
	checkResends("addCheck", "START JOB ALTER TABLE t ADD CONSTRAINT c_k CHECK (k >= 0)", false, "")
	checkResends("addLink", "START JOB ALTER TABLE t ADD LINK p (pid) TO parent (id) ENFORCED", false, "")
	checkResends("addColStored", "START JOB ALTER TABLE t ADD COLUMN g INT64 AS (k + 1) STORED", true, "START JOB ALTER TABLE t ADD COLUMN g Nullable(STRING)")
	checkResends("addColUUIDv7", "START JOB ALTER TABLE t ADD COLUMN u7 UUID DEFAULT uuidv7()", true, "")
	checkResends("addColUUIDv4", "START JOB ALTER TABLE t ADD COLUMN u4 UUID DEFAULT uuidv4()", true, "")
	checkResends("addColAutoInc", "START JOB ALTER TABLE t ADD COLUMN ai INT64 AUTO_INCREMENT", true, "")

	// Backfill column stages: DELETE_ONLY, WRITE_ONLY, and paused WRITE_ONLY.
	{
		l, jCap, cCap, coord := setup(t)
		var stored string
		sql := "START JOB ALTER TABLE t ADD COLUMN g INT64 AS (k + 1) STORED"
		first, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL:       sql,
			Key:       startJobKey("k-stage", time.Hour, 0x11, &stored),
			Cap:       jCap,
			SetResult: func(jid string) { stored = jid },
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jid := mustParseJobID(t, first.JobID)
		tblID := mustTable(t, l, "t").ID
		// DELETE_ONLY negative control: immediate ALTER TABLE ADD COLUMN g INT64 -> OBJECT_ALREADY_EXISTS
		_, _, err = l.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{step("ALTER TABLE t ADD COLUMN g INT64")},
			Auth:  CatalogBatch(cCap),
		})
		rows = append(rows, classifyMatrixCall("onlineDDL/neg/immediateAddColDuringBackfill", "onlineDDL", false, err))
		// DELETE_ONLY negative control: ordinary pre-existing duplicate column -> OBJECT_ALREADY_EXISTS
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: "START JOB ALTER TABLE t ADD COLUMN existing_col INT64", Cap: jCap}, nil)
		rows = append(rows, classifyMatrixCall("onlineDDL/neg/ordinaryDupColDuringJob", "onlineDDL", false, err))
		// DELETE_ONLY negative control: missing column SET DATA TYPE -> OBJECT_NOT_FOUND
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: "START JOB ALTER TABLE t ALTER COLUMN missing SET DATA TYPE INT64", Cap: jCap}, nil)
		rows = append(rows, classifyMatrixCall("onlineDDL/neg/missingColSetDataType", "onlineDDL", false, err))

		// Promote to WRITE_ONLY.
		if _, err := coord.PromoteDDLJob(t.Context(), jid, tblID, catalog.StageDeleteOnly); err != nil {
			t.Fatalf("promote WRITE_ONLY: %v", err)
		}
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: jCap}, nil)
		rows = append(rows, classifyMatrixCall("onlineDDL/addColStored/writeOnlyKeyless", "onlineDDL", false, err))
		var sm string
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Key: startJobKey("k-stage", time.Hour, 0x22, &sm), Cap: jCap}, nil)
		rows = append(rows, classifyMatrixCall("onlineDDL/addColStored/writeOnlyMismatchedKey", "onlineDDL", false, err))

		// Pause in WRITE_ONLY.
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB $id", ParamMap{
			"id": {State: bind.ParamValue, Value: types.UUIDValue(uuid.MustParse(first.JobID))},
		}, internalcap.MintLoopbackJob()); err != nil {
			t.Fatalf("pause job: %v", err)
		}
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: jCap}, nil)
		rows = append(rows, classifyMatrixCall("onlineDDL/addColStored/pausedWriteOnlyKeyless", "onlineDDL", false, err))
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Key: startJobKey("k-stage", time.Hour, 0x22, &sm), Cap: jCap}, nil)
		rows = append(rows, classifyMatrixCall("onlineDDL/addColStored/pausedWriteOnlyMismatchedKey", "onlineDDL", false, err))
		_, _, err = l.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{step("ALTER TABLE t ADD COLUMN g INT64")},
			Auth:  CatalogBatch(cCap),
		})
		rows = append(rows, classifyMatrixCall("onlineDDL/neg/immediateAddColPausedWriteOnly", "onlineDDL", false, err))
	}

	// Ordinary duplicate column while an ADD INDEX job is running on t.
	{
		l, jCap, _, _ := setup(t)
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB ALTER TABLE t ADD INDEX (v)",
			Cap: jCap,
		}, nil); err != nil {
			t.Fatal(err)
		}
		_, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB ALTER TABLE t ADD COLUMN existing_col INT64",
			Cap: jCap,
		}, nil)
		rows = append(rows, classifyMatrixCall("onlineDDL/neg/ordinaryDupColDuringAddIndex", "onlineDDL", false, err))
	}
	return rows
}

func collectAdmitDeniedMatrix(t *testing.T) []matrixOutcome {
	t.Helper()
	var rows []matrixOutcome
	setup := func(t *testing.T) (*Processor, *clock.Virtual, tenant.Key, auth.DataTxCap, auth.DataTxCap, fencetoken.Digest, fencetoken.Digest, string) {
		t.Helper()
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TENANT TYPE tk_string AS STRING"),
			step("CREATE TABLE r (tn tk_string, k INT64, PRIMARY KEY (k)) TENANT KEY (tn)"),
			step("CREATE ROLE writer"),
			step("GRANT ANY TENANT ON TENANT TYPE tk_string TO writer"),
			step("GRANT FENCE ON TENANT TYPE tk_string TO writer"),
			step("GRANT INSERT ON TABLE public.r TO writer"),
			step("CREATE ROLE other"),
			step("GRANT ANY TENANT ON TENANT TYPE tk_string TO other"),
			step("GRANT FENCE ON TENANT TYPE tk_string TO other"),
		)
		_, wLP := mintNamedToken(t, l, "writer", "tok_w", 61)
		_, oLP := mintNamedToken(t, l, "other", "tok_o", 62)
		tn, err := tkString(l, "ad-1")
		if err != nil {
			t.Fatal(err)
		}
		wCap, err := auth.AuthorizeDataTx(wLP, tn)
		if err != nil {
			t.Fatal(err)
		}
		oCap, err := auth.AuthorizeDataTx(oLP, tn)
		if err != nil {
			t.Fatal(err)
		}
		ta, tb := testFenceToken(t, 1), testFenceToken(t, 2)
		var out string
		if _, _, err := l.ExecuteBatch(t.Context(), Batch{
			Tenant: tn,
			Steps:  []Step{step("FENCE TENANT"), step("INSERT INTO r (k) VALUES (1)")},
			Fence:  ta,
			Key:    startJobKey("k-ad", time.Second, 0x11, &out),
			Auth:   DataBatch(wCap),
		}); err != nil {
			t.Fatal(err)
		}
		res := query(t, l, "CROSS TENANT SELECT fence_id FROM system.tenant_fences")
		if len(res.Rows) != 1 {
			t.Fatalf("expected 1 fence row, got %d", len(res.Rows))
		}
		return l, clk, tn, wCap, oCap, ta, tb, res.Rows[0][0].AsUUID().String()
	}

	// (a) Recorded denied key expires between BeginTx and dynamic FENCE TENANT REPLACE.
	{
		l, clk, tn, _, oCap, _, tb, fid := setup(t)
		err := l.Transaction(t.Context(), Begin{
			Tenant: tn,
			Fence:  tb,
			Cap:    oCap,
			Key: &InteractiveKey{
				Key:      "k-ad",
				TTL:      time.Hour,
				Hash:     [sha256.Size]byte{0x22},
				Response: func() ([]byte, error) { return []byte("overwrite"), nil },
				Replay:   func([]byte, logentry.LSN) error { return nil },
			},
		}, func(it *Interactive) (End, error) {
			if _, aerr := clk.Advance(2 * time.Second); aerr != nil {
				return Rollback, aerr
			}
			_, serr := it.Execute(step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(fid))))
			wantCodeReason(t, "expiredBeforeReplace REPLACE step", serr, reasons.PermissionDenied)
			return Commit, serr
		})
		rows = append(rows, classifyMatrixCall("admitDenied/expiredBeforeReplace", "admitDenied", false, err))
		if got := l.currentFenceIDForTest(t, tn); got != fid {
			t.Fatalf("expiredBeforeReplace replaced fence: got %q, want %q", got, fid)
		}
		if rk, rerr := idempotency.RecordKey(tn, "k-ad"); rerr != nil {
			t.Fatal(rerr)
		} else if raw, found, gerr := lastStateOf(t, l).Get(rk); gerr != nil || !found {
			t.Fatalf("expiredBeforeReplace record missing: found=%v err=%v", found, gerr)
		} else if rec, derr := idempotency.DecodeRecord(raw); derr != nil || rec.Hash != ([sha256.Size]byte{0x11}) {
			t.Fatalf("expiredBeforeReplace record overwritten: rec=%+v err=%v", rec, derr)
		}
	}

	// (b) Missing privilege is granted between BeginTx and dynamic FENCE TENANT REPLACE.
	{
		l, _, tn, _, oCap, _, tb, fid := setup(t)
		err := l.Transaction(t.Context(), Begin{
			Tenant: tn,
			Fence:  tb,
			Cap:    oCap,
			Key: &InteractiveKey{
				Key:      "k-ad",
				TTL:      time.Hour,
				Hash:     [sha256.Size]byte{0x22},
				Response: func() ([]byte, error) { return []byte("overwrite"), nil },
				Replay:   func([]byte, logentry.LSN) error { return nil },
			},
		}, func(it *Interactive) (End, error) {
			batch(t, l, step("GRANT INSERT ON TABLE public.r TO other"))
			_, serr := it.Execute(step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(fid))))
			wantCodeReason(t, "regrantedBeforeReplace REPLACE step", serr, reasons.PermissionDenied)
			return Commit, serr
		})
		rows = append(rows, classifyMatrixCall("admitDenied/regrantedBeforeReplace", "admitDenied", false, err))
		if got := l.currentFenceIDForTest(t, tn); got != fid {
			t.Fatalf("regrantedBeforeReplace replaced fence: got %q, want %q", got, fid)
		}
		if rk, rerr := idempotency.RecordKey(tn, "k-ad"); rerr != nil {
			t.Fatal(rerr)
		} else if raw, found, gerr := lastStateOf(t, l).Get(rk); gerr != nil || !found {
			t.Fatalf("regrantedBeforeReplace record missing: found=%v err=%v", found, gerr)
		} else if rec, derr := idempotency.DecodeRecord(raw); derr != nil || rec.Hash != ([sha256.Size]byte{0x11}) {
			t.Fatalf("regrantedBeforeReplace record overwritten: rec=%+v err=%v", rec, derr)
		}
	}
	return rows
}

func (p *Processor) currentFenceIDForTest(t *testing.T, tn tenant.Key) string {
	t.Helper()
	if id, ok := tn.Get(); ok {
		res := query(t, p, "CROSS TENANT SELECT tenant, fence_id FROM system.tenant_fences")
		for _, r := range res.Rows {
			if r[0].AsString() == id {
				return r[1].AsUUID().String()
			}
		}
	}
	return ""
}

func mustParseJobID(t *testing.T, s string) ids.JobID {
	t.Helper()
	jid, err := ids.ParseJobID(s)
	if err != nil {
		t.Fatal(err)
	}
	return jid
}

func wantCodeReason(t *testing.T, label string, err error, want reasons.Error) {
	t.Helper()
	got := classifyMatrixCall(label, "", false, err)
	if got.Outcome != "ERR" || got.Code != want.Code().String() || got.Reason != want.Reason() {
		t.Errorf("%s = (%s, code=%q, reason=%q, msg=%q), want (ERR, code=%q, reason=%q)",
			label, got.Outcome, got.Code, got.Reason, got.Message, want.Code().String(), want.Reason())
	}
}

type matrixWant struct {
	outcome string
	code    string
	reason  string
	stepIdx string
}

func wantOK(outcome string) matrixWant {
	return matrixWant{outcome: outcome}
}

func wantErr(r reasons.Error, stepIdx string) matrixWant {
	return matrixWant{
		outcome: "ERR",
		code:    r.Code().String(),
		reason:  r.Reason(),
		stepIdx: stepIdx,
	}
}

func expectedTenantOutcome(entry, fence, tok, recState, caller, stmt string) matrixWant {
	hasRec := recState == "same_unfenced" || recState == "same_ta" || recState == "diff_unfenced" || recState == "diff_ta"
	sameReq := recState == "same_unfenced" || recState == "same_ta"
	expired := recState == "expired"
	recFencedByTa := recState == "same_ta" || recState == "diff_ta"
	recAuthAllowed := caller == "recorder" || caller == "loopback"
	fenceMatchesCurrent := (fence == "unfenced" && tok == "none") || (fence == "fenced_ta" && tok == "ta")
	unfenceSameToken := fence == "unfenced" && tok == "ta" && recFencedByTa && recAuthAllowed
	allowBindNotFound := hasRec && !sameReq

	switch entry {
	case "execTx":
		if tok == "none" && (stmt == "fence_replace_null" || stmt == "fence_plain_then_r" || stmt == "fence_force_then_r") {
			return wantErr(reasons.InvalidRequest, "0")
		}
		if hasRec && sameReq && recAuthAllowed && (fenceMatchesCurrent || unfenceSameToken) {
			return wantOK("REPLAY")
		}
		var bindErr matrixWant
		hasBindErr := false
		// batchSteps skips binding for loopback principals.
		if caller != "loopback" {
			switch stmt {
			case "ok_r":
				if caller == "other" {
					return wantErr(reasons.PermissionDenied, "0")
				}
			case "ok_other":
				if caller == "recorder" {
					return wantErr(reasons.PermissionDenied, "0")
				}
			case "bind_missing", "missing_then_unfence", "missing_then_unfence_force":
				if allowBindNotFound {
					bindErr, hasBindErr = wantErr(reasons.ObjectNotFound, "0"), true
				}
			case "fence_replace_null":
				if allowBindNotFound {
					bindErr, hasBindErr = wantErr(reasons.ObjectNotFound, "1"), true
				}
			case "fence_plain_then_r", "fence_force_then_r":
				if caller == "other" {
					return wantErr(reasons.PermissionDenied, "1")
				}
			}
		}
		if hasRec && !sameReq && unfenceSameToken {
			if hasBindErr {
				return bindErr
			}
			return wantErr(reasons.IdempotencyKeyReused, "")
		}
		if stmt == "fence_replace_null" {
			return wantErr(reasons.InvalidValue, "0")
		}
		var fenceErr matrixWant
		hasFenceErr := false
		switch stmt {
		case "unfence_plain", "missing_then_unfence":
			if fence == "unfenced" {
				if tok != "none" {
					fenceErr, hasFenceErr = wantErr(reasons.TenantFenced, ""), true
				} else {
					fenceErr, hasFenceErr = wantErr(reasons.InvalidState, ""), true
				}
			} else if tok != "ta" {
				fenceErr, hasFenceErr = wantErr(reasons.TenantFenced, ""), true
			}
		case "unfence_force":
			if fence == "unfenced" {
				if tok != "none" {
					fenceErr, hasFenceErr = wantErr(reasons.TenantFenced, ""), true
				} else {
					fenceErr, hasFenceErr = wantErr(reasons.InvalidState, ""), true
				}
			} else if tok == "tb" {
				fenceErr, hasFenceErr = wantErr(reasons.TenantFenced, ""), true
			}
		case "missing_then_unfence_force":
			if fence == "unfenced" {
				if tok != "none" {
					fenceErr, hasFenceErr = wantErr(reasons.TenantFenced, ""), true
				} else {
					fenceErr, hasFenceErr = wantErr(reasons.InvalidState, ""), true
				}
			} else if tok != "ta" {
				// UNFENCE TENANT FORCE without a token takes over only when alone.
				fenceErr, hasFenceErr = wantErr(reasons.TenantFenced, ""), true
			}
		case "fence_force_then_r":
		case "fence_plain_then_r":
			if fence == "fenced_ta" && tok == "tb" {
				fenceErr, hasFenceErr = wantErr(reasons.TenantFenced, ""), true
			}
		default:
			if !fenceMatchesCurrent {
				fenceErr, hasFenceErr = wantErr(reasons.TenantFenced, ""), true
			}
		}
		if hasFenceErr {
			return fenceErr
		}
		if hasRec && !sameReq && hasBindErr {
			return bindErr
		}
		if hasRec && !recAuthAllowed {
			return wantErr(reasons.PermissionDenied, "")
		}
		if hasRec && !sameReq {
			return wantErr(reasons.IdempotencyKeyReused, "")
		}
		if hasRec && sameReq {
			return wantOK("REPLAY")
		}
		// Run executes steps in order; expired records already inserted k=1.
		switch stmt {
		case "bind_missing", "missing_then_unfence", "missing_then_unfence_force":
			return wantErr(reasons.ObjectNotFound, "0")
		case "ok_r":
			if expired {
				return wantErr(reasons.UniqueViolation, "0")
			}
		case "fence_plain_then_r", "fence_force_then_r":
			if expired {
				return wantErr(reasons.UniqueViolation, "1")
			}
		}
		return wantOK("OK")

	case "startJobDML":
		if hasRec && sameReq && recAuthAllowed && (fenceMatchesCurrent || unfenceSameToken) {
			return wantOK("REPLAY")
		}
		var bindErr matrixWant
		hasBindErr := false
		switch stmt {
		case "ok_r":
			if caller == "other" {
				return wantErr(reasons.PermissionDenied, "")
			}
		case "ok_other":
			if caller == "recorder" {
				return wantErr(reasons.PermissionDenied, "")
			}
		case "bind_missing":
			bindErr, hasBindErr = wantErr(reasons.ObjectNotFound, ""), true
		}
		if hasRec && !sameReq && unfenceSameToken {
			if hasBindErr {
				return bindErr
			}
			return wantErr(reasons.IdempotencyKeyReused, "")
		}
		if !fenceMatchesCurrent {
			return wantErr(reasons.TenantFenced, "")
		}
		if hasRec && !sameReq && hasBindErr {
			return bindErr
		}
		if hasRec && !recAuthAllowed {
			return wantErr(reasons.PermissionDenied, "")
		}
		if hasRec && !sameReq {
			return wantErr(reasons.IdempotencyKeyReused, "")
		}
		if hasRec && sameReq {
			return wantOK("REPLAY")
		}
		if hasBindErr {
			return bindErr
		}
		return wantOK("OK")

	case "interactive":
		// Interactive begin checks current fence and peeks any valid record:
		// own/matching-token-allowed replays or rejects before step execution;
		// non-matching fence enters admitTakeOver (also for keyless) or admitDenied.
		if fenceMatchesCurrent || unfenceSameToken {
			if hasRec && !recAuthAllowed {
				return wantErr(reasons.PermissionDenied, "")
			}
			if hasRec && !sameReq {
				return wantErr(reasons.IdempotencyKeyReused, "")
			}
			if hasRec && sameReq {
				return wantOK("REPLAY")
			}
			switch stmt {
			case "zero_commit":
				return wantOK("OK")
			case "ok_r":
				if caller == "other" {
					return wantErr(reasons.PermissionDenied, "")
				}
				if expired {
					return wantErr(reasons.UniqueViolation, "")
				}
				return wantOK("OK")
			case "ok_other":
				if caller == "recorder" {
					return wantErr(reasons.PermissionDenied, "")
				}
				return wantOK("OK")
			case "bind_missing":
				return wantErr(reasons.ObjectNotFound, "")
			case "fence_plain_then_r", "fence_force_then_r":
				if tok == "none" {
					return wantErr(reasons.InvalidRequest, "")
				}
				if caller == "other" {
					return wantErr(reasons.PermissionDenied, "")
				}
				if expired {
					return wantErr(reasons.UniqueViolation, "")
				}
				return wantOK("OK")
			case "unfence_plain", "unfence_force":
				if fence == "unfenced" {
					return wantErr(reasons.InvalidState, "")
				}
				return wantOK("OK")
			}
		}
		// Fence does not match current state and not unfenceSameToken.
		if stmt == "zero_commit" {
			return wantErr(reasons.TenantFenced, "")
		}
		// Leading FENCE/UNFENCE forms evaluate fence transition before admitDenied/take-over.
		switch stmt {
		case "fence_plain_then_r":
			if tok == "none" {
				return wantErr(reasons.InvalidRequest, "")
			}
			if fence == "fenced_ta" && tok == "tb" {
				return wantErr(reasons.TenantFenced, "")
			}
		case "fence_force_then_r":
			if tok == "none" {
				return wantErr(reasons.InvalidRequest, "")
			}
		case "unfence_plain":
			if fence == "unfenced" {
				if tok != "none" {
					return wantErr(reasons.TenantFenced, "")
				}
				return wantErr(reasons.InvalidState, "")
			}
			return wantErr(reasons.TenantFenced, "")
		case "unfence_force":
			if fence == "unfenced" {
				if tok != "none" {
					return wantErr(reasons.TenantFenced, "")
				}
				return wantErr(reasons.InvalidState, "")
			}
			if tok == "tb" {
				return wantErr(reasons.TenantFenced, "")
			}
		default:
			// For deferred non-fence steps, step-0 own auth runs before After checks admitDenied/TENANT_FENCED.
			if stmt == "ok_r" && caller == "other" {
				return wantErr(reasons.PermissionDenied, "")
			}
			if stmt == "ok_other" && caller == "recorder" {
				return wantErr(reasons.PermissionDenied, "")
			}
			return wantErr(reasons.TenantFenced, "")
		}
		if hasRec && !recAuthAllowed {
			return wantErr(reasons.PermissionDenied, "")
		}
		if hasRec {
			return wantErr(reasons.IdempotencyKeyReused, "")
		}
		if (stmt == "fence_plain_then_r" || stmt == "fence_force_then_r") && caller == "other" {
			return wantErr(reasons.PermissionDenied, "")
		}
		if expired && (stmt == "fence_plain_then_r" || stmt == "fence_force_then_r") {
			return wantErr(reasons.UniqueViolation, "")
		}
		return wantOK("OK")
	}
	panic("unexpected tenant entry: " + entry)
}

func expectedCatalogOutcome(rs, caller, stmt string) matrixWant {
	if rs == "same" {
		if caller != "other_role" {
			return wantOK("REPLAY")
		}
		if stmt == "unauth_ddl" {
			return wantErr(reasons.PermissionDenied, "")
		}
		return wantErr(reasons.PermissionDenied, "0")
	}
	// catalogSteps authorizes every incoming step before returning
	// IDEMPOTENCY_KEY_REUSED or recorded-key permission_denied; on diff it
	// also returns OBJECT_NOT_FOUND before collision.
	switch stmt {
	case "valid_ddl":
		if caller == "other_role" {
			return wantErr(reasons.PermissionDenied, "0")
		}
	case "missing_table":
		if caller == "ddl_role" || caller == "other_role" {
			return wantErr(reasons.PermissionDenied, "0")
		}
		if rs != "diff" || caller == "admin" {
			return wantErr(reasons.ObjectNotFound, "0")
		}
	case "unauth_ddl":
		if caller == "ddl_role" {
			return wantErr(reasons.PermissionDenied, "0")
		}
	case "multi_create_schema_table":
		if caller == "other_role" {
			return wantErr(reasons.PermissionDenied, "0")
		}
		if caller == "ddl_role" {
			return wantErr(reasons.PermissionDenied, "1")
		}
	default:
		panic(fmt.Sprintf("unexpected catalog cell: %s/%s/%s", rs, caller, stmt))
	}
	if rs == "diff" {
		if caller == "other_role" {
			return wantErr(reasons.PermissionDenied, "")
		}
		return wantErr(reasons.IdempotencyKeyReused, "")
	}
	return wantOK("OK")
}

func TestAdmissionMatrix(t *testing.T) {
	rows := collectAdmissionMatrix(t)
	byID := make(map[string]matrixOutcome, len(rows))
	for _, r := range rows {
		if _, dup := byID[r.ID]; dup {
			t.Fatalf("duplicate matrix cell ID %q", r.ID)
		}
		byID[r.ID] = r
	}

	checked := make(map[string]bool, len(byID))
	want := func(id string, w matrixWant) {
		t.Helper()
		got, ok := byID[id]
		if !ok {
			t.Fatalf("missing matrix cell %q", id)
		}
		checked[id] = true
		if got.Outcome != w.outcome || got.Code != w.code || got.Reason != w.reason || got.StepIndex != w.stepIdx {
			t.Errorf("%s = (%s, code=%q, reason=%q, step=%q, msg=%q), want (%s, code=%q, reason=%q, step=%q)",
				id, got.Outcome, got.Code, got.Reason, got.StepIndex, got.Message, w.outcome, w.code, w.reason, w.stepIdx)
		}
	}

	// Assert EVERY tenant cell (2205 cells) via the admission rule model. The
	// axes are written out here, so a cell that collection drops is missing.
	for _, ax := range []struct {
		entry string
		stmts []string
	}{
		{"execTx", []string{
			"ok_r", "ok_other", "bind_missing", "fence_replace_null", "unfence_plain", "unfence_force",
			"missing_then_unfence", "missing_then_unfence_force", "fence_plain_then_r", "fence_force_then_r",
		}},
		{"startJobDML", []string{"ok_r", "ok_other", "bind_missing"}},
		{"interactive", []string{
			"zero_commit", "ok_r", "ok_other", "bind_missing", "fence_plain_then_r", "fence_force_then_r",
			"unfence_plain", "unfence_force",
		}},
	} {
		for _, ft := range []struct{ fence, tok string }{
			{"unfenced", "none"},
			{"unfenced", "ta"},
			{"fenced_ta", "none"},
			{"fenced_ta", "ta"},
			{"fenced_ta", "tb"},
		} {
			for _, rs := range []string{"keyless", "fresh", "expired", "same_unfenced", "same_ta", "diff_unfenced", "diff_ta"} {
				for _, caller := range []string{"recorder", "other", "loopback"} {
					for _, st := range ax.stmts {
						id := fmt.Sprintf("tenant/%s/%s/%s/%s/%s/%s", ax.entry, ft.fence, ft.tok, rs, caller, st)
						want(id, expectedTenantOutcome(ax.entry, ft.fence, ft.tok, rs, caller, st))
					}
				}
			}
		}
	}

	// Assert EVERY catalog cell (96 cells).
	for _, rs := range []string{"keyless", "fresh", "expired", "same", "diff"} {
		for _, caller := range []string{"admin", "ddl_role", "other_role", "loopback"} {
			for _, st := range []string{"valid_ddl", "missing_table", "unauth_ddl", "multi_create_schema_table"} {
				id := fmt.Sprintf("catalog/ExecuteCatalogTx/%s/%s/%s", rs, caller, st)
				want(id, expectedCatalogOutcome(rs, caller, st))
			}
		}
	}
	want("catalog/globalExecuteTx/same_owner", wantOK("REPLAY"))
	want("catalog/globalExecuteTx/diff_owner", wantErr(reasons.IdempotencyKeyReused, ""))
	want("catalog/globalExecuteTx/diff_owner_missing", wantErr(reasons.ObjectNotFound, "0"))
	want("catalog/globalExecuteTx/same_other_unauth_stmt", wantErr(reasons.PermissionDenied, "0"))
	want("catalog/globalExecuteTx/diff_other_auth_stmt", wantErr(reasons.PermissionDenied, ""))

	want("catalog/globalStartJobDML/same_owner", wantOK("REPLAY"))
	want("catalog/globalStartJobDML/diff_owner", wantErr(reasons.IdempotencyKeyReused, ""))
	want("catalog/globalStartJobDML/diff_owner_missing", wantErr(reasons.ObjectNotFound, ""))
	want("catalog/globalStartJobDML/diff_other_auth_stmt", wantErr(reasons.PermissionDenied, ""))
	want("catalog/globalStartJobDML/same_other_unauth_stmt", wantErr(reasons.PermissionDenied, ""))

	want("catalog/globalInteractive/same_owner", wantOK("REPLAY"))

	want("catalog/startJobDDL/same_owner", wantOK("REPLAY"))
	want("catalog/startJobDDL/diff_owner_same_tbl", wantErr(reasons.IdempotencyKeyReused, ""))
	want("catalog/startJobDDL/diff_owner_missing", wantErr(reasons.ObjectNotFound, ""))
	want("catalog/startJobDDL/diff_other_auth_stmt", wantErr(reasons.PermissionDenied, ""))
	want("catalog/startJobDDL/same_other_unauth_stmt", wantErr(reasons.PermissionDenied, ""))

	// Targeted deltas.
	want("targeted/execTx/step1AuthBeatsStep0Bind", wantErr(reasons.PermissionDenied, "1"))
	want("targeted/execTx/fenceReplaceNullBeatsStep1Bind", wantErr(reasons.InvalidValue, "0"))
	want("targeted/interactive/keylessFenceBeatsBind", wantErr(reasons.TenantFenced, ""))
	want("targeted/startJobDML/renamedTableReplay", wantOK("REPLAY"))
	want("targeted/crossRPC/execTxToInteractive", wantErr(reasons.IdempotencyKeyReused, ""))
	want("targeted/crossRPC/execTxToStartJobDML", wantErr(reasons.IdempotencyKeyReused, ""))
	want("targeted/startJobDML/loopbackKeyReused", wantErr(reasons.IdempotencyKeyReused, ""))
	want("targeted/startJobDML/activeSlotSameKeyReplay", wantOK("REPLAY"))

	// 9-pair Meta collision matrix + negative controls.
	for _, rec := range []string{"ExecuteCatalogTx", "StartJobDDL", "StartJobCross"} {
		for _, inc := range []string{"ExecuteCatalogTx", "StartJobDDL", "StartJobCross"} {
			wantAny := reasons.IdempotencyKeyReused
			if rec == "StartJobCross" {
				wantAny = reasons.PermissionDenied
			}
			want("metaCollision/creatorAny/"+rec+"->"+inc, wantErr(wantAny, ""))

			wantOnly := reasons.IdempotencyKeyReused
			if rec == "StartJobCross" || inc == "StartJobCross" {
				wantOnly = reasons.PermissionDenied
			}
			want("metaCollision/creatorOnly/"+rec+"->"+inc, wantErr(wantOnly, ""))
		}
	}
	want("metaCollision/sameCross/creatorAny", wantErr(reasons.PermissionDenied, ""))
	want("metaCollision/sameCross/creatorOnly", wantErr(reasons.PermissionDenied, ""))

	// Query-only rejection has no stepIndex metadata.
	for _, name := range []string{"select", "explain_select", "explain_insert"} {
		for _, state := range []string{"no_record", "same", "diff", "fenced", "no_select_priv", "missing_table"} {
			want("queryOnly/"+name+"/"+state, wantErr(reasons.InvalidRequest, ""))
		}
	}
	want("queryOnly/select_and_zero_delete/no_record", wantOK("OK"))
	want("queryOnly/select_and_zero_delete/same", wantOK("REPLAY"))
	want("queryOnly/select_and_zero_delete/diff", wantErr(reasons.IdempotencyKeyReused, ""))
	want("queryOnly/select_and_zero_delete/fenced", wantErr(reasons.TenantFenced, ""))
	want("queryOnly/select_and_zero_delete/no_select_priv", wantErr(reasons.PermissionDenied, "1"))
	want("queryOnly/select_and_zero_delete/missing_table", wantErr(reasons.ObjectNotFound, "1"))

	// Online DDL 5 shapes + backfill column variants & stages + negative controls.
	for _, name := range []string{"addIndex", "addUnique", "addCheck", "addLink", "addColStored", "addColUUIDv7", "addColUUIDv4", "addColAutoInc"} {
		want("onlineDDL/"+name+"/keyless", wantErr(reasons.JobInProgress, ""))
		want("onlineDDL/"+name+"/freshKey", wantErr(reasons.JobInProgress, ""))
		want("onlineDDL/"+name+"/mismatchedKey", wantErr(reasons.IdempotencyKeyReused, ""))
		want("onlineDDL/"+name+"/sameKey", wantOK("REPLAY"))
		if jid := byID["onlineDDL/"+name+"/keyless"].Metadata["jobId"]; jid == "" {
			t.Errorf("onlineDDL/%s/keyless missing jobId metadata", name)
		}
	}
	for _, name := range []string{"addColStored", "addColUUIDv7", "addColUUIDv4", "addColAutoInc"} {
		want("onlineDDL/"+name+"/dryRunKeyless", wantErr(reasons.JobInProgress, ""))
	}
	want("onlineDDL/addColStored/changedDefKeyless", wantErr(reasons.JobInProgress, ""))
	want("onlineDDL/addColStored/writeOnlyKeyless", wantErr(reasons.JobInProgress, ""))
	want("onlineDDL/addColStored/writeOnlyMismatchedKey", wantErr(reasons.IdempotencyKeyReused, ""))
	want("onlineDDL/addColStored/pausedWriteOnlyKeyless", wantErr(reasons.JobInProgress, ""))
	want("onlineDDL/addColStored/pausedWriteOnlyMismatchedKey", wantErr(reasons.IdempotencyKeyReused, ""))
	want("onlineDDL/neg/immediateAddColDuringBackfill", wantErr(reasons.ObjectAlreadyExists, "0"))
	want("onlineDDL/neg/immediateAddColPausedWriteOnly", wantErr(reasons.ObjectAlreadyExists, "0"))
	want("onlineDDL/neg/ordinaryDupColDuringJob", wantErr(reasons.ObjectAlreadyExists, ""))
	want("onlineDDL/neg/ordinaryDupColDuringAddIndex", wantErr(reasons.ObjectAlreadyExists, ""))
	want("onlineDDL/neg/missingColSetDataType", wantErr(reasons.ObjectNotFound, ""))

	// Interactive admitDenied expiry & re-grant.
	want("admitDenied/expiredBeforeReplace", wantErr(reasons.PermissionDenied, ""))
	want("admitDenied/regrantedBeforeReplace", wantErr(reasons.PermissionDenied, ""))

	if len(checked) != len(byID) {
		var missing []string
		for id := range byID {
			if !checked[id] {
				missing = append(missing, id)
			}
		}
		slices.Sort(missing)
		t.Fatalf("%d unasserted matrix cells: %v", len(missing), missing)
	}

	// Bidirectional equivalence driven from fresh: whenever caller own-auth
	// (permission_denied) or tenant fence (TENANT_FENCED / INVALID_STATE)
	// rejects a cell on fresh, every recorded state must produce the exact same
	// normalized (Code, Reason, Metadata, Message), excluding only fast-replay
	// and post-UNFENCE same-token Allowed !SameRequest.
	permCode := reasons.PermissionDenied.Code().String()
	recordedStates := []string{"expired", "same_unfenced", "same_ta", "diff_unfenced", "diff_ta"}
	for _, fresh := range rows {
		if !strings.HasPrefix(fresh.Group, "tenant/") || fresh.Outcome != "ERR" {
			continue
		}
		parts := strings.Split(fresh.ID, "/")
		if len(parts) != 7 || parts[4] != "fresh" {
			continue
		}
		if fresh.Code != permCode && fresh.Reason != reasons.TenantFenced.Reason() && fresh.Reason != reasons.InvalidState.Reason() {
			continue
		}
		fence, tok, caller := parts[2], parts[3], parts[5]
		recAuthAllowed := caller != "other"
		fenceMatchesCurrent := (fence == "unfenced" && tok == "none") || (fence == "fenced_ta" && tok == "ta")
		nf := stableMatrixOutcome(fresh)
		for _, rs := range recordedStates {
			recID := strings.Join([]string{parts[0], parts[1], fence, tok, rs, caller, parts[6]}, "/")
			rec, ok := byID[recID]
			if !ok {
				t.Fatalf("missing recorded matrix cell %q for fresh %q", recID, fresh.ID)
			}
			sameReq := rs == "same_unfenced" || rs == "same_ta"
			postUnfenceSameToken := fence == "unfenced" && tok == "ta" && (rs == "same_ta" || rs == "diff_ta") && recAuthAllowed
			// Documented fast-replay exception.
			if sameReq && recAuthAllowed && (fenceMatchesCurrent || postUnfenceSameToken) {
				continue
			}
			// Documented post-UNFENCE same-token Allowed !SameRequest exception.
			if fence == "unfenced" && tok == "ta" && rs == "diff_ta" && recAuthAllowed {
				continue
			}
			// Interactive sessions check a valid recorded key at BeginTx before
			// receiving statements (admitOwn) or immediately after a deferred
			// leading fence step (admitDenied), so those cases intentionally
			// return the recorded-key error instead of a later step error.
			if parts[1] == "interactive" && rs != "expired" && fresh.Reason != reasons.TenantFenced.Reason() {
				if fenceMatchesCurrent || postUnfenceSameToken {
					continue
				}
				if (parts[6] == "fence_plain_then_r" || parts[6] == "fence_force_then_r") && !recAuthAllowed {
					continue
				}
			}
			nr := stableMatrixOutcome(rec)
			if nr.Code != nf.Code || nr.Reason != nf.Reason || nr.Message != nf.Message || !maps.Equal(nr.Metadata, nf.Metadata) {
				t.Errorf("equivalence mismatch %s vs %s:\n  fresh=%+v\n  rec=%+v", fresh.ID, recID, nf, nr)
			}
		}
	}
}

func TestAdmissionJobPrivilegeInvariant(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TENANT TYPE tk_string AS STRING"),
		step("CREATE TABLE parent (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE t (tn tk_string, id INT64, k INT64, s STRING, ns Nullable(STRING), PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE t_src (tn tk_string, id INT64, k INT64, s STRING, ns Nullable(STRING), PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE g (id INT64, k INT64, pid INT64, PRIMARY KEY (id), INDEX (pid))"),
		step("CREATE TABLE g_src (id INT64, k INT64, pid INT64, PRIMARY KEY (id), INDEX (pid))"),
		step("CREATE TABLE g_chk (id INT64, k INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), CONSTRAINT u_k UNIQUE (k))"),
		step("CREATE QUEUE q_del (id INT64)"),
	)
	tn, err := tkString(l, "inv-1")
	if err != nil {
		t.Fatal(err)
	}
	hasJob := func(entries []idempotency.PrivilegeEntry) bool {
		return slices.ContainsFunc(entries, func(e idempotency.PrivilegeEntry) bool {
			return e.Match(idempotency.PrivilegeTargetCases[bool]{
				Admin:      func() bool { return false },
				Instance:   func(p authz.Privilege) bool { return p == authz.PrivJob },
				Schema:     func(p authz.Privilege, _ ids.ObjectID) bool { return p == authz.PrivJob },
				TenantType: func(p authz.Privilege, _ ids.TenantTypeID) bool { return p == authz.PrivJob },
				Object: func(_ idempotency.PrivilegeTargetKind, p authz.Privilege, _, _ ids.ObjectID) bool {
					return p == authz.PrivJob
				},
				SystemView: func(_ systemviews.View) bool { return false },
			})
		})
	}
	recordPrivs := func(sql string, reqTn tenant.Key, isCatalog bool) []idempotency.PrivilegeEntry {
		t.Helper()
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		snap, err := l.sharedRefs.TenantSnapshot(t.Context(), reqTn, 0)
		if err != nil {
			t.Fatalf("snapshot %q: %v", sql, err)
		}
		tx := l.newTxWithShared(snap, nil, newRequest(t.Context(), reqTn))
		defer func() {
			if cerr := tx.Close(); cerr != nil {
				t.Errorf("close tx for %q: %v", sql, cerr)
			}
		}()
		scan := func(lower, upper []byte, fn func(key, value []byte) error) error {
			return tx.Scan(nil, lower, upper, fn)
		}
		cp, berr := l.plans.LookupPlanWithScan(tx, scan, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil)
		if berr != nil {
			t.Fatalf("bind %q: %v", sql, berr)
		}
		entries, _, rerr := resolvePrivilegeEntries(tx.Catalog(), reqTn, isCatalog, cp.Bound, parsed.Statement.Kind())
		if rerr != nil {
			t.Fatalf("resolve %q: %v", sql, rerr)
		}
		return entries
	}
	// DML job shapes MUST always record JOB privilege.
	dmlCases := []struct {
		sql       string
		tn        tenant.Key
		isCatalog bool
	}{
		{"START JOB UPDATE t SET k = 1 WHERE k = 2", tn, false},
		{"START JOB DELETE FROM t WHERE k = 2", tn, false},
		{"START JOB INSERT INTO t (id, k, s) SELECT id, k, s FROM t_src", tn, false},
		{"START JOB UPDATE g SET k = 1 WHERE k = 2", tenant.Key{}, false},
		{"START JOB DELETE FROM g WHERE k = 2", tenant.Key{}, false},
		{"START JOB INSERT INTO g (id, k, pid) SELECT id, k, pid FROM g_src", tenant.Key{}, false},
		{"START JOB CROSS TENANT UPDATE t SET k = 1 WHERE k = 2", tenant.Key{}, true},
		{"START JOB CROSS TENANT DELETE FROM t WHERE k = 2", tenant.Key{}, true},
		{"START JOB CROSS TENANT INSERT INTO t (id, k, s) SELECT id, k, s FROM t_src", tenant.Key{}, true},
	}
	for _, tc := range dmlCases {
		entries := recordPrivs(tc.sql, tc.tn, tc.isCatalog)
		if !hasJob(entries) {
			t.Errorf("DML job %q resolved privileges missing JOB: %+v", tc.sql, entries)
		}
	}
	// DDL job shapes MUST never record JOB privilege.
	ddlCases := []string{
		"START JOB ALTER TABLE g ADD INDEX (k)",
		"START JOB ALTER TABLE g ADD CONSTRAINT u_k UNIQUE (k)",
		"START JOB ALTER TABLE g ADD CONSTRAINT c_k CHECK (k >= 0)",
		"START JOB ALTER TABLE g ADD COLUMN gen INT64 AS (k + 1) STORED",
		"START JOB ALTER TABLE g ADD COLUMN u7 UUID DEFAULT uuidv7()",
		"START JOB ALTER TABLE g ADD COLUMN ai INT64 AUTO_INCREMENT",
		"START JOB ALTER TABLE g ADD LINK p (pid) TO parent (id) ENFORCED",
		"START JOB ALTER TABLE g ADD ON DELETE EMIT INTO q_del (id) VALUES (id)",
		"START JOB ALTER TABLE g_chk REBUILD CONSTRAINT u_k",
		"START JOB ALTER TABLE g REBUILD INDEX (pid)",
		"START JOB ALTER TABLE t ALTER COLUMN ns SET DATA TYPE STRING",
		"START JOB ALTER TABLE t ALTER COLUMN s SET DATA TYPE tk_string",
	}
	for _, sql := range ddlCases {
		entries := recordPrivs(sql, tenant.Key{}, true)
		if hasJob(entries) {
			t.Errorf("DDL job %q resolved privileges unexpectedly contain JOB: %+v", sql, entries)
		}
	}
	// Also verify a committed DML StartJob record on disk actually stores JOB,
	// and a committed DDL StartJob record does not.
	var stored string
	dmlRes, _, err := l.StartJob(t.Context(), StartJobRequest{
		Tenant:    tn,
		SQL:       "START JOB UPDATE t SET k = 2 WHERE k = 999",
		Key:       startJobKey("inv-dml", time.Hour, 0x11, &stored),
		Cap:       internalcap.MintLoopbackJob(),
		SetResult: func(jid string) { stored = jid },
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustKillJob(t, l, tn, fencetoken.Digest{}, dmlRes.JobID)
	rkDML, err := idempotency.RecordKey(tn, "inv-dml")
	if err != nil {
		t.Fatal(err)
	}
	rawDML, found, err := lastStateOf(t, l).Get(rkDML)
	if err != nil || !found {
		t.Fatalf("dml record lookup = (found=%v, err=%v)", found, err)
	}
	recDML, err := idempotency.DecodeRecord(rawDML)
	if err != nil {
		t.Fatal(err)
	}
	if recordAllowsDDLSchemaFallback(recDML) {
		t.Fatal("recordAllowsDDLSchemaFallback(DML StartJob) = true, want false")
	}

	ddlRes, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL:       "START JOB ALTER TABLE g ADD INDEX (k)",
		Key:       startJobKey("inv-ddl", time.Hour, 0x12, &stored),
		Cap:       internalcap.MintLoopbackJob(),
		SetResult: func(jid string) { stored = jid },
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustKillJob(t, l, tenant.Key{}, fencetoken.Digest{}, ddlRes.JobID)
	rkDDL, err := idempotency.RecordKey(tenant.Key{}, "inv-ddl")
	if err != nil {
		t.Fatal(err)
	}
	rawDDL, found, err := lastStateOf(t, l).Get(rkDDL)
	if err != nil || !found {
		t.Fatalf("ddl record lookup = (found=%v, err=%v)", found, err)
	}
	recDDL, err := idempotency.DecodeRecord(rawDDL)
	if err != nil {
		t.Fatal(err)
	}
	if !recordAllowsDDLSchemaFallback(recDDL) {
		t.Fatal("recordAllowsDDLSchemaFallback(DDL StartJob) = false, want true")
	}

	// Verify CROSS TENANT DML StartJob record also denies dropped-schema CREATE SCHEMA fallback.
	var crossStored string
	crossRes, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL:       "START JOB CROSS TENANT UPDATE t SET k = 3 WHERE k = 999",
		Key:       startJobKey("inv-cross", time.Hour, 0x13, &crossStored),
		Cap:       internalcap.MintLoopbackJob(),
		SetResult: func(jid string) { crossStored = jid },
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustKillJob(t, l, tenant.Key{}, fencetoken.Digest{}, crossRes.JobID)
	rkCross, err := idempotency.RecordKey(tenant.Key{}, "inv-cross")
	if err != nil {
		t.Fatal(err)
	}
	rawCross, found, err := lastStateOf(t, l).Get(rkCross)
	if err != nil || !found {
		t.Fatalf("cross record lookup = (found=%v, err=%v)", found, err)
	}
	recCross, err := idempotency.DecodeRecord(rawCross)
	if err != nil {
		t.Fatal(err)
	}
	if recordAllowsDDLSchemaFallback(recCross) {
		t.Fatal("recordAllowsDDLSchemaFallback(CROSS TENANT StartJob) = true, want false")
	}
}

// TestOnlineDDLSlotErrorsReusedKey verifies that every reachable online DDL
// slot-occupancy site on START JOB wraps JOB_IN_PROGRESS in SlotError so a
// mismatched authorized resend returns IDEMPOTENCY_KEY_REUSED, and verifies
// that an ordinary duplicate ADD COLUMN against a column being indexed fails
// with OBJECT_ALREADY_EXISTS instead of JOB_IN_PROGRESS.
func TestOnlineDDLSlotErrorsReusedKey(t *testing.T) {
	t.Run("tablePendingAndRebuildSites", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l,
			step("CREATE TENANT TYPE tk_string AS STRING"),
			step("CREATE QUEUE q_del (id INT64)"),
			step("CREATE TABLE t (id INT64, k INT64, v INT64, s STRING, ns Nullable(STRING), PRIMARY KEY (id), INDEX (k), CONSTRAINT u_k UNIQUE (k))"),
		)
		var out string
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL:       "START JOB ALTER TABLE t ADD CONSTRAINT u_v UNIQUE (v)",
			Key:       startJobKey("k", time.Hour, 1, &out),
			Cap:       internalcap.MintLoopbackJob(),
			SetResult: func(j string) { out = j },
		}, nil); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			sql  string
		}{
			{"addColumnBehindOtherJob", "START JOB ALTER TABLE t ADD COLUMN g INT64 AS (k + 1) STORED"},
			{"setDataTypeTableWide", "START JOB ALTER TABLE t ALTER COLUMN ns SET DATA TYPE STRING"},
			{"setDataTypeColumn", "START JOB ALTER TABLE t ALTER COLUMN v SET DATA TYPE Nullable(INT64)"},
			{"addOnDelete", "START JOB ALTER TABLE t ADD ON DELETE EMIT INTO q_del (id) VALUES (id)"},
			{"rebuildIndex", "START JOB ALTER TABLE t REBUILD INDEX (k)"},
			{"rebuildConstraintPublic", "START JOB ALTER TABLE t REBUILD CONSTRAINT u_k"},
			{"rebuildConstraintPending", "START JOB ALTER TABLE t REBUILD CONSTRAINT u_v"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: tc.sql, Cap: internalcap.MintLoopbackJob()}, nil)
				wantCodeReason(t, "keyless", err, reasons.JobInProgress)
				var s2 string
				_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: tc.sql, Key: startJobKey("k", time.Hour, 2, &s2), Cap: internalcap.MintLoopbackJob()}, nil)
				wantCodeReason(t, "reused key", err, reasons.IdempotencyKeyReused)
			})
		}
	})

	t.Run("alterColumnOfJobNonPublicColumn", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l, step("CREATE TABLE t (id INT64, k INT64, PRIMARY KEY (id))"))
		var out string
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL:       "START JOB ALTER TABLE t ADD COLUMN g INT64 AS (k + 1) STORED",
			Key:       startJobKey("k", time.Hour, 1, &out),
			Cap:       internalcap.MintLoopbackJob(),
			SetResult: func(j string) { out = j },
		}, nil); err != nil {
			t.Fatal(err)
		}
		sql := "START JOB ALTER TABLE t ALTER COLUMN g SET DATA TYPE Nullable(INT64)"
		_, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		wantCodeReason(t, "keyless", err, reasons.JobInProgress)
		var s2 string
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Key: startJobKey("k", time.Hour, 2, &s2), Cap: internalcap.MintLoopbackJob()}, nil)
		wantCodeReason(t, "reused key", err, reasons.IdempotencyKeyReused)
	})

	t.Run("addLinkTargetPendingUniqueRebuild", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l,
			step("CREATE TABLE parent (id INT64, k INT64, PRIMARY KEY (id), CONSTRAINT u_k UNIQUE (k))"),
			step("CREATE TABLE child (id INT64, pk INT64, PRIMARY KEY (id), INDEX (pk))"),
		)
		var out string
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL:       "START JOB ALTER TABLE parent REBUILD CONSTRAINT u_k",
			Key:       startJobKey("k", time.Hour, 1, &out),
			Cap:       internalcap.MintLoopbackJob(),
			SetResult: func(j string) { out = j },
		}, nil); err != nil {
			t.Fatal(err)
		}
		sql := "START JOB ALTER TABLE child ADD LINK p (pk) TO parent (k) ENFORCED"
		_, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		wantCodeReason(t, "keyless", err, reasons.JobInProgress)
		var s2 string
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Key: startJobKey("k", time.Hour, 2, &s2), Cap: internalcap.MintLoopbackJob()}, nil)
		wantCodeReason(t, "reused key", err, reasons.IdempotencyKeyReused)
	})

	t.Run("addLinkTargetPendingSetDataType", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l,
			step("CREATE TENANT TYPE tk_string AS STRING"),
			step("CREATE TABLE parent (id INT64, s STRING, PRIMARY KEY (id), CONSTRAINT u_s UNIQUE (s))"),
			step("CREATE TABLE child (id INT64, sk STRING, PRIMARY KEY (id), INDEX (sk))"),
		)
		var out string
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL:       "START JOB ALTER TABLE parent ALTER COLUMN s SET DATA TYPE tk_string",
			Key:       startJobKey("k", time.Hour, 1, &out),
			Cap:       internalcap.MintLoopbackJob(),
			SetResult: func(j string) { out = j },
		}, nil); err != nil {
			t.Fatal(err)
		}
		sql := "START JOB ALTER TABLE child ADD LINK p (sk) TO parent (s) ENFORCED"
		_, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		wantCodeReason(t, "keyless", err, reasons.JobInProgress)
		var s2 string
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Key: startJobKey("k", time.Hour, 2, &s2), Cap: internalcap.MintLoopbackJob()}, nil)
		wantCodeReason(t, "reused key", err, reasons.IdempotencyKeyReused)
	})

	t.Run("setDataTypeWriteOnlyIncomingLink", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l,
			step("CREATE TENANT TYPE tk_string AS STRING"),
			step("CREATE TABLE parent (id INT64, s STRING, PRIMARY KEY (id), CONSTRAINT u_s UNIQUE (s))"),
			step("CREATE TABLE child (id INT64, sk STRING, PRIMARY KEY (id), INDEX (sk))"),
		)
		var out string
		first, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL:       "START JOB ALTER TABLE child ADD LINK p (sk) TO parent (s) ENFORCED",
			Key:       startJobKey("k", time.Hour, 1, &out),
			Cap:       internalcap.MintLoopbackJob(),
			SetResult: func(j string) { out = j },
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		parent := mustTable(t, l, "parent")
		hasWriteOnly := slices.ContainsFunc(parent.IncomingTableLinks, func(in catalog.IncomingTableLink) bool {
			return in.Stage == catalog.StageWriteOnly
		})
		if !hasWriteOnly {
			coord := NewJobCoordinator(l)
			if _, perr := coord.PromoteDDLJob(t.Context(), mustParseJobID(t, first.JobID), mustTable(t, l, "child").ID, catalog.StageDeleteOnly); perr != nil {
				t.Fatalf("promote ADD LINK to WRITE_ONLY: %v", perr)
			}
		}
		sql := "START JOB ALTER TABLE parent ALTER COLUMN s SET DATA TYPE tk_string"
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		wantCodeReason(t, "keyless", err, reasons.JobInProgress)
		var s2 string
		_, _, err = l.StartJob(t.Context(), StartJobRequest{SQL: sql, Key: startJobKey("k", time.Hour, 2, &s2), Cap: internalcap.MintLoopbackJob()}, nil)
		wantCodeReason(t, "reused key", err, reasons.IdempotencyKeyReused)
	})

	t.Run("ordinaryDuplicateColumnDuringAddIndexOnSameColumn", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l, step("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id))"))
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB ALTER TABLE t ADD INDEX (v)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		_, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB ALTER TABLE t ADD COLUMN v INT64",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		wantCodeReason(t, "duplicate of indexed column", err, reasons.ObjectAlreadyExists)
	})
}

type readRecordingAdjudicator struct {
	Adjudicator
	reads [][]commitrequest.Range
}

func (a *readRecordingAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	a.reads = append(a.reads, slices.Clone(req.Reads))
	return a.Adjudicator.Commit(ctx, req)
}

func hasPointRead(batches [][]commitrequest.Range, key []byte) bool {
	want := commitrequest.Point(key)
	for _, rs := range batches {
		for _, r := range rs {
			if string(r.Lower) == string(want.Lower) && string(r.Upper) == string(want.Upper) {
				return true
			}
		}
	}
	return false
}

func hasPrefixRead(batches [][]commitrequest.Range, prefix []byte) bool {
	for _, rs := range batches {
		for _, r := range rs {
			if strings.HasPrefix(string(r.Lower), string(prefix)) {
				return true
			}
		}
	}
	return false
}

// TestAdmissionRunRecordsKeyOCCRead verifies that every keyed Run records the
// idempotency key record read on the commit request for OCC conflict detection,
// and that keyless Run records no idempotency key read.
func TestAdmissionRunRecordsKeyOCCRead(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TENANT TYPE tk_string AS STRING"),
		step("CREATE TABLE r (tn tk_string, k INT64, v Nullable(INT64), PRIMARY KEY (k)) TENANT KEY (tn)"),
		step("CREATE TABLE g (id INT64, k INT64, PRIMARY KEY (id))"),
	)
	tn, err := tkString(l, "occ-1")
	if err != nil {
		t.Fatal(err)
	}
	ktn := keyspace.ForTenant(tn.TypeID(), "occ-1")
	tnPrefix, err := keyspace.IdempotencyKeyPrefix(ktn)
	if err != nil {
		t.Fatal(err)
	}
	noTnPrefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	origAdj := l.adj
	rec := &readRecordingAdjudicator{Adjudicator: origAdj}
	l.adj = rec
	defer func() { l.adj = origAdj }()

	assertKeyed := func(t *testing.T, keyTn tenant.Key, keyName string, fn func()) {
		t.Helper()
		rec.reads = nil
		fn()
		rk, rerr := idempotency.RecordKey(keyTn, keyName)
		if rerr != nil {
			t.Fatal(rerr)
		}
		if !hasPointRead(rec.reads, rk) {
			t.Fatalf("commit Reads missing idempotency key point read for %q (batches=%d)", keyName, len(rec.reads))
		}
	}
	assertKeyless := func(t *testing.T, prefix []byte, fn func()) {
		t.Helper()
		rec.reads = nil
		fn()
		if hasPrefixRead(rec.reads, prefix) {
			t.Fatalf("keyless commit Reads unexpectedly contained idempotency key prefix")
		}
	}

	t.Run("executeTxKeyed", func(t *testing.T) {
		assertKeyed(t, tn, "k-occ-tx", func() {
			var out string
			if _, _, err := l.ExecuteBatch(t.Context(), Batch{
				Tenant: tn,
				Steps:  []Step{step("INSERT INTO r (k) VALUES (1)")},
				Key:    startJobKey("k-occ-tx", time.Hour, 1, &out),
				Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
			}); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("executeTxKeyless", func(t *testing.T) {
		assertKeyless(t, tnPrefix, func() {
			if _, _, err := l.ExecuteBatch(t.Context(), Batch{
				Tenant: tn,
				Steps:  []Step{step("INSERT INTO r (k) VALUES (2)")},
				Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
			}); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("executeCatalogTxKeyed", func(t *testing.T) {
		assertKeyed(t, tenant.Key{}, "k-occ-cat", func() {
			var out string
			if _, _, err := l.ExecuteBatch(t.Context(), Batch{
				Steps: []Step{step("CREATE TABLE occ_cat_t (id INT64, PRIMARY KEY (id))")},
				Key:   startJobKey("k-occ-cat", time.Hour, 2, &out),
				Auth:  CatalogBatch(internalcap.MintLoopbackCatalogTx()),
			}); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("startJobDMLKeyed", func(t *testing.T) {
		assertKeyed(t, tn, "k-occ-dml", func() {
			var out string
			res, _, err := l.StartJob(t.Context(), StartJobRequest{
				Tenant:    tn,
				SQL:       "START JOB UPDATE r SET v = 1 WHERE k = 999",
				Key:       startJobKey("k-occ-dml", time.Hour, 3, &out),
				Cap:       internalcap.MintLoopbackJob(),
				SetResult: func(j string) { out = j },
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			mustKillJob(t, l, tn, fencetoken.Digest{}, res.JobID)
		})
	})
	t.Run("startJobDMLKeyless", func(t *testing.T) {
		assertKeyless(t, tnPrefix, func() {
			res, _, err := l.StartJob(t.Context(), StartJobRequest{
				Tenant: tn,
				SQL:    "START JOB UPDATE r SET v = 2 WHERE k = 999",
				Cap:    internalcap.MintLoopbackJob(),
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			mustKillJob(t, l, tn, fencetoken.Digest{}, res.JobID)
		})
	})
	t.Run("startJobDDLKeyed", func(t *testing.T) {
		assertKeyed(t, tenant.Key{}, "k-occ-ddl", func() {
			var out string
			res, _, err := l.StartJob(t.Context(), StartJobRequest{
				SQL:       "START JOB ALTER TABLE g ADD INDEX (k)",
				Key:       startJobKey("k-occ-ddl", time.Hour, 4, &out),
				Cap:       internalcap.MintLoopbackJob(),
				SetResult: func(j string) { out = j },
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			mustKillJob(t, l, tenant.Key{}, fencetoken.Digest{}, res.JobID)
		})
	})
	t.Run("startJobCrossTenantDMLKeyed", func(t *testing.T) {
		assertKeyed(t, tenant.Key{}, "k-occ-cross", func() {
			var out string
			res, _, err := l.StartJob(t.Context(), StartJobRequest{
				SQL:       "START JOB CROSS TENANT UPDATE r SET v = 3 WHERE k = 999",
				Key:       startJobKey("k-occ-cross", time.Hour, 5, &out),
				Cap:       internalcap.MintLoopbackJob(),
				SetResult: func(j string) { out = j },
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			mustKillJob(t, l, tenant.Key{}, fencetoken.Digest{}, res.JobID)
		})
	})
	t.Run("startJobCrossTenantDMLKeyless", func(t *testing.T) {
		assertKeyless(t, noTnPrefix, func() {
			res, _, err := l.StartJob(t.Context(), StartJobRequest{
				SQL: "START JOB CROSS TENANT UPDATE r SET v = 4 WHERE k = 999",
				Cap: internalcap.MintLoopbackJob(),
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			mustKillJob(t, l, tenant.Key{}, fencetoken.Digest{}, res.JobID)
		})
	})
}
