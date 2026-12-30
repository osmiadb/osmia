package queryprocessor

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type encodedRowCells map[string][]byte

func (m encodedRowCells) Lookup(key []byte) ([]byte, bool, error) {
	val, ok := m[string(key)]
	return val, ok, nil
}

func queryAllRows(t *testing.T, l *Processor, tn tenant.Key, sql string) [][]types.Value {
	t.Helper()
	var qr queryRows
	if err := l.Query(t.Context(), tn, sql, nil, &qr); err != nil {
		t.Fatalf("Query(%q): %v", sql, err)
	}
	return qr.Rows
}

func TestOnlineAddOnDeleteValidationMetadataAndPrivilege(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE QUEUE od_q (id INT64, body STRING, CONSTRAINT body_ok CHECK (body <> 'bad'))"),
		step("CREATE TABLE od_t (id INT64, body Nullable(STRING), PRIMARY KEY (id))"),
		step("CREATE ROLE r_od"),
		step("GRANT ALTER ON SCHEMA public TO r_od"),
		step("GRANT EMIT ON QUEUE public.od_q TO r_od"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO od_t (id, body) VALUES (1, 'ok')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE od_t ADD ON DELETE h_val EMIT INTO od_q (id, body) VALUES (id, body)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatalf("StartJob ADD ON DELETE: %v", err)
	}
	jid, err := ids.ParseJobID(res.JobID)
	if err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("ListShardPendingDDL = (%+v, %v), want 1 task", tasks, err)
	}
	if _, ok := tasks[0].Target.(ValidateOnDeleteTarget); !ok {
		t.Fatalf("task target = %T, want ValidateOnDeleteTarget", tasks[0].Target)
	}

	// Valid row commits only job progress (zero row/index/bitmap rewrites).
	reqs := captureValidationChunkCommits(t, l, func() {
		out, oerr := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], jobfmt.JobOwner{
			Origin:     jobfmt.OriginUser{},
			Roles:      []jobfmt.JobRole{{ID: opt.None[catalog.ObjectID](), Name: "admin"}},
			Credential: jobfmt.NoCredential{},
		}, 10, false)
		if oerr != nil {
			t.Fatalf("ExecuteDDLChunk: %v", oerr)
		}
		if adv, ok := out.(ChunkAdvanced); !ok || !adv.Done || adv.ProcessedRows != 1 {
			t.Fatalf("ExecuteDDLChunk outcome = %#v, want ChunkAdvanced{1, true}", out)
		}
	})
	assertOnlyJobProgressCommit(t, "online ADD ON DELETE validation", reqs)

	// CheckDDLJobPrivilege checks EMIT on the target Queue.
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	rawJob, found, err := v.Get(keyspace.JobKey(jid))
	if err != nil || !found {
		_ = v.Close()
		t.Fatalf("job record lookup: (%v, %v)", found, err)
	}
	rec, err := jobfmt.DecodeJobRecord(rawJob)
	if err != nil {
		_ = v.Close()
		t.Fatal(err)
	}
	roleRecs, err := catalog.LoadRoles(v.Scan)
	_ = v.Close()
	if err != nil {
		t.Fatal(err)
	}
	rName, err := authz.ParseRoleName("r_od")
	if err != nil {
		t.Fatal(err)
	}
	roleID, _ := roleRecs[rName].RoleID.Get()
	owner := jobfmt.JobOwner{
		Origin:     jobfmt.OriginUser{},
		Roles:      []jobfmt.JobRole{{ID: opt.Some(roleID), Name: "r_od"}},
		Credential: jobfmt.NoCredential{},
	}
	spec := rec.Spec.(jobfmt.DDLJobSpec)
	allowed, err := coord.CheckDDLJobPrivilege(t.Context(), jid, spec, owner)
	if err != nil || !allowed {
		t.Fatalf("CheckDDLJobPrivilege with EMIT = (%v, %v), want (true, nil)", allowed, err)
	}
	batch(t, l, step("REVOKE EMIT ON QUEUE public.od_q FROM r_od"))
	allowed, err = coord.CheckDDLJobPrivilege(t.Context(), jid, spec, owner)
	if err != nil || allowed {
		t.Fatalf("CheckDDLJobPrivilege after REVOKE EMIT = (%v, %v), want (false, nil)", allowed, err)
	}

	// prepareOnDeleteValidation reports full metadata for NOT NULL, CHECK, and event limit errors.
	s, err := l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	defer func() { _ = tx.Close() }()
	cat := s.Catalog().Reader(s.Get)
	desc, _, err := cat.Descriptor(tasks[0].TableID)
	if err != nil {
		t.Fatal(err)
	}
	tbl := desc.(*catalog.Table)
	hookID := tasks[0].Target.(ValidateOnDeleteTarget).HookID
	tblIdent, hasTblIdent := resolveTableIdent(s.Scan, catalog.PublicID, tbl.ID)
	if !hasTblIdent {
		t.Fatalf("resolveTableIdent failed for public.od_t (%d)", tbl.ID)
	}
	ct := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.od_t", NameIdent: tblIdent})
	pb, err := prepareOnDeleteValidation(cat, s.Scan, tbl, "public.od_t", ct.NameIdent, hookID)
	if err != nil {
		t.Fatal(err)
	}
	env := &bind.Env{Now: tx.Time(), IDs: l.lead, Work: tx.Account().Statement()}
	checkRowMeta := func(name string, vals []types.Value, wantReason reasons.Error, wantExtraKey, wantExtraVal string) {
		t.Helper()
		row, rerr := codec.Encode(ct, vals)
		if rerr != nil {
			t.Fatalf("%s encode: %v", name, rerr)
		}
		st, derr := ct.DecodeStored(row.Key(), row.Value())
		if derr != nil {
			t.Fatalf("%s decode stored: %v", name, derr)
		}
		cells := encodedRowCells{}
		for _, cell := range row.Cells() {
			ck, cerr := rowvalue.CellKey(row.Key(), uint32(cell.ColumnID))
			if cerr != nil {
				t.Fatalf("%s cell key: %v", name, cerr)
			}
			cells[string(ck)] = cell.Payload
		}
		kv, kerr := st.Row(cells, codec.Every())
		if kerr != nil {
			t.Fatalf("%s decode row: %v", name, kerr)
		}
		_, _, aerr := pb.applyRow(tx, &ct, row.Key(), row.Value(), kv, keyspace.NoTenant(), nil, dberr.Sprintf("row"), env)
		de, ok := errors.AsType[*dberr.Error](aerr)
		if !ok || de.Reason() != wantReason {
			t.Fatalf("%s err = %v, want %v", name, aerr, wantReason.Reason())
		}
		for k, v := range map[string]string{
			"objectType": "TABLE",
			"objectName": "public.od_t",
			"onDelete":   "h_val",
			"target":     "public.od_q",
			wantExtraKey: wantExtraVal,
		} {
			got := ""
			switch k {
			case "objectType":
				got, _ = de.Value(reasons.MetadataObjectType)
			case "objectName":
				got, _ = de.Value(reasons.MetadataObjectName)
			case "onDelete":
				got, _ = de.Value(reasons.MetadataOnDelete)
			case "target":
				got, _ = de.Value(reasons.MetadataTarget)
			case "column":
				got, _ = de.Value(reasons.MetadataColumn)
			case "constraint":
				got, _ = de.Value(reasons.MetadataConstraint)
			case "limit":
				got, _ = de.Value(reasons.MetadataLimit)
			}
			if got != v {
				t.Errorf("%s metadata[%q] = %q, want %q", name, k, got, v)
			}
		}
	}
	checkRowMeta("NOT NULL", []types.Value{types.Int64Value(2), types.Null()}, reasons.NotNullViolation, "column", "body")
	checkRowMeta("CHECK", []types.Value{types.Int64Value(3), types.StringValue("bad")}, reasons.CheckViolation, "constraint", "body_ok")
	checkRowMeta("event cap", []types.Value{types.Int64Value(4), types.StringValue(strings.Repeat("x", (1<<20)+16))}, reasons.SizeLimitExceeded, "limit", "event")
}

func TestTTLBlockedTargetsAndDMLChunkHookEmitBudget(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE STREAM qb1 (id INT64, pad STRING)"),
		step("CREATE STREAM qb2 (id INT64, pad STRING)"),
		step(`CREATE TABLE tt_hook (
			id INT64,
			at TIMESTAMP,
			route STRING,
			pad STRING,
			PRIMARY KEY (id),
			ON DELETE h1 EMIT INTO qb1 (id, pad) VALUES (id, pad) WHERE (route = 'b1'),
			ON DELETE h2 EMIT INTO qb2 (id, pad) VALUES (id, pad) WHERE (route = 'b2')
		) SET ttl = at`),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO tt_hook (id, at, route, pad) VALUES (1, TIMESTAMP '2020-01-01T00:00:00Z', 'b1', 'one'), (2, TIMESTAMP '2020-01-01T00:00:00Z', 'b2', 'two')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	tgt, _, err := catalog.Get(v.Get).Name(catalog.PublicID, "tt_hook")
	_ = v.Close()
	if err != nil {
		t.Fatal(err)
	}

	coord := NewJobCoordinator(l)
	out, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{
		TableID:        tgt.ID,
		BlockedTargets: []TTLBlockedTarget{{Target: "public.qb1"}},
	})
	if err != nil {
		t.Fatalf("ExecuteTTLChunk: %v", err)
	}
	comm, ok := out.(TTLChunkCommitted)
	if !ok {
		t.Fatalf("ExecuteTTLChunk outcome = %#v, want TTLChunkCommitted", out)
	}
	if comm.DeletedRows != 1 || len(comm.Applied) != 1 {
		t.Fatalf("Applied = %+v (deleted=%d), want only row 2 deleted", comm.Applied, comm.DeletedRows)
	}
	if len(comm.Skipped) != 1 || comm.Skipped[0].Reason != metrics.TableTTLSkipBufferFull {
		t.Fatalf("Skipped = %+v, want 1 row skipped for buffer_full", comm.Skipped)
	}
	if !comm.OldestOverdue.IsSome() {
		t.Fatal("OldestOverdue is empty, want overdue timestamp of skipped row 1")
	}

	// Verify row 1 remains intact while qb2 received row 2's event with empty _caused_by.
	if rows := queryAllRows(t, l, tenant.Key{}, "SELECT id FROM tt_hook"); len(rows) != 1 || rows[0][0].AsInt64() != 1 {
		t.Fatalf("remaining tt_hook rows = %v, want [1]", rows)
	}
	if rows := queryAllRows(t, l, tenant.Key{}, "SELECT id, _caused_by FROM qb2"); len(rows) != 1 || rows[0][0].AsInt64() != 2 || len(rows[0][1].Elems()) != 0 {
		t.Fatalf("qb2 events = %v, want [{2, []}]", rows)
	}
	if rows := queryAllRows(t, l, tenant.Key{}, "SELECT id FROM qb1"); len(rows) != 0 {
		t.Fatalf("qb1 events = %v, want empty", rows)
	}

	// Wide DELETE hook events split DML chunks based on emit write bytes (not just row size).
	batch(t, l,
		step("CREATE STREAM qw (id INT64, pad STRING)"),
		step("CREATE TABLE dw_src (id INT64, pad STRING, PRIMARY KEY (id), ON DELETE EMIT INTO qw (id, pad) VALUES (id, pad))"),
	)
	widePad := strings.Repeat("p", 900<<10)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		{SQL: "INSERT INTO dw_src (id, pad) VALUES (1, $p), (2, $p), (3, $p)", Params: ParamMap{"p": {State: bind.ParamValue, Value: types.StringValue(widePad)}}},
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	s, err := l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	defer func() { _ = tx.Close() }()
	parsed, perr := syntax.Parse("DELETE FROM dw_src")
	if perr != nil {
		t.Fatal(perr)
	}
	cp, err := l.plans.LookupPlan(tx, parsed, bind.Request{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	dres, err := exec.ExecuteDMLChunk(tx, tx.Account().Statement(), cp.Bound.Plan.(*plan.Delete), nil, l.lead, exec.DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       10,
		MaxReadBytes:  64 << 20,
		MaxWriteBytes: 1 << 20,
		FrozenNow:     tx.Time(),
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk: %v", err)
	}
	if dres.ReachedEnd || dres.ProcessedRows != 1 {
		t.Fatalf("wide DELETE chunk = %+v, want ProcessedRows=1 ReachedEnd=false", dres)
	}

	// Column TTL validates post-replacement rows against StageWriteOnly hooks
	// without emitting events, while Row TTL does not emit StageWriteOnly hooks.
	batch(t, l,
		step("CREATE STREAM q_wo (id INT64, note STRING, CONSTRAINT note_ok CHECK (note <> 'bad'))"),
		step("CREATE TABLE t_wo_ttl (id INT64, body Nullable(STRING), at TIMESTAMP, note Nullable(STRING) TTL (at) SET 'bad', PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO t_wo_ttl (id, body, at, note) VALUES (1, 'ok', TIMESTAMP '2020-01-01T00:00:00Z', 'good')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t_wo_ttl ADD ON DELETE h_wo EMIT INTO q_wo (id, note) VALUES (id, note)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatalf("StartJob ADD ON DELETE t_wo_ttl: %v", err)
	}
	v2, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	woTgt, _, err := catalog.Get(v2.Get).Name(catalog.PublicID, "t_wo_ttl")
	_ = v2.Close()
	if err != nil {
		t.Fatal(err)
	}
	woOut, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: woTgt.ID})
	if err != nil {
		t.Fatalf("ExecuteTTLChunk StageWriteOnly: %v", err)
	}
	woComm, ok := woOut.(TTLChunkCommitted)
	if !ok || len(woComm.Applied) != 0 || len(woComm.Skipped) != 1 || woComm.Skipped[0].Reason != metrics.TableTTLSkipCheckViolation {
		t.Fatalf("ExecuteTTLChunk StageWriteOnly = %#v, want 1 row skipped check_violation", woOut)
	}
	if rows := queryAllRows(t, l, tenant.Key{}, "SELECT note FROM t_wo_ttl WHERE id = 1"); len(rows) != 1 || rows[0][0].AsString() != "good" {
		t.Fatalf("t_wo_ttl row after skipped Column TTL = %v, want ['good']", rows)
	}
	if rows := queryAllRows(t, l, tenant.Key{}, "SELECT id FROM q_wo"); len(rows) != 0 {
		t.Fatalf("q_wo events = %v, want empty", rows)
	}

	// Row TTL deletes an expired row under a valid StageWriteOnly hook without emitting events.
	batch(t, l,
		step("CREATE STREAM q_wo_row (id INT64, note STRING)"),
		step("CREATE TABLE t_wo_row (id INT64, at TIMESTAMP, note STRING, PRIMARY KEY (id)) SET ttl = at"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO t_wo_row (id, at, note) VALUES (1, TIMESTAMP '2020-01-01T00:00:00Z', 'ok')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t_wo_row ADD ON DELETE h_wo_row EMIT INTO q_wo_row (id, note) VALUES (id, note)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatalf("StartJob ADD ON DELETE t_wo_row: %v", err)
	}
	v3, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	woRowTgt, _, err := catalog.Get(v3.Get).Name(catalog.PublicID, "t_wo_row")
	_ = v3.Close()
	if err != nil {
		t.Fatal(err)
	}
	woRowOut, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: woRowTgt.ID})
	if err != nil {
		t.Fatalf("ExecuteTTLChunk StageWriteOnly row TTL: %v", err)
	}
	if wrComm, ok := woRowOut.(TTLChunkCommitted); !ok || wrComm.DeletedRows != 1 {
		t.Fatalf("ExecuteTTLChunk StageWriteOnly row TTL = %#v, want DeletedRows=1", woRowOut)
	}
	if rows := queryAllRows(t, l, tenant.Key{}, "SELECT id FROM q_wo_row"); len(rows) != 0 {
		t.Fatalf("q_wo_row events after StageWriteOnly row TTL delete = %v, want empty", rows)
	}

	// Row TTL splits chunks based on emit write bytes (not just row size).
	batch(t, l,
		step("CREATE STREAM qw_ttl1 (id INT64, pad STRING)"),
		step("CREATE STREAM qw_ttl2 (id INT64, pad STRING)"),
		step("CREATE STREAM qw_ttl3 (id INT64, pad STRING)"),
		step(`CREATE TABLE tw_ttl (
			id INT64,
			at TIMESTAMP,
			pad STRING,
			PRIMARY KEY (id),
			ON DELETE h1 EMIT INTO qw_ttl1 (id, pad) VALUES (id, pad),
			ON DELETE h2 EMIT INTO qw_ttl2 (id, pad) VALUES (id, pad),
			ON DELETE h3 EMIT INTO qw_ttl3 (id, pad) VALUES (id, pad)
		) SET ttl = at`),
	)
	ttlPad := strings.Repeat("p", 400<<10)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		{SQL: "INSERT INTO tw_ttl (id, at, pad) VALUES (1, TIMESTAMP '2020-01-01T00:00:00Z', $p), (2, TIMESTAMP '2020-01-01T00:00:00Z', $p), (3, TIMESTAMP '2020-01-01T00:00:00Z', $p)", Params: ParamMap{"p": {State: bind.ParamValue, Value: types.StringValue(ttlPad)}}},
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	sTTL, err := l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sTTL.Close() }()
	txTTL := l.newTxWithShared(sTTL, nil, newRequest(t.Context(), tenant.Key{}))
	defer func() { _ = txTTL.Close() }()
	v4, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	twTarget, _, err := catalog.Get(v4.Get).Name(catalog.PublicID, "tw_ttl")
	if err != nil {
		_ = v4.Close()
		t.Fatal(err)
	}
	twDesc, _, err := catalog.Get(v4.Get).Descriptor(twTarget.ID)
	_ = v4.Close()
	if err != nil {
		t.Fatal(err)
	}
	twDef := twDesc.(*catalog.Table)
	selPlan, updPlan, ttlOpts, err := buildTTLPlans(txTTL, sTTL.Scan, twDef, "public", "tw_ttl", tenant.Key{}, txTTL.Time(), txTTL.Time(), TTLChunkRequest{TableID: twDef.ID})
	if err != nil {
		t.Fatalf("buildTTLPlans: %v", err)
	}
	// With 400 KiB row + 3x400 KiB events (~1.6 MiB per row) and a 2.25 MiB cap,
	// row 2 fits on rowWrite alone (1.6+0.4=2.0 MiB) but overflows with emitWrite (3.2 MiB).
	ttlOpts.MaxWriteBytes = (2 << 20) + (256 << 10)
	ttlRes, err := exec.ExecuteTTLChunk(txTTL, txTTL.Account().Statement(), selPlan, nil, updPlan, l.lead, ttlOpts)
	if err != nil {
		t.Fatalf("exec.ExecuteTTLChunk: %v", err)
	}
	if ttlRes.ReachedEnd || len(ttlRes.Applied) != 1 {
		t.Fatalf("wide Row TTL chunk = %+v, want len(Applied)=1 ReachedEnd=false", ttlRes)
	}

	// START JOB UPDATE chunk validates delete hooks and rejects violating rows.
	batch(t, l,
		step("CREATE QUEUE qu_chk (id INT64, note STRING, CONSTRAINT note_ok CHECK (note <> 'bad'))"),
		step("CREATE TABLE tu_chk (id INT64, note STRING, PRIMARY KEY (id), ON DELETE EMIT INTO qu_chk (id, note) VALUES (id, note))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO tu_chk (id, note) VALUES (1, 'ok')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	sUpd, err := l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sUpd.Close() }()
	txUpd := l.newTxWithShared(sUpd, nil, newRequest(t.Context(), tenant.Key{}))
	defer func() { _ = txUpd.Close() }()
	parsedUpd, perr := syntax.Parse("UPDATE tu_chk SET note = 'bad' WHERE id = 1")
	if perr != nil {
		t.Fatal(perr)
	}
	cpUpd, err := l.plans.LookupPlan(txUpd, parsedUpd, bind.Request{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, uerr := exec.ExecuteDMLChunk(txUpd, txUpd.Account().Statement(), cpUpd.Bound.Plan.(*plan.Update), nil, l.lead, exec.DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       10,
		MaxReadBytes:  64 << 20,
		MaxWriteBytes: 64 << 20,
		FrozenNow:     txUpd.Time(),
	})
	if de, ok := errors.AsType[*dberr.Error](uerr); !ok || de.Reason() != reasons.CheckViolation {
		t.Fatalf("ExecuteDMLChunk UPDATE violating delete hook = %v, want CHECK_VIOLATION", uerr)
	}

	// ExecuteTTLChunk records the overflowing tenant on TENANT_QUOTA_EXCEEDED.
	batch(t, l,
		step("CREATE TENANT TYPE tk_q AS STRING"),
		step("CREATE STREAM q_tq (tn tk_q, id INT64, pad STRING) TENANT KEY (tn) SET max_bytes_per_tenant = 1MiB"),
		step("CREATE TABLE t_tq (tn tk_q, id INT64, at TIMESTAMP, pad STRING, PRIMARY KEY (id), ON DELETE EMIT INTO q_tq (id, pad) VALUES (id, pad)) TENANT KEY (tn) SET ttl = at"),
	)
	v5, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	tqTbl, _, err := catalog.Get(v5.Get).Name(catalog.PublicID, "t_tq")
	if err != nil {
		_ = v5.Close()
		t.Fatal(err)
	}
	tqDesc, _, err := catalog.Get(v5.Get).Descriptor(tqTbl.ID)
	_ = v5.Close()
	if err != nil {
		t.Fatal(err)
	}
	ttID := tqDesc.(*catalog.Table).TenantTypeID()
	tnA, err := tenant.Parse(ttID, "a", "tenant a")
	if err != nil {
		t.Fatal(err)
	}
	qPad := strings.Repeat("q", 700<<10)
	if _, err := l.ExecuteTx(t.Context(), tnA, []Step{
		{SQL: "EMIT INTO q_tq (id, pad) VALUES (99, $p)", Params: ParamMap{"p": {State: bind.ParamValue, Value: types.StringValue(qPad)}}},
		{SQL: "INSERT INTO t_tq (id, at, pad) VALUES (1, TIMESTAMP '2020-01-01T00:00:00Z', $p)", Params: ParamMap{"p": {State: bind.ParamValue, Value: types.StringValue(qPad)}}},
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	tqOut, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{
		TableID: tqTbl.ID,
		Tenant:  opt.Some(keyspace.ForTenant(ttID, "a")),
	})
	if err != nil {
		t.Fatalf("ExecuteTTLChunk tenant quota: %v", err)
	}
	bf, ok := tqOut.(TTLChunkBufferFull)
	if !ok {
		t.Fatalf("ExecuteTTLChunk tenant quota outcome = %#v, want TTLChunkBufferFull", tqOut)
	}
	wantKT := keyspace.ForTenant(ttID, "a")
	if gotKT, has := bf.Blocked.Tenant.Get(); !has || gotKT != wantKT {
		t.Fatalf("TTLChunkBufferFull.Blocked = %+v, want tenant %v", bf.Blocked, wantKT)
	}
}

func TestExecuteTxBatchAcrossAddOnDeleteBuildAgain(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TENANT TYPE tk_ba AS STRING"),
		step("CREATE QUEUE ba_gq (id INT64, body STRING, CONSTRAINT body_ok CHECK (body <> 'bad'))"),
		step("CREATE QUEUE ba_tq (tn tk_ba, id INT64, body STRING, CONSTRAINT body_ok CHECK (body <> 'bad')) TENANT KEY (tn)"),
		step("CREATE TABLE ba_seed_tt (tn tk_ba, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	baTgt, _, err := catalog.Get(v.Get).Name(catalog.PublicID, "ba_seed_tt")
	if err != nil {
		_ = v.Close()
		t.Fatal(err)
	}
	baDesc, _, err := catalog.Get(v.Get).Descriptor(baTgt.ID)
	_ = v.Close()
	if err != nil {
		t.Fatal(err)
	}
	ttID := baDesc.(*catalog.Table).TenantTypeID()
	tnA, err := tenant.Parse(ttID, "t1", "tenant t1")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name  string
		tn    tenant.Key
		ddl   string
		seed  string
		write string
		hook  string
	}{
		{"global_insert", tenant.Key{}, "CREATE TABLE ba_gi (id INT64, body STRING, PRIMARY KEY (id))", "INSERT INTO ba_gi (id, body) VALUES (1, 'ok')", "INSERT INTO ba_gi (id, body) VALUES (2, 'bad')", "START JOB ALTER TABLE ba_gi ADD ON DELETE h EMIT INTO ba_gq (id, body) VALUES (id, body)"},
		{"global_update", tenant.Key{}, "CREATE TABLE ba_gu (id INT64, body STRING, PRIMARY KEY (id))", "INSERT INTO ba_gu (id, body) VALUES (1, 'ok')", "UPDATE ba_gu SET body = 'bad' WHERE id = 1", "START JOB ALTER TABLE ba_gu ADD ON DELETE h EMIT INTO ba_gq (id, body) VALUES (id, body)"},
		{"global_upsert", tenant.Key{}, "CREATE TABLE ba_gp (id INT64, body STRING, PRIMARY KEY (id))", "INSERT INTO ba_gp (id, body) VALUES (1, 'ok')", "INSERT INTO ba_gp (id, body) VALUES (1, 'bad') ON CONFLICT (id) DO UPDATE SET body = 'bad'", "START JOB ALTER TABLE ba_gp ADD ON DELETE h EMIT INTO ba_gq (id, body) VALUES (id, body)"},
		{"tenant_insert", tnA, "CREATE TABLE ba_ti (tn tk_ba, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)", "INSERT INTO ba_ti (id, body) VALUES (1, 'ok')", "INSERT INTO ba_ti (id, body) VALUES (2, 'bad')", "START JOB ALTER TABLE ba_ti ADD ON DELETE h EMIT INTO ba_tq (id, body) VALUES (id, body)"},
		{"tenant_update", tnA, "CREATE TABLE ba_tu (tn tk_ba, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)", "INSERT INTO ba_tu (id, body) VALUES (1, 'ok')", "UPDATE ba_tu SET body = 'bad' WHERE id = 1", "START JOB ALTER TABLE ba_tu ADD ON DELETE h EMIT INTO ba_tq (id, body) VALUES (id, body)"},
		{"tenant_upsert", tnA, "CREATE TABLE ba_tp (tn tk_ba, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)", "INSERT INTO ba_tp (id, body) VALUES (1, 'ok')", "INSERT INTO ba_tp (id, body) VALUES (1, 'bad') ON CONFLICT (id) DO UPDATE SET body = 'bad'", "START JOB ALTER TABLE ba_tp ADD ON DELETE h EMIT INTO ba_tq (id, body) VALUES (id, body)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			batch(t, l, step(tc.ddl))
			if _, err := l.ExecuteTx(t.Context(), tc.tn, []Step{step(tc.seed)}, nil, nil); err != nil {
				t.Fatal(err)
			}
			origAdj := l.adj
			triggered := false
			commitCalls := 0
			var hook *jobHookAdj
			hook = &jobHookAdj{
				Adjudicator: origAdj,
				commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					commitCalls++
					if !triggered {
						triggered = true
						l.adj = origAdj
						_, _, jerr := l.StartJob(ctx, StartJobRequest{SQL: tc.hook, Cap: internalcap.MintLoopbackJob()}, nil)
						l.adj = hook
						if jerr != nil {
							return commitrequest.Answer{}, jerr
						}
						return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: lastStateOf(t, l).LSN()}, nil
					}
					return origAdj.Commit(ctx, req)
				},
			}
			l.adj = hook
			_, err := l.ExecuteTx(t.Context(), tc.tn, []Step{step(tc.write)}, nil, nil)
			l.adj = origAdj
			if !triggered {
				t.Fatal("expected BuildAgain hook to fire")
			}
			de, ok := errors.AsType[*dberr.Error](err)
			if !ok || de.Reason() != reasons.CheckViolation {
				t.Fatalf("ExecuteTx across ADD ON DELETE = %v, want CHECK_VIOLATION", err)
			}
			if got, has := de.Value(reasons.MetadataStepIndex); !has || got != "0" {
				t.Fatalf("CHECK_VIOLATION stepIndex = (%q, %v), want (\"0\", true)", got, has)
			}
			if commitCalls != 1 {
				t.Fatalf("commitCalls = %d, want 1 (BuildAgain must reject directly without retrying)", commitCalls)
			}
		})
	}
}
