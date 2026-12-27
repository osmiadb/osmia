package queryprocessor

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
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
		kv, kerr := st.Row(nil, codec.Every())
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
			TTL (at),
			ON DELETE h1 EMIT INTO qb1 (id, pad) VALUES (id, pad) WHERE (route = 'b1'),
			ON DELETE h2 EMIT INTO qb2 (id, pad) VALUES (id, pad) WHERE (route = 'b2')
		)`),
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
}
