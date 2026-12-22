package conformance

import (
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func TestDiskFullAdmissionAndRecovery(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id), INDEX (v))"),
		sqlStep("CREATE STREAM s (id INT64)"),
		sqlStep("CREATE CONSUMER c ON s"),
		sqlStep("CREATE SCHEDULE sc WITH (cron = '* * * * *')"),
	)
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (1, 10)")},
	}); out.code != 0 {
		t.Fatalf("seed INSERT: %s", out)
	}
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("EMIT INTO s (id) VALUES (1)")},
	}); out.code != 0 {
		t.Fatalf("seed EMIT: %s", out)
	}
	// Seed pending outbox events while paused so DROP OUTBOX runs under DISK_FULL.
	if out := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE OUTBOX"}); out.code != 0 {
		t.Fatalf("seed PAUSE OUTBOX: %s", out)
	}
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{
			sqlStep("EMIT ASYNC INTO s (id) VALUES (10)"),
			sqlStep("EMIT ASYNC INTO s (id) VALUES (11)"),
		},
	}); out.code != 0 {
		t.Fatalf("seed EMIT ASYNC: %s", out)
	}

	// Consume one event so we have an active receipt to Extend during DISK_FULL.
	cs := cl.consume(t, "c")
	cs.credit(t, 1)
	got := cs.take(t, 1)
	if len(got) != 1 {
		t.Fatalf("expected 1 delivered event, got %d", len(got))
	}
	receipt := got[0].GetReceipt()

	// Enter DISK_FULL.
	stopBytes := uint64(gauge(t, s, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0 on durable server")
	}
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))

	// Non-exempt writes fail with DISK_FULL.
	for name, req := range map[string]*osmiav1.ExecuteTxRequest{
		"insert":            {Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (2, 20)")}},
		"same_value_update": {Steps: []*osmiav1.SqlStep{sqlStep("UPDATE t SET v = v WHERE id = 1")}},
		"delete_limit":      {Steps: []*osmiav1.SqlStep{sqlStep("DELETE FROM t AS a WHERE a.id = 1 ORDER BY a.id LIMIT 1")}},
		"ttl_over_1h":       {IdempotencyKey: "k-long", IdempotencyTtl: durationpb.New(2 * time.Hour), Steps: []*osmiav1.SqlStep{sqlStep("TRUNCATE TABLE t")}},
	} {
		out := cl.executeTx(t, req)
		if out.reason != "DISK_FULL" {
			t.Errorf("%s during DISK_FULL: %s, want DISK_FULL", name, out)
		}
	}

	// CREATE ... IF NOT EXISTS no-op fails; DROP ... IF EXISTS no-op succeeds; ALTER ... DROP INDEX fails.
	execCat := func(stmt string) outcome {
		res, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
			Statements: []*osmiav1.SqlStep{sqlStep(stmt)},
		})
		return outcomeOf(t, "ExecuteCatalogTx", res, err)
	}
	if out := execCat("CREATE TABLE IF NOT EXISTS t (id INT64, PRIMARY KEY (id))"); out.reason != "DISK_FULL" {
		t.Errorf("CREATE TABLE IF NOT EXISTS during DISK_FULL: %s, want DISK_FULL", out)
	}
	if out := execCat("DROP TABLE IF EXISTS missing_tbl"); out.code != 0 {
		t.Errorf("DROP TABLE IF EXISTS missing during DISK_FULL failed: %s", out)
	}
	if out := execCat("ALTER TABLE t DROP INDEX (v)"); out.reason != "DISK_FULL" {
		t.Errorf("ALTER TABLE DROP INDEX during DISK_FULL: %s, want DISK_FULL", out)
	}

	// Control: PAUSE admitted, RESUME (including no-op) rejected, DROP OUTBOX admitted.
	if out := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE OUTBOX"}); out.code != 0 {
		t.Errorf("PAUSE OUTBOX during DISK_FULL failed: %s", out)
	}
	if out := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME OUTBOX"}); out.reason != "DISK_FULL" {
		t.Errorf("RESUME OUTBOX during DISK_FULL: %s, want DISK_FULL", out)
	}
	dropRes, dropErr := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "DROP OUTBOX FROM GLOBAL"})
	if dropOut := record(t, "Control", dropRes, dropErr); dropOut.code != 0 || dropRes.GetCount() != 2 {
		t.Errorf("DROP OUTBOX FROM GLOBAL during DISK_FULL = (%s, count=%d), want (ok, count=2)", dropOut, dropRes.GetCount())
	}

	// Extend stays admitted during DISK_FULL.
	if out := cl.extend(t, &osmiav1.ExtendRequest{
		Target:  &osmiav1.ExtendRequest_Delivery{Delivery: "c"},
		Receipt: receipt,
	}); out.code != 0 {
		t.Errorf("Extend during DISK_FULL failed: %s", out)
	}

	// Advance past 3 schedule minutes during DISK_FULL and confirm blocked_reason = 'DISK_FULL' with 0 skips.
	advanceClock(control, 3*time.Minute)
	if !procrunner.Until(processLimit, func() bool {
		advanceClock(control, time.Second)
		rows := cl.queryNotRecorded(t, "", "SELECT blocked_reason, skipped_count FROM system.schedule_stats WHERE schedule_name = 'sc'")
		if len(rows) == 1 && rows[0].GetValues()[0].GetStringValue() == "DISK_FULL" {
			return rows[0].GetValues()[1].GetUint64Value() == 0
		}
		procrunner.WaitWallClockAdvance(t, 100*time.Millisecond)
		return false
	}) {
		t.Fatal("schedule did not enter blocked_reason = 'DISK_FULL' with 0 skips")
	}

	// Clear DISK_FULL and verify schedule fires once and counts earlier due minutes MISSED.
	control(`{"op":"space","name":"disk_space","mode":"clear"}`)
	if !procrunner.Until(processLimit, func() bool {
		rows := cl.queryNotRecorded(t, "", "SELECT blocked_reason, skipped_count FROM system.schedule_stats WHERE schedule_name = 'sc'")
		if len(rows) == 1 {
			if _, isNull := rows[0].GetValues()[0].GetKind().(*osmiav1.Value_Null); isNull && rows[0].GetValues()[1].GetUint64Value() >= 2 {
				return true
			}
		}
		procrunner.WaitWallClockAdvance(t, 100*time.Millisecond)
		return false
	}) {
		rows := cl.queryNotRecorded(t, "", "SELECT blocked_reason, skipped_count FROM system.schedule_stats WHERE schedule_name = 'sc'")
		t.Fatalf("schedule did not clear DISK_FULL and record MISSED skips after recovery: %v", rows)
	}

	cs.close(t)
	if code := s.stop(t); code != 0 {
		t.Fatalf("server exited with %d, want 0", code)
	}
}
