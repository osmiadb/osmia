package queryprocessor

import (
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
)

func TestControlAuthOrderBeforeLookupAndDiskFull(t *testing.T) {
	var full atomic.Bool
	p, _ := startWithDiskFull(t, &full, true)
	if _, err := execCatalog(p, t, nil,
		step("CREATE SCHEMA ops"),
		step("CREATE TENANT TYPE tk_s AS STRING"),
		step("CREATE STREAM s (id INT64)"),
		step("CREATE STREAM ts (tn tk_s, id INT64) TENANT KEY (tn)"),
		step("CREATE CONSUMER c ON s"),
		step("CREATE QUEUE q (id INT64)"),
		step("CREATE SCHEDULE sc WITH (cron = '0 * * * *')"),
		step("CREATE ROLE r_none"),
		step("CREATE ROLE r_pause"),
		step("GRANT PAUSE ON CONSUMER public.c TO r_pause"),
		step("GRANT PAUSE ON QUEUE public.q TO r_pause"),
		step("GRANT PAUSE ON SCHEDULE public.sc TO r_pause"),
		step("CREATE ROLE r_ops_all"),
		step("GRANT ALL ON SCHEMA ops TO r_ops_all"),
		step("CREATE ROLE r_admin_tok"),
		step("GRANT admin TO r_admin_tok"),
	); err != nil {
		t.Fatal(err)
	}

	_, noneLP := mintNamedToken(t, p, "r_none", "tok_none", 81)
	noneCap, err := auth.AuthorizeControl(noneLP)
	if err != nil {
		t.Fatal(err)
	}
	_, pauseLP := mintNamedToken(t, p, "r_pause", "tok_pause", 82)
	pauseCap, err := auth.AuthorizeControl(pauseLP)
	if err != nil {
		t.Fatal(err)
	}
	_, opsAllLP := mintNamedToken(t, p, "r_ops_all", "tok_ops_all", 83)
	opsAllCap, err := auth.AuthorizeControl(opsAllLP)
	if err != nil {
		t.Fatal(err)
	}
	_, adminLP := mintNamedToken(t, p, "r_admin_tok", "tok_admin_ctl", 84)
	adminCap, err := auth.AuthorizeControl(adminLP)
	if err != nil {
		t.Fatal(err)
	}

	// Neon #1: DROP OUTBOX auth runs before BindDropOutbox target/expr binding.
	for _, sql := range []string{
		"DROP OUTBOX FROM GLOBAL ON missing_stream",
		"DROP OUTBOX TO GLOBAL ON ts",
		"DROP OUTBOX FROM TENANT tk_s 'x' ON missing_stream",
		"DROP OUTBOX TO TENANT tk_s 'x' ON s",
	} {
		_, err := p.Control(t.Context(), sql, nil, noneCap)
		wantDiskFullReason(t, "unauthorized "+sql, err, reasons.PermissionDenied)
	}
	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"DROP OUTBOX FROM GLOBAL ON missing_stream", reasons.ObjectNotFound},
		{"DROP OUTBOX TO GLOBAL ON ts", reasons.InvalidRequest},
		{"DROP OUTBOX FROM TENANT tk_s 'x' ON missing_stream", reasons.ObjectNotFound},
		{"DROP OUTBOX TO TENANT tk_s 'x' ON s", reasons.InvalidRequest},
	} {
		_, err := p.Control(t.Context(), tc.sql, nil, adminCap)
		wantDiskFullReason(t, "admin "+tc.sql, err, tc.want)
	}

	// Neon #2: PAUSE/RESUME auth runs before controlTarget catalog lookup.
	for _, sql := range []string{
		"PAUSE CONSUMER missing_c",
		"RESUME CONSUMER missing_c",
		"PAUSE QUEUE missing_q",
		"RESUME QUEUE missing_q",
		"PAUSE SCHEDULE missing_sc",
		"RESUME SCHEDULE missing_sc",
		"PAUSE CONSUMER missing_schema.x",
		"RESUME QUEUE missing_schema.x",
	} {
		_, err := p.Control(t.Context(), sql, nil, noneCap)
		wantDiskFullReason(t, "unauthorized "+sql, err, reasons.PermissionDenied)
	}
	for _, sql := range []string{
		"PAUSE CONSUMER missing_c",
		"PAUSE CONSUMER missing_schema.x",
	} {
		_, err := p.Control(t.Context(), sql, nil, adminCap)
		wantDiskFullReason(t, "admin "+sql, err, reasons.ObjectNotFound)
	}
	_, err = p.Control(t.Context(), "PAUSE CONSUMER ops.missing_c", nil, opsAllCap)
	wantDiskFullReason(t, "schema ALL "+("PAUSE CONSUMER ops.missing_c"), err, reasons.ObjectNotFound)
	_, err = p.Control(t.Context(), "PAUSE CONSUMER public.missing_c", nil, opsAllCap)
	wantDiskFullReason(t, "schema ALL on other schema", err, reasons.PermissionDenied)

	// Neon #3: Control auth precedes DISK_FULL rejection on RESUME statements.
	full.Store(true)
	for _, sql := range []string{
		"RESUME OUTBOX",
		"RESUME CONSUMER c",
		"RESUME QUEUE q",
		"RESUME SCHEDULE sc",
	} {
		_, err := p.Control(t.Context(), sql, nil, noneCap)
		wantDiskFullReason(t, "unauthorized under DISK_FULL "+sql, err, reasons.PermissionDenied)
	}
	_, err = p.Control(t.Context(), "RESUME OUTBOX", nil, adminCap)
	wantDiskFullReason(t, "admin RESUME OUTBOX under DISK_FULL", err, reasons.DiskFull)
	for _, sql := range []string{
		"RESUME CONSUMER c",
		"RESUME QUEUE q",
		"RESUME SCHEDULE sc",
	} {
		_, err := p.Control(t.Context(), sql, nil, pauseCap)
		wantDiskFullReason(t, "authorized under DISK_FULL "+sql, err, reasons.DiskFull)
	}

	// Opus F6: controlEntry rejects a dropped token before parsing SQL.
	full.Store(false)
	_, dropLP := mintNamedToken(t, p, "r_admin_tok", "tok_drop_entry", 85)
	dropCap, err := auth.AuthorizeControl(dropLP)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := execCatalog(p, t, nil, step("DROP TOKEN tok_drop_entry")); err != nil {
		t.Fatal(err)
	}
	_, err = p.Control(t.Context(), "NOT VALID SQL AT ALL", nil, dropCap)
	wantDiskFullReason(t, "dropped token with unparseable Control SQL", err, reasons.Unauthenticated)
}
