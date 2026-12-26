package sysview

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func putJobRecord(t *testing.T, s *state, rec jobfmt.JobRecord) {
	t.Helper()
	val, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(keyspace.JobKey(rec.ID), val); err != nil {
		t.Fatal(err)
	}
}

func makeJobID(t *testing.T, b byte) ids.JobID {
	t.Helper()
	var raw [ids.JobIDSize]byte
	raw[15] = b
	id, err := ids.JobIDFromBytes(raw[:])
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestSystemJobsProjectsAllColumnsAndModes(t *testing.T) {
	s := newState()
	jRun := makeJobID(t, 1)
	jPause := makeJobID(t, 2)
	jOK := makeJobID(t, 3)
	jFail := makeJobID(t, 4)
	jKill := makeJobID(t, 5)
	jFailNoReason := makeJobID(t, 6)

	ddlSpec := jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3}
	putJobRecord(t, s, jobfmt.JobRecord{
		ID:            jRun,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (a)",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 10,
		StartedAt:     1000,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          ddlSpec,
	})
	putJobRecord(t, s, jobfmt.JobRecord{
		ID:            jPause,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (b)",
		Status:        jobfmt.StatusPaused{},
		ProcessedRows: 20,
		StartedAt:     2000,
		StopSeq:       0,
		Owner: jobfmt.JobOwner{
			Origin:     jobfmt.OriginUser{},
			Roles:      []jobfmt.JobRole{{ID: opt.Some(ids.ObjectID(7)), Name: "ops"}},
			Credential: jobfmt.TokenCredential{Name: "tok1"},
		},
		Spec: ddlSpec,
	})
	putJobRecord(t, s, jobfmt.JobRecord{
		ID:            jOK,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (c)",
		Status:        jobfmt.StatusSucceeded{FinishedAt: 3500},
		ProcessedRows: 30,
		StartedAt:     3000,
		StopSeq:       0,
		Owner: jobfmt.JobOwner{
			Origin:     jobfmt.OriginMigration{Version: 2},
			Roles:      []jobfmt.JobRole{{ID: opt.None[ids.ObjectID](), Name: "admin"}},
			Credential: jobfmt.JWTCredential{IssuerName: "idp", Subject: "alice"},
		},
		Spec: ddlSpec,
	})
	putJobRecord(t, s, jobfmt.JobRecord{
		ID:            jFail,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (d)",
		Status:        jobfmt.StatusFailed{FinishedAt: opt.Some(ids.EpochMicros(4500)), Failure: jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check violated"}, FailedTenant: opt.None[jobfmt.JobTenantRef]()},
		ProcessedRows: 40,
		StartedAt:     4000,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          ddlSpec,
	})
	putJobRecord(t, s, jobfmt.JobRecord{
		ID:            jKill,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (e)",
		Status:        jobfmt.StatusKilled{FinishedAt: 5500},
		ProcessedRows: 50,
		StartedAt:     5000,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          ddlSpec,
	})
	putJobRecord(t, s, jobfmt.JobRecord{
		ID:            jFailNoReason,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (f)",
		Status:        jobfmt.StatusFailed{FinishedAt: opt.Some(ids.EpochMicros(6500)), Failure: jobfmt.JobFailure{Reason: reasons.Error{}, Message: "permission denied"}, FailedTenant: opt.None[jobfmt.JobTenantRef]()},
		ProcessedRows: 60,
		StartedAt:     6000,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          ddlSpec,
	})

	wantAll := []string{
		"UUID '" + jRun.String() + "' | 'DDL' | 'TABLE' | NULL | NULL | 'START JOB ALTER TABLE t ADD INDEX (a)' | 'RUNNING' | 10 | TIMESTAMP 1000 µs | NULL | NULL | NULL | [] | NULL | NULL | NULL | NULL | NULL",
		"UUID '" + jPause.String() + "' | 'DDL' | 'TABLE' | NULL | NULL | 'START JOB ALTER TABLE t ADD INDEX (b)' | 'PAUSED' | 20 | TIMESTAMP 2000 µs | NULL | NULL | NULL | ['ops'] | 'tok1' | NULL | NULL | NULL | NULL",
		"UUID '" + jOK.String() + "' | 'DDL' | 'TABLE' | NULL | NULL | 'START JOB ALTER TABLE t ADD INDEX (c)' | 'SUCCEEDED' | 30 | TIMESTAMP 3000 µs | TIMESTAMP 3500 µs | NULL | NULL | ['admin'] | NULL | 'idp' | 'alice' | NULL | NULL",
		"UUID '" + jFail.String() + "' | 'DDL' | 'TABLE' | NULL | NULL | 'START JOB ALTER TABLE t ADD INDEX (d)' | 'FAILED' | 40 | TIMESTAMP 4000 µs | TIMESTAMP 4500 µs | 'check violated' | 'CHECK_VIOLATION' | [] | NULL | NULL | NULL | NULL | NULL",
		"UUID '" + jKill.String() + "' | 'DDL' | 'TABLE' | NULL | NULL | 'START JOB ALTER TABLE t ADD INDEX (e)' | 'KILLED' | 50 | TIMESTAMP 5000 µs | TIMESTAMP 5500 µs | NULL | NULL | [] | NULL | NULL | NULL | NULL | NULL",
		"UUID '" + jFailNoReason.String() + "' | 'DDL' | 'TABLE' | NULL | NULL | 'START JOB ALTER TABLE t ADD INDEX (f)' | 'FAILED' | 60 | TIMESTAMP 6000 µs | TIMESTAMP 6500 µs | 'permission denied' | NULL | [] | NULL | NULL | NULL | NULL | NULL",
	}

	// Mode 2 and Mode 3 return all DDL jobs; Mode 1 excludes DDL jobs even on a colocated shard.
	var seenModes []catalog.QueryMode
	lookup := func(mode catalog.QueryMode, fn func(ids.ShardID, catalog.Scan) error) error {
		seenModes = append(seenModes, mode)
		return fn("meta", s.scan)
	}

	c2 := s.context(t, "")
	c2.SystemJobsLookup = lookup
	if got := read(t, systemviews.Jobs, c2); !slices.Equal(got, wantAll) {
		t.Fatalf("mode 2 rows:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(wantAll, "\n"))
	}
	c3 := s.crossContext(t)
	c3.SystemJobsLookup = lookup
	if got := read(t, systemviews.Jobs, c3); !slices.Equal(got, wantAll) {
		t.Fatalf("mode 3 rows:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(wantAll, "\n"))
	}
	c1 := s.context(t, "acme")
	c1.SystemJobsLookup = lookup
	if got := read(t, systemviews.Jobs, c1); len(got) != 0 {
		t.Fatalf("mode 1 returned DDL rows: %v", got)
	}
	wantModes := []catalog.QueryMode{
		catalog.ModeNoTenant,
		catalog.ModeCrossTenant,
		catalog.ModeTenant,
	}
	if !slices.Equal(seenModes, wantModes) {
		t.Fatalf("SystemJobsLookup saw modes %v, want %v", seenModes, wantModes)
	}

	// Nil SystemJobsLookup fails closed instead of falling back to c.Look.
	cNil := s.context(t, "")
	cNil.Look = func(_, _ []byte, _ func([]byte, []byte) error) error {
		t.Fatal("readJobs fell back to c.Look when SystemJobsLookup is nil")
		return nil
	}
	if err := Read(systemviews.Jobs, cNil, func([]types.Value) error { return nil }); err == nil {
		t.Fatal("readJobs with nil SystemJobsLookup succeeded, want error")
	}
}

func TestSystemJobsErrorsAndAccountCheck(t *testing.T) {
	s := newState()
	putJobRecord(t, s, jobfmt.JobRecord{
		ID:            makeJobID(t, 1),
		Statement:     "START JOB ALTER TABLE t ADD INDEX (a)",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     1000,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3},
	})
	lookupFor := func(st *state) JobsLookupFunc {
		return func(_ catalog.QueryMode, fn func(ids.ShardID, catalog.Scan) error) error {
			return fn("meta", st.scan)
		}
	}

	cStop := s.context(t, "")
	cStop.SystemJobsLookup = lookupFor(s)
	stop := errors.New("stop")
	n := 0
	if err := Read(systemviews.Jobs, cStop, func([]types.Value) error { n++; return stop }); !errors.Is(err, stop) || n != 1 {
		t.Fatalf("yield error = (%v, %d), want (stop, 1)", err, n)
	}

	expired := dberr.New(reasons.SnapshotExpired, "expired")
	many := newState()
	for i := 1; i <= 1100; i++ {
		var raw [ids.JobIDSize]byte
		raw[14] = byte(i >> 8)
		raw[15] = byte(i)
		id, err := ids.JobIDFromBytes(raw[:])
		if err != nil {
			t.Fatal(err)
		}
		putJobRecord(t, many, jobfmt.JobRecord{
			ID:            id,
			Statement:     "START JOB ALTER TABLE t ADD INDEX (a)",
			Status:        jobfmt.StatusRunning{},
			ProcessedRows: 0,
			StartedAt:     1000,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3},
		})
	}
	cExp := many.context(t, "")
	cExp.SystemJobsLookup = lookupFor(many)
	cExp.Acct = statementOf(t, expired)
	if err := Read(systemviews.Jobs, cExp, func([]types.Value) error { return nil }); !errors.Is(err, expired) {
		t.Fatalf("expired account = %v, want SNAPSHOT_EXPIRED", err)
	}

	bad := newState()
	if err := bad.Put(keyspace.JobKey(makeJobID(t, 9)), []byte{0xff, 0xfe}); err != nil {
		t.Fatal(err)
	}
	cBad := bad.context(t, "")
	cBad.SystemJobsLookup = lookupFor(bad)
	if err := Read(systemviews.Jobs, cBad, func([]types.Value) error { return nil }); err == nil {
		t.Fatal("corrupt job record succeeded, want error")
	}

	if _, err := jobMatchesMode(nil, catalog.ModeNoTenant, tenant.Key{}); err == nil {
		t.Fatal("jobMatchesMode(nil) succeeded, want error")
	}
}

func TestSystemJobsDropTypeFallbackAndSingleShardSnapshot(t *testing.T) {
	sh1 := newState()
	sh2 := newState()
	j1 := makeJobID(t, 0x11)
	ktn := keyspace.ForTenant(99, "gone-tenant")
	rec := jobfmt.JobRecord{
		ID:            j1,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     1000,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                jobfmt.JobTenantRef{TypeID: 99, ID: "gone-tenant", TypeName: opt.Some("public.tk_dropped")},
				Registration:          jobfmt.DMLRegistrationUnbound{},
				LeaseEpoch:            1,
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.Some(ids.ObjectID(1)),
			TargetTableID:     2,
			FrozenNow:         1000,
		},
	}
	rawRec, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	ak, err := keyspace.ActiveDmlJobKey(ktn, j1)
	if err != nil {
		t.Fatal(err)
	}
	sk, err := keyspace.JobStatementKey(ktn, j1)
	if err != nil {
		t.Fatal(err)
	}
	ck, err := keyspace.JobRowCursorKey(ktn, j1)
	if err != nil {
		t.Fatal(err)
	}
	encStmt, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: "START JOB UPDATE t SET x = $x"})
	if err != nil {
		t.Fatal(err)
	}
	encCur, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 0, ProcessedRows: 77, PrimaryKey: []byte{1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := sh1.Put(ak, rawRec); err != nil {
		t.Fatal(err)
	}
	if err := sh1.Put(sk, encStmt); err != nil {
		t.Fatal(err)
	}
	if err := sh1.Put(ck, encCur); err != nil {
		t.Fatal(err)
	}

	// Failed cross-tenant record referencing a dropped tenant type also falls back.
	jFail := makeJobID(t, 0x12)
	failRec := jobfmt.JobRecord{
		ID:        jFail,
		Statement: "",
		Status: jobfmt.StatusFailed{
			FinishedAt:   opt.None[ids.EpochMicros](),
			Failure:      jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"},
			FailedTenant: opt.Some(jobfmt.JobTenantRef{TypeID: 98, ID: "t-dead", TypeName: opt.Some("public.tk_dead")}),
		},
		ProcessedRows: 3,
		StartedAt:     2000,
		StopSeq:       1,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLCrossTenant{},
			Statement:         jobfmt.DMLDelete{},
			TargetNamespaceID: opt.Some(ids.ObjectID(1)),
			TargetTableID:     2,
			FrozenNow:         2000,
		},
	}
	rawFail, err := jobfmt.EncodeJobRecord(failRec)
	if err != nil {
		t.Fatal(err)
	}
	if err := sh2.Put(keyspace.JobKey(jFail), rawFail); err != nil {
		t.Fatal(err)
	}

	var sh1Calls, sh2Calls int
	c := newState().crossContext(t)
	c.SystemJobsLookup = func(_ catalog.QueryMode, fn func(ids.ShardID, catalog.Scan) error) error {
		if err := fn("shard_1", func(lower, upper []byte, each func([]byte, []byte) error) error {
			sh1Calls++
			return sh1.scan(lower, upper, each)
		}); err != nil {
			return err
		}
		return fn("shard_2", func(lower, upper []byte, each func([]byte, []byte) error) error {
			sh2Calls++
			if slices.Equal(lower, sk) || slices.Equal(lower, ck) {
				t.Fatalf("point read of shard_1 job_data %x fanned out to shard_2", lower)
			}
			return sh2.scan(lower, upper, each)
		})
	}
	rows := read(t, systemviews.Jobs, c)
	if len(rows) != 2 {
		t.Fatalf("got %d rows (%v), want 2", len(rows), rows)
	}
	if !strings.Contains(rows[0], "'public.tk_dropped'") || !strings.Contains(rows[0], "| 77 |") || !strings.Contains(rows[0], "START JOB UPDATE t SET x = $x") {
		t.Fatalf("row 0 = %q, want dropped tenant type name, processed_rows=77, and statement", rows[0])
	}
	if !strings.Contains(rows[1], "'public.tk_dead'") || !strings.Contains(rows[1], "'t-dead'") {
		t.Fatalf("row 1 = %q, want dropped failed_tenant_type public.tk_dead", rows[1])
	}
	if sh1Calls == 0 || sh2Calls != 4 {
		t.Fatalf("scan counts = (sh1=%d, sh2=%d), want sh2=4 (0x06, 0x2a, 0x28, and jFail's own 0x2b/03 only)", sh1Calls, sh2Calls)
	}
}
