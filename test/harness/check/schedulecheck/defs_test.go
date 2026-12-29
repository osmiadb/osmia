package schedulecheck

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func TestCheckDefsValidatesCreateAlterAndDrop(t *testing.T) {
	const schedID catalog.ObjectID = 77
	at := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	parse := func(sql string) syntax.Statement {
		t.Helper()
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement
	}
	run := func(
		sc *Checker,
		existing map[string]catalog.ObjectID,
		schedNames map[string]catalog.ObjectID,
		scheds map[catalog.ObjectID]*catalog.Schedule,
		dropped []catalog.ObjectID,
		stmt syntax.Statement,
	) (bool, []string) {
		var vs []string
		created, err := sc.CheckDefs(at, func(name string) (catalog.ObjectID, bool) {
			id, ok := existing[name]
			return id, ok
		}, schedNames, scheds, dropped, []syntax.Statement{stmt}, func(inv, format string, args ...any) {
			vs = append(vs, inv+": "+fmt.Sprintf(format, args...))
		})
		if err != nil {
			t.Fatalf("CheckDefs: %v", err)
		}
		return created, vs
	}

	sc := NewChecker()
	createStmt := parse("CREATE SCHEDULE s SET cron = '*/5 * * * *', max_bytes = 8MiB, max_delivering = 2")
	want := defaultSchedule(schedID)
	if want.CompletedMaxAge != opt.Some(catalog.ScheduleCompletedMaxAgeDefaultMicros) || want.CompletedMaxSize != opt.Some(catalog.CompletedMaxSizeDefaultBytes) {
		t.Fatalf("defaultSchedule completed defaults = (%+v, %+v), want (%d, %d)", want.CompletedMaxAge, want.CompletedMaxSize, catalog.ScheduleCompletedMaxAgeDefaultMicros, catalog.CompletedMaxSizeDefaultBytes)
	}
	want.Cron = "*/5 * * * *"
	want.MaxSizeBytes = 8 << 20
	want.MaxInflight = opt.Some[uint64](2)
	want.Anchor = catalog.StampAt(ids.EpochMicrosOf(at))

	// Clean create with explicit completed_max_age / completed_max_bytes overrides.
	overrideStmt := parse("CREATE SCHEDULE s SET cron = '*/5 * * * *', completed_max_age = 0s, completed_max_bytes = 1.5MiB")
	wantOverride := defaultSchedule(schedID)
	wantOverride.Cron = "*/5 * * * *"
	wantOverride.CompletedMaxAge = opt.Some[ids.DurationMicros](0)
	wantOverride.CompletedMaxSize = opt.Some[uint64](1536 << 10)
	wantOverride.Anchor = catalog.StampAt(ids.EpochMicrosOf(at))
	if created, vs := run(&sc, nil, map[string]catalog.ObjectID{"s": schedID}, map[catalog.ObjectID]*catalog.Schedule{schedID: wantOverride}, nil, overrideStmt); !created || len(vs) != 0 {
		t.Fatalf("override create = (%t, %v), want (true, nil)", created, vs)
	}
	badOverride := *wantOverride
	badOverride.CompletedMaxAge = opt.Some(catalog.ScheduleCompletedMaxAgeDefaultMicros)
	if _, vs := run(&sc, nil, map[string]catalog.ObjectID{"s": schedID}, map[catalog.ObjectID]*catalog.Schedule{schedID: &badOverride}, nil, overrideStmt); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "CREATE SCHEDULE gives") }) {
		t.Fatalf("mismatched completed_max_age violations = %v, want TX-2", vs)
	}

	// Clean create.
	created, vs := run(&sc, nil, map[string]catalog.ObjectID{"s": schedID}, map[catalog.ObjectID]*catalog.Schedule{schedID: want}, nil, createStmt)
	if !created || len(vs) != 0 {
		t.Fatalf("clean create = (%t, %v), want (true, nil)", created, vs)
	}
	// Missing name on create.
	if _, vs := run(&sc, nil, nil, map[catalog.ObjectID]*catalog.Schedule{schedID: want}, nil, createStmt); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "does not give the name s") }) {
		t.Fatalf("missing name violations = %v, want TX-2", vs)
	}
	// Wrong setting on create.
	badCreate := *want
	badCreate.MaxSizeBytes = 4 << 20
	if _, vs := run(&sc, nil, map[string]catalog.ObjectID{"s": schedID}, map[catalog.ObjectID]*catalog.Schedule{schedID: &badCreate}, nil, createStmt); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "CREATE SCHEDULE gives") }) {
		t.Fatalf("bad create def violations = %v, want TX-2", vs)
	}
	// Wrong completed_max_age on create (e.g. unset instead of 7d default).
	unsetAge := *want
	unsetAge.CompletedMaxAge = opt.None[ids.DurationMicros]()
	if _, vs := run(&sc, nil, map[string]catalog.ObjectID{"s": schedID}, map[catalog.ObjectID]*catalog.Schedule{schedID: &unsetAge}, nil, createStmt); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "CREATE SCHEDULE gives") }) {
		t.Fatalf("unset completed_max_age violations = %v, want TX-2", vs)
	}

	// Clean alter and wrong anchor on alter.
	sc.defs[schedID] = want
	alterTime := at.Add(time.Minute)
	alterStmt := parse("ALTER SCHEDULE s SET cron = '*/10 * * * *', completed_max_age = 1h, completed_max_bytes = 1048576B")
	wantAlter := *want
	wantAlter.Cron = "*/10 * * * *"
	wantAlter.CompletedMaxAge = opt.Some[ids.DurationMicros](3600_000_000)
	wantAlter.CompletedMaxSize = opt.Some[uint64](1048576)
	wantAlter.Anchor = catalog.StampAt(ids.EpochMicrosOf(alterTime))
	var alterVS []string
	if _, err := sc.CheckDefs(alterTime, func(name string) (catalog.ObjectID, bool) { return schedID, name == "s" }, nil, map[catalog.ObjectID]*catalog.Schedule{schedID: &wantAlter}, nil, []syntax.Statement{alterStmt}, func(inv, format string, args ...any) {
		alterVS = append(alterVS, inv+": "+fmt.Sprintf(format, args...))
	}); err != nil || len(alterVS) != 0 {
		t.Fatalf("clean alter = (%v, %v), want none", alterVS, err)
	}
	badAlter := wantAlter
	badAlter.Anchor = want.Anchor
	alterVS = nil
	if _, err := sc.CheckDefs(alterTime, func(name string) (catalog.ObjectID, bool) { return schedID, name == "s" }, nil, map[catalog.ObjectID]*catalog.Schedule{schedID: &badAlter}, nil, []syntax.Statement{alterStmt}, func(inv, format string, args ...any) {
		alterVS = append(alterVS, inv+": "+fmt.Sprintf(format, args...))
	}); err != nil || !slices.ContainsFunc(alterVS, func(s string) bool { return strings.Contains(s, "ALTER SCHEDULE gives") }) {
		t.Fatalf("bad alter anchor = (%v, %v), want TX-2", alterVS, err)
	}

	// Clean drop and missing dropped object.
	dropStmt := parse("DROP SCHEDULE s")
	if _, vs := run(&sc, map[string]catalog.ObjectID{"s": schedID}, nil, nil, []catalog.ObjectID{schedID}, dropStmt); len(vs) != 0 {
		t.Fatalf("clean drop violations = %v, want none", vs)
	}
	if _, vs := run(&sc, map[string]catalog.ObjectID{"s": schedID}, nil, nil, nil, dropStmt); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "does not delete the definition") }) {
		t.Fatalf("missing drop violations = %v, want TX-2", vs)
	}

	// Unexpected schedule descriptor and name.
	if _, vs := run(&sc, nil, map[string]catalog.ObjectID{"x": 99}, map[catalog.ObjectID]*catalog.Schedule{99: want}, nil, parse("SELECT 1")); len(vs) != 2 {
		t.Fatalf("unexpected write violations = %v, want 2 TX-2 violations", vs)
	}

	// Unified size setting rejects a quoted string literal.
	badSize := *want
	if err := scheduleSettings(&badSize, parse("CREATE SCHEDULE s SET cron = '*/5 * * * *', max_bytes = '8 MiB'").(*syntax.CreateSchedule).Settings); err == nil {
		t.Fatal("scheduleSettings accepted string literal for max_bytes, want error")
	}
}
