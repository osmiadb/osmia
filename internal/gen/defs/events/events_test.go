package events

import (
	"log/slog"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
)

func TestRecordOfAnEvent(t *testing.T) {
	r := DiskSpaceLow(10, 20)
	if r.Event() != "disk_space_low" || r.Level() != slog.LevelWarn || r.Message() != "free disk space is running low" {
		t.Errorf("DiskSpaceLow gives the event %q at the level %v with the message %q", r.Event(), r.Level(), r.Message())
	}
	want := []slog.Attr{slog.Uint64("disk_free_bytes", 10), slog.Uint64("disk_write_stop_bytes", 20)}
	if got := r.Fields(); !slices.EqualFunc(got, want, slog.Attr.Equal) {
		t.Errorf("DiskSpaceLow gives the fields %v, want %v", got, want)
	}
	r.Fields()[0] = slog.Int64("changed", 0)
	if got := r.Fields(); !slices.EqualFunc(got, want, slog.Attr.Equal) {
		t.Errorf("a change to the result of Fields changed the record: %v", got)
	}
}

func TestRecordOfEachType(t *testing.T) {
	settings := []slog.Attr{slog.Bool("in_memory", true)}
	r := ServerStarted(dberr.Sprintf("1.2.0"), dberr.Sprintf("127.0.0.1:7600"), settings)
	want := []slog.Attr{slog.String("version", "1.2.0"), slog.String("address", "127.0.0.1:7600"), slog.Any("settings", slog.GroupValue(settings...))}
	if got := r.Fields(); !slices.EqualFunc(got, want, slog.Attr.Equal) {
		t.Errorf("ServerStarted gives the fields %v, want %v", got, want)
	}

	r = StartupFailed(dberr.Sprintf("bad setting"))
	if got := r.Fields(); !slices.EqualFunc(got, []slog.Attr{slog.String("error", "bad setting")}, slog.Attr.Equal) {
		t.Errorf("StartupFailed gives the fields %v", got)
	}

	roles := []dberr.Msg{dberr.Sprintf("admin")}
	r = Audit(dberr.Sprintf("SELECT 1"), roles, nil, nil, nil, dberr.Sprintf("trace"), nil, nil, nil, nil, nil, nil, nil)
	roles[0] = dberr.Sprintf("changed")
	if got := r.Fields()[1].Value.Any(); !slices.Equal(got.([]string), []string{"admin"}) {
		t.Errorf("Audit gives the role names %v, want [admin]", got)
	}

	// No role names give a nil list, which a line writes as null.
	r = Audit(dberr.Sprintf("SELECT 1"), nil, nil, nil, nil, dberr.Sprintf("trace"), nil, nil, nil, nil, nil, nil, nil)
	if got := r.Fields()[1].Value.Any(); got.([]string) != nil {
		t.Errorf("Audit with no role names gives %#v, want a nil list", got)
	}
}

func TestOptionalFields(t *testing.T) {
	keys := func(r Record) []string {
		var out []string
		for _, a := range r.Fields() {
			out = append(out, a.Key)
		}
		return out
	}
	if got := keys(Audit(dberr.Sprintf("SELECT 1"), nil, nil, nil, nil, dberr.Sprintf("trace"), nil, nil, nil, nil, nil, nil, nil)); !slices.Equal(got, []string{"statement", "role_names", "trace_id"}) {
		t.Errorf("Audit with no optional field gives the fields %v", got)
	}
	name, issuer, subject := dberr.Sprintf("t"), dberr.Sprintf("i"), dberr.Sprintf("s")
	tenantType, tenantID, shardID := dberr.Sprintf("public.tk"), dberr.Sprintf("a"), dberr.Sprintf("s0")
	count := uint64(3)
	queryID := dberr.Sprintf("0123456789abcdef0123456789abcdef")
	watchID := dberr.Sprintf("fedcba9876543210fedcba9876543210")
	jobID := dberr.Sprintf("019512ef-0000-7000-8000-000000000001")
	if got := keys(Audit(dberr.Sprintf("SELECT 1"), nil, &name, &issuer, &subject, dberr.Sprintf("trace"), &tenantType, &tenantID, &shardID, &count, &queryID, &watchID, &jobID)); !slices.Equal(got, []string{"statement", "role_names", "token_name", "token_issuer_name", "subject", "trace_id", "tenant_type", "tenant", "shard_id", "count", "query_id", "watch_id", "job_id"}) {
		t.Errorf("Audit with every optional field gives the fields %v", got)
	}
	path := dberr.Sprintf("/tmp/token")
	if got := AdminTokenCreated(&path).Fields(); !slices.EqualFunc(got, []slog.Attr{slog.String("path", "/tmp/token")}, slog.Attr.Equal) {
		t.Errorf("AdminTokenCreated gives the fields %v", got)
	}
}

func TestRecordOfAnEventWithNoFields(t *testing.T) {
	r := ServerStopping()
	if r.Event() != "server_stopping" || r.Level() != slog.LevelInfo || r.Message() != "server stopping" || len(r.Fields()) != 0 {
		t.Errorf("ServerStopping gives %q at the level %v with the message %q and the fields %v", r.Event(), r.Level(), r.Message(), r.Fields())
	}
}

func TestZeroRecordHasNoEvent(t *testing.T) {
	var r Record
	if r.Event() != "" || r.Message() != "" || len(r.Fields()) != 0 {
		t.Errorf("the zero Record has the event %q, the message %q, and the fields %v", r.Event(), r.Message(), r.Fields())
	}
}
