package check

import (
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
)

func TestCheckStopBackupSupersededRequiresExit3(t *testing.T) {
	ev := events.BackupSuperseded(dberr.Msg{}, 1, 2).Event()
	good := Stop{
		Want:     ev,
		Stopped:  true,
		ExitCode: serverexitcodes.Code3.Code(),
		Lines: []LogLine{
			{Level: "info", Event: "server_started", Text: `{"level":"info","event":"server_started"}`},
			{Level: "error", Event: ev, Text: `{"level":"error","event":"backup_superseded"}`},
		},
	}
	if vs := CheckStop(good, nil); len(vs) != 0 {
		t.Fatalf("CheckStop(backup_superseded exit 3) = %+v, want no violations", vs)
	}
	bad := good
	bad.ExitCode = serverexitcodes.Code1.Code()
	if vs := CheckStop(bad, nil); len(vs) == 0 {
		t.Fatalf("CheckStop(backup_superseded exit 1) = empty, want violation")
	}
}
