package queryprocessor

import (
	"bytes"
	"context"
	"crypto/rand"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type killWatchLogBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *killWatchLogBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *killWatchLogBuf) Reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.b.Reset()
}

func (l *killWatchLogBuf) AuditLines() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for line := range strings.SplitSeq(l.b.String(), "\n") {
		if strings.Contains(line, `"event":"audit"`) {
			out = append(out, line)
		}
	}
	return out
}

func TestControlKillWatchAuthOrderDiskFullAndAudit(t *testing.T) {
	var full atomic.Bool
	p, _ := startWithDiskFull(t, &full, true)
	var auditBuf killWatchLogBuf
	p.logger = logging.New(&auditBuf, slog.LevelError)
	batch(t, p,
		step("CREATE ROLE r_mon"),
		step("GRANT monitor TO r_mon"),
		step("CREATE ROLE r_adm"),
		step("GRANT admin TO r_adm"),
	)
	_, monLP := mintNamedToken(t, p, "r_mon", "tok_mon_kw", 93)
	monCap, err := auth.AuthorizeControl(monLP)
	if err != nil {
		t.Fatal(err)
	}
	_, admLP := mintNamedToken(t, p, "r_adm", "tok_adm_kw", 94)
	admCap, err := auth.AuthorizeControl(admLP)
	if err != nil {
		t.Fatal(err)
	}
	auditBuf.Reset()

	wreg := newFakeWatchRegistry(p)
	p.router = newWatchRouterWrapper(p.router, wreg)

	// Non-admin is rejected with PERMISSION_DENIED BEFORE BindKillUUID or watchreg.Kill.
	_, err = p.Control(t.Context(), "KILL WATCH 123", nil, monCap)
	wantReason(t, "monitor KILL WATCH 123", err, reasons.PermissionDenied)
	_, err = p.Control(t.Context(), "KILL WATCH NULL", nil, monCap)
	wantReason(t, "monitor KILL WATCH NULL", err, reasons.PermissionDenied)
	if len(wreg.killedIDs) != 0 {
		t.Fatalf("non-admin KILL WATCH probed watchreg.Kill: %v", wreg.killedIDs)
	}

	// Admin reaches BindKillUUID and receives TYPE_MISMATCH / INVALID_VALUE.
	_, err = p.Control(t.Context(), "KILL WATCH 123", nil, admCap)
	wantReason(t, "admin KILL WATCH 123", err, reasons.TypeMismatch)
	_, err = p.Control(t.Context(), "KILL WATCH NULL", nil, admCap)
	wantReason(t, "admin KILL WATCH NULL", err, reasons.InvalidValue)
	_, err = p.Control(t.Context(), "KILL WATCH $id", ParamMap{"id": {State: ParamNull}}, admCap)
	wantReason(t, "admin KILL WATCH $id=NULL", err, reasons.InvalidValue)
	res, err := p.Control(t.Context(), "KILL WATCH '00000000-0000-0000-0000-000000000000'", nil, admCap)
	if err != nil || res != (ControlResult{}) {
		t.Fatalf("admin KILL WATCH zero UUID = (%+v, %v), want zero result", res, err)
	}

	wid, err := ids.NewWatchID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var alive atomic.Bool
	alive.Store(true)
	callerCtx, cancelCaller := context.WithCancel(t.Context())
	defer cancelCaller()
	wreg.killFn = func(id ids.WatchID) bool {
		if id != wid {
			return false
		}
		if alive.Swap(false) {
			// Simulate caller disconnect right as watchreg.Kill claims the entry.
			cancelCaller()
			return true
		}
		return false
	}

	// KILL WATCH succeeds under DISK_FULL and emits one audit line with watch_id
	// even if callerCtx is canceled when Kill returns true.
	full.Store(true)
	res, err = p.Control(callerCtx, "kill watch $id", ParamMap{
		"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(wid.Bytes()))},
	}, admCap)
	if err != nil || res != (ControlResult{Count: 0, Changed: true}) {
		t.Fatalf("KILL WATCH live under DISK_FULL = (%+v, %v), want (Changed=true, nil)", res, err)
	}
	audits := auditBuf.AuditLines()
	if len(audits) != 1 {
		t.Fatalf("audit lines after KILL WATCH=true: %d (%v), want 1", len(audits), audits)
	}
	if !strings.Contains(audits[0], `"watch_id":"`+wid.String()+`"`) || !strings.Contains(audits[0], `"statement":"KILL WATCH $id"`) {
		t.Fatalf("unexpected KILL WATCH audit line: %s", audits[0])
	}

	// Repeat KILL WATCH returns Changed=false and emits zero extra audit lines.
	res, err = p.Control(t.Context(), "KILL WATCH $id", ParamMap{
		"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(wid.Bytes()))},
	}, admCap)
	if err != nil || res != (ControlResult{Count: 0, Changed: false}) {
		t.Fatalf("repeat KILL WATCH = (%+v, %v), want (Changed=false, nil)", res, err)
	}
	if got := len(auditBuf.AuditLines()); got != 1 {
		t.Fatalf("audit lines after repeat KILL WATCH=false: %d, want 1", got)
	}
}
