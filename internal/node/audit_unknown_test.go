package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestCanceledDDLAuditEmitsWhenApplied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var auditBuf lockedBuffer
		gateFS := newWALSyncGateFS()
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:     gateFS,
			Dir:    "/data",
			Clock:  clock.Real{},
			Stop:   h.Stop,
			Logger: logging.New(&auditBuf, slog.LevelError),
		}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		t.Cleanup(func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close node: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}
		v0 := n.meta.machine.AppliedLSN()

		// Pause WAL sync for CREATE ROLE so canceling ctx1 returns Unknown
		// before the entry commits or applies.
		hit, release := gateFS.arm()
		defer release()

		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		w1 := testworkers.Start(1, func(int) error {
			_, err := executeTx(lead, ctx1, tenant.Key{}, []queryprocessor.Step{
				{SQL: "CREATE ROLE r_canceled_wal"},
			}, nil, nil)
			return err
		})
		<-hit
		cancel1()
		if err := w1.Wait(); !errors.Is(err, context.Canceled) {
			t.Fatalf("CREATE ROLE err = %v, want context.Canceled", err)
		}
		if got := auditBuf.String(); strings.Contains(got, "r_canceled_wal") {
			t.Fatalf("audit emitted before apply confirmation: %s", got)
		}

		// Releasing WAL sync lets the appended entry commit and apply; Meta's
		// shardApplier flushes the pending audit exactly once.
		release()
		waitTestShardApplied(t, n.meta, v0+1)
		synctest.Wait()

		var matched int
		for line := range strings.SplitSeq(strings.TrimSpace(auditBuf.String()), "\n") {
			if line == "" {
				continue
			}
			var rec map[string]any
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("decode audit line %q: %v", line, err)
			}
			if rec["event"] == "audit" && rec["statement"] == "CREATE ROLE r_canceled_wal" {
				matched++
			}
		}
		if matched != 1 {
			t.Fatalf("matched %d audit lines for CREATE ROLE r_canceled_wal, want 1; log:\n%s", matched, auditBuf.String())
		}
	})
}
