//go:build osmiatest

package node

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// The drop of the target discards its events from the outbox, which logs
// outbox_event_discarded once for the target on the shard, and counts them
// in the discarded events of the cause target_dropped. The events for
// another target still go.
func TestTheDropOfTheTargetDiscardsItsEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		o := withExecutor(t, Options{InMemory: true, Clock: clock.NewVirtual(clock.Real{}), Metrics: reg, Logger: logging.New(&buf, slog.LevelInfo)})
		n := leadNode(t, o)
		events, jobs := outboxTargets(t, n)
		ts := distinctTenants(t, 3)
		a, b, c := ts[0], ts[1], ts[2]
		setOutboxPaused(t, n, true)
		emitAsync(t, n, a, events, b, 'd', 2)
		emitAsync(t, n, a, events, c, 'e', 1)
		toJobs := emitAsync(t, n, a, jobs, "", 'q', 1)
		n.o.Executor.RunUntilQuiet()
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.DescriptorKey(events.id)},
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, events.name)},
		}, nil)
		setOutboxPaused(t, n, false)
		checkStored(t, n, jobs, "", toJobs)
		sh := shardOf(n, a)
		if got := countKeys(t, sh, outboxkey.OutboxDestIndexAllSpan()); got != 0 {
			t.Errorf("the sender holds %d groups after the drop of their target, want 0", got)
		}
		if _, discarded := n.metricsAgg.OutboxOf(sh.id); discarded[metrics.OutboxTargetDropped] != 3 {
			t.Errorf("the shard counts %v discarded events, want 3 of the cause target_dropped", discarded)
		}
		lines := strings.Count(buf.String(), `"event":"outbox_event_discarded"`)
		want := fmt.Sprintf(`"shard_id":%q,"target_type":"STREAM","target_schema":"public","target_name":"events","cause":"target_dropped"`, sh.id)
		if lines != 1 || !strings.Contains(buf.String(), want) {
			t.Errorf("the log has %d lines of outbox_event_discarded, want one with %s:\n%s", lines, want, buf.String())
		}
	})
}
