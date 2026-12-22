//go:build osmiatest

package streamupkeep

import (
	"reflect"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

func TestRetireScatteredOCCConflictPreservesNeedsPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const sid = ids.ObjectID(7)
		var lsn logentry.LSN
		appendStreamEvents(t, m, &lsn, logentry.StreamID(sid), 10)
		dpKey := streamkey.StreamDiffPendingKey(sid)
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: 5})},
		})
		lsnAtView := lsn

		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		raw, found, err := v.Get(dpKey)
		if err != nil || !found {
			t.Fatalf("seed diff_pending missing: found=%t err=%v", found, err)
		}

		// Intercept right before CommitOnce submits to force a concurrent
		// diff_pending update between View scan and commit.
		var sawHook bool
		var captured commitrequest.Request
		SetScatteredCommitHook(func(shardID ids.ShardID, req *commitrequest.Request) {
			if shardID != ids.ShardID("global") {
				return
			}
			sawHook = true
			captured = *req
			lsn++
			applyEntry(t, m, lsn, []logentry.Mutation{
				logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: 5, NeedsPass: true})},
			})
		})
		t.Cleanup(func() { SetScatteredCommitHook(nil) })

		leader := &stubLeader{answers: []commitrequest.Answer{{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict}}}
		r, sh := newTestRunner(t, clk, ex, m, leader)
		r.retirement.done = map[Work]bool{}
		w := Work{Kind: RetireWork, ID: sid}
		if _, err := r.retireScattered(t.Context(), r.shards[0], v, eventObject{id: sid}, dpKey, raw, w, scatteredChunkPositions); err != nil {
			t.Fatal(err)
		}
		_ = sh
		if !sawHook {
			t.Fatal("scattered commit hook did not run")
		}
		if captured.Snapshot != lsnAtView {
			t.Errorf("commit Snapshot = %d, want view LSN %d", captured.Snapshot, lsnAtView)
		}
		if !reflect.DeepEqual(captured.Reads, []commitrequest.Range{commitrequest.Point(dpKey)}) {
			t.Errorf("commit Reads = %+v, want [Point(diffPendingKey)]", captured.Reads)
		}
		wantWrites := []commitrequest.Range{commitrequest.Point(dpKey), commitrequest.Point(streamkey.StreamEndKey(sid))}
		if !reflect.DeepEqual(captured.Writes, wantWrites) {
			t.Errorf("commit Writes = %+v, want %+v", captured.Writes, wantWrites)
		}
		if !r.retirement.retry || !r.retirement.Finished(w) {
			t.Fatalf("after OCC conflict: retry=%t finished=%t, want true and true", r.retirement.retry, r.retirement.Finished(w))
		}
		v2, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v2.Close() }()
		after, found, err := v2.Get(dpKey)
		if err != nil || !found {
			t.Fatalf("diff_pending after OCC abort = (%t, %v), want preserved", found, err)
		}
		dp, err := streamkey.DecodeDiffPending(after)
		if err != nil || dp != (streamkey.DiffPending{Cursor: 5, NeedsPass: true}) {
			t.Fatalf("diff_pending after OCC abort = (%+v, %v), want {5, true}", dp, err)
		}
	})
}
