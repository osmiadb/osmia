package harness

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The check of the clock rules of a run gets the sends that can have made
// each commit: without them it cannot tell that the send after the restart
// ran the key again while its record was valid.
func TestCheckServerRunGivesTheClockCheckTheSendsOfACommit(t *testing.T) {
	key := workload.ReclaimMarkerKey(1)
	at := time.Unix(1_700_000_000, 0).UTC()
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	record := make([]byte, 1+32+8+8)
	record[0] = 0x01
	binary.BigEndian.PutUint64(record[33:41], uint64(at.UnixNano()))
	binary.BigEndian.PutUint64(record[41:49], uint64(at.Add(time.Hour).UnixNano()))
	data, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(at), Mutations: []logentry.Mutation{
		logentry.TablePut{Key: append(prefix, key...), Value: record},
	}})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	walDir := filepath.Join(dir, "data", serverWALDir)
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cl, err := commitlog.Open(vfs.OS{}, walDir, commitlog.Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatal(err)
	}
	sh, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		t.Fatal(err)
	}
	appended, err := sh.Append(t.Context(), data)
	if err != nil {
		t.Fatal(err)
	}
	accepted, ok := appended.(logentry.Accepted)
	if !ok {
		t.Fatalf("Append returned %T", appended)
	}
	if err := sh.WaitCommitted(t.Context(), accepted.Ticket); err != nil {
		t.Fatal(err)
	}
	if err := cl.Close(); err != nil {
		t.Fatal(err)
	}

	var events []history.Event
	for op, s := range []struct {
		life    int
		outcome history.Outcome
		reason  opt.Val[string]
	}{
		{0, history.Fail, opt.Some("TX_CONFLICT")},
		{0, history.Unknown, opt.None[string]()},
		{0, history.Unknown, opt.None[string]()},
		{1, history.Fail, opt.Some("NOT_NULL_VIOLATION")},
	} {
		req := history.Request{Life: s.life, EntryPoint: history.EntryGRPC, Body: history.ExecuteTxRequest{Key: opt.Some(key)}}
		events = append(events,
			history.Event{Index: 2 * op, Op: op, Kind: history.InvokeRequestEvent{Request: req}},
			history.Event{Index: 2*op + 1, Op: op, Kind: history.EndRequestEvent{Outcome: s.outcome, Error: opt.Some("refused"), Reason: s.reason}})
	}
	ends := workload.LifeEnds{Lives: []workload.LifeClock{
		{Life: 0, WallStart: at, WallEnd: at.Add(time.Minute), MonoElapsed: time.Minute},
		{Life: 1, WallStart: at.Add(time.Minute), WallEnd: at.Add(2 * time.Minute), MonoElapsed: time.Minute},
	}}
	res := &Result{Seed: 1, LogLayer: ServerLogLayer, Scenes: check.Scenes{}, History: events}
	if err := checkServerRunWithProbes(t.Context(), dir, filepath.Join(dir, "data"), res, false, false, ends, nil, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout(), check.SecretWatch{}, nil); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(res.Violations, func(v history.Violation) bool {
		return v.Invariant == "TX-6" && strings.Contains(v.Message, "bounded deletion clock")
	}) {
		t.Fatalf("violations = %+v, want TX-6 of the clock check", res.Violations)
	}
}
