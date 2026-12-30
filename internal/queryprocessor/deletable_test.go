package queryprocessor

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestProcessorAgeDeletionAndIdempotencyUseDeletableUpTo(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	base := ids.EpochMicrosOf(clk.WallNow().Time()).Time()
	cutoff := ids.EpochMicrosOf(base)

	l := newEnv(t, true).start(t, clk)
	l.deletableUpTo = func() ids.EpochMicros { return cutoff }

	batch(t, l, step("CREATE TABLE ttl_d (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
	// Row 1 expires at base + 7d.
	due7d := base.Add(7 * 24 * time.Hour)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step(fmt.Sprintf("INSERT INTO ttl_d (id, exp) VALUES (1, TIMESTAMP '%s')", due7d.UTC().Format(time.RFC3339Nano))),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Idempotency key "k7" with TTL 7d (expires at base + 7d).
	var replayed []byte
	k7 := &Idempotency{
		Key:      "k7",
		TTL:      7 * 24 * time.Hour,
		Hash:     [32]byte{1},
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func(b []byte) error { replayed = append([]byte(nil), b...); return nil },
	}
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO ttl_d (id, exp) VALUES (2, TIMESTAMP '2100-01-01T00:00:00Z')")}, nil, k7); err != nil {
		t.Fatal(err)
	}

	coord := NewJobCoordinator(l)
	tid := tableIDOf(t, l, "ttl_d")

	// W jumps 20 days ahead while D advances only 12h30m (25 * 30m).
	if _, err := clk.Advance(20 * 24 * time.Hour); err != nil {
		t.Fatal(err)
	}
	cutoff = ids.EpochMicrosOf(base.Add(12*time.Hour + 30*time.Minute))

	out, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tid})
	if err != nil {
		t.Fatal(err)
	}
	comm, ok := out.(TTLChunkCommitted)
	if !ok {
		t.Fatalf("ExecuteTTLChunk outcome = %#v, want TTLChunkCommitted", out)
	}
	if comm.DeletedRows != 0 {
		t.Fatalf("row with 7d TTL deleted while D at +12h30m: deleted=%d", comm.DeletedRows)
	}
	if got := comm.DeletableUpTo; !got.Equal(cutoff.Time()) {
		t.Fatalf("TTLChunkCommitted.DeletableUpTo = %v, want D=%v", got, cutoff.Time())
	}

	// Idempotency key "k7" must still replay (not re-run) while D is at +12h30m even though W is +20d.
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO ttl_d (id, exp) VALUES (99, TIMESTAMP '2100-01-01T00:00:00Z')")}, nil, k7); err != nil {
		t.Fatalf("k7 replay failed while D at +12h30m: %v", err)
	}
	if string(replayed) != "ok" {
		t.Fatalf("k7 replayed = %q, want %q", replayed, "ok")
	}
	rows := querySingleInt64s(t, l, "SELECT id FROM ttl_d ORDER BY id")
	if len(rows) != 2 || rows[0] != 1 || rows[1] != 2 {
		t.Fatalf("rows after k7 resend = %v, want [1 2] (k7 must replay, row 1 must survive)", rows)
	}

	// Finished-job retention snapshot uses DeletableUpTo(), not W.
	snap, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.GlobalID)
	if err != nil {
		t.Fatal(err)
	}
	if snap.DeletableUpTo != cutoff {
		t.Fatalf("ReadShardJobSnapshot.DeletableUpTo = %v, want D=%v", snap.DeletableUpTo.Time(), cutoff.Time())
	}

	// Now simulate W correction back to base + 30m while D stands at base + 12h30m:
	// DeletableUpTo() = min(W, D) = base + 30m. A newly written 1h-TTL row and 1h-TTL
	// idempotency key must survive immediately.
	corrected := ids.EpochMicrosOf(base.Add(30 * time.Minute))
	cutoff = corrected
	due1h := corrected.Time().Add(time.Hour)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step(fmt.Sprintf("INSERT INTO ttl_d (id, exp) VALUES (3, TIMESTAMP '%s')", due1h.UTC().Format(time.RFC3339Nano))),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	out2, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tid})
	if err != nil {
		t.Fatal(err)
	}
	if comm2, ok := out2.(TTLChunkCommitted); !ok || comm2.DeletedRows != 0 {
		t.Fatalf("newly written 1h-TTL row deleted after correction: %#v", out2)
	}
}

func TestProcessorStartRequiresDeletableUpTo(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	env := newEnv(t, true)
	state := stateViews{env.machine.Views()}
	_, err := Start(t.Context(), Config{
		Storage:       state,
		Journal:       env.log,
		Clock:         clk,
		PendingAudits: NewPendingAudits(),
	})
	if err == nil {
		t.Fatal("queryprocessor.Start with nil DeletableUpTo returned nil error")
	}
}

// The writes of a TTL chunk read the current date, as a DELETE of a user
// does, and not the time that bounds the deadlines.
func TestTTLDeleteHookDefaultNowIsTheCurrentDate(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	base := ids.EpochMicrosOf(clk.WallNow().Time()).Time()
	cutoff := ids.EpochMicrosOf(base)

	l := newEnv(t, true).start(t, clk)
	l.deletableUpTo = func() ids.EpochMicros { return cutoff }

	batch(t, l, step("CREATE STREAM hook_s (id INT64, at TIMESTAMP DEFAULT NOW())"),
		step("CREATE TABLE hook_src (id INT64, exp TIMESTAMP, PRIMARY KEY (id), ON DELETE EMIT INTO hook_s (id) VALUES (id)) SET ttl = exp"))
	batch(t, l, step(fmt.Sprintf("INSERT INTO hook_src (id, exp) VALUES (1, %s), (2, %s)",
		ttlTS(base.Add(24*time.Hour)), ttlTS(base.Add(100*24*time.Hour)))))

	w := base.Add(40 * 24 * time.Hour)
	if _, err := clk.Advance(w.Sub(base)); err != nil {
		t.Fatal(err)
	}
	cutoff = ids.EpochMicrosOf(base.Add(10 * 24 * time.Hour))

	batch(t, l, step("DELETE FROM hook_src WHERE id = 2"))
	out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "hook_src")})
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := out.(TTLChunkCommitted); !ok || c.DeletedRows != 1 {
		t.Fatalf("ExecuteTTLChunk outcome = %#v, want one deleted row", out)
	}

	atW := querySingleInt64s(t, l, "SELECT id FROM hook_s WHERE at >= "+ttlTS(w)+" AND at < "+ttlTS(w.Add(24*time.Hour))+" ORDER BY id")
	all := querySingleInt64s(t, l, "SELECT id FROM hook_s ORDER BY id")
	if !slices.Equal(all, []int64{1, 2}) || !slices.Equal(atW, all) {
		t.Fatalf("hook events = %v, of which %v have DEFAULT NOW() at the current date %v; want both of [1 2]", all, atW, w)
	}
}
