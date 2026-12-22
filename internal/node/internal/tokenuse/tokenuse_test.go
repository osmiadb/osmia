package tokenuse

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestTrackerPersistencePruningAndCadence(t *testing.T) {
	fsys := vfs.NewMem()
	dir := "/data"
	if err := fsys.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	clk := clock.NewVirtual(clock.Real{})
	start := clk.Now().UTC().Truncate(time.Microsecond)
	ex := background.New(background.Options{Clock: clk, Stepped: true})

	tr, err := Open(fsys, dir, clk, false)
	if err != nil {
		t.Fatal(err)
	}
	var bgErr error
	tr.Start(ex, func(err error) { bgErr = err })

	tr.RecordTokenUse(10, start)
	tr.RecordTokenUse(20, start.Add(5*time.Second))
	// Older timestamp must not move last_used_at backwards.
	tr.RecordTokenUse(10, start.Add(-time.Minute))
	if got, ok := tr.LastUsed(10); !ok || !got.Equal(start) {
		t.Fatalf("LastUsed(10) = (%v, %v), want %v", got, ok, start)
	}
	// File does not exist before 1 minute elapses.
	ex.RunUntilQuiet()
	if _, err := fsys.Stat(filepath.Join(dir, FileName)); err == nil {
		t.Fatal("token-usage flushed before FlushInterval elapsed")
	}

	if _, err := clk.Advance(FlushInterval); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	if bgErr != nil {
		t.Fatalf("background error: %v", bgErr)
	}

	// Re-open from disk and confirm timestamps survive.
	tr2, err := Open(fsys, dir, clk, false)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := tr2.LastUsed(20); !ok || !got.Equal(start.Add(5*time.Second)) {
		t.Fatalf("reloaded LastUsed(20) = (%v, %v)", got, ok)
	}

	// Prune removes absent tokens and persists on flush.
	tr2.Prune(func(id ids.ObjectID) bool { return id == 10 })
	if _, ok := tr2.LastUsed(20); ok {
		t.Fatal("expected token 20 to be pruned")
	}
	if err := tr2.Flush(); err != nil {
		t.Fatal(err)
	}
	tr3, err := Open(fsys, dir, clk, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := tr3.LastUsed(20); ok {
		t.Fatal("pruned token 20 reappeared after reload")
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}

	// Memory-only mode never writes to disk.
	memClk := clock.NewVirtual(clock.Real{})
	memTr, err := Open(nil, "", memClk, true)
	if err != nil {
		t.Fatal(err)
	}
	memTr.RecordTokenUse(99, start)
	if err := memTr.Flush(); err != nil {
		t.Fatal(err)
	}
	if got, ok := memTr.LastUsed(99); !ok || !got.Equal(start) {
		t.Fatalf("in-memory LastUsed(99) = (%v, %v)", got, ok)
	}
}

func TestEncodeDecodeMaxEntriesBound(t *testing.T) {
	entries := make([]Entry, MaxEntries)
	for i := range entries {
		entries[i] = Entry{TokenID: ids.ObjectID(i + 1), LastUsedMicros: ids.EpochMicros(i + 100)}
	}
	encoded, err := Encode(entries)
	if err != nil {
		t.Fatalf("Encode(MaxEntries=%d): %v", MaxEntries, err)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("Decode(MaxEntries=%d): %v", MaxEntries, err)
	}
	if len(decoded) != MaxEntries {
		t.Fatalf("len(decoded) = %d, want %d", len(decoded), MaxEntries)
	}
	if decoded[0] != entries[0] || decoded[len(decoded)-1] != entries[len(entries)-1] {
		t.Fatalf("decoded boundary mismatch: first=%+v last=%+v", decoded[0], decoded[len(decoded)-1])
	}
	tooMany := make([]Entry, MaxEntries+1)
	for i := range tooMany {
		tooMany[i] = Entry{TokenID: ids.ObjectID(i + 1), LastUsedMicros: 1}
	}
	if _, err := Encode(tooMany); err == nil {
		t.Fatalf("Encode(MaxEntries+1=%d) succeeded, want error", MaxEntries+1)
	}
}

func FuzzDecodeTokenUsage(f *testing.F) {
	seed1, err := Encode(nil)
	if err != nil {
		f.Fatal(err)
	}
	seed2, err := Encode([]Entry{
		{TokenID: 1, LastUsedMicros: 100},
		{TokenID: 42, LastUsedMicros: 999999},
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed1)
	f.Add(seed2)
	f.Add([]byte(nil))
	f.Add([]byte("OSMIATKU"))

	f.Fuzz(func(t *testing.T, data []byte) {
		var entries []Entry
		var derr error
		fuzzcheck.Alloc(t, len(data), func() {
			entries, derr = Decode(data)
		})
		if derr != nil {
			return
		}
		again, err := Encode(entries)
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		fuzzcheck.SameBytes(t, "token-usage", data, again)
		got, err := Decode(again)
		if err != nil || !slices.Equal(got, entries) {
			t.Fatalf("round-trip mismatch: (%+v, %v) vs %+v", got, err, entries)
		}
	})
}
