package conformance

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func flipByteInFile(t *testing.T, path string, at int) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if at < 0 || at >= len(b) {
		at = len(b) / 2
	}
	b[at] ^= 0x01
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func largestFile(t *testing.T, paths []string) string {
	t.Helper()
	var bestPath string
	var bestSize int64 = -1
	for _, p := range paths {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Size() > bestSize || (fi.Size() == bestSize && p < bestPath) {
			bestPath = p
			bestSize = fi.Size()
		}
	}
	return bestPath
}

func TestSingleNodeCorruptionRecovery(t *testing.T) {
	parallel(t)

	bdir := t.TempDir()
	srcDir := t.TempDir()
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	s, ask := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep(createCpG),
		sqlStep("CREATE STREAM rec_s (body STRING)"),
	)
	cpInsert(t, cl, "", "cp_g", 1, 10000)
	if !procrunner.Until(processLimit, func() bool {
		if gauge(t, s, "osmia_columnar_parts") > 0 {
			return true
		}
		clk.step(time.Second)
		procrunner.WaitWallClockAdvance(t, 50*time.Millisecond)
		return false
	}) {
		t.Fatalf("osmia_columnar_parts stayed 0 at offset=%s", clk.offset())
	}
	cl.batch(t, sqlStep("EMIT INTO rec_s (body) VALUES ('stream-kept')"))
	waitBackupReady(t, cl)
	tAfterEmit := clk.now
	clk.step(time.Minute + 2*time.Second)
	waitRestorablePast(t, cl, tAfterEmit.Add(time.Second))

	// Append a tail write so the WAL tail has a committed frame beyond checkpoint.
	cl.batch(t, sqlStep("INSERT INTO cp_g (id, k, v, f, s, ts) VALUES (99999, 99999, 42, 1.5, 'tail-row', TIMESTAMP '2026-01-01T00:00:00Z')"))
	tAfterTail := clk.now
	clk.step(time.Minute + 2*time.Second)
	waitRestorablePast(t, cl, tAfterTail.Add(time.Second))
	if code := s.stop(t); code != 0 {
		t.Fatalf("source server exit = %d, want 0", code)
	}

	type corruptMode int
	const (
		corruptAll corruptMode = iota + 1
		corruptLargest
		corruptTail
	)
	targets := []struct {
		name    string
		glob    string
		mode    corruptMode
		trigger func(t *testing.T, cl *client)
	}{
		{
			name: "sstable",
			glob: filepath.Join("shards", "global", "kv", "*.data"),
			mode: corruptLargest,
			trigger: func(t *testing.T, rcl *client) {
				// Filter on the primary key so the scan reads KV SSTables rather than the columnar projection.
				got, _ := rcl.query(t, &osmiav1.QueryRequest{Sql: "SELECT count(*) FROM cp_g WHERE id >= 1"})
				if got.code == 0 {
					// Primary key and INDEX (k) entries can reside in separate SSTables.
					got, _ = rcl.query(t, &osmiav1.QueryRequest{Sql: "SELECT k FROM cp_g WHERE k >= 1 ORDER BY k"})
				}
				if got.code == 0 {
					t.Error("expected query against corrupt SSTable to fail")
				}
			},
		},
		{
			name: "cpart",
			glob: filepath.Join("shards", "*", "columnar", "*.cpart"),
			mode: corruptAll,
			trigger: func(t *testing.T, rcl *client) {
				got, _ := rcl.query(t, &osmiav1.QueryRequest{Sql: "SELECT k, count(*) AS c, sum(v) AS s, max(f) AS m, count(s) AS n, max(ts) AS t FROM cp_g GROUP BY k"})
				if got.code == 0 {
					t.Error("expected query against corrupt .cpart to fail")
				}
			},
		},
		{
			name: "seg",
			glob: ".seg",
			mode: corruptAll,
			trigger: func(t *testing.T, rcl *client) {
				got, _ := rcl.query(t, &osmiav1.QueryRequest{Sql: "SELECT body FROM rec_s"})
				if got.code == 0 {
					t.Error("expected query against corrupt .seg to fail")
				}
			},
		},
		{
			name: "tail_wal",
			glob: filepath.Join("wal", "*.wal"),
			mode: corruptTail,
		},
	}

	for _, tc := range targets {
		t.Run(tc.name, func(t *testing.T) {
			corruptDir := t.TempDir()
			copyBackupDir(t, srcDir, corruptDir)
			var matches []string
			if tc.glob == ".seg" {
				err = filepath.WalkDir(filepath.Join(corruptDir, "shards", "global", "streams"), func(p string, d os.DirEntry, werr error) error {
					if werr != nil {
						return werr
					}
					if !d.IsDir() && strings.HasSuffix(p, ".seg") {
						matches = append(matches, p)
					}
					return nil
				})
			} else {
				matches, err = filepath.Glob(filepath.Join(corruptDir, tc.glob))
			}
			if err != nil || len(matches) == 0 {
				t.Fatalf("no files matching %s in %s (err=%v)", tc.glob, corruptDir, err)
			}
			slices.Sort(matches)
			switch tc.mode {
			case corruptAll:
				for _, target := range matches {
					flipByteInFile(t, target, -1)
				}
			case corruptLargest:
				flipByteInFile(t, largestFile(t, matches), -1)
			case corruptTail:
				// Re-seed WAL tail corruption cleanly via existing helper on the copied dir.
				target := matches[len(matches)-1]
				b, rerr := os.ReadFile(target)
				if rerr != nil {
					t.Fatal(rerr)
				}
				flipByteInFile(t, target, max(0, len(b)-10))
			default:
				t.Fatalf("unknown corrupt mode %d", tc.mode)
			}

			if tc.trigger == nil {
				p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", corruptDir}, nil)
				wantStopLine(t, p, "data_corrupted")
			} else {
				p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", corruptDir}, nil)
				rs := awaitOrCheckStopped(t, p)
				if rs != nil {
					tc.trigger(t, newClient(t, rs, entryGRPC))
				}
				wantStopLine(t, p, "data_corrupted")
			}

			// Restore from backup to a new --data-dir and boot with a new --backup-url.
			recoveredDir := filepath.Join(t.TempDir(), "recovered")
			r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", recoveredDir}, nil, "")
			if r.code != 0 {
				t.Fatalf("restore exit = %d, stderr = %q", r.code, r.stderr)
			}
			rs, _ := startBackupServer(t, recoveredDir, "file://"+t.TempDir(), nil, nil, false)
			rcl := newClient(t, rs, entryGRPC)
			if got := queryCount(t, rcl, "SELECT count(*) FROM cp_g"); got != 10001 {
				t.Fatalf("recovered cp_g count = %d, want 10001", got)
			}
			if got := querySingleString(t, rcl, "SELECT s FROM cp_g WHERE k = 99999"); got != "tail-row" {
				t.Fatalf("recovered tail row = %q, want tail-row", got)
			}
			if got := querySingleString(t, rcl, "SELECT body FROM rec_s"); got != "stream-kept" {
				t.Fatalf("recovered stream event = %q, want stream-kept", got)
			}
			if code := rs.stop(t); code != 0 {
				t.Fatalf("recovered server exit = %d, want 0", code)
			}
		})
	}
}

func awaitOrCheckStopped(t *testing.T, p *process) *osmiaServer {
	t.Helper()
	var startedAddr string
	lines, ok := p.awaitLines(func(lines []outputLine) bool {
		for _, l := range lines {
			if strings.Contains(l.text, "data_corrupted") {
				return true
			}
			if strings.Contains(l.text, "server_started") {
				return true
			}
		}
		return false
	})
	if !ok {
		return nil
	}
	for _, l := range lines {
		if strings.Contains(l.text, "data_corrupted") {
			return nil
		}
		if strings.Contains(l.text, "server_started") {
			startedAddr = parseStartedAddr(l.text)
		}
	}
	if startedAddr == "" {
		return nil
	}
	return &osmiaServer{p: p, addr: startedAddr}
}

func parseStartedAddr(line string) string {
	_, rest, ok := strings.Cut(line, `"address":"`)
	if !ok {
		return ""
	}
	addr, _, ok := strings.Cut(rest, `"`)
	if !ok {
		return ""
	}
	return addr
}
