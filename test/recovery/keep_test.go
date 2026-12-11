//go:build osmiatest

package recovery_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// keepEnv names the environment variable with the directory for the files of
// the crashes that fail the check. Without it, the directory is
// osmia-recovery in the temporary directory of the operating system.
const keepEnv = "OSMIA_RECOVERY_KEEP"

// recordingFile is the file of a crash that TestRecoversFromAKeptCrash
// checks.
var recordingFile = flag.String("recording", "", "the file of a recording and a crash that a crash test kept; TestRecoversFromAKeptCrash checks that crash again")

// keepRoot returns the directory for the files of the crashes that fail the
// check. It is not a directory of the test, because the test removes those
// at its end.
func keepRoot() string {
	if dir := os.Getenv(keepEnv); dir != "" {
		return dir
	}
	return filepath.Join(os.TempDir(), "osmia-recovery")
}

// keptCrash is the content of the file of a crash that failed the check: the
// recording, the crash, and what the check wanted. The check of the crash
// can run again from it.
type keptCrash struct {
	// Boundary and Crash name the crash, as the message of the test does.
	Boundary int    `json:"boundary"`
	Crash    string `json:"crash"`
	// Failure is the message of the check that failed.
	Failure string `json:"failure"`
	// Fates holds the fate of each operation that was not durable at the
	// boundary, in the order of the recording.
	Fates []decidedFate `json:"fates"`
	// MustHave is the LSN of the last entry that the WAL reported as
	// committed before the boundary. Checkpoint is the LSN of the last
	// checkpoint that returned before the boundary: the Machine must start
	// at it or after it.
	MustHave   int `json:"must_have"`
	Checkpoint int `json:"checkpoint"`
	// Recording is the recording of the scenario.
	Recording *vfs.Recording `json:"recording"`
}

// kept returns the content of the file for the failure f of a crash of sc.
func (sc *scenario) kept(f *crashFailure) keptCrash {
	return keptCrash{
		Boundary: f.boundary, Crash: f.crash, Failure: f.Error(), Fates: f.fates,
		MustHave: f.mustHave, Checkpoint: f.checkpoint, Recording: sc.rec,
	}
}

// keepCrash writes c to a new file in the directory dir, which it makes when
// it does not exist. It returns the path of the file.
func keepCrash(dir string, c keptCrash) (_ string, err error) {
	data, err := json.Marshal(c, json.Deterministic(true))
	if err != nil {
		return "", fmt.Errorf("write the crash as JSON: %w", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	f, err := os.CreateTemp(dir, "crash-*.json")
	if err != nil {
		return "", err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	if _, err := f.Write(data); err != nil {
		return "", err
	}
	return f.Name(), nil
}

// crashOfFile reads the file of a crash at path. It returns the content of
// the file, and the disk that the crash of the file leaves: the recording,
// crashed at the boundary, with the fates of the file.
func crashOfFile(path string) (keptCrash, *vfs.Mem, error) {
	var c keptCrash
	data, err := os.ReadFile(path)
	if err != nil {
		return c, nil, fmt.Errorf("read the file of the crash: %w", err)
	}
	if err := json.Unmarshal(data, &c); err != nil {
		return c, nil, fmt.Errorf("read the file of the crash %s: %w", path, err)
	}
	if c.Recording == nil {
		return c, nil, fmt.Errorf("the file of the crash %s has no recording", path)
	}
	fates := map[int]vfs.Fate{}
	for _, f := range c.Fates {
		fates[f.Op] = f.Fate
	}
	var missing []int
	disk, err := c.Recording.Crash(c.Boundary, func(i int, _ vfs.Op) vfs.Fate {
		f, ok := fates[i]
		if !ok {
			missing = append(missing, i)
		}
		return f
	})
	if err != nil {
		return c, nil, fmt.Errorf("crash the recording of %s at boundary %d: %w", path, c.Boundary, err)
	}
	if len(missing) > 0 {
		return c, nil, fmt.Errorf("the file of the crash %s has no fate for the operations %v, which are not durable at boundary %d", path, missing, c.Boundary)
	}
	return c, disk, nil
}

// checkKeptCrash checks the recovery from the disk of the crash of the file
// at path. digests[n] is the state digest after the first n entries of the
// scenario. A check that fails has the message of the crash test. The
// Machine of the check runs its background work on ex.
func checkKeptCrash(ctx context.Context, ex *background.Executor, path string, digests []statemachine.Digest) error {
	c, disk, err := crashOfFile(path)
	if err != nil {
		return err
	}
	ops := c.Recording.Ops()
	var splits atomic.Int64
	if err := checkRecovery(ctx, ex, disk, c.MustHave, c.Checkpoint, digests, &splits); err != nil {
		return fmt.Errorf("crash at boundary %d of %d, after %v, with the fate %q: %w", c.Boundary, len(ops), opBefore(ops, c.Boundary), c.Crash, err)
	}
	return nil
}

// TestRecoversFromAKeptCrash checks again the crash of the file that the
// flag -recording names: a file that a crash test kept when the check of a
// crash failed. The test crashes the recording of the file at the boundary
// of the file, with the fates of the file, and fails as the crash test did
// while the recovery from that disk fails. Without the flag, the test is
// skipped.
//
// The recording holds what the code wrote to the disk. So the file shows a
// fix of the code that recovers. After a fix of the code that writes, the
// file still has the old writes, and the crash test shows the fix on a new
// recording.
func TestRecoversFromAKeptCrash(t *testing.T) {
	if *recordingFile == "" {
		t.Skip("the test runs only with the flag -recording and the file of a crash")
	}
	if err := checkKeptCrash(t.Context(), backgroundtest.New(t, clock.Real{}), *recordingFile, replayDigests(t, entries(t, crashEntries))); err != nil {
		t.Fatal(err)
	}
}

// TestACrashThatFailsTheCheckFailsAgainFromItsFile makes the check of a
// crash fail with a defect of the test-only build: the WAL reports an entry
// as committed before it synced it. The file of that crash then fails the
// check with the same message, also when the defect is off, because the
// recording has the writes of the WAL with the defect.
func TestACrashThatFailsTheCheckFailsAgainFromItsFile(t *testing.T) {
	const defect = "commit_without_fsync"
	testport.SetDefect(defect, true)
	t.Cleanup(func() { testport.SetDefect(defect, false) })
	sc := recordScenario(t)
	_, err := sc.checkEveryCrash(t.Context())
	testport.SetDefect(defect, false)
	failed, ok := errors.AsType[*crashFailure](err)
	if !ok {
		t.Fatalf("with a WAL that commits before it syncs, the check of every crash = %v, want the failure of a crash", err)
	}

	path, err := keepCrash(filepath.Join(t.TempDir(), "kept"), sc.kept(failed))
	if err != nil {
		t.Fatalf("keep the crash: %v", err)
	}
	again := checkKeptCrash(t.Context(), sc.ex, path, sc.digests)
	if again == nil || again.Error() != failed.Error() {
		t.Errorf("the check of the crash from its file = %v, want the failure of the first check: %v", again, failed)
	}

	// The file has the crash for a reader too.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var c struct {
		Boundary int    `json:"boundary"`
		Crash    string `json:"crash"`
		Failure  string `json:"failure"`
	}
	if err := json.Unmarshal(data, &c); err != nil {
		t.Fatal(err)
	}
	if c.Boundary != failed.boundary || c.Crash != failed.crash || c.Failure != failed.Error() {
		t.Errorf("the file has the boundary %d, the crash %q, and the failure %q, want %d, %q, and %q", c.Boundary, c.Crash, c.Failure, failed.boundary, failed.crash, failed.Error())
	}
}

// diskTree returns each file and each directory of disk, by its path. The
// value of a file is its data, and the value of a directory is "dir".
func diskTree(t *testing.T, disk *vfs.Mem) map[string]string {
	t.Helper()
	tree := map[string]string{}
	var walk func(dir string)
	walk = func(dir string) {
		names, err := disk.List(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range names {
			p := filepath.Join(dir, name)
			info, err := disk.Stat(p)
			if err != nil {
				t.Fatal(err)
			}
			if info.IsDir() {
				tree[p] = "dir"
				walk(p)
				continue
			}
			data, err := vfs.ReadFile(disk, p)
			if err != nil {
				t.Fatal(err)
			}
			tree[p] = string(data)
		}
	}
	walk("/")
	return tree
}

// TestTheFileOfACrashGivesTheDiskOfTheCrash keeps each crash of one boundary
// in a file, also the crashes that tear writes and the ones that decide at
// random. The disk from each file is the disk of the crash. The boundary is
// one at which the crashes leave the most disks.
func TestTheFileOfACrashGivesTheDiskOfTheCrash(t *testing.T) {
	sc := recordScenario(t)
	// decided returns the fates that the crash c decides at the boundary b,
	// and the disk that it leaves.
	decided := func(b int, c namedCrash) ([]decidedFate, *vfs.Mem) {
		var fates []decidedFate
		decide := c.crash(b)
		disk, err := sc.rec.Crash(b, func(i int, op vfs.Op) vfs.Fate {
			f := decide(i, op)
			fates = append(fates, decidedFate{Op: i, Fate: f})
			return f
		})
		if err != nil {
			t.Fatal(err)
		}
		return fates, disk
	}
	boundary, most := 0, 0
	for b := range len(sc.ops) + 1 {
		disks := map[string]bool{}
		for _, c := range crashes {
			_, disk := decided(b, c)
			disks[fmt.Sprint(diskTree(t, disk))] = true
		}
		if len(disks) > most {
			boundary, most = b, len(disks)
		}
	}
	if most < 4 {
		t.Fatalf("the crashes of a boundary leave %d disks at most, want a boundary with 4 or more", most)
	}
	dir := t.TempDir()
	for _, c := range crashes {
		fates, disk := decided(boundary, c)
		path, err := keepCrash(dir, keptCrash{Boundary: boundary, Crash: c.name, Fates: fates, Recording: sc.rec})
		if err != nil {
			t.Fatal(err)
		}
		kept, again, err := crashOfFile(path)
		if err != nil {
			t.Fatalf("the crash %q from its file: %v", c.name, err)
		}
		if kept.Boundary != boundary || kept.Crash != c.name {
			t.Errorf("the file has the boundary %d and the crash %q, want %d and %q", kept.Boundary, kept.Crash, boundary, c.name)
		}
		if got, want := diskTree(t, again), diskTree(t, disk); !maps.Equal(got, want) {
			t.Errorf("the disk of the crash %q at boundary %d from its file differs from the disk of the crash", c.name, boundary)
		}
	}
}

// TestCheckOfAKeptCrashFailsOnAFileThatDoesNotFit gives the check files that
// no crash test wrote.
func TestCheckOfAKeptCrashFailsOnAFileThatDoesNotFit(t *testing.T) {
	sc := recordScenario(t)
	recording, err := json.Marshal(sc.rec)
	if err != nil {
		t.Fatal(err)
	}
	// boundary is a boundary with an operation that is not durable.
	boundary := -1
	for b := range sc.ops {
		asked := false
		if _, err := sc.rec.Crash(b, func(int, vfs.Op) vfs.Fate { asked = true; return vfs.Fate{} }); err != nil {
			t.Fatal(err)
		}
		if asked {
			boundary = b
			break
		}
	}
	if boundary < 0 {
		t.Fatal("every operation of the recording is durable at every boundary")
	}
	for name, tc := range map[string]struct{ content, want string }{
		"a file that is not JSON":     {`{"boundary":`, "read the file of the crash"},
		"a file with no recording":    {`{"boundary":1}`, "has no recording"},
		"a boundary after the last":   {fmt.Sprintf(`{"boundary":%d,"recording":%s}`, len(sc.ops)+1, recording), "is not in the recording"},
		"a crash with a fate missing": {fmt.Sprintf(`{"boundary":%d,"recording":%s}`, boundary, recording), "has no fate for the operations"},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "crash.json")
			if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
				t.Fatal(err)
			}
			err := checkKeptCrash(t.Context(), sc.ex, path, sc.digests)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("the check of the file = %v, want an error with %q", err, tc.want)
			}
		})
	}
	if err := checkKeptCrash(t.Context(), sc.ex, filepath.Join(t.TempDir(), "missing.json"), sc.digests); err == nil || !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the check of a file that does not exist = %v, want an error that the file does not exist", err)
	}
}
