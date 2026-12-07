package harness

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/storage/columnar"
)

// The checks of the invariants of the Columnar Store at the boundary between
// the Journal and the State Machine.
//
//   - CL-1: CheckModel compares the rows of the Columnar Store of a State
//     Machine with the rows that the committed entries append, delete, and
//     expire, at the LSN of its state: no row is lost, other than by a
//     deletion or an expiry, and the rows of an entry are there exactly when
//     its table changes are. A start after a crash replays the entries after
//     its checkpoint, and the check runs on the state that it builds.
//   - CL-2: CheckViews compares the rows that each view of a life reads, at
//     the end of the life, with the rows of the committed entries up to the
//     LSN of the view. The life holds the views while its State Machine
//     applies later entries, flushes its MemParts, and runs its merges and
//     rewrites.
//   - CL-3: CheckParts applies the same committed entries, with the same
//     checkpoints and the same steps after each entry, to a new State
//     Machine, and compares the names of its parts with the names of the
//     parts of the run.
//   - CL-4: CheckColumnarFiles checks the files that a State Machine leaves
//     in the directory of its Columnar Store when it closes: each file is a
//     part that the state names, and after each step ran, no deletion waits
//     for a rewrite of a part that holds its rows.
//
// A State Machine of a life with the load runs the steps of its Columnar
// Store after each entry, until it plans none, on the goroutine of the
// entries, so that the steps are a function of the entries and the
// checkpoints, as CL-3 needs, and run while the views of the life are open,
// as CL-2 needs.

// CheckNameColumnar is the name of the checks of the Columnar Store.
const CheckNameColumnar = "columnar"

// stepsMax is the most steps that runSteps runs after one entry. The steps
// of one entry end long before: each one merges or rewrites parts that no
// later step of the entry takes again.
const stepsMax = 1000

// runSteps runs the steps of the Columnar Store of m until it plans none.
// A failure of a step stops m, as it stops a server.
func runSteps(m interface {
	PlanColumnarStep() (*columnar.Step, error)
	CommitColumnarStep(*columnar.Step) error
}) error {
	for range stepsMax {
		st, err := m.PlanColumnarStep()
		if err != nil || st == nil {
			return err
		}
		err = st.Run()
		if err == nil {
			err = m.CommitColumnarStep(st)
		}
		st.Release()
		if err != nil {
			return fmt.Errorf("a step of the columnar store: %w", err)
		}
	}
	return fmt.Errorf("the columnar store planned more than %d steps after one entry", stepsMax)
}

// readSnapshot returns the rows of each table of the Columnar Store that sn
// reads, in the order of a scan.
func readSnapshot(sn *columnar.Snapshot) (map[uint64][]columnar.Row, error) {
	tables, err := sn.Tables()
	if err != nil {
		return nil, err
	}
	out := map[uint64][]columnar.Row{}
	for _, table := range tables {
		err := sn.Scan(table, columnar.ScanOptions{}, func(r columnar.Row) error {
			out[table] = append(out[table], r)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// compareColumnar returns a violation of invariant for each table of the
// Columnar Store whose rows in got are not its rows in want, the model of
// the committed entries up to lsn. what names got.
func compareColumnar(check, invariant, what string, want, got map[uint64][]columnar.Row, lsn logentry.LSN) []Violation {
	var vs []Violation
	ids := slices.Sorted(maps.Keys(want))
	for id := range got {
		if _, ok := want[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		w, g := want[id], got[id]
		if len(g) != len(w) {
			vs = append(vs, Violation{Check: check, Invariant: invariant, Message: fmt.Sprintf("table %d of %s has %d rows, and the committed entries up to LSN %d leave %d", id, what, len(g), lsn, len(w))})
			continue
		}
		for i := range w {
			if g[i].Tenant != w[i].Tenant || g[i].Time != w[i].Time || g[i].Seq != w[i].Seq || g[i].LSN != w[i].LSN || !bytes.Equal(g[i].Value, w[i].Value) {
				vs = append(vs, Violation{Check: check, Invariant: invariant, Message: fmt.Sprintf("row %d of table %d of %s is not the row that the committed entries up to LSN %d put there", i, id, what, lsn)})
				break
			}
		}
	}
	return vs
}

// checkViewRows checks CL-2 on the view v: it read the rows of the Columnar
// Store that the committed entries leave at its LSN.
func checkViewRows(commits []Commit, v TableState) []Violation {
	what := fmt.Sprintf("the columnar store of the view at LSN %d", v.LSN)
	if v.ColumnarError != "" {
		return []Violation{{Check: CheckNameColumnar, Invariant: "CL-2", Message: fmt.Sprintf("%s did not read its rows: %s", what, v.ColumnarError)}}
	}
	m, err := ModelOf(commits, v.LSN)
	if err != nil {
		return []Violation{{Check: CheckNameColumnar, Invariant: "CL-2", Message: fmt.Sprintf("%s reads the rows up to LSN %d, and the committed entries build no model at that LSN: %v", what, v.LSN, err)}}
	}
	return compareColumnar(CheckNameColumnar, "CL-2", what, m.Columnar, v.Columnar, v.LSN)
}

// ColumnarFiles is what a State Machine left of its Columnar Store when it
// closed.
type ColumnarFiles struct {
	// Files are the names of the files in the directory of the Columnar
	// Store after the close.
	Files []string `json:"files,omitempty"`
	// Parts are the names of the parts that the durable state names, and
	// Tombstones the number of the deletions that it keeps for a rewrite.
	Parts      []string `json:"parts,omitempty"`
	Tombstones int      `json:"tombstones,omitzero"`
	// Quiet says that the State Machine ran the steps of its Columnar
	// Store until it planned none, after its last entry.
	Quiet bool `json:"quiet,omitzero"`
}

// listColumnar returns the names of the files of the Columnar Store of the
// State Machine in the directory dir of disk, in order.
func listColumnar(disk vfs.FS, dir string) ([]string, error) {
	names, err := disk.List(filepath.Join(dir, columnarDir))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list the files of the columnar store: %w", err)
	}
	slices.Sort(names)
	return names, nil
}

// columnarDir is the directory of the Columnar Store in the directory of a
// State Machine.
const columnarDir = "columnar"

// readParts returns the names of the parts that the keys of m name, in
// order, and the number of the keys of the deletions.
func readParts(m *machine) ([]string, int, error) {
	var parts []string
	err := m.tables.Scan(keys.ColumnarPart.Tag(), keys.ColumnarPart.End(), func(key, value []byte) error {
		p, err := columnar.DecodePart(key, value)
		if err != nil {
			return err
		}
		parts = append(parts, p.Name())
		return nil
	})
	if err != nil {
		return nil, 0, fmt.Errorf("read the parts of the columnar store: %w", err)
	}
	tombs := 0
	err = m.tables.Scan(keys.ColumnarTombstone.Tag(), keys.ColumnarTombstone.End(), func([]byte, []byte) error {
		tombs++
		return nil
	})
	if err != nil {
		return nil, 0, fmt.Errorf("read the deletions of the columnar store: %w", err)
	}
	slices.Sort(parts)
	return parts, tombs, nil
}

// CheckColumnarFiles checks CL-4 on f, which a State Machine left: each file
// in the directory of the Columnar Store is a part that the state names, so
// no file keeps the rows of a part that a step or a deletion replaced, and
// with Quiet, no deletion waits for a rewrite. Each part that the state
// names holds only the rows of the committed entries, which CheckModel
// checks: so no file holds a row that a deletion or an expiry removed. what
// names the State Machine.
func CheckColumnarFiles(what string, f ColumnarFiles) []Violation {
	var vs []Violation
	add := func(format string, args ...any) {
		vs = append(vs, Violation{Check: CheckNameColumnar, Invariant: "CL-4", Message: fmt.Sprintf(format, args...)})
	}
	var extra []string
	for _, name := range f.Files {
		if _, found := slices.BinarySearch(f.Parts, name); !found {
			extra = append(extra, name)
		}
	}
	if len(extra) > 0 {
		add("after %s closed, the directory of its columnar store holds %d files that its state does not name, such as %s", what, len(extra), extra[0])
	}
	if f.Quiet && f.Tombstones > 0 {
		add("after %s ran each step of its columnar store, %d deletions still wait for a rewrite of a part that holds their rows", what, f.Tombstones)
	}
	return vs
}

// CheckParts checks CL-3: it applies the committed entries up to lsn to a
// new State Machine, with a checkpoint after each entry whose LSN is a
// multiple of every when every is not 0, and the steps of its Columnar Store
// after each entry, as the State Machine of the run did, and closes it. The
// state must name the parts parts of the run, by the same names.
func CheckParts(commits []Commit, lsn logentry.LSN, every int, parts []string) []Violation {
	add := func(format string, args ...any) []Violation {
		return []Violation{{Check: CheckNameColumnar, Invariant: "CL-3", Message: fmt.Sprintf(format, args...)}}
	}
	got, err := replayParts(commits, lsn, every)
	if err != nil {
		return add("the same entries up to LSN %d, with the same checkpoints and steps, do not apply to a new state machine: %v", lsn, err)
	}
	if slices.Equal(got, parts) {
		return nil
	}
	var onlyRun, onlyReplay []string
	for _, name := range parts {
		if _, found := slices.BinarySearch(got, name); !found {
			onlyRun = append(onlyRun, name)
		}
	}
	for _, name := range got {
		if _, found := slices.BinarySearch(parts, name); !found {
			onlyReplay = append(onlyReplay, name)
		}
	}
	return add("the same entries up to LSN %d, with the same checkpoints and steps, give other parts: the run has %d parts that the replay does not have, such as %s, and the replay has %d parts that the run does not have", lsn, len(onlyRun), firstOf(onlyRun), len(onlyReplay))
}

// samePartsEvery is the number of the entries between the checkpoints of
// the replays of CheckSameParts, which flush the MemParts, so that the
// replays write parts, and merge and rewrite them.
const samePartsEvery = 4

// CheckSameParts checks CL-3 on the committed entries commits of a shard: it
// applies them twice to a new State Machine, as CheckParts does, with a
// checkpoint after each samePartsEvery entries, and compares the names of
// the parts of the two. what names the shard.
func CheckSameParts(what string, commits []Commit) []Violation {
	if len(commits) == 0 {
		return nil
	}
	lsn := commits[len(commits)-1].LSN
	first, err := replayParts(commits, lsn, samePartsEvery)
	if err != nil {
		return []Violation{{Check: CheckNameColumnar, Invariant: "CL-3", Message: fmt.Sprintf("the committed entries of %s do not apply to a new state machine: %v", what, err)}}
	}
	vs := CheckParts(commits, lsn, samePartsEvery, first)
	for i := range vs {
		vs[i].Message = what + ": " + vs[i].Message
	}
	return vs
}

// columnarFilesAtStop returns the files that the State Machine of each
// shard under dataDir left in the directory of its Columnar Store at the
// stop of the server, and the parts that the state of the stop names. It
// lists the files before it opens the State Machine, which removes each file
// that the state does not name.
func columnarFilesAtStop(dataDir string) (map[string]ColumnarFiles, error) {
	out := map[string]ColumnarFiles{}
	for _, sid := range node.AllShardIDs() {
		dir := node.ShardDir(dataDir, sid)
		names, err := listColumnar(vfs.OS{}, dir)
		if err != nil {
			return nil, fmt.Errorf("shard %q: %w", sid, err)
		}
		m, err := openMachine(vfs.OS{}, dir, nil)
		if err != nil {
			return nil, fmt.Errorf("shard %q: %w", sid, err)
		}
		parts, tombs, err := readParts(m)
		if cerr := m.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		if err != nil {
			return nil, fmt.Errorf("shard %q: %w", sid, err)
		}
		out[sid] = ColumnarFiles{Files: names, Parts: parts, Tombstones: tombs}
	}
	return out, nil
}

// firstOf returns the first of names, or "none".
func firstOf(names []string) string {
	if len(names) == 0 {
		return "none"
	}
	return names[0]
}

// replayParts applies the committed entries up to lsn to a new State
// Machine on a disk in memory, as CheckParts says, closes it, and returns
// the names of the parts of its state.
func replayParts(commits []Commit, lsn logentry.LSN, every int) (_ []string, err error) {
	m, err := openMachine(vfs.NewMem(), "state", nil)
	if err != nil {
		return nil, err
	}
	live := &liveMachine{m: m.Machine, every: every, steps: true}
	for _, c := range commits {
		if c.LSN > lsn {
			break
		}
		if err := live.Apply(c.LSN, c.Data); err != nil {
			return nil, errors.Join(fmt.Errorf("the entry at LSN %d: %w", c.LSN, err), m.Close())
		}
	}
	f, err := m.finishColumnar()
	if err != nil {
		return nil, err
	}
	return f.Parts, nil
}

// finishColumnar closes m, lists the files of its Columnar Store, opens it
// again to read the parts that its state names, and closes it again.
func (m *machine) finishColumnar() (ColumnarFiles, error) {
	if err := m.Close(); err != nil {
		return ColumnarFiles{}, fmt.Errorf("close the state machine: %w", err)
	}
	files, err := listColumnar(m.disk, m.dir)
	if err != nil {
		return ColumnarFiles{}, err
	}
	again, err := openMachine(m.disk, m.dir, nil)
	if err != nil {
		return ColumnarFiles{}, fmt.Errorf("open the state machine again: %w", err)
	}
	parts, tombs, err := readParts(again)
	if cerr := again.Close(); cerr != nil {
		err = errors.Join(err, fmt.Errorf("close the state machine: %w", cerr))
	}
	if err != nil {
		return ColumnarFiles{}, err
	}
	return ColumnarFiles{Files: files, Parts: parts, Tombstones: tombs}, nil
}
