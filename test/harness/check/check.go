package check

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/clockcheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// CheckHistory checks TX-1 and TX-2 at the unit of an entry. ops is the
// history. commits are the committed entries in LSN order, as the data
// directory holds them. state is the state of the State Machine at the end of
// the run.
//
// Each committed entry must be the whole entry of one operation, so that the
// table changes and the events of an entry are committed all together or not
// at all. The entry of an operation that succeeded is committed at the LSN
// that Append gave it. The entry of an operation that failed is not
// committed. The entry of an operation whose outcome is unknown is committed
// once or not at all. The state must be the state that the entries of the
// history build, applied in the commit order.
//
// CheckHistory returns an error when two operations send the same entry,
// because then it cannot tell which operation a commit belongs to.
func CheckHistory(ops []history.Op, commits []history.Commit, state State) ([]history.Violation, error) {
	byEntry := map[string]int{}
	encoded := make([][]byte, len(ops))
	for i, op := range ops {
		data, err := logentry.EncodeEntry(op.Entry)
		if err != nil {
			return nil, fmt.Errorf("operation %d: %w", op.ID, err)
		}
		if j, ok := byEntry[string(data)]; ok {
			return nil, fmt.Errorf("operations %d and %d send the same entry, so the check cannot tell their commits apart", ops[j].ID, op.ID)
		}
		byEntry[string(data)] = i
		encoded[i] = data
	}

	var vs []history.Violation
	add := func(invariant, format string, args ...any) {
		vs = append(vs, history.Violation{Check: history.CheckNameHistory, Invariant: invariant, Message: fmt.Sprintf(format, args...)})
	}
	// committedAt holds the LSN of the commit of each operation.
	committedAt := map[int]logentry.LSN{}
	// order holds, for each commit, the index in ops of its operation.
	order := make([]int, 0, len(commits))
	for _, c := range commits {
		e, err := logentry.DecodeEntry(c.LSN, c.Data)
		if err != nil {
			add("TX-2", "the committed entry at LSN %d is not the entry of any operation: %v", c.LSN, err)
			continue
		}
		data, err := logentry.EncodeEntry(e)
		if err != nil {
			add("TX-2", "the committed entry at LSN %d is not the entry of any operation: %v", c.LSN, err)
			continue
		}
		i, ok := byEntry[string(data)]
		if !ok {
			add("TX-2", "the committed entry at LSN %d, with %d mutations, is not the whole entry of any operation", c.LSN, len(e.Mutations))
			continue
		}
		op := ops[i]
		if at, ok := committedAt[op.ID]; ok {
			add("TX-2", "the entry of operation %d is committed twice, at LSN %d and at LSN %d", op.ID, at, c.LSN)
			continue
		}
		committedAt[op.ID] = c.LSN
		order = append(order, i)
		switch op.Outcome {
		case history.Fail:
			add("TX-2", "operation %d failed before its entry got an LSN (%s), and its entry is committed at LSN %d", op.ID, op.Error, c.LSN)
		case history.OK, history.Unknown:
			if op.LSN != 0 && op.LSN != c.LSN {
				add("TX-1", "Append gave the entry of operation %d the LSN %d, and the entry is committed at LSN %d", op.ID, op.LSN, c.LSN)
			}
		}
	}
	last := logentry.LSN(0)
	if len(commits) > 0 {
		last = commits[len(commits)-1].LSN
	}
	for _, op := range ops {
		if _, ok := committedAt[op.ID]; op.Outcome == history.OK && !ok {
			add("TX-1", "operation %d succeeded at LSN %d, and its entry is not committed; the entries are committed up to LSN %d", op.ID, op.LSN, last)
		}
	}
	if len(vs) > 0 {
		// The commits do not follow the history, so the history builds no
		// state to compare.
		return vs, nil
	}

	want, prefixes, err := buildStates(commits, order, encoded)
	if err != nil {
		add("TX-2", "the entries of the history do not apply in the commit order: %v", err)
		return vs, nil
	}
	if want == state {
		return nil, nil
	}
	for _, p := range prefixes {
		if p == state {
			add("TX-1", "the state is the state of the entries up to LSN %d, and the entries are committed up to LSN %d", p.LSN, want.LSN)
			return vs, nil
		}
	}
	add("TX-2", "the state (%s) is the state of no prefix of the committed entries, whose state is %s: the state has a part of an entry, or a mutation of no committed entry", state, want)
	return vs, nil
}

// buildStates applies the entries of the history to a new Machine, in the
// commit order. order holds the index in encoded of the entry of each commit.
// It returns the state after the last entry, and the state after each
// entry before it, from the last to the first.
func buildStates(commits []history.Commit, order []int, encoded [][]byte) (_ State, _ []State, err error) {
	m, err := NewMachine()
	if err != nil {
		return State{}, nil, err
	}
	defer func() {
		if cerr := m.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	s, err := StateOf(m.Machine)
	if err != nil {
		return State{}, nil, err
	}
	prefixes := []State{s}
	for k, i := range order {
		if err := m.Apply(commits[k].LSN, encoded[i]); err != nil {
			return State{}, nil, err
		}
		s, err := StateOf(m.Machine)
		if err != nil {
			return State{}, nil, err
		}
		prefixes = append(prefixes, s)
	}
	want := prefixes[len(prefixes)-1]
	prefixes = prefixes[:len(prefixes)-1]
	for i, j := 0, len(prefixes)-1; i < j; i, j = i+1, j-1 {
		prefixes[i], prefixes[j] = prefixes[j], prefixes[i]
	}
	return want, prefixes, nil
}

// Replay is a state that a run built from the committed entries along one
// path.
type Replay struct {
	// Path names the path, such as a replay from the empty state or from a
	// checkpoint.
	Path string
	// From is the LSN of the state at which the path started: 0 from the
	// empty state, or the LSN of a checkpoint.
	From logentry.LSN
	// State is the state that the path built.
	State State
	// Error says why the path stopped before the last committed entry. It is
	// empty when the path reached it.
	Error string
}

// The paths of the replays.
const (
	// PathEmpty is the path of a replay of every committed entry from the
	// empty state.
	PathEmpty = "replay from the empty state"
	// PathCheckpoint is the path of a start from a checkpoint: a State
	// Machine opens its layers at their checkpoint, and the Journal passes
	// the committed entries after it.
	PathCheckpoint = "start from the checkpoint"
)

// CheckReplay checks that each replay built the state ref, which the State
// Machine of the run built while the load ran. Two states are the same when
// they have the same LSN and the same digest.
func CheckReplay(ref State, replays []Replay) []history.Violation {
	var vs []history.Violation
	for _, r := range replays {
		switch {
		case r.Error != "":
			vs = append(vs, history.Violation{Check: history.CheckNameReplay, Invariant: "TX-1", Message: fmt.Sprintf("the %s stopped at %s: %s; the state of the run is at %s", r.Path, r.State, r.Error, ref)})
		case r.State != ref:
			vs = append(vs, history.Violation{Check: history.CheckNameReplay, Invariant: "TX-1", Message: fmt.Sprintf("the %s built the state at %s, and the state of the run is at %s", r.Path, r.State, ref)})
		}
	}
	return vs
}

// CheckLeaderTime checks TX-7 on the committed entries, in LSN order: the
// stamp of an entry is strictly after the stamp of the entry before it.
func CheckLeaderTime(commits []history.Commit) []history.Violation {
	var vs []history.Violation
	var prev ids.Stamp
	var prevLSN logentry.LSN
	for _, c := range commits {
		e, err := logentry.DecodeEntry(c.LSN, c.Data)
		if err != nil {
			vs = append(vs, history.Violation{Check: history.CheckNameState, Invariant: "TX-7", Message: fmt.Sprintf("the stamp of the committed entry at LSN %d cannot be read: %v", c.LSN, err)})
			continue
		}
		if prevLSN != 0 && e.LeaderTime <= prev {
			vs = append(vs, history.Violation{Check: history.CheckNameState, Invariant: "TX-7", Message: fmt.Sprintf("the committed entry at LSN %d has the stamp %d, which is not after the stamp %d of the entry at LSN %d", c.LSN, e.LeaderTime, prev, prevLSN)})
		}
		prev, prevLSN = e.LeaderTime, c.LSN
	}
	return vs
}

// CheckClock runs the clockcheck oracle over committed entries, harness clock
// moves, operations, and Consumer records.
func CheckClock(in clockcheck.Input) ([]history.Violation, error) {
	return clockcheck.Check(in)
}

// CheckWatch composes watchcheck (WT-1 through WT-5) with optional
// fencecheck.CheckWatches (TN-4) over a single Findings collector and returns
// the resulting violations and recorded oracle scenes.
func CheckWatch(in watchcheck.Input, fence opt.Val[fencecheck.WatchInput]) ([]history.Violation, Scenes, error) {
	f := in.Findings
	if f == nil {
		f = checkcore.NewFindings(nil, nil)
		in.Findings = f
	}
	if err := watchcheck.Check(in); err != nil {
		return nil, nil, err
	}
	if wf, ok := fence.Get(); ok {
		if wf.Checker == nil || wf.History == nil {
			return nil, nil, errors.New("check.CheckWatch: fencecheck.WatchInput requires non-nil Checker and History")
		}
		wf.Checker.CheckWatches(wf.History, f, wf.Watches)
	}
	return f.Violations(), f.Scenes(), nil
}
