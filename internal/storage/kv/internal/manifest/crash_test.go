//go:build osmiatest

package manifest

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
)

// crashSeed is the seed of the random fates of a stop.
const crashSeed = 424

// fate is a vfs.Crash with a name.
type fate struct {
	name  string
	crash vfs.Crash
}

// fates returns the fates of a stop at the boundary b of the operations ops:
// each operation that is not durable is lost, each is kept, each is kept with
// the last write torn, and random subsets of them are kept, with random
// writes torn, from the seed and b.
func fates(ops []vfs.Op, b, random int) []fate {
	out := []fate{
		{"lose each operation that is not durable", vfs.LoseUnsynced},
		{"keep each operation that is not durable", vfs.KeepUnsynced},
		{"keep each operation that is not durable, with a torn last write", tornLastWrite(ops[:b])},
	}
	for k := range random {
		r := rand.New(rand.NewPCG(crashSeed, uint64(b)<<8|uint64(k)))
		out = append(out, fate{fmt.Sprintf("keep, lose, or tear each operation that is not durable at random (%d)", k), randomFate(r)})
	}
	return out
}

// randomFate keeps, loses, or tears each operation at random, with no rule
// for the order of the changes of the names in a directory.
func randomFate(r *rand.Rand) vfs.Crash {
	return func(_ int, op vfs.Op) vfs.Fate {
		f := vfs.Fate{Keep: r.IntN(2) == 0}
		if op.Kind == vfs.OpWrite && f.Keep && len(op.Data) > 1 && r.IntN(2) == 0 {
			f.Torn = 1 + r.IntN(len(op.Data)-1)
		}
		return f
	}
}

// tornLastWrite keeps each operation, and only the first half of the last
// write of ops that has two bytes or more, when that write is not durable.
func tornLastWrite(ops []vfs.Op) vfs.Crash {
	last := -1
	for i, op := range ops {
		if op.Kind == vfs.OpWrite && len(op.Data) >= 2 {
			last = i
		}
	}
	return func(i int, op vfs.Op) vfs.Fate {
		if i == last {
			return vfs.Fate{Keep: true, Torn: len(op.Data) / 2}
		}
		return vfs.Fate{Keep: true}
	}
}

// point is the durable state after a call of a script, and the boundary
// after the last operation of the call.
type point struct {
	end   int
	state *State
}

// script is the recording of the calls of a script, and the durable state
// after each call.
type script struct {
	rec    *vfs.Recording
	points []point
}

// allowed returns the states that an open after a stop at the boundary b
// may return: the state of the last call that ended at b or before, and,
// when b is inside the next call, the state after that call.
func (sc *script) allowed(b int) []*State {
	k := 0
	for i, p := range sc.points {
		if p.end <= b {
			k = i
		}
	}
	out := []*State{sc.points[k].state}
	if b > sc.points[k].end && k+1 < len(sc.points) {
		out = append(out, sc.points[k+1].state)
	}
	return out
}

// describe returns the operation before the boundary b of ops.
func describe(ops []vfs.Op, b int) string {
	if b == 0 {
		return "no operation"
	}
	return ops[b-1].String()
}

// reopen opens the directory "kv" on a new Recording of the disk, and checks
// that the open returns one of the states allowed, and that the directory
// holds only the names of that state. It returns the state, and the Recording
// of the open, closed.
func reopen(disk0 *vfs.Mem, allowed []*State) (*State, *vfs.Recording, error) {
	rec := vfs.NewRecording(disk0)
	d, err := Open(disk.New(rec, nil), "kv")
	if err != nil {
		return nil, nil, fmt.Errorf("the open failed: %w", err)
	}
	got := d.Current()
	names, err := rec.List("kv")
	err = errors.Join(err, d.Close())
	if err != nil {
		return nil, nil, err
	}
	raw := got.Encode()
	if !slices.ContainsFunc(allowed, func(s *State) bool { return bytes.Equal(s.Encode(), raw) }) {
		var gens []uint64
		for _, s := range allowed {
			gens = append(gens, s.Generation())
		}
		return nil, nil, fmt.Errorf("the open returned a state of the generation %d, and the states allowed have the generations %v", got.Generation(), gens)
	}
	if want := namesOf(got); !slices.Equal(names, want) {
		return nil, nil, fmt.Errorf("after the open of the generation %d, the directory has %v, want %v", got.Generation(), names, want)
	}
	return got, rec, nil
}

// stopOptions are the options of a check of every stop of a script.
type stopOptions struct {
	// random is the number of the random fates of a first stop.
	random int
	// second makes a second stop at each boundary of the open after a first
	// stop.
	second bool
}

// checkStop stops the script at the boundary b with each fate, and opens
// the disk that the stop leaves. With o.second, it also stops the open after
// each of the first seven fates at each of its boundaries, and opens again:
// the state is the one of the first open.
func (sc *script) checkStop(b int, o stopOptions) error {
	ops := sc.rec.Ops()
	allowed := sc.allowed(b)
	for i, f := range fates(ops, b, o.random) {
		disk1, err := sc.rec.Crash(b, f.crash)
		if err != nil {
			return err
		}
		got, rec, err := reopen(disk1, allowed)
		if err != nil {
			return fmt.Errorf("a stop at the boundary %d, after %s, with the fate %q: %w", b, describe(ops, b), f.name, err)
		}
		if !o.second || i >= 7 {
			continue
		}
		ops2 := rec.Ops()
		for b2 := range len(ops2) + 1 {
			for _, f2 := range fates(ops2, b2, 1) {
				disk2, err := rec.Crash(b2, f2.crash)
				if err != nil {
					return err
				}
				if _, _, err := reopen(disk2, []*State{got}); err != nil {
					return fmt.Errorf("a stop at the boundary %d, after %s, with the fate %q, and a second stop at the boundary %d of the open, after %s, with the fate %q: %w",
						b, describe(ops, b), f.name, b2, describe(ops2, b2), f2.name, err)
				}
			}
		}
	}
	return nil
}
