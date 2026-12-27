package engine

import (
	"bytes"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// StepKind is the kind of a step.
type StepKind int

const (
	// StepNone is no step: no row of the order holds.
	StepNone StepKind = iota
	// StepFlush is the flush of the frozen memtable.
	StepFlush
	// StepPushDown is the push-down from a level to the next one.
	StepPushDown
	// StepMergeLevel0 is the merge of level 0 into the base level.
	StepMergeLevel0
	// StepRewrite is the rewrite of a data file.
	StepRewrite
	// StepRewriteValue is the rewrite of a value file.
	StepRewriteValue
)

// String names the kind, for the messages of the tests.
func (k StepKind) String() string {
	switch k {
	case StepNone:
		return "no step"
	case StepFlush:
		return "flush"
	case StepPushDown:
		return "push-down"
	case StepMergeLevel0:
		return "merge of level 0"
	case StepRewrite:
		return "rewrite"
	case StepRewriteValue:
		return "rewrite of a value file"
	}
	return "unknown step"
}

// Row identifies a row in the order of the steps.
type Row uint8

const (
	// RowNone means no row of the order matched.
	RowNone Row = iota
	// RowValueBacklog rewrites the value file with the smallest ID whose
	// referenced bytes are under half of its bytes of values when
	// unreferenced value bytes exceed referenced value bytes plus
	// 8*ValueFileSizeTarget and no RowUrgent step is eligible.
	RowValueBacklog
	// RowFlush flushes the frozen memtable while level 0 has fewer runs than
	// Level0RunsMax.
	RowFlush
	// RowUrgent rewrites a data file or value file whose earliest urgent
	// deadline is due.
	RowUrgent
	// RowSlices rewrites the data file with the most slices when the state
	// has more than ExtraSlicesMax extra slices.
	RowSlices
	// RowDensePushDown pushes down the data file in levels 1 to 5 with the
	// highest hidden-to-read ratio >= 1/2 when no frozen memtable waits.
	RowDensePushDown
	// RowPushDown pushes down from the highest level in 1 to 5 above its
	// size target.
	RowPushDown
	// RowDenseLevel0 merges level 0 into the base level when hidden bytes
	// reach 1/2 of the merge read.
	RowDenseLevel0
	// RowMergeLevel0 merges level 0 into the base level when level 0 has
	// Level0MergeRuns runs or more.
	RowMergeLevel0
	// RowFileSlices rewrites the data file with the most slices when a data
	// file has more than DataFileSlicesMax slices.
	RowFileSlices
	// RowRewrite rewrites a data file or value file whose earliest start
	// deadline is due.
	RowRewrite
	// RowValue rewrites the value file with the smallest ID whose referenced
	// bytes are under half of its bytes of values or under half of
	// ValueSplitMin, while level 0 has fewer runs than Level0RunsMax.
	RowValue
)

// String names the row, for the messages of the tests.
func (r Row) String() string {
	switch r {
	case RowNone:
		return "no row"
	case RowValueBacklog:
		return "RowValueBacklog"
	case RowFlush:
		return "RowFlush"
	case RowUrgent:
		return "RowUrgent"
	case RowSlices:
		return "RowSlices"
	case RowDensePushDown:
		return "RowDensePushDown"
	case RowPushDown:
		return "RowPushDown"
	case RowDenseLevel0:
		return "RowDenseLevel0"
	case RowMergeLevel0:
		return "RowMergeLevel0"
	case RowFileSlices:
		return "RowFileSlices"
	case RowRewrite:
		return "RowRewrite"
	case RowValue:
		return "RowValue"
	}
	return "unknown row"
}

// step is a step that the order chooses: its kind, the row of the order that
// chose it, for a push-down the level from which it pushes data down (and for
// RowDensePushDown the chosen data file), for the rewrite of a data file the
// data file, and for the rewrite of a value file its ID.
type step struct {
	kind       StepKind
	row        Row
	optional   bool
	level      int
	file       base.FileName
	value      base.ValueFileID
	byVerified bool
}

func (st step) chosenFile() opt.Val[base.FileName] {
	if st.row == RowDensePushDown {
		return opt.Some(st.file)
	}
	return opt.None[base.FileName]()
}

// stepInput is what the next step depends on: the state, whether a frozen
// memtable waits for its flush, the time of the engine, whether the engine is
// in InspectMode, the fixed values, and what comes from the state: the
// targets of the levels, the dense candidates, and the counts of the slices.
type stepInput struct {
	state   *manifest.State
	frozen  bool
	now     time.Time
	inspect bool
	fixed   *base.Fixed
	targets levelTargets
	dense   denseCandidates
	slices  *sliceCounts
}

// orderRow is a row of the order of the steps: its Row constant, whether it
// may yield when the disk has no room, and the function that returns its step
// when its condition holds.
type orderRow struct {
	row      Row
	optional bool
	take     func(in *stepInput) (step, bool)
}

// order is the order of the steps: the next step is the step of the first
// row whose condition holds.
var order = [...]orderRow{
	{row: RowValueBacklog, optional: true, take: valueBacklogRow},
	{row: RowFlush, take: flushRow},
	{row: RowUrgent, take: urgentRow},
	{row: RowSlices, take: slicesRow},
	{row: RowDensePushDown, optional: true, take: densePushDownRow},
	{row: RowPushDown, take: pushDownRow},
	{row: RowDenseLevel0, optional: true, take: denseLevel0Row},
	{row: RowMergeLevel0, take: mergeLevel0Row},
	{row: RowFileSlices, take: fileSlicesRow},
	{row: RowRewrite, take: rewriteRow},
	{row: RowValue, take: valueRow},
}

// nextStepWith returns the next step using precomputed dense candidates. When
// allowOptional is false, optional rows are skipped.
func nextStepWith(s *manifest.State, frozen bool, now time.Time, inspect bool, f *base.Fixed, dense denseCandidates, allowOptional bool) step {
	in := stepInput{state: s, frozen: frozen, now: now, inspect: inspect, fixed: f, targets: targetsOf(s, f), dense: dense}
	rows := order[:]
	if level0First {
		rows = swapRows(rows, RowPushDown, RowMergeLevel0)
	}
	for _, r := range rows {
		if r.optional && !allowOptional {
			continue
		}
		if st, ok := r.take(&in); ok {
			st.row = r.row
			st.optional = r.optional
			return st
		}
	}
	return step{kind: StepNone}
}

// valueBacklogRow is RowValueBacklog: unreferenced value-file bytes exceed
// referenced value-file bytes plus 8*ValueFileSizeTarget, no RowUrgent step
// is eligible, and at least one value file has referenced bytes under half of
// its bytes of values. The rewrite is of the one with the smallest ID. It
// does not dissolve the file and adds no run to level 0.
func valueBacklogRow(in *stepInput) (step, bool) {
	if in.inspect || noValueRow {
		return step{}, false
	}
	var ref, unref uint64
	var candidate base.ValueFileID
	found := false
	for _, f := range in.state.ValueFiles() {
		r := min(f.ReferencedBytes, f.ValueBytes)
		ref = addSat(ref, r)
		unref = addSat(unref, f.ValueBytes-r)
		if !found && underHalf(f.ReferencedBytes, f.ValueBytes) {
			candidate = f.ID
			found = true
		}
	}
	backlogSlack := mulSat(8, uint64(max(in.fixed.ValueFileSizeTarget, 0)))
	if !found || unref <= addSat(ref, backlogSlack) {
		return step{}, false
	}
	if _, ok := urgentRow(in); ok {
		return step{}, false
	}
	return step{kind: StepRewriteValue, value: candidate}, true
}

// flushRow is RowFlush: a frozen memtable waits, and level 0 has fewer runs
// than Level0RunsMax.
func flushRow(in *stepInput) (step, bool) {
	if !in.frozen || int64(len(in.state.Runs(0))) >= in.fixed.Level0RunsMax {
		return step{}, false
	}
	return step{kind: StepFlush}, true
}

// swapRows returns a copy of rows with rows a and b swapped.
func swapRows(rows []orderRow, a, b Row) []orderRow {
	out := slices.Clone(rows)
	i := slices.IndexFunc(out, func(r orderRow) bool { return r.row == a })
	j := slices.IndexFunc(out, func(r orderRow) bool { return r.row == b })
	out[i], out[j] = out[j], out[i]
	return out
}

// densePushDownRow is RowDensePushDown: a data file in levels 1 to 5 whose
// hidden bytes reach 1/2 of its push-down read, when no frozen memtable waits.
func densePushDownRow(in *stepInput) (step, bool) {
	if in.inspect || in.frozen {
		return step{}, false
	}
	c, ok := in.dense.pushDown.Get()
	if !ok {
		return step{}, false
	}
	return step{kind: StepPushDown, level: c.level, file: c.file}, true
}

// denseLevel0Row is RowDenseLevel0: level 0 whose hidden bytes reach 1/2 of
// its merge read.
func denseLevel0Row(in *stepInput) (step, bool) {
	if in.inspect || !in.dense.level0 {
		return step{}, false
	}
	return step{kind: StepMergeLevel0}, true
}

// urgentRow is RowUrgent: a data file or a value file whose earliest erasure
// deadline min(RangeDeleted+RewriteUrgentAge, Verified+OldVersionRewriteUrgentAge)
// is due.
func urgentRow(in *stepInput) (step, bool) {
	if in.inspect {
		return step{}, false
	}
	return rewriteDue(in, in.fixed.RewriteUrgentAge, in.fixed.OldVersionRewriteUrgentAge)
}

// slicesRow is RowSlices: the extra slices of the state, the slices beyond
// one for each data file, are more than ExtraSlicesMax. The rewrite is of
// the data file with the most slices. Only a range deletion makes an extra
// slice, and a rewrite leaves new files of one slice each, so the rewrites
// of the row end.
func slicesRow(in *stepInput) (step, bool) {
	if in.inspect {
		return step{}, false
	}
	c := in.counts()
	if c.extra <= in.fixed.ExtraSlicesMax {
		return step{}, false
	}
	return step{kind: StepRewrite, file: c.file}, true
}

// fileSlicesRow is RowFileSlices: a data file has more than DataFileSlicesMax
// slices. The rewrite is of the data file with the most slices.
func fileSlicesRow(in *stepInput) (step, bool) {
	if in.inspect {
		return step{}, false
	}
	c := in.counts()
	if c.most <= in.fixed.DataFileSlicesMax {
		return step{}, false
	}
	return step{kind: StepRewrite, file: c.file}, true
}

// rewriteRow is RowRewrite: a data file or a value file whose earliest erasure
// deadline min(RangeDeleted+RewriteStartAge, Verified+OldVersionRewriteStartAge)
// is due.
func rewriteRow(in *stepInput) (step, bool) {
	if in.inspect {
		return step{}, false
	}
	return rewriteDue(in, in.fixed.RewriteStartAge, in.fixed.OldVersionRewriteStartAge)
}

// valueRow is RowValue: a value file whose estimate of the referenced bytes
// is less than half of its bytes of values, or less than half of
// ValueSplitMin, while level 0 has fewer runs than Level0RunsMax. The
// rewrite is of the one with the smallest ID.
func valueRow(in *stepInput) (step, bool) {
	if in.inspect || noValueRow || int64(len(in.state.Runs(0))) >= in.fixed.Level0RunsMax {
		return step{}, false
	}
	split := uint64(max(in.fixed.ValueSplitMin, 0))
	for _, f := range in.state.ValueFiles() {
		if underHalf(f.ReferencedBytes, f.ValueBytes) || underHalf(f.ReferencedBytes, split) {
			return step{kind: StepRewriteValue, value: f.ID}, true
		}
	}
	return step{}, false
}

// underHalf reports whether a is less than half of b: whether 2a < b, with no
// division that rounds and no product that overflows.
func underHalf(a, b uint64) bool { return a < b-min(a, b) }

// placeRank orders data-file places from oldest to newest: level 6..1 first,
// then level 0 runs from 0 to newest.
func placeRank(level, run int) int {
	if level > 0 {
		return manifest.NumLevels - 1 - level
	}
	return manifest.NumLevels - 1 + run
}

// fileDeadline returns the earliest due erasure deadline for a file from its
// RangeDeleted and Verified timestamps, whether Verified caused it, and
// whether the file is due at now.
func fileDeadline(now time.Time, rangeDeleted time.Time, verified opt.Val[time.Time], rangeAge, verifiedAge time.Duration) (dl time.Time, byVerified, ok bool) {
	if !rangeDeleted.IsZero() && now.Sub(rangeDeleted) >= rangeAge {
		dl, byVerified, ok = rangeDeleted.Add(rangeAge), false, true
	}
	if v, has := verified.Get(); has && !v.IsZero() && now.Sub(v) >= verifiedAge {
		vdl := v.Add(verifiedAge)
		if !ok || !dl.Before(vdl) {
			dl, byVerified, ok = vdl, true, true
		}
	}
	return dl, byVerified, ok
}

// rewriteDue returns the rewrite of the file with the earliest due deadline
// min(RangeDeleted+rangeAge, Verified+verifiedAge) at in.now. On ties, a data
// file beats a value file; among data files, the oldest place (level 6..1,
// then L0 run 0..newest) wins ahead of DataFile.Name; among value files, the
// smallest ID wins.
func rewriteDue(in *stepInput, rangeAge, verifiedAge time.Duration) (step, bool) {
	var best step
	var bestDL time.Time
	bestRank := 0
	found := false
	for level := range manifest.NumLevels {
		for runIdx, r := range in.state.Runs(level) {
			rank := placeRank(level, runIdx)
			for _, f := range r.Files() {
				dl, byVer, ok := fileDeadline(in.now, f.RangeDeleted, f.Verified, rangeAge, verifiedAge)
				if !ok {
					continue
				}
				if !found || dl.Before(bestDL) || (dl.Equal(bestDL) && (rank < bestRank || (rank == bestRank && nameBefore(f.Name, best.file)))) {
					best = step{kind: StepRewrite, file: f.Name, byVerified: byVer}
					bestDL, bestRank, found = dl, rank, true
				}
			}
		}
	}
	// The value files are in the order of their IDs, and a value file comes
	// after a data file with the same deadline.
	for _, f := range in.state.ValueFiles() {
		dl, byVer, ok := fileDeadline(in.now, f.RangeDeleted, f.Verified, rangeAge, verifiedAge)
		if !ok {
			continue
		}
		if !found || dl.Before(bestDL) {
			best = step{kind: StepRewriteValue, value: f.ID, byVerified: byVer}
			bestDL, found = dl, true
		}
	}
	return best, found
}

// nameBefore reports whether the name of the data file a is before the name
// of the data file b. The names of data files have one extension, so the
// order of their sums is the order of the names.
func nameBefore(a, b base.FileName) bool {
	sa, sb := a.Sum(), b.Sum()
	return bytes.Compare(sa[:], sb[:]) < 0
}

// sliceCounts are the counts of the slices of a state: the extra slices,
// which are the slices beyond one for each data file, and the data file with
// the most slices, the smallest name among the data files with that many.
type sliceCounts struct {
	extra int64
	most  int64
	file  base.FileName
}

// counts returns the counts of the slices of the state, which it counts on
// the first call.
func (in *stepInput) counts() *sliceCounts {
	if in.slices != nil {
		return in.slices
	}
	c := &sliceCounts{}
	in.slices = c
	take := func(name base.FileName, n int64) {
		if n > c.most || (n == c.most && nameBefore(name, c.file)) {
			c.most, c.file = n, name
		}
	}
	for level := range manifest.NumLevels {
		for _, r := range in.state.Runs(level) {
			ss := r.Slices()
			c.extra += int64(len(ss) - len(r.Files()))
			if len(ss) == len(r.Files()) {
				// Each data file of the run has one slice.
				take(r.Files()[0].Name, 1)
				continue
			}
			n := map[base.FileName]int64{}
			for _, s := range ss {
				n[s.File]++
			}
			for _, f := range r.Files() {
				take(f.Name, n[f.Name])
			}
		}
	}
	return c
}

// pushDownRow is RowPushDown: a level from 1 to 5 is larger than its target.
// The push-down is from the highest such level.
func pushDownRow(in *stepInput) (step, bool) {
	for level := manifest.NumLevels - 2; level >= 1; level-- {
		if levelSize(in.state, level) > in.targets.size[level] {
			return step{kind: StepPushDown, level: level}, true
		}
	}
	return step{}, false
}

// mergeLevel0Row is RowMergeLevel0: level 0 has Level0MergeRuns runs or more. A
// level 0 with no run has nothing to merge.
func mergeLevel0Row(in *stepInput) (step, bool) {
	n := int64(len(in.state.Runs(0)))
	if n == 0 || n < in.fixed.Level0MergeRuns {
		return step{}, false
	}
	return step{kind: StepMergeLevel0}, true
}

// levelTargets are the targets of the levels, from the size of level 6.
type levelTargets struct {
	// base is the base level, from 1 to 6: the merge of level 0 writes into
	// it.
	base int
	// size is the target of each level from 1 to 5, in bytes: the size of
	// level 6 divided by the multiplier to the power 6 − level, from the base
	// level, and 0 above the base level. Level 0 and level 6 have no target,
	// and their entries are 0.
	size [manifest.NumLevels]uint64
}

// targetsOf returns the targets of the levels of s. The number of the levels
// that the state uses, h, is the smallest number from 1 to 6 for which the
// size of level 6 is not more than BaseSize × LevelMultiplier^(h−1), and the
// base level is 7 − h. The product is exact, with no division that rounds;
// a product larger than the largest uint64 is the largest uint64.
func targetsOf(s *manifest.State, f *base.Fixed) levelTargets {
	last := manifest.NumLevels - 1
	size := levelSize(s, last)
	ratio := uint64(max(f.LevelMultiplier, 1))
	h := 1
	for limit := uint64(max(f.BaseSize, 0)); h < last && size > limit; h++ {
		limit = mulSat(limit, ratio)
	}
	t := levelTargets{base: manifest.NumLevels - h}
	div := uint64(1)
	for level := last - 1; level >= t.base; level-- {
		div = mulSat(div, ratio)
		t.size[level] = size / div
	}
	return t
}

// mulSat returns a × b, or the largest uint64 when the product is larger.
func mulSat(a, b uint64) uint64 {
	if b != 0 && a > math.MaxUint64/b {
		return math.MaxUint64
	}
	return a * b
}

// levelSize returns the size of the level: the sum of the sizes of the data
// files of its runs. A data file is in one run, so it counts once.
func levelSize(s *manifest.State, level int) uint64 {
	var n uint64
	for _, r := range s.Runs(level) {
		for _, f := range r.Files() {
			n += f.Size
		}
	}
	return n
}
