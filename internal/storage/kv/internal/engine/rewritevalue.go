package engine

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/valuefile"
)

// valueOutcome is what the rewrite of a value file does.
type valueOutcome int

const (
	// valueRemoved: no value is live, and the value file leaves the state.
	valueRemoved valueOutcome = iota + 1
	// valueKept: each value is live, and the rewrite writes no file.
	valueKept
	// valueDissolved: the live values go into a new run of level 0 as
	// values, and the value file leaves the state.
	valueDissolved
	// valueCopied: the live values go into a new value file with the same
	// ID and the same ordinals.
	valueCopied
)

// String names the outcome, for the messages of the tests.
func (o valueOutcome) String() string {
	switch o {
	case valueRemoved:
		return "removed"
	case valueKept:
		return "kept"
	case valueDissolved:
		return "dissolved"
	case valueCopied:
		return "copied"
	}
	return "unknown outcome"
}

// valueStats are the counts of one rewrite of a value file.
type valueStats struct {
	// row is the row of the order that chose the rewrite.
	row     Row
	outcome valueOutcome
	// checked is the number of the values that the rewrite checked, and live
	// the number of the live ones, whose sizes add up to liveBytes.
	checked, live int
	liveBytes     uint64
	// read is the size of the value file, and written the sum of the sizes
	// of the new files.
	read, written uint64
}

// rewriteValue runs the rewrite of the value file that st names, on the
// state cur, or on the state after the steps that ran while it checked the
// values. It checks each value of the file, in the order of the ordinals: a
// value is live when a lookup of its key in the state finds first a
// reference to the ID and the ordinal of the value. Then:
//
//   - with no live value, the value file leaves the state;
//   - for RowValue, when the live values have fewer than half of
//     ValueSplitMin bytes, the live values go into new data files as
//     values, in the order of their keys, which are a new run of level 0,
//     the newest, and the value file leaves the state;
//   - when each value is live, the rewrite writes no file;
//   - otherwise, the live values go into a new value file with the same ID
//     and the same ordinals.
//
// In each case, the estimate of the referenced bytes becomes the bytes of
// the live values, and the time of a range deletion goes. No data file
// changes.
//
// The check of the values only reads, so it runs without e.steps, on cur,
// which a hold keeps, and the other steps run meanwhile. Then rewriteValue
// takes e.steps again. When the state changed, it looks up the keys of the
// live values again in the current state, and rewrites the value file of
// that state; when that state no longer has the value file of cur, or when
// the rewrite dissolves the value file and level 0 of that state has
// Level0RunsMax runs, it ends with no change. With checkRoom, when it writes a
// data file or a value file (a dissolve, or a copy of some but not all
// values), it checks that the disk has at least r.MayWrite bytes free before
// writing any file; when zero values are live or every value is live without a
// dissolve, it checks that the disk has at least the encoded byte length of
// the next manifest free before switching the manifest. When the check finds
// less free space than required, it writes nothing, switches nothing, and sets
// r.NoRoom. It writes each file, and switches the manifest, with e.steps held.
//
// The caller holds e.steps. A failure breaks the engine, and rewriteValue
// returns the first error.
func (e *Engine) rewriteValue(cur *manifest.State, st step, checkRoom bool, r *Result) error {
	gen := cur.Generation() + 1
	what := fmt.Sprintf("the rewrite of the value file %d into the generation %d", st.value, gen)
	f, ok := cur.ValueFile(st.value)
	if !ok {
		return e.fs.Fail(fmt.Errorf("%s: the state has no such value file", what))
	}
	vr, err := e.tables.valueReader(f)
	if err != nil {
		return err
	}
	l, err := e.scanValues(cur, f, vr)
	if err != nil {
		return e.fs.Fail(fmt.Errorf("%s: %w", what, err))
	}
	e.steps.resetDone()
	if err := e.versions.usable(); err != nil {
		return err
	}
	now := e.versions.current()
	if now != cur {
		nf, ok := now.ValueFile(f.ID)
		if !ok || nf.Name != f.Name {
			return nil
		}
		checked := l.checked
		l, err = e.liveValues(now, nf, slices.Values(l.live))
		if err != nil {
			return e.fs.Fail(fmt.Errorf("%s: %w", what, err))
		}
		l.checked = checked
		cur, f = now, nf
		gen = cur.Generation() + 1
		what = fmt.Sprintf("the rewrite of the value file %d into the generation %d", st.value, gen)
	}
	dissolve := len(l.live) > 0 && st.row == RowValue && underHalf(l.bytes, uint64(max(e.fixed.ValueSplitMin, 0)))
	if dissolve && int64(len(cur.Runs(0))) >= e.fixed.Level0RunsMax {
		// The steps that ran while it checked the values filled level 0, so
		// the run of the dissolve has no room.
		return nil
	}
	writesFile := len(l.live) > 0 && (dissolve || !l.all())
	if checkRoom && writesFile {
		ok, err := e.room(r.MayWrite)
		if err != nil {
			return err
		}
		if !ok {
			r.NoRoom = true
			return nil
		}
	}
	stats := valueStats{row: st.row, checked: l.checked, live: len(l.live), liveBytes: l.bytes, read: f.Size}
	var verified opt.Val[time.Time]
	if !isInspect(e.timeline) {
		verified = opt.Some(e.versions.nowTime())
	}
	b := cur.Edit()
	var news []manifest.NewFile
	switch {
	case len(l.live) == 0:
		stats.outcome = valueRemoved
		b.SetValueFiles(withoutValueFile(cur.ValueFiles(), f.ID))
	case dissolve:
		stats.outcome = valueDissolved
		out, err := e.dissolve(cur, vr, l.live, gen, verified)
		if err != nil {
			return e.fs.Fail(fmt.Errorf("%s: %w", what, err))
		}
		news = out.news
		stats.written = out.bytes
		run, err := manifest.NewRun(out.slices, out.facts)
		if err != nil {
			return e.fs.Fail(fmt.Errorf("the state of %s: %w", what, err))
		}
		b.SetRuns(0, append(slices.Clip(cur.Runs(0)), run))
		b.SetValueFiles(withoutValueFile(cur.ValueFiles(), f.ID))
	case l.all():
		stats.outcome = valueKept
		f.ReferencedBytes, f.RangeDeleted, f.Verified = l.bytes, time.Time{}, verified
		b.SetValueFiles(withValueFile(cur.ValueFiles(), f))
	default:
		stats.outcome = valueCopied
		nf, res, err := e.copyLive(vr, l.live, gen)
		if err != nil {
			return e.fs.Fail(fmt.Errorf("%s: %w", what, err))
		}
		news = []manifest.NewFile{nf}
		stats.written = uint64(res.Size)
		b.SetValueFiles(withValueFile(cur.ValueFiles(), valueFacts(f.ID, res, verified)))
	}
	next, err := e.versions.build(b)
	if err != nil {
		return e.fs.Fail(fmt.Errorf("the state of %s: %w", what, err))
	}
	if checkRoom && !writesFile {
		ok, err := e.room(int64(next.EncodedSize()))
		if err != nil {
			return err
		}
		if !ok {
			r.NoRoom = true
			return nil
		}
	}
	sum := summarizeState(next, &e.fixed)
	var checkErr error
	err = e.dir.Switch(next, news, func() {
		checkErr = e.checkStep(cur, next)
		e.versions.swapState(next, sum, stepWrite{kind: StepRewriteValue, bytes: stats.written})
	})
	if err != nil {
		return err
	}
	if checkErr != nil {
		return e.fs.Fail(fmt.Errorf("%s: %w", what, checkErr))
	}
	e.steps.setDone(stepBytes{read: stats.read, written: stats.written, files: len(news)})
	valueDone(stats)
	if st.byVerified {
		oldVersionRewritten()
	}
	return nil
}

// scanValues checks the liveness of the values of the value file f of the
// state cur, which vr reads, as liveValues does, without steps.mu: it holds
// cur so that its files stay on the disk, gives up steps.mu, checks the
// values, and takes steps.mu again. While it checks, valueScan is set, so
// that another rewrite of a value file and Close wait for it. The caller
// holds e.steps, and holds it again when scanValues returns.
func (e *Engine) scanValues(cur *manifest.State, f manifest.ValueFile, vr *valuefile.Reader) (*liveness, error) {
	h, err := e.dir.Hold(cur)
	if err != nil {
		return nil, err
	}
	e.steps.beginValueScan()
	l, err := e.liveValues(cur, f, vr.All())
	liveScanned()
	e.steps.endValueScan()
	return l, errors.Join(err, h.Release())
}

// dissolve writes the live values of the value file that vr reads into new
// data files of the generation gen, as values, in the order of their keys.
// It reads each value whole, and checks it against its checksums. The files
// are a new run of level 0, so they end only at DataFileSizeTarget, as the
// files of a flush do.
func (e *Engine) dissolve(cur *manifest.State, vr *valuefile.Reader, live []valuefile.Entry, gen uint64, verified opt.Val[time.Time]) (*outputs, error) {
	live = slices.Clone(live)
	slices.SortFunc(live, func(a, b valuefile.Entry) int { return bytes.Compare(a.Key, b.Key) })
	out := &outputs{e: e, gen: gen, nextID: cur.NextValueFileID(), verified: verified}
	var value []byte
	err := func() error {
		for _, en := range live {
			var err error
			if value, err = vr.ReadValue(value[:0], en.Ref); err != nil {
				return err
			}
			if out.open() && out.size() >= e.fixed.DataFileSizeTarget {
				if err := out.finish(); err != nil {
					return err
				}
			}
			if err := out.add(base.Item{Key: en.Key, Kind: base.KindValue, Value: value}); err != nil {
				return err
			}
		}
		return out.finishAll()
	}()
	if err != nil {
		return nil, out.abort(err)
	}
	return out, nil
}

// copyLive copies the live values of the value file that vr reads into a new
// value file of the generation gen, with the same ID and the same ordinals,
// under a temporary name. It checks each chunk that it copies.
func (e *Engine) copyLive(vr *valuefile.Reader, live []valuefile.Entry, gen uint64) (manifest.NewFile, valuefile.Result, error) {
	ordinals := make([]uint32, len(live))
	for i, en := range live {
		ordinals[i] = en.Ref.Ordinal
	}
	path, err := e.dir.TempPath()
	if err != nil {
		return manifest.NewFile{}, valuefile.Result{}, err
	}
	res, err := valuefile.Copy(e.fs, vr, ordinals, path, gen, e.fixed.SyncInterval)
	if err != nil {
		return manifest.NewFile{}, valuefile.Result{}, err
	}
	return manifest.NewFile{Temp: path, Name: res.Name}, res, nil
}

// withoutValueFile returns a copy of files without the value file of the ID.
func withoutValueFile(files []manifest.ValueFile, id base.ValueFileID) []manifest.ValueFile {
	return slices.DeleteFunc(slices.Clone(files), func(f manifest.ValueFile) bool { return f.ID == id })
}

// withValueFile returns a copy of files with f in the place of the value
// file of its ID.
func withValueFile(files []manifest.ValueFile, f manifest.ValueFile) []manifest.ValueFile {
	out := slices.Clone(files)
	for i := range out {
		if out[i].ID == f.ID {
			out[i] = f
		}
	}
	return out
}
