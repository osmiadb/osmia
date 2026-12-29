package engine

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/valuefile"
)

// outputs writes the new data files and value files of one step, under
// temporary names. The data files come one after the other: the number of a
// file in the step is its index, from 0, and its generation is the
// generation of the manifest that the step writes. Each data file has one
// slice, the range of its keys.
//
// A large value of a group in split goes into a value file of the step, and
// the data file holds a reference to it. One value file is open at a time,
// across the data files of the step. It ends before a value of another
// group, and after the value at which it reached ValueFileSizeTarget. Each
// value file takes the next ID, from nextID.
type outputs struct {
	e   *Engine
	gen uint64
	// noFilter makes the data files with no filter, for level 6.
	noFilter bool
	// split are the prefixes of the groups whose large values go into value
	// files. A nil split puts each value into the data files.
	split map[string]bool
	// nextID is the ID of the next new value file.
	nextID base.ValueFileID
	// verified is stamped onto every data file and value file written by
	// this step.
	verified opt.Val[time.Time]

	// w writes the current data file under the temporary name temp, or is
	// nil.
	w    *datafile.Writer
	temp string
	kr   keyRangeTracker
	// vw writes the current value file under the temporary name vtemp, with
	// the ID vid, for the group vgroup, or is nil.
	vw     *valuefile.Writer
	vtemp  string
	vid    base.ValueFileID
	vgroup []byte

	news   []manifest.NewFile
	facts  []manifest.DataFile
	slices []base.Slice
	values []manifest.ValueFile
	// bytes is the sum of the sizes of the finished data files and value
	// files, and items the sum of the items of the data files.
	bytes, items uint64
}

// open reports whether a data file is open.
func (o *outputs) open() bool { return o.w != nil }

// size returns the bytes of the current data file, as datafile.Writer.Size
// does.
func (o *outputs) size() int64 { return o.w.Size() }

// add adds the item to the current data file, and opens a new data file
// when none is open. A large value of a group of split goes into a value
// file, and the data file gets a reference to it.
func (o *outputs) add(it base.Item) error {
	g, err := groupOf(o.e.group, it.Key)
	if err != nil {
		return err
	}
	if o.split != nil && it.Kind == base.KindValue && int64(len(it.Value)) >= o.e.fixed.LargeValueThreshold {
		if o.split[string(it.Key[:g])] {
			ref, err := o.addValue(it.Key[:g], it.Key, it.Value)
			if err != nil {
				return err
			}
			if defectOn(defectRefToMissingValueFile) {
				ref.File += 1 << 32
			}
			it = base.Item{Key: it.Key, Kind: base.KindValueRef, Ref: ref}
		}
	}
	if o.w == nil {
		file, err := o.e.dir.CreateTemp()
		if err != nil {
			return err
		}
		o.temp = file.Name()
		o.w, err = datafile.NewWriter(file, datafile.Options{
			Version:    datafile.FormatVersion1,
			Fixed:      o.e.fixed,
			Group:      o.e.group,
			NoFilter:   o.noFilter,
			Generation: o.gen,
			Number:     uint32(len(o.facts)),
		})
		if err != nil {
			return err
		}
	}
	if err := o.w.Add(it); err != nil {
		return err
	}
	o.kr.add(it.Key[:g], it.Key)
	return nil
}

// addValue writes the value of key, of the group prefix, into the current
// value file, and returns the reference to it. It ends the current value
// file before a value of another group, or when the file reached
// ValueFileSizeTarget, and opens a new one with the next ID.
func (o *outputs) addValue(prefix, key, value []byte) (base.ValueRef, error) {
	if o.vw != nil && (!bytes.Equal(prefix, o.vgroup) || o.vw.Size() >= o.e.fixed.ValueFileSizeTarget) {
		if err := o.finishValue(); err != nil {
			return base.ValueRef{}, err
		}
	}
	if o.vw == nil {
		path, err := o.e.dir.TempPath()
		if err != nil {
			return base.ValueRef{}, err
		}
		o.vw, err = valuefile.Create(o.e.fs, path, valuefile.Options{
			ID:           o.nextID,
			Generation:   o.gen,
			ChunkSize:    o.e.fixed.ValueChunkSize,
			SyncInterval: o.e.fixed.SyncInterval,
			Group:        o.e.group,
		})
		if err != nil {
			return base.ValueRef{}, err
		}
		o.vtemp, o.vid, o.vgroup = path, o.nextID, append(o.vgroup[:0], prefix...)
		o.nextID++
	}
	return o.vw.Add(key, value)
}

// finish finishes the current data file, when one is open. The value file
// stays open: the next data file of the step goes on with it.
func (o *outputs) finish() error {
	if o.w == nil {
		return nil
	}
	res, err := o.w.Finish()
	o.w = nil
	ranges := o.kr.finish()
	if err != nil {
		return err
	}
	if defectOn(defectKeyRangeMissesKey) {
		ranges = dropFirstKeyFromKeyRanges(ranges, res.Properties.Smallest)
	}
	o.news = append(o.news, manifest.NewFile{Temp: o.temp, Name: res.Name})
	o.facts = append(o.facts, manifest.DataFile{
		Name:         res.Name,
		Size:         uint64(res.Size),
		TailChecksum: res.TailChecksum,
		Items:        res.Properties.Items,
		DeleteMarks:  res.Properties.Deletes,
		ValueRefs:    res.Properties.ValueRefs,
		RawBytes:     res.Properties.RawBytes,
		Verified:     o.verified,
		KeyRanges:    ranges,
	})
	rg := base.RangeOf(res.Properties.Smallest, res.Properties.Largest)
	if defectOn(defectSlicePastItsFile) {
		rg.Upper = base.UpperAt(base.KeyAfter(base.KeyAfter(res.Properties.Largest)))
	}
	o.slices = append(o.slices, base.Slice{File: res.Name, Range: rg})
	o.bytes += uint64(res.Size)
	o.items += res.Properties.Items
	return nil
}

// finishValue finishes the current value file, when one is open. Each of its
// values has a reference in a data file of the step, so its estimate of the
// referenced bytes is all its bytes.
func (o *outputs) finishValue() error {
	if o.vw == nil {
		return nil
	}
	res, err := o.vw.Finish()
	o.vw = nil
	if err != nil {
		return err
	}
	o.news = append(o.news, manifest.NewFile{Temp: o.vtemp, Name: res.Name})
	o.values = append(o.values, valueFacts(o.vid, res, o.verified))
	o.bytes += uint64(res.Size)
	return nil
}

// finishAll finishes the current data file and the current value file.
func (o *outputs) finishAll() error {
	if err := o.finish(); err != nil {
		return err
	}
	return o.finishValue()
}

// abort joins to err the errors of the aborts of the current data file and
// value file, when they are open. The finished files stay under their
// temporary names, and the next open removes them.
func (o *outputs) abort(err error) error {
	if o.w != nil {
		w := o.w
		o.w = nil
		err = errors.Join(err, w.Abort())
	}
	if o.vw != nil {
		vw := o.vw
		o.vw = nil
		err = errors.Join(err, vw.Abort())
	}
	return err
}

// valueFacts returns the facts of the value file of the ID that res
// describes, with each of its values referenced, no time of a range
// deletion, and the given verified timestamp.
func valueFacts(id base.ValueFileID, res valuefile.Result, verified opt.Val[time.Time]) manifest.ValueFile {
	return manifest.ValueFile{
		ID:              id,
		Name:            res.Name,
		Size:            uint64(res.Size),
		TailChecksum:    res.TailChecksum,
		Values:          uint64(res.Values),
		ValueBytes:      res.ValueBytes,
		ReferencedBytes: res.ValueBytes,
		Smallest:        res.MinKey,
		Largest:         res.MaxKey,
		Verified:        verified,
	}
}

// groupOf returns the length of the group of key that group gives. A length
// that is not from 0 to the length of the key is a defect of the owner.
func groupOf(group base.GroupFunc, key []byte) (int, error) {
	g := group(key)
	if g < 0 || g > len(key) {
		return 0, fmt.Errorf("the group of a key of %d bytes has the length %d, which is not from 0 to the length of the key", len(key), g)
	}
	return g, nil
}

// dropFirstKeyFromKeyRanges shifts the lower bound of the first key range past
// smallest (or drops the first range when it holds only smallest and another
// range follows) so a test can verify that run checks reject missing keys.
func dropFirstKeyFromKeyRanges(ranges []base.Range, smallest []byte) []base.Range {
	if len(ranges) == 0 {
		return ranges
	}
	next := base.KeyAfter(smallest)
	if len(next) <= manifest.MaxDataFileKeyRangeBound && ranges[0].Upper.After(next) {
		out := slices.Clone(ranges)
		out[0].Lower = next
		return out
	}
	if len(ranges) > 1 {
		return ranges[1:]
	}
	return ranges
}
