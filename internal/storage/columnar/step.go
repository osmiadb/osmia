package columnar

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Step is a background step of the Columnar Store: a merge of the parts of
// one day into parts of the target size, or a rewrite of one part without
// the rows that the tombstones of its table delete. A step runs in three
// phases. The owner plans it from head, under its lock. Run reads and
// writes the files with no lock of the owner held, and makes the new files
// durable. The owner commits it, under its lock: when each input is still
// a part of head, the commit replaces the inputs with the outputs in the
// KV Store and in head, and otherwise drops the outputs.
type Step struct {
	s    *Store
	kind int
	key  dayKey
	// inputs are the parts that the step reads, in the order of their
	// names.
	inputs []PartInfo
	// tombs are the tombstones of the table: the step drops the rows and
	// the values of the columns that they delete. layout is the layout of
	// the table, or nil: the step writes the value of the rows from before
	// each column that an input lacks, and the indexes of the layout.
	tombs  *tombSet
	layout *layout
	// horizon is the LSN of head at the plan.
	horizon uint64
	// Urgent says that the step does not wait for the background speed:
	// a day has the number of unmerged parts of a priority merge.
	Urgent bool
	// v pins the inputs until Release.
	v *version
	// outputs are the parts that Run wrote, and read and written the bytes
	// that it read and wrote.
	outputs        []PartInfo
	read, written  int64
	ran, committed bool
}

// Bytes returns the bytes that the step read and wrote.
func (st *Step) Bytes() uint64 { return uint64(st.read + st.written) }

// Plan returns the next step of the Columnar Store, or nil when there is
// none. applied is the LSN of the state of head. The choice is a function
// of head alone, in this order: a merge of the first day, in the order of
// the tables and the days, with the unmerged parts of a priority merge; a
// rewrite of the first part, in the order of the days and the names, that
// a tombstone of its table can delete rows of; a merge of the first day
// with the unmerged parts of a merge. Only the owner calls it.
func (s *Store) Plan(applied uint64) (*Step, error) {
	h := &s.head
	keysInOrder := slices.SortedFunc(maps.Keys(h.parts), dayKey.compare)
	unmerged := func(k dayKey) int {
		n := 0
		for _, p := range h.parts[k] {
			if p.Level == 0 {
				n++
			}
		}
		return n
	}
	plan := func(kind int, k dayKey, inputs []PartInfo, urgent bool) (*Step, error) {
		v, err := s.acquire()
		if err != nil {
			return nil, err
		}
		return &Step{s: s, kind: kind, key: k, inputs: inputs, tombs: newTombSet(h.tombs[k.table]), layout: h.layouts[k.table], horizon: applied, Urgent: urgent, v: v}, nil
	}
	mergeInputs := func(k dayKey) []PartInfo {
		var in []PartInfo
		for _, p := range h.parts[k] {
			if p.Level == 0 || p.RowBytes < s.lim.targetBytes/2 {
				in = append(in, p)
			}
		}
		return in
	}
	for _, k := range keysInOrder {
		if unmerged(k) >= s.lim.priorityParts {
			return plan(stepMerge, k, mergeInputs(k), true)
		}
	}
	for _, k := range keysInOrder {
		for _, p := range h.parts[k] {
			for _, tb := range h.tombs[k.table] {
				if tb.heldBy(&p) {
					if tb.HasTenant {
						testport.Scene(scenePurgeRewriteMixedPart)
					}
					return plan(stepRewrite, k, []PartInfo{p}, false)
				}
			}
		}
	}
	for _, k := range keysInOrder {
		if unmerged(k) >= s.lim.mergeParts {
			if in := mergeInputs(k); len(in) >= 2 {
				return plan(stepMerge, k, in, false)
			}
		}
	}
	return nil, nil
}

// Run reads the inputs, merges their rows in the order of a part without
// the rows that the tombstones delete, and writes them into new parts,
// which it makes durable. The new parts hold the columns of the inputs as
// the reshape of each gives them: without the columns that a drop after the
// input dropped, with the value of the rows from before each column of the
// layout that the input lacks, and with the indexes of the layout. A part
// takes the rows of whole tenants up to the target bytes of a part, and a
// tenant whose rows reach the bytes of a tenant of its own takes parts of
// its own, so that a deletion of the tenant drops whole files. A failure
// breaks the Store.
func (st *Step) Run() error {
	if st.ran {
		return fmt.Errorf("the step ran already")
	}
	st.ran = true
	s := st.s
	var srcs []rowSource
	defer func() {
		for _, src := range srcs {
			src.close()
		}
	}()
	sn := &Snapshot{s: s, v: st.v}
	all := &ScanOptions{}
	keep := func(r *Row) bool { return !st.tombs.deletes(st.key.day, r) }
	var h header
	for i, p := range st.inputs {
		src := newPartSource(sn, p, all, st.layout, st.tombs, nil, nil, keep, nil)
		srcs = append(srcs, src)
		f, err := s.openFile(&src.p)
		if err != nil {
			return err
		}
		src.f = f
		if src.m, err = s.metaOf(&src.p, f); err != nil {
			return err
		}
		if err := src.opened(); err != nil {
			return err
		}
		ph := src.m.h
		if i == 0 {
			h = header{table: ph.table, day: ph.day, hasTenant: ph.hasTenant, timeIndex: ph.timeIndex, cols: src.rs.cols}
			continue
		}
		cols, ok := mergeColumns(h.cols, src.rs.cols)
		if !ok || ph.table != h.table || ph.day != h.day || ph.hasTenant != h.hasTenant || ph.timeIndex != h.timeIndex {
			return s.corrupted(&src.p, fmt.Errorf("the part does not agree with the other parts of its day"))
		}
		h.cols = cols
	}
	for _, p := range st.inputs {
		st.read += p.Size
	}
	sp := &splitter{st: st, h: h}
	err := mergeRows(srcs, false, nil, sp.add)
	if err == nil {
		err = sp.end()
	}
	if err != nil {
		sp.abort()
		st.s.unreserve(st.outputs)
		st.outputs = nil
		return err
	}
	for _, o := range st.outputs {
		st.written += o.Size
	}
	return nil
}

// splitter writes the rows of a step into parts, as Run says.
type splitter struct {
	st *Step
	h  header
	// mixed takes the rows of the tenants that are not large, and solo the
	// rows of the current tenant when they are large.
	mixed, solo *partWriter
	// tenant is the current tenant, buf its rows while they are not large,
	// and large says that they are.
	tenant   string
	started  bool
	buf      []Row
	bufBytes int64
	large    bool
}

func (sp *splitter) add(r Row) error {
	lim := &sp.st.s.lim
	if !sp.h.hasTenant {
		return sp.write(&sp.mixed, r, lim.targetBytes)
	}
	if !sp.started || r.Tenant != sp.tenant {
		if err := sp.endTenant(); err != nil {
			return err
		}
		sp.tenant, sp.started = r.Tenant, true
	}
	if sp.large {
		return sp.write(&sp.solo, r, lim.targetBytes)
	}
	sp.buf = append(sp.buf, r)
	sp.bufBytes += r.size()
	if sp.bufBytes < lim.tenantBytes {
		return nil
	}
	sp.large = true
	if err := sp.close(&sp.mixed); err != nil {
		return err
	}
	for _, b := range sp.buf {
		if err := sp.write(&sp.solo, b, lim.targetBytes); err != nil {
			return err
		}
	}
	sp.buf, sp.bufBytes = nil, 0
	return nil
}

// write writes r to the part at w, which it opens when it is nil, and
// closes the part when it reaches target bytes.
func (sp *splitter) write(w **partWriter, r Row, target int64) error {
	if *w == nil {
		pw, err := sp.st.s.newPartWriter(sp.h, sp.st.kind)
		if err != nil {
			return err
		}
		*w = pw
	}
	if err := (*w).add(r); err != nil {
		return err
	}
	if (*w).bytes() >= target {
		return sp.close(w)
	}
	return nil
}

// close finishes the part at w, when there is one.
func (sp *splitter) close(w **partWriter) error {
	if *w == nil {
		return nil
	}
	p, err := (*w).finish(true)
	*w = nil
	if err != nil {
		return err
	}
	sp.st.outputs = append(sp.st.outputs, p)
	return nil
}

// endTenant ends the rows of the current tenant.
func (sp *splitter) endTenant() error {
	if sp.large {
		sp.large = false
		return sp.close(&sp.solo)
	}
	for _, b := range sp.buf {
		if err := sp.write(&sp.mixed, b, 1<<62); err != nil {
			return err
		}
	}
	sp.buf, sp.bufBytes = nil, 0
	if sp.mixed != nil && sp.mixed.bytes() >= sp.st.s.lim.targetBytes {
		return sp.close(&sp.mixed)
	}
	return nil
}

// end ends the rows of the step.
func (sp *splitter) end() error {
	if err := sp.endTenant(); err != nil {
		return err
	}
	return sp.close(&sp.mixed)
}

// abort removes the parts that the splitter did not finish.
func (sp *splitter) abort() {
	for _, w := range []*partWriter{sp.mixed, sp.solo} {
		if w != nil {
			w.abort()
		}
	}
}

// Commit commits st, which ran: when each input is still a part of head,
// it adds the writes that replace the inputs with the outputs to b, changes
// head, deletes the tombstones that no part can hold rows of any more, and
// reports true. Otherwise it drops the outputs, and reports false. The
// owner then writes b, publishes the version after it with AfterCommit,
// and releases st. Only the owner calls it.
func (s *Store) Commit(st *Step, b KVWriter) (bool, error) {
	if !st.ran {
		return false, fmt.Errorf("commit a step that did not run")
	}
	h := &s.head
	live := map[fileHash]bool{}
	for _, p := range h.parts[st.key] {
		live[p.Hash] = true
	}
	for _, p := range st.inputs {
		if !live[p.Hash] {
			// The outputs leave the disk at once, unless another path still
			// needs a file of the same name: an input of the same rows,
			// which an entry removed after the plan, stays pending with the
			// version and the batch of that entry.
			s.unreserve(st.outputs)
			s.mu.Lock()
			for _, o := range st.outputs {
				s.addPendingLocked(o.Name(), 0, 0)
			}
			s.mu.Unlock()
			st.outputs = nil
			return false, nil
		}
	}
	gone := map[fileHash]bool{}
	for _, p := range st.inputs {
		gone[p.Hash] = true
		b.Delete(p.Key())
	}
	kept := h.parts[st.key][:0:0]
	for _, p := range h.parts[st.key] {
		if !gone[p.Hash] {
			kept = append(kept, p)
		}
	}
	for i := range st.outputs {
		o := &st.outputs[i]
		o.Level, o.Horizon = 1, st.horizon
		b.Set(o.Key(), o.encodeValue())
		kept = append(kept, *o)
	}
	slices.SortFunc(kept, func(a, b PartInfo) int { return cmp.Compare(a.Name(), b.Name()) })
	if len(kept) == 0 {
		delete(h.parts, st.key)
	} else {
		h.parts[st.key] = kept
	}
	t := &Txn{s: s}
	t.gcTombs(st.key.table)
	t.Write(b)
	st.committed = true
	return true, nil
}

// AfterCommit publishes the version after the write of the batch of the
// commit of st, which the KV Store numbers batch. The inputs leave the disk
// when the durable state of the KV Store holds the batch and no snapshot of
// an earlier version is open.
func (s *Store) AfterCommit(st *Step, batch uint64) {
	outputs := map[string]bool{}
	for _, o := range st.outputs {
		outputs[o.Name()] = true
	}
	s.mu.Lock()
	v := s.publishLocked(s.cur.mem, s.cur.marks)
	if testport.Enabled && s.pinnedBefore(v.id, st.v) {
		testport.Scene(sceneStepWithOlderSnapshot)
	}
	for _, o := range st.outputs {
		s.live[o.Name()] = true
	}
	for _, p := range st.inputs {
		if outputs[p.Name()] {
			continue
		}
		delete(s.live, p.Name())
		s.addPendingLocked(p.Name(), v.id, batch)
	}
	s.mu.Unlock()
	s.unreserve(st.outputs)
	s.stepBytes[st.kind].Add(uint64(st.written))
	s.refreshStats(true)
}

// pinnedBefore reports whether a snapshot pins a version before the version
// id. The pin of the step own does not count. The caller holds mu.
func (s *Store) pinnedBefore(id uint64, own *version) bool {
	for _, pinned := range slices.Sorted(maps.Keys(s.pins)) {
		n := s.pins[pinned]
		if own != nil && pinned == own.id {
			n--
		}
		if pinned < id && n > 0 {
			return true
		}
	}
	return false
}

// Release ends the pin of the inputs of st.
func (st *Step) Release() {
	if st.v != nil {
		st.s.release(st.v)
		st.v = nil
	}
}
