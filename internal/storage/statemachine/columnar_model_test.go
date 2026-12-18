package statemachine_test

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"path"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/choice"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The model test of the projection drives a Machine that seals and rewrites
// the rows of its tables through random sequences of writes, steps whose
// installs come after later writes, range deletions, held Views, snapshots,
// checkpoints, and opens. A model in memory holds the rows of each table.
// After each step, a reader that merges the .cpart files with the Table /
// State layer, as the package documentation of the Columnar Store says,
// must read the rows of the model from each View, and a replica that
// applies the same entries and never seals must have the same Digest.

// The tables of the model test: two tables with the tenant type smType,
// and a table with no tenant column.
const (
	smType       = 100
	smFirstTable = 20
)

var (
	smTypes   = []uint64{smType, smType, 0}
	smTenants = []string{"a", "b", "c"}
	// smKinds are the kinds of the columns that a change of the
	// definition adds.
	smKinds = []colpart.Kind{colpart.KindInt64, colpart.KindString, colpart.KindFloat64}
)

// smRow is a row of the model: its Row ID and its values by column ID. A
// row holds the values of the columns of its table when it was written.
type smRow struct {
	rowID uint64
	vals  map[uint64]columnar.Value
}

// smTable is a table of the model.
type smTable struct {
	id     uint64
	typeID uint64
	schema []columnar.Column
	// defaults holds the value of each column for a row that does not hold
	// it.
	defaults map[uint64]columnar.Value
	// rows holds the rows of each tenant by primary key, counter the
	// highest Row ID that each tenant gave, and reserved the Row IDs that
	// a statement took and did not write yet.
	rows     map[string]map[string]smRow
	counter  map[string]uint64
	reserved map[string][]uint64
	// written holds, for each tenant, the Row ID of each primary key that
	// an insert wrote since the last purge or truncate of the tenant,
	// deleted or not. No file may hold any other row of the tenant after
	// the rewrites, and no mark may name any other Row ID. Each insert
	// takes a new primary key, so the key of a row that a purge or a
	// truncate erased is in no later set.
	written map[string]map[string]uint64
}

// clone returns a copy of t that later writes do not change.
func (t *smTable) clone() *smTable {
	c := &smTable{id: t.id, typeID: t.typeID, schema: slices.Clone(t.schema), defaults: maps.Clone(t.defaults), rows: map[string]map[string]smRow{}, counter: maps.Clone(t.counter), reserved: map[string][]uint64{}}
	for tn, rows := range t.rows {
		c.rows[tn] = maps.Clone(rows)
	}
	for tn, reserved := range t.reserved {
		c.reserved[tn] = slices.Clone(reserved)
	}
	return c
}

// tenants returns the tenants of t: the tenant IDs, or "" for a table with
// no tenant column.
func (t *smTable) tenants() []string {
	if t.typeID == 0 {
		return []string{""}
	}
	return smTenants
}

// tenant returns the keyspace tenant of the tenant ID tn.
func (t *smTable) tenant(tn string) keyspace.Tenant {
	if t.typeID == 0 {
		return keyspace.NoTenant()
	}
	return keyspace.ForTenant(ids.TenantTypeID(t.typeID), tn)
}

// smHeld is a View that the test holds, with the model and the Digest of
// the replica at its LSN.
type smHeld struct {
	v      *statemachine.View
	tables []*smTable
	digest statemachine.Digest
}

// smStep is a step of the Columnar Store that runs: a View, and the build
// from it once it built.
type smStep struct {
	view  *statemachine.View
	build *statemachine.ProjectionBuild
	// table is the table of the step as it was when the step began: a drop
	// gives the table of the model a new ID.
	table   smTable
	seal    bool
	cols    []columnar.Column
	enc     map[string]string
	target  map[string]uint64
	targets []statemachine.SealTarget
	old     [32]byte
	built   bool
	// purged is true when a target of a seal is a tenant whose purged rows
	// a file holds, so that its build fails.
	purged bool
	// stale is true when a range deletion of rows came after the View of
	// the step, so that its install fails.
	stale bool
}

// end discards the build of s, and closes its View.
func (s *smStep) end() error {
	var err error
	if s.build != nil {
		err = s.build.Discard()
	}
	return errors.Join(err, s.view.Close())
}

// smCoverage counts what a run reached.
type smCoverage struct {
	puts, updates, deletes, lateInserts, lateSealed, midStepWrites      int
	seals, rewrites, aborts, staleInstalls, purgedBuilds, absorbed      int
	purges, truncates, tenantTruncates, drops, evolves, holds, releases int
	checkpoints, reopens, snapshots, failovers, quiesces                int
	overInstalls                                                        int
	pruned, rangeReads, oversized, multiFile                            int
}

// smRun is one run of the model test of the projection.
type smRun struct {
	t   *testing.T
	src *choice.Source
	// fault breaks the run on purpose, for the test of the test.
	fault smFault

	fs      *vfs.Mem
	m       *statemachine.Machine
	replica *statemachine.Machine
	// standby is a Machine of an earlier state on the disk standbyFS, into
	// which a snapshot installs: at first an empty Machine, and then one
	// with the files of the state of an earlier snapshot. standbyTables
	// holds the tables of the model at the state of the standby: a later
	// drop or a later column does not change them.
	standby       *statemachine.Machine
	standbyFS     *vfs.Mem
	standbyTables []*smTable
	ex            *background.Executor
	opts          statemachine.Options
	at            time.Time
	log           [][]byte
	tables        []*smTable
	nextID        uint64
	steps         map[int]*smStep
	held          []*smHeld
	cov           smCoverage
	// rangeDels counts the entries with a range deletion, and catalog is
	// the LSN of the last change of a definition, as the basis of a seal
	// sees them.
	rangeDels int
	catalog   logentry.LSN
	// pks counts the inserts, and gives each a new primary key.
	pks int
	// dropped holds the IDs of the tables that a drop deleted: no key of
	// the projection and no file may name them after the rewrites.
	dropped []uint64
	step    int
	// trace holds a line for each step, for the message of a failure.
	trace    []string
	maxSteps int
}

// note adds a line to the trace of the run.
func (r *smRun) note(format string, args ...any) {
	r.trace = append(r.trace, fmt.Sprintf("%d: ", r.step)+fmt.Sprintf(format, args...))
}

// smFault is a fault of a run of the model test on purpose, for the test of
// the test.
type smFault int

const (
	smNoFault smFault = iota
	// smFaultStaleRewrite makes the rewrites copy the stale values of the
	// marked rows from the old file, and still report the rows as read
	// again.
	smFaultStaleRewrite
	// smFaultDropKeepsFiles makes a drop delete the rows of the table one
	// by one, and keep its definition: the Machine keeps the projection of
	// the table, and the model forgets the table.
	smFaultDropKeepsFiles
	// smFaultEraseKeepsMarked makes a purge and a truncate delete the rows
	// one by one: the files keep the erased rows, which the deletes mark,
	// and no rewrite is due for them.
	smFaultEraseKeepsMarked
)

// smMaxSteps is the most steps of a run of TestProjectionModel.
const smMaxSteps = 100

// runProjectionModel runs the model test with the choices of src in a
// bubble of testing/synctest, and returns the first difference from the
// model.
func runProjectionModel(t *testing.T, src *choice.Source, maxSteps int, fault smFault) (res smResult, err error) {
	synctest.Test(t, func(t *testing.T) {
		res, err = runProjectionModelInBubble(t, src, maxSteps, fault)
	})
	return res, err
}

// smResult is what a run of the model test reached, and the trace of its
// steps.
type smResult struct {
	cov   smCoverage
	trace []string
}

func runProjectionModelInBubble(t *testing.T, src *choice.Source, maxSteps int, fault smFault) (smResult, error) {
	r := &smRun{t: t, src: src, fault: fault, at: t0, steps: map[int]*smStep{}, nextID: smFirstTable, maxSteps: maxSteps}
	r.ex = backgroundtest.New(t, clock.Real{})
	r.opts = statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: r.ex}, Columnar: columnar.Options{TargetFileBytes: choice.Pick(src, []int64{0, 1, 2048})}}
	err := r.run()
	if err == nil {
		d, derr := r.m.Digest()
		r.trace = append(r.trace, fmt.Sprintf("the end: LSN %d, the Digest %v", r.m.AppliedLSN(), d))
		err = derr
	}
	return smResult{cov: r.cov, trace: r.trace}, errors.Join(err, r.close())
}

func (r *smRun) run() error {
	r.fs = vfs.NewMem()
	var err error
	if r.m, err = statemachine.Open(r.fs, "state", r.opts); err != nil {
		return err
	}
	if r.replica, err = statemachine.Open(vfs.NewMem(), "state", r.opts); err != nil {
		return err
	}
	r.standbyFS = vfs.NewMem()
	if r.standby, err = statemachine.Open(r.standbyFS, "state", r.opts); err != nil {
		return err
	}
	for _, typeID := range smTypes {
		tb := &smTable{typeID: typeID}
		if err := r.create(tb); err != nil {
			return err
		}
		r.tables = append(r.tables, tb)
	}
	var runErr error
	r.src.Repeat("step", r.maxSteps, func(int) {
		if runErr != nil {
			return
		}
		r.step++
		runErr = r.runStep()
		synctest.Wait()
		if runErr == nil {
			runErr = r.check()
		}
		if runErr != nil {
			runErr = fmt.Errorf("step %d: %w\n%s", r.step, runErr, strings.Join(r.trace, "\n"))
		}
	})
	if runErr != nil {
		return runErr
	}
	if err := r.quiesce(); err != nil {
		return fmt.Errorf("after step %d: %w\n%s", r.step, err, strings.Join(r.trace, "\n"))
	}
	return nil
}

// close ends the steps, closes the held Views, and closes the Machines.
func (r *smRun) close() error {
	var errs []error
	for _, s := range r.steps {
		errs = append(errs, s.end())
	}
	r.steps = nil
	for _, h := range r.held {
		errs = append(errs, h.v.Close())
	}
	r.held = nil
	for _, m := range []*statemachine.Machine{r.m, r.replica, r.standby} {
		if m != nil {
			errs = append(errs, m.Close())
		}
	}
	return errors.Join(errs...)
}

// create gives t a new table ID with the first columns, and writes its
// definition.
func (r *smRun) create(t *smTable) error {
	t.id = r.nextID
	r.nextID++
	t.schema = []columnar.Column{{ID: 1, Kind: colpart.KindInt64}, {ID: 2, Kind: colpart.KindString}, {ID: 3, Kind: colpart.KindFloat64}}
	t.defaults = map[uint64]columnar.Value{1: {Null: true}, 2: {Null: true}, 3: {Null: true}}
	t.rows, t.counter, t.reserved, t.written = map[string]map[string]smRow{}, map[string]uint64{}, map[string][]uint64{}, map[string]map[string]uint64{}
	return r.define(t)
}

// define writes the definition of t.
func (r *smRun) define(t *smTable) error {
	desc := &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: &internalv1.TableDescriptor{TenantTypeId: t.typeID, MaxColumnId: uint32(t.schema[len(t.schema)-1].ID)}}}
	if err := r.apply(logentry.TablePut{Key: keyspace.DescriptorKey(ids.ObjectID(t.id)), Value: marshal(r.t, desc)}); err != nil {
		return err
	}
	r.catalog = r.m.AppliedLSN()
	return nil
}

// apply applies an entry with the mutations to the Machine and to the
// replica.
func (r *smRun) apply(muts ...logentry.Mutation) error {
	r.at = r.at.Add(time.Second)
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: r.at, Mutations: muts})
	if err != nil {
		return err
	}
	r.log = append(r.log, data)
	lsn := logentry.LSN(len(r.log))
	for _, m := range []*statemachine.Machine{r.m, r.replica} {
		if err := m.Apply(lsn, data); err != nil {
			return fmt.Errorf("apply the entry at LSN %d: %w", lsn, err)
		}
		// The flush stage of the Table / State layer runs on its own
		// goroutine, and releases the files that a durable batch retired.
		// The wait orders it with the next step, so that the run is the
		// same each time.
		synctest.Wait()
	}
	if len(r.steps) > 0 {
		r.cov.midStepWrites++
	}
	return nil
}

// rowKey returns the key of the row pk of the tenant tn of t.
func (t *smTable) rowKey(tn, pk string) ([]byte, error) {
	prefix, err := tablekey.TableRowPrefix(ids.ObjectID(t.id), t.tenant(tn))
	return append(prefix, pk...), err
}

// encTenant returns the tenant part of the keys of the rows of tn.
func (t *smTable) encTenant(tn string) (string, error) {
	prefix, err := tablekey.TableRowPrefix(ids.ObjectID(t.id), t.tenant(tn))
	if err != nil {
		return "", err
	}
	return string(prefix[len(tablekey.TableRowGroupSpan(ids.ObjectID(t.id)).Start):]), nil
}

// tenantOfEnc returns the tenant ID of the tenant part enc of a key of a row
// of t.
func (t *smTable) tenantOfEnc(enc []byte) (string, error) {
	_, tn, _, err := tablekey.DecodeTableRowPrefix(append(slices.Clone(tablekey.TableRowGroupSpan(ids.ObjectID(t.id)).Start), enc...), ids.TenantTypeID(t.typeID))
	if err != nil {
		return "", err
	}
	id, _ := tn.ID()
	return id, nil
}

// encodeRow returns the value of a row in the Table / State layer: a zero
// byte and the Row ID, as the Machine reads them, and then each value with
// its column ID.
func encodeRow(rowID uint64, vals map[uint64]columnar.Value, kinds map[uint64]colpart.Kind) []byte {
	b := binary.AppendUvarint([]byte{0}, rowID)
	for _, id := range slices.Sorted(maps.Keys(vals)) {
		v := vals[id]
		b = binary.AppendUvarint(b, id)
		if v.Null {
			b = append(b, 0)
			continue
		}
		if k := kinds[id]; k == colpart.KindInt64 {
			b = binary.BigEndian.AppendUint64(append(b, 1), uint64(v.Int64))
		} else if k == colpart.KindString {
			b = append(binary.AppendUvarint(append(b, 2), uint64(len(v.String))), v.String...)
		} else {
			b = binary.BigEndian.AppendUint64(append(b, 3), math.Float64bits(v.Float64))
		}
	}
	return b
}

// decodeRow decodes the value of a row of encodeRow.
func decodeRow(b []byte) (uint64, map[uint64]columnar.Value, error) {
	bad := fmt.Errorf("the value %x of a row does not decode", b)
	if len(b) == 0 || b[0] != 0 {
		return 0, nil, bad
	}
	rowID, n := binary.Uvarint(b[1:])
	if n <= 0 {
		return 0, nil, bad
	}
	b = b[1+n:]
	vals := map[uint64]columnar.Value{}
	for len(b) > 0 {
		id, n := binary.Uvarint(b)
		if n <= 0 || len(b) < n+1 {
			return 0, nil, bad
		}
		tag := b[n]
		b = b[n+1:]
		var v columnar.Value
		switch tag {
		case 0:
			v.Null = true
		case 1, 3:
			if len(b) < 8 {
				return 0, nil, bad
			}
			v.Int64 = int64(binary.BigEndian.Uint64(b))
			if tag == 3 {
				v.Int64, v.Float64 = 0, math.Float64frombits(binary.BigEndian.Uint64(b))
			}
			b = b[8:]
		case 2:
			l, m := binary.Uvarint(b)
			if m <= 0 || uint64(len(b)-m) < l {
				return 0, nil, bad
			}
			v.String = slices.Clone(b[m : m+int(l)])
			b = b[m+int(l):]
		default:
			return 0, nil, bad
		}
		vals[id] = v
	}
	return rowID, vals, nil
}

// kinds returns the kind of each column of t.
func (t *smTable) kinds() map[uint64]colpart.Kind {
	out := map[uint64]colpart.Kind{}
	for _, c := range t.schema {
		out[c.ID] = c.Kind
	}
	return out
}

// drawValues returns random values of the columns of t.
func (r *smRun) drawValues(t *smTable) map[uint64]columnar.Value {
	vals := map[uint64]columnar.Value{}
	for _, c := range t.schema {
		vals[c.ID] = drawValue(r.src, c.Kind)
	}
	return vals
}

// drawValue returns a random value of the kind k: often a small one, and a
// NULL or an oversized STRING now and then.
func drawValue(src *choice.Source, k colpart.Kind) columnar.Value {
	var v columnar.Value
	switch n := src.IntN(16); {
	case n == 0:
		v.Null = true
	case k == colpart.KindInt64:
		v.Int64 = int64(src.IntN(64)) - 16
		if n == 1 {
			v.Int64 = int64(src.Uint64N(math.MaxUint64))
		}
	case k == colpart.KindString:
		v.String = fmt.Appendf(nil, "s%d", src.IntN(8))
		if n == 1 {
			v.String = bytes.Repeat([]byte{byte('a' + src.IntN(26))}, columnar.MaxStringBytes+1+src.IntN(64))
		}
	default:
		v.Float64 = float64(src.IntN(1000)-500) / 8
	}
	return v
}

// The kinds of the steps of the model test, and the weight of each.
const (
	smPut = iota
	smUpdate
	smDelete
	smReserve
	smLateInsert
	smBeginSeal
	smBeginRewrite
	smBuild
	smFinish
	smRangeDelete
	smEvolve
	smHold
	smRelease
	smLayers
	// smSnapshot is a snapshot, which smLayers takes too: a run then often
	// takes two snapshots, and installs the second over the files of the
	// first.
	smSnapshot
	smKindCount
)

var smWeights = [smKindCount]int{smPut: 6, smUpdate: 3, smDelete: 2, smReserve: 2, smLateInsert: 2, smBeginSeal: 4, smBeginRewrite: 3, smBuild: 2, smFinish: 4, smRangeDelete: 1, smEvolve: 1, smHold: 1, smRelease: 1, smLayers: 1, smSnapshot: 1}

// smKinds holds each kind of step as many times as its weight.
var smStepKinds = func() []int {
	var out []int
	for k, w := range smWeights {
		for range w {
			out = append(out, k)
		}
	}
	return out
}()

// runStep runs one random step.
func (r *smRun) runStep() error {
	src := r.src
	ti := src.IntN(len(r.tables))
	t := r.tables[ti]
	switch smStepKinds[src.IntN(len(smStepKinds))] {
	case smPut:
		return r.put(t)
	case smUpdate:
		return r.update(t)
	case smDelete:
		return r.del(t)
	case smReserve:
		// A statement takes a Row ID, and a later one inserts rows
		// after it first.
		tn := choice.Pick(src, t.tenants())
		t.counter[tn]++
		t.reserved[tn] = append(t.reserved[tn], t.counter[tn])
		return r.putIn(t, tn)
	case smLateInsert:
		return r.lateInsert()
	case smBeginSeal:
		return r.beginSeal(ti)
	case smBeginRewrite:
		return r.beginRewrite()
	case smBuild:
		if ti, ok := r.runningStep(); ok && !r.steps[ti].built {
			return r.build(ti, r.steps[ti])
		}
	case smFinish:
		if ti, ok := r.runningStep(); ok {
			if s := r.steps[ti]; !s.built {
				if err := r.build(ti, s); err != nil {
					return err
				}
			}
			return r.finish(ti, src.IntN(8) != 0)
		}
	case smRangeDelete:
		switch src.IntN(4) {
		case 0, 1:
			err := r.purge(choice.Pick(src, smTenants))
			if err == nil {
				// A seal after a purge can target the purged tenant: its
				// build fails.
				ti := src.IntN(2)
				err = r.beginSeal(ti)
				if s := r.steps[ti]; err == nil && s != nil && s.purged && !s.built {
					err = r.build(ti, s)
				}
			}
			return err
		case 2:
			return r.truncate(t, src.Bool())
		}
		return r.drop(t)
	case smEvolve:
		r.cov.evolves++
		r.note("add a column to %d", t.id)
		c := columnar.Column{ID: t.schema[len(t.schema)-1].ID + 1, Kind: choice.Pick(src, smKinds)}
		t.schema = append(t.schema, c)
		t.defaults[c.ID] = drawValue(src, c.Kind)
		return r.define(t)
	case smHold:
		return r.hold()
	case smRelease:
		if len(r.held) > 0 {
			r.cov.releases++
			r.note("release a View")
			i := src.IntN(len(r.held))
			h := r.held[i]
			r.held = slices.Delete(r.held, i, i+1)
			err := r.checkHeld(h, r.fs)
			return errors.Join(err, h.v.Close())
		}
	case smLayers:
		switch src.IntN(4) {
		case 0:
			return r.reopen()
		case 1:
			return r.snapshot()
		case 2:
			return r.quiesce()
		}
		r.cov.checkpoints++
		r.note("checkpoint")
		return errors.Join(r.m.Checkpoint(), r.replica.Checkpoint())
	case smSnapshot:
		return r.snapshot()
	}
	return nil
}

// runningStep returns the table of a random step that runs.
func (r *smRun) runningStep() (int, bool) {
	if len(r.steps) == 0 {
		return 0, false
	}
	return choice.Pick(r.src, slices.Sorted(maps.Keys(r.steps))), true
}

// counterKey returns the key of the counter of the Row IDs of tn.
func (t *smTable) counterKey(tn string) ([]byte, error) {
	return tablekey.RowIdCounterKey(ids.ObjectID(t.id), t.tenant(tn))
}

// put inserts new rows of a random tenant of t in one entry.
func (r *smRun) put(t *smTable) error {
	return r.putIn(t, choice.Pick(r.src, t.tenants()))
}

// putIn inserts new rows of the tenant tn of t in one entry.
func (r *smRun) putIn(t *smTable, tn string) error {
	src := r.src
	if t.rows[tn] == nil {
		t.rows[tn] = map[string]smRow{}
	}
	var muts []logentry.Mutation
	var err error
	src.Repeat("row", 6, func(int) {
		if err != nil {
			return
		}
		r.cov.puts++
		t.counter[tn]++
		row := smRow{rowID: t.counter[tn], vals: r.drawValues(t)}
		var m []logentry.Mutation
		m, err = r.insertMuts(t, tn, r.newPK("p"), row)
		muts = append(muts, m...)
	})
	if err != nil {
		return err
	}
	key, err := t.counterKey(tn)
	if err != nil {
		return err
	}
	r.note("insert into %d/%q up to the Row ID %d", t.id, tn, t.counter[tn])
	muts = append(muts, logentry.TablePut{Key: key, Value: marshal(r.t, &internalv1.RowIdCounter{HighestRowId: t.counter[tn]})})
	return r.apply(muts...)
}

// newPK returns a primary key that no insert of the run took before.
func (r *smRun) newPK(prefix string) string {
	r.pks++
	return fmt.Sprintf("%s%05d", prefix, r.pks)
}

// insertMuts returns the mutations of an insert of the row pk of tn, and
// adds the row to the model.
func (r *smRun) insertMuts(t *smTable, tn, pk string, row smRow) ([]logentry.Mutation, error) {
	idKey, err := tablekey.RowIdMapKey(ids.ObjectID(t.id), t.tenant(tn), ids.RowID(row.rowID))
	if err != nil {
		return nil, err
	}
	key, err := t.rowKey(tn, pk)
	if err != nil {
		return nil, err
	}
	if t.rows[tn] == nil {
		t.rows[tn] = map[string]smRow{}
	}
	t.rows[tn][pk] = row
	if t.written[tn] == nil {
		t.written[tn] = map[string]uint64{}
	}
	t.written[tn][pk] = row.rowID
	if hasOversized(row.vals) {
		r.cov.oversized++
	}
	return []logentry.Mutation{logentry.TablePut{Key: idKey, Value: []byte(pk)}, logentry.TablePut{Key: key, Value: encodeRow(row.rowID, row.vals, t.kinds())}}, nil
}

func hasOversized(vals map[uint64]columnar.Value) bool {
	for _, v := range vals {
		if len(v.String) > columnar.MaxStringBytes {
			return true
		}
	}
	return false
}

// pickRows returns up to three random rows of a random tenant of t, by
// primary key.
func (r *smRun) pickRows(t *smTable) (string, []string) {
	tn := choice.Pick(r.src, t.tenants())
	keys := slices.Sorted(maps.Keys(t.rows[tn]))
	var out []string
	r.src.Repeat("row", 3, func(int) {
		if len(keys) == 0 {
			return
		}
		i := r.src.IntN(len(keys))
		out = append(out, keys[i])
		keys = slices.Delete(keys, i, i+1)
	})
	return tn, out
}

// update writes new values of random rows, which keep their Row IDs.
func (r *smRun) update(t *smTable) error {
	tn, pks := r.pickRows(t)
	var muts []logentry.Mutation
	for _, pk := range pks {
		r.cov.updates++
		row := t.rows[tn][pk]
		row.vals = r.drawValues(t)
		t.rows[tn][pk] = row
		key, err := t.rowKey(tn, pk)
		if err != nil {
			return err
		}
		muts = append(muts, logentry.TablePut{Key: key, Value: encodeRow(row.rowID, row.vals, t.kinds())})
	}
	if len(muts) == 0 {
		return nil
	}
	r.note("update %d/%q %v", t.id, tn, pks)
	return r.apply(muts...)
}

// del deletes random rows.
func (r *smRun) del(t *smTable) error {
	tn, pks := r.pickRows(t)
	var muts []logentry.Mutation
	for _, pk := range pks {
		r.cov.deletes++
		row := t.rows[tn][pk]
		idKey, err := tablekey.RowIdMapKey(ids.ObjectID(t.id), t.tenant(tn), ids.RowID(row.rowID))
		if err != nil {
			return err
		}
		key, err := t.rowKey(tn, pk)
		if err != nil {
			return err
		}
		muts = append(muts, logentry.TableDelete{Key: key}, logentry.TableDelete{Key: idKey})
		delete(t.rows[tn], pk)
	}
	if len(muts) == 0 {
		return nil
	}
	r.note("delete %d/%q %v", t.id, tn, pks)
	return r.apply(muts...)
}

// lateInsert inserts a row with a Row ID that a statement took before later
// rows, which a seal can cover already.
func (r *smRun) lateInsert() error {
	type slot struct {
		t  *smTable
		tn string
	}
	var slots []slot
	for _, t := range r.tables {
		for _, tn := range slices.Sorted(maps.Keys(t.reserved)) {
			if len(t.reserved[tn]) > 0 {
				slots = append(slots, slot{t, tn})
			}
		}
	}
	if len(slots) == 0 {
		return nil
	}
	sl := choice.Pick(r.src, slots)
	t, tn := sl.t, sl.tn
	reserved := t.reserved[tn]
	i := r.src.IntN(len(reserved))
	rowID := reserved[i]
	t.reserved[tn] = slices.Delete(slices.Clone(reserved), i, i+1)
	r.cov.lateInserts++
	v, err := r.m.Views().View()
	if err != nil {
		return err
	}
	wm, err := v.ColumnarWatermark(ids.ObjectID(t.id), t.tenant(tn))
	err = errors.Join(err, v.Close())
	if err != nil {
		return err
	}
	if rowID <= wm.GetSealedRowId() {
		r.cov.lateSealed++
	}
	r.note("late insert %d/%q at the Row ID %d", t.id, tn, rowID)
	muts, err := r.insertMuts(t, tn, r.newPK("q"), smRow{rowID: rowID, vals: r.drawValues(t)})
	if err != nil {
		return err
	}
	return r.apply(muts...)
}

// rangeDelete applies an entry that deletes rows of the tables, and makes
// the steps of the tables stale when it has a range deletion.
func (r *smRun) rangeDelete(tables []*smTable, muts ...logentry.Mutation) error {
	if len(muts) == 0 {
		return nil
	}
	if !slices.ContainsFunc(muts, func(m logentry.Mutation) bool { _, ok := m.(logentry.TableDeleteRange); return ok }) {
		return r.apply(muts...)
	}
	r.rangeDels++
	// A range deletion of rows of any table makes each build stale.
	for _, s := range r.steps {
		s.stale = true
	}
	return r.apply(muts...)
}

// purge deletes the rows of the tenant tn of each table with a tenant
// column, as PURGE TENANT does.
func (r *smRun) purge(tn string) error {
	r.cov.purges++
	r.note("purge %q", tn)
	var muts []logentry.Mutation
	var tables []*smTable
	for _, t := range r.tables {
		if t.typeID == 0 {
			continue
		}
		m, err := t.tenantDeletes(tn, r.fault == smFaultEraseKeepsMarked)
		if err != nil {
			return err
		}
		muts = append(muts, m...)
		tables = append(tables, t)
	}
	return r.rangeDelete(tables, muts...)
}

// tenantDeletes returns the mutations that delete the rows of tn of t, and
// removes them from the model: range deletions, or a delete of each row
// when byRows is true.
func (t *smTable) tenantDeletes(tn string, byRows bool) ([]logentry.Mutation, error) {
	counter, err := t.counterKey(tn)
	if err != nil {
		return nil, err
	}
	var muts []logentry.Mutation
	if byRows {
		if muts, err = t.rowDeletes(tn); err != nil {
			return nil, err
		}
	} else {
		rows, err := tablekey.TableRowSpan(ids.ObjectID(t.id), t.tenant(tn).Scope())
		if err != nil {
			return nil, err
		}
		ids, err := tablekey.RowIdMapSpan(ids.ObjectID(t.id), t.tenant(tn).Scope())
		if err != nil {
			return nil, err
		}
		muts = []logentry.Mutation{logentry.TableDeleteRange{Lower: rows.Start, Upper: rows.End}, logentry.TableDeleteRange{Lower: ids.Start, Upper: ids.End}}
	}
	delete(t.rows, tn)
	delete(t.counter, tn)
	delete(t.reserved, tn)
	delete(t.written, tn)
	return append(muts, logentry.TableDelete{Key: counter}), nil
}

// rowDeletes returns a delete of each row of tn of t, and of its Row ID.
func (t *smTable) rowDeletes(tn string) ([]logentry.Mutation, error) {
	var muts []logentry.Mutation
	for _, pk := range slices.Sorted(maps.Keys(t.rows[tn])) {
		key, err := t.rowKey(tn, pk)
		if err != nil {
			return nil, err
		}
		idKey, err := tablekey.RowIdMapKey(ids.ObjectID(t.id), t.tenant(tn), ids.RowID(t.rows[tn][pk].rowID))
		if err != nil {
			return nil, err
		}
		muts = append(muts, logentry.TableDelete{Key: key}, logentry.TableDelete{Key: idKey})
	}
	return muts, nil
}

// tableDeletes returns the mutations that delete every row of t, and
// removes them from the model: range deletions, or a delete of each row
// when byRows is true.
func (t *smTable) tableDeletes(byRows bool) ([]logentry.Mutation, error) {
	var muts []logentry.Mutation
	if byRows {
		tenants := slices.Sorted(maps.Keys(t.rows))
		for _, tn := range slices.Sorted(maps.Keys(t.counter)) {
			if !slices.Contains(tenants, tn) {
				tenants = append(tenants, tn)
			}
		}
		for _, tn := range tenants {
			m, err := t.tenantDeletes(tn, true)
			if err != nil {
				return nil, err
			}
			muts = append(muts, m...)
		}
	} else {
		rows, ids, counters := tablekey.TableRowGroupSpan(ids.ObjectID(t.id)), tablekey.RowIdMapGroupSpan(ids.ObjectID(t.id)), tablekey.RowIdCounterGroupSpan(ids.ObjectID(t.id))
		muts = []logentry.Mutation{
			logentry.TableDeleteRange{Lower: rows.Start, Upper: rows.End},
			logentry.TableDeleteRange{Lower: ids.Start, Upper: ids.End},
			logentry.TableDeleteRange{Lower: counters.Start, Upper: counters.End},
		}
	}
	t.rows, t.counter, t.reserved, t.written = map[string]map[string]smRow{}, map[string]uint64{}, map[string][]uint64{}, map[string]map[string]uint64{}
	return muts, nil
}

// truncate deletes the rows of one tenant of t, or every row of t, as
// TRUNCATE TABLE does.
func (r *smRun) truncate(t *smTable, oneTenant bool) error {
	r.note("truncate %d (one tenant %v)", t.id, oneTenant)
	byRows := r.fault == smFaultEraseKeepsMarked
	if oneTenant && t.typeID != 0 {
		r.cov.tenantTruncates++
		muts, err := t.tenantDeletes(choice.Pick(r.src, smTenants), byRows)
		if err != nil {
			return err
		}
		return r.rangeDelete([]*smTable{t}, muts...)
	}
	r.cov.truncates++
	muts, err := t.tableDeletes(byRows)
	if err != nil {
		return err
	}
	return r.rangeDelete([]*smTable{t}, muts...)
}

// drop deletes every row and the definition of t, as DROP TABLE does, and
// creates a table of a new ID in its place.
func (r *smRun) drop(t *smTable) error {
	r.cov.drops++
	r.note("drop %d", t.id)
	r.dropped = append(r.dropped, t.id)
	keep := r.fault == smFaultDropKeepsFiles
	muts, err := t.tableDeletes(keep)
	if err != nil {
		return err
	}
	if !keep {
		muts = append(muts, logentry.TableDelete{Key: keyspace.DescriptorKey(ids.ObjectID(t.id))})
	}
	if err := r.rangeDelete([]*smTable{t}, muts...); err != nil {
		return err
	}
	r.catalog = r.m.AppliedLSN()
	return r.create(t)
}

// beginSeal begins a seal of random tenants of the table ti, up to a Row
// ID at or near the highest Row ID of each: it tracks the projection of the
// table, and takes the View from which the seal builds its files.
func (r *smRun) beginSeal(ti int) error {
	src := r.src
	if r.steps[ti] != nil {
		return nil
	}
	t := r.tables[ti]
	if ok, err := r.m.TrackProjection(ids.ObjectID(t.id), ids.TenantTypeID(t.typeID)); err != nil || !ok {
		return errors.Join(err, fmt.Errorf("TrackProjection of the table %d = %t, want it tracked", t.id, ok))
	}
	v, err := r.m.Views().View()
	if err != nil {
		return err
	}
	s := &smStep{view: v, seal: true, enc: map[string]string{}, target: map[string]uint64{}}
	for _, tn := range t.tenants() {
		wm, err := v.ColumnarWatermark(ids.ObjectID(t.id), t.tenant(tn))
		if err != nil {
			return errors.Join(err, v.Close())
		}
		// An owner leaves out a tenant whose purged rows a file holds.
		if wm.GetPurgedUpToRowId() > 0 {
			if src.IntN(4) == 0 {
				continue
			}
			s.purged = true
		} else if t.counter[tn] <= wm.GetSealedRowId() || src.IntN(4) == 0 {
			continue
		}
		target := t.counter[tn] - min(t.counter[tn], uint64(src.IntN(3)))
		if s.enc[tn], err = t.encTenant(tn); err != nil {
			return errors.Join(err, v.Close())
		}
		s.target[tn] = target
		s.targets = append(s.targets, statemachine.SealTarget{Tenant: t.tenant(tn), RowID: target})
	}
	s.cols, s.table = slices.Clone(t.schema), *t
	r.steps[ti] = s
	r.note("begin a seal of %d to %v", t.id, s.target)
	return nil
}

// beginRewrite begins a rewrite of a random live file of a table with no
// step: it takes the View from which the rewrite builds its files.
func (r *smRun) beginRewrite() error {
	var parts []statemachine.ColumnarPart
	for _, p := range r.m.ColumnarParts() {
		if ti := r.slotOf(uint64(p.TableID)); ti >= 0 && r.steps[ti] == nil {
			parts = append(parts, p)
		}
	}
	if len(parts) == 0 {
		return nil
	}
	// A rewrite is due for a file with marks or deleted rows.
	due := slices.DeleteFunc(slices.Clone(parts), func(p statemachine.ColumnarPart) bool {
		return p.Meta.GetMarkedRows() == 0 && p.Meta.GetOldestDeletedAtMicros() == 0
	})
	if len(due) > 0 && r.src.IntN(4) != 0 {
		parts = due
	}
	p := parts[r.src.IntN(len(parts))]
	ti := r.slotOf(uint64(p.TableID))
	t := r.tables[ti]
	v, err := r.m.Views().View()
	if err != nil {
		return err
	}
	r.steps[ti] = &smStep{view: v, old: p.Hash, cols: slices.Clone(t.schema), table: *t}
	r.note("begin a rewrite of %d of the file %x", t.id, p.Hash[:4])
	return nil
}

// slotOf returns the index of the table id in the model, or -1.
func (r *smRun) slotOf(id uint64) int {
	return slices.IndexFunc(r.tables, func(t *smTable) bool { return t.id == id })
}

// build builds the files of the step s of the table ti from its View. A
// seal of a tenant whose purged rows a file holds fails as stale, and ends
// the step.
func (r *smRun) build(ti int, s *smStep) error {
	t := &s.table
	r.note("build the step of %d", t.id)
	s.built = true
	var err error
	if s.seal {
		s.build, err = s.view.BuildSeal(ids.ObjectID(t.id), ids.TenantTypeID(t.typeID), s.targets, s.cols, r.fill(t, s, false))
		if s.purged {
			delete(r.steps, ti)
			if !errors.Is(err, statemachine.ErrProjectionStale) {
				return errors.Join(fmt.Errorf("BuildSeal of a purged tenant = %w, want ErrProjectionStale", err), s.end())
			}
			r.cov.purgedBuilds++
			return s.end()
		}
	} else {
		s.build, err = s.view.BuildRewrite(ids.ObjectID(t.id), ids.TenantTypeID(t.typeID), s.old, s.cols, r.fill(t, s, r.fault == smFaultStaleRewrite))
	}
	if err != nil {
		return err
	}
	if len(s.build.Parts()) > 1 {
		r.cov.multiFile++
	}
	return nil
}

// fill returns the function that fills a row of a build of the step s of
// t from its value in the Table / State layer. wrong fills a wrong value
// of each INT64 column that is not NULL, for the test of the test.
func (r *smRun) fill(t *smTable, s *smStep, wrong bool) statemachine.RowFill {
	return func(row *columnar.Row, key, value []byte) (bool, error) {
		rowID, vals, err := decodeRow(value)
		if err != nil {
			return false, err
		}
		if ids.RowID(rowID) != row.RowID {
			return false, fmt.Errorf("the row of the key %x has the Row ID %d, and the build names %d", key, rowID, row.RowID)
		}
		row.KVBytes = uint32(len(value))
		row.Values = slices.Grow(row.Values[:0], len(s.cols))[:len(s.cols)]
		for j, c := range s.cols {
			row.Values[j] = t.valueOf(vals, c)
			if wrong && c.Kind == colpart.KindInt64 && !row.Values[j].Null {
				row.Values[j].Int64++
			}
		}
		return true, nil
	}
}

// readRow reads the row pk of tn from v, and returns its Row ID and its
// values, or false when v has no such row.
func readRow(v *statemachine.View, t *smTable, tn string, pk []byte) (uint64, map[uint64]columnar.Value, []byte, bool, error) {
	key, err := t.rowKey(tn, string(pk))
	if err != nil {
		return 0, nil, nil, false, err
	}
	value, found, err := v.Get(key)
	if err != nil || !found {
		return 0, nil, nil, false, err
	}
	rowID, vals, err := decodeRow(value)
	return rowID, vals, value, err == nil, err
}

// valueOf returns the value of the column c in vals, or its default.
func (t *smTable) valueOf(vals map[uint64]columnar.Value, c columnar.Column) columnar.Value {
	if v, ok := vals[c.ID]; ok {
		return v
	}
	return t.defaults[c.ID]
}

// finish installs the step of the table ti when install is true and it
// built its files, or aborts it.
func (r *smRun) finish(ti int, install bool) error {
	s := r.steps[ti]
	if s == nil {
		return nil
	}
	delete(r.steps, ti)
	r.note("end the step of %d: install %v, stale %v", s.table.id, install && s.built, s.stale)
	if !install || !s.built {
		r.cov.aborts++
		return s.end()
	}
	var marks uint64
	if !s.seal {
		marks = r.lateMarks(&s.table, s.view)
	}
	_, ierr := r.m.InstallProjection(s.build)
	err := errors.Join(ierr, s.end())
	switch {
	case s.stale && errors.Is(err, statemachine.ErrProjectionStale):
		r.cov.staleInstalls++
		return nil
	case s.stale:
		return fmt.Errorf("InstallProjection of a build after a range deletion of rows = %w, want ErrProjectionStale", err)
	case err != nil:
		return fmt.Errorf("InstallProjection: %w", err)
	}
	if marks > 0 && r.lateMarks(&s.table, nil) < marks {
		r.cov.absorbed++
	}
	if s.seal {
		r.cov.seals++
	} else {
		r.cov.rewrites++
	}
	return nil
}

// hold holds a View with the model and the Digest of the replica.
func (r *smRun) hold() error {
	if len(r.held) >= 3 {
		return nil
	}
	r.cov.holds++
	r.note("hold a View")
	v, err := r.m.Views().View()
	if err != nil {
		return err
	}
	d, err := r.replica.Digest()
	if err != nil {
		return errors.Join(err, v.Close())
	}
	h := &smHeld{v: v, digest: d}
	for _, t := range r.tables {
		h.tables = append(h.tables, t.clone())
	}
	r.held = append(r.held, h)
	return nil
}

// endAll ends the steps and closes the held Views, after a check of each.
func (r *smRun) endAll() error {
	var errs []error
	for _, ti := range slices.Sorted(maps.Keys(r.steps)) {
		errs = append(errs, r.finish(ti, false))
	}
	for _, h := range r.held {
		errs = append(errs, r.checkHeld(h, r.fs), h.v.Close())
	}
	r.held = nil
	return errors.Join(errs...)
}

// reopen closes the Machine and opens it again on the same disk.
func (r *smRun) reopen() error {
	r.cov.reopens++
	r.note("open again")
	if err := r.endAll(); err != nil {
		return err
	}
	m := r.m
	r.m = nil
	if err := m.Close(); err != nil {
		return err
	}
	var err error
	r.m, err = statemachine.Open(r.fs, "state", r.opts)
	return err
}

// snapshot takes a snapshot of the Machine, applies more entries, and
// installs the snapshot into the standby, or into a new Machine when the
// standby is at the LSN of the snapshot. The standby has the files of an
// earlier state, and can have a step that runs. The target must read the
// state at the snapshot, and its disk must hold the files of that state and
// no other. Then the target applies the later entries and takes the place
// of the Machine, which becomes the standby, or the target becomes the
// standby.
func (r *smRun) snapshot() error {
	r.cov.snapshots++
	r.note("snapshot")
	snap, err := r.m.TakeSnapshot()
	if err != nil {
		return err
	}
	at := &smHeld{}
	for _, t := range r.tables {
		at.tables = append(at.tables, t.clone())
	}
	at.digest, err = r.replica.Digest()
	if err == nil {
		r.src.Maybe("write after the snapshot", func() { err = r.put(choice.Pick(r.src, r.tables)) })
	}
	if err != nil {
		return errors.Join(err, snap.Close())
	}
	var m *statemachine.Machine
	var fs *vfs.Mem
	if r.standby.AppliedLSN() < snap.LSN() {
		m, fs = r.standby, r.standbyFS
		r.standby, r.standbyFS = nil, nil
		err = r.installOver(m, snap)
	} else {
		fs = vfs.NewMem()
		if m, err = statemachine.Open(fs, "state", r.opts); err == nil {
			err = m.InstallSnapshot(snap)
		}
	}
	err = errors.Join(err, snap.Close())
	synctest.Wait()
	if err == nil {
		var v *statemachine.View
		if v, err = m.Views().View(); err == nil {
			at.v = v
			err = errors.Join(r.checkHeld(at, fs), v.Close())
		}
	}
	if err == nil {
		err = checkDisk(m, fs)
	}
	if err != nil {
		if m != nil {
			err = errors.Join(err, m.Close())
		}
		return err
	}
	if !r.src.Bool() {
		return r.keepStandby(m, fs, at.tables)
	}
	r.cov.failovers++
	for lsn := m.AppliedLSN() + 1; int(lsn) <= len(r.log); lsn++ {
		if err := m.Apply(lsn, r.log[lsn-1]); err != nil {
			return errors.Join(fmt.Errorf("apply the entry at LSN %d after the install of a snapshot: %w", lsn, err), m.Close())
		}
	}
	if err := r.endAll(); err != nil {
		return errors.Join(err, m.Close())
	}
	old, oldFS := r.m, r.fs
	r.m, r.fs = m, fs
	tables := make([]*smTable, 0, len(r.tables))
	for _, t := range r.tables {
		tables = append(tables, t.clone())
	}
	return r.keepStandby(old, oldFS, tables)
}

// installOver installs snap into the standby m. When m has a file, a
// rewrite of a file runs on m: the install makes it stale, and waits until
// its Install fails and closes its View. The rewrite takes the table of the
// file from the tables at the state of m, as the model can have dropped the
// table since.
func (r *smRun) installOver(m *statemachine.Machine, snap *statemachine.Snapshot) error {
	parts := m.ColumnarParts()
	r.note("install the snapshot over the standby at LSN %d with %d files", m.AppliedLSN(), len(parts))
	if len(parts) == 0 {
		return m.InstallSnapshot(snap)
	}
	r.cov.overInstalls++
	p := choice.Pick(r.src, parts)
	v, err := m.Views().View()
	if err != nil {
		return err
	}
	ti := slices.IndexFunc(r.standbyTables, func(t *smTable) bool { return ids.ObjectID(t.id) == p.TableID })
	if ti < 0 {
		return errors.Join(fmt.Errorf("the standby has a file of the table %d, which the model at its state does not have", p.TableID), v.Close())
	}
	t := r.standbyTables[ti]
	s := &smStep{view: v, cols: slices.Clone(t.schema), table: *t}
	b, err := v.BuildRewrite(p.TableID, ids.TenantTypeID(t.typeID), p.Hash, s.cols, r.fill(t, s, false))
	if err != nil {
		return errors.Join(fmt.Errorf("BuildRewrite on the standby: %w", err), v.Close())
	}
	w := testworkers.Start(1, func(int) error { return m.InstallSnapshot(snap) })
	// The install waits for the View of the build.
	synctest.Wait()
	err = v.Close()
	err = errors.Join(err, w.Wait())
	if _, installErr := m.InstallProjection(b); !errors.Is(installErr, statemachine.ErrProjectionStale) {
		err = errors.Join(err, fmt.Errorf("InstallProjection of a build from before an install of a snapshot = %w, want ErrProjectionStale", installErr))
	}
	return err
}

// keepStandby makes m on fs the standby, with the tables of the model at
// its state, and closes the standby before it.
func (r *smRun) keepStandby(m *statemachine.Machine, fs *vfs.Mem, tables []*smTable) error {
	var err error
	if r.standby != nil {
		err = r.standby.Close()
	}
	r.standby, r.standbyFS, r.standbyTables = m, fs, tables
	return err
}

// quiesce ends the steps and closes the held Views, rewrites each file
// that holds rows that a range deletion deleted, and makes the state
// durable. Then the disk holds the live files and no other, the stats count
// no pinned byte, and no file holds a row that the state deleted and does
// not mark.
func (r *smRun) quiesce() error {
	r.cov.quiesces++
	r.note("quiesce")
	if err := r.endAll(); err != nil {
		return err
	}
	for ti, t := range r.tables {
		for range 64 {
			var due *statemachine.ColumnarPart
			for _, p := range r.m.ColumnarParts() {
				if p.TableID == ids.ObjectID(t.id) && p.Meta.GetOldestDeletedAtMicros() > 0 {
					due = &p
					break
				}
			}
			if due == nil {
				break
			}
			v, err := r.m.Views().View()
			if err != nil {
				return err
			}
			s := &smStep{view: v, old: due.Hash, cols: slices.Clone(t.schema), table: *t}
			r.steps[ti] = s
			if err := r.build(ti, s); err != nil {
				return err
			}
			if err := r.finish(ti, true); err != nil {
				return err
			}
		}
	}
	if err := r.m.Checkpoint(); err != nil {
		return err
	}
	return r.checkErased()
}

// checkErased checks the files, the keys of the projection, and the stats
// of a Machine with no step, no View, and no snapshot, whose state is
// durable. No file and no key of the projection names a table that the
// model does not have, such as a table that a drop deleted. A file holds
// only rows that inserts wrote since the last purge or truncate of their
// tenant, marked or not, and a mark names only such a row at the watermark
// or below it.
func (r *smRun) checkErased() error {
	for _, p := range r.m.ColumnarParts() {
		if r.slotOf(uint64(p.TableID)) < 0 {
			return fmt.Errorf("the state names the file %x of the table %d, %s", p.Hash, p.TableID, r.gone(uint64(p.TableID)))
		}
		if p.Meta.GetOldestDeletedAtMicros() != 0 {
			return fmt.Errorf("after the rewrites the file %x holds deleted rows", p.Hash)
		}
	}
	if err := checkDisk(r.m, r.fs); err != nil {
		return err
	}
	if st := r.m.ColumnarStats(); st.DeletedDataParts != 0 {
		return fmt.Errorf("after the rewrites the stats count %d files with deleted rows", st.DeletedDataParts)
	}
	v, err := r.m.Views().View()
	if err != nil {
		return err
	}
	defer func() { _ = v.Close() }()
	for _, kind := range []keys.Kind{keys.ColumnarPart, keys.ColumnarWatermark, keys.ColumnarMark} {
		err := v.Scan(kind.Tag(), kind.End(), func(key, _ []byte) error {
			if _, id, ok := keyspace.GroupID(key); !ok || r.slotOf(id) < 0 {
				return fmt.Errorf("the state holds the %s key %x of the table %d, %s", kind.Name(), key, id, r.gone(id))
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	for _, t := range r.tables {
		if err := r.checkErasedTable(v, t); err != nil {
			return err
		}
	}
	return nil
}

// checkDisk checks that the disk fs of m, with no step and no View, holds
// the files of the state of m and no other, and that the stats count them
// and no pinned byte.
func checkDisk(m *statemachine.Machine, fs vfs.FS) error {
	parts := m.ColumnarParts()
	var size uint64
	want := map[string]bool{}
	for _, p := range parts {
		size += p.Meta.GetSizeBytes()
		want[fmt.Sprintf("%x.cpart", p.Hash)] = true
	}
	names, err := fs.List(path.Join("state", "columnar"))
	if err != nil {
		return err
	}
	for _, name := range names {
		if !want[name] {
			return fmt.Errorf("the disk holds the file %s, which the state does not name", name)
		}
	}
	if len(names) != len(want) {
		return fmt.Errorf("the disk holds %d files, and the state names %d", len(names), len(want))
	}
	st := m.ColumnarStats()
	if st.PinnedBytes != 0 || st.SizeBytes != int64(size) || st.Parts != len(parts) {
		return fmt.Errorf("the stats are %+v, want %d bytes of %d files, none pinned", st, size, len(parts))
	}
	return nil
}

// gone describes the table id, which the model does not have, for a
// message.
func (r *smRun) gone(id uint64) string {
	if slices.Contains(r.dropped, id) {
		return "which a drop deleted"
	}
	return "which the model never had"
}

// checkErasedTable checks the watermarks, the marks, and the rows of the
// files of t in v for checkErased.
func (r *smRun) checkErasedTable(v *statemachine.View, t *smTable) error {
	state := newSMState(v, t)
	for _, tn := range t.tenants() {
		wm, marks, err := state.get(tn)
		if err != nil {
			return err
		}
		if wm.GetPurgedUpToRowId() != 0 {
			return fmt.Errorf("after the rewrites the tenant %q of the table %d has the watermark %v", tn, t.id, wm)
		}
		written := map[uint64]bool{}
		for _, id := range t.written[tn] {
			written[id] = true
		}
		for lo, hi := range marks.Ranges() {
			for id := lo; id != hi; id++ {
				if id > wm.GetSealedRowId() || !written[id] {
					return fmt.Errorf("the tenant %q of the table %d marks the Row ID %d, which no insert wrote since the last purge or truncate of the tenant at the watermark %v or below it", tn, t.id, id, wm)
				}
			}
		}
	}
	rows, err := readFileRows(v, t, []columnar.Column{})
	if err != nil {
		return err
	}
	for _, row := range rows {
		if id, ok := t.written[row.tenant][row.pk]; !ok || id != row.rowID {
			return fmt.Errorf("a file of the table %d holds the row %d %q of the tenant %q, which no insert wrote since the last purge or truncate of the tenant", t.id, row.rowID, row.pk, row.tenant)
		}
		_, marks, err := state.get(row.tenant)
		if err != nil {
			return err
		}
		if marks.Contains(row.rowID) {
			continue
		}
		if m, ok := t.rows[row.tenant][row.pk]; !ok || m.rowID != row.rowID {
			return fmt.Errorf("a file of the table %d holds the row %d %q of the tenant %q, which the state deleted, with no mark", t.id, row.rowID, row.pk, row.tenant)
		}
	}
	return nil
}

// smState reads the watermark and the marks of each tenant of a table in a
// View, once.
type smState struct {
	v     *statemachine.View
	t     *smTable
	wms   map[string]*internalv1.ColumnarWatermark
	marks map[string]*bitmap.RoaringBitmap
}

func newSMState(v *statemachine.View, t *smTable) *smState {
	return &smState{v: v, t: t, wms: map[string]*internalv1.ColumnarWatermark{}, marks: map[string]*bitmap.RoaringBitmap{}}
}

func (s *smState) get(tn string) (*internalv1.ColumnarWatermark, *bitmap.RoaringBitmap, error) {
	if s.wms[tn] == nil {
		wm, err := s.v.ColumnarWatermark(ids.ObjectID(s.t.id), s.t.tenant(tn))
		if err != nil {
			return nil, nil, err
		}
		marks, err := s.v.ColumnarMarks(ids.ObjectID(s.t.id), s.t.tenant(tn))
		if err != nil {
			return nil, nil, err
		}
		s.wms[tn], s.marks[tn] = wm, marks
	}
	return s.wms[tn], s.marks[tn], nil
}

// smOut is a row that a reader reads: its tenant, Row ID, primary key, and
// the values of the columns of the read.
type smOut struct {
	tenant string
	rowID  uint64
	pk     string
	vals   []columnar.Value
	// oversized marks the values that a file does not hold.
	oversized []bool
	invalid   []bool
}

// String returns the row for a message.
func (o smOut) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "{%q %d %q", o.tenant, o.rowID, o.pk)
	for _, v := range o.vals {
		switch {
		case v.Null:
			b.WriteString(" NULL")
		case v.String != nil:
			fmt.Fprintf(&b, " %.12q(%d)", v.String, len(v.String))
		default:
			fmt.Fprintf(&b, " %d/%g", v.Int64, v.Float64)
		}
	}
	return b.String() + "}"
}

func compareOut(a, b smOut) int {
	if c := cmp.Compare(a.tenant, b.tenant); c != 0 {
		return c
	}
	return cmp.Compare(a.rowID, b.rowID)
}

// smQuery is a read of a table: the columns cols, the rows of one tenant in
// a range of Row IDs when tenant is set, and the rows whose first column is
// in a range when zone is true, which skips the Row Groups whose ZoneMap
// holds no such value.
type smQuery struct {
	// all holds the rows of the Table / State layer of the table, which
	// the reads of a View share.
	all     *[]smKV
	cols    []columnar.Column
	tenant  *string
	lo, hi  uint64
	zone    bool
	zlo     int64
	zhi     int64
	skipped int
}

func (q *smQuery) keeps(row smOut, first columnar.Value) bool {
	if q.tenant != nil && (row.tenant != *q.tenant || row.rowID < q.lo || row.rowID > q.hi) {
		return false
	}
	return !q.zone || !first.Null && q.zlo <= first.Int64 && first.Int64 <= q.zhi
}

// readFileRows returns the rows of the files of t in v, with the columns
// cols as the files hold them.
func readFileRows(v *statemachine.View, t *smTable, cols []columnar.Column) ([]smOut, error) {
	q := &smQuery{all: new([]smKV), cols: cols}
	return q.files(v, t)
}

// files reads the rows of the files of t in v for q, with no filter of the
// marks and the watermarks.
func (q *smQuery) files(v *statemachine.View, t *smTable) ([]smOut, error) {
	colIDs := make([]ids.ColumnID, len(q.cols))
	for i, c := range q.cols {
		colIDs[i] = ids.ColumnID(c.ID)
	}
	if q.zone {
		colIDs = append(colIDs, 1)
	}
	var out []smOut
	var b colpart.ColBatch
	zlo, zhi := colpart.Int64Bound(q.zlo), colpart.Int64Bound(q.zhi)
	for _, p := range v.TableProjection(ids.ObjectID(t.id)).Parts() {
		for rg := range p.RowGroups() {
			if q.zone {
				if z, ok := p.ZoneMap(rg, 1); ok && (!z.MinMax.IsSome() || bytes.Compare(zoneOf(z).Max, zlo) < 0 || bytes.Compare(zhi, zoneOf(z).Min) < 0) {
					q.skipped++
					continue
				}
			}
			rr, err := p.RowGroup(rg)
			if err != nil {
				return nil, err
			}
			for _, span := range p.Tenants(rg) {
				tn, err := t.tenantOfEnc(span.EncTenant)
				if err != nil {
					return nil, err
				}
				if q.tenant != nil && (tn != *q.tenant || span.MaxRowID < ids.RowID(q.lo) || ids.RowID(q.hi) < span.MinRowID) {
					continue
				}
				end := int(span.StartRow + span.RowCount)
				for start := int(span.StartRow); start < end; start += colpart.MaxBatchRows {
					n := min(colpart.MaxBatchRows, end-start)
					if err := rr.Read(&b, start, n, colIDs, colpart.SysAll); err != nil {
						return nil, err
					}
					for i := range n {
						row := smOut{tenant: tn, rowID: b.RowIDs[i], pk: string(b.PKs.At(i))}
						for _, id := range colIDs {
							vec := vecByID(&b, id)
							row.vals = append(row.vals, vecValue(vec, i))
							row.oversized = append(row.oversized, vec.Kind != colpart.KindInvalid && vec.Oversized.Test(i))
							row.invalid = append(row.invalid, vec.Kind == colpart.KindInvalid)
						}
						out = append(out, row)
					}
				}
			}
		}
	}
	return out, nil
}

func vecByID(b *colpart.ColBatch, id ids.ColumnID) *colpart.Vec {
	for _, v := range b.Cols {
		if v.ID == id {
			return v
		}
	}
	return &colpart.Vec{ID: id}
}

// vecValue returns the value of the row i of v.
func vecValue(v *colpart.Vec, i int) columnar.Value {
	if v.Kind == colpart.KindInvalid {
		return columnar.Value{}
	}
	if v.Nulls.Test(i) {
		return columnar.Value{Null: true}
	}
	if v.Kind == colpart.KindInt64 {
		return columnar.Value{Int64: v.Int64s[i]}
	}
	if v.Kind == colpart.KindString {
		return columnar.Value{String: slices.Clone(v.Strings.At(i))}
	}
	return columnar.Value{Float64: v.Float64s[i]}
}

// read reads q from v as a reader of the projection does: the rows of the
// files with no mark and above purged_up_to_row_id, with the oversized
// values and the values of the columns that a file does not hold from the
// Table / State layer and the defaults, and the rows of the Table / State
// layer above sealed_row_id or with a mark.
func (q *smQuery) read(v *statemachine.View, t *smTable) ([]smOut, error) {
	state := newSMState(v, t)
	files, err := q.files(v, t)
	if err != nil {
		return nil, err
	}
	var out []smOut
	for _, row := range files {
		wm, marks, err := state.get(row.tenant)
		if err != nil {
			return nil, err
		}
		if row.rowID <= wm.GetPurgedUpToRowId() || marks.Contains(row.rowID) {
			continue
		}
		var kvVals map[uint64]columnar.Value
		got := smOut{tenant: row.tenant, rowID: row.rowID, pk: row.pk}
		for j := range row.vals {
			c := columnar.Column{ID: 1}
			if j < len(q.cols) {
				c = q.cols[j]
			}
			val := row.vals[j]
			switch {
			case row.oversized[j]:
				if kvVals == nil {
					id, vals, _, found, err := readRow(v, t, row.tenant, []byte(row.pk))
					if err != nil || !found || id != row.rowID {
						return nil, fmt.Errorf("the oversized value of the row %d of the tenant %q is not in the state: %w", row.rowID, row.tenant, err)
					}
					kvVals = vals
				}
				val = t.valueOf(kvVals, c)
			case row.invalid[j]:
				val = t.defaults[c.ID]
			}
			got.vals = append(got.vals, val)
		}
		out = append(out, got)
	}
	err = q.kvRows(v, t, func(tn, pk string, rowID uint64, vals map[uint64]columnar.Value) error {
		wm, marks, err := state.get(tn)
		if err != nil {
			return err
		}
		if rowID <= wm.GetSealedRowId() && !marks.Contains(rowID) {
			return nil
		}
		row := smOut{tenant: tn, rowID: rowID, pk: pk}
		for _, c := range q.cols {
			row.vals = append(row.vals, t.valueOf(vals, c))
		}
		if q.zone {
			row.vals = append(row.vals, t.valueOf(vals, columnar.Column{ID: 1}))
		}
		out = append(out, row)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return q.filter(out), nil
}

// smKV is a row of the Table / State layer.
type smKV struct {
	tn, pk string
	rowID  uint64
	vals   map[uint64]columnar.Value
}

// kvRows calls fn with each row of t in v that q can keep: the rows of the
// range of Row IDs of a tenant by the Row ID map, or every row.
func (q *smQuery) kvRows(v *statemachine.View, t *smTable, fn func(tn, pk string, rowID uint64, vals map[uint64]columnar.Value) error) error {
	if q.tenant != nil {
		tn := *q.tenant
		lower, err := tablekey.RowIdMapKey(ids.ObjectID(t.id), t.tenant(tn), ids.RowID(q.lo))
		if err != nil {
			return err
		}
		upper, err := tablekey.RowIdMapKey(ids.ObjectID(t.id), t.tenant(tn), ids.RowID(q.hi+1))
		if err != nil {
			return err
		}
		return v.Scan(lower, upper, func(key, pk []byte) error {
			_, _, rowID, err := tablekey.DecodeRowIdMapKey(key, ids.TenantTypeID(t.typeID))
			if err != nil {
				return err
			}
			id, vals, _, found, err := readRow(v, t, tn, pk)
			if err != nil || !found || ids.RowID(id) != rowID {
				return fmt.Errorf("the Row ID %d of the primary key %q has the row %d (found %v): %w", rowID, pk, id, found, err)
			}
			return fn(tn, string(pk), uint64(rowID), vals)
		})
	}
	if *q.all == nil {
		*q.all = []smKV{}
		span := tablekey.TableRowGroupSpan(ids.ObjectID(t.id))
		err := v.Scan(span.Start, span.End, func(key, value []byte) error {
			_, ks, rest, err := tablekey.DecodeTableRowPrefix(key, ids.TenantTypeID(t.typeID))
			if err != nil {
				return err
			}
			tn, _ := ks.ID()
			rowID, vals, err := decodeRow(value)
			if err != nil {
				return err
			}
			*q.all = append(*q.all, smKV{tn: tn, pk: string(rest), rowID: rowID, vals: vals})
			return nil
		})
		if err != nil {
			return err
		}
	}
	for _, row := range *q.all {
		if err := fn(row.tn, row.pk, row.rowID, row.vals); err != nil {
			return err
		}
	}
	return nil
}

// filter keeps the rows of q, drops the column of the zone filter, and
// sorts the rows.
func (q *smQuery) filter(rows []smOut) []smOut {
	out := rows[:0]
	for _, row := range rows {
		var first columnar.Value
		if q.zone {
			first = row.vals[len(row.vals)-1]
			row.vals = row.vals[:len(row.vals)-1]
		}
		if q.keeps(row, first) {
			out = append(out, row)
		}
	}
	slices.SortFunc(out, compareOut)
	return out
}

// want returns the rows of the model t for q.
func (q *smQuery) want(t *smTable) []smOut {
	var out []smOut
	for tn, rows := range t.rows {
		for pk, row := range rows {
			o := smOut{tenant: tn, rowID: row.rowID, pk: pk}
			for _, c := range q.cols {
				o.vals = append(o.vals, t.valueOf(row.vals, c))
			}
			if q.zone {
				o.vals = append(o.vals, t.valueOf(row.vals, columnar.Column{ID: 1}))
			}
			out = append(out, o)
		}
	}
	return q.filter(out)
}

func sameOut(a, b smOut) bool {
	if a.tenant != b.tenant || a.rowID != b.rowID || a.pk != b.pk || len(a.vals) != len(b.vals) {
		return false
	}
	for i, x := range a.vals {
		y := b.vals[i]
		if x.Null != y.Null || !x.Null && (x.Int64 != y.Int64 || !bytes.Equal(x.String, y.String) || math.Float64bits(x.Float64) != math.Float64bits(y.Float64)) {
			return false
		}
	}
	return true
}

// checkView compares the reads of each table of the model tables in v with
// the model: of all the columns, of some of them, of a range of Row IDs of
// a tenant, and of a range of values of the first column.
func (r *smRun) checkView(what string, v *statemachine.View, tables []*smTable) error {
	for _, t := range tables {
		h := uint64(r.step)*0x9e3779b97f4a7c15 ^ t.id
		var some []columnar.Column
		for j := int(h % 2); j < len(t.schema); j += 2 {
			some = append(some, t.schema[j])
		}
		slices.Reverse(some)
		tn := t.tenants()[h%uint64(len(t.tenants()))]
		mid := t.counter[tn] / 2
		all := new([]smKV)
		queries := []*smQuery{
			{all: all, cols: t.schema},
			{all: all, cols: some},
			{all: all, cols: t.schema, tenant: &tn, lo: mid - min(mid, h%5), hi: mid + h%7},
			{all: all, cols: some, zone: true, zlo: int64(h%32) - 16, zhi: int64(h%32) - 16 + int64(h>>8%24)},
		}
		for i, q := range queries {
			got, err := q.read(v, t)
			if err != nil {
				return fmt.Errorf("%s: a read %d of the table %d: %w", what, i, t.id, err)
			}
			want := q.want(t)
			if !slices.EqualFunc(got, want, sameOut) {
				return fmt.Errorf("%s: the read %d of the table %d reads %d rows %v, want %d rows %v", what, i, t.id, len(got), diffHead(got, want), len(want), diffHead(want, got))
			}
			if q.skipped > 0 {
				r.cov.pruned++
			}
			if q.tenant != nil {
				r.cov.rangeReads++
			}
		}
	}
	return nil
}

// diffHead returns the rows of a from the first one that b does not have,
// for a message.
func diffHead(a, b []smOut) []smOut {
	i := 0
	for i < len(a) && i < len(b) && sameOut(a[i], b[i]) {
		i++
	}
	return a[i:min(len(a), i+3)]
}

// checkHeld compares the reads and the Digest of a held View with the
// model and the Digest of the replica at its LSN, and checks that the disk
// fs holds each file of the View.
func (r *smRun) checkHeld(h *smHeld, fs vfs.FS) error {
	if err := r.checkView(fmt.Sprintf("a View at LSN %d", h.v.LSN()), h.v, h.tables); err != nil {
		return err
	}
	if err := filesOnDisk(fs, h.v, h.tables); err != nil {
		return err
	}
	d, err := h.v.Digest()
	if err != nil {
		return err
	}
	if d != h.digest {
		return fmt.Errorf("a View at LSN %d has the Digest %v, and the replica had %v", h.v.LSN(), d, h.digest)
	}
	return nil
}

// filesOnDisk checks that the disk fs holds each file of the tables in v:
// a View holds its files until it closes, also when a later entry retired
// them and is durable.
func filesOnDisk(fs vfs.FS, v *statemachine.View, tables []*smTable) error {
	for _, t := range tables {
		for _, p := range v.TableProjection(ids.ObjectID(t.id)).Parts() {
			if _, err := fs.Stat(path.Join("state", "columnar", fmt.Sprintf("%x.cpart", p.Hash()))); err != nil {
				return fmt.Errorf("a View at LSN %d holds the file %x of the table %d, which is not on the disk: %w", v.LSN(), p.Hash(), t.id, err)
			}
		}
	}
	return nil
}

// check compares a new View, the held Views, and the Digest with the
// model and the replica.
func (r *smRun) check() error {
	v, err := r.m.Views().View()
	if err != nil {
		return err
	}
	err = r.checkView("the last View", v, r.tables)
	if err == nil {
		err = r.checkCounts(v)
	}
	err = errors.Join(err, v.Close())
	if err != nil {
		return err
	}
	for _, h := range r.held {
		if err := r.checkHeld(h, r.fs); err != nil {
			return err
		}
	}
	for _, ti := range slices.Sorted(maps.Keys(r.steps)) {
		s := r.steps[ti]
		if err := filesOnDisk(r.fs, s.view, []*smTable{&s.table}); err != nil {
			return fmt.Errorf("the View of a step: %w", err)
		}
	}
	got, err := r.m.Digest()
	if err != nil {
		return err
	}
	want, err := r.replica.Digest()
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("the Digest is %v, and the replica that never seals has %v", got, want)
	}
	return nil
}

// projectionModelSeeds is the number of seeds of TestProjectionModel.
const projectionModelSeeds = 32

// TestProjectionModel runs the model test of the projection from many
// seeds. A failing run shrinks to a small one, and the message gives its
// bytes for a seed of FuzzProjectionModel. The seeds must reach each kind of
// step, so that a pass means something.
func TestProjectionModel(t *testing.T) {
	var total smCoverage
	for seed := range uint64(projectionModelSeeds) {
		src := choice.FromSeed(seed)
		res, err := runProjectionModel(t, src, smMaxSteps, smNoFault)
		if err != nil {
			shrunk := choice.Shrink(src.Encode(), 2000, func(s *choice.Source) bool {
				_, err := runProjectionModel(t, s, smMaxSteps, smNoFault)
				return err != nil
			})
			_, small := runProjectionModel(t, choice.FromBytes(shrunk.Input), smMaxSteps, smNoFault)
			t.Fatalf("seed %d: %v\nit shrinks in %d runs to the input %x, which fails with: %v", seed, err, shrunk.Runs, shrunk.Input, small)
		}
		total.add(res.cov)
	}
	t.Logf("coverage: %+v", total)
	for name, n := range map[string]int{
		"insert": total.puts, "update": total.updates, "delete": total.deletes, "late insert": total.lateInserts,
		"late insert of a sealed Row ID": total.lateSealed, "write during a step": total.midStepWrites,
		"installed seal": total.seals, "installed rewrite": total.rewrites, "aborted step": total.aborts,
		"stale install": total.staleInstalls, "seal of a purged tenant": total.purgedBuilds, "rewrite that absorbed a late insert": total.absorbed,
		"purge": total.purges, "truncate": total.truncates, "truncate of a tenant": total.tenantTruncates, "drop": total.drops,
		"change of a definition": total.evolves, "held View": total.holds, "released View": total.releases,
		"checkpoint": total.checkpoints, "open": total.reopens, "snapshot": total.snapshots, "failover": total.failovers,
		"install over a Machine with files": total.overInstalls,
		"quiesce":                           total.quiesces, "pruned Row Group": total.pruned, "range read": total.rangeReads,
		"oversized value": total.oversized, "build of many files": total.multiFile,
	} {
		if n == 0 {
			t.Errorf("no seed reached a %s", name)
		}
	}
}

func (c *smCoverage) add(o smCoverage) {
	c.puts += o.puts
	c.updates += o.updates
	c.deletes += o.deletes
	c.lateInserts += o.lateInserts
	c.lateSealed += o.lateSealed
	c.midStepWrites += o.midStepWrites
	c.seals += o.seals
	c.rewrites += o.rewrites
	c.aborts += o.aborts
	c.staleInstalls += o.staleInstalls
	c.purgedBuilds += o.purgedBuilds
	c.absorbed += o.absorbed
	c.purges += o.purges
	c.truncates += o.truncates
	c.tenantTruncates += o.tenantTruncates
	c.drops += o.drops
	c.evolves += o.evolves
	c.holds += o.holds
	c.releases += o.releases
	c.checkpoints += o.checkpoints
	c.reopens += o.reopens
	c.snapshots += o.snapshots
	c.failovers += o.failovers
	c.quiesces += o.quiesces
	c.overInstalls += o.overInstalls
	c.pruned += o.pruned
	c.rangeReads += o.rangeReads
	c.oversized += o.oversized
	c.multiFile += o.multiFile
}

// TestProjectionModelFindsAFault runs the model test with each fault on
// purpose: rewrites that copy the stale values of the marked rows and still
// clear their marks, a drop that keeps the files and the keys of the
// projection of the table, and purges and truncates that keep the erased
// rows in the files with marks. The model test must see the difference,
// and shrink it to a run of a few steps. Its runs are short, so that the
// shrinker runs fast.
func TestProjectionModelFindsAFault(t *testing.T) {
	for name, fault := range map[string]smFault{"stale rewrite": smFaultStaleRewrite, "drop keeps files": smFaultDropKeepsFiles, "erase keeps marked rows": smFaultEraseKeepsMarked} {
		t.Run(name, func(t *testing.T) {
			findsAFault(t, func(s *choice.Source) error {
				_, err := runProjectionModel(t, s, 50, fault)
				return err
			})
		})
	}
}

// findsAFault checks that run fails from some seed, and that the failure
// shrinks to a run that fails within its first steps.
func findsAFault(t *testing.T, run func(*choice.Source) error) {
	t.Helper()
	for seed := range uint64(4 * projectionModelSeeds) {
		src := choice.FromSeed(seed)
		if run(src) == nil {
			continue
		}
		res := choice.Shrink(src.Encode(), 400, func(s *choice.Source) bool { return run(s) != nil })
		err := run(choice.FromBytes(res.Input))
		var step int
		if err == nil {
			t.Fatalf("the shrunk input %x does not fail", res.Input)
		}
		_, serr := fmt.Sscanf(err.Error(), "step %d:", &step)
		if serr != nil {
			_, serr = fmt.Sscanf(err.Error(), "after step %d:", &step)
		}
		if serr != nil || step > 12 {
			t.Fatalf("seed %d shrinks in %d runs to the input %x, which fails after more than 12 steps: %v", seed, res.Runs, res.Input, err)
		}
		t.Logf("seed %d shrinks in %d runs to the input %x: %v", seed, res.Runs, res.Input, err)
		return
	}
	t.Fatal("no seed found the fault")
}

// TestProjectionModelRunsTheSameEachTime runs each of some seeds two times,
// and from the bytes of the first run: the runs must take the same steps
// and end at the same Digest, so that a failure replays from its input.
func TestProjectionModelRunsTheSameEachTime(t *testing.T) {
	for seed := range uint64(2) {
		src := choice.FromSeed(seed)
		first, err := runProjectionModel(t, src, smMaxSteps, smNoFault)
		if err != nil {
			t.Fatal(err)
		}
		for _, again := range []*choice.Source{choice.FromSeed(seed), choice.FromBytes(src.Encode())} {
			res, err := runProjectionModel(t, again, smMaxSteps, smNoFault)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(res.trace, first.trace) {
				t.Fatalf("seed %d runs the steps\n%s\nand then\n%s", seed, strings.Join(first.trace, "\n"), strings.Join(res.trace, "\n"))
			}
		}
	}
}

// smFuzzSteps is the most steps of a run of FuzzProjectionModel. The
// minimizer of the fuzzer runs each new input many times, so the runs are
// shorter than the runs of TestProjectionModel.
const smFuzzSteps = 40

// FuzzProjectionModel runs the model test of the projection with the
// choices of the fuzz input.
func FuzzProjectionModel(f *testing.F) {
	// Any bytes are a valid input. Random bytes make runs of many steps of
	// each kind, from which the fuzzer starts.
	for seed := range uint64(2) {
		r := rand.New(rand.NewPCG(seed, 0x636f6c))
		in := make([]byte, 240)
		for i := range in {
			in[i] = byte(r.Uint32())
		}
		f.Add(in)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if _, err := runProjectionModel(t, choice.FromBytes(data), smFuzzSteps, smNoFault); err != nil {
			t.Fatal(err)
		}
	})
}

// lateMarks returns the number of the marks of t in v, or in a new View
// when v is nil, that name a live row that a late insert wrote.
func (r *smRun) lateMarks(t *smTable, v *statemachine.View) uint64 {
	if v == nil {
		var err error
		if v, err = r.m.Views().View(); err != nil {
			return 0
		}
		defer func() { _ = v.Close() }()
	}
	var n uint64
	for _, tn := range t.tenants() {
		marks, err := v.ColumnarMarks(ids.ObjectID(t.id), t.tenant(tn))
		if err != nil {
			return 0
		}
		for pk, row := range t.rows[tn] {
			if strings.HasPrefix(pk, "q") && marks.Contains(row.rowID) {
				n++
			}
		}
	}
	return n
}

// checkCounts checks the marked rows of each file in the state of v, the
// state of the Machine: the marks of each tenant whose Row ID the claim of
// the file holds. The claim of a file for a tenant is the Row IDs after the
// highest Row ID of the tenant in the file before it, up to its own highest
// Row ID of the tenant, and for the last file up to the watermark.
func (r *smRun) checkCounts(v *statemachine.View) error {
	metas := map[[32]byte]uint64{}
	for _, p := range r.m.ColumnarParts() {
		metas[p.Hash] = p.Meta.GetMarkedRows()
	}
	for _, t := range r.tables {
		type span struct {
			hash     [32]byte
			min, max uint64
		}
		spans := map[string][]span{}
		want := map[[32]byte]uint64{}
		for _, p := range v.TableProjection(ids.ObjectID(t.id)).Parts() {
			want[p.Hash()] = 0
			byEnc := map[string]span{}
			for rg := range p.RowGroups() {
				for _, ts := range p.Tenants(rg) {
					sp, ok := byEnc[string(ts.EncTenant)]
					if !ok {
						sp = span{hash: p.Hash(), min: uint64(ts.MinRowID), max: uint64(ts.MaxRowID)}
					}
					sp.min, sp.max = min(sp.min, uint64(ts.MinRowID)), max(sp.max, uint64(ts.MaxRowID))
					byEnc[string(ts.EncTenant)] = sp
				}
			}
			for enc, sp := range byEnc {
				spans[enc] = append(spans[enc], sp)
			}
		}
		for _, tn := range t.tenants() {
			enc, err := t.encTenant(tn)
			if err != nil {
				return err
			}
			ss := spans[enc]
			slices.SortFunc(ss, func(a, b span) int { return cmp.Compare(a.min, b.min) })
			wm, err := v.ColumnarWatermark(ids.ObjectID(t.id), t.tenant(tn))
			if err != nil {
				return err
			}
			marks, err := v.ColumnarMarks(ids.ObjectID(t.id), t.tenant(tn))
			if err != nil {
				return err
			}
			for rowID := range marks.All() {
				if rowID > wm.GetSealedRowId() {
					return fmt.Errorf("the mark of the Row ID %d of %d/%q is above the watermark %d", rowID, t.id, tn, wm.GetSealedRowId())
				}
				if len(ss) == 0 || rowID > max(wm.GetSealedRowId(), ss[len(ss)-1].max) {
					continue
				}
				i := slices.IndexFunc(ss, func(sp span) bool { return rowID <= sp.max })
				if i < 0 {
					i = len(ss) - 1
				}
				want[ss[i].hash]++
			}
		}
		for h, n := range want {
			if metas[h] != n {
				return fmt.Errorf("the file %x of the table %d counts %d marked rows, and its claims hold %d marks", h[:4], t.id, metas[h], n)
			}
		}
	}
	return nil
}

// zoneOf returns the Min and the Max of z.
func zoneOf(z colpart.ZoneMap) colpart.ZoneRange {
	r, _ := z.MinMax.Get()
	return r
}
