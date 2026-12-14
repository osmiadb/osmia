package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The steps of the Columnar Store run as one task of the executor, which
// goes over the Data Shards of the node. So the node builds at most one
// .cpart file at a time. Each step takes the turn of the KV Pool, as a step
// of the storage engine that is not urgent does, so a step waits for the
// pace of the bytes of the steps before it, and the flushes and the merges
// of level 0 of the KV Stores go before it. On a shard, a step does one of
// these, in this order:
//
//   - A rewrite of a .cpart file that holds rows that a purge or a truncate
//     deleted, or whose marked rows are a fifth of its rows or more, or
//     whose oldest mark is older than markRewriteAge. A rewrite runs also
//     while the disk is full: it is the physical removal of deleted data.
//   - A seal of a table that is not SHARED, when the unsealed live rows of
//     the table on the shard are sealRows or more, and the disk has the
//     room of sealRoomBytes.
//
// A step that finds no work on a shard moves to the next shard. The apply of
// an entry to a Data Shard wakes the task, and a pass over the shards starts
// at most once in columnarPassInterval (smallPassInterval with the small
// thresholds of the test-only build), unless the pass before it did work.
// After a pass with no work, the task waits for the next wake, or for the
// time at which the oldest mark of a file becomes due.

// markRewriteAge is the age of the oldest mark of a row of a .cpart file at
// which a rewrite removes the stale copies, well within the time for which
// deleted data stays.
const markRewriteAge = 72 * time.Hour

// sealRoomBytes is the free space below which a seal does not run: the
// working space of the steps of the stores, the largest transaction, and a
// margin for the writes that go on while the disk is full.
const sealRoomBytes = 64<<20 + 256<<20 + columnar.DefaultTargetFileBytes

// columnarPassInterval is the time between two passes with no work, and
// smallPassInterval that time with the small thresholds, with which a test
// that runs for seconds sees the steps.
const (
	columnarPassInterval = 10 * time.Second
	smallPassInterval    = 100 * time.Millisecond
)

// columnarChunkRows is the number of rows that a seal reads from a View at a
// time.
const columnarChunkRows = 1024

// The defects of the steps of the Columnar Store.
const (
	// defectSealDropsARow leaves the first row of each tenant out of a
	// seal.
	defectSealDropsARow = "cpart_seal_drops_a_row"
	// defectNonDeterministicBytes writes the count of the seals of the
	// process as the size of each row.
	defectNonDeterministicBytes = "cpart_non_deterministic_bytes"
	// defectReadSkipsChecksums retires a file whose read failed its
	// checksum, and does not stop the process.
	defectReadSkipsChecksums = "cpart_read_skips_checksums"
)

// sealCount counts the seals of the process, for the defect
// cpart_non_deterministic_bytes.
var sealCount atomic.Uint32

// columnarSteps is the task of the steps of the Columnar Store.
type columnarSteps struct {
	task *background.Task
	turn *kv.Turn
	// armed is true when a wake of an apply is pending or a pass runs, so
	// that the next applies do not wake the task again.
	armed atomic.Bool
	// Only the steps use the fields below. shard is the index of the Data
	// Shard of the next step, inPass is true during a pass, busy is true
	// when a step of the pass did work, lastPass is the end of the last
	// pass, and due the earliest time at which a mark of a file becomes due,
	// or the zero time.
	shard    int
	inPass   bool
	busy     bool
	lastPass time.Time
	due      time.Time
	// sealBytes and rewriteBytes count the bytes of the files that the
	// steps wrote.
	sealBytes, rewriteBytes atomic.Uint64
	// sealRows is the number of unsealed live rows of a table on a shard
	// from which a seal copies them: one Row Group.
	sealRows int64
	// passInterval is the time between two passes with no work.
	passInterval time.Duration
}

// startColumnar registers the task of the steps of the Columnar Store.
func (n *Node) startColumnar() {
	c := &n.columnar
	c.sealRows = testport.Threshold(colpart.RowGroupRows, 64)
	c.passInterval = time.Duration(testport.Threshold(int64(columnarPassInterval), int64(smallPassInterval)))
	c.turn = n.pool.Turn(func() {
		if t := c.task; t != nil {
			t.Wake()
		}
	})
	c.task = n.o.Executor.Register("columnar steps", background.Maintenance, n.columnarStep, n.stopOnFailure)
}

// columnarApplied wakes the task of the steps after the apply of an entry to
// a Data Shard, unless a wake is pending.
func (n *Node) columnarApplied() {
	c := &n.columnar
	if c.task != nil && c.armed.CompareAndSwap(false, true) {
		c.task.Wake()
	}
}

// closeColumnar closes the task of the steps of the Columnar Store.
func (n *Node) closeColumnar() error {
	c := &n.columnar
	if c.task == nil {
		return nil
	}
	err := closeTask("columnar steps", c.task)
	c.turn.Leave()
	return err
}

// columnarStep is the step of the task: one step on the shard of the pass.
func (n *Node) columnarStep(ctx context.Context) (background.Next, error) {
	c := &n.columnar
	if !c.inPass {
		if next := c.lastPass.Add(c.passInterval); !c.lastPass.IsZero() && n.o.Clock.Now().Before(next) {
			return background.Next{At: next}, nil
		}
		c.inPass, c.due = true, time.Time{}
		c.armed.Store(false)
	}
	ok, rest := c.turn.Claim(n.o.Executor.Elapsed())
	if !ok {
		return background.Next{After: rest}, nil
	}
	sh := n.dataShards[c.shard]
	written, did, err := n.columnarWork(ctx, sh)
	c.turn.Done(n.o.Executor.Elapsed(), written)
	if err != nil {
		return background.Next{}, err
	}
	if did {
		c.busy = true
		return background.Next{More: true}, nil
	}
	c.shard++
	if c.shard < len(n.dataShards) {
		return background.Next{More: true}, nil
	}
	c.shard, c.inPass = 0, false
	if c.busy {
		c.busy = false
		return background.Next{More: true}, nil
	}
	c.lastPass = n.o.Clock.Now()
	if c.armed.Swap(false) {
		// An apply during the pass found the task awake, and did not
		// wake it: the next pass sees its writes.
		c.armed.Store(true)
		return background.Next{At: c.lastPass.Add(c.passInterval)}, nil
	}
	switch {
	case c.due.IsZero():
		return background.Next{}, nil
	case c.due.After(c.lastPass):
		return background.Next{At: c.due}, nil
	}
	// A mark became due during the pass, after the step that read it.
	return background.Next{More: true}, nil
}

// columnarWork runs one step of the Columnar Store on the shard sh, when it
// has work, and returns the bytes that it wrote. A step that a change of the
// table made stale does nothing, and the next pass tries again.
func (n *Node) columnarWork(ctx context.Context, sh *shardUnit) (written uint64, did bool, err error) {
	if ctx.Err() != nil {
		return 0, false, ctx.Err()
	}
	m := sh.machine
	parts := m.ColumnarParts()
	for _, p := range parts {
		if p.OldestMarkMicros > 0 {
			due := time.UnixMicro(p.OldestMarkMicros).Add(markRewriteAge)
			if n.columnar.due.IsZero() || due.Before(n.columnar.due) {
				n.columnar.due = due
			}
		}
	}
	if p, ok := rewriteCandidate(parts, n.o.Clock.Now()); ok {
		written, err = n.rewrite(m, p.TableID, p.Hash)
		n.columnar.rewriteBytes.Add(written)
		return written, true, ignoreStale(err)
	}
	full, err := n.diskFull(sh)
	if err != nil || full {
		return 0, false, err
	}
	written, did, err = n.sealNext(m)
	n.columnar.sealBytes.Add(written)
	return written, did, ignoreStale(err)
}

// ignoreStale returns nil for an error of a step that a change of its table
// made stale, and err otherwise.
func ignoreStale(err error) error {
	if errors.Is(err, statemachine.ErrStepStale) {
		return nil
	}
	return err
}

// rewriteCandidate returns the first file of parts that needs a rewrite at
// the time now: one that holds deleted rows first, and then one with many
// marked rows or an old mark.
func rewriteCandidate(parts []statemachine.ColumnarPart, now time.Time) (statemachine.ColumnarPart, bool) {
	if i := slices.IndexFunc(parts, func(p statemachine.ColumnarPart) bool { return p.Meta.GetOldestDeletedAtMicros() > 0 }); i >= 0 {
		return parts[i], true
	}
	due := now.Add(-markRewriteAge).UnixMicro()
	i := slices.IndexFunc(parts, func(p statemachine.ColumnarPart) bool {
		marked := p.Meta.GetMarkedRows()
		return marked > 0 && (marked*5 >= p.Meta.GetRowCount() || p.OldestMarkMicros <= due)
	})
	if i < 0 {
		return statemachine.ColumnarPart{}, false
	}
	return parts[i], true
}

// diskFull reports whether the disk of the shard sh has less free space than
// a seal needs.
func (n *Node) diskFull(sh *shardUnit) (bool, error) {
	if n.o.InMemory {
		return false, nil
	}
	space, err := n.o.FS.Statfs(ShardDir(n.o.Dir, sh.id))
	if errors.Is(err, errors.ErrUnsupported) {
		return false, nil
	}
	if err != nil {
		return false, diskerr.Corrupted(fmt.Errorf("read the free space of the disk of shard %q: %w", sh.id, err))
	}
	return space.Avail < sealRoomBytes, nil
}

// projected returns the columns of def that the projection holds, in
// increasing order of their IDs, with the position of each in the row.
func projected(def *catalog.Table) ([]columnar.Column, []int) {
	type col struct {
		c   columnar.Column
		pos int
	}
	var cols []col
	for pos, c := range def.Columns {
		t := c.Type.ValueType()
		var k colpart.Kind
		switch t.Kind() {
		case types.Bool:
			k = colpart.KindBool
		case types.Int64, types.Timestamp, types.Date, types.Interval:
			k = colpart.KindInt64
		case types.Uint64:
			k = colpart.KindUint64
		case types.Float64:
			k = colpart.KindFloat64
		case types.Decimal:
			k = colpart.KindDecimal
		case types.UUID:
			k = colpart.KindBytes16
		case types.String:
			k = colpart.KindString
		case types.Bytes, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
			continue
		default:
			continue
		}
		cols = append(cols, col{c: columnar.Column{ID: uint64(c.ID), Kind: k, Scale: uint8(t.Scale())}, pos: pos})
	}
	slices.SortFunc(cols, func(a, b col) int { return int(a.c.ID) - int(b.c.ID) })
	out, pos := make([]columnar.Column, len(cols)), make([]int, len(cols))
	for i, c := range cols {
		out[i], pos[i] = c.c, c.pos
	}
	return out, pos
}

// fill sets the values of r for the columns cols from the values of a row.
func fill(r *columnar.Row, cols []columnar.Column, pos []int, row []types.Value) error {
	r.Values = slices.Grow(r.Values[:0], len(cols))[:len(cols)]
	for j, c := range cols {
		v := row[pos[j]]
		out := &r.Values[j]
		*out = columnar.Value{}
		if v.IsNull() {
			out.Null = true
			continue
		}
		switch v.Kind() {
		case types.Bool:
			out.Bool = v.AsBool()
		case types.Int64:
			out.Int64 = v.AsInt64()
		case types.Timestamp:
			out.Int64 = v.AsTimestamp().Micros()
		case types.Date:
			out.Int64 = int64(v.AsDate().Days())
		case types.Interval:
			out.Int64 = v.AsInterval().Micros()
		case types.Uint64:
			out.Uint64 = v.AsUint64()
		case types.Float64:
			out.Float64 = v.AsFloat64()
		case types.Decimal:
			hi, lo, ok := v.AsDecimal().Unscaled(int(c.Scale))
			if !ok {
				return fmt.Errorf("the DECIMAL value of the column %d does not fit its scale %d", c.ID, c.Scale)
			}
			out.Decimal = colpart.Decimal128{Hi: hi, Lo: lo}
		case types.UUID:
			out.Bytes16 = [16]byte(v.AsUUID())
		case types.String:
			out.String = []byte(v.AsString())
		case types.Bytes, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
			return fmt.Errorf("the column %d has a value of the kind %s, which the projection does not hold", c.ID, v.Kind())
		default:
			return fmt.Errorf("the column %d has a value of the kind %s, which the projection does not hold", c.ID, v.Kind())
		}
	}
	return nil
}

// sealTenant is a tenant of a table that a seal copies: its rows after
// from, up to to.
type sealTenant struct {
	tenant   keyspace.Tenant
	from, to uint64
}

// sealNext seals the first table of the shard of m that has enough unsealed
// live rows, and returns the bytes of its files.
func (n *Node) sealNext(m *statemachine.Machine) (uint64, bool, error) {
	v, basis, err := m.SealView()
	if err != nil {
		return 0, false, err
	}
	defs, err := tablesOf(v)
	var def *catalog.Table
	var tenants []sealTenant
	for _, d := range defs {
		if err != nil {
			break
		}
		if tenants, err = sealable(v, d, n.columnar.sealRows); err == nil && tenants != nil {
			def = d
			break
		}
	}
	err = errors.Join(err, v.Close())
	if err != nil || def == nil {
		return 0, false, err
	}
	targets := make([]statemachine.SealTarget, len(tenants))
	for i, tn := range tenants {
		targets[i] = statemachine.SealTarget{Tenant: tn.tenant, RowID: tn.to}
	}
	step, err := m.BeginSeal(basis, uint64(def.ID), def.TenantTypeID(), targets)
	if err != nil {
		return 0, false, err
	}
	parts, err := n.buildSeal(step, def, tenants)
	if err != nil {
		return 0, true, errors.Join(err, step.Abort(parts))
	}
	var written uint64
	for _, p := range parts {
		written += p.SizeBytes
	}
	return written, true, step.Install(parts, nil)
}

// tablesOf returns the tables of the catalog of v that are not SHARED, in
// increasing order of their IDs.
func tablesOf(v *statemachine.View) ([]*catalog.Table, error) {
	var out []*catalog.Table
	span := keyspace.DescriptorSpan()
	err := v.Scan(span.Start, span.End, func(key, value []byte) error {
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		d, err := catalog.DecodeDescriptor(id, value)
		if err != nil {
			return err
		}
		if t, ok := d.(*catalog.Table); ok && !t.Shared {
			out = append(out, t)
		}
		return nil
	})
	return out, err
}

// sealable returns the tenants of def whose rows a seal copies, in
// increasing order of the tenant part of their keys, or nil when the table
// has fewer unsealed live rows than threshold. A tenant whose purge left
// rows in a file waits for the rewrite of the file.
func sealable(v *statemachine.View, def *catalog.Table, threshold int64) ([]sealTenant, error) {
	id, typeID := uint64(def.ID), def.TenantTypeID()
	var tenants []sealTenant
	var upper uint64
	span := keyspace.RowIdCounterGroupSpan(id)
	err := v.Scan(span.Start, span.End, func(key, value []byte) error {
		_, tn, err := keyspace.DecodeRowIdCounterKey(key, typeID)
		if err != nil {
			return err
		}
		highest, err := access.DecodeRowIDCounter(value)
		if err != nil {
			return err
		}
		wm, err := v.ColumnarWatermark(id, tn)
		if err != nil {
			return err
		}
		if wm.GetPurgedUpToRowId() > 0 || highest <= wm.GetSealedRowId() {
			return nil
		}
		tenants = append(tenants, sealTenant{tenant: tn, from: wm.GetSealedRowId(), to: highest})
		upper += highest - wm.GetSealedRowId()
		return nil
	})
	if err != nil || upper < uint64(threshold) {
		return nil, err
	}
	var live int64
	for _, tn := range tenants {
		lower, err := keyspace.RowIdMapKey(id, tn.tenant, tn.from+1)
		if err != nil {
			return nil, err
		}
		end, err := keyspace.RowIdMapKey(id, tn.tenant, tn.to+1)
		if err != nil {
			return nil, err
		}
		err = v.Scan(lower, end, func([]byte, []byte) error {
			live++
			if live >= threshold {
				return errEnough
			}
			return nil
		})
		if errors.Is(err, errEnough) {
			return tenants, nil
		}
		if err != nil {
			return nil, err
		}
	}
	return nil, nil
}

// buildSeal writes the rows of the tenants of def from the View of step
// into new files.
func (n *Node) buildSeal(step *statemachine.ColumnarStep, def *catalog.Table, tenants []sealTenant) ([]columnar.PartInfo, error) {
	v := step.View()
	id := uint64(def.ID)
	cols, pos := projected(def)
	tbl := access.Prepare(catalog.TableRef{Def: def})
	type pending struct {
		rowID   uint64
		key     []byte
		enc     []byte
		pkStart int
	}
	var buf []pending
	ti, at := 0, uint64(0)
	if len(tenants) > 0 {
		at = tenants[0].from
	}
	dropNext := testport.Enabled && testport.Defect(defectSealDropsARow)
	seq := sealCount.Add(1)
	// load reads the next rows of the row ID map of the tenant ti after
	// the Row ID at.
	load := func() error {
		if len(buf) == 0 && step.Stale() {
			return statemachine.ErrStepStale
		}
		for len(buf) == 0 && ti < len(tenants) {
			tn := tenants[ti]
			prefix, err := keyspace.TableRowPrefix(id, tn.tenant)
			if err != nil {
				return err
			}
			lower, err := keyspace.RowIdMapKey(id, tn.tenant, at+1)
			if err != nil {
				return err
			}
			end, err := keyspace.RowIdMapKey(id, tn.tenant, tn.to+1)
			if err != nil {
				return err
			}
			err = v.Scan(lower, end, func(key, pk []byte) error {
				_, _, rowID, err := keyspace.DecodeRowIdMapKey(key, def.TenantTypeID())
				if err != nil {
					return err
				}
				at = rowID
				rowKey := append(slices.Clip(prefix), pk...)
				buf = append(buf, pending{rowID: rowID, key: rowKey, enc: prefix[len(keyspace.TableRowGroupSpan(id).Start):], pkStart: len(prefix)})
				if len(buf) >= columnarChunkRows {
					return errEnough
				}
				return nil
			})
			if err != nil && !errors.Is(err, errEnough) {
				return err
			}
			if !errors.Is(err, errEnough) {
				ti++
				if ti < len(tenants) {
					at = tenants[ti].from
				}
				dropNext = testport.Enabled && testport.Defect(defectSealDropsARow)
			}
		}
		return nil
	}
	next := func(r *columnar.Row) (bool, error) {
		for {
			if err := load(); err != nil {
				return false, err
			}
			if len(buf) == 0 {
				return false, nil
			}
			p := buf[0]
			buf = buf[1:]
			value, found, err := v.Get(p.key)
			if err != nil {
				return false, err
			}
			if !found {
				return false, fmt.Errorf("seal the table %d: the row ID map names the row %d, whose key %x has no row", id, p.rowID, p.key)
			}
			if dropNext {
				dropNext = false
				continue
			}
			row, _, err := tbl.DecodeRowWithID(p.key, value)
			if err != nil {
				return false, err
			}
			r.EncTenant, r.RowID, r.PK = p.enc, p.rowID, p.key[p.pkStart:]
			r.KVBytes = uint32(access.RowMemorySize(len(p.key)+len(value), row))
			if testport.Enabled && testport.Defect(defectNonDeterministicBytes) {
				r.KVBytes = seq
			}
			return true, fill(r, cols, pos, row)
		}
	}
	return step.Seal(cols, next)
}

// rewriteTenant is what a rewrite knows of a tenant of its file.
type rewriteTenant struct {
	prefix []byte
	purged uint64
	marks  *bitmap.RoaringBitmap
}

// rewrite rewrites the file hash of the table tableID on the shard of m,
// and returns the bytes of its new files.
func (n *Node) rewrite(m *statemachine.Machine, tableID uint64, hash [sha256.Size]byte) (uint64, error) {
	step, err := m.BeginRewrite(tableID, hash)
	if err != nil {
		return 0, err
	}
	v := step.View()
	value, found, err := v.Get(keyspace.DescriptorKey(tableID))
	if err == nil && !found {
		err = fmt.Errorf("rewrite a file of the table %d: the table has no descriptor", tableID)
	}
	var def *catalog.Table
	if err == nil {
		var d catalog.Descriptor
		if d, err = catalog.DecodeDescriptor(catalog.ObjectID(tableID), value); err == nil {
			var ok bool
			if def, ok = d.(*catalog.Table); !ok {
				err = fmt.Errorf("rewrite a file of the table %d: the descriptor is not of a table", tableID)
			}
		}
	}
	if err != nil {
		return 0, errors.Join(err, step.Abort(nil))
	}
	cols, pos := projected(def)
	tbl := access.Prepare(catalog.TableRef{Def: def})
	tenants := map[string]*rewriteTenant{}
	copied := map[string]*bitmap.RoaringBitmap{}
	tenantOf := func(enc []byte) (*rewriteTenant, error) {
		if t := tenants[string(enc)]; t != nil {
			return t, nil
		}
		prefix := append(slices.Clip(keyspace.TableRowGroupSpan(tableID).Start), enc...)
		_, tn, _, err := keyspace.DecodeTableRowPrefix(prefix, def.TenantTypeID())
		if err != nil {
			return nil, err
		}
		wm, err := v.ColumnarWatermark(tableID, tn)
		if err != nil {
			return nil, err
		}
		marks, err := v.ColumnarMarks(tableID, tn)
		if err != nil {
			return nil, err
		}
		t := &rewriteTenant{prefix: prefix, purged: wm.GetPurgedUpToRowId(), marks: marks}
		tenants[string(enc)] = t
		return t, nil
	}
	keep := func(r *columnar.Row, present []bool) (bool, error) {
		t, err := tenantOf(r.EncTenant)
		if err != nil {
			return false, err
		}
		if r.RowID <= t.purged {
			return false, nil
		}
		marked := t.marks.Contains(r.RowID)
		if marked {
			c := copied[string(r.EncTenant)]
			if c == nil {
				c = bitmap.NewRoaring()
				copied[string(r.EncTenant)] = c
			}
			c.Add(r.RowID)
		}
		if !marked && !slices.Contains(present, false) {
			return true, nil
		}
		key := append(slices.Clip(t.prefix), r.PK...)
		value, found, err := v.Get(key)
		if err != nil || !found {
			return false, err
		}
		row, rowID, err := tbl.DecodeRowWithID(key, value)
		if err != nil {
			return false, err
		}
		if rowID != r.RowID {
			return false, nil
		}
		r.KVBytes = uint32(access.RowMemorySize(len(key)+len(value), row))
		return true, fill(r, cols, pos, row)
	}
	parts, err := step.Rewrite(cols, keep)
	if err != nil && testport.Enabled && testport.Defect(defectReadSkipsChecksums) && errors.Is(err, diskerr.ErrDataCorrupted) {
		parts, err = nil, nil
	}
	if err != nil {
		return 0, errors.Join(err, step.Abort(parts))
	}
	var written uint64
	for _, p := range parts {
		written += p.SizeBytes
	}
	return written, step.Install(parts, copied)
}

// onColumnarCorrupt returns the function that the Columnar Stores of the
// node call with a read of corrupted data: it stops the process with stop.
func onColumnarCorrupt(stop func(error)) func(error) {
	return func(err error) {
		if testport.Enabled && testport.Defect(defectReadSkipsChecksums) {
			return
		}
		stop(err)
	}
}

// columnarMetrics returns the numbers of the metrics osmia_columnar_* of
// the node.
func (n *Node) columnarMetrics() (metrics.Columnar, error) {
	var out metrics.Columnar
	var oldest int64
	for _, sh := range n.shards {
		s := sh.machine.ColumnarStats()
		out.SizeBytes += s.SizeBytes
		out.Parts += s.Parts
		out.PinnedBytes += s.PinnedBytes
		out.DeletedDataParts += s.DeletedDataParts
		if at := s.DeletedDataOldestMicros; at > 0 && (oldest == 0 || at < oldest) {
			oldest = at
		}
	}
	out.CacheBytes = n.colCache.Bytes()
	out.SealBytes, out.RewriteBytes = n.columnar.sealBytes.Load(), n.columnar.rewriteBytes.Load()
	if oldest > 0 {
		out.DeletedDataOldestAge = max(n.o.Clock.Now().Sub(time.UnixMicro(oldest)), 0)
	}
	return out, nil
}
