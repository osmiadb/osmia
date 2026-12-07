//go:build osmiatest

package columnar

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

const (
	colKVDir    = "kv"
	colPartsDir = "cols"
)

// errColMismatch is wrapped by every model mismatch in the columnar crash and
// scan oracle tests.
var errColMismatch = errors.New("columnar model mismatch")

func colMismatch(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errColMismatch, fmt.Sprintf(format, args...))
}

// colEntry is one logged entry of mutations in a model run, kept so that
// recovery can replay the entries after colFlushed up to kvLSN.
type colEntry struct {
	lsn  uint64
	at   time.Time
	muts []logentry.Mutation
}

// encodeColApplied encodes (kvLSN, colFlushed) as the 16-byte applied record
// of the KV Store.
func encodeColApplied(kvLSN, colFlushed uint64) []byte {
	var b [16]byte
	binary.BigEndian.PutUint64(b[0:8], kvLSN)
	binary.BigEndian.PutUint64(b[8:16], colFlushed)
	return b[:]
}

// decodeColApplied decodes the 16-byte applied record of the KV Store. An
// empty record represents (0, 0).
func decodeColApplied(b []byte) (kvLSN, colFlushed uint64, err error) {
	if len(b) == 0 {
		return 0, 0, nil
	}
	if len(b) != 16 {
		return 0, 0, colMismatch("applied record has %d bytes, want 0 or 16", len(b))
	}
	return binary.BigEndian.Uint64(b[0:8]), binary.BigEndian.Uint64(b[8:16]), nil
}

// colHarness pairs a real kv.EngineStore with a columnar.Store on a vfs.FS,
// wiring BeforeFlush to cols.Sync (when syncBeforeFlush is true) and
// AfterFlush to cols.AfterFlush.
type colHarness struct {
	fsys            vfs.FS
	pool            *Pool
	kvStore         *kv.EngineStore
	cols            *Store
	colsRef         atomic.Pointer[Store]
	syncBeforeFlush bool

	lsn        uint64
	at         time.Time
	colFlushed uint64
}

func openColHarness(fsys vfs.FS, syncBeforeFlush bool, memoryBudget int64) (*colHarness, error) {
	if memoryBudget <= 0 {
		memoryBudget = 16 << 10 // 2 KiB chunk cache to force frequent eviction
	}
	h := &colHarness{
		fsys:            fsys,
		pool:            NewPool(PoolOptions{Clock: clock.Real{}, MemoryBudget: memoryBudget}),
		syncBeforeFlush: syncBeforeFlush,
		at:              t0,
	}
	kvOpts := kv.Options{
		Clock:        clock.Real{},
		Group:        keyspace.Group,
		MemoryBudget: 1 << 20,
		BeforeFlush: func() error {
			if !h.syncBeforeFlush {
				return nil
			}
			if s := h.colsRef.Load(); s != nil {
				return s.Sync()
			}
			return nil
		},
		AfterFlush: func(durable uint64) {
			if s := h.colsRef.Load(); s != nil {
				s.AfterFlush(durable)
			}
		},
	}
	kvs, err := kv.Open(fsys, colKVDir, kvOpts)
	if err != nil {
		return nil, fmt.Errorf("open kv store: %w", err)
	}
	applied, err := kvs.Applied()
	if err != nil {
		_ = kvs.Close()
		return nil, fmt.Errorf("read kv applied record: %w", err)
	}
	kvLSN, colFlushed, err := decodeColApplied(applied)
	if err != nil {
		_ = kvs.Close()
		return nil, err
	}
	if colFlushed > kvLSN {
		_ = kvs.Close()
		return nil, colMismatch("colFlushed %d exceeds kvLSN %d", colFlushed, kvLSN)
	}
	s, err := Open(fsys, colPartsDir, kvs, Options{Pool: h.pool})
	if err != nil {
		_ = kvs.Close()
		return nil, fmt.Errorf("open columnar store: %w", err)
	}
	s.lim = smallLimits()
	h.kvStore = kvs
	h.cols = s
	h.colsRef.Store(s)
	h.lsn = kvLSN
	h.colFlushed = colFlushed
	h.at = t0.Add(time.Duration(kvLSN) * time.Second)
	return h, nil
}

func (h *colHarness) close() error {
	var err error
	if h.kvStore != nil {
		err = errors.Join(err, h.kvStore.Close())
		h.kvStore = nil
	}
	if h.cols != nil {
		h.colsRef.Store(nil)
		err = errors.Join(err, h.cols.Close())
		h.cols = nil
	}
	return err
}

func (h *colHarness) applyEntry(e colEntry, replay bool) error {
	apps := make([]*Append, len(e.muts))
	var checked []*Append
	for i, m := range e.muts {
		switch m := m.(type) {
		case logentry.ColumnarAppend:
			ca, err := CheckAppend(i, len(e.muts), m)
			if err != nil {
				return fmt.Errorf("check append at LSN %d: %w", e.lsn, err)
			}
			apps[i] = ca
			checked = append(checked, ca)
		case logentry.ColumnarAlterTable:
			if err := CheckAlter(i, len(e.muts), m); err != nil {
				return fmt.Errorf("check alter at LSN %d: %w", e.lsn, err)
			}
		}
	}
	if err := h.cols.CheckAppends(checked); err != nil {
		return fmt.Errorf("check appends at LSN %d: %w", e.lsn, err)
	}
	txn := h.cols.Begin(e.lsn, e.at, replay)
	for i, m := range e.muts {
		switch m := m.(type) {
		case logentry.ColumnarAppend:
			txn.Append(apps[i])
		case logentry.ColumnarDelete:
			txn.Delete(m)
		case logentry.ExpireColumnarParts:
			txn.Expire(m)
		case logentry.ColumnarAlterTable:
			txn.Alter(m)
		}
	}
	if err := txn.Finish(false); err != nil {
		return fmt.Errorf("finish txn at LSN %d (replay=%t): %w", e.lsn, replay, err)
	}
	if replay {
		if txn.Changed() {
			txn.PublishBefore()
			txn.PublishAfter(0)
		}
		return nil
	}
	nextFlushed := h.colFlushed
	if txn.Empty() {
		nextFlushed = e.lsn
	}
	var b kv.Batch
	txn.Write(&b)
	b.SetApplied(encodeColApplied(e.lsn, nextFlushed))
	if txn.Changed() {
		txn.PublishBefore()
	}
	if err := h.kvStore.Write(&b); err != nil {
		return fmt.Errorf("kv write at LSN %d: %w", e.lsn, err)
	}
	batch, _ := h.kvStore.Batches()
	h.lsn, h.at, h.colFlushed = e.lsn, e.at, nextFlushed
	if txn.Changed() {
		txn.PublishAfter(batch)
	}
	return nil
}

func (h *colHarness) checkpoint() error {
	txn := h.cols.Begin(h.lsn, h.at, false)
	if err := txn.Finish(true); err != nil {
		return fmt.Errorf("checkpoint finish at LSN %d: %w", h.lsn, err)
	}
	if txn.Changed() {
		var b kv.Batch
		txn.Write(&b)
		b.SetApplied(encodeColApplied(h.lsn, h.lsn))
		txn.PublishBefore()
		if err := h.kvStore.Write(&b); err != nil {
			return fmt.Errorf("checkpoint kv write at LSN %d: %w", h.lsn, err)
		}
		batch, _ := h.kvStore.Batches()
		h.colFlushed = h.lsn
		txn.PublishAfter(batch)
	}
	if err := h.kvStore.Flush(); err != nil {
		return fmt.Errorf("checkpoint kv flush at LSN %d: %w", h.lsn, err)
	}
	_, durable := h.kvStore.Batches()
	h.cols.AfterFlush(durable)
	return nil
}

func (h *colHarness) kvFlush() error {
	if err := h.kvStore.Flush(); err != nil {
		return fmt.Errorf("kv flush at LSN %d: %w", h.lsn, err)
	}
	_, durable := h.kvStore.Batches()
	h.cols.AfterFlush(durable)
	return nil
}

func (h *colHarness) step(interleave func() error) (bool, error) {
	st, err := h.cols.Plan(h.lsn)
	if err != nil {
		return false, fmt.Errorf("plan step at LSN %d: %w", h.lsn, err)
	}
	if st == nil {
		return false, nil
	}
	defer st.Release()
	if err := st.Run(); err != nil {
		return false, fmt.Errorf("run step at LSN %d: %w", h.lsn, err)
	}
	if interleave != nil {
		if err := interleave(); err != nil {
			return false, err
		}
	}
	var b kv.Batch
	ok, err := h.cols.Commit(st, &b)
	if err != nil {
		return false, fmt.Errorf("commit step at LSN %d: %w", h.lsn, err)
	}
	if ok {
		if err := h.kvStore.Write(&b); err != nil {
			return false, fmt.Errorf("kv write step at LSN %d: %w", h.lsn, err)
		}
		batch, _ := h.kvStore.Batches()
		h.cols.AfterCommit(st, batch)
	}
	return true, nil
}

func (h *colHarness) drainSteps() error {
	for i := range 200 {
		ok, err := h.step(nil)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		if i == 199 {
			return colMismatch("background steps did not terminate")
		}
	}
	return nil
}

func (h *colHarness) livePartNames() ([]string, error) {
	var out []string
	err := h.kvStore.Scan(keys.ColumnarPart.Tag(), keys.ColumnarPart.End(), func(key, value []byte) error {
		p, err := DecodePart(key, value)
		if err != nil {
			return err
		}
		out = append(out, p.Name())
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(out)
	return out, nil
}

func (h *colHarness) checkDirHygiene() error {
	live, err := h.livePartNames()
	if err != nil {
		return fmt.Errorf("scan live parts: %w", err)
	}
	names, err := h.fsys.List(colPartsDir)
	if errors.Is(err, fs.ErrNotExist) {
		if len(live) != 0 {
			return colMismatch("parts directory missing while kv names %v", live)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("list parts directory: %w", err)
	}
	var gotParts []string
	for _, n := range names {
		if strings.HasSuffix(n, tempSuffix) {
			return colMismatch("unexpected temporary file %q in parts directory", n)
		}
		if isPart(n) {
			gotParts = append(gotParts, n)
		} else {
			return colMismatch("unexpected file %q in parts directory", n)
		}
	}
	slices.Sort(gotParts)
	if !slices.Equal(gotParts, live) {
		return colMismatch("parts on disk %v != live parts in kv %v", gotParts, live)
	}
	return nil
}

// colModelSnap holds the immutable reference state at one LSN.
type colModelSnap struct {
	lsn    uint64
	rows   map[uint64][]Row
	kinds  map[uint64]map[uint32]uint8
}

// colModel tracks the exact rows and column kinds across all applied entries.
type colModel struct {
	rows  map[uint64][]modelRow
	kinds map[uint64]map[uint32]uint8
}

func newColModel() *colModel {
	return &colModel{
		rows:  map[uint64][]modelRow{},
		kinds: map[uint64]map[uint32]uint8{},
	}
}

func (m *colModel) apply(e colEntry) error {
	for i, mu := range e.muts {
		switch mu := mu.(type) {
		case logentry.ColumnarAppend:
			a, err := CheckAppend(i, len(e.muts), mu)
			if err != nil {
				return err
			}
			cols := map[uint32]bool{}
			if m.kinds[mu.TableID] == nil {
				m.kinds[mu.TableID] = map[uint32]uint8{}
			}
			for _, c := range mu.Columns {
				cols[c.ColumnID] = true
				m.kinds[mu.TableID][c.ColumnID] = c.Kind
			}
			for _, r := range a.Rows {
				r.LSN = e.lsn
				m.rows[mu.TableID] = append(m.rows[mu.TableID], modelRow{Row: r, cols: cols})
			}
		case logentry.ColumnarDelete:
			m.rows[mu.TableID] = slices.DeleteFunc(m.rows[mu.TableID], func(r modelRow) bool {
				return r.LSN < e.lsn && (!mu.HasTenant || r.Tenant == mu.Tenant)
			})
		case logentry.ExpireColumnarParts:
			for _, p := range mu.Partitions {
				m.rows[mu.TableID] = slices.DeleteFunc(m.rows[mu.TableID], func(r modelRow) bool {
					return r.LSN < e.lsn && logentry.PartitionDayOf(r.Time) == p.PartitionDay && r.Time <= p.MaxTimestamp
				})
			}
		case logentry.ColumnarAlterTable:
			cols := map[uint32]bool{}
			if m.kinds[mu.TableID] == nil {
				m.kinds[mu.TableID] = map[uint32]uint8{}
			}
			for _, c := range mu.Columns {
				cols[c.ColumnID] = true
				m.kinds[mu.TableID][c.ColumnID] = c.Kind
			}
			rows := m.rows[mu.TableID]
			for j := range rows {
				fields := map[uint32][]byte{}
				for rest := rows[j].Value; len(rest) > 0; {
					f, next, _, err := nextField(rest)
					if err != nil {
						return err
					}
					fields[f.column] = f.payload
					rest = next
				}
				var v []byte
				for _, c := range mu.Columns {
					if p, ok := fields[c.ColumnID]; ok {
						v = appendField(v, c.ColumnID, p)
					} else if c.HasOriginDefault && !rows[j].cols[c.ColumnID] {
						v = appendField(v, c.ColumnID, c.OriginDefault)
					}
				}
				rows[j].Value, rows[j].cols = v, cols
			}
		}
	}
	return nil
}

func (m *colModel) snap(lsn uint64) colModelSnap {
	out := colModelSnap{
		lsn:   lsn,
		rows:  make(map[uint64][]Row, len(m.rows)),
		kinds: make(map[uint64]map[uint32]uint8, len(m.kinds)),
	}
	for table, mr := range m.rows {
		rs := make([]Row, len(mr))
		for i, r := range mr {
			rs[i] = r.Row
			rs[i].Value = bytes.Clone(r.Value)
		}
		slices.SortFunc(rs, func(a, b Row) int {
			if c := cmp.Compare(logentry.PartitionDayOf(a.Time), logentry.PartitionDayOf(b.Time)); c != 0 {
				return c
			}
			return compareRows(&a, &b)
		})
		out.rows[table] = rs
	}
	for table, km := range m.kinds {
		out.kinds[table] = maps.Clone(km)
	}
	return out
}

// richColumns extends testColumns by indexing STRING and FLOAT64 in addition
// to UUID, so Binary Fuse Filter and ZoneMap pruning are both exercised on
// long strings (> zoneKeyMax) and special FLOAT64 values (-0.0, +0.0, NaN, ±Inf).
var richColumns = []logentry.ColumnarColumnSpec{
	{ColumnID: 1, Kind: kindTimestamp},
	{ColumnID: 2, Kind: kindInt64, Nullable: true},
	{ColumnID: 3, Kind: kindString, Nullable: true, Indexed: true},
	{ColumnID: 4, Kind: kindFloat64, Nullable: true, Indexed: true},
	{ColumnID: 5, Kind: kindDecimal, Nullable: true, Scale: 2},
	{ColumnID: 6, Kind: kindUUID, Nullable: true, Indexed: true},
	{ColumnID: 7, Kind: kindBool, Nullable: true},
}

var (
	longPrefix64 = strings.Repeat("p", zoneKeyMax)
	richStrings  = []string{
		"",
		"s0",
		"s1",
		"s2",
		longPrefix64 + "a",
		longPrefix64 + "b",
		longPrefix64 + "z",
	}
	richFloats = []float64{
		math.Copysign(0, -1), // -0.0
		0.0,                  // +0.0
		-12.5,
		42.25,
		math.Inf(1),
		math.Inf(-1),
		math.NaN(),
		math.SmallestNonzeroFloat64,
	}
)

type richSchema struct {
	cols     []logentry.ColumnarAlterColumn
	nullable map[uint32]bool
	next     uint32
}

func newRichSchema() *richSchema {
	rs := &richSchema{nullable: map[uint32]bool{}, next: 8}
	for _, c := range richColumns {
		rs.cols = append(rs.cols, logentry.ColumnarAlterColumn{
			ColumnID: c.ColumnID, Kind: c.Kind, Scale: c.Scale, Indexed: c.Indexed,
		})
		rs.nullable[c.ColumnID] = c.Nullable
	}
	return rs
}

func (rs *richSchema) alter(r *rand.Rand, table uint64) logentry.ColumnarAlterTable {
	a := logentry.ColumnarAlterTable{TableID: table}
	switch k := r.IntN(6); {
	case k < 2 || len(rs.cols) <= 3:
		c := logentry.ColumnarAlterColumn{ColumnID: rs.next}
		switch r.IntN(3) {
		case 0:
			c.Kind = kindInt64
		case 1:
			c.Kind = kindString
		default:
			c.Kind, c.Scale = kindDecimal, 2
		}
		if r.IntN(3) > 0 {
			c.HasOriginDefault, c.OriginDefault = true, testPayload(r, c.Kind)
		}
		rs.next++
		rs.cols = append(rs.cols, c)
		rs.nullable[c.ColumnID] = true
	case k < 4:
		// Keep col 1 (time index), col 3 (string), and col 4 (float64) more
		// often so filter and zone map tests stay populated, while still
		// dropping other columns (including added ones and UUID).
		var droppable []int
		for i := 1; i < len(rs.cols); i++ {
			if rs.cols[i].ColumnID != 3 && rs.cols[i].ColumnID != 4 {
				droppable = append(droppable, i)
			}
		}
		if len(droppable) == 0 {
			droppable = []int{len(rs.cols) - 1}
		}
		idx := droppable[r.IntN(len(droppable))]
		a.DroppedColumnIDs = []uint32{rs.cols[idx].ColumnID}
		rs.cols = slices.Delete(rs.cols, idx, idx+1)
	default:
		// DROP INDEX on one indexed column or all indexed columns.
		var indexed []int
		for i := range rs.cols {
			if rs.cols[i].Indexed {
				indexed = append(indexed, i)
			}
		}
		if len(indexed) > 0 && r.IntN(2) == 0 {
			rs.cols[indexed[r.IntN(len(indexed))]].Indexed = false
		} else {
			for i := range rs.cols {
				rs.cols[i].Indexed = false
			}
		}
	}
	a.Columns = slices.Clone(rs.cols)
	return a
}

func (rs *richSchema) buildAppend(r *rand.Rand, table uint64, tenant string, firstSeq uint64, day int32, nRows int) logentry.ColumnarAppend {
	a := logentry.ColumnarAppend{
		TableID:           table,
		PartitionDay:      day,
		HasTenant:         tenant != "",
		Tenant:            tenant,
		TimeIndexColumnID: 1,
		FirstSeq:          firstSeq,
	}
	for _, c := range rs.cols {
		a.Columns = append(a.Columns, logentry.ColumnarColumnSpec{
			ColumnID: c.ColumnID, Kind: c.Kind, Nullable: rs.nullable[c.ColumnID], Scale: c.Scale, Indexed: c.Indexed,
		})
	}
	for range nRows {
		ts := micros(day, int64(r.IntN(86400)))
		a.Timestamps = append(a.Timestamps, ts)
		nullRow := r.IntN(6) == 0
		var b []byte
		for _, c := range rs.cols {
			if c.ColumnID == 1 {
				b = appendField(b, 1, timePayload(ts))
				continue
			}
			if nullRow && r.IntN(3) > 0 {
				continue
			}
			switch c.ColumnID {
			case 2:
				b = appendField(b, 2, binary.AppendVarint(nil, int64(r.IntN(200))-100))
			case 3:
				b = appendField(b, 3, []byte(richStrings[r.IntN(len(richStrings))]))
			case 4:
				f := richFloats[r.IntN(len(richFloats))]
				b = appendField(b, 4, binary.BigEndian.AppendUint64(nil, math.Float64bits(f)))
			case 5:
				d := decimal16(binary.BigEndian.AppendUint64(nil, uint64(r.IntN(500))))
				b = appendField(b, 5, decimalPayload(d[:]))
			case 6:
				u := make([]byte, 16)
				u[15] = byte(r.IntN(6))
				b = appendField(b, 6, u)
			case 7:
				b = appendField(b, 7, []byte{byte(r.IntN(2))})
			default:
				if r.IntN(3) > 0 {
					b = appendField(b, c.ColumnID, testPayload(r, c.Kind))
				}
			}
		}
		a.Rows = append(a.Rows, b)
	}
	return a
}

type colOpKind int

const (
	colOpEntry colOpKind = iota
	colOpKVFlush
	colOpCheckpoint
	colOpStep
	colOpInterleavedStep
	colOpOpenSnap
	colOpCloseSnap
	colOpReopen
)

type colOp struct {
	kind       colOpKind
	label      string
	muts       []logentry.Mutation
	interleave []logentry.Mutation
}

func genColOps(seed uint64, count int) []colOp {
	r := rand.New(rand.NewPCG(seed, 0x51a7e))
	seqs := map[string]uint64{}
	tenants := []string{"a", "b", "big", "c"}
	schemas := map[uint64]*richSchema{1: newRichSchema(), 2: newRichSchema()}
	makeAppend := func(table uint64, tenant string, minRows, maxRows int) logentry.ColumnarAppend {
		day := int32(20000 + r.IntN(3))
		n := minRows + r.IntN(maxRows-minRows+1)
		key := fmt.Sprintf("%d:%s", table, tenant)
		a := schemas[table].buildAppend(r, table, tenant, seqs[key]+1, day, n)
		seqs[key] += uint64(n)
		return a
	}

	var ops []colOp
	for range count {
		k := r.IntN(100)
		switch {
		case k < 42:
			table, tenant := uint64(1), tenants[r.IntN(len(tenants))]
			maxRows := 4
			if tenant == "big" {
				maxRows = 14 // pushes tenant past tenantBytes for solo-part splitting
			}
			if r.IntN(3) == 0 {
				table, tenant, maxRows = 2, "", 5
			}
			a := makeAppend(table, tenant, 1, maxRows)
			ops = append(ops, colOp{kind: colOpEntry, label: "append", muts: []logentry.Mutation{a}})
		case k < 50:
			table := uint64(1 + r.IntN(2))
			ops = append(ops, colOp{kind: colOpEntry, label: "alter", muts: []logentry.Mutation{schemas[table].alter(r, table)}})
		case k < 58:
			ops = append(ops, colOp{
				kind:  colOpEntry,
				label: "delete-tenant",
				muts:  []logentry.Mutation{logentry.ColumnarDelete{TableID: 1, HasTenant: true, Tenant: tenants[r.IntN(len(tenants))]}},
			})
		case k < 62:
			ops = append(ops, colOp{
				kind:  colOpEntry,
				label: "delete-table",
				muts:  []logentry.Mutation{logentry.ColumnarDelete{TableID: 2}},
			})
		case k < 68:
			day := int32(20000 + r.IntN(3))
			ops = append(ops, colOp{
				kind:  colOpEntry,
				label: "expire",
				muts: []logentry.Mutation{logentry.ExpireColumnarParts{
					TableID:    1,
					Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: micros(day, int64(r.IntN(86400)))}},
				}},
			})
		case k < 76:
			ops = append(ops, colOp{kind: colOpKVFlush, label: "kv-flush"})
		case k < 82:
			ops = append(ops, colOp{kind: colOpCheckpoint, label: "checkpoint"})
		case k < 89:
			ops = append(ops, colOp{kind: colOpStep, label: "step"})
		case k < 94:
			// Interleave a mutation between Step.Run and Store.Commit.
			var im []logentry.Mutation
			if r.IntN(2) == 0 {
				im = []logentry.Mutation{makeAppend(1, tenants[r.IntN(len(tenants))], 1, 5)}
			} else {
				im = []logentry.Mutation{logentry.ColumnarDelete{TableID: 1, HasTenant: true, Tenant: tenants[r.IntN(len(tenants))]}}
			}
			ops = append(ops, colOp{kind: colOpInterleavedStep, label: "interleaved-step", interleave: im})
		case k < 97:
			ops = append(ops, colOp{kind: colOpOpenSnap, label: "open-snap"})
		case k < 99:
			ops = append(ops, colOp{kind: colOpCloseSnap, label: "close-snap"})
		default:
			ops = append(ops, colOp{kind: colOpReopen, label: "reopen"})
		}
	}
	return ops
}

// projectValue returns the canonical row value keeping only fields in cols.
func projectValue(v []byte, cols map[uint32]bool) ([]byte, error) {
	if cols == nil {
		return v, nil
	}
	var out []byte
	for rest := v; len(rest) > 0; {
		f, next, _, err := nextField(rest)
		if err != nil {
			return nil, err
		}
		if cols[f.column] {
			out = appendField(out, f.column, f.payload)
		}
		rest = next
	}
	return out, nil
}

// fieldPayload extracts the payload of column colID from a canonical row value.
func fieldPayload(v []byte, colID uint32) ([]byte, bool, error) {
	for rest := v; len(rest) > 0; {
		f, next, _, err := nextField(rest)
		if err != nil {
			return nil, false, err
		}
		if f.column == colID {
			return f.payload, true, nil
		}
		if f.column > colID {
			return nil, false, nil
		}
		rest = next
	}
	return nil, false, nil
}

// payloadMatchesEqual reports whether row payload got satisfies an EqualFilter
// value want for a column of kind kind.
func payloadMatchesEqual(kind uint8, got, want []byte) bool {
	if bytes.Equal(got, want) {
		return true
	}
	if kind == kindFloat64 && len(got) == 8 && len(want) == 8 {
		g := binary.BigEndian.Uint64(got) &^ (uint64(1) << 63)
		w := binary.BigEndian.Uint64(want) &^ (uint64(1) << 63)
		return g == 0 && w == 0
	}
	return false
}

// expectedScan computes the exact expected rows of table in ms under o (ignoring
// Equal, which is a pruning hint checked separately by checkScanQuery).
func expectedScan(ms colModelSnap, table uint64, o ScanOptions) ([]Row, error) {
	lo, hi := o.timeRange()
	if lo > hi {
		return nil, nil
	}
	wantCols := wantColumns(o.Columns, o.Filter)
	filterCols := wantColumns(o.Filter, nil)
	base := ms.rows[table]
	var out []Row
	for i := range base {
		idx := i
		if o.Reverse {
			idx = len(base) - 1 - i
		}
		r := base[idx]
		if r.Time < lo || r.Time > hi {
			continue
		}
		if o.HasTenant && r.Tenant != o.Tenant {
			continue
		}
		if !o.isAfter(&r) {
			continue
		}
		if o.Select != nil {
			fv, err := projectValue(r.Value, filterCols)
			if err != nil {
				return nil, err
			}
			fr := r
			fr.Value = fv
			kept, err := o.Select([]Row{fr})
			if err != nil {
				return nil, err
			}
			if len(kept) == 0 {
				continue
			}
		}
		pv, err := projectValue(r.Value, wantCols)
		if err != nil {
			return nil, err
		}
		r.Value = pv
		out = append(out, r)
	}
	return out, nil
}

func scanAllErr(sn *Snapshot, table uint64, o ScanOptions) ([]Row, error) {
	var out []Row
	err := sn.Scan(table, o, func(r Row) error {
		r.Value = bytes.Clone(r.Value)
		out = append(out, r)
		return nil
	})
	return out, err
}

// checkScanQuery compares sn.Scan(table, o) against ms. When o.Equal is set, it
// checks that every returned row is a valid row from the model in scan order,
// and that no row matching the Equal predicates was falsely pruned.
func checkScanQuery(sn *Snapshot, ms colModelSnap, table uint64, label string, o ScanOptions) error {
	got, err := scanAllErr(sn, table, o)
	if err != nil {
		return fmt.Errorf("scan table %d (%s): %w", table, label, err)
	}
	if len(o.Equal) == 0 {
		want, err := expectedScan(ms, table, o)
		if err != nil {
			return err
		}
		if diff := sameRows(got, want); diff != "" {
			return colMismatch("table %d (%s) at LSN %d: %s", table, label, ms.lsn, diff)
		}
		return nil
	}
	// Equal is a pruning hint: got must be a subsequence of all expected rows
	// (respecting order and projection) and must contain every row whose
	// fields match all Equal filters.
	allExpected, err := expectedScan(ms, table, ScanOptions{
		HasTenant: o.HasTenant, Tenant: o.Tenant,
		Times: o.Times, TimeMin: o.TimeMin, TimeMax: o.TimeMax,
		Columns: o.Columns, Reverse: o.Reverse,
		After: o.After, AfterTime: o.AfterTime, AfterSeq: o.AfterSeq,
		Filter: o.Filter, Select: o.Select,
	})
	if err != nil {
		return err
	}
	allFull, err := expectedScan(ms, table, ScanOptions{
		HasTenant: o.HasTenant, Tenant: o.Tenant,
		Times: o.Times, TimeMin: o.TimeMin, TimeMax: o.TimeMax,
		Reverse: o.Reverse,
		After: o.After, AfterTime: o.AfterTime, AfterSeq: o.AfterSeq,
		Filter: o.Filter, Select: o.Select,
	})
	if err != nil {
		return err
	}
	kinds := ms.kinds[table]
	gi := 0
	for i, w := range allExpected {
		matchedGot := gi < len(got) &&
			got[gi].Tenant == w.Tenant &&
			got[gi].Time == w.Time &&
			got[gi].Seq == w.Seq &&
			got[gi].LSN == w.LSN &&
			bytes.Equal(got[gi].Value, w.Value)
		if matchedGot {
			gi++
			continue
		}
		// Row w was skipped; verify it did not match all Equal filters.
		matchesAll := true
		for _, eq := range o.Equal {
			p, ok, err := fieldPayload(allFull[i].Value, eq.Column)
			if err != nil {
				return err
			}
			if !ok {
				matchesAll = false
				break
			}
			kind := kinds[eq.Column]
			hit := false
			for _, wantP := range eq.Payloads {
				if payloadMatchesEqual(kind, p, wantP) {
					hit = true
					break
				}
			}
			if !hit {
				matchesAll = false
				break
			}
		}
		if matchesAll {
			return colMismatch("table %d (%s) at LSN %d: Equal filter falsely pruned matching row (tenant=%q time=%d seq=%d lsn=%d)",
				table, label, ms.lsn, w.Tenant, w.Time, w.Seq, w.LSN)
		}
	}
	if gi != len(got) {
		return colMismatch("table %d (%s) at LSN %d: Equal scan returned unexpected row %+v", table, label, ms.lsn, got[gi])
	}
	return nil
}

// checkScanOracle verifies full scan, reverse, tenant filtering, time ranges,
// column projection, Equal (ZoneMap + Binary Fuse Filter including long
// maxShort strings and -0.0/+0.0/NaN/±Inf), Filter+Select late materialization,
// After pagination, Tables(), Partitions(), and Pool cache bounds.
func checkScanOracle(sn *Snapshot, pool *Pool, ms colModelSnap, exactMeta bool) error {
	if pool != nil && pool.Stats().CacheBytes > pool.cache.max {
		return colMismatch("pool cache bytes %d exceeded limit %d", pool.Stats().CacheBytes, pool.cache.max)
	}

	// Check Tables().
	gotTables, err := sn.Tables()
	if err != nil {
		return fmt.Errorf("Tables: %w", err)
	}
	for _, table := range []uint64{1, 2} {
		if len(ms.rows[table]) > 0 && !slices.Contains(gotTables, table) {
			return colMismatch("Tables() = %v, missing table %d which has %d rows", gotTables, table, len(ms.rows[table]))
		}
	}
	if exactMeta {
		var wantTables []uint64
		for _, table := range []uint64{1, 2} {
			if len(ms.rows[table]) > 0 {
				wantTables = append(wantTables, table)
			}
		}
		if !slices.Equal(gotTables, wantTables) {
			return colMismatch("Tables() = %v, want %v", gotTables, wantTables)
		}
	}

	negZero := binary.BigEndian.AppendUint64(nil, math.Float64bits(math.Copysign(0, -1)))
	posZero := binary.BigEndian.AppendUint64(nil, math.Float64bits(0.0))
	nanPayload := binary.BigEndian.AppendUint64(nil, math.Float64bits(math.NaN()))
	posInf := binary.BigEndian.AppendUint64(nil, math.Float64bits(math.Inf(1)))
	negInf := binary.BigEndian.AppendUint64(nil, math.Float64bits(math.Inf(-1)))
	uuidZero := make([]byte, 16)
	uuidOne := make([]byte, 16)
	uuidOne[15] = 1

	for _, table := range []uint64{1, 2} {
		// Check Partitions().
		gotParts, err := sn.Partitions(table)
		if err != nil {
			return fmt.Errorf("Partitions(%d): %w", table, err)
		}
		byDay := map[int32]Partition{}
		for _, r := range ms.rows[table] {
			d := DayOf(r.Time)
			p, ok := byDay[d]
			if !ok {
				p = Partition{Day: d, MaxTime: math.MinInt64}
			}
			p.MaxTime = max(p.MaxTime, r.Time)
			p.Rows++
			byDay[d] = p
		}
		gotByDay := map[int32]Partition{}
		for _, p := range gotParts {
			gotByDay[p.Day] = p
		}
		for d, wantP := range byDay {
			gp, ok := gotByDay[d]
			if !ok {
				return colMismatch("Partitions(%d) missing day %d", table, d)
			}
			if gp.Rows < wantP.Rows || gp.MaxTime < wantP.MaxTime {
				return colMismatch("Partitions(%d) day %d = %+v, below model %+v", table, d, gp, wantP)
			}
			if exactMeta && (gp.Rows != wantP.Rows || gp.MaxTime != wantP.MaxTime) {
				return colMismatch("Partitions(%d) day %d = %+v, want %+v", table, d, gp, wantP)
			}
		}
		if exactMeta && len(gotParts) != len(byDay) {
			return colMismatch("Partitions(%d) has %d days, want %d", table, len(gotParts), len(byDay))
		}

		// Core scan variants.
		queries := []struct {
			name string
			opts ScanOptions
		}{
			{"full", ScanOptions{}},
			{"reverse", ScanOptions{Reverse: true}},
			{"time-mid", ScanOptions{Times: true, TimeMin: micros(20000, 30000), TimeMax: micros(20001, 50000)}},
			{"time-empty-inverted", ScanOptions{Times: true, TimeMin: micros(20002, 100), TimeMax: micros(20000, 100)}},
			{"proj-1-3-4", ScanOptions{Columns: []uint32{1, 3, 4}}},
			{"equal-long-str-z", ScanOptions{Equal: []EqualFilter{{Column: 3, Payloads: [][]byte{[]byte(longPrefix64 + "z")}}}}},
			{"equal-long-str-a-b", ScanOptions{Equal: []EqualFilter{{Column: 3, Payloads: [][]byte{[]byte(longPrefix64 + "a"), []byte(longPrefix64 + "b")}}}, Reverse: true}},
			{"equal-float-neg-zero", ScanOptions{Equal: []EqualFilter{{Column: 4, Payloads: [][]byte{negZero}}}}},
			{"equal-float-pos-zero", ScanOptions{Equal: []EqualFilter{{Column: 4, Payloads: [][]byte{posZero}}}}},
			{"equal-float-nan", ScanOptions{Equal: []EqualFilter{{Column: 4, Payloads: [][]byte{nanPayload}}}}},
			{"equal-float-infs", ScanOptions{Equal: []EqualFilter{{Column: 4, Payloads: [][]byte{posInf, negInf}}}}},
			{"equal-uuid", ScanOptions{Equal: []EqualFilter{{Column: 6, Payloads: [][]byte{uuidZero, uuidOne}}}}},
			{
				"late-mat-keep-none",
				ScanOptions{
					Columns: []uint32{1, 3, 4},
					Filter:  []uint32{1},
					Select:  func([]Row) ([]int, error) { return nil, nil },
				},
			},
			{
				"late-mat-keep-even-seq",
				ScanOptions{
					Columns: []uint32{1, 3, 4},
					Filter:  []uint32{1, 3},
					Select: func(rows []Row) ([]int, error) {
						var idx []int
						for i, r := range rows {
							if r.Seq%2 == 0 {
								idx = append(idx, i)
							}
						}
						return idx, nil
					},
				},
			},
			{
				"late-mat-keep-all-rev",
				ScanOptions{
					Columns: []uint32{1, 2},
					Filter:  []uint32{1},
					Reverse: true,
					Select: func(rows []Row) ([]int, error) {
						idx := make([]int, len(rows))
						for i := range rows {
							idx[i] = i
						}
						return idx, nil
					},
				},
			},
		}
		if table == 1 {
			queries = append(queries,
				struct {
					name string
					opts ScanOptions
				}{"tenant-a", ScanOptions{HasTenant: true, Tenant: "a"}},
				struct {
					name string
					opts ScanOptions
				}{"tenant-big-rev", ScanOptions{HasTenant: true, Tenant: "big", Reverse: true}},
				struct {
					name string
					opts ScanOptions
				}{"tenant-absent", ScanOptions{HasTenant: true, Tenant: "zzz"}},
			)
		}
		// Add After pagination queries anchored at a middle row when present.
		if rs := ms.rows[table]; len(rs) > 0 {
			mid := rs[len(rs)/2]
			queries = append(queries,
				struct {
					name string
					opts ScanOptions
				}{"after-fwd", ScanOptions{After: true, AfterTime: mid.Time, AfterSeq: mid.Seq}},
				struct {
					name string
					opts ScanOptions
				}{"after-rev", ScanOptions{Reverse: true, After: true, AfterTime: mid.Time, AfterSeq: mid.Seq}},
			)
			if table == 1 {
				queries = append(queries,
					struct {
						name string
						opts ScanOptions
					}{"after-tenant-fwd", ScanOptions{HasTenant: true, Tenant: mid.Tenant, After: true, AfterTime: mid.Time, AfterSeq: mid.Seq}},
					struct {
						name string
						opts ScanOptions
					}{"after-tenant-rev", ScanOptions{HasTenant: true, Tenant: mid.Tenant, Reverse: true, After: true, AfterTime: mid.Time, AfterSeq: mid.Seq}},
				)
			}
		}

		for _, q := range queries {
			if err := checkScanQuery(sn, ms, table, q.name, q.opts); err != nil {
				return err
			}
		}
	}
	if pool != nil && pool.Stats().CacheBytes > pool.cache.max {
		return colMismatch("pool cache bytes %d exceeded limit %d after scans", pool.Stats().CacheBytes, pool.cache.max)
	}
	return nil
}

// colFlushWindow records a kv.Flush or checkpoint interval in a vfs.Recording
// along with the durable (kvLSN, colFlushed) that finished at end.
type colFlushWindow struct {
	start      int
	end        int
	kvLSN      uint64
	colFlushed uint64
}

type colRecording struct {
	seed            uint64
	ops             []colOp
	rec             *vfs.Recording
	disk            []vfs.Op
	entries         []colEntry
	snaps           []colModelSnap // indexed by LSN (0..len(entries))
	flushes         []colFlushWindow
	syncBeforeFlush bool
	sawPartialMem   bool
	sawStep         bool
}

func (h *colHarness) checkOracle(ms colModelSnap, exactMeta bool) error {
	v, err := h.kvStore.View()
	if err != nil {
		return fmt.Errorf("open kv view: %w", err)
	}
	sn, err := h.cols.Snapshot(v, h.lsn)
	if err != nil {
		return errors.Join(fmt.Errorf("open columnar snapshot: %w", err), v.Close())
	}
	err = checkScanOracle(sn, h.pool, ms, exactMeta)
	sn.Close()
	return errors.Join(err, v.Close())
}

func recordColRun(seed uint64, count int, syncBeforeFlush bool) (cr *colRecording, retErr error) {
	ops := genColOps(seed, count)
	rec := vfs.NewRecording(vfs.NewMem())
	h, err := openColHarness(rec, syncBeforeFlush, 16<<10)
	if err != nil {
		return nil, err
	}
	defer func() {
		if h != nil {
			retErr = errors.Join(retErr, h.close())
		}
	}()

	md := newColModel()
	cr = &colRecording{
		seed:            seed,
		ops:             ops,
		rec:             rec,
		snaps:           []colModelSnap{md.snap(0)},
		syncBeforeFlush: syncBeforeFlush,
	}

	type heldSnap struct {
		sn   *Snapshot
		view kv.View
		want colModelSnap
	}
	var held []heldSnap
	closeAllHeld := func() error {
		var err error
		for _, hs := range held {
			err = errors.Join(err, checkScanOracle(hs.sn, h.pool, hs.want, false))
			hs.sn.Close()
			err = errors.Join(err, hs.view.Close())
		}
		held = nil
		return err
	}
	defer func() {
		for _, hs := range held {
			hs.sn.Close()
			retErr = errors.Join(retErr, hs.view.Close())
		}
	}()

	applyNewEntry := func(muts []logentry.Mutation) error {
		e := colEntry{
			lsn:  uint64(len(cr.entries) + 1),
			at:   t0.Add(time.Duration(len(cr.entries)+1) * time.Second),
			muts: muts,
		}
		if err := h.applyEntry(e, false); err != nil {
			return err
		}
		if err := md.apply(e); err != nil {
			return err
		}
		cr.entries = append(cr.entries, e)
		cr.snaps = append(cr.snaps, md.snap(e.lsn))
		return nil
	}

	for i, op := range ops {
		switch op.kind {
		case colOpEntry:
			if err := applyNewEntry(op.muts); err != nil {
				return nil, fmt.Errorf("op %d (%s): %w", i, op.label, err)
			}
		case colOpKVFlush:
			start := len(rec.Ops())
			if err := h.kvFlush(); err != nil {
				return nil, fmt.Errorf("op %d (%s): %w", i, op.label, err)
			}
			if h.colFlushed < h.lsn {
				cr.sawPartialMem = true
			}
			cr.flushes = append(cr.flushes, colFlushWindow{
				start: start, end: len(rec.Ops()), kvLSN: h.lsn, colFlushed: h.colFlushed,
			})
		case colOpCheckpoint:
			start := len(rec.Ops())
			if err := h.checkpoint(); err != nil {
				return nil, fmt.Errorf("op %d (%s): %w", i, op.label, err)
			}
			cr.flushes = append(cr.flushes, colFlushWindow{
				start: start, end: len(rec.Ops()), kvLSN: h.lsn, colFlushed: h.colFlushed,
			})
		case colOpStep:
			ran, err := h.step(nil)
			if err != nil {
				return nil, fmt.Errorf("op %d (%s): %w", i, op.label, err)
			}
			if ran {
				cr.sawStep = true
			}
		case colOpInterleavedStep:
			ran, err := h.step(func() error {
				return applyNewEntry(op.interleave)
			})
			if err != nil {
				return nil, fmt.Errorf("op %d (%s): %w", i, op.label, err)
			}
			if ran {
				cr.sawStep = true
			}
		case colOpOpenSnap:
			if len(held) < 4 {
				v, err := h.kvStore.View()
				if err != nil {
					return nil, fmt.Errorf("op %d (%s): view: %w", i, op.label, err)
				}
				sn, err := h.cols.Snapshot(v, h.lsn)
				if err != nil {
					return nil, errors.Join(fmt.Errorf("op %d (%s): snapshot: %w", i, op.label, err), v.Close())
				}
				held = append(held, heldSnap{sn: sn, view: v, want: cr.snaps[h.lsn]})
			}
		case colOpCloseSnap:
			if len(held) > 0 {
				hs := held[0]
				held = held[1:]
				err := checkScanOracle(hs.sn, h.pool, hs.want, false)
				hs.sn.Close()
				err = errors.Join(err, hs.view.Close())
				if err != nil {
					return nil, fmt.Errorf("op %d (%s): %w", i, op.label, err)
				}
			}
		case colOpReopen:
			if err := closeAllHeld(); err != nil {
				return nil, fmt.Errorf("op %d (%s): %w", i, op.label, err)
			}
			start := len(rec.Ops())
			if err := h.close(); err != nil {
				return nil, fmt.Errorf("op %d (%s) close: %w", i, op.label, err)
			}
			cr.flushes = append(cr.flushes, colFlushWindow{
				start: start, end: len(rec.Ops()), kvLSN: h.lsn, colFlushed: h.colFlushed,
			})
			h, err = openColHarness(rec, syncBeforeFlush, 16<<10)
			if err != nil {
				return nil, fmt.Errorf("op %d (%s) reopen: %w", i, op.label, err)
			}
			if err := h.checkDirHygiene(); err != nil {
				return nil, fmt.Errorf("op %d (%s) hygiene: %w", i, op.label, err)
			}
			for lsn := h.colFlushed + 1; lsn <= h.lsn; lsn++ {
				if err := h.applyEntry(cr.entries[lsn-1], true); err != nil {
					return nil, fmt.Errorf("op %d (%s) replay LSN %d: %w", i, op.label, lsn, err)
				}
			}
		}

		// Periodically run the full scan oracle live.
		if i%5 == 0 || i == len(ops)-1 {
			if err := h.checkOracle(cr.snaps[h.lsn], false); err != nil {
				return nil, fmt.Errorf("live check after op %d (%s): %w", i, op.label, err)
			}
		}
	}

	if err := closeAllHeld(); err != nil {
		return nil, err
	}
	// Final checkpoint + drain steps + close.
	start := len(rec.Ops())
	if err := h.checkpoint(); err != nil {
		return nil, err
	}
	cr.flushes = append(cr.flushes, colFlushWindow{
		start: start, end: len(rec.Ops()), kvLSN: h.lsn, colFlushed: h.colFlushed,
	})
	if err := h.drainSteps(); err != nil {
		return nil, err
	}
	start = len(rec.Ops())
	if err := h.checkpoint(); err != nil {
		return nil, err
	}
	cr.flushes = append(cr.flushes, colFlushWindow{
		start: start, end: len(rec.Ops()), kvLSN: h.lsn, colFlushed: h.colFlushed,
	})
	if err := h.checkDirHygiene(); err != nil {
		return nil, fmt.Errorf("final dir hygiene: %w", err)
	}
	if err := h.checkOracle(cr.snaps[h.lsn], true); err != nil {
		return nil, fmt.Errorf("final oracle: %w", err)
	}
	if err := h.close(); err != nil {
		return nil, err
	}
	h = nil
	cr.disk = rec.Ops()
	return cr, nil
}

func (cr *colRecording) durableAt(b int) (kvLSN, colFlushed uint64) {
	for _, f := range cr.flushes {
		if f.end <= b {
			kvLSN = max(kvLSN, f.kvLSN)
			colFlushed = max(colFlushed, f.colFlushed)
		}
	}
	return kvLSN, colFlushed
}

type colFate struct {
	name  string
	crash vfs.Crash
}

func colRandomFate(r *rand.Rand) vfs.Crash {
	return func(_ int, op vfs.Op) vfs.Fate {
		f := vfs.Fate{Keep: r.IntN(2) == 0}
		if op.Kind == vfs.OpWrite && f.Keep && len(op.Data) > 1 && r.IntN(2) == 0 {
			f.Torn = 1 + r.IntN(len(op.Data)-1)
		}
		return f
	}
}

func colTornLastWrite(ops []vfs.Op) vfs.Crash {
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

func (cr *colRecording) fates(b int) []colFate {
	return []colFate{
		{"lose-unsynced", vfs.LoseUnsynced},
		{"keep-unsynced", vfs.KeepUnsynced},
		{"random-fate", colRandomFate(rand.New(rand.NewPCG(cr.seed, uint64(b))))},
		{"torn-last-write", colTornLastWrite(cr.disk[:b])},
	}
}

// checkRecoveryOracle verifies recovered state quickly during crash sweeps:
// Tables, Partitions, full forward and reverse scans, and critical Equal
// filters (-0.0 FLOAT64 and >64B maxShort STRING).
func (h *colHarness) checkRecoveryOracle(ms colModelSnap) error {
	v, err := h.kvStore.View()
	if err != nil {
		return fmt.Errorf("open kv view: %w", err)
	}
	sn, err := h.cols.Snapshot(v, h.lsn)
	if err != nil {
		return errors.Join(fmt.Errorf("open columnar snapshot: %w", err), v.Close())
	}
	run := func() error {
		gotTables, err := sn.Tables()
		if err != nil {
			return fmt.Errorf("Tables: %w", err)
		}
		negZero := binary.BigEndian.AppendUint64(nil, math.Float64bits(math.Copysign(0, -1)))
		for _, table := range []uint64{1, 2} {
			if len(ms.rows[table]) > 0 && !slices.Contains(gotTables, table) {
				return colMismatch("Tables() = %v, missing table %d", gotTables, table)
			}
			if _, err := sn.Partitions(table); err != nil {
				return fmt.Errorf("Partitions(%d): %w", table, err)
			}
			if err := checkScanQuery(sn, ms, table, "full", ScanOptions{}); err != nil {
				return err
			}
			if err := checkScanQuery(sn, ms, table, "reverse", ScanOptions{Reverse: true}); err != nil {
				return err
			}
			if err := checkScanQuery(sn, ms, table, "equal-float-neg-zero", ScanOptions{
				Equal: []EqualFilter{{Column: 4, Payloads: [][]byte{negZero}}},
			}); err != nil {
				return err
			}
			if err := checkScanQuery(sn, ms, table, "equal-long-str-z", ScanOptions{
				Equal: []EqualFilter{{Column: 3, Payloads: [][]byte{[]byte(longPrefix64 + "z")}}},
			}); err != nil {
				return err
			}
		}
		return nil
	}
	err = run()
	sn.Close()
	return errors.Join(err, v.Close())
}

// crashBoundaries returns the VFS boundary indices of ops to crash at:
// boundary 0, boundary len(ops), every non-write metadata/sync boundary, and
// the first and last write of every contiguous run of writes to the same path.
func crashBoundaries(ops []vfs.Op) []int {
	if len(ops) == 0 {
		return []int{0}
	}
	out := make([]int, 0, len(ops)+1)
	out = append(out, 0)
	for i, op := range ops {
		if op.Kind != vfs.OpWrite {
			out = append(out, i+1)
			continue
		}
		prevSame := i > 0 && ops[i-1].Kind == vfs.OpWrite && ops[i-1].Path == op.Path
		nextSame := i+1 < len(ops) && ops[i+1].Kind == vfs.OpWrite && ops[i+1].Path == op.Path
		if !prevSame || !nextSame {
			out = append(out, i+1)
		}
	}
	return out
}
// checkStop crashes the recording at boundary b under all four deduplicated
// fates, opens the KV and Columnar Stores, verifies directory hygiene and
// monotonic durable LSNs, replays partial MemParts (colFlushed+1 .. kvLSN),
// checks the recovery oracle at kvLSN, and verifies post-crash writability.
func (cr *colRecording) checkStop(b int) error {
	minKV, minFlushed := cr.durableAt(b)
	checked := map[string]bool{}
	for _, f := range cr.fates(b) {
		var decided strings.Builder
		disk, err := cr.rec.Crash(b, func(i int, op vfs.Op) vfs.Fate {
			fate := f.crash(i, op)
			fmt.Fprintf(&decided, "%d:%t:%d;", i, fate.Keep, fate.Torn)
			return fate
		})
		if err != nil {
			return fmt.Errorf("seed %d boundary %d (%s): crash: %w", cr.seed, b, f.name, err)
		}
		if checked[decided.String()] {
			continue
		}
		checked[decided.String()] = true
		if err := cr.checkDisk(disk, minKV, minFlushed, b == 0 || b%16 == 0); err != nil {
			return fmt.Errorf("seed %d boundary %d/%d (%s): %w", cr.seed, b, len(cr.disk), f.name, err)
		}
	}
	return nil
}

func (cr *colRecording) checkDisk(disk *vfs.Mem, minKV, minFlushed uint64, checkTail bool) (retErr error) {
	h, err := openColHarness(disk, true, 1<<20)
	if err != nil {
		return fmt.Errorf("%w: open after crash: %w", errColMismatch, err)
	}
	defer func() {
		if h != nil {
			retErr = errors.Join(retErr, h.close())
		}
	}()

	if err := h.checkDirHygiene(); err != nil {
		return err
	}
	if h.lsn < minKV || h.lsn > uint64(len(cr.entries)) {
		return colMismatch("recovered kvLSN %d outside [%d, %d]", h.lsn, minKV, len(cr.entries))
	}
	if h.colFlushed < minFlushed || h.colFlushed > h.lsn {
		return colMismatch("recovered colFlushed %d outside [%d, %d]", h.colFlushed, minFlushed, h.lsn)
	}

	// Partial MemPart replay for entries already in KV but not flushed to .cpart.
	for lsn := h.colFlushed + 1; lsn <= h.lsn; lsn++ {
		if err := h.applyEntry(cr.entries[lsn-1], true); err != nil {
			return fmt.Errorf("%w: replay LSN %d: %w", errColMismatch, lsn, err)
		}
	}

	// Verify recovery oracle at recovered kvLSN.
	if err := h.checkRecoveryOracle(cr.snaps[h.lsn]); err != nil {
		return err
	}

	// Verify post-crash writability: apply the next entry on every stop, and
	// replay the full tail + checkpoint on sampled boundaries.
	if h.lsn < uint64(len(cr.entries)) {
		if checkTail {
			for lsn := h.lsn + 1; lsn <= uint64(len(cr.entries)); lsn++ {
				if err := h.applyEntry(cr.entries[lsn-1], false); err != nil {
					return fmt.Errorf("apply tail LSN %d: %w", lsn, err)
				}
			}
			if err := h.checkpoint(); err != nil {
				return err
			}
			if err := h.checkRecoveryOracle(cr.snaps[len(cr.entries)]); err != nil {
				return err
			}
		} else {
			nextLSN := h.lsn + 1
			if err := h.applyEntry(cr.entries[nextLSN-1], false); err != nil {
				return fmt.Errorf("apply next LSN %d after crash: %w", nextLSN, err)
			}
			if err := h.checkRecoveryOracle(cr.snaps[nextLSN]); err != nil {
				return err
			}
		}
	}
	err = h.close()
	h = nil
	return err
}

// TestColumnarCrashBoundaries records stateful runs on a real kv.EngineStore
// and columnar.Store over vfs.Recording, and crashes the disk across VFS
// boundaries under LoseUnsynced, KeepUnsynced, randomFate, and tornLastWrite.
func TestColumnarCrashBoundaries(t *testing.T) {
	seeds := []uint64{1, 2, 3}
	const opCount = 48
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			cr, err := recordColRun(seed, opCount, true)
			if err != nil {
				t.Fatalf("record run: %v", err)
			}
			if !cr.sawPartialMem {
				t.Fatalf("seed %d never flushed KV with colFlushed < kvLSN", seed)
			}
			if !cr.sawStep {
				t.Fatalf("seed %d never ran a merge or rewrite step", seed)
			}
			bs := crashBoundaries(cr.disk)
			if err := testworkers.Each(len(bs), func(i int) error { return cr.checkStop(bs[i]) }); err != nil {
				t.Fatal(err)
			}
			t.Logf("seed %d checked %d/%d VFS boundaries across %d entries", seed, len(bs), len(cr.disk)+1, len(cr.entries))
		})
	}
}

// TestPoolCacheEvictionUnderConcurrentScansAndSteps stresses a tiny chunk cache
// (1 KiB) with concurrent scans across varied ScanOptions and background merge
// and rewrite steps, verifying exact row parity and the cache byte bound.
func TestPoolCacheEvictionUnderConcurrentScansAndSteps(t *testing.T) {
	fsys := vfs.NewMem()
	h, err := openColHarness(fsys, true, 8<<10) // 1 KiB cache
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = h.close() }()

	md := newColModel()
	ops := genColOps(42, 60)
	var lsn uint64
	for _, op := range ops {
		if op.kind != colOpEntry {
			continue
		}
		lsn++
		e := colEntry{lsn: lsn, at: t0.Add(time.Duration(lsn) * time.Second), muts: op.muts}
		if err := h.applyEntry(e, false); err != nil {
			t.Fatalf("apply LSN %d: %v", lsn, err)
		}
		if err := md.apply(e); err != nil {
			t.Fatalf("model LSN %d: %v", lsn, err)
		}
		if lsn%6 == 0 {
			if err := h.checkpoint(); err != nil {
				t.Fatalf("checkpoint: %v", err)
			}
		}
	}
	if err := h.checkpoint(); err != nil {
		t.Fatalf("final checkpoint: %v", err)
	}
	snap := md.snap(lsn)

	// Plan a background step while readers concurrently scan through the tiny cache.
	st, err := h.cols.Plan(lsn)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if st != nil {
		defer st.Release()
	}

	v, err := h.kvStore.View()
	if err != nil {
		t.Fatalf("View: %v", err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			t.Errorf("close view: %v", err)
		}
	}()
	sn, err := h.cols.Snapshot(v, lsn)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer sn.Close()

	tasks := make([]func() error, 0, 9)
	if st != nil {
		tasks = append(tasks, func() error { return st.Run() })
	}
	for w := range 8 {
		worker := w
		tasks = append(tasks, func() error {
			for range 3 {
				if err := checkScanOracle(sn, h.pool, snap, false); err != nil {
					return fmt.Errorf("worker %d: %w", worker, err)
				}
			}
			return nil
		})
	}
	if err := testworkers.EachOn(len(tasks), len(tasks), func(i int) error { return tasks[i]() }); err != nil {
		t.Fatal(err)
	}
	if h.pool.Stats().CacheBytes > h.pool.cache.max {
		t.Fatalf("cache bytes %d exceeded max %d", h.pool.Stats().CacheBytes, h.pool.cache.max)
	}
}

// TestColumnarCrashModelDetectsMissingSync proves that omitting cols.Sync in
// BeforeFlush passes live checks but is caught by the VFS crash-boundary sweep.
func TestColumnarCrashModelDetectsMissingSync(t *testing.T) {
	cr, err := recordColRun(1, 32, false)
	if err != nil {
		t.Fatalf("live run without BeforeFlush sync unexpectedly failed: %v", err)
	}
	bs := crashBoundaries(cr.disk)
	err = testworkers.Each(len(bs), func(i int) error { return cr.checkStop(bs[i]) })
	if !errors.Is(err, errColMismatch) {
		t.Fatalf("crash sweep without BeforeFlush sync returned %v, want %v", err, errColMismatch)
	}
}

// TestColumnarModelDetectsFlushDropsRow proves the scan oracle catches
// defectFlushDropsARow.
func TestColumnarModelDetectsFlushDropsRow(t *testing.T) {
	testport.SetDefect(defectFlushDropsARow, true)
	defer testport.SetDefect(defectFlushDropsARow, false)

	_, err := recordColRun(1, 30, true)
	if !errors.Is(err, errColMismatch) {
		t.Fatalf("run with %s returned %v, want %v", defectFlushDropsARow, err, errColMismatch)
	}
}

// TestColumnarModelDetectsPartsStayOnDisk proves the directory hygiene check
// catches defectPartsStayOnDisk.
func TestColumnarModelDetectsPartsStayOnDisk(t *testing.T) {
	testport.SetDefect(defectPartsStayOnDisk, true)
	defer testport.SetDefect(defectPartsStayOnDisk, false)

	_, err := recordColRun(1, 35, true)
	if !errors.Is(err, errColMismatch) {
		t.Fatalf("run with %s returned %v, want %v", defectPartsStayOnDisk, err, errColMismatch)
	}
}
