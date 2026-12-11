//go:build osmiatest

package statemachine_test

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

const (
	umDir     = "state"
	umSegSize = 192 // 32B header + 8*(16B+4B) = 192B; drives frequent rotation and gen 0->1->2 compaction
)

// Pure 3-store reference model (does not call statemachine package logic).

type umStream struct {
	events  [][]byte
	deleted bitmap.RoaringBitmap
}

func (s *umStream) clone() *umStream {
	if s == nil {
		return nil
	}
	evs := make([][]byte, len(s.events))
	for i, e := range s.events {
		evs[i] = bytes.Clone(e)
	}
	return &umStream{events: evs, deleted: *s.deleted.Clone()}
}

type umColRow struct {
	row  columnar.Row
	cols map[uint32]bool
}

type UnifiedModel struct {
	lsn        logentry.LSN
	leaderTime time.Time
	catalog    logentry.LSN
	kv         map[string][]byte
	streams    map[uint64]*umStream
	cols       map[uint64][]umColRow
}

func NewUnifiedModel() *UnifiedModel {
	return &UnifiedModel{
		kv:      map[string][]byte{},
		streams: map[uint64]*umStream{},
		cols:    map[uint64][]umColRow{},
	}
}

func (m *UnifiedModel) Apply(lsn logentry.LSN, e logentry.Entry) error {
	m.lsn = lsn
	m.leaderTime = e.LeaderTime
	switch {
	case e.CatalogVersion > 0:
		m.catalog = e.CatalogVersion
	case slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog):
		m.catalog = lsn
	}

	changedStreams := map[uint64]bool{}
	for _, mu := range e.Mutations {
		switch mu := mu.(type) {
		case logentry.TablePut:
			m.kv[string(mu.Key)] = bytes.Clone(mu.Value)
		case logentry.TableDelete:
			delete(m.kv, string(mu.Key))
		case logentry.TableDeleteRange:
			for k := range m.kv {
				if k >= string(mu.Lower) && k < string(mu.Upper) {
					delete(m.kv, k)
				}
			}
		case logentry.StreamAppend:
			if len(mu.Events) > 0 {
				id := uint64(mu.Stream)
				st := m.streams[id]
				if st == nil {
					st = &umStream{}
					m.streams[id] = st
				}
				for _, ev := range mu.Events {
					st.events = append(st.events, bytes.Clone(ev))
				}
				changedStreams[id] = true
			}
		case logentry.StreamDelete:
			id := uint64(mu.Stream)
			if st := m.streams[id]; st != nil {
				for _, r := range mu.Ranges {
					st.deleted.AddRange(r.Start, r.End)
				}
				if mu.Drop {
					delete(m.streams, id)
				}
			}
			changedStreams[id] = true
		case logentry.ColumnarAppend:
			colSet := make(map[uint32]bool, len(mu.Columns))
			for _, c := range mu.Columns {
				colSet[c.ColumnID] = true
			}
			tenant := ""
			if mu.HasTenant {
				tenant = mu.Tenant
			}
			for j, raw := range mu.Rows {
				r := columnar.Row{
					Tenant: tenant,
					Time:   mu.Timestamps[j],
					Seq:    mu.FirstSeq + uint64(j),
					LSN:    uint64(lsn),
					Value:  bytes.Clone(raw),
				}
				m.cols[mu.TableID] = append(m.cols[mu.TableID], umColRow{row: r, cols: maps.Clone(colSet)})
			}
		case logentry.ColumnarDelete:
			m.cols[mu.TableID] = slices.DeleteFunc(m.cols[mu.TableID], func(r umColRow) bool {
				return r.row.LSN < uint64(lsn) && (!mu.HasTenant || r.row.Tenant == mu.Tenant)
			})
			if !mu.HasTenant {
				delete(m.kv, string(keyspace.ColumnarTableKey(mu.TableID)))
			}
		case logentry.ExpireColumnarParts:
			for _, p := range mu.Partitions {
				m.cols[mu.TableID] = slices.DeleteFunc(m.cols[mu.TableID], func(r umColRow) bool {
					return r.row.LSN < uint64(lsn) && logentry.PartitionDayOf(r.row.Time) == p.PartitionDay && r.row.Time <= p.MaxTimestamp
				})
			}
		case logentry.ColumnarAlterTable:
			m.kv[string(keyspace.ColumnarTableKey(mu.TableID))] = encodeModelLayout(mu)
			newCols := make(map[uint32]bool, len(mu.Columns))
			for _, c := range mu.Columns {
				newCols[c.ColumnID] = true
			}
			rows := m.cols[mu.TableID]
			for j := range rows {
				fields, err := decodeModelFields(rows[j].row.Value)
				if err != nil {
					return err
				}
				var v []byte
				for _, c := range mu.Columns {
					if p, ok := fields[c.ColumnID]; ok {
						v = field(v, uint64(c.ColumnID), p)
					} else if c.HasOriginDefault && !rows[j].cols[c.ColumnID] {
						v = field(v, uint64(c.ColumnID), c.OriginDefault)
					}
				}
				rows[j].row.Value = v
				rows[j].cols = maps.Clone(newCols)
			}
		}
	}

	for _, id := range slices.Sorted(maps.Keys(changedStreams)) {
		key := string(keyspace.StreamEndKey(id))
		if st := m.streams[id]; st != nil && len(st.events) > 0 {
			val := append(binary.BigEndian.AppendUint64(nil, uint64(len(st.events))), st.deleted.Encode()...)
			m.kv[key] = val
		} else {
			delete(m.kv, key)
		}
	}
	return nil
}

// encodeModelLayout encodes a ColumnarAlterTable into the canonical columnar_table
// (0x1d) KV value without calling columnar or statemachine internals.
func encodeModelLayout(a logentry.ColumnarAlterTable) []byte {
	const (
		version = 1
		indexed = 1
		origin  = 2
	)
	b := binary.AppendUvarint([]byte{version}, uint64(len(a.Columns)))
	for _, c := range a.Columns {
		b = binary.LittleEndian.AppendUint32(b, c.ColumnID)
		var flags byte
		if c.Indexed {
			flags |= indexed
		}
		if c.HasOriginDefault {
			flags |= origin
		}
		b = append(b, c.Kind, c.Scale, flags)
		if c.HasOriginDefault {
			b = binary.AppendUvarint(b, uint64(len(c.OriginDefault)))
			b = append(b, c.OriginDefault...)
		}
	}
	return b
}

func decodeModelFields(b []byte) (map[uint32][]byte, error) {
	out := map[uint32][]byte{}
	for len(b) > 0 {
		id, n := binary.Uvarint(b)
		if n <= 0 || id == 0 || id > math.MaxUint32 {
			return nil, fmt.Errorf("invalid field column ID")
		}
		b = b[n:]
		lv, n := binary.Uvarint(b)
		if n <= 0 {
			return nil, fmt.Errorf("invalid field length")
		}
		b = b[n:]
		if lv == 0 {
			continue
		}
		sz := lv - 1
		if sz > uint64(len(b)) {
			return nil, fmt.Errorf("truncated field payload")
		}
		out[uint32(id)] = bytes.Clone(b[:sz])
		b = b[sz:]
	}
	return out, nil
}

type UnifiedSnap struct {
	lsn        logentry.LSN
	leaderTime time.Time
	catalog    logentry.LSN
	kv         map[string][]byte
	streams    map[uint64]*umStream
	cols       map[uint64][]columnar.Row
}

func (m *UnifiedModel) Snapshot() UnifiedSnap {
	kvCopy := make(map[string][]byte, len(m.kv))
	for k, v := range m.kv {
		kvCopy[k] = bytes.Clone(v)
	}
	stCopy := make(map[uint64]*umStream, len(m.streams))
	for id, st := range m.streams {
		if len(st.events) > 0 {
			stCopy[id] = st.clone()
		}
	}
	colCopy := make(map[uint64][]columnar.Row, len(m.cols))
	for table, rows := range m.cols {
		if len(rows) == 0 {
			continue
		}
		rs := make([]columnar.Row, len(rows))
		for i, r := range rows {
			rs[i] = r.row
			rs[i].Value = bytes.Clone(r.row.Value)
		}
		slices.SortFunc(rs, func(a, b columnar.Row) int {
			if c := cmp.Compare(logentry.PartitionDayOf(a.Time), logentry.PartitionDayOf(b.Time)); c != 0 {
				return c
			}
			if c := strings.Compare(a.Tenant, b.Tenant); c != 0 {
				return c
			}
			if c := cmp.Compare(a.Time, b.Time); c != 0 {
				return c
			}
			return cmp.Compare(a.Seq, b.Seq)
		})
		colCopy[table] = rs
	}
	return UnifiedSnap{
		lsn:        m.lsn,
		leaderTime: m.leaderTime,
		catalog:    m.catalog,
		kv:         kvCopy,
		streams:    stCopy,
		cols:       colCopy,
	}
}

// Digest computes the 4-domain SHA-256 state digest directly from s,
// independently of statemachine.Machine.Digest and (*statemachine.View).Digest.
func (s UnifiedSnap) Digest() statemachine.Digest {
	h := sha256.New()
	var buf [8]byte
	wUint := func(v uint64) {
		binary.BigEndian.PutUint64(buf[:], v)
		h.Write(buf[:])
	}
	wBytes := func(b []byte) {
		wUint(uint64(len(b)))
		h.Write(b)
	}

	const (
		domHeader   = 1
		domKV       = 2
		domStream   = 3
		domColumnar = 4
		endMark     = 0
		itemMark    = 1
	)

	wUint(domHeader)
	wUint(uint64(s.lsn))
	wUint(uint64(s.leaderTime.Unix()))
	wUint(uint64(s.leaderTime.Nanosecond()))
	wUint(uint64(s.catalog))

	wUint(domKV)
	for _, k := range slices.Sorted(maps.Keys(s.kv)) {
		wUint(itemMark)
		wBytes([]byte(k))
		wBytes(s.kv[k])
	}
	wUint(endMark)

	wUint(domStream)
	for _, id := range slices.Sorted(maps.Keys(s.streams)) {
		st := s.streams[id]
		wUint(itemMark)
		wUint(id)
		for pos, ev := range st.events {
			if st.deleted.Contains(uint64(pos)) {
				continue
			}
			wUint(itemMark)
			wUint(uint64(pos))
			wBytes(ev)
		}
		wUint(endMark)
	}
	wUint(endMark)

	wUint(domColumnar)
	for _, table := range slices.Sorted(maps.Keys(s.cols)) {
		for _, r := range s.cols[table] {
			wUint(itemMark)
			wUint(table)
			wBytes([]byte(r.Tenant))
			wUint(uint64(r.Time))
			wUint(r.Seq)
			wUint(r.LSN)
			wBytes(r.Value)
		}
	}
	wUint(endMark)

	var d statemachine.Digest
	h.Sum(d[:0])
	return d
}

func isBookkeepingKey(key []byte) bool {
	return bytes.HasPrefix(key, keys.ColumnarPart.Tag()) || bytes.HasPrefix(key, keys.ColumnarTombstone.Tag())
}

// Columnar schema & rich value generators (special FLOAT64 + >64B strings).

var (
	umKindFloat64 = uint8(internalv1.TypeKind_TYPE_KIND_FLOAT64)
	umKindBytes   = uint8(internalv1.TypeKind_TYPE_KIND_BYTES)
	umKindUUID    = uint8(internalv1.TypeKind_TYPE_KIND_UUID)
	umLongPrefix  = strings.Repeat("p", 64)
	umRichStrings = []string{
		"",
		"s0",
		"s1",
		umLongPrefix + "a",
		umLongPrefix + "b",
		umLongPrefix + "z",
	}
	umRichFloats = []float64{
		math.Copysign(0, -1), // -0.0
		0.0,                  // +0.0
		-12.5,
		42.25,
		math.Inf(1),
		math.Inf(-1),
		math.NaN(),
	}
)

type umTableSchema struct {
	tableID   uint64
	hasTenant bool
	cols      []logentry.ColumnarAlterColumn
	nextColID uint32
	nextSeq   uint64
}

func newUMTableSchema(tableID uint64, hasTenant bool) *umTableSchema {
	return &umTableSchema{
		tableID:   tableID,
		hasTenant: hasTenant,
		cols: []logentry.ColumnarAlterColumn{
			{ColumnID: 1, Kind: kindTimestamp},
			{ColumnID: 2, Kind: kindString, Indexed: true},
			{ColumnID: 3, Kind: umKindFloat64, Indexed: true},
			{ColumnID: 4, Kind: kindInt64},
			{ColumnID: 5, Kind: umKindUUID, Indexed: true},
		},
		nextColID: 6,
		nextSeq:   1,
	}
}

func (s *umTableSchema) buildAppend(r *rand.Rand, tenant string, day int32, nRows int, sentinel string) logentry.ColumnarAppend {
	if !s.hasTenant {
		tenant = ""
	}
	a := logentry.ColumnarAppend{
		TableID:           s.tableID,
		PartitionDay:      day,
		HasTenant:         s.hasTenant,
		Tenant:            tenant,
		TimeIndexColumnID: 1,
		FirstSeq:          s.nextSeq,
	}
	s.nextSeq += uint64(nRows)
	for _, c := range s.cols {
		a.Columns = append(a.Columns, logentry.ColumnarColumnSpec{
			ColumnID: c.ColumnID,
			Kind:     c.Kind,
			Nullable: c.ColumnID != 1,
			Scale:    c.Scale,
			Indexed:  c.Indexed,
		})
	}
	for i := range nRows {
		ts := int64(day)*logentry.MicrosPerDay + int64(r.IntN(86000))*1_000_000 + int64(i)
		a.Timestamps = append(a.Timestamps, ts)
		var row []byte
		for _, c := range s.cols {
			if c.ColumnID == 1 {
				row = field(row, 1, binary.AppendVarint(nil, ts))
				continue
			}
			if sentinel != "" && c.Kind == kindString && i == 0 {
				row = field(row, uint64(c.ColumnID), []byte(sentinel))
				continue
			}
			if r.IntN(5) == 0 {
				continue // NULL
			}
			switch c.Kind {
			case kindString:
				row = field(row, uint64(c.ColumnID), []byte(umRichStrings[r.IntN(len(umRichStrings))]))
			case umKindFloat64:
				f := umRichFloats[r.IntN(len(umRichFloats))]
				row = field(row, uint64(c.ColumnID), binary.BigEndian.AppendUint64(nil, math.Float64bits(f)))
			case kindInt64:
				row = field(row, uint64(c.ColumnID), binary.AppendVarint(nil, int64(r.IntN(200))-100))
			case umKindUUID:
				u := make([]byte, 16)
				u[15] = byte(r.IntN(4))
				row = field(row, uint64(c.ColumnID), u)
			case umKindBytes:
				row = field(row, uint64(c.ColumnID), []byte{byte(r.IntN(8)), byte(r.IntN(8))})
			}
		}
		a.Rows = append(a.Rows, row)
	}
	return a
}

func (s *umTableSchema) alter(mode int, r *rand.Rand) logentry.ColumnarAlterTable {
	a := logentry.ColumnarAlterTable{TableID: s.tableID}
	switch mode {
	case 0: // ADD COLUMN with empty []byte{} OriginDefault (distinct from NULL)
		c := logentry.ColumnarAlterColumn{
			ColumnID:         s.nextColID,
			Kind:             kindString,
			HasOriginDefault: true,
			OriginDefault:    []byte{},
		}
		s.nextColID++
		s.cols = append(s.cols, c)
	case 1: // ADD COLUMN with NULL (HasOriginDefault == false)
		c := logentry.ColumnarAlterColumn{
			ColumnID:         s.nextColID,
			Kind:             umKindBytes,
			HasOriginDefault: false,
		}
		s.nextColID++
		s.cols = append(s.cols, c)
	case 2: // ADD COLUMN with non-empty OriginDefault
		c := logentry.ColumnarAlterColumn{
			ColumnID:         s.nextColID,
			Kind:             kindInt64,
			HasOriginDefault: true,
			OriginDefault:    binary.AppendVarint(nil, int64(r.IntN(50)+1)),
		}
		s.nextColID++
		s.cols = append(s.cols, c)
	default: // DROP a non-time-index column (keeping col 2 & 3 when possible)
		var droppable []int
		for i := 1; i < len(s.cols); i++ {
			if s.cols[i].ColumnID != 2 && s.cols[i].ColumnID != 3 {
				droppable = append(droppable, i)
			}
		}
		if len(droppable) == 0 && len(s.cols) > 2 {
			droppable = []int{len(s.cols) - 1}
		}
		if len(droppable) > 0 {
			idx := droppable[r.IntN(len(droppable))]
			a.DroppedColumnIDs = []uint32{s.cols[idx].ColumnID}
			s.cols = slices.Delete(s.cols, idx, idx+1)
		} else {
			c := logentry.ColumnarAlterColumn{
				ColumnID:         s.nextColID,
				Kind:             kindString,
				HasOriginDefault: true,
				OriginDefault:    []byte("def"),
			}
			s.nextColID++
			s.cols = append(s.cols, c)
		}
	}
	a.Columns = slices.Clone(s.cols)
	return a
}

// verifyUnifiedView checks KV forward/reverse/cursor scans, StreamRoot/StreamEvent,
// Columnar scans (including Equal on >64B strings & special FLOAT64), CatalogVersion,
// and v.Digest() against snap and wantDigest.
func verifyUnifiedView(v *statemachine.View, snap UnifiedSnap, wantDigest statemachine.Digest, streamIDs []uint64, tableIDs []uint64) error {
	if v.LSN() != snap.lsn {
		return fmt.Errorf("View.LSN() = %d, want %d", v.LSN(), snap.lsn)
	}
	if !v.LeaderTime().Equal(snap.leaderTime) {
		return fmt.Errorf("View.LeaderTime() = %v, want %v", v.LeaderTime(), snap.leaderTime)
	}
	if v.CatalogVersion() != snap.catalog {
		return fmt.Errorf("View.CatalogVersion() = %d, want %d", v.CatalogVersion(), snap.catalog)
	}
	gotDig, err := v.Digest()
	if err != nil {
		return fmt.Errorf("View.Digest() at LSN %d: %w", snap.lsn, err)
	}
	if gotDig != wantDigest {
		return fmt.Errorf("View.Digest() at LSN %d = %s, want %s", snap.lsn, gotDig, wantDigest)
	}
	if modelDig := snap.Digest(); modelDig != wantDigest {
		return fmt.Errorf("UnifiedSnap.Digest() at LSN %d = %s, want %s", snap.lsn, modelDig, wantDigest)
	}

	// KV forward scan (!ownKey).
	gotKV := map[string][]byte{}
	var fwdKeys []string
	if err := v.Scan(nil, nil, func(k, val []byte) error {
		if isBookkeepingKey(k) {
			return nil
		}
		ks := string(k)
		gotKV[ks] = bytes.Clone(val)
		fwdKeys = append(fwdKeys, ks)
		return nil
	}); err != nil {
		return fmt.Errorf("View.Scan at LSN %d: %w", snap.lsn, err)
	}
	if len(gotKV) != len(snap.kv) {
		return fmt.Errorf("View KV count at LSN %d = %d, want %d", snap.lsn, len(gotKV), len(snap.kv))
	}
	for k, wantV := range snap.kv {
		gotV, ok := gotKV[k]
		if !ok || !bytes.Equal(gotV, wantV) {
			return fmt.Errorf("View KV[%x] at LSN %d = (%x, %t), want %x", k, snap.lsn, gotV, ok, wantV)
		}
	}

	// KV reverse scan matches reverse of forward scan.
	var revKeys []string
	if err := v.ScanReverse(nil, nil, func(k, val []byte) error {
		if isBookkeepingKey(k) {
			return nil
		}
		ks := string(k)
		if !bytes.Equal(val, snap.kv[ks]) {
			return fmt.Errorf("View.ScanReverse[%x] value mismatch", k)
		}
		revKeys = append(revKeys, ks)
		return nil
	}); err != nil {
		return fmt.Errorf("View.ScanReverse at LSN %d: %w", snap.lsn, err)
	}
	slices.Reverse(revKeys)
	if !slices.Equal(revKeys, fwdKeys) {
		return fmt.Errorf("View.ScanReverse keys at LSN %d != reverse of Scan", snap.lsn)
	}

	// KV Cursor forward + reverse + point Get checks.
	cur, err := v.Cursor()
	if err != nil {
		return fmt.Errorf("View.Cursor at LSN %d: %w", snap.lsn, err)
	}
	var curKeys []string
	if err := cur.Scan(nil, nil, func(k, val []byte) error {
		if isBookkeepingKey(k) {
			return nil
		}
		ks := string(k)
		if !bytes.Equal(val, snap.kv[ks]) {
			return fmt.Errorf("Cursor.Scan[%x] value mismatch", k)
		}
		curKeys = append(curKeys, ks)
		return nil
	}); err != nil {
		_ = cur.Close()
		return fmt.Errorf("Cursor.Scan at LSN %d: %w", snap.lsn, err)
	}
	if !slices.Equal(curKeys, fwdKeys) {
		_ = cur.Close()
		return fmt.Errorf("Cursor.Scan keys at LSN %d != View.Scan keys", snap.lsn)
	}
	var curRev []string
	if err := cur.ScanReverse(nil, nil, func(k, _ []byte) error {
		if isBookkeepingKey(k) {
			return nil
		}
		curRev = append(curRev, string(k))
		return nil
	}); err != nil {
		_ = cur.Close()
		return fmt.Errorf("Cursor.ScanReverse at LSN %d: %w", snap.lsn, err)
	}
	slices.Reverse(curRev)
	if !slices.Equal(curRev, fwdKeys) {
		_ = cur.Close()
		return fmt.Errorf("Cursor.ScanReverse keys at LSN %d != reverse of Scan", snap.lsn)
	}
	if err := cur.Close(); err != nil {
		return fmt.Errorf("Cursor.Close at LSN %d: %w", snap.lsn, err)
	}

	// StreamRoot and StreamEvent checks (live, deleted endpoints, dropped/unborn).
	for _, id := range streamIDs {
		st := snap.streams[id]
		gotRoot, found, err := v.StreamRoot(logentry.StreamID(id))
		if err != nil {
			return fmt.Errorf("View.StreamRoot(%d) at LSN %d: %w", id, snap.lsn, err)
		}
		wantFound := st != nil && len(st.events) > 0
		if found != wantFound {
			return fmt.Errorf("View.StreamRoot(%d) found = %t, want %t at LSN %d", id, found, wantFound, snap.lsn)
		}
		if !wantFound {
			if _, err := v.StreamEvent(logentry.StreamID(id), 0); !errors.Is(err, statemachine.ErrNoEvent) {
				return fmt.Errorf("View.StreamEvent(%d, 0) on absent stream = %w, want ErrNoEvent", id, err)
			}
			continue
		}
		if gotRoot.End != uint64(len(st.events)) {
			return fmt.Errorf("View.StreamRoot(%d).End = %d, want %d", id, gotRoot.End, len(st.events))
		}
		if !bytes.Equal(gotRoot.Deleted.Encode(), st.deleted.Encode()) {
			return fmt.Errorf("View.StreamRoot(%d).Deleted encoding mismatch at LSN %d", id, snap.lsn)
		}
		for pos := uint64(0); pos < gotRoot.End; pos++ {
			ev, err := v.StreamEvent(logentry.StreamID(id), pos)
			if st.deleted.Contains(pos) {
				if !errors.Is(err, statemachine.ErrNoEvent) {
					return fmt.Errorf("View.StreamEvent(%d, %d) deleted = (%x, %w), want ErrNoEvent", id, pos, ev, err)
				}
			} else {
				if err != nil {
					return fmt.Errorf("View.StreamEvent(%d, %d): %w", id, pos, err)
				}
				if !bytes.Equal(ev, st.events[pos]) {
					return fmt.Errorf("View.StreamEvent(%d, %d) = %x, want %x", id, pos, ev, st.events[pos])
				}
			}
		}
		if _, err := v.StreamEvent(logentry.StreamID(id), gotRoot.End); !errors.Is(err, statemachine.ErrNoEvent) {
			return fmt.Errorf("View.StreamEvent(%d, end=%d) = %w, want ErrNoEvent", id, gotRoot.End, err)
		}
	}

	// Columnar scans (full forward, reverse, and filtered ScanColumnar).
	for _, tid := range tableIDs {
		wantRows := snap.cols[tid]
		var gotRows []columnar.Row
		if err := v.Columnar().Scan(tid, columnar.ScanOptions{}, func(r columnar.Row) error {
			r.Value = bytes.Clone(r.Value)
			gotRows = append(gotRows, r)
			return nil
		}); err != nil {
			return fmt.Errorf("View.Columnar.Scan(%d) at LSN %d: %w", tid, snap.lsn, err)
		}
		if len(gotRows) != len(wantRows) {
			return fmt.Errorf("View.Columnar.Scan(%d) at LSN %d got %d rows, want %d", tid, snap.lsn, len(gotRows), len(wantRows))
		}
		for i := range wantRows {
			g, w := gotRows[i], wantRows[i]
			if g.Tenant != w.Tenant || g.Time != w.Time || g.Seq != w.Seq || g.LSN != w.LSN || !bytes.Equal(g.Value, w.Value) {
				return fmt.Errorf("View.Columnar.Scan(%d)[%d] at LSN %d = %+v, want %+v", tid, i, snap.lsn, g, w)
			}
		}

		// Reverse scan check.
		var revCount int
		if err := v.Columnar().Scan(tid, columnar.ScanOptions{Reverse: true}, func(r columnar.Row) error {
			idx := len(wantRows) - 1 - revCount
			if idx < 0 {
				return fmt.Errorf("reverse scan yielded extra row")
			}
			w := wantRows[idx]
			if r.Tenant != w.Tenant || r.Time != w.Time || r.Seq != w.Seq || !bytes.Equal(r.Value, w.Value) {
				return fmt.Errorf("reverse scan mismatch at %d: got %+v, want %+v", revCount, r, w)
			}
			revCount++
			return nil
		}); err != nil {
			return fmt.Errorf("View.Columnar.ScanReverse(%d) at LSN %d: %w", tid, snap.lsn, err)
		}
		if revCount != len(wantRows) {
			return fmt.Errorf("View.Columnar.ScanReverse(%d) got %d rows, want %d", tid, revCount, len(wantRows))
		}

		// ScanColumnar Equal filter over >64B string and -0.0 FLOAT64 (hint must never drop matching rows).
		if len(wantRows) > 0 {
			longTarget := []byte(umLongPrefix + "a")
			negZero := binary.BigEndian.AppendUint64(nil, math.Float64bits(math.Copysign(0, -1)))
			for _, tc := range []struct {
				col     uint32
				payload []byte
			}{
				{2, longTarget},
				{3, negZero},
			} {
				wantMatches := 0
				for _, r := range wantRows {
					fs, err := decodeModelFields(r.Value)
					if err == nil {
						if p, ok := fs[tc.col]; ok && bytes.Equal(p, tc.payload) {
							wantMatches++
						}
					}
				}
				gotMatches := 0
				err := v.ScanColumnar(statemachine.ColumnarRead{
					Table:   tid,
					TimeMin: math.MinInt64,
					TimeMax: math.MaxInt64,
					Equal:   map[uint32][][]byte{tc.col: {tc.payload}},
				}, func(b statemachine.ColumnarBatch) error {
					for _, val := range b.Values {
						fs, err := decodeModelFields(val)
						if err == nil {
							if p, ok := fs[tc.col]; ok && bytes.Equal(p, tc.payload) {
								gotMatches++
							}
						}
					}
					return nil
				})
				if err != nil {
					return fmt.Errorf("View.ScanColumnar(%d, col=%d): %w", tid, tc.col, err)
				}
				if gotMatches != wantMatches {
					return fmt.Errorf("View.ScanColumnar(%d, col=%d) matched %d rows, want %d", tid, tc.col, gotMatches, wantMatches)
				}
			}
		}
	}
	return nil
}

// crossSectionFS wraps a *vfs.Mem and captures a CoW mem.Clone() snapshot on
// every <dir>/kv directory Sync after a .manifest rename, and on every Remove
// in <dir>/streams or <dir>/columnar (post-reclaim states).
type crossSection struct {
	label string
	sig   string
	disk  *vfs.Mem
}

type crossSectionFS struct {
	vfs.FS
	mem    *vfs.Mem
	kvDir  string
	stDir  string
	colDir string

	mu              sync.Mutex
	manifestRenamed bool
	sections        []crossSection
}

func newCrossSectionFS(mem *vfs.Mem, rootDir string) *crossSectionFS {
	return &crossSectionFS{
		FS:     mem,
		mem:    mem,
		kvDir:  filepath.Clean(filepath.Join(rootDir, "kv")),
		stDir:  filepath.Clean(filepath.Join(rootDir, "streams")),
		colDir: filepath.Clean(filepath.Join(rootDir, "columnar")),
	}
}

func (c *crossSectionFS) capture(label string) {
	snap := c.mem.Clone()
	sig := diskSignature(snap, umDir)
	c.mu.Lock()
	c.sections = append(c.sections, crossSection{label: label, sig: sig, disk: snap})
	c.mu.Unlock()
}

func (c *crossSectionFS) Rename(oldname, newname string) error {
	err := c.FS.Rename(oldname, newname)
	if err == nil && filepath.Clean(filepath.Dir(newname)) == c.kvDir && strings.HasSuffix(newname, ".manifest") {
		c.mu.Lock()
		c.manifestRenamed = true
		c.mu.Unlock()
	}
	return err
}

func (c *crossSectionFS) Remove(name string) error {
	err := c.FS.Remove(name)
	if err == nil {
		clean := filepath.Clean(name)
		if strings.HasPrefix(clean, c.stDir+string(filepath.Separator)) || strings.HasPrefix(clean, c.colDir+string(filepath.Separator)) {
			c.capture("post-reclaim-remove:" + filepath.Base(clean))
		}
	}
	return err
}

func (c *crossSectionFS) OpenDir(name string) (vfs.Dir, error) {
	d, err := c.FS.OpenDir(name)
	if err != nil {
		return nil, err
	}
	return &crossSectionDir{Dir: d, parent: c, path: filepath.Clean(name)}, nil
}

type crossSectionDir struct {
	vfs.Dir
	parent *crossSectionFS
	path   string
}

func (d *crossSectionDir) Sync() error {
	if err := d.Dir.Sync(); err != nil {
		return err
	}
	if d.path == d.parent.kvDir {
		d.parent.mu.Lock()
		fire := d.parent.manifestRenamed
		d.parent.manifestRenamed = false
		d.parent.mu.Unlock()
		if fire {
			d.parent.capture("kv-manifest-sync")
		}
	}
	return nil
}

// diskSignature hashes all paths and file contents under dir in sorted order.
func diskSignature(fsys vfs.FS, dir string) string {
	h := sha256.New()
	var walk func(p string)
	walk = func(p string) {
		names, err := fsys.List(p)
		if err != nil {
			return
		}
		for _, n := range names {
			full := filepath.Join(p, n)
			info, err := fsys.Stat(full)
			if err != nil {
				continue
			}
			if info.IsDir() {
				h.Write([]byte("D:" + full + "\n"))
				walk(full)
				continue
			}
			data, err := vfs.ReadFile(fsys, full)
			if err != nil {
				continue
			}
			var lenBuf [8]byte
			binary.BigEndian.PutUint64(lenBuf[:], uint64(len(data)))
			h.Write([]byte("F:" + full + ":"))
			h.Write(lenBuf[:])
			h.Write(data)
		}
	}
	walk(dir)
	return hex.EncodeToString(h.Sum(nil))
}

// diskContainsBytes scans every file under dir on fsys and returns all file
// paths whose raw contents contain needle.
func diskContainsBytes(fsys vfs.FS, dir string, needle []byte) ([]string, error) {
	var hits []string
	var walk func(p string) error
	walk = func(p string) error {
		names, err := fsys.List(p)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		for _, n := range names {
			full := filepath.Join(p, n)
			info, err := fsys.Stat(full)
			if err != nil {
				return err
			}
			if info.IsDir() {
				if err := walk(full); err != nil {
					return err
				}
				continue
			}
			data, err := vfs.ReadFile(fsys, full)
			if err != nil {
				return err
			}
			if bytes.Contains(data, needle) {
				hits = append(hits, full)
			}
		}
		return nil
	}
	err := walk(dir)
	return hits, err
}

// checkDiskHygiene verifies post-Open directory hygiene across columnar/ and streams/:
// zero .tmp files, zero orphan .cpart files, zero stale dropped stream dirs, and
// zero duplicate .seg generations for the same first position.
func checkDiskHygiene(fsys vfs.FS, dir string, m *statemachine.Machine) error {
	tables, _ := m.Layers()
	liveParts := map[string]bool{}
	if err := tables.Scan(keys.ColumnarPart.Tag(), keys.ColumnarPart.End(), func(key, value []byte) error {
		p, err := columnar.DecodePart(key, value)
		if err != nil {
			return err
		}
		liveParts[p.Name()] = true
		return nil
	}); err != nil {
		return fmt.Errorf("scan live columnar parts: %w", err)
	}
	colDir := filepath.Join(dir, "columnar")
	if colNames, err := fsys.List(colDir); err == nil {
		for _, n := range colNames {
			if strings.HasSuffix(n, ".tmp") {
				return fmt.Errorf("orphan columnar temp file %q after Open", n)
			}
			if strings.HasSuffix(n, ".cpart") && !liveParts[n] {
				return fmt.Errorf("orphan columnar part %q not named by KV after Open", n)
			}
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("list columnar dir: %w", err)
	} else if len(liveParts) > 0 {
		return fmt.Errorf("columnar dir missing while KV names %d parts", len(liveParts))
	}

	liveStreams := map[uint64]bool{}
	if err := tables.Scan(keys.StreamEnd.Tag(), keys.StreamEnd.End(), func(key, _ []byte) error {
		id, err := keyspace.DecodeStreamEndKey(key)
		if err != nil {
			return err
		}
		liveStreams[id] = true
		return nil
	}); err != nil {
		return fmt.Errorf("scan live stream ends: %w", err)
	}
	stDir := filepath.Join(dir, "streams")
	if stDirs, err := fsys.List(stDir); err == nil {
		for _, d := range stDirs {
			if strings.Contains(d, ".") {
				return fmt.Errorf("stale dropped/temp stream dir %q after Open", d)
			}
			id, err := strconv.ParseUint(d, 10, 64)
			if err != nil || !liveStreams[id] {
				return fmt.Errorf("orphan stream dir %q not named by stream_end after Open", d)
			}
			files, err := fsys.List(filepath.Join(stDir, d))
			if err != nil {
				return fmt.Errorf("list stream %s dir: %w", d, err)
			}
			seenFirst := map[string]string{}
			for _, f := range files {
				if strings.HasSuffix(f, ".tmp") {
					return fmt.Errorf("orphan stream temp file %s/%s after Open", d, f)
				}
				if base, ok := strings.CutSuffix(f, ".seg"); ok {
					first, _, ok := strings.Cut(base, "-")
					if !ok {
						return fmt.Errorf("malformed segment name %s/%s", d, f)
					}
					if prev, dup := seenFirst[first]; dup {
						return fmt.Errorf("duplicate segment generation for stream %s pos %s: %s and %s", d, first, prev, f)
					}
					seenFirst[first] = f
				}
			}
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("list streams dir: %w", err)
	}
	return nil
}

// kvRowKey builds a valid TableRow key in group tableID so large values group together.
func kvRowKey(tableID uint64, suffix string) []byte {
	k, err := keyspace.TableRowKey(tableID, keyspace.Tenant{}, []keyspace.Value{keyspace.String(suffix)})
	if err != nil {
		panic(err)
	}
	return k
}

type pinnedView struct {
	v          *statemachine.View
	snap       UnifiedSnap
	wantDigest statemachine.Digest
}

type umCoverage struct {
	sawSplitFlush              bool
	sawValueFile               bool
	sawValueRewrite            bool
	sawMultiGenSeg             bool
	sawStreamDropWhilePinned   bool
	sawSoloTenantUnlink        bool
	sawMixedTenantTombstone    bool
	sawExpire                  bool
	sawAlterEmptyDefault       bool
	sawWholeTableClearedLayout bool
	sawDataShardCatalogOnly    bool
	sawRejectedInvalid         bool
	sawStepCommitOK            bool
	sawStepCommitRetired       bool
}

type umRunResult struct {
	entries  [][]byte
	decoded  []logentry.Entry
	cov      umCoverage
	sections []crossSection
}

// runUnifiedDriver runs the deterministic 15-operation 3-store workload inside
// its own synctest bubble and returns the committed WAL and captured cross-sections.
func runUnifiedDriver(t *testing.T, seed uint64, randomOps int, doQuiescence bool) umRunResult {
	t.Helper()
	var res umRunResult
	synctest.Test(t, func(t *testing.T) {
		r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
		mem := vfs.NewMem()
		csfs := newCrossSectionFS(mem, umDir)

		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := backgroundtest.New(t, v)
		m, err := statemachine.Open(csfs, umDir, statemachine.Options{
			Tables:            kv.Options{Clock: v, Executor: ex},
			StreamSegmentSize: umSegSize,
		})
		if err != nil {
			t.Fatalf("Open(seed=%d): %v", seed, err)
		}
		defer func() {
			if m != nil {
				if err := m.Close(); err != nil {
					t.Errorf("Close(seed=%d): %v", seed, err)
				}
			}
		}()

		model := NewUnifiedModel()
		var commits [][]byte
		var decoded []logentry.Entry
		var cov umCoverage
		curTime := t0
		var lsn logentry.LSN

		allStreams := []uint64{1, 2, 3, 4, 99} // 99 stays unborn
		allTables := []uint64{10, 11}
		schemas := map[uint64]*umTableSchema{
			10: newUMTableSchema(10, true),
			11: newUMTableSchema(11, false),
		}
		day0 := rowsDay
		day1 := rowsDay + 1

		// Anchor + sliding ring of up to 6 PinnedViews.
		var anchor *pinnedView
		var ring []*pinnedView
		closeAllViews := func() {
			if anchor != nil {
				if err := verifyUnifiedView(anchor.v, anchor.snap, anchor.wantDigest, allStreams, allTables); err != nil {
					t.Fatalf("anchor view before close: %v", err)
				}
				closeView(t, anchor.v)
				anchor = nil
			}
			for _, pv := range ring {
				if err := verifyUnifiedView(pv.v, pv.snap, pv.wantDigest, allStreams, allTables); err != nil {
					t.Fatalf("ring view before close: %v", err)
				}
				closeView(t, pv.v)
			}
			ring = nil
		}
		defer closeAllViews()

		pinCurrentView := func(asAnchor bool) {
			v := view(t, m)
			d, err := m.Digest()
			if err != nil {
				t.Fatalf("Machine.Digest before pin: %v", err)
			}
			pv := &pinnedView{v: v, snap: model.Snapshot(), wantDigest: d}
			if asAnchor {
				if anchor != nil {
					if err := verifyUnifiedView(anchor.v, anchor.snap, anchor.wantDigest, allStreams, allTables); err != nil {
						t.Fatalf("rotating anchor view: %v", err)
					}
					closeView(t, anchor.v)
				}
				anchor = pv
				return
			}
			if len(ring) >= 5 {
				old := ring[0]
				ring = ring[1:]
				if err := verifyUnifiedView(old.v, old.snap, old.wantDigest, allStreams, allTables); err != nil {
					t.Fatalf("evicting ring view at LSN %d: %v", old.snap.lsn, err)
				}
				closeView(t, old.v)
			}
			ring = append(ring, pv)
		}

		verifyAllPinned := func() {
			if anchor != nil {
				if err := verifyUnifiedView(anchor.v, anchor.snap, anchor.wantDigest, allStreams, allTables); err != nil {
					t.Fatalf("anchor view check at live LSN %d: %v", lsn, err)
				}
			}
			for _, pv := range ring {
				if err := verifyUnifiedView(pv.v, pv.snap, pv.wantDigest, allStreams, allTables); err != nil {
					t.Fatalf("ring view check at live LSN %d: %v", lsn, err)
				}
			}
		}

		applyEntry := func(e logentry.Entry) {
			t.Helper()
			if e.LeaderTime.IsZero() {
				curTime = curTime.Add(time.Millisecond)
				e.LeaderTime = curTime
			} else {
				curTime = e.LeaderTime
			}
			lsn++
			raw := mustEncode(t, e)
			if err := m.Apply(lsn, raw); err != nil {
				t.Fatalf("Apply LSN %d: %v", lsn, err)
			}
			if err := model.Apply(lsn, e); err != nil {
				t.Fatalf("UnifiedModel.Apply LSN %d: %v", lsn, err)
			}
			commits = append(commits, raw)
			decoded = append(decoded, e)
			gotDig := digest(t, m)
			wantDig := model.Snapshot().Digest()
			if gotDig != wantDig {
				t.Fatalf("LSN %d: Machine.Digest %s != UnifiedModel.Digest %s", lsn, gotDig, wantDig)
			}
		}

		streamEnd := func(id uint64) uint64 {
			if st := model.streams[id]; st != nil {
				return uint64(len(st.events))
			}
			return 0
		}

		checkSplitFlush := func() {
			ex.RunUntilQuiet()
			ckptLSN, err := m.CheckpointLSN()
			if err != nil {
				t.Fatalf("CheckpointLSN: %v", err)
			}
			tables, _ := m.Layers()
			rawApp, err := tables.DurableApplied()
			if err != nil {
				t.Fatalf("DurableApplied: %v", err)
			}
			if len(rawApp) > 0 && ckptLSN < m.AppliedLSN() {
				var rec internalv1.AppliedRecord
				if err := protoUnmarshal(rawApp, &rec); err == nil && logentry.LSN(rec.GetColumnarFlushedLsn()) < logentry.LSN(rec.GetLsn()) {
					cov.sawSplitFlush = true
				}
			}
		}

		// --- Deterministic preamble covering every required mechanism cleanly ---

		// 1. Composite 3-store entry (LSN 1: KV + Catalog + Stream + Columnar solo-tenant + mixed-tenant).
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kvRowKey(1, "k0"), Value: []byte("v0")},
				logentry.TablePut{Key: keyspace.DescriptorKey(10), Value: []byte("desc-v1")},
				logentry.StreamAppend{Stream: 1, Position: 0, Events: [][]byte{
					[]byte("s1-0"), []byte("s1-1"), []byte("s1-2"), []byte("s1-3"),
					[]byte("s1-4"), []byte("s1-5"), []byte("s1-6"), []byte("s1-7"),
					[]byte("s1-8"), []byte("s1-9"),
				}},
				logentry.StreamAppend{Stream: 2, Position: 0, Events: [][]byte{[]byte("s2-0"), []byte("s2-1"), []byte("s2-2"), []byte("s2-3")}},
				schemas[10].buildAppend(r, "solo", day0, 3, ""),
				schemas[11].buildAppend(r, "", day0, 2, ""),
			},
		})

		// 2. Multi-generation stream compaction (gen 0 -> gen 1 -> gen 2) on stream 1 seg 0.
		// Seg 0 holds 8 events (pos 0..7); delete 5 (leaves 3 < 50% of 8) -> gen 1.
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: 5}}},
			},
		})
		checkpointAndWait(t, ex, m)
		// Delete 2 more (pos 5..7, leaves 1 < 50% of 3) -> gen 2.
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 5, End: 7}}},
			},
		})
		checkpointAndWait(t, ex, m)
		if segs, err := mem.List(filepath.Join(umDir, "streams", fmt.Sprintf("%020d", 1))); err == nil {
			if slices.Contains(segs, "00000000000000000000-00000002.seg") {
				cov.sawMultiGenSeg = true
			}
		}

		// 3. Pin anchor View, then Drop stream 2 while anchor View is open.
		pinCurrentView(true)
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				logentry.StreamDelete{Stream: 2, Drop: true},
			},
		})
		checkpointAndWait(t, ex, m)
		// Verify anchor view still reads stream 2 events despite Drop + Checkpoint.
		if err := verifyUnifiedView(anchor.v, anchor.snap, anchor.wantDigest, allStreams, allTables); err != nil {
			t.Fatalf("anchor view after stream 2 drop: %v", err)
		}
		cov.sawStreamDropWhilePinned = true

		// 4. Large KV values (>256B under small thresholds, sum >= 2KiB ValueSplitMin -> .value file)
		// followed by >50% deletions to trigger .value garbage rewrite.
		var largePuts []logentry.Mutation
		for i := range 10 {
			val := bytes.Repeat([]byte{byte('A' + i)}, 400)
			largePuts = append(largePuts, logentry.TablePut{Key: kvRowKey(2, fmt.Sprintf("lv-%02d", i)), Value: val})
		}
		applyEntry(logentry.Entry{Mutations: largePuts})
		checkpointAndWait(t, ex, m)
		if kvFiles, err := mem.List(filepath.Join(umDir, "kv")); err == nil {
			for _, fn := range kvFiles {
				if strings.HasSuffix(fn, ".value") {
					cov.sawValueFile = true
				}
			}
		}
		// Overwrite/delete 7 of 10 (>50% garbage) + flush so KV rewrites the value file.
		var largeDels []logentry.Mutation
		for i := range 7 {
			largeDels = append(largeDels, logentry.TableDelete{Key: kvRowKey(2, fmt.Sprintf("lv-%02d", i))})
		}
		applyEntry(logentry.Entry{Mutations: largeDels})
		checkpointAndWait(t, ex, m)
		backgroundtest.RunFor(t, ex, v, time.Second)
		if tables, _ := m.Layers(); tables != nil {
			if st, err := tables.Stats(); err == nil && st.StepBytes[4] > 0 {
				cov.sawValueRewrite = true
			}
		}

		// 5. Columnar solo-tenant immediate unlink vs mixed-tenant tombstone + ExpireColumnarParts.
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				schemas[10].buildAppend(r, "mixA", day1, 2, ""),
				schemas[10].buildAppend(r, "mixB", day1, 2, ""),
			},
		})
		checkpointAndWait(t, ex, m)
		// Solo tenant "solo" on day0 -> immediate part drop; mixed tenant "mixA" on day1 -> tombstone.
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				logentry.ColumnarDelete{TableID: 10, HasTenant: true, Tenant: "solo"},
				logentry.ColumnarDelete{TableID: 10, HasTenant: true, Tenant: "mixA"},
			},
		})
		cov.sawSoloTenantUnlink = true
		if m.Columnar().Stats().DeletedDataParts > 0 {
			cov.sawMixedTenantTombstone = true
		}

		// Interleaved step #1: Plan + Run, interleave non-conflicting KV/Columnar append, Commit -> ok == true.
		if st, err := m.PlanColumnarStep(); err != nil {
			t.Fatalf("PlanColumnarStep(ok): %v", err)
		} else if st != nil {
			if err := st.Run(); err != nil {
				st.Release()
				t.Fatalf("st.Run(ok): %v", err)
			}
			// Interleave a non-conflicting append (stays in MemParts so CommitColumnarStep's Freeze() creates Split Flush!).
			applyEntry(logentry.Entry{
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: kvRowKey(1, "interleave-ok"), Value: []byte("yes")},
					schemas[10].buildAppend(r, "mixB", day1, 1, ""),
				},
			})
			beforeStats := m.Columnar().Stats()
			if err := m.CommitColumnarStep(st); err != nil {
				st.Release()
				t.Fatalf("CommitColumnarStep(ok): %v", err)
			}
			st.Release()
			ex.RunUntilQuiet()
			if afterStats := m.Columnar().Stats(); afterStats.DeletedDataParts < beforeStats.DeletedDataParts {
				cov.sawStepCommitOK = true
			}
			checkSplitFlush()
		}

		// 6. TableDeleteRange + StreamDelete while Columnar MemParts hold unflushed rows -> Split Flush!
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				schemas[10].buildAppend(r, "split-t", day0, 2, ""),
				logentry.TablePut{Key: kvRowKey(3, "a"), Value: []byte("1")},
				logentry.TablePut{Key: kvRowKey(3, "b"), Value: []byte("2")},
				logentry.TablePut{Key: kvRowKey(3, "c"), Value: []byte("3")},
				logentry.TablePut{Key: kvRowKey(3, "d"), Value: []byte("4")},
			},
		})
		// 4 TableDeleteRanges hit MemtableRangeDeletionsMax=4 -> automatic KV flush with colFlushed < kvLSN.
		for i := range 4 {
			lo := kvRowKey(3, string(byte('a'+i)))
			hi := kvRowKey(3, string(byte('b'+i)))
			muts := []logentry.Mutation{logentry.TableDeleteRange{Lower: lo, Upper: hi}}
			if i == 0 && streamEnd(1) > 7 {
				muts = append(muts, logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 7, End: 8}}})
			}
			applyEntry(logentry.Entry{Mutations: muts})
		}
		checkSplitFlush()

		// 7. ColumnarAlterTable (empty []byte{} default vs NULL, DROP COLUMN) + ExpireColumnarParts +
		// Interleaved step #2 (retired input -> ok == false) + whole-table delete clearing columnar_table.
		applyEntry(logentry.Entry{Mutations: []logentry.Mutation{schemas[10].alter(0, r)}}) // empty []byte{} default
		cov.sawAlterEmptyDefault = true
		applyEntry(logentry.Entry{Mutations: []logentry.Mutation{schemas[10].alter(1, r)}}) // NULL default
		applyEntry(logentry.Entry{Mutations: []logentry.Mutation{schemas[10].alter(3, r)}}) // DROP COLUMN
		checkpointAndWait(t, ex, m)
		applyEntry(logentry.Entry{
			Mutations: []logentry.Mutation{
				logentry.ExpireColumnarParts{
					TableID:    10,
					Partitions: []logentry.ExpiredPartition{{PartitionDay: day0, MaxTimestamp: int64(day0)*logentry.MicrosPerDay + logentry.MicrosPerDay - 1}},
				},
			},
		})
		cov.sawExpire = true

		// Plan a step on table 10, run it, then whole-table delete table 10 before Commit -> retired input (ok == false).
		if st, err := m.PlanColumnarStep(); err != nil {
			t.Fatalf("PlanColumnarStep(retire): %v", err)
		} else if st != nil {
			if err := st.Run(); err != nil {
				st.Release()
				t.Fatalf("st.Run(retire): %v", err)
			}
			applyEntry(logentry.Entry{
				Mutations: []logentry.Mutation{logentry.ColumnarDelete{TableID: 10}},
			})
			if _, ok := model.kv[string(keyspace.ColumnarTableKey(10))]; !ok {
				cov.sawWholeTableClearedLayout = true
			}
			if err := m.CommitColumnarStep(st); err != nil {
				st.Release()
				t.Fatalf("CommitColumnarStep(retire): %v", err)
			}
			st.Release()
			cov.sawStepCommitRetired = true
		}

		// 8. Data-Shard catalog-version-only entry (CatalogVersion > 0, empty KV mutations).
		applyEntry(logentry.Entry{CatalogVersion: lsn + 100})
		cov.sawDataShardCatalogOnly = true
		if m.CatalogVersion() != lsn-1+100 {
			t.Fatalf("Data-Shard CatalogVersion = %d, want %d", m.CatalogVersion(), lsn-1+100)
		}

		// 9. Rejected invalid entries leave Machine, Digest(), and all open Views unharmed.
		rejectCases := func() {
			beforeDig := digest(t, m)
			beforeLSN := m.AppliedLSN()
			badEntries := []struct {
				lsn logentry.LSN
				raw []byte
			}{
				{lsn + 1, []byte{0xff, 0x01}},
				{lsn + 2, mustEncode(t, logentry.Entry{LeaderTime: curTime})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: curTime.Add(-time.Second)})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: curTime, Mutations: []logentry.Mutation{
					logentry.TablePut{Key: keyspace.StreamEndKey(1), Value: binary.BigEndian.AppendUint64(nil, 1)},
				}})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: curTime, Mutations: []logentry.Mutation{
					logentry.TablePut{Key: keyspace.ColumnarTableKey(10), Value: []byte{1, 0}},
				}})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: curTime, Mutations: []logentry.Mutation{
					logentry.TableDeleteRange{Lower: keys.ColumnarPart.Tag(), Upper: keys.ColumnarPart.End()},
				}})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: curTime, Mutations: []logentry.Mutation{
					logentry.StreamAppend{Stream: 1, Position: streamEnd(1) + 5, Events: [][]byte{[]byte("bad")}},
				}})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: curTime, Mutations: []logentry.Mutation{
					logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: streamEnd(1) + 1}}},
				}})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: curTime, Mutations: []logentry.Mutation{
					schemas[10].buildAppend(r, "a", day0, 1, ""),
					logentry.ColumnarDelete{TableID: 10},
				}})},
				{lsn + 1, mustEncode(t, logentry.Entry{LeaderTime: curTime, Mutations: []logentry.Mutation{
					schemas[10].buildAppend(r, "a", day0, 1, ""),
					schemas[10].alter(2, r),
				}})},
			}
			for idx, bc := range badEntries {
				if err := m.Apply(bc.lsn, bc.raw); err == nil {
					t.Fatalf("invalid entry case %d unexpectedly succeeded", idx)
				}
			}
			if m.AppliedLSN() != beforeLSN || digest(t, m) != beforeDig {
				t.Fatalf("rejected invalid entries mutated Machine state")
			}
			verifyAllPinned()
			cov.sawRejectedInvalid = true
		}
		rejectCases()

		// Reset table 10 schema after whole-table delete so subsequent random appends start cleanly.
		schemas[10] = newUMTableSchema(10, true)

		// --- Randomized 15-operation loop ---
		for step := range randomOps {
			switch r.IntN(15) {
			case 0: // Composite 3-store entry
				sid := uint64(r.IntN(3) + 1)
				tid := allTables[r.IntN(len(allTables))]
				day := []int32{day0, day1}[r.IntN(2)]
				tenant := []string{"tA", "tB", "tC"}[r.IntN(3)]
				applyEntry(logentry.Entry{
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: kvRowKey(1, fmt.Sprintf("k%02d", r.IntN(24))), Value: fmt.Appendf(nil, "v-%d", step)},
						logentry.StreamAppend{Stream: logentry.StreamID(sid), Position: streamEnd(sid), Events: [][]byte{
							fmt.Appendf(nil, "e-%d-%d-0", sid, step),
							fmt.Appendf(nil, "e-%d-%d-1", sid, step),
						}},
						schemas[tid].buildAppend(r, tenant, day, 1+r.IntN(3), ""),
					},
				})
			case 1: // TableDeleteRange + StreamDelete while MemParts hold unflushed rows
				loIdx := r.IntN(20)
				hiIdx := loIdx + 1 + r.IntN(4)
				muts := []logentry.Mutation{
					logentry.TableDeleteRange{Lower: kvRowKey(1, fmt.Sprintf("k%02d", loIdx)), Upper: kvRowKey(1, fmt.Sprintf("k%02d", hiIdx))},
				}
				sid := uint64(r.IntN(3) + 1)
				if end := streamEnd(sid); end > 0 {
					p := uint64(r.IntN(int(end)))
					muts = append(muts, logentry.StreamDelete{Stream: logentry.StreamID(sid), Ranges: []logentry.StreamPosRange{{Start: p, End: p + 1}}})
				}
				applyEntry(logentry.Entry{Mutations: muts})
				checkSplitFlush()
			case 2: // Large KV value put or delete (>256B)
				key := kvRowKey(2, fmt.Sprintf("lv-%02d", r.IntN(14)))
				if r.IntN(3) == 0 {
					applyEntry(logentry.Entry{Mutations: []logentry.Mutation{logentry.TableDelete{Key: key}}})
				} else {
					sz := 300 + r.IntN(300)
					val := bytes.Repeat([]byte{byte('a' + (step % 26))}, sz)
					applyEntry(logentry.Entry{Mutations: []logentry.Mutation{logentry.TablePut{Key: key, Value: val}}})
				}
			case 3: // Stream append (multiple events to seal segments)
				sid := uint64(r.IntN(4) + 1)
				cnt := 2 + r.IntN(5)
				evs := make([][]byte, cnt)
				for j := range cnt {
					evs[j] = fmt.Appendf(nil, "ev-%d-%d", step, j)
				}
				applyEntry(logentry.Entry{
					Mutations: []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(sid), Position: streamEnd(sid), Events: evs}},
				})
			case 4: // Stream range delete or Drop
				sid := uint64(r.IntN(4) + 1)
				end := streamEnd(sid)
				if end == 0 || r.IntN(4) == 0 {
					applyEntry(logentry.Entry{Mutations: []logentry.Mutation{logentry.StreamDelete{Stream: logentry.StreamID(sid), Drop: true}}})
				} else {
					a := uint64(r.IntN(int(end)))
					b := a + 1 + uint64(r.IntN(int(end-a)))
					if b > end {
						b = end
					}
					applyEntry(logentry.Entry{Mutations: []logentry.Mutation{logentry.StreamDelete{Stream: logentry.StreamID(sid), Ranges: []logentry.StreamPosRange{{Start: a, End: b}}}}})
				}
			case 5: // Columnar tenant delete
				tenant := []string{"tA", "tB", "tC"}[r.IntN(3)]
				applyEntry(logentry.Entry{Mutations: []logentry.Mutation{logentry.ColumnarDelete{TableID: 10, HasTenant: true, Tenant: tenant}}})
			case 6: // ExpireColumnarParts
				tid := allTables[r.IntN(len(allTables))]
				day := []int32{day0, day1}[r.IntN(2)]
				maxTS := int64(day)*logentry.MicrosPerDay + int64(r.IntN(86000))*1_000_000
				applyEntry(logentry.Entry{Mutations: []logentry.Mutation{
					logentry.ExpireColumnarParts{TableID: tid, Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: maxTS}}},
				}})
			case 7: // ColumnarAlterTable
				tid := allTables[r.IntN(len(allTables))]
				applyEntry(logentry.Entry{Mutations: []logentry.Mutation{schemas[tid].alter(r.IntN(4), r)}})
			case 8: // Catalog update (Meta descriptor put or Data-Shard CatalogVersion-only)
				if r.IntN(2) == 0 {
					applyEntry(logentry.Entry{CatalogVersion: model.catalog + 1})
				} else {
					applyEntry(logentry.Entry{Mutations: []logentry.Mutation{
						logentry.TablePut{Key: keyspace.DescriptorKey(uint64(10 + r.IntN(4))), Value: fmt.Appendf(nil, "d-%d", step)},
					}})
				}
			case 9: // Rejected invalid entry
				rejectCases()
			case 10: // Explicit Checkpoint
				checkpointAndWait(t, ex, m)
				if kvFiles, err := mem.List(filepath.Join(umDir, "kv")); err == nil {
					for _, fn := range kvFiles {
						if strings.HasSuffix(fn, ".value") {
							cov.sawValueFile = true
						}
					}
				}
			case 11: // Plan/Run/CommitColumnarStep (with optional interleaved mutation)
				st, err := m.PlanColumnarStep()
				if err != nil {
					t.Fatalf("PlanColumnarStep: %v", err)
				}
				if st != nil {
					if err := st.Run(); err != nil {
						st.Release()
						t.Fatalf("st.Run: %v", err)
					}
					if r.IntN(2) == 0 {
						applyEntry(logentry.Entry{Mutations: []logentry.Mutation{
							schemas[10].buildAppend(r, "tA", day0, 1, ""),
						}})
					}
					if err := m.CommitColumnarStep(st); err != nil {
						st.Release()
						t.Fatalf("CommitColumnarStep: %v", err)
					}
					st.Release()
					checkSplitFlush()
				}
			case 12: // Pin View into sliding ring (up to 6 open Views total)
				pinCurrentView(false)
			case 13: // Rotate/close oldest view to let Stream & Columnar reclaim advance
				if len(ring) > 0 {
					pv := ring[0]
					ring = ring[1:]
					if err := verifyUnifiedView(pv.v, pv.snap, pv.wantDigest, allStreams, allTables); err != nil {
						t.Fatalf("close ring view: %v", err)
					}
					closeView(t, pv.v)
				} else if anchor != nil {
					pinCurrentView(true)
				}
			case 14: // Virtual clock advance (minor step during active workload)
				backgroundtest.RunFor(t, ex, v, time.Minute)
			}

			if step%10 == 0 || step == randomOps-1 {
				verifyAllPinned()
				cur := view(t, m)
				if err := verifyUnifiedView(cur, model.Snapshot(), digest(t, m), allStreams, allTables); err != nil {
					closeView(t, cur)
					t.Fatalf("live View check at step %d (LSN %d): %v", step, lsn, err)
				}
				closeView(t, cur)
			}
		}

		// Check if KV value rewrite ran during the workload.
		tables, _ := m.Layers()
		if st, err := tables.Stats(); err == nil && st.StepBytes[4] > 0 {
			cov.sawValueRewrite = true
		}

		// --- Quiescence & Physical Byte-Erasure check (+12h, +20h, +24h) ---
		if doQuiescence {
			closeAllViews()

			const (
				sentKVSmall = "SENTINEL_KV_SMALL_9F3A7C1D"
				sentKVLarge = "SENTINEL_KV_LARGE_8B2E6A4C"
				sentStream  = "SENTINEL_STREAM_EV_7D1C5B3A"
				sentColRow  = "SENTINEL_COL_ROW_6E0B4A2F"
				sentColDrop = "SENTINEL_COL_DROP_5F9A3E1D"
			)

			// Write sentinels into KV (small + large .value group), Stream, and Columnar (row + dropped col).
			var largeGroup []logentry.Mutation
			for i := range 8 {
				payload := bytes.Repeat([]byte(sentKVLarge), 14) // 364B > 256B; 8*364B = 2912B >= 2KiB
				largeGroup = append(largeGroup, logentry.TablePut{Key: kvRowKey(9, fmt.Sprintf("er-%02d", i)), Value: payload})
			}
			largeGroup = append(largeGroup,
				logentry.TablePut{Key: kvRowKey(8, "small-a"), Value: []byte(sentKVSmall)},
				logentry.TablePut{Key: kvRowKey(8, "small-b"), Value: []byte("keep-neighbor")},
				logentry.StreamAppend{Stream: 4, Position: streamEnd(4), Events: [][]byte{[]byte(sentStream), []byte("s4-tail")}},
			)
			// Add a dedicated column on table 11 that we will drop via Alter.
			dropColID := schemas[11].nextColID
			schemas[11].nextColID++
			schemas[11].cols = append(schemas[11].cols, logentry.ColumnarAlterColumn{ColumnID: dropColID, Kind: kindString})
			applyEntry(logentry.Entry{
				Mutations: []logentry.Mutation{logentry.ColumnarAlterTable{TableID: 11, Columns: slices.Clone(schemas[11].cols)}},
			})
			// Append row carrying sentColDrop in dropColID and sentColRow in table 10.
			ts := int64(day1)*logentry.MicrosPerDay + 5000
			var col11Specs []logentry.ColumnarColumnSpec
			for _, c := range schemas[11].cols {
				col11Specs = append(col11Specs, logentry.ColumnarColumnSpec{ColumnID: c.ColumnID, Kind: c.Kind, Nullable: c.ColumnID != 1, Indexed: c.Indexed})
			}
			row11 := field(field(nil, 1, binary.AppendVarint(nil, ts)), uint64(dropColID), []byte(sentColDrop))
			largeGroup = append(largeGroup,
				schemas[10].buildAppend(r, "erase-me", day1, 1, sentColRow),
				logentry.ColumnarAppend{
					TableID: 11, PartitionDay: day1, TimeIndexColumnID: 1, FirstSeq: schemas[11].nextSeq,
					Columns: col11Specs, Timestamps: []int64{ts}, Rows: [][]byte{row11},
				},
			)
			schemas[11].nextSeq++
			applyEntry(logentry.Entry{Mutations: largeGroup})
			checkpointAndWait(t, ex, m)

			// Prove every sentinel is genuinely persisted on disk before deletion.
			for _, sc := range []struct {
				sent   string
				subdir string
			}{
				{sentKVSmall, filepath.Join(umDir, "kv")},
				{sentKVLarge, filepath.Join(umDir, "kv")},
				{sentStream, filepath.Join(umDir, "streams")},
				{sentColRow, filepath.Join(umDir, "columnar")},
				{sentColDrop, filepath.Join(umDir, "columnar")},
			} {
				hits, err := diskContainsBytes(mem, sc.subdir, []byte(sc.sent))
				if err != nil {
					t.Fatalf("pre-delete scan for %s: %v", sc.sent, err)
				}
				if len(hits) == 0 {
					t.Fatalf("sentinel %s was not present on disk under %s before deletion", sc.sent, sc.subdir)
				}
			}

			// Delete all sentinels across all 3 stores.
			schemas[11].cols = slices.DeleteFunc(schemas[11].cols, func(c logentry.ColumnarAlterColumn) bool {
				return c.ColumnID == dropColID
			})
			delMuts := []logentry.Mutation{
				logentry.TableDeleteRange{Lower: kvRowKey(8, "small-a"), Upper: kvRowKey(8, "small-b")},
				logentry.TableDeleteRange{Lower: kvRowKey(9, "er-00"), Upper: kvRowKey(9, "er-99")},
				logentry.StreamDelete{Stream: 4, Drop: true},
				logentry.ColumnarDelete{TableID: 10, HasTenant: true, Tenant: "erase-me"},
				logentry.ColumnarAlterTable{TableID: 11, DroppedColumnIDs: []uint32{dropColID}, Columns: slices.Clone(schemas[11].cols)},
			}
			applyEntry(logentry.Entry{Mutations: delMuts})
			checkpointAndWait(t, ex, m)

			// Drain all Columnar background steps (rewriting dropped column + deleted tenant).
			runSteps(t, m)
			checkpointAndWait(t, ex, m)

			// Advance virtual clock past RewriteStartAge (12h), RewriteUrgentAge (20h), and +24h quiescence.
			backgroundtest.RunFor(t, ex, v, storagefixed.RewriteStartAge+time.Second)
			backgroundtest.RunFor(t, ex, v, storagefixed.RewriteUrgentAge-storagefixed.RewriteStartAge+time.Second)
			backgroundtest.RunFor(t, ex, v, 24*time.Hour-storagefixed.RewriteUrgentAge)
			runSteps(t, m)
			checkpointAndWait(t, ex, m)

			if st, err := tables.Stats(); err == nil && st.StepBytes[4] > 0 {
				cov.sawValueRewrite = true
			}

			// Verify deleted sentinel bytes appear in ZERO files across kv/, streams/, and columnar/.
			for _, sent := range []string{sentKVSmall, sentKVLarge, sentStream, sentColRow, sentColDrop} {
				hits, err := diskContainsBytes(mem, umDir, []byte(sent))
				if err != nil {
					t.Fatalf("scan disk for %s: %v", sent, err)
				}
				if len(hits) != 0 {
					t.Fatalf("after +24h quiescence, deleted sentinel %s still appears in files %v", sent, hits)
				}
			}
		}

		closeAllViews()
		checkpointAndWait(t, ex, m)
		if err := m.Close(); err != nil {
			t.Fatalf("final Close: %v", err)
		}
		m = nil

		csfs.mu.Lock()
		secs := slices.Clone(csfs.sections)
		csfs.mu.Unlock()
		res = umRunResult{entries: commits, decoded: decoded, cov: cov, sections: secs}
	})
	return res
}

func protoUnmarshal(data []byte, msg *internalv1.AppliedRecord) error {
	// Decode via standard google.golang.org/protobuf already used by test helpers via statemachine.
	// Only field 1 (Lsn) and field 4 (ColumnarFlushedLsn) are needed; use a fresh KV-independent reader.
	for len(data) > 0 {
		tag, n := binary.Uvarint(data)
		if n <= 0 {
			return errors.New("bad tag")
		}
		data = data[n:]
		fieldNum := tag >> 3
		wireType := tag & 7
		switch wireType {
		case 0: // varint
			v, m := binary.Uvarint(data)
			if m <= 0 {
				return errors.New("bad varint")
			}
			data = data[m:]
			switch fieldNum {
			case 1:
				msg.Lsn = v
			case 4:
				msg.ColumnarFlushedLsn = v
			}
		case 2: // length-delimited
			l, m := binary.Uvarint(data)
			if m <= 0 || l > uint64(len(data)-m) {
				return errors.New("bad bytes")
			}
			data = data[m+int(l):]
		case 1:
			if len(data) < 8 {
				return errors.New("bad fixed64")
			}
			data = data[8:]
		case 5:
			if len(data) < 4 {
				return errors.New("bad fixed32")
			}
			data = data[4:]
		default:
			return errors.New("unknown wire type")
		}
	}
	return nil
}

// TestUnifiedModel15OpsAndQuiescenceErasure drives the unified 3-store State
// Machine through all 15 operations across multiple seeds, verifies UnifiedModel
// and pinned Views (anchor + sliding ring up to 6), and proves +24h physical
// byte erasure across kv/, streams/, and columnar/.
func TestUnifiedModel15OpsAndQuiescenceErasure(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	for i, seed := range []uint64{101, 202, 303} {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			res := runUnifiedDriver(t, seed, 55, i == 0)
			c := res.cov
			if !c.sawSplitFlush {
				t.Errorf("seed %d: never observed Split Recovery flush (colFlushed < kvLSN)", seed)
			}
			if !c.sawValueFile {
				t.Errorf("seed %d: never observed KV .value file creation", seed)
			}
			if i == 0 && !c.sawValueRewrite {
				t.Errorf("seed %d: never observed KV .value garbage rewrite", seed)
			}
			if !c.sawMultiGenSeg {
				t.Errorf("seed %d: never observed multi-generation gen 0->1->2 stream compaction", seed)
			}
			if !c.sawStreamDropWhilePinned {
				t.Errorf("seed %d: never observed stream drop while older View open", seed)
			}
			if !c.sawSoloTenantUnlink || !c.sawMixedTenantTombstone {
				t.Errorf("seed %d: missing solo unlink (%t) or mixed tombstone (%t)", seed, c.sawSoloTenantUnlink, c.sawMixedTenantTombstone)
			}
			if !c.sawExpire || !c.sawAlterEmptyDefault || !c.sawWholeTableClearedLayout {
				t.Errorf("seed %d: missing expire (%t), empty default (%t), or whole-table layout clear (%t)",
					seed, c.sawExpire, c.sawAlterEmptyDefault, c.sawWholeTableClearedLayout)
			}
			if !c.sawDataShardCatalogOnly || !c.sawRejectedInvalid {
				t.Errorf("seed %d: missing data-shard catalog-only (%t) or rejected invalid (%t)",
					seed, c.sawDataShardCatalogOnly, c.sawRejectedInvalid)
			}
			if !c.sawStepCommitOK || !c.sawStepCommitRetired {
				t.Errorf("seed %d: missing step commit ok (%t) or retired (%t)", seed, c.sawStepCommitOK, c.sawStepCommitRetired)
			}
		})
	}
}

type refState struct {
	digest     statemachine.Digest
	catalog    logentry.LSN
	leaderTime time.Time
	snap       UnifiedSnap
}

// buildReferenceTable precomputes Ref[0..N] in one O(N) empty-replay pass,
// checking that Machine.Digest() agrees with UnifiedModel.Digest() at every LSN.
func buildReferenceTable(t *testing.T, commits [][]byte, decoded []logentry.Entry) []refState {
	t.Helper()
	m, err := statemachine.Open(vfs.NewMem(), umDir, statemachine.Options{
		Tables:            kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})},
		StreamSegmentSize: umSegSize,
	})
	if err != nil {
		t.Fatalf("Open ref Machine: %v", err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Errorf("Close ref Machine: %v", err)
		}
	}()
	md := NewUnifiedModel()
	ref := make([]refState, len(commits)+1)
	d0 := digest(t, m)
	s0 := md.Snapshot()
	if d0 != s0.Digest() {
		t.Fatalf("empty Machine.Digest %s != UnifiedModel.Digest %s", d0, s0.Digest())
	}
	ref[0] = refState{digest: d0, catalog: m.CatalogVersion(), leaderTime: m.LeaderTime(), snap: s0}

	for i, raw := range commits {
		lsn := logentry.LSN(i + 1)
		if err := m.Apply(lsn, raw); err != nil {
			t.Fatalf("ref Apply LSN %d: %v", lsn, err)
		}
		if err := md.Apply(lsn, decoded[i]); err != nil {
			t.Fatalf("ref model Apply LSN %d: %v", lsn, err)
		}
		d := digest(t, m)
		s := md.Snapshot()
		if d != s.Digest() {
			t.Fatalf("ref LSN %d: Machine.Digest %s != UnifiedModel.Digest %s", lsn, d, s.Digest())
		}
		ref[lsn] = refState{digest: d, catalog: m.CatalogVersion(), leaderTime: m.LeaderTime(), snap: s}
	}
	return ref
}

// VerifyAllCrossSections captures every unique persistence cross-section (CoW
// vfs.Mem.Clone at every KV manifest sync + post-reclaim, plus vfs.Recording
// LoseUnsynced/KeepUnsynced crash images) and verifies WAL replay against
// Ref[0..N] in parallel via testworkers.Each.
func TestVerifyAllCrossSections(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	// 1. Run rich 3-store driver capturing every CoW cross-section on KV manifest sync & reclaim.
	res := runUnifiedDriver(t, 777, 45, false)

	// 2. Also record a focused crash-boundary run over vfs.Recording (LoseUnsynced & KeepUnsynced)
	// exercising Split Flush, Stream compaction/drop, Columnar steps, and Checkpoint on the SAME WAL.
	rec := vfs.NewRecording(vfs.NewMem())
	synctest.Test(t, func(t *testing.T) {
		ex := backgroundtest.New(t, clock.Real{})
		m, err := statemachine.Open(rec, umDir, statemachine.Options{
			Tables:            kv.Options{Clock: clock.Real{}, Executor: ex},
			StreamSegmentSize: umSegSize,
		})
		if err != nil {
			t.Fatalf("Open recording Machine: %v", err)
		}
		for i, raw := range res.entries {
			lsn := logentry.LSN(i + 1)
			if err := m.Apply(lsn, raw); err != nil {
				t.Fatalf("recording Apply LSN %d: %v", lsn, err)
			}
			// Periodically run a Columnar step (with Freeze -> Split Flush) or Checkpoint.
			switch i % 11 {
			case 4:
				if st, err := m.PlanColumnarStep(); err == nil && st != nil {
					if err := st.Run(); err == nil {
						_ = m.CommitColumnarStep(st)
					}
					st.Release()
				}
				ex.RunUntilQuiet()
			case 9:
				checkpointAndWait(t, ex, m)
			}
		}
		if err := m.Close(); err != nil {
			t.Fatalf("Close recording Machine: %v", err)
		}
	})

	// 3. Precompute empty-replay reference table Ref[0..N] in one O(N) pass.
	ref := buildReferenceTable(t, res.entries, res.decoded)
	N := logentry.LSN(len(res.entries))

	// 4. Collect and deduplicate cross-sections from both CoW hooks and vfs.Recording crash images.
	seen := map[string]bool{}
	var unique []crossSection
	addSection := func(cs crossSection) {
		if seen[cs.sig] {
			return
		}
		seen[cs.sig] = true
		unique = append(unique, cs)
	}
	for _, cs := range res.sections {
		addSection(cs)
	}
	recOps := rec.Ops()
	for b, op := range recOps {
		if op.Kind != vfs.OpRename && op.Kind != vfs.OpSyncDir && op.Kind != vfs.OpRemove {
			continue
		}
		for _, fate := range []struct {
			name  string
			crash vfs.Crash
		}{{"lose", vfs.LoseUnsynced}, {"keep", vfs.KeepUnsynced}} {
			disk, err := rec.Crash(b+1, fate.crash)
			if err != nil {
				t.Fatalf("Crash(%d, %s): %v", b+1, fate.name, err)
			}
			addSection(crossSection{
				label: fmt.Sprintf("rec-%d-%s-%s", b+1, fate.name, op.Kind),
				sig:   diskSignature(disk, umDir),
				disk:  disk,
			})
		}
	}

	if len(unique) == 0 {
		t.Fatal("captured zero cross-sections")
	}

	// 5. Verify every unique cross-section in parallel via testworkers.Each.
	var splitRecoveryCount, fullCheckpointCount atomic.Int64
	err := testworkers.Each(len(unique), func(i int) error {
		cs := unique[i]
		disk := cs.disk.Clone()
		m, err := statemachine.Open(disk, umDir, statemachine.Options{
			Tables:            kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})},
			StreamSegmentSize: umSegSize,
		})
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): Open: %w", i, cs.label, err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = m.Close()
			}
		}()

		C, K := m.AppliedLSN(), m.StateLSN()
		if C > K || K > N {
			return fmt.Errorf("cross-section %d (%s): invalid (C=%d, K=%d) for N=%d", i, cs.label, C, K, N)
		}
		if err := checkDiskHygiene(disk, umDir, m); err != nil {
			return fmt.Errorf("cross-section %d (%s, C=%d, K=%d): hygiene: %w", i, cs.label, C, K, err)
		}

		if C < K {
			splitRecoveryCount.Add(1)
			// Split Recovery window: Views().View() and Digest() must reject access,
			// and PlanColumnarStep() must return (nil, nil).
			for m.AppliedLSN() < K {
				if v, err := m.Views().View(); err == nil {
					_ = v.Close()
					return fmt.Errorf("cross-section %d (%s): View succeeded during split recovery at %d/%d", i, cs.label, m.AppliedLSN(), K)
				}
				if _, err := m.Digest(); err == nil {
					return fmt.Errorf("cross-section %d (%s): Digest succeeded during split recovery at %d/%d", i, cs.label, m.AppliedLSN(), K)
				}
				if st, err := m.PlanColumnarStep(); err != nil {
					if st != nil {
						st.Release()
					}
					return fmt.Errorf("cross-section %d (%s): PlanColumnarStep during split recovery: %w", i, cs.label, err)
				} else if st != nil {
					st.Release()
					return fmt.Errorf("cross-section %d (%s): PlanColumnarStep returned non-nil step during split recovery", i, cs.label)
				}
				next := m.AppliedLSN() + 1
				if err := m.Apply(next, res.entries[next-1]); err != nil {
					return fmt.Errorf("cross-section %d (%s): replay LSN %d: %w", i, cs.label, next, err)
				}
			}
		} else if K > 0 {
			fullCheckpointCount.Add(1)
		}

		// At LSN K: Machine.Digest(), View.Digest(), CatalogVersion, and LeaderTime must match Ref[K].
		gotK, err := m.Digest()
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): Digest at K=%d: %w", i, cs.label, K, err)
		}
		if gotK != ref[K].digest {
			return fmt.Errorf("cross-section %d (%s, C=%d, K=%d): Digest = %s, want Ref[%d] %s", i, cs.label, C, K, gotK, K, ref[K].digest)
		}
		if m.CatalogVersion() != ref[K].catalog {
			return fmt.Errorf("cross-section %d (%s): CatalogVersion at K=%d = %d, want %d", i, cs.label, K, m.CatalogVersion(), ref[K].catalog)
		}
		if !m.LeaderTime().Equal(ref[K].leaderTime) {
			return fmt.Errorf("cross-section %d (%s): LeaderTime at K=%d = %v, want %v", i, cs.label, K, m.LeaderTime(), ref[K].leaderTime)
		}
		vK, err := m.Views().View()
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): View at K=%d: %w", i, cs.label, K, err)
		}
		vKDig, err := vK.Digest()
		if cerr := vK.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): View.Digest at K=%d: %w", i, cs.label, K, err)
		}
		if vKDig != ref[K].digest {
			return fmt.Errorf("cross-section %d (%s): View.Digest at K=%d = %s, want %s", i, cs.label, K, vKDig, ref[K].digest)
		}

		// Replay remaining entries K+1..N, run steps, checkpoint, and verify Ref[N].
		for next := K + 1; next <= N; next++ {
			if err := m.Apply(next, res.entries[next-1]); err != nil {
				return fmt.Errorf("cross-section %d (%s): forward Apply LSN %d: %w", i, cs.label, next, err)
			}
		}
		for range 32 {
			st, err := m.PlanColumnarStep()
			if err != nil {
				return fmt.Errorf("cross-section %d (%s): PlanColumnarStep: %w", i, cs.label, err)
			}
			if st == nil {
				break
			}
			err = st.Run()
			if err == nil {
				err = m.CommitColumnarStep(st)
			}
			st.Release()
			if err != nil {
				return fmt.Errorf("cross-section %d (%s): step: %w", i, cs.label, err)
			}
		}
		if err := m.Checkpoint(); err != nil {
			return fmt.Errorf("cross-section %d (%s): final Checkpoint: %w", i, cs.label, err)
		}
		gotN, err := m.Digest()
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): final Digest: %w", i, cs.label, err)
		}
		if gotN != ref[N].digest {
			return fmt.Errorf("cross-section %d (%s): final Digest = %s, want Ref[%d] %s", i, cs.label, gotN, N, ref[N].digest)
		}
		vN, err := m.Views().View()
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): final View: %w", i, cs.label, err)
		}
		vNDig, err := vN.Digest()
		if cerr := vN.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return fmt.Errorf("cross-section %d (%s): final View.Digest: %w", i, cs.label, err)
		}
		if vNDig != ref[N].digest {
			return fmt.Errorf("cross-section %d (%s): final View.Digest = %s, want %s", i, cs.label, vNDig, ref[N].digest)
		}
		closed = true
		return m.Close()
	})
	if err != nil {
		t.Fatal(err)
	}
	if splitRecoveryCount.Load() == 0 {
		t.Fatalf("verified %d unique cross-sections, but 0 were Split Recovery (colFlushed < kvLSN)", len(unique))
	}
	if fullCheckpointCount.Load() == 0 {
		t.Fatalf("verified %d unique cross-sections, but 0 were full checkpoints (C == K > 0)", len(unique))
	}
	t.Logf("verified %d unique cross-sections (%d split-recovery, %d full-checkpoint)",
		len(unique), splitRecoveryCount.Load(), fullCheckpointCount.Load())
}
