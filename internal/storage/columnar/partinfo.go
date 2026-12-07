package columnar

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace"
)

// PartInfo describes one live .cpart file. It is the value of the key of the
// kind columnar_part of the file, so the KV Store, the root of the durable
// state, holds the list of the live files with what the State Machine needs
// to decide on them without reading them.
type PartInfo struct {
	Table uint64
	Day   int32
	Hash  fileHash
	// Size is the size of the file in bytes.
	Size int64
	// Rows is the number of its rows, and RowBytes the bytes that the rows
	// count for, as the MemParts count them.
	Rows     uint64
	RowBytes int64
	// TimeMin and TimeMax are the lowest and the highest time index values,
	// and LSNMin and LSNMax the lowest and the highest LSNs of its rows.
	TimeMin, TimeMax int64
	LSNMin, LSNMax   uint64
	// HasTenant says whether the table has a tenant column. TenantMin and
	// TenantMax are then the lowest and the highest tenant IDs of the rows.
	HasTenant            bool
	TenantMin, TenantMax string
	// Horizon is the LSN of the state whose deletions the writer applied:
	// the file holds no row that a deletion of the tenant of the row at
	// this LSN or before it removes.
	Horizon uint64
	// Level is 0 for a file of a flush, and 1 for a file of a merge or a
	// rewrite. The files of level 0 of a day are the unmerged ones.
	Level uint8
}

// Name returns the name of the file: the hexadecimal SHA-256 hash of its
// bytes and the suffix of a part.
func (p *PartInfo) Name() string { return nameOf(p.Hash) }

// nameOf returns the name of the file whose bytes have the hash h.
func nameOf(h fileHash) string { return hex.EncodeToString(h[:]) + partSuffix }

// Key returns the key of the kind columnar_part of p.
func (p *PartInfo) Key() []byte { return keyspace.ColumnarPartKey(p.Table, p.Day, p.Hash) }

// singleTenant reports whether all the rows of p are of the tenant t.
func (p *PartInfo) singleTenant(t string) bool {
	return p.HasTenant && p.TenantMin == t && p.TenantMax == t
}

// mayHold reports whether p can hold rows of the tenant t that a deletion
// at lsn removes.
func (p *PartInfo) mayHold(t string, lsn uint64) bool {
	tb := Tombstone{Table: p.Table, HasTenant: true, Tenant: t, LSN: lsn}
	return tb.heldBy(p)
}

// partInfoVersion is the version of the encoding of a PartInfo.
const partInfoVersion = 1

// encodeValue returns the value of the key of p.
func (p *PartInfo) encodeValue() []byte {
	b := []byte{partInfoVersion, p.Level}
	var flags byte
	if p.HasTenant {
		flags = 1
	}
	b = append(b, flags)
	b = binary.BigEndian.AppendUint64(b, uint64(p.Size))
	b = binary.BigEndian.AppendUint64(b, p.Rows)
	b = binary.BigEndian.AppendUint64(b, uint64(p.RowBytes))
	b = binary.BigEndian.AppendUint64(b, uint64(p.TimeMin))
	b = binary.BigEndian.AppendUint64(b, uint64(p.TimeMax))
	b = binary.BigEndian.AppendUint64(b, p.LSNMin)
	b = binary.BigEndian.AppendUint64(b, p.LSNMax)
	b = binary.BigEndian.AppendUint64(b, p.Horizon)
	b = appendBytes(b, []byte(p.TenantMin))
	return appendBytes(b, []byte(p.TenantMax))
}

// DecodePart returns the PartInfo of a key of the kind columnar_part and its
// value. It fails when either is not valid.
func DecodePart(key, value []byte) (PartInfo, error) {
	table, day, h, err := keyspace.DecodeColumnarPartKey(key)
	if err != nil {
		return PartInfo{}, err
	}
	p := PartInfo{Table: table, Day: day, Hash: h}
	const fixed = 3 + 8*8
	if len(value) < fixed || value[0] != partInfoVersion || value[1] > 1 || value[2] > 1 {
		return PartInfo{}, fmt.Errorf("the value of the part %s is not a valid description of a part", p.Name())
	}
	p.Level, p.HasTenant = value[1], value[2] == 1
	v := value[3:]
	u := func() uint64 {
		x := binary.BigEndian.Uint64(v)
		v = v[8:]
		return x
	}
	p.Size, p.Rows, p.RowBytes = int64(u()), u(), int64(u())
	p.TimeMin, p.TimeMax = int64(u()), int64(u())
	p.LSNMin, p.LSNMax, p.Horizon = u(), u(), u()
	r := &dirReader{b: v}
	p.TenantMin, p.TenantMax = string(r.bytes(len(v))), string(r.bytes(len(v)))
	switch {
	case r.err != nil || len(r.b) != 0:
		return PartInfo{}, fmt.Errorf("the value of the part %s has tenant IDs that are not valid", p.Name())
	case p.Size <= 0 || p.Rows == 0 || p.TimeMin > p.TimeMax || p.LSNMin > p.LSNMax || p.TenantMin > p.TenantMax:
		return PartInfo{}, fmt.Errorf("the value of the part %s has ranges that are not valid", p.Name())
	case !p.HasTenant && (p.TenantMin != "" || p.TenantMax != ""):
		return PartInfo{}, fmt.Errorf("the value of the part %s has tenant IDs, and no tenant column", p.Name())
	}
	if !bytes.Equal(p.encodeValue(), value) {
		return PartInfo{}, fmt.Errorf("the value of the part %s is not in the one encoding of its fields", p.Name())
	}
	return p, nil
}

// Tombstone is a deletion of rows of an Append-Only table, or of the values
// of its dropped columns, that a part can still hold: the rows of one
// tenant, or the rows of days up to a time index value, from the entries
// before the LSN of the deletion, or the values of the columns that a DROP
// COLUMN dropped at the LSN. It is the key of the kind columnar_tombstone:
// the table, the tenant of a deletion of a tenant or no tenant for an expiry
// and a drop of columns, and the LSN. Its value holds the leader time of the
// deletion, the days of an expiry, and the dropped columns.
type Tombstone struct {
	Table uint64
	// HasTenant says that the tombstone deletes the rows of the tenant
	// Tenant. Otherwise it deletes the rows of Days, and the values of
	// Columns.
	HasTenant bool
	Tenant    string
	LSN       uint64
	// At is the leader time of the entry of the deletion.
	At time.Time
	// Days are the days of an expiry, in increasing order, each with the
	// highest time index value of its rows that the expiry deletes.
	Days []ExpiredDay
	// Columns are the IDs of the columns that the entry dropped, in
	// increasing order. A part written before the entry can hold their
	// values, and no snapshot at the LSN or after it reads them.
	Columns []uint32
}

// ExpiredDay is a day of an expiry: the rows of the day up to MaxTime.
type ExpiredDay struct {
	Day     int32
	MaxTime int64
}

// deletes reports whether t deletes the row r of the day day.
func (t *Tombstone) deletes(day int32, r *Row) bool {
	if r.LSN >= t.LSN {
		return false
	}
	if t.HasTenant {
		return r.Tenant == t.Tenant
	}
	for _, d := range t.Days {
		if d.Day == day && r.Time <= d.MaxTime {
			return true
		}
	}
	return false
}

// heldBy reports whether the part p can hold rows or values that t
// deletes. A part written before a drop of columns can hold their values.
func (t *Tombstone) heldBy(p *PartInfo) bool {
	if p.Table != t.Table || p.Horizon >= t.LSN {
		return false
	}
	if t.HasTenant {
		return p.HasTenant && p.TenantMin <= t.Tenant && t.Tenant <= p.TenantMax
	}
	if len(t.Columns) > 0 {
		return true
	}
	for _, d := range t.Days {
		if d.Day == p.Day && p.TimeMin <= d.MaxTime {
			return true
		}
	}
	return false
}

// tombstoneVersion is the version of the encoding of the value of a
// Tombstone.
const tombstoneVersion = 2

// key returns the key of t.
func (t *Tombstone) key() ([]byte, error) {
	tenant := keyspace.NoTenant()
	if t.HasTenant {
		tenant = keyspace.ForTenant(t.Tenant)
	}
	return keyspace.ColumnarTombstoneKey(t.Table, tenant, t.LSN)
}

// value returns the value of the key of t: the version, the leader time in
// microseconds, and with no tenant the number of the days of an expiry and
// each day with its highest time index value, and then the number of the
// dropped columns and the ID of each, big endian.
func (t *Tombstone) value() []byte {
	b := binary.BigEndian.AppendUint64([]byte{tombstoneVersion}, uint64(t.At.UnixMicro()))
	if t.HasTenant {
		return b
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(t.Days)))
	for _, d := range t.Days {
		b = binary.BigEndian.AppendUint32(b, uint32(d.Day))
		b = binary.BigEndian.AppendUint64(b, uint64(d.MaxTime))
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(t.Columns)))
	for _, c := range t.Columns {
		b = binary.BigEndian.AppendUint32(b, c)
	}
	return b
}

// DecodeTombstone returns the Tombstone of a key of the kind
// columnar_tombstone and its value.
func DecodeTombstone(key, value []byte) (Tombstone, error) {
	table, kt, lsn, err := keyspace.DecodeColumnarTombstoneKey(key)
	if err != nil {
		return Tombstone{}, err
	}
	tenant, has := kt.ID()
	bad := fmt.Errorf("the tombstone of the table %d at LSN %d is not valid", table, lsn)
	if len(value) < 9 || value[0] != tombstoneVersion {
		return Tombstone{}, bad
	}
	t := Tombstone{Table: table, HasTenant: has, Tenant: tenant, LSN: lsn,
		At: time.UnixMicro(int64(binary.BigEndian.Uint64(value[1:]))).UTC()}
	rest := value[9:]
	if has {
		if len(rest) != 0 {
			return Tombstone{}, bad
		}
		return t, nil
	}
	if len(rest) < 4 {
		return Tombstone{}, bad
	}
	n := binary.BigEndian.Uint32(rest)
	rest = rest[4:]
	if uint64(len(rest)) < 12*uint64(n)+4 {
		return Tombstone{}, bad
	}
	for i := range n {
		d := ExpiredDay{Day: int32(binary.BigEndian.Uint32(rest[12*i:])), MaxTime: int64(binary.BigEndian.Uint64(rest[12*i+4:]))}
		if i > 0 && d.Day <= t.Days[i-1].Day {
			return Tombstone{}, bad
		}
		t.Days = append(t.Days, d)
	}
	rest = rest[12*n:]
	m := binary.BigEndian.Uint32(rest)
	rest = rest[4:]
	if (n == 0 && m == 0) || uint64(len(rest)) != 4*uint64(m) {
		return Tombstone{}, bad
	}
	for i := range m {
		c := binary.BigEndian.Uint32(rest[4*i:])
		if c == 0 || (i > 0 && c <= t.Columns[i-1]) {
			return Tombstone{}, bad
		}
		t.Columns = append(t.Columns, c)
	}
	return t, nil
}

// tombSet is the tombstones of one table, for the reads of its rows.
type tombSet struct {
	// tenants holds the highest LSN of a tombstone of each tenant, expiries
	// the tombstones of the expiries, and drops the tombstones of the drops
	// of columns.
	tenants  map[string]uint64
	expiries []Tombstone
	drops    []Tombstone
}

// newTombSet returns the tombSet of tombs.
func newTombSet(tombs []Tombstone) *tombSet {
	s := &tombSet{tenants: map[string]uint64{}}
	for _, t := range tombs {
		switch {
		case t.HasTenant:
			s.tenants[t.Tenant] = max(s.tenants[t.Tenant], t.LSN)
		case len(t.Days) > 0:
			s.expiries = append(s.expiries, t)
		}
		if len(t.Columns) > 0 {
			s.drops = append(s.drops, t)
		}
	}
	return s
}

// droppedAfter returns the columns that a drop after the LSN horizon
// dropped: the columns whose values a part with that horizon can hold, and
// a read of the tombstones of s does not read. A nil tombSet has no drop.
func (s *tombSet) droppedAfter(horizon uint64) map[uint32]bool {
	var out map[uint32]bool
	if s == nil {
		return out
	}
	for _, t := range s.drops {
		if t.LSN <= horizon {
			continue
		}
		if out == nil {
			out = map[uint32]bool{}
		}
		for _, c := range t.Columns {
			out[c] = true
		}
	}
	return out
}

// deletes reports whether a tombstone of s deletes the row r of the day
// day.
func (s *tombSet) deletes(day int32, r *Row) bool {
	if x, ok := s.tenants[r.Tenant]; ok && r.LSN < x {
		return true
	}
	for i := range s.expiries {
		if s.expiries[i].deletes(day, r) {
			return true
		}
	}
	return false
}
