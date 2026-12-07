package columnar

import (
	"cmp"
	"slices"
	"strings"
)

// dayKey names the rows of one table in one UTC day: one MemPart, and the
// parts of a day.
type dayKey struct {
	table uint64
	day   int32
}

func (k dayKey) compare(o dayKey) int {
	if c := cmp.Compare(k.table, o.table); c != 0 {
		return c
	}
	return cmp.Compare(k.day, o.day)
}

// memPart is the Active MemPart of one table and one day: the rows that the
// State Machine applied and that no part holds yet, in the order of their
// appends. The writer appends to rows in place. A version that holds rows
// keeps its own length, so it does not see the later rows, and a deletion
// makes a new slice.
type memPart struct {
	hasTenant bool
	timeIndex uint32
	// cols are the columns of the appends, in increasing order of their
	// IDs: the union of the columns of each append.
	cols  []Column
	rows  []Row
	bytes int64
}

// clone returns a copy of m that shares the rows of m up to their length.
func (m *memPart) clone() *memPart {
	c := *m
	c.rows = m.rows[:len(m.rows):len(m.rows)]
	return &c
}

// mergeColumns returns the union of the columns a and b, in increasing
// order of their IDs. A column of both is indexed when it is indexed in
// either. It reports false when a column of both has another kind or scale.
func mergeColumns(a, b []Column) ([]Column, bool) {
	out := make([]Column, 0, max(len(a), len(b)))
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case j == len(b) || (i < len(a) && a[i].ID < b[j].ID):
			out = append(out, a[i])
			i++
		case i == len(a) || b[j].ID < a[i].ID:
			out = append(out, b[j])
			j++
		default:
			if a[i].Kind != b[j].Kind || a[i].Scale != b[j].Scale {
				return nil, false
			}
			c := a[i]
			c.Indexed = c.Indexed || b[j].Indexed
			out = append(out, c)
			i++
			j++
		}
	}
	return out, true
}

// compareRows compares the rows a and b in the order of a part: the tenant
// ID, the time index value, and the sequence number.
func compareRows(a, b *Row) int {
	if c := strings.Compare(a.Tenant, b.Tenant); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Time, b.Time); c != 0 {
		return c
	}
	return cmp.Compare(a.Seq, b.Seq)
}

// sortedRows returns a copy of rows, sorted in the order of a part.
func sortedRows(rows []Row) []Row {
	out := slices.Clone(rows)
	slices.SortFunc(out, func(a, b Row) int { return compareRows(&a, &b) })
	return out
}

// markKind is the kind of a deletion of rows of the MemParts.
type markKind uint8

const (
	markTable markKind = iota + 1
	markTenant
	markExpire
)

// mark is a deletion of rows at the LSN lsn. A version keeps it with the
// rows that it deletes, so that a snapshot before lsn still reads them: the
// writer drops the rows only in the version after the KV Store holds the
// entry of the deletion.
type mark struct {
	lsn    uint64
	kind   markKind
	table  uint64
	tenant string
	day    int32
	// maxTime is the highest time index value that an expiry deletes.
	maxTime int64
}

// deletes reports whether m deletes the row r of the day key.
func (m *mark) deletes(key dayKey, r *Row) bool {
	if m.table != key.table || r.LSN >= m.lsn {
		return false
	}
	switch m.kind {
	case markTable:
		return true
	case markTenant:
		return r.Tenant == m.tenant
	case markExpire:
		return key.day == m.day && r.Time <= m.maxTime
	}
	return false
}

// memView is a MemPart as a version holds it: its rows up to the length of
// the version, and the hash of the part that a flush wrote them to, when
// the version is the one before the KV Store holds that part. The version
// before the write of an entry that changes the columns of the table holds
// the rows before the change, with the change in alters.
type memView struct {
	part    *memPart
	flushed bool
	into    fileHash
	alters  []memAlter
}

// memAlter is a change of the columns of the table of a MemPart at the LSN
// lsn, as the version before the write of its entry holds it: the change
// drops the fields of the columns of gone from the rows before it, and adds
// the fields adds, as it did to the rows of head.
type memAlter struct {
	lsn  uint64
	gone map[uint32]bool
	adds []field
}

// value returns the value of the row r of mv as a snapshot at lsn reads it:
// with each change of mv at lsn or before it, after r.
func (mv *memView) value(r *Row, lsn uint64) []byte {
	v := r.Value
	for _, a := range mv.alters {
		if a.lsn <= lsn && r.LSN < a.lsn {
			v = alterValue(v, a.gone, a.adds)
		}
	}
	return v
}

// version is the state of the MemParts that a snapshot reads, with the
// number that pins the files that the snapshot can read. The writer
// publishes a version before each write to the KV Store that adds rows or a
// part, and after each write that deletes rows or a part, so that the
// version of a snapshot always holds the rows and the files that its view
// of the KV Store needs.
type version struct {
	id    uint64
	mem   map[dayKey]memView
	marks []mark
}

// visible reports whether a snapshot at lsn reads the row r of the MemPart
// key of v, before it checks the flush of the MemPart.
func (v *version) visible(key dayKey, r *Row, lsn uint64) bool {
	if r.LSN > lsn {
		return false
	}
	for i := range v.marks {
		if m := &v.marks[i]; m.lsn <= lsn && m.deletes(key, r) {
			return false
		}
	}
	return true
}
