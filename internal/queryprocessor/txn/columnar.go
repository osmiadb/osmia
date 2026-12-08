package txn

import (
	"cmp"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The rows of an Append-Only table are in the Columnar Store, apart from the
// keys of the Table / State layer. A transaction reads the rows of its
// snapshot through ColumnarSnapshot, and keeps its own appends and the
// deletions of its TRUNCATE TABLE and PURGE TENANT in its buffer, so that
// its later statements read them. Its commit request carries them as
// Columnar mutations: the deletions, and an append of the rows of each
// table, tenant, and UTC day.
//
// An entry applies its deletions before its appends, and a deletion removes
// the rows of the entries before it. So a deletion forgets the rows that the
// transaction appended to its table and tenant before it, and the rows that
// the transaction appends after it stay.
//
// The conflicts of the rows are ranges of the keys of the kind table_row,
// with the time index value as the only value of the key: no such key holds
// a row of an Append-Only table, so the ranges only meet the reads and the
// writes of the same table. An append writes the key of the time index value
// of each of its rows, a deletion writes the range of its tenant, or of the
// whole table, and a read of the rows records the range of the time index
// values that it reads.

// ColumnarRead is a scan of the rows of an Append-Only table at the state of
// a snapshot, and ColumnarBatch some of its rows. Both are structs of
// built-in types, which the State Machine declares as the same types, so
// that it declares ScanColumnar without an import of this package.
//
// A scan reads the rows of the table Table: of the tenant Tenant alone when
// OneTenant is true, and of every tenant otherwise, whose time index values
// are from TimeMin up to TimeMax, both in the range. It gives them in the
// order of the time index values and of the sequence numbers, in each UTC
// day, for one tenant, and in the reverse order when Reverse is true. After
// gives only the rows after the place of the time AfterTime and the
// sequence number AfterSeq in that order, and lets the scan start there.
// Columns are the IDs of the columns whose fields the values hold, or nil
// for every column. Equal holds, by column ID, the canonical payloads of
// the values of a column: the scan can skip a row group that holds none of
// them in the column, and still gives the other rows of the row groups
// that it reads. Select, when it is not nil, gets the rows of the scan,
// with the fields of the columns of Filter in their values, before the
// scan decodes their other columns, and returns the indexes of the rows to
// keep, in increasing order. It runs inside the scan, so it must not read
// the snapshot.
type ColumnarRead = struct {
	Table            uint64
	Tenant           string
	OneTenant        bool
	TimeMin, TimeMax int64
	Reverse          bool
	After            bool
	AfterTime        int64
	AfterSeq         uint64
	Columns          []uint32
	Equal            map[uint32][][]byte
	Filter           []uint32
	Select           func(ColumnarBatch) ([]int, error)
}

// ColumnarBatch holds rows of an Append-Only table, by their index: the
// tenant ID, or empty in a table with no tenant column, the time index
// value in microseconds since the Unix epoch, the sequence number, and the
// canonical value, which holds at least the fields of the columns that the
// scan asked for. The receiver can keep the rows.
type ColumnarBatch = struct {
	Tenants []string
	Times   []int64
	Seqs    []uint64
	Values  [][]byte
}

// ColumnarSnapshot reads the rows of the Append-Only tables at the state of
// a snapshot.
type ColumnarSnapshot interface {
	// ScanColumnar calls fn with the rows of the scan r in batches. It
	// stops at the first error of fn, and returns it.
	ScanColumnar(r ColumnarRead, fn func(ColumnarBatch) error) error
}

// ColumnarScan narrows the rows of a scan of an Append-Only table.
type ColumnarScan struct {
	// Tenant is the tenant whose rows the scan reads, or the zero ID for the
	// rows of every tenant, and of a table with no tenant column.
	Tenant tenant.ID
	// TimeMin and TimeMax are the lowest and the highest time index values
	// of the rows, both in the range.
	TimeMin, TimeMax int64
	// Equal holds the canonical payloads of the values of some columns, by
	// their IDs: a hint that lets the scan skip row groups, as
	// ColumnarRead says.
	Equal map[uint32][][]byte
	// Reverse, After, AfterTime, AfterSeq, Columns, Filter, and Select are
	// those of ColumnarRead.
	Reverse   bool
	After     bool
	AfterTime int64
	AfterSeq  uint64
	Columns   []uint32
	Filter    []uint32
	Select    func(ColumnarBatch) ([]int, error)
}

// ColumnarRow is a row of an Append-Only table that a transaction reads.
type ColumnarRow struct {
	// Tenant is the tenant ID of the row, or empty in a table with no
	// tenant column.
	Tenant string
	// Time is the time index value of the row, in microseconds since the
	// Unix epoch.
	Time int64
	// Seq is the sequence number of the row.
	Seq uint64
	// Value is the canonical value of the row: a field for each column
	// whose value is not NULL, in increasing order of the column IDs.
	Value []byte
}

// EachColumnarRow returns the function of the batches of a scan that calls
// fn with each row of a batch, in its order.
func EachColumnarRow(fn func(ColumnarRow) error) func(ColumnarBatch) error {
	return func(b ColumnarBatch) error {
		for i := range b.Times {
			if err := fn(ColumnarRow{Tenant: b.Tenants[i], Time: b.Times[i], Seq: b.Seqs[i], Value: b.Values[i]}); err != nil {
				return err
			}
		}
		return nil
	}
}

// columnarBatchRows and columnarBatchBytes bound each batch that ScanColumnar
// of a Tx builds of the rows of the snapshot and of its own appends. A batch
// always holds at least one row.
const (
	columnarBatchRows  = 2048
	columnarBatchBytes = 1 << 20
)

// Appended is a row that a statement appends to an Append-Only table.
type Appended struct {
	// Tenant is the tenant ID of the row: the zero ID in a table with no
	// tenant column.
	Tenant tenant.ID
	// Time is the time index value of the row, in microseconds since the
	// Unix epoch.
	Time int64
	// Value is the canonical value of the row.
	Value []byte
}

// appendKey is the table, the tenant, and the UTC day of the rows of one
// append of a commit request.
type appendKey struct {
	table  catalog.ObjectID
	tenant tenant.ID
	day    int32
}

// appendGroup is the rows that a transaction appends to one table, of one
// tenant, in one UTC day, in the order of their appends.
type appendGroup struct {
	key appendKey
	def *catalog.Table
	// times and values are the time index values and the canonical values
	// of the rows, and points the keys of the conflicts of the rows, in the
	// order of the rows.
	times  []int64
	values [][]byte
	points [][]byte
	// locals are the numbers of the rows among the appends of the
	// transaction to their table and tenant, from 1, in the order of the
	// appends.
	locals []uint64
}

// seqScope is a table and a tenant, whose rows have one counter of the
// sequence numbers.
type seqScope struct {
	table  catalog.ObjectID
	tenant tenant.ID
}

// columnarWrites is what a transaction writes to the Append-Only tables:
// its appends, by table, tenant, and day, in the order of their first rows,
// its deletions, in their order, and the tenants whose rows of the snapshot
// it deleted.
type columnarWrites struct {
	groups map[appendKey]*appendGroup
	order  []*appendGroup
	// appended is the number of the rows that the transaction appended to
	// each table and tenant, with those that a deletion forgot.
	appended map[seqScope]uint64
	// deletes are the deletions of TRUNCATE TABLE, and purges the tenants
	// of PURGE TENANT, whose deletions depend on the catalog of the commit.
	deletes []logentry.ColumnarDelete
	purges  []tenant.ID
	// truncated holds the deletion of the rows of the snapshot of each
	// table, and purged the tenants whose rows of the snapshot each table
	// lost.
	truncated map[catalog.ObjectID]truncation
	purged    map[tenant.ID]bool
	// spans are the ranges of the keys of the conflicts that the deletions
	// write.
	spans []commitrequest.Range
}

// empty reports whether the transaction wrote nothing to the Append-Only
// tables.
func (w *columnarWrites) empty() bool {
	return len(w.order) == 0 && len(w.deletes) == 0 && len(w.purges) == 0
}

// Append adds the rows rows to the Append-Only table def, as a statement of
// t appends them, in their order. The account of t counts each row as a
// write of the key of its conflict with its value. When the writes would grow
// over their limit, t fails with TX_TOO_LARGE, and Append returns the
// failure: t keeps the rows before it, and must not commit.
func (t *Tx) Append(def *catalog.Table, rows []Appended) error {
	if !def.AppendOnly {
		return fmt.Errorf("append rows to the table %d, which is not an Append-Only table", def.ID)
	}
	w := &t.columnar
	for _, r := range rows {
		point, err := appendPoint(def, r.Tenant, r.Time)
		if err != nil {
			return err
		}
		if err := t.acct.WriteOfSize(point, len(r.Value)); err != nil {
			return err
		}
		k := appendKey{table: def.ID, tenant: r.Tenant, day: logentry.PartitionDayOf(r.Time)}
		g, ok := w.groups[k]
		if !ok {
			if w.groups == nil {
				w.groups = map[appendKey]*appendGroup{}
			}
			g = &appendGroup{key: k, def: def}
			w.groups[k] = g
			w.order = append(w.order, g)
		}
		if w.appended == nil {
			w.appended = map[seqScope]uint64{}
		}
		sc := seqScope{table: def.ID, tenant: r.Tenant}
		w.appended[sc]++
		g.times = append(g.times, r.Time)
		g.values = append(g.values, r.Value)
		g.points = append(g.points, point)
		g.locals = append(g.locals, w.appended[sc])
	}
	return nil
}

// appendPoint returns the key of the conflict of a row of the Append-Only
// table def of the tenant ten whose time index value is micros.
func appendPoint(def *catalog.Table, ten tenant.ID, micros int64) ([]byte, error) {
	kt, err := columnarTenant(def, ten)
	if err != nil {
		return nil, err
	}
	return keyspace.TableRowKey(uint64(def.ID), kt, []keyspace.Value{keyspace.Int64(micros)})
}

// columnarTenant returns the tenant part of the keys of the conflicts of the
// rows of def of the tenant ten.
func columnarTenant(def *catalog.Table, ten tenant.ID) (keyspace.Tenant, error) {
	if !def.HasTenant() {
		return keyspace.NoTenant(), nil
	}
	s, ok := ten.Get()
	if !ok {
		return keyspace.Tenant{}, fmt.Errorf("a row of the Append-Only table %d, which has a tenant column, has no tenant ID", def.ID)
	}
	return keyspace.ForTenant(s), nil
}

// ColumnarRange returns the range of the keys of the conflicts of the rows
// of the Append-Only table def of the tenant ten, or of every tenant for the
// zero ID, whose time index values are from lo up to hi, both in the range.
// A read of the rows of every tenant of a table with a tenant column has the
// range of the whole table: the keys of the tenants are apart.
func ColumnarRange(def *catalog.Table, ten tenant.ID, lo, hi int64) (lower, upper []byte, err error) {
	if _, one := ten.Get(); def.HasTenant() && !one {
		span := keyspace.TableRowGroupSpan(uint64(def.ID))
		return span.Start, span.End, nil
	}
	kt, err := columnarTenant(def, ten)
	if err != nil {
		return nil, nil, err
	}
	if lower, err = keyspace.TableRowKey(uint64(def.ID), kt, []keyspace.Value{keyspace.Int64(lo)}); err != nil {
		return nil, nil, err
	}
	last, err := keyspace.TableRowKey(uint64(def.ID), kt, []keyspace.Value{keyspace.Int64(hi)})
	if err != nil {
		return nil, nil, err
	}
	return lower, commitrequest.Point(last).Upper, nil
}

// TruncateColumnar deletes the rows of the Append-Only table def of the
// tenant ten, or of every tenant for the zero ID: the rows at the snapshot,
// and the rows that t appended to the table and the tenant before. The rows
// that t appends after it stay. The commit writes the range of the conflicts
// of the rows that it deletes.
func (t *Tx) TruncateColumnar(def *catalog.Table, ten tenant.ID) error {
	if err := t.Failed(); err != nil {
		return err
	}
	if !def.AppendOnly {
		return fmt.Errorf("truncate the rows of the table %d in the Columnar Store, and it is not an Append-Only table", def.ID)
	}
	d := logentry.ColumnarDelete{TableID: uint64(def.ID)}
	scope := keyspace.AllTenants()
	if s, ok := ten.Get(); ok && def.HasTenant() {
		d.HasTenant, d.Tenant = true, s
		scope = keyspace.ForTenant(s).Scope()
	} else {
		ten = tenant.ID{}
	}
	span, err := keyspace.TableRowSpan(uint64(def.ID), scope)
	if err != nil {
		return err
	}
	w := &t.columnar
	w.forget(func(k appendKey) bool { return k.table == def.ID && (ten == tenant.ID{} || k.tenant == ten) }, t)
	w.deletes = append(w.deletes, d)
	w.spans = append(w.spans, commitrequest.Range{Lower: span.Start, Upper: span.End})
	if w.truncated == nil {
		w.truncated = map[catalog.ObjectID]truncation{}
	}
	tr := w.truncated[def.ID]
	if ten == (tenant.ID{}) {
		tr.all = true
	} else {
		if tr.tenants == nil {
			tr.tenants = map[tenant.ID]bool{}
		}
		tr.tenants[ten] = true
	}
	w.truncated[def.ID] = tr
	return nil
}

// PurgeColumnar deletes the rows of the tenant ten in each Append-Only table
// with a tenant column: the rows at the snapshot, and the rows that t
// appended for the tenant before. The rows that t appends after it stay. The
// commit deletes the rows of the tenant in each such table of its catalog,
// so the deletion reaches a table that another transaction created after
// the snapshot, and writes the range of the conflicts of the rows that it
// deletes in each.
func (t *Tx) PurgeColumnar(ten tenant.ID) error {
	if err := t.Failed(); err != nil {
		return err
	}
	if _, ok := ten.Get(); !ok {
		return fmt.Errorf("purge the rows of a tenant in the Columnar Store with no tenant ID")
	}
	w := &t.columnar
	w.forget(func(k appendKey) bool { return k.tenant == ten }, t)
	w.purges = append(w.purges, ten)
	if w.purged == nil {
		w.purged = map[tenant.ID]bool{}
	}
	w.purged[ten] = true
	return nil
}

// forget drops the appends of the groups whose keys drop says, and removes
// their rows from the count of the writes of t.
func (w *columnarWrites) forget(drop func(appendKey) bool, t *Tx) {
	w.order = slices.DeleteFunc(w.order, func(g *appendGroup) bool {
		if !drop(g.key) {
			return false
		}
		for i, p := range g.points {
			t.acct.UnwriteOfSize(p, len(g.values[i]))
		}
		delete(w.groups, g.key)
		return true
	})
}

// hidden reports whether a deletion of the transaction removed the rows of
// the snapshot of the table id of the tenant ten.
func (w *columnarWrites) hidden(id catalog.ObjectID, ten tenant.ID) bool {
	if tr, ok := w.truncated[id]; ok && (tr.all || tr.tenants[ten]) {
		return true
	}
	return w.purged[ten]
}

// ScanColumnar calls fn with the rows of the Append-Only table def that t
// reads in the range of o, in batches: the rows of the snapshot that no
// deletion of t removed, and the rows that t appended. It gives them in the
// order of ColumnarRead, and the rows that t appended have no sequence
// number before the commit: they come after every row of the snapshot with
// the same time index value, in the order of their appends, and their
// sequence numbers follow the highest sequence number of their table and
// tenant at the snapshot, in that order. A scan of every tenant of a table
// with a tenant column, which only a Query reads, gives the rows of the
// snapshot in the order of each day, and those of t after them. Select of
// o gets the rows that t appended with every field in their values.
//
// It records no read: the caller records the range of the conflicts of the
// rows. It fails at once when t failed before. It stops at the first error
// of fn, and returns it.
func (t *Tx) ScanColumnar(def *catalog.Table, o ColumnarScan, fn func(ColumnarBatch) error) error {
	if err := t.Failed(); err != nil {
		return err
	}
	w := &t.columnar
	one, oneTenant := o.Tenant.Get()
	if !def.HasTenant() {
		one, oneTenant = "", false
	}
	// each says whether the rows of the snapshot can be of tenants that a
	// deletion of t removed, which each row then checks.
	each := false
	skip := w.truncated[def.ID].all
	switch {
	case oneTenant:
		skip = w.hidden(def.ID, o.Tenant)
	case def.HasTenant():
		each = len(w.truncated[def.ID].tenants) > 0 || len(w.purged) > 0
	}
	own, err := t.ownRows(def, o, oneTenant)
	if err != nil {
		return err
	}
	m := &ownMerge{own: own, reverse: o.Reverse, ordered: oneTenant || !def.HasTenant(), fn: fn}
	if !skip {
		r := ColumnarRead{Table: uint64(def.ID), Tenant: one, OneTenant: oneTenant, TimeMin: o.TimeMin, TimeMax: o.TimeMax, Reverse: o.Reverse, After: o.After, AfterTime: o.AfterTime, AfterSeq: o.AfterSeq, Columns: o.Columns, Equal: o.Equal, Filter: o.Filter, Select: o.Select}
		err := t.snapshot.ScanColumnar(r, func(b ColumnarBatch) error {
			if each {
				b = dropHidden(b, func(rt string) bool { return w.hidden(def.ID, tenantOf(rt)) })
			}
			return m.batch(b)
		})
		if err != nil {
			return err
		}
	}
	return m.end()
}

// ownRow is a row that a transaction appended, as it reads it.
type ownRow struct {
	tenant string
	time   int64
	seq    uint64
	value  []byte
}

// ownRows returns the rows that t appended to the Append-Only table def in
// the range of o, of the tenant of o when oneTenant is true, that Select of
// o keeps, in the order of the scan.
func (t *Tx) ownRows(def *catalog.Table, o ColumnarScan, oneTenant bool) ([]ownRow, error) {
	w := &t.columnar
	var rows []ownRow
	highest := map[tenant.ID]uint64{}
	for _, g := range w.order {
		if g.key.table != def.ID || (oneTenant && g.key.tenant != o.Tenant) {
			continue
		}
		base, ok := highest[g.key.tenant]
		if !ok {
			var err error
			if base, err = t.highestSeq(def, g.key.tenant); err != nil {
				return nil, err
			}
			highest[g.key.tenant] = base
		}
		rt, _ := g.key.tenant.Get()
		for i, time := range g.times {
			r := ownRow{tenant: rt, time: time, seq: base + g.locals[i], value: g.values[i]}
			if time >= o.TimeMin && time <= o.TimeMax && o.isAfter(r) {
				rows = append(rows, r)
			}
		}
	}
	slices.SortFunc(rows, func(a, b ownRow) int {
		if c := cmp.Compare(a.time, b.time); c != 0 {
			return c
		}
		return cmp.Compare(a.seq, b.seq)
	})
	if o.Reverse {
		slices.Reverse(rows)
	}
	if o.Select == nil {
		return rows, nil
	}
	var kept []ownRow
	for at := 0; at < len(rows); {
		end := at + 1
		batchBytes := len(rows[at].value)
		for end < len(rows) && end-at < columnarBatchRows && batchBytes+len(rows[end].value) <= columnarBatchBytes {
			batchBytes += len(rows[end].value)
			end++
		}
		part := rows[at:end]
		var b ColumnarBatch
		for _, r := range part {
			b = appendBatchRow(b, r)
		}
		idx, err := o.Select(b)
		if err != nil {
			return nil, err
		}
		last := -1
		for _, i := range idx {
			if i <= last || i >= len(part) {
				return nil, fmt.Errorf("the selection of a scan of the table %d gives the index %d after %d, in %d rows", def.ID, i, last, len(part))
			}
			last = i
			kept = append(kept, part[i])
		}
		at = end
	}
	return kept, nil
}

// isAfter reports whether the row r is after the place of After of o in the
// order of the scan, or whether o has no After.
func (o *ColumnarScan) isAfter(r ownRow) bool {
	if !o.After {
		return true
	}
	c := cmp.Or(cmp.Compare(r.time, o.AfterTime), cmp.Compare(r.seq, o.AfterSeq))
	if o.Reverse {
		return c < 0
	}
	return c > 0
}

// highestSeq returns the highest sequence number of the rows of the table
// def and the tenant ten at the snapshot of t, or 0 when it has none.
func (t *Tx) highestSeq(def *catalog.Table, ten tenant.ID) (uint64, error) {
	kt, err := columnarTenant(def, ten)
	if err != nil {
		return 0, err
	}
	key, err := keyspace.ColumnarSeqKey(uint64(def.ID), kt)
	if err != nil {
		return 0, err
	}
	value, found, err := t.snapshot.Get(key)
	if err != nil || !found {
		return 0, err
	}
	var c internalv1.ColumnarSeqCounter
	if err := proto.Unmarshal(value, &c); err != nil {
		return 0, fmt.Errorf("decode the counter of the sequence numbers of the table %d: %w", def.ID, err)
	}
	return c.GetHighestSeq(), nil
}

// appendBatchRow returns b with the row r after its rows.
func appendBatchRow(b ColumnarBatch, r ownRow) ColumnarBatch {
	b.Tenants = append(b.Tenants, r.tenant)
	b.Times = append(b.Times, r.time)
	b.Seqs = append(b.Seqs, r.seq)
	b.Values = append(b.Values, r.value)
	return b
}

// dropHidden returns the rows of b whose tenants hidden does not hide.
func dropHidden(b ColumnarBatch, hidden func(tenant string) bool) ColumnarBatch {
	var out ColumnarBatch
	for i, rt := range b.Tenants {
		if !hidden(rt) {
			out.Tenants = append(out.Tenants, rt)
			out.Times = append(out.Times, b.Times[i])
			out.Seqs = append(out.Seqs, b.Seqs[i])
			out.Values = append(out.Values, b.Values[i])
		}
	}
	return out
}

// ownMerge merges the batches of the rows of a snapshot with the rows that
// the transaction appended, as ScanColumnar says, and passes the batches of
// the merge to fn. It passes a batch on at the end of each batch of the
// snapshot, so that a receiver that stops leaves the rest of the snapshot
// unread.
type ownMerge struct {
	own     []ownRow
	reverse bool
	// ordered is false for a scan of every tenant, whose own rows come
	// after the rows of the snapshot.
	ordered bool
	fn      func(ColumnarBatch) error
	out     ColumnarBatch
	bytes   int
}

// before reports whether the own row r comes before the row of the
// snapshot at the time time: after every row of the snapshot with the same
// time, in the order of the scan.
func (m *ownMerge) before(r ownRow, time int64) bool {
	if m.reverse {
		return r.time >= time
	}
	return r.time < time
}

// add adds the row r to the batch, and passes the batch on when it reaches
// columnarBatchRows or columnarBatchBytes.
func (m *ownMerge) add(r ownRow) error {
	if len(m.out.Times) > 0 && m.bytes+len(r.value) > columnarBatchBytes {
		if err := m.flush(); err != nil {
			return err
		}
	}
	m.out = appendBatchRow(m.out, r)
	m.bytes += len(r.value)
	if len(m.out.Times) == columnarBatchRows || m.bytes >= columnarBatchBytes {
		return m.flush()
	}
	return nil
}

// flush passes the batch on, when it has rows.
func (m *ownMerge) flush() error {
	if len(m.out.Times) == 0 {
		return nil
	}
	b := m.out
	m.out = ColumnarBatch{}
	m.bytes = 0
	return m.fn(b)
}

// batch merges the rows of the batch b of the snapshot.
func (m *ownMerge) batch(b ColumnarBatch) error {
	for i, time := range b.Times {
		for m.ordered && len(m.own) > 0 && m.before(m.own[0], time) {
			if err := m.add(m.own[0]); err != nil {
				return err
			}
			m.own = m.own[1:]
		}
		if err := m.add(ownRow{tenant: b.Tenants[i], time: time, seq: b.Seqs[i], value: b.Values[i]}); err != nil {
			return err
		}
	}
	return m.flush()
}

// end passes the own rows that are left.
func (m *ownMerge) end() error {
	for _, r := range m.own {
		if err := m.add(r); err != nil {
			return err
		}
	}
	m.own = nil
	return m.flush()
}

// tenantOf returns the tenant ID s of a row of a table with a tenant column,
// which the table stored, so it follows the rule of tenant IDs.
func tenantOf(s string) tenant.ID {
	id, _ := tenant.Parse(s, "the tenant ID of a row")
	return id
}

// columnarRequest adds to req the Columnar mutations of t and the ranges of
// their conflicts: the deletions of TRUNCATE TABLE, the deletions of PURGE
// TENANT in each Append-Only table with a tenant column of tables, the
// tables of the catalog of the commit, and an append of the rows of each
// table, tenant, and day. It writes the key of the conflict of each row once.
func (w *columnarWrites) request(req *commitrequest.Request, tables []*catalog.Table) error {
	type delKey struct {
		table  uint64
		tenant string
		one    bool
	}
	seen := map[delKey]bool{}
	addDelete := func(d logentry.ColumnarDelete) {
		k := delKey{table: d.TableID, tenant: d.Tenant, one: d.HasTenant}
		if seen[k] {
			return
		}
		seen[k] = true
		req.ColumnarDeletes = append(req.ColumnarDeletes, d)
	}
	for _, d := range w.deletes {
		addDelete(d)
	}
	req.Writes = append(req.Writes, w.spans...)
	for _, ten := range w.purges {
		s, _ := ten.Get()
		for _, def := range tables {
			if !def.AppendOnly || !def.HasTenant() {
				continue
			}
			addDelete(logentry.ColumnarDelete{TableID: uint64(def.ID), HasTenant: true, Tenant: s})
			span, err := keyspace.TableRowSpan(uint64(def.ID), keyspace.ForTenant(s).Scope())
			if err != nil {
				return err
			}
			req.Writes = append(req.Writes, commitrequest.Range{Lower: span.Start, Upper: span.End})
		}
	}
	points := map[string]bool{}
	for _, g := range w.order {
		a, err := g.append()
		if err != nil {
			return err
		}
		req.ColumnarAppends = append(req.ColumnarAppends, a)
		for _, p := range g.points {
			if !points[string(p)] {
				points[string(p)] = true
				req.Writes = append(req.Writes, commitrequest.Point(p))
			}
		}
	}
	return nil
}

// buildAgain builds the canonical value of each row that t appended to an
// Append-Only table whose definition in c changed again, through b, with
// the definition of c. The account of t counts the new values in place of
// the old ones. It fails when a row does not build, or the writes grow over
// their limit, and t must not commit.
func (w *columnarWrites) buildAgain(t *Tx, c catalog.Reader, b Builder) error {
	for _, g := range w.order {
		d, found, err := c.Descriptor(g.def.ID)
		if err != nil {
			return err
		}
		def, ok := d.(*catalog.Table)
		if !found || !ok {
			return fmt.Errorf("build the rows appended to the table %d again: the catalog of the commit has no such table", g.def.ID)
		}
		same, err := sameDefinition(g.def, def)
		if err != nil {
			return err
		}
		if same {
			continue
		}
		name := t.tableName(def.ID)
		for i, v := range g.values {
			value, err := b.Append(g.def, def, name, v)
			if err != nil {
				return err
			}
			t.acct.UnwriteOfSize(g.points[i], len(v))
			if err := t.acct.WriteOfSize(g.points[i], len(value)); err != nil {
				return err
			}
			g.values[i] = value
		}
		g.def = def
		testport.Scene(sceneAppendsBuiltAgain)
	}
	return nil
}

// sceneAppendsBuiltAgain is the scene of the test-only build in which
// buildAgain builds the appends to an Append-Only table again, because a
// change of its definition committed after the snapshot.
const sceneAppendsBuiltAgain = "alter_appends_built_again"

// append returns the append of the rows of g, with the key of the counter
// of the sequence numbers of its table and tenant. The Adjudicator gives the
// sequence numbers.
func (g *appendGroup) append() (commitrequest.ColumnarAppend, error) {
	def := g.def
	kt, err := columnarTenant(def, g.key.tenant)
	if err != nil {
		return commitrequest.ColumnarAppend{}, err
	}
	seq, err := keyspace.ColumnarSeqKey(uint64(def.ID), kt)
	if err != nil {
		return commitrequest.ColumnarAppend{}, err
	}
	a := logentry.ColumnarAppend{
		TableID:           uint64(def.ID),
		PartitionDay:      g.key.day,
		HasTenant:         def.HasTenant(),
		TimeIndexColumnID: uint32(def.TimeIndexColumn),
		Columns:           ColumnarColumns(def),
		Timestamps:        g.times,
		Rows:              g.values,
	}
	if def.HasTenant() {
		a.Tenant, _ = g.key.tenant.Get()
	}
	return commitrequest.ColumnarAppend{SeqKey: seq, ColumnarAppend: a}, nil
}

// ColumnarColumns returns the columns of the Append-Only table def as the
// Columnar Store stores them, in increasing order of their IDs.
func ColumnarColumns(def *catalog.Table) []logentry.ColumnarColumnSpec {
	indexed := map[catalog.ColumnID]bool{}
	for _, ix := range def.Indexes {
		indexed[ix.Column] = true
	}
	out := make([]logentry.ColumnarColumnSpec, len(def.Columns))
	for i, c := range def.Columns {
		out[i] = logentry.ColumnarColumnSpec{
			ColumnID: uint32(c.ID),
			Kind:     catalog.ColumnKind(c.Type),
			Nullable: c.Type.Nullable(),
			Indexed:  indexed[c.ID],
		}
		if s := c.Type.Scale(); s > 0 {
			out[i].Scale = uint8(s)
		}
	}
	slices.SortFunc(out, func(a, b logentry.ColumnarColumnSpec) int { return cmp.Compare(a.ColumnID, b.ColumnID) })
	return out
}
