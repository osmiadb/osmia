package txn

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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

// ColumnarSnapshot reads the rows of the Append-Only tables at the state of
// a snapshot. The arguments of ScanColumnar have only built-in types, so
// that the storage declares the same method without an import of this
// package.
type ColumnarSnapshot interface {
	// ScanColumnar calls fn with each row of the Append-Only table: of the
	// tenant tenant alone when oneTenant is true, and of every tenant
	// otherwise, whose time index values are from timeMin up to timeMax,
	// both in the range. equal holds, by column ID, the canonical payloads
	// of the values of a column: the scan can skip a row group that holds
	// none of them in the column, and still gives the other rows of the row
	// groups that it reads. fn gets the tenant ID, the time index value in
	// microseconds since the Unix epoch, the sequence number, and the
	// canonical value of each row, which it can keep. ScanColumnar stops at
	// the first error of fn, and returns it.
	ScanColumnar(table uint64, tenant string, oneTenant bool, timeMin, timeMax int64, equal map[uint32][][]byte, fn func(tenant string, time int64, seq uint64, value []byte) error) error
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
	// ColumnarSnapshot says.
	Equal map[uint32][][]byte
}

// ColumnarRow is a row of an Append-Only table that a transaction reads.
type ColumnarRow struct {
	// Tenant is the tenant ID of the row, or empty in a table with no
	// tenant column.
	Tenant string
	// Time is the time index value of the row, in microseconds since the
	// Unix epoch.
	Time int64
	// Value is the canonical value of the row: a field for each column
	// whose value is not NULL, in increasing order of the column IDs.
	Value []byte
}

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
}

// columnarWrites is what a transaction writes to the Append-Only tables:
// its appends, by table, tenant, and day, in the order of their first rows,
// its deletions, in their order, and the tenants whose rows of the snapshot
// it deleted.
type columnarWrites struct {
	groups map[appendKey]*appendGroup
	order  []*appendGroup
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
		g.times = append(g.times, r.Time)
		g.values = append(g.values, r.Value)
		g.points = append(g.points, point)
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

// ScanColumnar calls fn with each row of the Append-Only table def that t
// reads in the range of o: the rows of the snapshot that no deletion of t
// removed, and then the rows that t appended, by tenant and UTC day in the
// order of the first row of each, and in the order of their appends in each.
// It records no read: the caller records the range of the conflicts of the
// rows. It fails at once when t failed before. It stops at the first error
// of fn, and returns it.
func (t *Tx) ScanColumnar(def *catalog.Table, o ColumnarScan, fn func(ColumnarRow) error) error {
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
	if !skip {
		err := t.snapshot.ScanColumnar(uint64(def.ID), one, oneTenant, o.TimeMin, o.TimeMax, o.Equal, func(rt string, time int64, _ uint64, value []byte) error {
			if each && w.hidden(def.ID, tenantOf(rt)) {
				return nil
			}
			return fn(ColumnarRow{Tenant: rt, Time: time, Value: value})
		})
		if err != nil {
			return err
		}
	}
	for _, g := range w.order {
		if g.key.table != def.ID || (oneTenant && g.key.tenant != o.Tenant) {
			continue
		}
		rt, _ := g.key.tenant.Get()
		for i, time := range g.times {
			if time < o.TimeMin || time > o.TimeMax {
				continue
			}
			if err := fn(ColumnarRow{Tenant: rt, Time: time, Value: g.values[i]}); err != nil {
				return err
			}
		}
	}
	return nil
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
