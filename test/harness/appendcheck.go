package harness

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The checks of the Append-Only tables of a run on a server follow their
// rows through the committed entries, in the model of the tables of
// CheckTransactions: each row of an Append-Only table is a row of its table
// in the model, at a key of its own that no key of the Table / State layer
// has, so that the reads of the tables, which the model runs, read them as
// they read the rows of a standard table.
//
//   - CL-1 and TX-2: the entry of a batch appends exactly the rows of the
//     INSERT statements and of the AppendBatch elements of the batch, as its
//     statements compute them on the state before the entry, in the same
//     entry as the other writes of the batch. A batch that fails appends
//     nothing, as no entry has its marker. An entry without a marker appends
//     no row, and deletes no row but by the expiry of a TTL, which deletes
//     only the rows of a day whose time index values are more than the TTL
//     before the leader time of the entry.
//   - TX-2: the entry of a batch deletes the rows of each TRUNCATE TABLE of
//     an Append-Only table, and of each Append-Only table with a tenant
//     column for PURGE TENANT, and the numbers of the rows of an append
//     continue the counter of their table and tenant, which the entry
//     writes.
//   - TX-4: a batch with an AppendBatch row that breaks CHECK, or has a value
//     of another type, fails with that error, with the index of the
//     AppendBatch and of the row in the metadata.
//
// The reads of the Append-Only tables, with date_trunc, time_bucket,
// date_part, and percentile, are checked as the reads of the other tables
// are.

// aoKeyPrefix begins the keys of the rows of the Append-Only tables in the
// model. No key of the Table / State layer, and no range that an entry
// deletes, begins with it.
const aoKeyPrefix = "\xff\xffappend-only\x00"

// aoKey returns the key of the model of the row of the Append-Only table
// table of the tenant tn, with the time index value at and the sequence
// number seq.
func aoKey(table catalog.ObjectID, tn string, at int64, seq uint64) string {
	return fmt.Sprintf("%s%d\x00%s\x00%d\x00%d", aoKeyPrefix, table, tn, at, seq)
}

// aoKeyParts returns the tenant and the time index value of the row of the
// model at key, and false for a key that is not of such a row.
func aoKeyParts(key string) (tn string, at int64, ok bool) {
	rest, ok := strings.CutPrefix(key, aoKeyPrefix)
	if !ok {
		return "", 0, false
	}
	f := strings.Split(rest, "\x00")
	if len(f) != 4 {
		return "", 0, false
	}
	at, err := strconv.ParseInt(f[2], 10, 64)
	return f[1], at, err == nil
}

// appendedRow is a row that an entry appends to an Append-Only table.
type appendedRow struct {
	tenant string
	at     int64
	seq    uint64
	values []Value
}

// decodeAppend returns the rows of the append a to the Append-Only table t.
func decodeAppend(t *catalog.Table, a logentry.ColumnarAppend) ([]appendedRow, error) {
	out := make([]appendedRow, len(a.Rows))
	for j, v := range a.Rows {
		values, err := decodeAppendValue(t, v)
		if err != nil {
			return nil, fmt.Errorf("row %d of the append to the table %d: %w", j, t.ID, err)
		}
		out[j] = appendedRow{tenant: a.Tenant, at: a.Timestamps[j], seq: a.FirstSeq + uint64(j), values: values}
	}
	return out, nil
}

// decodeAppendValue returns the values of the columns of the Append-Only
// table t in the canonical value of a row: a field for each column whose
// value is not NULL, in increasing order of the column IDs, each with the
// unsigned varint of the column ID, the unsigned varint of 1 more than the
// length of the payload, and the payload. A column without a field is NULL.
// It decodes the kinds of the columns of the load.
func decodeAppendValue(t *catalog.Table, value []byte) ([]Value, error) {
	row := make([]Value, len(t.Columns))
	for i := range row {
		row[i] = NullValue()
	}
	for rest := value; len(rest) > 0; {
		id, n := binary.Uvarint(rest)
		if n <= 0 {
			return nil, fmt.Errorf("the value has no valid column ID")
		}
		rest = rest[n:]
		h, m := binary.Uvarint(rest)
		if m <= 0 || h == 0 || h-1 > uint64(len(rest)-m) {
			return nil, fmt.Errorf("the field of the column ID %d has no valid header", id)
		}
		payload := rest[m : m+int(h-1)]
		rest = rest[m+int(h-1):]
		pos, ok := t.ColumnIndex(catalog.ColumnID(id))
		if !ok {
			return nil, fmt.Errorf("the value has a field of the column ID %d, which the table does not have", id)
		}
		c := t.Columns[pos]
		v, err := appendPayload(c.Type, payload)
		if err != nil {
			return nil, fmt.Errorf("the column %s: %w", c.Name, err)
		}
		if row[pos], err = valueOf(v, c.Type); err != nil {
			return nil, fmt.Errorf("the column %s: %w", c.Name, err)
		}
	}
	return row, nil
}

// appendPayload returns the value of the type t of the payload of a field.
func appendPayload(t types.Type, payload []byte) (types.Value, error) {
	//exhaustive:ignore
	switch t.Kind() {
	case types.Int64, types.Timestamp:
		n, size := binary.Varint(payload)
		if size <= 0 || size != len(payload) {
			return types.Value{}, fmt.Errorf("the payload is not a varint")
		}
		if t.Kind() == types.Int64 {
			return types.Int64Value(n), nil
		}
		ts, ok := timeval.TimestampFromMicros(n)
		if !ok {
			return types.Value{}, fmt.Errorf("the TIMESTAMP is outside the range of TIMESTAMP")
		}
		return types.TimestampValue(ts), nil
	case types.Float64:
		if len(payload) != 8 {
			return types.Value{}, fmt.Errorf("the FLOAT64 has %d bytes, not 8", len(payload))
		}
		return types.Float64Value(math.Float64frombits(binary.BigEndian.Uint64(payload))), nil
	case types.String:
		if !utf8.Valid(payload) {
			return types.Value{}, fmt.Errorf("the STRING is not UTF-8")
		}
		return types.StringValue(string(payload)), nil
	}
	return types.Value{}, notRunForm("an Append-Only column of the type %s", t)
}

// aoRowKey returns the text of the key of a row of an Append-Only table in
// the model: its tenant, its time index value, and its sequence number,
// which no other row of the table has.
func aoRowKey(r appendedRow) string {
	return fmt.Sprintf("[%q,%d,%d]", r.tenant, r.at, r.seq)
}

// applyColumnar applies the Columnar mutations of the entry with the changes
// ch to the rows of the model, and calls changed with each table whose rows
// change. The deletions and the expiries of an entry come before its
// appends, as the State Machine requires, so each removes the rows of the
// entries before it. The model keeps no row of an append that does not
// decode, and no value of a counter that does not decode:
// checkColumnarWrites reports both.
func (m *txModel) applyColumnar(ch *entryChanges, changed func(id catalog.ObjectID)) {
	for _, r := range ch.ranges {
		span := keyspace.Span{Start: r.Lower, End: r.Upper}
		for key := range m.seqs {
			if span.Contains([]byte(key)) {
				delete(m.seqs, key)
			}
		}
	}
	for key, v := range ch.seqs {
		if n, err := seqValue(v); err == nil {
			m.seqs[key] = n
		}
	}
	remove := func(id catalog.ObjectID, drop func(tn string, at int64) bool) {
		for key := range m.rows[id] {
			if tn, at, ok := aoKeyParts(key); ok && drop(tn, at) {
				m.removeRow(id, key)
				changed(id)
			}
		}
	}
	for _, mu := range ch.columnar {
		switch x := mu.(type) {
		case logentry.ColumnarDelete:
			remove(catalog.ObjectID(x.TableID), func(tn string, _ int64) bool { return !x.HasTenant || tn == x.Tenant })
		case logentry.ExpireColumnarParts:
			for _, p := range x.Partitions {
				remove(catalog.ObjectID(x.TableID), func(_ string, at int64) bool {
					return logentry.PartitionDayOf(at) == p.PartitionDay && at <= p.MaxTimestamp
				})
			}
		}
	}
	for _, mu := range ch.columnar {
		a, ok := mu.(logentry.ColumnarAppend)
		if !ok {
			continue
		}
		id := catalog.ObjectID(a.TableID)
		t := m.tables[id]
		if t == nil {
			continue
		}
		rows, err := decodeAppend(t, a)
		if err != nil {
			continue
		}
		for _, r := range rows {
			m.putRow(id, aoKey(id, r.tenant, r.at, r.seq), storedRow{key: aoRowKey(r), values: r.values})
		}
		changed(id)
	}
}

// seqValue returns the highest sequence number in the value of a counter of
// the sequence numbers.
func seqValue(v []byte) (uint64, error) {
	var c internalv1.ColumnarSeqCounter
	if err := proto.Unmarshal(v, &c); err != nil {
		return 0, fmt.Errorf("decode a counter of the sequence numbers: %w", err)
	}
	return c.GetHighestSeq(), nil
}

// appendedBy is the rows that the statements of a batch append to an
// Append-Only table: its INSERT statements and its AppendBatch elements, in
// their order.
type appendedBy struct {
	table *catalog.Table
	rows  [][]Value
}

// appendGroup is the table, the tenant, and the UTC day of rows that an
// entry appends.
type appendGroup struct {
	table  catalog.ObjectID
	tenant string
	day    int32
}

// checkColumnarWrites checks the Columnar mutations of the entry with the
// changes ch, and the counters of the sequence numbers that it writes,
// against the statements of its batch, which b ran. add adds a violation
// about the entry.
func (c *txChecker) checkColumnarWrites(b *batchRun, ch *entryChanges, add func(invariant, format string, args ...any)) {
	want := map[appendGroup][]string{}
	for _, a := range b.appended {
		pos, _ := a.table.ColumnIndex(a.table.TimeIndexColumn)
		for _, row := range a.rows {
			tn, _ := rowTenant(a.table, row)
			if row[pos].Timestamp == nil {
				add("TX-3", "has a row of the table %d whose statement gives no time index value", a.table.ID)
				continue
			}
			at, err := parseTimestamp(*row[pos].Timestamp)
			if err != nil {
				add("TX-3", "has a row of the table %d whose time index value does not parse: %v", a.table.ID, err)
				continue
			}
			g := appendGroup{table: a.table.ID, tenant: tn, day: logentry.PartitionDayOf(at.UnixMicro())}
			want[g] = append(want[g], rowText(row))
		}
	}
	got := map[appendGroup][]string{}
	var deletes []logentry.ColumnarDelete
	counters := map[string]uint64{}
	for _, mu := range ch.columnar {
		switch x := mu.(type) {
		case logentry.ColumnarDelete:
			deletes = append(deletes, x)
		case logentry.ExpireColumnarParts:
			add("TX-2", "expires the days of the table %d, and only the leader expires the days of a TTL", x.TableID)
		case logentry.ColumnarAppend:
			g := appendGroup{table: catalog.ObjectID(x.TableID), tenant: x.Tenant, day: x.PartitionDay}
			t := c.model.tables[g.table]
			if t == nil {
				add("TX-2", "appends rows to the table %d, which has no descriptor", x.TableID)
				continue
			}
			rows, err := decodeAppend(t, x)
			if err != nil {
				add("TX-2", "appends rows that do not decode: %v", err)
				continue
			}
			for _, r := range rows {
				got[g] = append(got[g], rowText(r.values))
			}
			c.checkSeq(t, x, ch, counters, add)
		}
	}
	for _, g := range slices.SortedFunc(maps.Keys(want), compareGroups) {
		switch rows := got[g]; {
		case len(rows) < len(want[g]):
			add("CL-1", "appends %d rows of the tenant %q in the day %d to the table %d, and its statements append %d", len(rows), g.tenant, g.day, g.table, len(want[g]))
		case len(rows) > len(want[g]):
			add("TX-2", "appends %d rows of the tenant %q in the day %d to the table %d, and its statements append %d", len(rows), g.tenant, g.day, g.table, len(want[g]))
		case !slices.Equal(rows, want[g]):
			add("TX-3", "appends other rows of the tenant %q in the day %d to the table %d than its statements append on the state before the entry: %s", g.tenant, g.day, g.table, describeRowDiff("the entry", rows, "the statements", want[g]))
		}
	}
	for _, g := range slices.SortedFunc(maps.Keys(got), compareGroups) {
		if _, ok := want[g]; !ok {
			add("TX-2", "appends %d rows of the tenant %q in the day %d to the table %d, which no statement of the batch appends", len(got[g]), g.tenant, g.day, g.table)
		}
	}
	for key := range ch.seqs {
		if _, ok := counters[key]; !ok {
			add("TX-2", "writes the counter of the sequence numbers %x, and appends no row of it", key)
		}
	}
	key := func(d logentry.ColumnarDelete) string {
		return fmt.Sprintf("%d %t %q", d.TableID, d.HasTenant, d.Tenant)
	}
	wantDel := map[string]bool{}
	for _, d := range b.colDeletes {
		wantDel[key(d)] = true
	}
	gotDel := map[string]bool{}
	for _, d := range deletes {
		gotDel[key(d)] = true
		if !wantDel[key(d)] {
			add("TX-2", "deletes the rows %s of an Append-Only table, which no statement of the batch deletes", key(d))
		}
	}
	for _, k := range slices.Sorted(maps.Keys(wantDel)) {
		if !gotDel[k] {
			add("TX-2", "does not delete the rows %s of an Append-Only table of its statements", k)
		}
	}
}

// sameAppendOnly returns an error when the table t is not an Append-Only
// table exactly when the statement s creates one, or has another column of
// TIME INDEX or another TTL than s.
func sameAppendOnly(s *syntax.CreateTable, t *catalog.Table) error {
	if s.AppendOnly != t.AppendOnly {
		return fmt.Errorf("the descriptor is of an Append-Only table: %t, and the statement: %t", t.AppendOnly, s.AppendOnly)
	}
	if !s.AppendOnly {
		return nil
	}
	pos, ok := t.ColumnIndex(t.TimeIndexColumn)
	if len(s.TimeIndexes) != 1 || !ok || t.Columns[pos].Name != s.TimeIndexes[0].Name {
		return fmt.Errorf("the descriptor has the TIME INDEX column ID %d, and the statement %v", t.TimeIndexColumn, s.TimeIndexes)
	}
	var ttl int64
	if s.TTL != nil {
		var lit *syntax.TypedLiteral
		if err := walkExpr(s.TTL, func(x syntax.Expr) error {
			if l, ok := x.(*syntax.TypedLiteral); ok {
				lit = l
			}
			return nil
		}); err != nil {
			return err
		}
		if lit == nil {
			return notRunForm("a TTL without an INTERVAL literal")
		}
		iv, err := timeval.ParseInterval(lit.Text)
		if err != nil {
			return fmt.Errorf("the TTL of the statement: %w", err)
		}
		ttl = iv.Micros()
	}
	if got := t.TTLInterval.Micros(); got != ttl {
		return fmt.Errorf("the descriptor has a TTL of %d microseconds, and the statement of %d", got, ttl)
	}
	return nil
}

// compareGroups orders the groups of the rows of appends.
func compareGroups(a, b appendGroup) int {
	return cmp.Or(cmp.Compare(a.table, b.table), strings.Compare(a.tenant, b.tenant), cmp.Compare(a.day, b.day))
}

// checkSeq checks that the append a to the Append-Only table t of the entry
// with the changes ch continues the counter of the sequence numbers of its
// table and tenant, and that the entry writes the counter after its last
// append. counters holds the value of each counter after the appends of the
// entry before a.
func (c *txChecker) checkSeq(t *catalog.Table, a logentry.ColumnarAppend, ch *entryChanges, counters map[string]uint64, add func(invariant, format string, args ...any)) {
	scope := keyspace.NoTenant()
	if a.HasTenant {
		scope = keyspace.ForTenant(a.Tenant)
	}
	k, err := keyspace.ColumnarSeqKey(uint64(t.ID), scope)
	if err != nil {
		add("TX-2", "appends rows of the tenant %q, which has no key of a counter: %v", a.Tenant, err)
		return
	}
	key := string(k)
	last, ok := counters[key]
	if !ok {
		last = c.model.seqs[key]
		for _, r := range ch.ranges {
			if (keyspace.Span{Start: r.Lower, End: r.Upper}).Contains(k) {
				last = 0
			}
		}
	}
	if a.FirstSeq != last+1 {
		add("TX-2", "appends rows to the table %d of the tenant %q from the sequence number %d, and the counter gave %d before", t.ID, a.Tenant, a.FirstSeq, last)
	}
	counters[key] = a.FirstSeq + uint64(len(a.Rows)) - 1
	v, written := ch.seqs[key]
	if !written {
		add("TX-2", "appends rows to the table %d of the tenant %q, and does not write their counter of the sequence numbers", t.ID, a.Tenant)
		return
	}
	// The entry writes the value of the counter after its last append.
	if n, err := seqValue(v); err != nil || n < counters[key] {
		add("TX-2", "writes the counter of the sequence numbers of the table %d of the tenant %q below the number %d of its rows", t.ID, a.Tenant, counters[key])
	}
}

// checkExpiry checks the expiry x of the entry at lsn, with the leader time
// at, which has no marker: it deletes the rows of a day only when all of
// them have passed the TTL of their table at the leader time (CL-1). It
// counts the scene of the expiry.
func (c *txChecker) checkExpiry(lsn logentry.LSN, at time.Time, x logentry.ExpireColumnarParts) {
	t := c.model.tables[catalog.ObjectID(x.TableID)]
	if t == nil || !t.AppendOnly || t.TTLInterval.Micros() <= 0 {
		c.add("CL-1", "the committed entry at LSN %d expires the days of the table %d, which has no TTL", lsn, x.TableID)
		return
	}
	for _, p := range x.Partitions {
		if p.MaxTimestamp+t.TTLInterval.Micros() >= at.UnixMicro() {
			c.add("CL-1", "the committed entry at LSN %d expires the rows of the day %d of the table %d up to the time index value %d, whose TTL passes after the leader time %s of the entry", lsn, p.PartitionDay, x.TableID, p.MaxTimestamp, at.UTC().Format(time.RFC3339Nano))
		}
	}
	c.scenes[SceneTTLExpired]++
}

// checkBadRows checks TX-4 on each batch with an AppendBatch row that breaks
// a rule: when the batch failed, it failed with the error of the row, with
// the index of its AppendBatch and of the row, and it did not succeed. It
// counts the scenes of these failures.
func (c *txChecker) checkBadRows() {
	for _, op := range c.ops {
		bad := op.Request.BadRow
		if bad == nil {
			continue
		}
		switch op.Outcome {
		case OK:
			c.add("TX-4", "operation %d succeeded, and the row %d of its AppendBatch %d breaks the rule of %s", op.ID, bad.Row, bad.Append, bad.Reason)
		case Fail:
			if op.Reason != bad.Reason || op.AppendIndex != strconv.Itoa(bad.Append) || op.RowIndex != strconv.Itoa(bad.Row) {
				c.add("TX-4", "operation %d failed with %s, appendIndex %q, and rowIndex %q, and the row %d of its AppendBatch %d breaks the rule of %s", op.ID, op.Reason, op.AppendIndex, op.RowIndex, bad.Row, bad.Append, bad.Reason)
				continue
			}
			c.scenes[SceneAppendRowRejected]++
		case Unknown:
		}
	}
}

// runAppends runs the AppendBatch elements appends of the batch after its
// statements, as INSERT statements with the columns and the values of each.
func (b *batchRun) runAppends(appends []AppendBatch) error {
	for i, a := range appends {
		t, err := b.table(a.Table)
		if err != nil {
			return err
		}
		if !t.AppendOnly {
			return fmt.Errorf("the AppendBatch %d appends to the table %s, which is not an Append-Only table", i, a.Table)
		}
		var cols []*syntax.Ident
		for _, name := range a.Columns {
			cols = append(cols, &syntax.Ident{Name: name})
		}
		var tuples [][]func(types.Type) (outcome, error)
		for _, row := range a.Rows {
			fs := make([]func(types.Type) (outcome, error), len(row))
			for k, v := range row {
				fs[k] = func(want types.Type) (outcome, error) { return give(v, want), nil }
			}
			tuples = append(tuples, fs)
		}
		if err := b.appendTuples(t, cols, tuples); err != nil {
			return fmt.Errorf("the AppendBatch %d: %w", i, err)
		}
	}
	return nil
}

// appendTuples computes the rows of the tuples tuples of the columns cols,
// or of every column for nil cols, that a statement appends to the
// Append-Only table t, and keeps them in b.appended. A row that breaks a
// rule fails the statement.
func (b *batchRun) appendTuples(t *catalog.Table, cols []*syntax.Ident, tuples [][]func(types.Type) (outcome, error)) error {
	rows, err := b.rowsOfTuples(t, cols, tuples)
	if err != nil {
		return err
	}
	var out [][]Value
	for _, r := range rows {
		b.fails |= r.fails
		if r.err != nil {
			return r.err
		}
		out = append(out, r.row)
	}
	b.appended = append(b.appended, appendedBy{table: t, rows: out})
	return nil
}
