package txmodel

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// RangeKey is a range of keys as a key of a map.
//
//exhaustruct:enforce
type RangeKey struct {
	Lower, Upper string
}

// CheckRowWrites checks the writes of the entry with the changes ch to the
// rows and to the catalog against the writes of the statements of its batch,
// which b ran: a write of the statements that the entry lacks, and a write of
// the entry that no statement makes, are violations of TX-2, and a row with
// other values is a violation of TX-3. add adds a violation about the entry.
func CheckRowWrites(b *BatchRun, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	// The decoding of a key refuses each form but one of a value, so no two
	// keys of an entry hold one row.
	puts := map[RowRef]StoredRow{}
	for _, key := range slices.Sorted(maps.Keys(ch.Stored)) {
		r := ch.Stored[key]
		puts[RowRef{Table: ch.RowTables[key].ID, Key: r.Key}] = r
	}
	deleted := map[RowRef]bool{}
	for _, key := range slices.Sorted(maps.Keys(ch.DeletedRows)) {
		deleted[ch.DeletedRows[key]] = true
	}
	writes := b.Writes()
	for _, ref := range sortedRefs(writes) {
		w := writes[ref]
		put, written := puts[ref]
		switch {
		case w.Deleted && !deleted[ref]:
			add("TX-2", "does not delete %s of its statements", describeRow(ref))
		case !w.Deleted && !written:
			add("TX-2", "does not write %s of its statements", describeRow(ref))
		case !w.Deleted:
			if got, want := history.RowText(put.Values), history.RowText(w.Row); got != want {
				add("TX-3", "writes %s with the values %s, and its statements write %s on the state before the entry", describeRow(ref), got, want)
			}
		}
	}
	for _, ref := range sortedRefs(puts) {
		if w, ok := writes[ref]; !ok || w.Deleted {
			add("TX-2", "writes %s, which no statement of the batch writes", describeRow(ref))
		}
	}
	for _, rawKey := range slices.Sorted(maps.Keys(b.expectedRowIDs)) {
		wantID := b.expectedRowIDs[rawKey]
		if put, ok := ch.Stored[rawKey]; ok && put.RowID != wantID {
			add("TX-2", "changes row_id of %s on UPDATE from %d to %d", describeRow(RowRef{Table: ch.RowTables[rawKey].ID, Key: put.Key}), wantID, put.RowID)
		}
	}
	for _, ref := range sortedRefs(deleted) {
		if w, ok := writes[ref]; !ok || !w.Deleted {
			add("TX-2", "deletes %s, which no statement of the batch deletes", describeRow(ref))
		}
	}
	deletedKeys := map[string]bool{}
	for _, key := range ch.Deletes {
		if _, row := ch.DeletedRows[string(key)]; row {
			continue
		}
		deletedKeys[string(key)] = true
		if !b.keyDeletes[string(key)] {
			add("TX-2", "deletes the key %x, which no statement of the batch deletes", key)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(b.keyDeletes)) {
		if !deletedKeys[key] {
			add("TX-2", "does not delete the key %x of its statements", key)
		}
	}
	for _, key := range ch.Other {
		add("TX-2", "writes the key %x, which no statement of the batch writes", key)
	}
	b.auth.check(ch.Auth, add)
	b.jobs.check(ch.Jobs, ch.TenantJobs, ch.ActiveDMLJobs, ch.JobLeases, ch.JobData, add)
	ranges := map[RangeKey]bool{}
	var gotRanges []logentry.TableDeleteRange
	for _, r := range ch.Ranges {
		ranges[RangeKey{Lower: string(r.Lower), Upper: string(r.Upper)}] = true
		gotRanges = append(gotRanges, r)
	}
	for _, m := range ch.Stats {
		switch m := m.(type) {
		case logentry.TablePut:
			add("TX-2", "writes the stats key %x, which no statement of the batch writes", m.Key)
		case logentry.TableDelete:
			add("TX-2", "deletes the stats key %x, which no statement of the batch deletes", m.Key)
		case logentry.TableDeleteRange:
			ranges[RangeKey{Lower: string(m.Lower), Upper: string(m.Upper)}] = true
			gotRanges = append(gotRanges, m)
		}
	}
	for _, m := range ch.Completed {
		switch m := m.(type) {
		case logentry.TablePut:
			if !b.completed.checkMutation(b, m.Key, true) {
				add("TX-2", "writes the completed_event key %x, which no statement of the batch writes", m.Key)
			}
		case logentry.TableDelete:
			if !b.completed.checkMutation(b, m.Key, false) {
				add("TX-2", "deletes the completed_event key %x, which no statement of the batch deletes", m.Key)
			}
		case logentry.TableDeleteRange:
			if b.completed.hasRange(RangeKey{Lower: string(m.Lower), Upper: string(m.Upper)}) {
				continue
			}
			ranges[RangeKey{Lower: string(m.Lower), Upper: string(m.Upper)}] = true
			gotRanges = append(gotRanges, m)
		}
	}
	for _, m := range ch.JobProgress {
		switch m := m.(type) {
		case logentry.TablePut:
			add("TX-2", "writes the job_progress key %x, which no statement of the batch writes", m.Key)
		case logentry.TableDelete:
			add("TX-2", "deletes the job_progress key %x, which no statement of the batch deletes", m.Key)
		case logentry.TableDeleteRange:
			ranges[RangeKey{Lower: string(m.Lower), Upper: string(m.Upper)}] = true
			gotRanges = append(gotRanges, m)
		}
	}
	want := map[RangeKey]bool{}
	for _, r := range b.ranges {
		k := RangeKey{Lower: string(r.Lower), Upper: string(r.Upper)}
		want[k] = true
		if !ranges[k] {
			add("TX-2", "does not delete the range [%x, %x) of its statements", r.Lower, r.Upper)
		}
	}
	seenUnexpected := map[RangeKey]bool{}
	for _, r := range gotRanges {
		rk := RangeKey{Lower: string(r.Lower), Upper: string(r.Upper)}
		if !want[rk] && !seenUnexpected[rk] {
			seenUnexpected[rk] = true
			add("TX-2", "deletes the range [%x, %x), which no statement of the batch deletes", r.Lower, r.Upper)
		}
	}
}

// sortedRefs returns the rows of m in the order of their tables and of the
// texts of their keys.
func sortedRefs[V any](m map[RowRef]V) []RowRef {
	return slices.SortedFunc(maps.Keys(m), func(a, b RowRef) int {
		return cmp.Or(cmp.Compare(a.Table, b.Table), strings.Compare(a.Key, b.Key))
	})
}

// describeRow returns the row ref in a form for a message.
func describeRow(ref RowRef) string {
	return fmt.Sprintf("the row %s of the table %d", ref.Key, ref.Table)
}

// SameNominalType returns an error when nt does not match CREATE TYPE s.
func SameNominalType(s *syntax.CreateType, nt *catalog.NominalType) error {
	if nt == nil {
		return errors.New("the entry has no descriptor of the nominal type")
	}
	want, err := sqlmodel.TypeOf(s.Base)
	if err != nil {
		return err
	}
	if !sqlmodel.SameType(nt.Base, want) {
		return fmt.Errorf("the nominal type has base %s in the descriptor, and %s in the statement", nt.Base, want)
	}
	if nt.IsTenant != s.Tenant {
		return fmt.Errorf("the nominal type is a tenant type %t in the descriptor, and %t in the statement", nt.IsTenant, s.Tenant)
	}
	return nil
}

// SameDefinitionWith returns an error when the table t does not match s (plus
// any same-batch ALTER TABLE ADD LINK statements alters), resolving nominal
// types with resolveType and checking table rules with sameRules.
func SameDefinitionWith(
	s *syntax.CreateTable,
	alters []*syntax.AlterTable,
	t *catalog.Table,
	resolveType sqlmodel.TypeResolver,
	sameRules func(*syntax.CreateTable, *catalog.Table) error,
) error {
	if t == nil {
		return errors.New("the entry has no descriptor of the table")
	}
	if t.Shared != (s.Scope == syntax.ScopeShared) {
		return fmt.Errorf("the descriptor is SHARED %t, and the statement %t", t.Shared, s.Scope == syntax.ScopeShared)
	}
	if len(t.Columns) != len(s.Columns) {
		return fmt.Errorf("the descriptor has %d columns, and the statement %d", len(t.Columns), len(s.Columns))
	}
	for i, col := range s.Columns {
		got := t.Columns[i]
		typ, err := sqlmodel.TypeOfWith(col.Type, resolveType)
		if err != nil {
			return err
		}
		if got.Name != col.Name.Name || !sqlmodel.SameType(got.Type, typ) {
			return fmt.Errorf("column %d is %s %s in the descriptor, and %s %s in the statement", i, got.Name, got.Type, col.Name.Name, typ)
		}
	}
	eff := s
	if len(alters) > 0 {
		cp := *s
		cp.Links = slices.Clone(s.Links)
		for _, a := range alters {
			if a.Action == syntax.AlterAddLink && a.Link != nil {
				cp.Links = append(cp.Links, a.Link)
			}
		}
		eff = &cp
	}
	if err := sameRules(eff, t); err != nil {
		return err
	}
	var pk []string
	for _, cs := range s.Constraints {
		if cs.Kind == syntax.ConstraintPrimaryKey {
			for _, col := range cs.Columns {
				pk = append(pk, col.Name)
			}
		}
	}
	var got []string
	for _, id := range t.PrimaryKey.Columns {
		i, ok := t.ColumnIndex(id)
		if !ok {
			return fmt.Errorf("the primary key has the column ID %d, which the table does not have", id)
		}
		got = append(got, t.Columns[i].Name)
	}
	if !slices.Equal(got, pk) {
		return fmt.Errorf("the primary key is %v in the descriptor, and %v in the statement", got, pk)
	}
	var tenantKey, gotTenant string
	if s.Scope == syntax.ScopeTenant {
		tenantKey = s.TenantKey.Name
	}
	if t.HasTenant() {
		i, ok := t.ColumnIndex(t.TenantColumn)
		if !ok {
			return fmt.Errorf("the tenant column has the column ID %d, which the table does not have", t.TenantColumn)
		}
		gotTenant = t.Columns[i].Name
	}
	if gotTenant != tenantKey {
		return fmt.Errorf("the tenant column is %q in the descriptor, and %q in the statement", gotTenant, tenantKey)
	}
	return nil
}

// CanBeNoOpDDL reports whether every statement in stmts is conditional DDL
// (IF NOT EXISTS / IF EXISTS) that legitimately writes nothing when already met.
func CanBeNoOpDDL(stmts []syntax.Statement) bool {
	if len(stmts) == 0 {
		return false
	}
	for _, s := range stmts {
		switch s := s.(type) {
		case *syntax.CreateTable:
			if !s.IfNotExists {
				return false
			}
		case *syntax.DropTable:
			if !s.IfExists {
				return false
			}
		case *syntax.CreateType:
			if !s.IfNotExists {
				return false
			}
		case *syntax.DropType:
			if !s.IfExists {
				return false
			}
		case *syntax.CreateStream:
			if !s.IfNotExists {
				return false
			}
		case *syntax.DropStream:
			if !s.IfExists {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// CommitView is what the checks decode of a commit: the markers of its entry,
// and the tables of the names of the state after it.
//
//exhaustruct:enforce
type CommitView struct {
	Markers []int64
	Tables  map[string]*catalog.Table
}

// DecodeCommitViews decodes the commits in their order as the checks do, and
// returns what they decode of each.
func DecodeCommitViews(commits []history.Commit) ([]CommitView, error) {
	m := NewModel(sqlmodel.DefaultTenantLayout())
	out := make([]CommitView, 0, len(commits))
	for _, cm := range commits {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			return nil, err
		}
		ch, err := m.Decode(e)
		if err != nil {
			return nil, err
		}
		v := CommitView{Markers: ch.Markers(m), Tables: map[string]*catalog.Table{}}
		if err := m.Apply(cm.LSN, ch, nil); err != nil {
			return nil, err
		}
		for _, name := range slices.Sorted(maps.Keys(m.names)) {
			if t := m.tables[m.names[name]]; t != nil {
				v.Tables[name] = t
			}
		}
		out = append(out, v)
	}
	return out, nil
}
