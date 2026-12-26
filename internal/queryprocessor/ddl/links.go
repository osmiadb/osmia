package ddl

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The definitions of the tables keep the links between them: a table-level
// LINK names its target, and the target lists the link in its
// IncomingTableLinks. A statement that creates or drops a table writes both
// sides. The statements that drop a table check the links that point to it,
// from the definition: a link of a table that the statement does not drop
// makes DROP TABLE and DROP SCHEMA fail with DEPENDENTS_EXIST, whatever the
// rows are. So the answer depends only on the schema.

// linkTargets writes the definition of each table that a link of the new
// object id of the kind kind points to, with the links of the object that
// point to it. links are the links of the object, and name its name with
// its namespace. A link of a table that points to the table is in the
// definition of the table.
func linkTargets(tx Txn, kind catalog.ObjectKind, id catalog.ObjectID, links []catalog.Link, name string) error {
	targets := linkedTargets{}
	for _, l := range links {
		if l.TargetTable == id {
			continue
		}
		target, err := targets.get(tx, l.TargetTable, l.TargetSchema+"."+l.TargetName)
		if err != nil {
			return err
		}
		target.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: kind, Table: id, Link: l.ID, TableName: name, LinkName: l.Name, Enforced: l.Enforced, TargetUnique: l.TargetUnique})
	}
	return targets.put(tx)
}

// unlinkTargets writes the definition of each table that a link of links,
// the links of the object id, points to, without the links of the object,
// when dropped does not say that the statement drops the table too.
func unlinkTargets(tx Txn, id catalog.ObjectID, links []catalog.Link, dropped func(catalog.ObjectID) bool) error {
	targets := linkedTargets{}
	for _, l := range links {
		if dropped(l.TargetTable) {
			continue
		}
		target, err := targets.get(tx, l.TargetTable, l.TargetSchema+"."+l.TargetName)
		if err != nil {
			return err
		}
		target.RemoveIncomingTableLinks(id)
	}
	return targets.put(tx)
}

// linkedTargets holds the definitions of the targets of links that a
// statement changes, in the order of their first change.
type linkedTargets struct {
	defs  []*catalog.Table
	names []string
}

// get returns the definition of the target id, a copy that the statement
// changes and then writes with put.
func (ts *linkedTargets) get(tx Txn, id catalog.ObjectID, name string) (*catalog.Table, error) {
	if i := slices.IndexFunc(ts.defs, func(t *catalog.Table) bool { return t.ID == id }); i >= 0 {
		return ts.defs[i], nil
	}
	def, err := tableDef(tx, id)
	if err != nil {
		return nil, err
	}
	def = def.Clone()
	ts.defs, ts.names = append(ts.defs, def), append(ts.names, name)
	return def, nil
}

// put writes the definitions that get returned.
func (ts *linkedTargets) put(tx Txn) error {
	for i, def := range ts.defs {
		if err := putDefinition(tx, def, ts.names[i]); err != nil {
			return err
		}
	}
	return nil
}

// tableDef returns the definition of the table id, which tx reads.
func tableDef(tx Txn, id catalog.ObjectID) (*catalog.Table, error) {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
	if err != nil {
		return nil, err
	}
	def, ok := d.(*catalog.Table)
	if !found || !ok {
		return nil, fmt.Errorf("the table %d, which a link points to, has no definition", id)
	}
	return def, nil
}

// droppedTable is a table that a statement drops: its name in the
// namespace ns, its name with its namespace, and its definition.
type droppedTable struct {
	ns         catalog.ObjectID
	name, full string
	def        *catalog.Table
}

// TableJobLeaseError reports that a DROP without CASCADE found one or more
// table_job_lease (0x29) keys on TableID. Callers that can contact Data Shards
// reconcile those shards once before returning JOB_IN_PROGRESS with the
// smallest holding job ID.
//
//exhaustruct:enforce
type TableJobLeaseError struct {
	What       dberr.ConstMsg
	TableID    ids.ObjectID
	TableFull  string
	Shards     []ids.ShardID
	HolderJobs []ids.JobID
}

func (e *TableJobLeaseError) Error() string { return e.Unwrap().Error() }

// Unwrap returns the JOB_IN_PROGRESS error corresponding to e.
func (e *TableJobLeaseError) Unwrap() error { return e.WithJobIDs(nil) }

// WithJobIDs returns a JOB_IN_PROGRESS error naming the smallest job ID across
// e.HolderJobs and extra.
func (e *TableJobLeaseError) WithJobIDs(extra []ids.JobID) error {
	if minJob, ok := ids.MinJobID(e.HolderJobs, extra); ok {
		return dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("%s of the table %s conflicts with active job %s; wait for the job to finish, kill it, or add CASCADE", dberr.Const(e.What), qualifiedIdent(e.TableFull), dberr.IdentOf(minJob)),
			dberr.FieldIdent(reasons.MetadataJobId, dberr.IdentOf(minJob)))
	}
	return dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("%s of the table %s conflicts with an active DML job; wait for the job to finish, kill it, or add CASCADE", dberr.Const(e.What), qualifiedIdent(e.TableFull)))
}

func tableJobHolders(tx Txn, def *catalog.Table) (holders []ids.JobID, leaseKeys [][]byte, leaseShards []ids.ShardID, err error) {
	for _, p := range def.PendingDDL {
		if p == nil {
			continue
		}
		holders = append(holders, p.DDLHeader().JobID)
	}
	if res, ok := def.DMLReservation.Get(); ok {
		holders = append(holders, res.JobID)
	}
	sp := keyspace.TableJobLeaseGroupSpan(def.ID)
	if err := tx.Scan(nil, sp.Start, sp.End, func(key, _ []byte) error {
		_, sid, derr := keyspace.DecodeTableJobLeaseKey(key)
		if derr != nil {
			return derr
		}
		leaseKeys = append(leaseKeys, bytes.Clone(key))
		leaseShards = append(leaseShards, sid)
		return nil
	}); err != nil {
		return nil, nil, nil, err
	}
	slices.Sort(leaseShards)
	leaseShards = slices.Compact(leaseShards)
	return holders, leaseKeys, leaseShards, nil
}

// dropTables drops the tables of one statement, as DropTable drops one. It
// fails with DEPENDENTS_EXIST when a link of a table that the statement does
// not drop points to one of them, and with JOB_IN_PROGRESS when a table has
// an active PendingDDL job, DMLReservation, or table_job_lease (0x29) and
// cascade is false. When cascade is true, it point-deletes every 0x29 key for
// the dropped tables and returns the IDs of Meta-owned jobs (PendingDDL and
// DMLReservation) to mark KILLED atomically with the drop.
func dropTables(tx Txn, tables []droppedTable, cascade bool, what dberr.ConstMsg) ([]ids.JobID, error) {
	dropped := func(id catalog.ObjectID) bool {
		return slices.ContainsFunc(tables, func(d droppedTable) bool { return d.def.ID == id })
	}
	for _, d := range tables {
		if err := checkDropTableTTLDependents(tx, d, tables, dropped, what); err != nil {
			return nil, err
		}
	}
	for _, d := range tables {
		for _, l := range d.def.IncomingTableLinks {
			if !dropped(l.Table) {
				return nil, tableLinkedTable(d.full, l, what)
			}
		}
	}
	var killed []ids.JobID
	leaseKeysByTable := make(map[catalog.ObjectID][][]byte, len(tables))
	for _, d := range tables {
		holders, leaseKeys, leaseShards, err := tableJobHolders(tx, d.def)
		if err != nil {
			return nil, err
		}
		if !cascade {
			if len(leaseShards) > 0 {
				return nil, &TableJobLeaseError{
					What:       what,
					TableID:    d.def.ID,
					TableFull:  d.full,
					Shards:     leaseShards,
					HolderJobs: holders,
				}
			}
			if minJob, ok := ids.MinJobID(holders); ok {
				return nil, dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("%s of the table %s conflicts with active job %s; wait for the job to finish, kill it, or add CASCADE", dberr.Const(what), qualifiedIdent(d.full), dberr.IdentOf(minJob)),
					dberr.FieldIdent(reasons.MetadataJobId, dberr.IdentOf(minJob)))
			}
			continue
		}
		killed = append(killed, holders...)
		leaseKeysByTable[d.def.ID] = leaseKeys
	}
	users := make([]columnsUser, len(tables))
	for i, d := range tables {
		if err := unlinkTargets(tx, d.def.ID, d.def.Links, dropped); err != nil {
			return nil, err
		}
		users[i] = columnsUser{kind: catalog.KindTable, id: d.def.ID, full: d.full, cols: d.def.Columns, pending: d.def.PendingDDL}
	}
	if err := removeTypeUsers(tx, users); err != nil {
		return nil, err
	}
	for _, d := range tables {
		schema, object := catalog.SplitName(d.full)
		if err := deleteObjectGrants(tx, catalog.KindTable, schema, object); err != nil {
			return nil, err
		}
		if err := tx.Delete(catalog.NameKey(d.ns, d.name)); err != nil {
			return nil, err
		}
		if err := tx.Delete(catalog.DescriptorKey(d.def.ID)); err != nil {
			return nil, err
		}
		// Point-delete each 0x29 lease key instead of DeleteRange so catsync
		// does not forward a range delete to Data Shards.
		for _, lk := range leaseKeysByTable[d.def.ID] {
			if err := tx.Delete(lk); err != nil {
				return nil, err
			}
		}
		if err := deleteSpans(tx, catalog.TableSpans(d.def.ID)); err != nil {
			return nil, err
		}
	}
	return killed, nil
}

// checkDropTableTTLDependents fails with DEPENDENTS_EXIST (objectType =
// "TABLE") when a surviving table transitively linked to d.def references
// d.def in its row or column TTL LinkedRefs. Tables in dropped are skipped so
// DROP SCHEMA ... CASCADE co-drops a TTL table with its in-schema targets.
func checkDropTableTTLDependents(tx Txn, d droppedTable, tables []droppedTable, dropped func(catalog.ObjectID) bool, what dberr.ConstMsg) error {
	if len(d.def.IncomingTableLinks) == 0 {
		return nil
	}
	targetID := d.def.ID
	referencesTarget := func(tbl *catalog.Table) bool {
		if spec, ok := tbl.RowTTL.Get(); ok {
			if slices.ContainsFunc(spec.LinkedRefs, func(r catalog.LinkedTableColumnRef) bool { return r.TargetTable == targetID }) {
				return true
			}
		}
		for _, c := range tbl.Columns {
			if spec, ok := c.TTL.Get(); ok {
				if slices.ContainsFunc(spec.LinkedRefs, func(r catalog.LinkedTableColumnRef) bool { return r.TargetTable == targetID }) {
					return true
				}
			}
		}
		return false
	}
	visited := map[catalog.ObjectID]bool{targetID: true}
	queue := []*catalog.Table{d.def}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, in := range cur.IncomingTableLinks {
			if in.ChildKind != catalog.KindTable || visited[in.Table] {
				continue
			}
			visited[in.Table] = true
			var childDef *catalog.Table
			if idx := slices.IndexFunc(tables, func(dt droppedTable) bool { return dt.def.ID == in.Table }); idx >= 0 {
				childDef = tables[idx].def
			} else {
				var err error
				childDef, err = tableDef(tx, in.Table)
				if err != nil {
					return err
				}
			}
			if !dropped(in.Table) && referencesTarget(childDef) {
				ownerID := qualifiedIdent(in.TableName)
				return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("%s of the table %s, which the TTL of the table %s references; drop or change that TTL first, or in the same transaction", dberr.Const(what), qualifiedIdent(d.full), ownerID),
					dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
					dberr.FieldIdent(reasons.MetadataObjectName, ownerID))
			}
			queue = append(queue, childDef)
		}
	}
	return nil
}

// tableLinkedTable returns the DEPENDENTS_EXIST error of the statement what
// when a table-level LINK l of another table, a Stream, or a Queue points to
// name.
func tableLinkedTable(name string, l catalog.IncomingTableLink, what dberr.ConstMsg) error {
	link := dberr.Qualified(l.TableIdent(), l.LinkIdent())
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("%s of the table %s, which the link %s of the %s %s points to; drop that link or %s first, or in the same statement", dberr.Const(what), qualifiedIdent(name), l.LinkIdent(), dberr.IdentOf(l.ChildKind), l.TableIdent(), dberr.IdentOf(l.ChildKind)),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
		dberr.FieldIdent(reasons.MetadataObjectName, link))
}

// droppedType is a nominal type that a statement drops.
type droppedType struct {
	ns         catalog.ObjectID
	name, full string
	id         catalog.ObjectID
}

// typeDef returns the definition of the nominal type id, which tx reads.
func typeDef(tx Txn, id catalog.ObjectID) (*catalog.NominalType, error) {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
	if err != nil {
		return nil, err
	}
	nt, ok := d.(*catalog.NominalType)
	if !found || !ok {
		return nil, fmt.Errorf("the nominal type %d has no definition", id)
	}
	return nt, nil
}

// dropType removes dt when no column of a table, a Stream, or a Queue uses
// it, or fails with DEPENDENTS_EXIST naming the first column that still uses
// it.
func dropType(tx Txn, dt droppedType, what dberr.ConstMsg) error {
	nt, err := typeDef(tx, dt.id)
	if err != nil {
		return err
	}
	if len(nt.Users) > 0 {
		u := nt.Users[0]
		cols, err := objectColumns(tx, u.Table)
		if err != nil {
			return err
		}
		i := slices.IndexFunc(cols, func(c catalog.Column) bool { return c.ID == u.Column })
		if i < 0 {
			return fmt.Errorf("the column %d of the %s %d, which uses the nominal type %s, is no column of the %s", u.Column, u.UserKind, u.Table, dt.full, u.UserKind)
		}
		col := cols[i]
		tableIdent := qualifiedIdent(u.TableName)
		return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("%s of the type %s, which the column %s of the %s %s uses; drop or alter that column first", dberr.Const(what), qualifiedIdent(dt.full), dberr.IdentOf(col), dberr.IdentOf(u.UserKind), tableIdent),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn),
			dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(tableIdent, dberr.IdentOf(col))))
	}
	if nt.IsTenant {
		if err := checkNoIssuerReferencesTenantType(tx, dt.full); err != nil {
			return err
		}
		schema, object := catalog.SplitName(dt.full)
		if err := deleteObjectGrants(tx, catalog.KindType, schema, object); err != nil {
			return err
		}
	}
	if err := tx.Delete(catalog.NameKey(dt.ns, dt.name)); err != nil {
		return err
	}
	return tx.Delete(catalog.DescriptorKey(dt.id))
}

// objectColumns returns the columns of the table, the Stream, or the Queue
// id, which tx reads.
func objectColumns(tx Txn, id catalog.ObjectID) ([]catalog.Column, error) {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
	if err != nil {
		return nil, err
	}
	switch d := d.(type) {
	case *catalog.Table:
		return d.Columns, nil
	case *catalog.Stream:
		return d.Schema.Columns, nil
	case *catalog.Queue:
		return d.Schema.Columns, nil
	}
	return nil, fmt.Errorf("the object %d, whose column uses a nominal type, has no definition with columns (found %t)", id, found)
}

// collectNominalTypes adds every nominal type referenced anywhere in t
// (including inside Nullable, Array, Map, and Struct) to out, mapping its
// object ID to its qualified name.
func collectNominalTypes(t types.Type, out map[catalog.ObjectID]string) {
	t = t.NonNull()
	switch t.Kind() {
	case types.Nominal:
		target := t.NominalTarget()
		if target.ID != 0 {
			out[target.ID] = target.FullName()
		}
	case types.Array:
		collectNominalTypes(t.Elem(), out)
	case types.Map:
		collectNominalTypes(t.Key(), out)
		collectNominalTypes(t.Value(), out)
	case types.Struct:
		for _, f := range t.Fields() {
			collectNominalTypes(f.Type, out)
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON:
	}
}

// columnsUser is an object whose columns can use nominal types: a table, a
// Stream, or a Queue, with its kind, its ID, its name with its namespace,
// and its columns.
type columnsUser struct {
	kind    catalog.ObjectKind
	id      catalog.ObjectID
	full    string
	cols    []catalog.Column
	pending []catalog.PendingDDL
}

// usedTypes returns the nominal types that the columns and pending tenant-type
// conversions of u use (including inside Nullable, Array, Map, and Struct),
// each with its name, and the IDs of the columns that use each.
func (u columnsUser) usedTypes(names map[catalog.ObjectID]string) map[catalog.ObjectID][]catalog.ColumnID {
	byType := map[catalog.ObjectID][]catalog.ColumnID{}
	for _, c := range u.cols {
		used := map[catalog.ObjectID]string{}
		collectNominalTypes(c.Type, used)
		for tid, tname := range used {
			names[tid] = tname
			byType[tid] = append(byType[tid], c.ID)
		}
	}
	for _, p := range u.pending {
		if op, ok := p.(catalog.PendingSetColumnTenantType); ok {
			tid := catalog.ObjectID(op.TenantTypeID)
			names[tid] = op.Target().FullName()
			if !slices.Contains(byType[tid], op.ColumnID) {
				byType[tid] = append(byType[tid], op.ColumnID)
			}
		}
	}
	return byType
}

// changeTypes writes the definition of each nominal type of names, in the
// order of their IDs, after change changes it.
func changeTypes(tx Txn, names map[catalog.ObjectID]string, change func(tid catalog.ObjectID, nt *catalog.NominalType)) error {
	for _, tid := range slices.Sorted(maps.Keys(names)) {
		nt, err := typeDef(tx, tid)
		if err != nil {
			return err
		}
		nt = nt.Clone()
		change(tid, nt)
		if err := putDefinition(tx, nt, names[tid]); err != nil {
			return err
		}
	}
	return nil
}

// addTypeUsers registers every column of u that uses a nominal type in the
// Users of that nominal type, with the name of u, which also renames u in
// the Users that have its columns.
func addTypeUsers(tx Txn, u columnsUser) error {
	names := map[catalog.ObjectID]string{}
	byType := u.usedTypes(names)
	return changeTypes(tx, names, func(tid catalog.ObjectID, nt *catalog.NominalType) {
		for _, col := range byType[tid] {
			nt.AddUser(catalog.TypeUser{UserKind: u.kind, Table: u.id, Column: col, TableName: u.full})
		}
	})
}

// removeTypeUsers removes every column of each object of users from the
// Users of each nominal type that the object uses.
func removeTypeUsers(tx Txn, users []columnsUser) error {
	names := map[catalog.ObjectID]string{}
	byType := map[catalog.ObjectID][]catalog.ObjectID{}
	for _, u := range users {
		for tid := range u.usedTypes(names) {
			byType[tid] = append(byType[tid], u.id)
		}
	}
	return changeTypes(tx, names, func(tid catalog.ObjectID, nt *catalog.NominalType) {
		for _, id := range byType[tid] {
			nt.RemoveTableUsers(id)
		}
	})
}

// syncTypeUsers updates the Users of every nominal type whose columns of
// the object changed from old to def, whose kind, ID, and name are the same.
func syncTypeUsers(tx Txn, old, def columnsUser) error {
	type colType struct {
		col catalog.ColumnID
		tid catalog.ObjectID
	}
	set := func(u columnsUser, names map[catalog.ObjectID]string) map[colType]bool {
		out := map[colType]bool{}
		for tid, cols := range u.usedTypes(names) {
			for _, col := range cols {
				out[colType{col: col, tid: tid}] = true
			}
		}
		return out
	}
	all := map[catalog.ObjectID]string{}
	oldSet, newSet := set(old, all), set(def, all)
	names := map[catalog.ObjectID]string{}
	for ct := range oldSet {
		if !newSet[ct] {
			names[ct.tid] = all[ct.tid]
		}
	}
	for ct := range newSet {
		if !oldSet[ct] {
			names[ct.tid] = all[ct.tid]
		}
	}
	return changeTypes(tx, names, func(tid catalog.ObjectID, nt *catalog.NominalType) {
		for ct := range oldSet {
			if ct.tid == tid && !newSet[ct] {
				nt.RemoveUser(def.id, ct.col)
			}
		}
		for ct := range newSet {
			if ct.tid == tid && !oldSet[ct] {
				nt.AddUser(catalog.TypeUser{UserKind: def.kind, Table: def.id, Column: ct.col, TableName: def.full})
			}
		}
	})
}

// RenameTableTypeUsers updates TypeUser.TableName to newFull on every nominal
// type referenced by any column or pending tenant-type conversion of def.
func RenameTableTypeUsers(tx Txn, def *catalog.Table, newFull string) error {
	return addTypeUsers(tx, columnsUser{kind: catalog.KindTable, id: def.ID, full: newFull, cols: def.Columns, pending: def.PendingDDL})
}

// CheckTableLinkTypes verifies at the end of a DDL transaction that every
// outgoing table-level LINK of tableID, a table, a Stream, or a Queue, and
// every incoming LINK of a table, a Stream, or a Queue to a table, agrees on exact non-Nullable column types with
// the key of the target that it names. It fails with
// DEPENDENTS_EXIST (objectType = "link", objectName = "<child>.<link>") if any
// link is left mismatched.
func CheckTableLinkTypes(c catalog.Reader, tableID catalog.ObjectID, tableFull string) error {
	d, found, err := c.Descriptor(tableID)
	if err != nil || !found {
		return err
	}
	if e, err := eventSchema(d); err == nil {
		return checkEventLinkTypes(c, d.Object().Kind, d.Object().ID, e, tableFull)
	}
	def, ok := d.(*catalog.Table)
	if !ok {
		return nil
	}
	for _, l := range def.Links {
		td, tfound, err := c.Descriptor(l.TargetTable)
		if err != nil {
			return err
		}
		target, tok := td.(*catalog.Table)
		if !tfound || !tok {
			continue
		}
		childFull := tableFull
		for _, in := range target.IncomingTableLinks {
			if in.Table == def.ID && in.Link == l.ID {
				childFull = in.TableName
				break
			}
		}
		if err := checkLinkTypesAgree(catalog.KindTable, def.Columns, target, l, childFull); err != nil {
			return err
		}
	}
	for _, in := range def.IncomingTableLinks {
		cd, cfound, err := c.Descriptor(in.Table)
		if err != nil {
			return err
		}
		if !cfound {
			continue
		}
		var cols []catalog.Column
		var links []catalog.Link
		switch child := cd.(type) {
		case *catalog.Table:
			cols, links = child.Columns, child.Links
		case *catalog.Stream:
			cols, links = child.Schema.Columns, child.Schema.Links
		case *catalog.Queue:
			cols, links = child.Schema.Columns, child.Schema.Links
		default:
			continue
		}
		i := slices.IndexFunc(links, func(l catalog.Link) bool { return l.ID == in.Link })
		if i < 0 {
			continue
		}
		if err := checkLinkTypesAgree(in.ChildKind, cols, def, links[i], in.TableName); err != nil {
			return err
		}
	}
	return nil
}

// checkEventLinkTypes checks each link of e, the events of the Stream or the
// Queue id of the kind kind, whose name with its namespace was full, as
// CheckTableLinkTypes checks the links of a table.
func checkEventLinkTypes(c catalog.Reader, kind catalog.ObjectKind, id catalog.ObjectID, e *catalog.EventSchema, full string) error {
	for _, l := range e.Links {
		td, found, err := c.Descriptor(l.TargetTable)
		if err != nil {
			return err
		}
		target, ok := td.(*catalog.Table)
		if !found || !ok {
			continue
		}
		childFull := full
		for _, in := range target.IncomingTableLinks {
			if in.Table == id && in.Link == l.ID {
				childFull = in.TableName
				break
			}
		}
		if err := checkLinkTypesAgree(kind, e.Columns, target, l, childFull); err != nil {
			return err
		}
	}
	return nil
}

// checkLinkTypesAgree checks that the link l of the child, an object of the
// kind kind with the columns cols, has the types of the key of parent that it
// names, without NULL.
func checkLinkTypesAgree(kind catalog.ObjectKind, cols []catalog.Column, parent *catalog.Table, l catalog.Link, childFull string) error {
	key, found := parent.TargetKey(l.TargetUnique)
	if !found || len(l.Columns) != len(key) {
		return linkTypeMismatch(kind, childFull, l)
	}
	for i, colID := range l.Columns {
		cpos := slices.IndexFunc(cols, func(c catalog.Column) bool { return c.ID == colID })
		ppos, pok := parent.ColumnIndex(key[i])
		if cpos < 0 || !pok {
			return linkTypeMismatch(kind, childFull, l)
		}
		if !cols[cpos].Type.NonNull().Identical(parent.Columns[ppos].Type.NonNull()) {
			return linkTypeMismatch(kind, childFull, l)
		}
	}
	return nil
}

func linkTypeMismatch(kind catalog.ObjectKind, childFull string, l catalog.Link) error {
	childIdent := qualifiedIdent(childFull)
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("the link %s of the %s %s no longer matches the types of the key columns of %s.%s; update the linked columns and the target key together in the same DDL transaction", dberr.IdentOf(l), dberr.IdentOf(kind), childIdent, l.TargetSchemaIdent(), l.TargetNameIdent()),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
		dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(childIdent, dberr.IdentOf(l))))
}
