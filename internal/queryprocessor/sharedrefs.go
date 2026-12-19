package queryprocessor

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// stmtReferencesShared reports whether stmt can read a SHARED table in the
// catalog of s, as sharedRefs decides. It short-circuits via
// catalog.Version.HasSharedTables so requests in schemas without SHARED
// tables avoid walking the AST.
func stmtReferencesShared(stmt syntax.Statement, s *snapshot) (bool, error) {
	has, err := s.Catalog().HasSharedTables(s.Scan)
	if err != nil || !has {
		return false, err
	}
	return walkStmtForShared(stmt, s.Catalog().Reader(s.Get))
}

// batchReferencesShared reports whether any statement in b can read a SHARED
// table in the catalog of s.
func batchReferencesShared(b *batchRun, s *snapshot) (bool, error) {
	if len(b.parsed) == 0 {
		return false, nil
	}
	has, err := s.Catalog().HasSharedTables(s.Scan)
	if err != nil || !has {
		return false, err
	}
	cat := s.Catalog().Reader(s.Get)
	for _, ps := range b.parsed {
		ok, err := walkStmtForShared(ps.Statement, cat)
		if err != nil || ok {
			return ok, err
		}
	}
	return false, nil
}

// walkStmtForShared reports whether stmt can read a SHARED table of cat, as
// sharedRefs decides.
func walkStmtForShared(stmt syntax.Statement, cat catalog.Reader) (bool, error) {
	if stmt == nil {
		return true, nil
	}
	r := &sharedRefs{cat: cat, objects: map[catalog.ObjectID]sharedObject{}, isOrigin: map[catalog.ObjectID]bool{}}
	// Check stmt before calling syntax.Walk so an unlisted Statement type
	// conservatively counts as referencing SHARED tables instead of panicking.
	if r.visit(stmt) != syntax.WalkContinue {
		return r.result()
	}
	first := true
	syntax.Walk(stmt, func(n syntax.Node) syntax.WalkAction {
		if first {
			first = false
			return syntax.WalkContinue
		}
		return r.visit(n)
	})
	return r.result()
}

// sharedRefs decides whether a statement can read a SHARED table: a request
// of a tenant that reads none talks to no other shard, and so does not
// depend on the Global Shard. A statement reads a SHARED table when it
// names one; when it writes a table with an ENFORCED link to one, whose
// write checks the target row; or when a path of its names follows LINKs
// from an object that it names to one. A LINK that no path of the
// statement follows reads nothing.
//
// It decides from the syntax, without the scopes of the names: a path can
// start at any of its names, from any table, Stream, or Queue that the
// statement names anywhere. So it can find a path that the binder resolves
// to something else, such as a Struct field with the name of a link, and
// it then reads the SHARED tables for nothing; it never misses a path that
// follows links. The work is linear in the size of the statement: for each
// name, it keeps the set of the objects where a path can be.
type sharedRefs struct {
	cat catalog.Reader
	// objects caches the descriptors that the walk read.
	objects map[catalog.ObjectID]sharedObject
	// origins holds each table, Stream, and Queue that the statement names,
	// once, and isOrigin marks them.
	origins  []catalog.ObjectID
	isOrigin map[catalog.ObjectID]bool
	// paths holds the paths of names of the statement.
	paths []namePath
	// shared is true when the walk found that the statement can read a
	// SHARED table. err is the first error of a read of the catalog.
	shared bool
	err    error
}

// sharedObject is what sharedRefs needs of a table, a Stream, or a Queue.
type sharedObject struct {
	found  bool
	shared bool
	links  []catalog.Link
}

// namePath is a path of names that can follow links: the parts of a column
// reference and the fields after it, and the items of a projection x.(...)
// at its end, which start where the names end.
type namePath struct {
	names []string
	items []namePath
}

// linkEdge is a LINK of the object from to the table to.
type linkEdge struct{ from, to catalog.ObjectID }

// result reports whether the statement can read a SHARED table.
func (r *sharedRefs) result() (bool, error) {
	if r.err != nil || r.shared || len(r.origins) == 0 {
		return r.shared, r.err
	}
	edges := r.links()
	for _, p := range r.paths {
		if r.err != nil || r.follow(p, nil, edges) {
			break
		}
	}
	return r.shared, r.err
}

// links returns the LINKs of the origins and of each object that they lead
// to, by their names.
func (r *sharedRefs) links() map[string][]linkEdge {
	edges := map[string][]linkEdge{}
	seen := map[catalog.ObjectID]bool{}
	for next := slices.Clone(r.origins); len(next) > 0 && r.err == nil; {
		id := next[len(next)-1]
		next = next[:len(next)-1]
		if seen[id] {
			continue
		}
		seen[id] = true
		for _, l := range r.object(id).links {
			edges[l.Name] = append(edges[l.Name], linkEdge{from: id, to: l.TargetTable})
			next = append(next, l.TargetTable)
		}
	}
	return edges
}

// follow follows the links of the path p from the objects at, and from each
// origin at each name. It sets shared and returns true when a link leads
// to a SHARED table.
func (r *sharedRefs) follow(p namePath, at []catalog.ObjectID, edges map[string][]linkEdge) bool {
	for _, name := range p.names {
		var next []catalog.ObjectID
		for _, e := range edges[name] {
			if !r.isOrigin[e.from] && !slices.Contains(at, e.from) || slices.Contains(next, e.to) {
				continue
			}
			if r.object(e.to).shared {
				r.shared = true
				return true
			}
			next = append(next, e.to)
		}
		at = next
	}
	for _, item := range p.items {
		if r.follow(item, at, edges) {
			return true
		}
	}
	return false
}

// object returns the descriptor of id, which the walk reads once.
func (r *sharedRefs) object(id catalog.ObjectID) sharedObject {
	if o, ok := r.objects[id]; ok {
		return o
	}
	var o sharedObject
	desc, found, err := r.cat.Descriptor(id)
	switch {
	case err != nil:
		r.err = err
	case !found:
	default:
		o.found = true
		switch d := desc.(type) {
		case *catalog.Table:
			o.shared, o.links = d.Shared, d.Links
		case *catalog.Stream:
			o.links = d.Schema.Links
		case *catalog.Queue:
			o.links = d.Schema.Links
		}
	}
	r.objects[id] = o
	return o
}

// done reports whether the walk has decided.
func (r *sharedRefs) done() bool { return r.shared || r.err != nil }

// origin adds the object id as an origin of the paths, and reads the
// SHARED table id.
func (r *sharedRefs) origin(id catalog.ObjectID) {
	if r.isOrigin[id] {
		return
	}
	o := r.object(id)
	if !o.found {
		return
	}
	if o.shared {
		r.shared = true
		return
	}
	r.origins = append(r.origins, id)
	r.isOrigin[id] = true
}

// resolve returns the ID of the table, the Stream, the Queue, or the
// Consumer that name names, and its kind, or false when it names none of
// them.
func (r *sharedRefs) resolve(name *syntax.ObjectName) (catalog.NameTarget, bool) {
	if r.done() || name == nil || name.Name == nil {
		return catalog.NameTarget{}, false
	}
	schema := catalog.PublicName
	if name.Schema != nil {
		schema = name.Schema.Name
	}
	if schema == catalog.SystemName {
		return catalog.NameTarget{}, false
	}
	ns, found, err := r.cat.Name(catalog.NoNamespace, schema)
	if err != nil || !found || ns.Kind != catalog.KindNamespace {
		r.err = err
		return catalog.NameTarget{}, false
	}
	target, found, err := r.cat.Name(ns.ID, name.Name.Name)
	if err != nil || !found {
		r.err = err
		return catalog.NameTarget{}, false
	}
	return target, true
}

// name adds the object that name names as an origin. A Consumer adds its
// Stream, whose events it reads.
func (r *sharedRefs) name(name *syntax.ObjectName) {
	if target, ok := r.resolve(name); ok {
		r.target(target)
	}
}

// target adds the object target as an origin, as name does.
func (r *sharedRefs) target(target catalog.NameTarget) {
	switch target.Kind {
	case catalog.KindTable, catalog.KindStream, catalog.KindQueue:
		r.origin(target.ID)
	case catalog.KindConsumer:
		desc, found, err := r.cat.Descriptor(target.ID)
		if err != nil {
			r.err = err
			return
		}
		if c, ok := desc.(*catalog.Consumer); found && ok {
			r.origin(c.Stream)
		}
	case catalog.KindNamespace, catalog.KindType, catalog.KindSchedule:
	}
}

// written adds the table that name names as an origin, and reads the SHARED
// tables that its ENFORCED links point to: the write of a row checks that
// the row it points to exists.
func (r *sharedRefs) written(name *syntax.ObjectName) {
	target, ok := r.resolve(name)
	if !ok {
		return
	}
	r.target(target)
	if target.Kind != catalog.KindTable || r.done() {
		return
	}
	for _, l := range r.object(target.ID).links {
		if l.Enforced && r.object(l.TargetTable).shared {
			r.shared = true
			return
		}
	}
}

// objectArg adds the object that the argument a of a table function such as
// dead_letters() names.
func (r *sharedRefs) objectArg(a syntax.Expr) {
	c, ok := a.(*syntax.ColumnRef)
	if !ok || len(c.Parts) > 2 {
		return
	}
	if len(c.Parts) == 2 {
		r.name(syntax.QualifiedObjectName(c.Parts[0], c.Parts[1]))
		return
	}
	r.name(syntax.UnqualifiedObjectName(c.Parts[len(c.Parts)-1]))
}

// visit records the origins and name paths of node n during syntax.Walk. A
// statement of a type that it does not list can read any SHARED table.
func (r *sharedRefs) visit(n syntax.Node) syntax.WalkAction {
	if r.done() {
		return syntax.WalkStop
	}
	switch n := n.(type) {
	case syntax.Statement:
		switch s := n.(type) {
		case *syntax.Query, *syntax.Cancel, *syntax.Settle, *syntax.SetAutoIncrement,
			*syntax.SeekConsumer, *syntax.FenceTenant, *syntax.TriggerSchedule, *syntax.DropOutbox:
		case *syntax.Insert:
			r.written(s.Table)
			r.objectArg(s.DeadLetters)
		case *syntax.Update:
			r.written(s.Table)
		case *syntax.Delete:
			r.name(s.Table)
			r.objectArg(s.DeadLetters)
		case *syntax.Redrive:
			r.objectArg(s.DeadLetters)
		case *syntax.Emit:
			r.name(s.Stream)
		// EXPLAIN runs nothing, START JOB registers a job, and the others take
		// no expression that a request of a tenant runs: a tenant runs no DDL.
		case *syntax.Explain, *syntax.StartJob, *syntax.Unparsed,
			*syntax.TruncateTable, *syntax.TruncateStream, *syntax.TruncateQueue,
			*syntax.PurgeTenant, *syntax.UnfenceTenant, *syntax.ExtendOn,
			*syntax.PauseTarget, *syntax.ResumeTarget, *syntax.PauseOutbox,
			*syntax.CreateSchema, *syntax.DropSchema, *syntax.CreateType, *syntax.DropType,
			*syntax.CreateTable, *syntax.AlterTable, *syntax.DropTable,
			*syntax.CreateStream, *syntax.AlterStream, *syntax.DropStream,
			*syntax.CreateQueue, *syntax.AlterQueue, *syntax.DropQueue,
			*syntax.CreateConsumer, *syntax.AlterConsumer, *syntax.DropConsumer,
			*syntax.CreateSchedule, *syntax.AlterSchedule, *syntax.DropSchedule:
			return syntax.WalkSkip
		default:
			r.shared = true
			return syntax.WalkStop
		}
	case *syntax.TableName:
		r.name(n.Name)
		return syntax.WalkSkip
	case *syntax.TableFunc:
		for _, a := range n.Args {
			r.objectArg(a)
		}
	case *syntax.ColumnRef:
		r.paths = append(r.paths, namePath{names: identNames(n.Parts)})
		return syntax.WalkSkip
	case *syntax.Fold:
		r.fold(n)
		return syntax.WalkSkip
	}
	if r.done() {
		return syntax.WalkStop
	}
	return syntax.WalkContinue
}

// fold adds the paths of the chain e: the names of its first operand and
// of the fields after it, up to a projection or another operator, which
// ends the path.
func (r *sharedRefs) fold(e *syntax.Fold) {
	var p namePath
	if c, ok := e.First.(*syntax.ColumnRef); ok {
		p.names = identNames(c.Parts)
	} else {
		syntax.Walk(e.First, r.visit)
	}
	for _, st := range e.Steps {
		if st.Op == syntax.OpField {
			p.names = append(p.names, st.Name.Name)
			continue
		}
		if st.Op == syntax.OpProject {
			p.items = projectPaths(st.Project)
		}
		syntax.Walk(st.Y, r.visit)
		r.paths = append(r.paths, p)
		p = namePath{}
	}
	r.paths = append(r.paths, p)
}

// projectPaths returns the paths of the items of a projection.
func projectPaths(items []*syntax.ProjectItem) []namePath {
	paths := make([]namePath, len(items))
	for i, it := range items {
		paths[i] = namePath{names: identNames(it.Parts), items: projectPaths(it.Items)}
	}
	return paths
}

func identNames(ids []*syntax.Ident) []string {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = id.Name
	}
	return names
}
