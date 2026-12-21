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
	act, err := r.visit(stmt)
	if err != nil {
		return false, err
	}
	if act != syntax.WalkContinue {
		return r.result()
	}
	first := true
	syntax.Walk(stmt, func(n syntax.Node) syntax.WalkAction {
		if first {
			first = false
			return syntax.WalkContinue
		}
		a, visitErr := r.visit(n)
		if visitErr != nil {
			err = visitErr
			return syntax.WalkStop
		}
		return a
	})
	if err != nil {
		return false, err
	}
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
	// SHARED table.
	shared bool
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
	if r.shared || len(r.origins) == 0 {
		return r.shared, nil
	}
	edges, err := r.links()
	if err != nil {
		return false, err
	}
	for _, p := range r.paths {
		hit, err := r.follow(p, nil, edges)
		if err != nil {
			return false, err
		}
		if hit {
			return true, nil
		}
	}
	return r.shared, nil
}

// links returns the LINKs of the origins and of each object that they lead
// to, by their names.
func (r *sharedRefs) links() (map[string][]linkEdge, error) {
	edges := map[string][]linkEdge{}
	seen := map[catalog.ObjectID]bool{}
	for next := slices.Clone(r.origins); len(next) > 0; {
		id := next[len(next)-1]
		next = next[:len(next)-1]
		if seen[id] {
			continue
		}
		seen[id] = true
		obj, err := r.object(id)
		if err != nil {
			return nil, err
		}
		for _, l := range obj.links {
			edges[l.Name] = append(edges[l.Name], linkEdge{from: id, to: l.TargetTable})
			next = append(next, l.TargetTable)
		}
	}
	return edges, nil
}

// follow follows the links of the path p from the objects at, and from each
// origin at each name. It sets shared and returns true when a link leads
// to a SHARED table.
func (r *sharedRefs) follow(p namePath, at []catalog.ObjectID, edges map[string][]linkEdge) (bool, error) {
	for _, name := range p.names {
		var next []catalog.ObjectID
		for _, e := range edges[name] {
			if !r.isOrigin[e.from] && !slices.Contains(at, e.from) || slices.Contains(next, e.to) {
				continue
			}
			obj, err := r.object(e.to)
			if err != nil {
				return false, err
			}
			if obj.shared {
				r.shared = true
				return true, nil
			}
			next = append(next, e.to)
		}
		at = next
	}
	for _, item := range p.items {
		hit, err := r.follow(item, at, edges)
		if err != nil || hit {
			return hit, err
		}
	}
	return false, nil
}

// object returns the descriptor of id, which the walk reads once.
func (r *sharedRefs) object(id catalog.ObjectID) (sharedObject, error) {
	if o, ok := r.objects[id]; ok {
		return o, nil
	}
	desc, found, err := r.cat.Descriptor(id)
	if err != nil {
		return sharedObject{}, err
	}
	var o sharedObject
	if found {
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
	return o, nil
}

// origin adds the object id as an origin of the paths, and reads the
// SHARED table id.
func (r *sharedRefs) origin(id catalog.ObjectID) error {
	if r.isOrigin[id] {
		return nil
	}
	o, err := r.object(id)
	if err != nil || !o.found {
		return err
	}
	if o.shared {
		r.shared = true
		return nil
	}
	r.origins = append(r.origins, id)
	r.isOrigin[id] = true
	return nil
}

// resolve returns the ID of the table, the Stream, the Queue, or the
// Consumer that name names, and its kind, or false when it names none of
// them.
func (r *sharedRefs) resolve(name *syntax.ObjectName) (catalog.NameTarget, bool, error) {
	if r.shared || name == nil || name.Name == nil {
		return catalog.NameTarget{}, false, nil
	}
	schema := catalog.PublicName
	if name.Schema != nil {
		schema = name.Schema.Name
	}
	if schema == catalog.SystemName {
		return catalog.NameTarget{}, false, nil
	}
	ns, found, err := r.cat.Name(catalog.NoNamespace, schema)
	if err != nil || !found || ns.Kind != catalog.KindNamespace {
		return catalog.NameTarget{}, false, err
	}
	target, found, err := r.cat.Name(ns.ID, name.Name.Name)
	if err != nil || !found {
		return catalog.NameTarget{}, false, err
	}
	return target, true, nil
}

// name adds the object that name names as an origin. A Consumer adds its
// Stream, whose events it reads.
func (r *sharedRefs) name(name *syntax.ObjectName) error {
	target, ok, err := r.resolve(name)
	if err != nil || !ok {
		return err
	}
	return r.target(target)
}

// target adds the object target as an origin, as name does.
func (r *sharedRefs) target(target catalog.NameTarget) error {
	switch target.Kind {
	case catalog.KindTable, catalog.KindStream, catalog.KindQueue:
		return r.origin(target.ID)
	case catalog.KindConsumer:
		desc, found, err := r.cat.Descriptor(target.ID)
		if err != nil {
			return err
		}
		if c, ok := desc.(*catalog.Consumer); found && ok {
			return r.origin(c.Stream)
		}
	case catalog.KindNamespace, catalog.KindType, catalog.KindSchedule:
	}
	return nil
}

// written adds the table that name names as an origin, and reads the SHARED
// tables that its ENFORCED links point to: the write of a row checks that
// the row it points to exists.
func (r *sharedRefs) written(name *syntax.ObjectName) error {
	target, ok, err := r.resolve(name)
	if err != nil || !ok {
		return err
	}
	if err := r.target(target); err != nil {
		return err
	}
	if target.Kind != catalog.KindTable || r.shared {
		return nil
	}
	obj, err := r.object(target.ID)
	if err != nil {
		return err
	}
	for _, l := range obj.links {
		if !l.Enforced {
			continue
		}
		dst, err := r.object(l.TargetTable)
		if err != nil {
			return err
		}
		if dst.shared {
			r.shared = true
			return nil
		}
	}
	return nil
}

// objectArg adds the object that the argument a of a table function such as
// dead_letters() names.
func (r *sharedRefs) objectArg(a syntax.Expr) error {
	c, ok := a.(*syntax.ColumnRef)
	if !ok || len(c.Parts) > 2 {
		return nil
	}
	if len(c.Parts) == 2 {
		return r.name(syntax.QualifiedObjectName(c.Parts[0], c.Parts[1]))
	}
	return r.name(syntax.UnqualifiedObjectName(c.Parts[len(c.Parts)-1]))
}

// visit records the origins and name paths of node n during syntax.Walk. A
// statement of a type that it does not list can read any SHARED table.
func (r *sharedRefs) visit(n syntax.Node) (syntax.WalkAction, error) {
	if r.shared {
		return syntax.WalkStop, nil
	}
	switch n := n.(type) {
	case syntax.Statement:
		switch s := n.(type) {
		case *syntax.Query, *syntax.Cancel, *syntax.Settle, *syntax.SetAutoIncrement,
			*syntax.SeekConsumer, *syntax.FenceTenant, *syntax.TriggerSchedule, *syntax.DropOutbox:
		case *syntax.Insert:
			if err := r.written(s.Table); err != nil {
				return syntax.WalkStop, err
			}
			if err := r.objectArg(s.DeadLetters); err != nil {
				return syntax.WalkStop, err
			}
		case *syntax.Update:
			if err := r.written(s.Table); err != nil {
				return syntax.WalkStop, err
			}
		case *syntax.Delete:
			if err := r.name(s.Table); err != nil {
				return syntax.WalkStop, err
			}
			if err := r.objectArg(s.DeadLetters); err != nil {
				return syntax.WalkStop, err
			}
		case *syntax.Redrive:
			if err := r.objectArg(s.DeadLetters); err != nil {
				return syntax.WalkStop, err
			}
		case *syntax.Emit:
			if err := r.name(s.Stream); err != nil {
				return syntax.WalkStop, err
			}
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
			return syntax.WalkSkip, nil
		default:
			r.shared = true
			return syntax.WalkStop, nil
		}
	case *syntax.TableName:
		if err := r.name(n.Name); err != nil {
			return syntax.WalkStop, err
		}
		return syntax.WalkSkip, nil
	case *syntax.TableFunc:
		for _, a := range n.Args {
			if err := r.objectArg(a); err != nil {
				return syntax.WalkStop, err
			}
		}
	case *syntax.ColumnRef:
		r.paths = append(r.paths, namePath{names: identNames(n.Parts)})
		return syntax.WalkSkip, nil
	case *syntax.Fold:
		if err := r.fold(n); err != nil {
			return syntax.WalkStop, err
		}
		return syntax.WalkSkip, nil
	}
	if r.shared {
		return syntax.WalkStop, nil
	}
	return syntax.WalkContinue, nil
}

// fold adds the paths of the chain e: the names of its first operand and
// of the fields after it, up to a projection or another operator, which
// ends the path.
func (r *sharedRefs) fold(e *syntax.Fold) error {
	var err error
	walk := func(n syntax.Node) syntax.WalkAction {
		a, visitErr := r.visit(n)
		if visitErr != nil {
			err = visitErr
			return syntax.WalkStop
		}
		return a
	}
	var p namePath
	if c, ok := e.First.(*syntax.ColumnRef); ok {
		p.names = identNames(c.Parts)
	} else {
		syntax.Walk(e.First, walk)
		if err != nil {
			return err
		}
	}
	for _, st := range e.Steps {
		if st.Op == syntax.OpField {
			p.names = append(p.names, st.Name.Name)
			continue
		}
		if st.Op == syntax.OpProject {
			p.items = projectPaths(st.Project)
		}
		syntax.Walk(st.Y, walk)
		if err != nil {
			return err
		}
		r.paths = append(r.paths, p)
		p = namePath{}
	}
	r.paths = append(r.paths, p)
	return nil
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
