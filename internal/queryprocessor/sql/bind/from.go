package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// FromItem is an item of FROM: a source of rows. The second item, unnest
// after a comma, gives each row of the first item with each element of its
// Array.
type FromItem struct {
	// Source gives the rows of the item.
	Source Source
	// At is the offset of the item in the text of the statement.
	At int
	// Columns are the columns of the item, in the order of its slots in the
	// row of the query.
	Columns []Column
}

// Source is what gives the rows of an item of FROM: *Table, *Stream,
// *ScheduledEvents, *DeadLetters, *UnsettledEvents, *CompletedEvents,
// *SystemView, *Unnest, or *WithRef.
type Source interface {
	source()
	accept(v sourceVisitor)
}

func (*Table) source() {}

type sourceVisitor interface {
	table(*Table)
	stream(*Stream)
	scheduledEvents(*ScheduledEvents)
	deadLetters(*DeadLetters)
	unsettledEvents(*UnsettledEvents)
	completedEvents(*CompletedEvents)
	systemView(*SystemView)
	unnest(*Unnest)
	withRef(*WithRef)
}

type sourceMatcher[R any] struct {
	h   SourceHandlers[R]
	out R
}

func (m *sourceMatcher[R]) table(s *Table)                     { m.out = m.h.Table(s) }
func (m *sourceMatcher[R]) stream(s *Stream)                   { m.out = m.h.Stream(s) }
func (m *sourceMatcher[R]) scheduledEvents(s *ScheduledEvents) { m.out = m.h.ScheduledEvents(s) }
func (m *sourceMatcher[R]) deadLetters(s *DeadLetters)         { m.out = m.h.DeadLetters(s) }
func (m *sourceMatcher[R]) unsettledEvents(s *UnsettledEvents) { m.out = m.h.UnsettledEvents(s) }
func (m *sourceMatcher[R]) completedEvents(s *CompletedEvents) { m.out = m.h.CompletedEvents(s) }
func (m *sourceMatcher[R]) systemView(s *SystemView)           { m.out = m.h.SystemView(s) }
func (m *sourceMatcher[R]) unnest(s *Unnest)                   { m.out = m.h.Unnest(s) }
func (m *sourceMatcher[R]) withRef(s *WithRef)                 { m.out = m.h.WithRef(s) }

func (s *Table) accept(v sourceVisitor)           { v.table(s) }
func (s *Stream) accept(v sourceVisitor)          { v.stream(s) }
func (s *ScheduledEvents) accept(v sourceVisitor) { v.scheduledEvents(s) }
func (s *DeadLetters) accept(v sourceVisitor)     { v.deadLetters(s) }
func (s *UnsettledEvents) accept(v sourceVisitor) { v.unsettledEvents(s) }
func (s *CompletedEvents) accept(v sourceVisitor) { v.completedEvents(s) }
func (s *SystemView) accept(v sourceVisitor)      { v.systemView(s) }
func (s *Unnest) accept(v sourceVisitor)          { v.unnest(s) }
func (s *WithRef) accept(v sourceVisitor)         { v.withRef(s) }

// SourceHandlers holds one handler for each Source implementation.
//
//exhaustruct:enforce
type SourceHandlers[R any] struct {
	Table           func(*Table) R
	Stream          func(*Stream) R
	ScheduledEvents func(*ScheduledEvents) R
	DeadLetters     func(*DeadLetters) R
	UnsettledEvents func(*UnsettledEvents) R
	CompletedEvents func(*CompletedEvents) R
	SystemView      func(*SystemView) R
	Unnest          func(*Unnest) R
	WithRef         func(*WithRef) R
}

// MatchSource runs the handler in h matching src.
func MatchSource[R any](src Source, h SourceHandlers[R]) R {
	m := &sourceMatcher[R]{h: h}
	src.accept(m)
	return m.out
}

// tableRelation returns the relation of the table t. alias is the name that
// AS gives, or nil.
func tableRelation(t Table, alias *syntax.Ident) *relation {
	r := defRelation(tableDef{t.Def}, t.Schema, t.Object, t.Reads, t.EveryTenant())
	if alias != nil {
		r.name = opt.Some(dberr.IdentOf(alias))
		r.qualifiers = []qualifier{{name: alias.Name}}
		return r
	}
	r.qualifiers = []qualifier{{name: t.Object}, {schema: t.Schema, name: t.Object}}
	return r
}

// tableScope returns the scope of a statement that reads the table t alone.
// alias is the name that AS gives, or nil.
func tableScope(t Table, alias *syntax.Ident) *scope {
	s := newScope(nil)
	s.put(tableRelation(t, alias))
	return s
}

// bindFrom binds the items of FROM in their order, and adds the relation of
// each to the scope sc. The argument of unnest after the comma reads the
// first item.
func (b queryBinder) bindFrom(f *syntax.From, sc *scope) ([]FromItem, error) {
	if f == nil {
		return nil, nil
	}
	refs := []syntax.TableRef{f.First}
	if f.Unnest != nil {
		refs = append(refs, f.Unnest)
	}
	items := make([]FromItem, 0, len(refs))
	for _, ref := range refs {
		src, err := b.fromItem(ref, sc)
		if err != nil {
			return nil, err
		}
		items = append(items, FromItem{Source: src, At: ref.Pos(), Columns: sc.relations[len(sc.relations)-1].columns})
	}
	return items, nil
}

// fromItem binds the item ref of FROM: it adds the relation of the item to
// the scope sc, and returns the source of its rows.
func (b queryBinder) fromItem(ref syntax.TableRef, sc *scope) (Source, error) {
	name, ok := ref.(*syntax.TableName)
	if !ok {
		return b.tableFunction(ref.(*syntax.TableFunc), sc)
	}
	if src, ok, err := b.withQuery(name, sc); ok || err != nil {
		return src, err
	}
	if s := name.Name.Schema; s != nil && s.Name == catalog.SystemName {
		return b.systemView(name, sc)
	}
	if target, _, found, err := lookupObject(name.Name, b.s.cfg.catalog.Uses); err == nil && found {
		switch target.Kind {
		case catalog.KindStream:
			return eventBinder(b).streamSource(name, sc)
		case catalog.KindQueue, catalog.KindConsumer, catalog.KindSchedule:
			return nil, bareEvents(name, target.Kind, b.s.cfg.catalog.Uses)
		case catalog.KindNamespace, catalog.KindTable, catalog.KindType:
		}
	}
	t, err := stmtBinder(b).useTable(name.Name)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordTableRead(t.Schema, t.Object, t.Def, t.EveryTenant(), b.s.ec.crossPriv()); err != nil {
		return nil, err
	}
	r := tableRelation(t, name.Alias)
	r.at = name.Pos()
	if err := sc.add(r, name.Pos()); err != nil {
		return nil, err
	}
	if name.Alias != nil {
		t.As = name.Alias.Name
		t.AsIdent = dberr.IdentOf(name.Alias)
	}
	return &t, nil
}
