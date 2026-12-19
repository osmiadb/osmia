package scanplan

import (
	"strconv"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// source is a read that names itself by its key name.
type source struct{ name string }

func (s *source) ReadName() catalog.ReadName { return catalog.ReadName{KeyName: s.name} }

// named returns the key name of the read s, and "" for no read.
func named(s catalog.ReadSource) string {
	if s == nil {
		return ""
	}
	return s.ReadName().KeyName
}

// MapHop converts each table and each source of a hop, the sources of its
// columns included, and keeps every other field and every LinkColSource shape.
func TestMapHopConvertsTablesAndSourcesAndKeepsTheRest(t *testing.T) {
	pk, idx, target := &source{"pk"}, &source{"idx"}, &source{"target"}
	h := LinkHop[int, *source]{
		Link:     catalog.Link{ID: 7, Name: "owner", Columns: []catalog.ColumnID{2, 3}, Enforced: true},
		Origin:   1,
		Target:   2,
		PKPrefix: true,
		PKSource: pk,
		Cols: []LinkCol[*source]{
			{ColPos: 2, Access: LinkColSolePK[*source]{Source: pk}},
			{ColPos: 3, Nullable: true, Access: LinkColIndex[*source]{Key: catalog.Key{Kind: catalog.IndexKeyKind, ID: 4}, Source: idx}},
			{ColPos: 4, Access: LinkColTenant[*source]{}},
			{ColPos: 5, Access: LinkColPKPrefix[*source]{}},
		},
		TargetPKSource: target,
		Nullable:       true,
	}
	toSource := func(s *source) catalog.ReadSource {
		if s == nil {
			return nil
		}
		return s
	}
	got := MapHop(h, strconv.Itoa, toSource)
	if got.Link.ID != 7 || got.Link.Name != "owner" || len(got.Link.Columns) != 2 || !got.Link.Enforced {
		t.Errorf("Link = %+v, want %+v", got.Link, h.Link)
	}
	if got.Origin != "1" || got.Target != "2" {
		t.Errorf("Origin, Target = %q, %q, want \"1\", \"2\"", got.Origin, got.Target)
	}
	if !got.PKPrefix || !got.Nullable || named(got.PKSource) != "pk" || named(got.TargetPKSource) != "target" {
		t.Errorf("hop = %+v, want PKPrefix, Nullable, and the sources pk and target", got)
	}
	if len(got.Cols) != len(h.Cols) {
		t.Fatalf("len(Cols) = %d, want %d", len(got.Cols), len(h.Cols))
	}
	for i, c := range got.Cols {
		w := h.Cols[i]
		if c.ColPos != w.ColPos || c.IsSolePK() != w.IsSolePK() || c.IsTenant() != w.IsTenant() || c.Nullable != w.Nullable {
			t.Errorf("Cols[%d] = %+v, want %+v", i, c, w)
		}
	}
	s0, ok0 := got.Cols[0].ReadSource()
	s1, ok1 := got.Cols[1].ReadSource()
	_, ok2 := got.Cols[2].ReadSource()
	_, ok3 := got.Cols[3].ReadSource()
	if !ok0 || named(s0) != "pk" || !ok1 || named(s1) != "idx" || ok2 || ok3 {
		t.Errorf("the sources of Cols = (%v, %t), (%v, %t), (_, %t), (_, %t), want (pk, true), (idx, true), (_, false), (_, false)", s0, ok0, s1, ok1, ok2, ok3)
	}
	gotKey := MatchLinkColSource(got.Cols[1].Access, LinkColSourceCases[catalog.ReadSource, catalog.Key]{
		Tenant:   func(LinkColTenant[catalog.ReadSource]) catalog.Key { return catalog.Key{} },
		PKPrefix: func(LinkColPKPrefix[catalog.ReadSource]) catalog.Key { return catalog.Key{} },
		SolePK:   func(LinkColSolePK[catalog.ReadSource]) catalog.Key { return catalog.Key{} },
		Index:    func(c LinkColIndex[catalog.ReadSource]) catalog.Key { return c.Key },
	})
	if gotKey != (catalog.Key{Kind: catalog.IndexKeyKind, ID: 4}) {
		t.Errorf("Cols[1] index key = %+v, want IndexKeyKind 4", gotKey)
	}
}

// MapOrderCol converts the source of an order column and keeps every other
// field.
func TestMapOrderColConvertsTheSourceAndKeepsTheRest(t *testing.T) {
	c := OrderCol[*source]{Key: catalog.Key{Kind: catalog.IndexKeyKind, ID: 9}, Pos: 5, Desc: true, NullsFirst: true, Source: &source{"score"}}
	got := MapOrderCol(c, func(s *source) catalog.ReadSource { return s })
	if got.Key != c.Key || got.Pos != 5 || !got.Desc || !got.NullsFirst || named(got.Source) != "score" {
		t.Errorf("MapOrderCol = %+v, want %+v", got, c)
	}
}
