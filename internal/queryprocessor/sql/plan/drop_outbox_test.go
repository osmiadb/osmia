package plan

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func TestBuildHandlesDropOutbox(t *testing.T) {
	parsed, perr := syntax.Parse("DROP OUTBOX TO GLOBAL")
	if perr != nil {
		t.Fatalf("parse: %v", perr)
	}
	cat := newFuzzCatalog(t)
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat, Snapshot: cat}, bind.Request{})
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	p := Build(bound.Statement)
	d, ok := p.(*DropOutbox)
	if !ok {
		t.Fatalf("Build(DropOutbox) = %T, want *DropOutbox", p)
	}
	if !d.To || d.Tenant.IsSome() || d.Target != nil {
		t.Fatalf("unexpected DropOutbox plan: %+v", d)
	}
}
