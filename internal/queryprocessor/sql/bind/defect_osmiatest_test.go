//go:build osmiatest

package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestAuthSkipsLinkSelectDefect(t *testing.T) {
	pc, _ := newPrivCatalog(t)
	parentTarget := authz.TableTarget(vn(t, "schema", "other"), vn(t, "table", "parent"))

	b, err := bindPriv(t, pc, "SELECT c.p.id FROM public.child AS c", Request{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasPriv(b, authz.PrivSelect, parentTarget) {
		t.Fatalf("without defect expected SELECT on other.parent: %+v", b.Privileges)
	}

	testport.SetDefect(testport.AuthSkipsLinkSelect, true)
	t.Cleanup(func() { testport.SetDefect(testport.AuthSkipsLinkSelect, false) })

	b, err = bindPriv(t, pc, "SELECT c.p.id FROM public.child AS c", Request{})
	if err != nil {
		t.Fatal(err)
	}
	if hasPriv(b, authz.PrivSelect, parentTarget) {
		t.Fatalf("with auth_skips_link_select defect unexpectedly recorded SELECT on other.parent: %+v", b.Privileges)
	}
}
