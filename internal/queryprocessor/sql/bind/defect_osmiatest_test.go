//go:build osmiatest

package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestAuthSkipsLinkSelectDefect(t *testing.T) {
	pc, _ := newPrivCatalog(t)
	oth := vn(t, "schema", "other")
	parentTarget := authz.TableTarget(oth, vn(t, "table", "parent"))
	grandTarget := authz.TableTarget(oth, vn(t, "table", "grand"))

	cases := []struct {
		sql  string
		want authz.PrivilegeTarget
	}{
		{"SELECT c.p.id FROM public.child AS c", parentTarget},
		{"SELECT c.p.g.id FROM public.child AS c", grandTarget},
		{"SELECT c.p.(g.id) FROM public.child AS c", grandTarget},
	}
	for _, tc := range cases {
		b, err := bindPriv(t, pc, tc.sql, Request{})
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if !hasPriv(b, authz.PrivSelect, tc.want) {
			t.Fatalf("%s without defect expected SELECT on target: %+v", tc.sql, b.Privileges)
		}
	}

	testport.SetDefect(testport.AuthSkipsLinkSelect, true)
	t.Cleanup(func() { testport.SetDefect(testport.AuthSkipsLinkSelect, false) })

	for _, tc := range cases {
		b, err := bindPriv(t, pc, tc.sql, Request{})
		if err != nil {
			t.Fatalf("%s with defect: %v", tc.sql, err)
		}
		if hasPriv(b, authz.PrivSelect, tc.want) {
			t.Fatalf("%s with auth_skips_link_select defect unexpectedly recorded SELECT on target: %+v", tc.sql, b.Privileges)
		}
	}
}
