package internalcap

import (
	"os"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestInternalCapAndLoopbackMinters(t *testing.T) {
	if (InternalCap{}).Valid() || (InternalCap{}).Check() == nil {
		t.Fatal("zero InternalCap passed validation")
	}
	if !Mint().Valid() || Mint().Check() != nil {
		t.Fatal("Mint() returned invalid InternalCap")
	}
	p := LoopbackPrincipal()
	if !p.Valid() || !p.IsLoopback() || !p.Scope().IsUnbound() || !slices.Contains(p.Roles(), authz.RoleAdmin()) {
		t.Fatal("LoopbackPrincipal did not return unbound loopback admin")
	}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"CatalogTx", MintLoopbackCatalogTx().Check()},
		{"DataTx", MintLoopbackDataTx().Check()},
		{"Query", MintLoopbackQuery().Check()},
		{"Consume", MintLoopbackConsume().Check()},
		{"Extend", MintLoopbackExtend().Check()},
		{"Control", MintLoopbackControl().Check()},
		{"Clone", MintLoopbackClone().Check()},
		{"Job", MintLoopbackJob().Check()},
		{"Metrics", MintLoopbackMetrics().Check()},
		{"TestService", MintLoopbackTestService().Check()},
	} {
		if tc.err != nil {
			t.Errorf("MintLoopback%s failed Check: %v", tc.name, tc.err)
		}
	}
}
