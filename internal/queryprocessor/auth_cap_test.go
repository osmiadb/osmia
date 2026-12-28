package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestZeroValueCapabilitiesFailAtRuntime(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	var rows queryRows
	cases := []struct {
		name string
		run  func() error
	}{
		{"ExecuteBatch missing auth", func() error {
			_, _, err := l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step("SELECT 1")}})
			return err
		}},
		{"ExecuteBatch data", func() error {
			_, _, err := l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step("SELECT 1")}, Auth: DataBatch(auth.DataTxCap{})})
			return err
		}},
		{"ExecuteBatch catalog", func() error {
			_, _, err := l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step("CREATE TABLE t (id INT64, PRIMARY KEY (id))")}, Auth: CatalogBatch(auth.CatalogTxCap{})})
			return err
		}},
		{"Transaction", func() error {
			return l.Transaction(t.Context(), Begin{}, func(*Interactive) (End, error) {
				return Rollback, nil
			})
		}},
		{"FencedQueryPage", func() error {
			_, err := l.FencedQueryPage(t.Context(), tenant.Key{}, fencetoken.Digest{}, "SELECT 1", nil, 0, "", &rows, auth.QueryCap{})
			return err
		}},
		{"Control", func() error {
			_, err := l.Control(t.Context(), "PAUSE OUTBOX", nil, auth.ControlCap{})
			return err
		}},
		{"StartJob", func() error {
			_, _, err := l.StartJob(t.Context(), StartJobRequest{Tenant: tenant.Key{}, Fence: fencetoken.Digest{}, SQL: "START JOB DELETE FROM r", Cap: auth.JobCap{}}, nil)
			return err
		}},
		{"ControlJob", func() error {
			_, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB 'j'", nil, auth.JobCap{})
			return err
		}},
		{"execute nil stmtAuth", func() error {
			tx := &txn.Tx{}
			_, err := execute(nil, tx, nil, 0, nil, Step{}, exec.PageRequest{}, nil, false, nil, nil, nil, nil, nil, nil, nil, nil)
			return err
		}},
		{"authorizeBound nil Bound", func() error {
			return authorizeBound(auth.LivePrincipal{}, tenant.Key{}, nil, false, statements.Select)
		}},
	}
	for _, tc := range cases {
		wantReason(t, tc.name+" with zero capability", tc.run(), reasons.Internal)
	}
}
