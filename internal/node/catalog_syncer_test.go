package node

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// openLead opens a node on a new directory, and returns it with its
// Processor, which leads.
func openLead(t *testing.T) (*Node, *queryprocessor.Processor) {
	t.Helper()
	h, _, codes := testHalter()
	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: filepath.Join(t.TempDir(), "data"), Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("Lead: %v", err)
	}
	return n, lead
}

// runSQL runs the statements sql in one batch through lead.
func runSQL(t *testing.T, lead *queryprocessor.Processor, sql ...string) error {
	t.Helper()
	steps := make([]queryprocessor.Step, len(sql))
	for i, s := range sql {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	_, err := executeTx(lead, t.Context(), tenant.Key{}, steps, nil, nil)
	return err
}

// reasonOf returns the reason of err, or the empty reason.
func reasonOf(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}

// A link that a CREATE TABLE adds to the definition of its target is a rule
// on the rows of the target. The sync of the definition to a Data Shard is
// no conflict of the transactions that used the target, so the commit of a
// transaction that removed a row of the target before the link existed
// conflicts on the definition of the target, and its next run meets the
// row that points to the row. Without the conflict, the commit would leave
// the row of the link pointing to no row.
func TestANewLinkMakesTheCommitOfARemovalOfItsTargetConflict(t *testing.T) {
	_, lead := openLead(t)
	if err := runSQL(t, lead, "CREATE TABLE a (id INT64, PRIMARY KEY (id))"); err != nil {
		t.Fatal(err)
	}
	if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	err := lead.Transaction(t.Context(), queryprocessor.Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "DELETE FROM a WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "CREATE TABLE b (id INT64, a INT64, PRIMARY KEY (id), LINK a_link (a) TO a ENFORCED, INDEX (a))"); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "INSERT INTO b (id, a) VALUES (1, 1)"); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	})
	if got := reasonOf(err); got != reasons.TxConflict {
		t.Fatalf("the commit of the delete after the link = %v, want TX_CONFLICT", err)
	}
	if got := reasonOf(runSQL(t, lead, "DELETE FROM a WHERE id = 1")); got != reasons.DependentsExist {
		t.Errorf("the next run of the delete = %v, want DEPENDENTS_EXIST", got)
	}
}

// A TRUNCATE TABLE checks the links that point to its table in the
// definition at its snapshot. A link that a CREATE TABLE adds after that
// snapshot, with a row that points to a row of the table, makes the commit
// of the truncation conflict, also after the transaction truncated the
// tables of the links that it checked, and its next run fails with
// DEPENDENTS_EXIST. Without the conflict, the commit would leave the row of
// the link pointing to no row.
func TestANewLinkMakesTheCommitOfATruncationConflict(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup []string
		stmts []string
	}{
		{"TRUNCATE TABLE", nil, []string{"TRUNCATE TABLE a"}},
		{"TRUNCATE TABLE after the tables of its links", []string{"CREATE TABLE c (id INT64, a INT64, PRIMARY KEY (id), LINK a_link (a) TO a ENFORCED, INDEX (a))"}, []string{"TRUNCATE TABLE c", "TRUNCATE TABLE a"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, lead := openLead(t)
			if err := runSQL(t, lead, append([]string{"CREATE TABLE a (id INT64, PRIMARY KEY (id))"}, c.setup...)...); err != nil {
				t.Fatal(err)
			}
			if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (1)"); err != nil {
				t.Fatal(err)
			}
			err := lead.Transaction(t.Context(), queryprocessor.Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
				for _, s := range c.stmts {
					if _, err := it.Execute(queryprocessor.Step{SQL: s}); err != nil {
						return queryprocessor.Rollback, err
					}
				}
				if err := linkTo(t, lead); err != nil {
					return queryprocessor.Rollback, err
				}
				return queryprocessor.Commit, nil
			})
			if got := reasonOf(err); got != reasons.TxConflict {
				t.Errorf("the commit of the truncation after the new link = %v, want TX_CONFLICT", err)
			}
			if got := reasonOf(runSQL(t, lead, c.stmts...)); got != reasons.DependentsExist {
				t.Errorf("the next run of the truncation = %v, want DEPENDENTS_EXIST", got)
			}
			checkLinked(t, lead)
		})
	}
}

// A batch that truncates a table whose link a CREATE TABLE adds between its
// statements and its commit conflicts, runs again, and fails with
// DEPENDENTS_EXIST, as its run after the link does.
func TestABatchThatTruncatesATableOfANewLinkRunsAgain(t *testing.T) {
	_, lead := openLead(t)
	if err := runSQL(t, lead, "CREATE TABLE a (id INT64, PRIMARY KEY (id))"); err != nil {
		t.Fatal(err)
	}
	if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	runs := 0
	_, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "TRUNCATE TABLE a"}}, func([]exec.Result) error {
		runs++
		if runs == 1 {
			return linkTo(t, lead)
		}
		return nil
	}, nil)
	if got := reasonOf(err); got != reasons.DependentsExist || runs != 1 {
		t.Errorf("the batch = %v after %d runs to its commit, want DEPENDENTS_EXIST in the run after the first", err, runs)
	}
	checkLinked(t, lead)
}

// linkTo creates the table b with a link to a, and a row of b that points to
// the row 1 of a.
func linkTo(t *testing.T, lead *queryprocessor.Processor) error {
	t.Helper()
	if err := runSQL(t, lead, "CREATE TABLE b (id INT64, a INT64, PRIMARY KEY (id), LINK a_link (a) TO a ENFORCED, INDEX (a))"); err != nil {
		return err
	}
	return runSQL(t, lead, "INSERT INTO b (id, a) VALUES (1, 1)")
}

// checkLinked fails the test when the row of b does not point to a row of a.
func checkLinked(t *testing.T, lead *queryprocessor.Processor) {
	t.Helper()
	res, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "SELECT id FROM a"}, {SQL: "SELECT id FROM b"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res[0].Rows) != 1 || len(res[1].Rows) != 1 {
		t.Errorf("a has %d rows and b has %d, want the row 1 of a, which the row of b points to", len(res[0].Rows), len(res[1].Rows))
	}
}

// A change of the definition of a table that adds no rule on the rows, such
// as the removal of a link that pointed to it, is no conflict: the commit of
// a transaction that wrote rows of the table with the definition before
// builds its writes again with the new definition, and commits.
func TestAChangeOfADefinitionWithNoNewRuleDoesNotConflict(t *testing.T) {
	_, lead := openLead(t)
	if err := runSQL(t, lead, "CREATE TABLE a (id INT64, PRIMARY KEY (id))", "CREATE TABLE b (id INT64, a INT64, PRIMARY KEY (id), LINK a_link (a) TO a ENFORCED, INDEX (a))"); err != nil {
		t.Fatal(err)
	}
	if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	err := lead.Transaction(t.Context(), queryprocessor.Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO a (id) VALUES (2)"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "DROP TABLE b"); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (3)"); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	})
	if err != nil {
		t.Fatalf("the commit of the insert after the drop of the link: %v", err)
	}
	res, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "SELECT id FROM a ORDER BY id"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, row := range res[0].Rows {
		ids = append(ids, row[0].AsInt64())
	}
	if !slices.Equal(ids, []int64{1, 2, 3}) {
		t.Errorf("the rows of a are %v, want [1 2 3]", ids)
	}
}
